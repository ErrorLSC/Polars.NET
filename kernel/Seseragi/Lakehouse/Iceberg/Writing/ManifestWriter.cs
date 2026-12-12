using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Sazanami.Concurrency;
using S = Kaminari.Seseragi.Files.Avro.AvroSchema;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>
/// An entry a manifest is written with: its status, the snapshot that set it, its sequence numbers (null: inherited from
/// the manifest), the file; <paramref name="ExplicitFirstRowId"/>: a data file added writes its own first row id (a
/// Delta table's files in its Iceberg metadata keep their Delta row ids) instead of inheriting the manifest's.
/// </summary>
internal sealed record ManifestEntry(EntryStatus Status, long SnapshotId, long? SequenceNumber, long? FileSequenceNumber, ContentFile File, bool ExplicitFirstRowId = false);

/// <summary>
/// Writes manifests and manifest lists of format version 2 or 3 as Iceberg's Java library writes them: the same Avro
/// schemas (record names <c>r2</c>, <c>r102</c>, <c>r508</c>, maps as arrays of <c>k117_v118</c> records, field ids,
/// docs), the same header (<c>schema</c>, <c>partition-spec</c>, <c>partition-spec-id</c>, <c>format-version</c>,
/// <c>content</c>, <c>iceberg.schema</c>; a list's <c>snapshot-id</c>, <c>parent-snapshot-id</c>,
/// <c>sequence-number</c>, and in v3 <c>first-row-id</c>), deflate. Each file is created only when none is at its path.
/// </summary>
internal static class ManifestWriter
{
    private static IcebergField F(int id, string name, bool required, IcebergType type, string? doc = null) => new(id, name, required, type, doc);

    private static IcebergMap IdMap(int key, int value, IcebergType values) => new(key, IcebergPrimitive.Int, value, true, values);

    /// <summary>
    /// The fields of a manifest entry's <c>data_file</c>, around the partition tuple: v2's, and in v3 (after the sort
    /// order) <c>first_row_id</c>, <c>referenced_data_file</c>, <c>content_offset</c>, <c>content_size_in_bytes</c>.
    /// </summary>
    private static IcebergStruct DataFile(IcebergStruct partition, int formatVersion) => new([
        F(134, "content", true, IcebergPrimitive.Int, "Contents of the file: 0=data, 1=position deletes, 2=equality deletes"),
        F(100, "file_path", true, IcebergPrimitive.String, "Location URI with FS scheme"),
        F(101, "file_format", true, IcebergPrimitive.String, "File format name: avro, orc, or parquet"),
        F(102, "partition", true, partition, "Partition data tuple, schema based on the partition spec"),
        F(103, "record_count", true, IcebergPrimitive.Long, "Number of records in the file"),
        F(104, "file_size_in_bytes", true, IcebergPrimitive.Long, "Total file size in bytes"),
        F(108, "column_sizes", false, IdMap(117, 118, IcebergPrimitive.Long), "Map of column id to total size on disk"),
        F(109, "value_counts", false, IdMap(119, 120, IcebergPrimitive.Long), "Map of column id to total count, including null and NaN"),
        F(110, "null_value_counts", false, IdMap(121, 122, IcebergPrimitive.Long), "Map of column id to null value count"),
        F(137, "nan_value_counts", false, IdMap(138, 139, IcebergPrimitive.Long), "Map of column id to number of NaN values in the column"),
        F(125, "lower_bounds", false, IdMap(126, 127, IcebergPrimitive.Binary), "Map of column id to lower bound"),
        F(128, "upper_bounds", false, IdMap(129, 130, IcebergPrimitive.Binary), "Map of column id to upper bound"),
        F(131, "key_metadata", false, IcebergPrimitive.Binary, "Encryption key metadata blob"),
        F(132, "split_offsets", false, new IcebergList(133, true, IcebergPrimitive.Long), "Splittable offsets"),
        F(135, "equality_ids", false, new IcebergList(136, true, IcebergPrimitive.Int), "Equality comparison field IDs"),
        F(140, "sort_order_id", false, IcebergPrimitive.Int, "Sort order ID"),
        .. formatVersion >= 3 ? (IcebergField[])[F(142, "first_row_id", false, IcebergPrimitive.Long, "The first row ID assigned to the first row in the data file")] : [],
        F(143, "referenced_data_file", false, IcebergPrimitive.String, "Fully qualified location (URI with FS scheme) of a data file that all deletes reference"),
        .. formatVersion >= 3
            ? (IcebergField[])
            [
                F(144, "content_offset", false, IcebergPrimitive.Long, "The offset in the file where the content starts"),
                F(145, "content_size_in_bytes", false, IcebergPrimitive.Long, "The length of referenced content stored in the file"),
            ]
            : [],
    ]);

    /// <summary>A manifest entry (format version 2 or 3) for the partition tuple of a spec.</summary>
    internal static IcebergStruct Entry(IcebergStruct partition, int formatVersion = 2) => new([
        F(0, "status", true, IcebergPrimitive.Int),
        F(1, "snapshot_id", false, IcebergPrimitive.Long),
        F(3, "sequence_number", false, IcebergPrimitive.Long),
        F(4, "file_sequence_number", false, IcebergPrimitive.Long),
        F(2, "data_file", true, DataFile(partition, formatVersion)),
    ]);

    /// <summary>A manifest list's entry (<c>manifest_file</c>) of format version 2 or 3 (v3: <c>first_row_id</c> last).</summary>
    internal static IcebergStruct ListEntry(int formatVersion = 2) => formatVersion >= 3 ? ListEntryV3 : ListEntryV2;

    private static readonly IcebergStruct ListEntryV2 = ListFields([]);

    private static readonly IcebergStruct ListEntryV3 = ListFields([F(520, "first_row_id", false, IcebergPrimitive.Long, "Starting row ID to assign to new rows in ADDED data files")]);

    private static IcebergStruct ListFields(IcebergField[] later) => new([
        F(500, "manifest_path", true, IcebergPrimitive.String, "Location URI with FS scheme"),
        F(501, "manifest_length", true, IcebergPrimitive.Long, "Total file size in bytes"),
        F(502, "partition_spec_id", true, IcebergPrimitive.Int, "Spec ID used to write"),
        F(517, "content", true, IcebergPrimitive.Int, "Contents of the manifest: 0=data, 1=deletes"),
        F(515, "sequence_number", true, IcebergPrimitive.Long, "Sequence number when the manifest was added"),
        F(516, "min_sequence_number", true, IcebergPrimitive.Long, "Lowest sequence number in the manifest"),
        F(503, "added_snapshot_id", true, IcebergPrimitive.Long, "Snapshot ID that added the manifest"),
        F(504, "added_files_count", true, IcebergPrimitive.Int, "Added entry count"),
        F(505, "existing_files_count", true, IcebergPrimitive.Int, "Existing entry count"),
        F(506, "deleted_files_count", true, IcebergPrimitive.Int, "Deleted entry count"),
        F(512, "added_rows_count", true, IcebergPrimitive.Long, "Added rows count"),
        F(513, "existing_rows_count", true, IcebergPrimitive.Long, "Existing rows count"),
        F(514, "deleted_rows_count", true, IcebergPrimitive.Long, "Deleted rows count"),
        F(507, "partitions", false, new IcebergList(508, true, new IcebergStruct([
            F(509, "contains_null", true, IcebergPrimitive.Boolean, "True if any file has a null partition value"),
            F(518, "contains_nan", false, IcebergPrimitive.Boolean, "True if any file has a nan partition value"),
            F(510, "lower_bound", false, IcebergPrimitive.Binary, "Partition lower bound for all files"),
            F(511, "upper_bound", false, IcebergPrimitive.Binary, "Partition upper bound for all files"),
        ])), "Summary for each partition"),
        F(519, "key_metadata", false, IcebergPrimitive.Binary, "Encryption key metadata blob"),
        .. later,
    ]);

    /// <summary>The partition tuple of a spec over a schema: each field optional, of its transform's result type.</summary>
    internal static IcebergStruct PartitionType(PartitionSpec spec, IcebergSchema schema) =>
        new([.. spec.Fields.Select(f => new IcebergField(f.FieldId, f.Name, false, ResultType(f, schema)))]);

    /// <summary>
    /// The partition tuple of a spec of the table, as Java binds the table's specs to its current schema: each field of
    /// its transform's result type over the current schema (a widened source widens its identity and truncate values);
    /// a field whose source column the current schema dropped, over the last schema that has it (Java binds that field
    /// to unknown; the values are kept here).
    /// </summary>
    internal static IcebergStruct PartitionType(PartitionSpec spec, TableMetadata metadata) =>
        new([.. spec.Fields.Select(f => new IcebergField(f.FieldId, f.Name, false, ResultType(f, metadata)))]);

    /// <summary>The type a partition field's values have in the table (see <see cref="PartitionType(PartitionSpec, TableMetadata)"/>).</summary>
    internal static IcebergPrimitive ResultType(PartitionField field, TableMetadata metadata)
    {
        int source = field.SourceIds[0];
        IcebergSchema schema = metadata.CurrentSchema.FindField(source) is not null ? metadata.CurrentSchema
            : metadata.Schemas.Where(s => s.FindField(source) is not null).MaxBy(static s => s.SchemaId) ?? metadata.CurrentSchema;
        return ResultType(field, schema);
    }

    /// <summary>The type a partition field's values have (the spec's transform result types).</summary>
    internal static IcebergPrimitive ResultType(PartitionField field, IcebergSchema schema)
    {
        IcebergPrimitive source = schema.FindField(field.SourceIds[0])?.Type as IcebergPrimitive
            ?? throw new IcebergException($"The source of partition field '{field.Name}' is not a primitive column of the schema.");
        return field.Transform.Kind switch
        {
            TransformKind.Identity or TransformKind.Truncate or TransformKind.Void => source,
            TransformKind.Bucket or TransformKind.Year or TransformKind.Month or TransformKind.Hour => IcebergPrimitive.Int,
            TransformKind.Day => IcebergPrimitive.Date,
            _ => throw new IcebergException($"The partition field '{field.Name}' has the transform {field.Transform.Text}, which this writer does not apply."),
        };
    }

    // ------------------------------------------------------------------ writing

    /// <summary>
    /// Writes a manifest of data files (or of delete files: <paramref name="content"/>) of format version
    /// <paramref name="formatVersion"/> (2 or 3); returns its length (for the manifest list). The table's current schema
    /// is the manifest's, its partition tuple <see cref="PartitionType(PartitionSpec, TableMetadata)"/>.
    /// </summary>
    /// <exception cref="IcebergException">A file is at the path already.</exception>
    public static long WriteManifest(IWritableFileSystem fileSystem, string path, TableMetadata metadata, PartitionSpec spec, IReadOnlyList<ManifestEntry> entries,
        ManifestContent content = ManifestContent.Data, int formatVersion = 2) =>
        DualMode.Sync(WriteManifestAsync(fileSystem, path, metadata, spec, entries, content, formatVersion, async: false, default));

    /// <inheritdoc cref="WriteManifest"/>
    public static async ValueTask<long> WriteManifestAsync(IWritableFileSystem fileSystem, string path, TableMetadata metadata, PartitionSpec spec, IReadOnlyList<ManifestEntry> entries,
        ManifestContent content, int formatVersion, bool async, CancellationToken cancellationToken)
    {
        IcebergSchema schema = metadata.CurrentSchema;
        IcebergStruct partition = PartitionType(spec, metadata);
        IcebergStruct entry = Entry(partition, formatVersion);
        Dictionary<string, byte[]> header = new(StringComparer.Ordinal)
        {
            ["schema"] = Json(w => MetadataJson.WriteSchema(w, schema)),
            ["partition-spec"] = Json(w => MetadataJson.WriteSpecFields(w, spec.Fields)),
            ["partition-spec-id"] = Ascii(spec.SpecId),
            ["format-version"] = Ascii(Version(formatVersion)),
            ["content"] = content == ManifestContent.Data ? "data"u8.ToArray() : "deletes"u8.ToArray(),
            ["iceberg.schema"] = Json(w => MetadataJson.WriteSchema(w, new IcebergSchema(0, entry, []))),
        };
        return await WriteAsync(fileSystem, path, entry, "manifest_entry", header, root => AppendEntries(root, partition, entries, formatVersion), entries.Count, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Writes a manifest list of a snapshot of format version <paramref name="formatVersion"/> (2 or 3: its
    /// <paramref name="firstRowId"/> in the header, each manifest's first row id); returns its length.
    /// </summary>
    /// <exception cref="IcebergException">A file is at the path already.</exception>
    public static long WriteList(IWritableFileSystem fileSystem, string path, long snapshotId, long? parentSnapshotId, long sequenceNumber,
        IReadOnlyList<ManifestFile> manifests, int formatVersion = 2, long? firstRowId = null) =>
        DualMode.Sync(WriteListAsync(fileSystem, path, snapshotId, parentSnapshotId, sequenceNumber, manifests, formatVersion, firstRowId, async: false, default));

    /// <inheritdoc cref="WriteList"/>
    public static async ValueTask<long> WriteListAsync(IWritableFileSystem fileSystem, string path, long snapshotId, long? parentSnapshotId, long sequenceNumber,
        IReadOnlyList<ManifestFile> manifests, int formatVersion, long? firstRowId, bool async, CancellationToken cancellationToken)
    {
        IcebergStruct type = ListEntry(Version(formatVersion));
        Dictionary<string, byte[]> header = new(StringComparer.Ordinal)
        {
            ["snapshot-id"] = Ascii(snapshotId),
            ["sequence-number"] = Ascii(sequenceNumber),
            ["format-version"] = Ascii(Version(formatVersion)),
            ["iceberg.schema"] = Json(w => MetadataJson.WriteSchema(w, new IcebergSchema(0, type, []))),
        };
        if (parentSnapshotId is long parent) header["parent-snapshot-id"] = Ascii(parent);
        if (formatVersion >= 3)
            header["first-row-id"] = Ascii(firstRowId ?? throw new ArgumentException("A manifest list of format version 3 names its snapshot's first row id.", nameof(firstRowId)));
        return await WriteAsync(fileSystem, path, type, "manifest_file", header, root => AppendManifests(root, manifests, formatVersion), manifests.Count, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>A format version this writer writes manifests of.</summary>
    private static int Version(int formatVersion) => formatVersion is 2 or 3
        ? formatVersion
        : throw new ArgumentOutOfRangeException(nameof(formatVersion), formatVersion, "Manifests are written in format version 2 or 3.");

    private static async ValueTask<long> WriteAsync(IWritableFileSystem fileSystem, string path, IcebergStruct type, string recordName, Dictionary<string, byte[]> header, Action<NativeStructBuilder> fill, int rows, bool async, CancellationToken cancellationToken)
    {
        Schema arrow = ArrowSchema(type);
        AvroRecordSchema avro = (AvroRecordSchema)ToAvro(type, recordName, new Dictionary<string, AvroSchema>(StringComparer.Ordinal));
        using var root = (NativeStructBuilder)NativeColumnBuilder.Create(new StructType(arrow.FieldsList));
        fill(root);
        using RecordBatch batch = root.ExportBatch(arrow);
        using var buffer = new NativeByteBuffer(64 * 1024, pooled: true);
        var stream = new NativeByteBufferStream(buffer);
        using (var writer = AvroWriter.Create(stream, arrow, new AvroWriteOptions
        {
            WriterSchema = avro, FieldMatching = AvroFieldMatching.ByFieldId, Compression = new DeflateCompression(), Metadata = header, LeaveOpen = true,
        }))
        {
            if (rows > 0) writer.Write(batch);
            writer.Complete();
        }
        long length = stream.Length;
        if (!await fileSystem.TryCreateAsync(path, buffer.Memory[..(int)length], async, cancellationToken).ConfigureAwait(false))
            throw new IcebergException($"The file '{path}' exists already; a metadata file is never replaced.");
        return length;
    }

    private static void AppendEntries(NativeStructBuilder root, IcebergStruct partition, IReadOnlyList<ManifestEntry> entries, int formatVersion)
    {
        bool v3 = formatVersion >= 3;
        NativeColumnBuilder[] c = root.Children;
        var data = (NativeStructBuilder)c[4];
        NativeColumnBuilder[] d = data.Children;
        foreach (ManifestEntry e in entries)
        {
            ContentFile file = e.File;
            Int(c[0], (int)e.Status);
            Long(c[1], e.SnapshotId);
            Long(c[2], e.SequenceNumber);
            Long(c[3], e.FileSequenceNumber);
            Int(d[0], (int)file.Content);
            Text(d[1], file.FilePath);
            Text(d[2], file.FileFormat);
            if (d[3] is NativeStructBuilder tuple)
            {
                for (int i = 0; i < tuple.Children.Length; i++) Value(tuple.Children[i], (IcebergPrimitive)partition.Fields[i].Type, file.Partition[i]);
                tuple.EndStruct();
            }
            else
            {
                d[3].AppendNull(); // an unpartitioned spec's empty tuple
            }
            Long(d[4], file.RecordCount);
            Long(d[5], file.FileSizeInBytes);
            Pairs(d[6], file.ColumnSizes, Long);
            Pairs(d[7], file.ValueCounts, Long);
            Pairs(d[8], file.NullValueCounts, Long);
            Pairs(d[9], file.NanValueCounts, Long);
            Pairs(d[10], file.LowerBounds, Bytes);
            Pairs(d[11], file.UpperBounds, Bytes);
            d[12].AppendNull(); // key_metadata: no encryption
            List(d[13], file.SplitOffsets, Long);
            List(d[14], file.EqualityIds, static (b, v) => Int(b, v));
            Int(d[15], file.SortOrderId);
            if (v3)
            {
                // A data file added inherits its first row id from the manifest (null), unless it keeps its own; one carried
                // on writes its own.
                Long(d[16], file.Content == FileContent.Data && (e.Status != EntryStatus.Added || e.ExplicitFirstRowId) ? file.FirstRowId : null);
                Text(d[17], file.ReferencedDataFile);
                Long(d[18], file.ContentOffset);
                Long(d[19], file.ContentSizeInBytes);
            }
            else
            {
                Text(d[16], file.ReferencedDataFile);
            }
            data.EndStruct();
            root.EndStruct();
        }
    }

    private static void AppendManifests(NativeStructBuilder root, IReadOnlyList<ManifestFile> manifests, int formatVersion)
    {
        NativeColumnBuilder[] c = root.Children;
        foreach (ManifestFile m in manifests)
        {
            Text(c[0], m.Path);
            Long(c[1], m.Length);
            Int(c[2], m.SpecId);
            Int(c[3], (int)m.Content);
            Long(c[4], m.SequenceNumber);
            Long(c[5], m.MinSequenceNumber);
            Long(c[6], m.AddedSnapshotId ?? throw new IcebergException($"The manifest '{m.Path}' names no snapshot that added it."));
            Int(c[7], m.AddedFiles ?? 0);
            Int(c[8], m.ExistingFiles ?? 0);
            Int(c[9], m.DeletedFiles ?? 0);
            Long(c[10], m.AddedRows ?? 0);
            Long(c[11], m.ExistingRows ?? 0);
            Long(c[12], m.DeletedRows ?? 0);
            var partitions = (NativeListBuilder)c[13];
            if (m.Partitions is { } summaries)
            {
                var summary = (NativeStructBuilder)partitions.Values;
                foreach (FieldSummary s in summaries)
                {
                    Bool(summary.Children[0], s.ContainsNull);
                    Bool(summary.Children[1], s.ContainsNan);
                    Bytes(summary.Children[2], s.Lower);
                    Bytes(summary.Children[3], s.Upper);
                    summary.EndStruct();
                }
                partitions.EndList();
            }
            else
            {
                partitions.AppendNull();
            }
            Bytes(c[14], m.KeyMetadata);
            if (formatVersion >= 3) Long(c[15], m.FirstRowId);
            root.EndStruct();
        }
    }

    // ------------------------------------------------------------------ values into builders

    private static void Int(NativeColumnBuilder b, int? v)
    {
        if (v is int value) ((NativeFixedWidthBuilder<int>)b).Append(value);
        else b.AppendNull();
    }

    private static void Long(NativeColumnBuilder b, long? v)
    {
        if (v is long value) ((NativeFixedWidthBuilder<long>)b).Append(value);
        else b.AppendNull();
    }

    private static void Bool(NativeColumnBuilder b, bool? v)
    {
        if (v is bool value) ((NativeBooleanBuilder)b).Append(value);
        else b.AppendNull();
    }

    private static void Text(NativeColumnBuilder b, string? v)
    {
        if (v is null) b.AppendNull();
        else ((NativeBinaryBuilder)b).AppendUtf8(v);
    }

    private static void Bytes(NativeColumnBuilder b, byte[]? v)
    {
        if (v is null) b.AppendNull();
        else ((NativeBinaryBuilder)b).Append(v);
    }

    /// <summary>An id-keyed map as the list of its key/value structs; an empty one is null, as Java writes metrics it has none of.</summary>
    private static void Pairs<T>(NativeColumnBuilder b, (int Id, T Value)[] pairs, Action<NativeColumnBuilder, T> value)
    {
        var list = (NativeListBuilder)b;
        if (pairs.Length == 0)
        {
            list.AppendNull();
            return;
        }
        var entry = (NativeStructBuilder)list.Values;
        foreach (var (id, v) in pairs.OrderBy(static p => p.Id))
        {
            Int(entry.Children[0], id);
            value(entry.Children[1], v);
            entry.EndStruct();
        }
        list.EndList();
    }

    private static void List<T>(NativeColumnBuilder b, T[]? items, Action<NativeColumnBuilder, T> item)
    {
        var list = (NativeListBuilder)b;
        if (items is null)
        {
            list.AppendNull();
            return;
        }
        foreach (T v in items) item(list.Values, v);
        list.EndList();
    }

    private static void Long(NativeColumnBuilder b, long v) => Long(b, (long?)v);

    /// <summary>A partition value (as the manifests read them: int, long, float, double, bool, string, byte[], IcebergDecimal) into its column.</summary>
    private static void Value(NativeColumnBuilder b, IcebergPrimitive type, object? value)
    {
        if (value is null)
        {
            b.AppendNull();
            return;
        }
        switch (b, value)
        {
            case (NativeFixedWidthBuilder<int> i, int v): i.Append(v); break;
            case (NativeFixedWidthBuilder<long> l, long v): l.Append(v); break;
            case (NativeFixedWidthBuilder<float> f, float v): f.Append(v); break;
            case (NativeFixedWidthBuilder<double> f, double v): f.Append(v); break;
            case (NativeBooleanBuilder bo, bool v): bo.Append(v); break;
            case (NativeBinaryBuilder s, string v): s.AppendUtf8(v); break;
            case (NativeBinaryBuilder s, byte[] v): s.Append(v); break;
            case (NativeFixedSizeBinaryBuilder s, byte[] v): s.Append(v); break;
            case (NativeFixedWidthBuilder<Int128> d, IcebergDecimal v) when v.Scale == type.Scale: d.Append(v.Unscaled); break;
            default: throw new IcebergException($"A partition value {value} ({value.GetType().Name}) is not of the partition field's type {type}.");
        }
    }

    // ------------------------------------------------------------------ schemas

    /// <summary>The Arrow schema the batch of a struct's rows is built with (field ids in the metadata, for the Avro writer to match them by).</summary>
    internal static Schema ArrowSchema(IcebergStruct type) => new([.. type.Fields.Select(ArrowField)], null);

    private static Field ArrowField(IcebergField f) => ArrowFieldIds.With(new Field(f.Name, ArrowType(f.Type), !f.Required), f.Id);

    private static IArrowType ArrowType(IcebergType type) => type switch
    {
        // An empty tuple: Arrow has no struct of no fields (the Avro writer writes a null column as the empty record).
        IcebergStruct { Fields.Count: 0 } => NullType.Default,
        IcebergStruct s => new StructType([.. s.Fields.Select(ArrowField)]),
        IcebergList l => new ListType(ArrowFieldIds.With(new Field("element", ArrowType(l.Element), !l.ElementRequired), l.ElementId)),
        IcebergMap m => new ListType(new Field("entries", new StructType(
        [
            ArrowFieldIds.With(new Field("key", ArrowType(m.Key), false), m.KeyId),
            ArrowFieldIds.With(new Field("value", ArrowType(m.Value), !m.ValueRequired), m.ValueId),
        ]), false)),
        IcebergPrimitive p => p.Kind switch
        {
            PrimitiveKind.Boolean => BooleanType.Default,
            PrimitiveKind.Int => Int32Type.Default,
            PrimitiveKind.Long => Int64Type.Default,
            PrimitiveKind.Float => FloatType.Default,
            PrimitiveKind.Double => DoubleType.Default,
            PrimitiveKind.Date => Date32Type.Default,
            PrimitiveKind.Time => new Time64Type(TimeUnit.Microsecond),
            PrimitiveKind.Timestamp => new TimestampType(TimeUnit.Microsecond, (string?)null),
            PrimitiveKind.TimestampTz => new TimestampType(TimeUnit.Microsecond, "UTC"),
            PrimitiveKind.TimestampNs => new TimestampType(TimeUnit.Nanosecond, (string?)null),
            PrimitiveKind.TimestampTzNs => new TimestampType(TimeUnit.Nanosecond, "UTC"),
            PrimitiveKind.String => StringType.Default,
            PrimitiveKind.Binary => BinaryType.Default,
            PrimitiveKind.Fixed => new FixedSizeBinaryType(p.Length),
            PrimitiveKind.Uuid => new FixedSizeBinaryType(16),
            PrimitiveKind.Decimal => new Decimal128Type(p.Precision, p.Scale),
            _ => throw new IcebergException($"No manifest holds values of type {p}."),
        },
        _ => throw new IcebergException($"No manifest holds values of type {type}."),
    };

    /// <summary>
    /// The Avro schema of an Iceberg type as Java's <c>AvroSchemaUtil</c> converts it: structs as records named
    /// <c>r</c> and the id of their field (the root by <paramref name="name"/>), optional fields as <c>["null", T]</c>
    /// with a null default, maps of non-string keys as arrays of <c>k&lt;key&gt;_v&lt;value&gt;</c> records, decimals as
    /// <c>decimal_P_S</c> fixeds; a named type that comes again is the same schema.
    /// </summary>
    internal static AvroSchema ToAvro(IcebergType type, string name, Dictionary<string, AvroSchema> named)
    {
        return type switch
        {
            IcebergStruct s => S.Record(name, [.. s.Fields.Select(f => f.Required
                ? AvroField.Required(f.Name, ToAvro(f.Type, $"r{f.Id}", named), f.Id, doc: f.Doc)
                : AvroField.Optional(f.Name, ToAvro(f.Type, $"r{f.Id}", named), f.Id, f.Doc))]),
            IcebergList l => S.Array(Nullable(ToAvro(l.Element, $"r{l.ElementId}", named), l.ElementRequired), l.ElementId),
            IcebergMap { Key: IcebergPrimitive { Kind: PrimitiveKind.String } } m =>
                S.Map(Nullable(ToAvro(m.Value, $"r{m.ValueId}", named), m.ValueRequired), m.KeyId, m.ValueId),
            IcebergMap m => S.ArrayMap($"k{m.KeyId}_v{m.ValueId}", ToAvro(m.Key, $"r{m.KeyId}", named),
                Nullable(ToAvro(m.Value, $"r{m.ValueId}", named), m.ValueRequired), m.KeyId, m.ValueId),
            IcebergPrimitive p => p.Kind switch
            {
                PrimitiveKind.Boolean => S.Boolean,
                PrimitiveKind.Int => S.Int,
                PrimitiveKind.Long => S.Long,
                PrimitiveKind.Float => S.Float,
                PrimitiveKind.Double => S.Double,
                PrimitiveKind.Date => S.Date,
                PrimitiveKind.Time => S.TimeMicros,
                PrimitiveKind.Timestamp => S.TimestampMicros(adjustToUtc: false),
                PrimitiveKind.TimestampTz => S.TimestampMicros(adjustToUtc: true),
                PrimitiveKind.TimestampNs => S.TimestampNanos(adjustToUtc: false),
                PrimitiveKind.TimestampTzNs => S.TimestampNanos(adjustToUtc: true),
                PrimitiveKind.String => S.String,
                PrimitiveKind.Binary => S.Bytes,
                PrimitiveKind.Uuid => Named("uuid_fixed", () => S.UuidFixed("uuid_fixed")),
                PrimitiveKind.Fixed => Named($"fixed_{p.Length}", () => S.Fixed($"fixed_{p.Length}", p.Length)),
                PrimitiveKind.Decimal => Named($"decimal_{p.Precision}_{p.Scale}", () => S.DecimalFixed($"decimal_{p.Precision}_{p.Scale}", p.Precision, p.Scale)),
                _ => throw new IcebergException($"No manifest holds values of type {p}."),
            },
            _ => throw new IcebergException($"No manifest holds values of type {type}."),
        };

        AvroSchema Named(string typeName, Func<AvroSchema> make)
        {
            if (!named.TryGetValue(typeName, out AvroSchema? schema)) named[typeName] = schema = make();
            return schema;
        }
    }

    private static AvroSchema Nullable(AvroSchema schema, bool required) => required ? schema : S.Nullable(schema);

    private static byte[] Json(Action<Utf8JsonWriter> write)
    {
        using var buffer = new NativeBufferWriter(1024);
        using (var w = new Utf8JsonWriter(buffer, new JsonWriterOptions { Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping }))
            write(w);
        return buffer.WrittenSpan.ToArray();
    }

    private static byte[] Ascii(long value) => Encoding.ASCII.GetBytes(value.ToString(System.Globalization.CultureInfo.InvariantCulture));
}
