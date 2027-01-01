using System.Buffers.Binary;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;

/// <summary>What the files of a manifest are: data, or deletes (position or equality).</summary>
internal enum ManifestContent { Data = 0, Deletes = 1 }

/// <summary>An entry's status in its manifest.</summary>
internal enum EntryStatus { Existing = 0, Added = 1, Deleted = 2 }

/// <summary>What a content file holds.</summary>
internal enum FileContent { Data = 0, PositionDeletes = 1, EqualityDeletes = 2 }

/// <summary>A partition field's summary over a manifest's files: whether some value is null or NaN, and the bounds (binary single values).</summary>
internal sealed record FieldSummary(bool ContainsNull, bool? ContainsNan, byte[]? Lower, byte[]? Upper);

/// <summary>A manifest of a snapshot (an entry of its manifest list; the spec's "Manifest Lists").</summary>
internal sealed record ManifestFile(
    string Path,
    long Length,
    int SpecId,
    ManifestContent Content,
    long SequenceNumber,
    long MinSequenceNumber,
    long? AddedSnapshotId,
    int? AddedFiles,
    int? ExistingFiles,
    int? DeletedFiles,
    long? AddedRows,
    long? ExistingRows,
    long? DeletedRows,
    IReadOnlyList<FieldSummary>? Partitions,
    long? FirstRowId,
    byte[]? KeyMetadata = null);

/// <summary>A decimal partition value: the unscaled value and its scale.</summary>
internal readonly record struct IcebergDecimal(Int128 Unscaled, int Scale);

/// <summary>
/// A file a manifest lists (data or deletes) with its entry's status and sequence numbers (inherited from the
/// manifest when the entry leaves them null) and first row id (a live data file's inherited from the manifest's).
/// Partition values are by the manifest's spec, in field order: bool,
/// int (also dates, years, months, days, hours, buckets), long (times, timestamps), float, double, string, byte[]
/// (binary, fixed, uuid), <see cref="IcebergDecimal"/>; null for a null value.
/// </summary>
internal sealed record ContentFile
{
    public required EntryStatus Status { get; init; }
    public long? SnapshotId { get; init; }
    public required long DataSequenceNumber { get; init; }
    public required long FileSequenceNumber { get; init; }
    public required FileContent Content { get; init; }
    public required string FilePath { get; init; }
    public required string FileFormat { get; init; }
    public required int SpecId { get; init; }
    public required object?[] Partition { get; init; }
    public required long RecordCount { get; init; }
    public required long FileSizeInBytes { get; init; }
    public (int Id, long Value)[] ColumnSizes { get; init; } = [];
    public (int Id, long Value)[] ValueCounts { get; init; } = [];
    public (int Id, long Value)[] NullValueCounts { get; init; } = [];
    public (int Id, long Value)[] NanValueCounts { get; init; } = [];
    public (int Id, byte[] Value)[] LowerBounds { get; init; } = [];
    public (int Id, byte[] Value)[] UpperBounds { get; init; } = [];
    public long[]? SplitOffsets { get; init; }
    public int[]? EqualityIds { get; init; }
    public int? SortOrderId { get; init; }
    public long? FirstRowId { get; init; }
    public string? ReferencedDataFile { get; init; }
    public long? ContentOffset { get; init; }
    public long? ContentSizeInBytes { get; init; }
}

/// <summary>The format of a table's data or delete files: those this kernel reads and writes.</summary>
internal enum TableFileFormat
{
    Parquet,
    Avro,
    Orc,
}

/// <summary>What the formats of files are called.</summary>
internal static class TableFileFormats
{
    /// <summary>The ending of the files' names (<c>.parquet</c>, <c>.avro</c>, <c>.orc</c>).</summary>
    public static string Extension(this TableFileFormat format) => format switch
    {
        TableFileFormat.Avro => ".avro",
        TableFileFormat.Orc => ".orc",
        _ => ".parquet",
    };
}

/// <summary>
/// Reads manifest lists and manifests (Avro) by their writers' schemas, fields found by id, so that every format
/// version reads alike: fields a version lacks take their defaults (v1: content data, sequence numbers 0). An entry's
/// null data or file sequence number inherits the manifest's; a live data file's null first row id inherits the
/// manifest's plus the rows of the live data files before it in the manifest that inherit too (the spec's "Sequence
/// Number Inheritance" and "First Row ID Inheritance"; a deleted entry takes none, as Java's reader assigns them).
/// </summary>
internal static class ManifestReader
{
    /// <summary>The manifests a manifest list holds.</summary>
    /// <exception cref="IcebergException">The file is missing or not a manifest list.</exception>
    public static IReadOnlyList<ManifestFile> ReadList(IFileSystem fileSystem, string path) =>
        DualMode.Sync(ReadListAsync(fileSystem, path, async: false, default));

    /// <inheritdoc cref="ReadList"/>
    public static async ValueTask<IReadOnlyList<ManifestFile>> ReadListAsync(IFileSystem fileSystem, string path, bool async, CancellationToken cancellationToken) =>
        DecodeList(await FileAsync(fileSystem, path, "manifest list", async, cancellationToken).ConfigureAwait(false), path);

    private static List<ManifestFile> DecodeList(FileBytes bytes, string path)
    {
        List<ManifestFile> manifests = [];
        foreach (RecordBatch batch in Batches(bytes, path, "manifest list"))
        {
            using (batch)
            {
                Schema schema = batch.Schema;
                IArrowArray Col(int id) => batch.Column(Index(schema.FieldsList, id) ?? throw Missing(path, id));
                IArrowArray? Opt(int id) => Index(schema.FieldsList, id) is int i ? batch.Column(i) : null;
                IArrowArray manifestPath = Col(500), length = Col(501), spec = Col(502);
                IArrowArray? content = Opt(517), seq = Opt(515), minSeq = Opt(516), added = Opt(503), partitions = Opt(507), firstRow = Opt(520), key = Opt(519);
                IArrowArray? addedFiles = Opt(504), existingFiles = Opt(505), deletedFiles = Opt(506), addedRows = Opt(512), existingRows = Opt(513), deletedRows = Opt(514);
                for (int r = 0; r < batch.Length; r++)
                {
                    manifests.Add(new ManifestFile(
                        String(manifestPath, r) ?? throw Missing(path, 500), Long(length, r) ?? 0, (int)(Long(spec, r) ?? 0),
                        (ManifestContent)(Long(content, r) ?? 0), Long(seq, r) ?? 0, Long(minSeq, r) ?? 0, Long(added, r),
                        (int?)Long(addedFiles, r), (int?)Long(existingFiles, r), (int?)Long(deletedFiles, r),
                        Long(addedRows, r), Long(existingRows, r), Long(deletedRows, r), Summaries(partitions, r), Long(firstRow, r), Bytes(key, r)));
                }
            }
        }
        return manifests;
    }

    /// <summary>
    /// The manifests of a snapshot: its list's, or (format version 1) those it names inline, each of the spec its header
    /// names (0 when it names none).
    /// </summary>
    /// <exception cref="IcebergException">A file is missing or not a manifest (list).</exception>
    public static async ValueTask<IReadOnlyList<ManifestFile>> OfSnapshotAsync(IFileSystem fileSystem, Snapshot snapshot, bool async,
        CancellationToken cancellationToken)
    {
        if (snapshot.ManifestList is { } list) return await ReadListAsync(fileSystem, list, async, cancellationToken).ConfigureAwait(false);
        List<ManifestFile> manifests = [];
        foreach (string m in snapshot.Manifests ?? [])
            manifests.Add(Inline(m, await HeaderSpecIdAsync(fileSystem, m, async, cancellationToken).ConfigureAwait(false) ?? 0));
        return manifests;
    }

    /// <summary>The manifests a v1 snapshot lists inline (no manifest list): what each one's header and entries tell.</summary>
    public static ManifestFile Inline(string path, int specId) =>
        new(path, 0, specId, ManifestContent.Data, 0, 0, null, null, null, null, null, null, null, null, null);

    /// <summary>
    /// The entries of <paramref name="manifest"/>, deleted ones included (scans leave them out), their sequence numbers
    /// inherited where the entries leave them null.
    /// </summary>
    /// <param name="fileSystem">The table's files.</param>
    /// <param name="manifest">The manifest.</param>
    /// <param name="metadata">
    /// The table: partition values are read as the types it binds the manifest's spec to (Java binds a table's specs to
    /// its current schema: an int source widened to long reads its old int values as longs, a float's as doubles), so
    /// that files written before and after a widening are of one partition. Null: as the manifest holds them.
    /// </param>
    /// <exception cref="IcebergException">The file is missing or not a manifest.</exception>
    public static IReadOnlyList<ContentFile> ReadEntries(IFileSystem fileSystem, ManifestFile manifest, TableMetadata? metadata = null) =>
        DualMode.Sync(ReadEntriesAsync(fileSystem, manifest, metadata, async: false, default));

    /// <inheritdoc cref="ReadEntries"/>
    public static async ValueTask<IReadOnlyList<ContentFile>> ReadEntriesAsync(IFileSystem fileSystem, ManifestFile manifest, TableMetadata? metadata, bool async,
        CancellationToken cancellationToken) =>
        DecodeEntries(await FileAsync(fileSystem, manifest.Path, "manifest", async, cancellationToken).ConfigureAwait(false), manifest,
            metadata is null ? null : SourceTypes(metadata, manifest.SpecId));

    /// <summary>
    /// The types an identity or truncate field of a spec takes its values in: its source's in the current schema, else
    /// in the last schema that has it; null for the other transforms (their values never widen) and for a field the
    /// table cannot type (its spec or source column unknown to the metadata: its values are read as they are).
    /// </summary>
    private static IcebergPrimitive?[]? SourceTypes(TableMetadata metadata, int specId) =>
        metadata.Specs.FirstOrDefault(s => s.SpecId == specId) is { } spec
            ? [.. spec.Fields.Select(f => f.Transform.Kind is TransformKind.Identity or TransformKind.Truncate ? SourceType(metadata, f.SourceIds[0]) : null)]
            : null;

    private static IcebergPrimitive? SourceType(TableMetadata metadata, int id) =>
        (metadata.CurrentSchema.FindField(id) ?? metadata.Schemas.OrderByDescending(static s => s.SchemaId).Select(s => s.FindField(id)).FirstOrDefault(static f => f is not null))?.Type
            as IcebergPrimitive;

    private static List<ContentFile> DecodeEntries(FileBytes bytes, ManifestFile manifest, IcebergPrimitive?[]? partitionTypes)
    {
        List<ContentFile> files = [];
        long inheritedRows = 0; // the rows of the data files before, whose first row ids are inherited
        foreach (RecordBatch batch in Batches(bytes, manifest.Path, "manifest"))
        {
            using (batch)
            {
                string path = manifest.Path;
                Schema schema = batch.Schema;
                IArrowArray status = batch.Column(Index(schema.FieldsList, 0) ?? throw Missing(path, 0));
                IArrowArray? snapshot = Index(schema.FieldsList, 1) is int si ? batch.Column(si) : null;
                IArrowArray? seq = Index(schema.FieldsList, 3) is int qi ? batch.Column(qi) : null;
                IArrowArray? fileSeq = Index(schema.FieldsList, 4) is int fi ? batch.Column(fi) : null;
                var dataFile = batch.Column(Index(schema.FieldsList, 2) ?? throw Missing(path, 2)) as StructArray
                               ?? throw new IcebergException($"The manifest '{path}' is not valid: its data_file (field 2) is not a record.");
                var dataType = (StructType)dataFile.Data.DataType;
                IReadOnlyList<IArrowArray> children = dataFile.Fields; // aligned with the parent's rows
                IArrowArray? Child(int id) => Index(dataType.Fields, id) is int i ? children[i] : null;
                IArrowArray filePath = Child(100) ?? throw Missing(path, 100), format = Child(101) ?? throw Missing(path, 101);
                // An unpartitioned spec's empty partition tuple reads as a null column (Arrow has no empty struct).
                IArrowArray partition = Child(102) ?? throw Missing(path, 102);
                IArrowArray records = Child(103) ?? throw Missing(path, 103), size = Child(104) ?? throw Missing(path, 104);
                IArrowArray? content = Child(134), columnSizes = Child(108), valueCounts = Child(109), nullCounts = Child(110), nanCounts = Child(137),
                    lower = Child(125), upper = Child(128), splits = Child(132), equality = Child(135), sortOrder = Child(140), firstRow = Child(142),
                    referenced = Child(143), offset = Child(144), contentSize = Child(145);
                IReadOnlyList<IArrowArray> partitionValues = partition is StructArray tuple ? tuple.Fields : [];
                for (int r = 0; r < batch.Length; r++)
                {
                    var entryStatus = (EntryStatus)(Long(status, r) ?? 0);
                    var fileContent = (FileContent)(Long(content, r) ?? 0);
                    long recordCount = Long(records, r) ?? 0;
                    long? rowId = Long(firstRow, r);
                    // A deleted entry takes no ids (Java's reader skips it; the list assigned ids to live rows only).
                    if (rowId is null && fileContent == FileContent.Data && entryStatus != EntryStatus.Deleted && manifest.FirstRowId is long first)
                    {
                        rowId = first + inheritedRows;
                        inheritedRows += recordCount;
                    }
                    files.Add(new ContentFile
                    {
                        Status = entryStatus,
                        SnapshotId = Long(snapshot, r) ?? (entryStatus == EntryStatus.Added ? manifest.AddedSnapshotId : null),
                        DataSequenceNumber = Long(seq, r) ?? manifest.SequenceNumber, // v1: the manifest's 0
                        FileSequenceNumber = Long(fileSeq, r) ?? manifest.SequenceNumber,
                        Content = fileContent,
                        FilePath = String(filePath, r) ?? throw Missing(path, 100),
                        FileFormat = String(format, r) ?? "PARQUET",
                        SpecId = manifest.SpecId,
                        Partition = PartitionTuple(partitionValues, r, partitionTypes),
                        RecordCount = recordCount,
                        FileSizeInBytes = Long(size, r) ?? 0,
                        ColumnSizes = LongMap(columnSizes, r),
                        ValueCounts = LongMap(valueCounts, r),
                        NullValueCounts = LongMap(nullCounts, r),
                        NanValueCounts = LongMap(nanCounts, r),
                        LowerBounds = BytesMap(lower, r),
                        UpperBounds = BytesMap(upper, r),
                        SplitOffsets = LongList(splits, r),
                        EqualityIds = LongList(equality, r) is { } ids ? [.. ids.Select(i => (int)i)] : null,
                        SortOrderId = (int?)Long(sortOrder, r),
                        FirstRowId = rowId,
                        ReferencedDataFile = String(referenced, r),
                        ContentOffset = Long(offset, r),
                        ContentSizeInBytes = Long(contentSize, r),
                    });
                }
            }
        }
        return files;
    }

    /// <summary>The partition spec id a manifest's header names (v1 manifests listed inline carry it there), or null.</summary>
    public static int? HeaderSpecId(IFileSystem fileSystem, string path) => DualMode.Sync(HeaderSpecIdAsync(fileSystem, path, async: false, default));

    /// <inheritdoc cref="HeaderSpecId"/>
    public static async ValueTask<int?> HeaderSpecIdAsync(IFileSystem fileSystem, string path, bool async, CancellationToken cancellationToken)
    {
        using FileBytes bytes = await FileAsync(fileSystem, path, "manifest", async, cancellationToken).ConfigureAwait(false);
        using AvroReader reader = Open(bytes, path, "manifest");
        return reader.Metadata.TryGetValue("partition-spec-id", out byte[]? id)
            && int.TryParse(id, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out int specId)
            ? specId : null;
    }

    /// <summary>A manifest (list) read whole into native memory: the decoding then needs no more reads.</summary>
    private static async ValueTask<FileBytes> FileAsync(IFileSystem fileSystem, string path, string what, bool async, CancellationToken cancellationToken) =>
        await fileSystem.ReadFileAsync(path, async, cancellationToken).ConfigureAwait(false)
        ?? throw new IcebergException($"The {what} '{path}' does not exist.");

    /// <summary>The Avro reader of a manifest (list); a file that is not valid Avro is an <see cref="IcebergException"/>.</summary>
    private static AvroReader Open(FileBytes bytes, string path, string what)
    {
        try
        {
            return AvroReader.Open(bytes.Memory);
        }
        catch (Exception e) when (e is FormatException or InvalidDataException or NotSupportedException)
        {
            throw NotAvro(path, what, e);
        }
    }

    private static IcebergException NotAvro(string path, string what, Exception e) => new($"The {what} '{path}' is not valid Avro: {e.Message}", e);

    /// <summary>
    /// The batches of a manifest (list) read whole; disposes <paramref name="bytes"/> once read. A block that is not
    /// valid Avro is an <see cref="IcebergException"/> too.
    /// </summary>
    private static IEnumerable<RecordBatch> Batches(FileBytes bytes, string path, string what)
    {
        AvroReader reader;
        try
        {
            reader = Open(bytes, path, what);
        }
        catch
        {
            bytes.Dispose();
            throw;
        }
        using (bytes)
        using (reader)
        using (IEnumerator<RecordBatch> batches = reader.ReadBatches().GetEnumerator())
        {
            while (true)
            {
                try
                {
                    if (!batches.MoveNext()) yield break;
                }
                catch (Exception e) when (e is FormatException or InvalidDataException or NotSupportedException)
                {
                    throw NotAvro(path, what, e);
                }
                yield return batches.Current;
            }
        }
    }

    /// <summary>The index of the field of id <paramref name="id"/>, or null.</summary>
    private static int? Index(IReadOnlyList<Field> fields, int id)
    {
        for (int i = 0; i < fields.Count; i++)
        {
            if (ArrowFieldIds.Of(fields[i]) == id) return i;
        }
        return null;
    }

    private static IcebergException Missing(string path, int id) => new($"The manifest file '{path}' has no field of id {id}.");

    private static long? Long(IArrowArray? array, int row) => array switch
    {
        null => null,
        _ when array.IsNull(row) => null,
        Int32Array a => a.GetValue(row),
        Int64Array a => a.GetValue(row),
        _ => throw new IcebergException($"A manifest field holds {array.Data.DataType.Name}, not an integer."),
    };

    private static string? String(IArrowArray? array, int row) => array switch
    {
        null => null,
        _ when array.IsNull(row) => null,
        StringArray a => a.GetString(row),
        StringViewArray a => a.GetString(row),
        _ => throw new IcebergException($"A manifest field holds {array.Data.DataType.Name}, not a string."),
    };

    private static byte[]? Bytes(IArrowArray? array, int row) => array switch
    {
        null => null,
        _ when array.IsNull(row) => null,
        BinaryArray a => a.GetBytes(row).ToArray(),
        FixedSizeBinaryArray a => a.GetBytes(row).ToArray(),
        _ => throw new IcebergException($"A manifest field holds {array.Data.DataType.Name}, not bytes."),
    };

    private static bool? Bool(IArrowArray? array, int row) => array switch
    {
        null => null,
        _ when array.IsNull(row) => null,
        BooleanArray a => a.GetValue(row),
        _ => throw new IcebergException($"A manifest field holds {array.Data.DataType.Name}, not a boolean."),
    };

    private static (int, long)[] LongMap(IArrowArray? array, int row)
    {
        if (array is not MapArray map || map.IsNull(row)) return [];
        int start = map.ValueOffsets[row], end = map.ValueOffsets[row + 1];
        var result = new (int, long)[end - start];
        for (int i = start; i < end; i++) result[i - start] = ((int)Long(map.Keys, i)!, Long(map.Values, i) ?? 0);
        return result;
    }

    private static (int, byte[])[] BytesMap(IArrowArray? array, int row)
    {
        if (array is not MapArray map || map.IsNull(row)) return [];
        int start = map.ValueOffsets[row], end = map.ValueOffsets[row + 1];
        var result = new (int, byte[])[end - start];
        for (int i = start; i < end; i++) result[i - start] = ((int)Long(map.Keys, i)!, Bytes(map.Values, i) ?? []);
        return result;
    }

    private static long[]? LongList(IArrowArray? array, int row)
    {
        if (array is not ListArray list || list.IsNull(row)) return null;
        int start = list.ValueOffsets[row], end = list.ValueOffsets[row + 1];
        var result = new long[end - start];
        for (int i = start; i < end; i++) result[i - start] = Long(list.Values, i) ?? 0;
        return result;
    }

    private static FieldSummary[]? Summaries(IArrowArray? array, int row)
    {
        // Summaries are a hint: a list of other items tells nothing.
        if (array is not ListArray { Values: StructArray items } list || list.IsNull(row)) return null;
        var type = (StructType)items.Data.DataType;
        IReadOnlyList<IArrowArray> fields = items.Fields;
        IArrowArray? F(int id) => Index(type.Fields, id) is int i ? fields[i] : null;
        IArrowArray? containsNull = F(509), containsNan = F(518), lower = F(510), upper = F(511);
        int start = list.ValueOffsets[row], end = list.ValueOffsets[row + 1];
        var result = new FieldSummary[end - start];
        for (int i = start; i < end; i++)
            result[i - start] = new FieldSummary(Bool(containsNull, i) ?? true, Bool(containsNan, i), Bytes(lower, i), Bytes(upper, i));
        return result;
    }

    /// <summary>A row's partition tuple, each value of its field's type in <paramref name="types"/> (null: as read).</summary>
    private static object?[] PartitionTuple(IReadOnlyList<IArrowArray> values, int row, IcebergPrimitive?[]? types)
    {
        var tuple = new object?[values.Count];
        for (int i = 0; i < tuple.Length; i++)
        {
            object? value = PartitionValue(values[i], row);
            // Widened as Java's Avro reader promotes them (a decimal's unscaled value and scale stay as they are).
            tuple[i] = (value, types is not null && i < types.Length ? types[i] : null) switch
            {
                (int v, IcebergPrimitive { Kind: PrimitiveKind.Long }) => (long)v,
                (float v, IcebergPrimitive { Kind: PrimitiveKind.Double }) => (double)v,
                _ => value,
            };
        }
        return tuple;
    }

    /// <summary>A partition value as <see cref="ContentFile.Partition"/> holds it.</summary>
    private static object? PartitionValue(IArrowArray array, int row)
    {
        if (array.IsNull(row)) return null;
        return array switch
        {
            BooleanArray a => a.GetValue(row),
            Int32Array a => a.GetValue(row),
            Date32Array a => a.Values[row],
            Int64Array a => a.GetValue(row),
            TimestampArray a => a.Values[row],
            Time64Array a => a.Values[row],
            Time32Array a => (long)a.Values[row] * 1000, // millis: Iceberg times are microseconds
            FloatArray a => a.GetValue(row),
            DoubleArray a => a.GetValue(row),
            StringArray a => a.GetString(row),
            BinaryArray a => a.GetBytes(row).ToArray(),
            // Decimal arrays are fixed-size binary arrays in Apache.Arrow: before those.
            Decimal128Array a => new IcebergDecimal(Kaminari.Sazanami.Arrow.Compute.ArrowBytes.Unscaled(a, row),
                ((Decimal128Type)a.Data.DataType).Scale),
            Decimal64Array a => new IcebergDecimal(BinaryPrimitives.ReadInt64LittleEndian(a.ValueBuffer.Span.Slice((a.Offset + row) * 8, 8)),
                ((Decimal64Type)a.Data.DataType).Scale),
            Decimal32Array a => new IcebergDecimal(BinaryPrimitives.ReadInt32LittleEndian(a.ValueBuffer.Span.Slice((a.Offset + row) * 4, 4)),
                ((Decimal32Type)a.Data.DataType).Scale),
            FixedSizeBinaryArray a => a.GetBytes(row).ToArray(),
            _ => throw new IcebergException($"A partition value of type {array.Data.DataType.Name} is not one Iceberg writes."),
        };
    }
}
