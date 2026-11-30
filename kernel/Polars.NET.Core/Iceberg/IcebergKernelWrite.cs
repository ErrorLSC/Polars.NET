using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files;
using Apache.Arrow;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Helpers;
using Polars.NET.Core.Wrappers;

namespace Polars.NET.Core.Iceberg;

/// <summary>What a write does with a table that is there already (one that is not is created).</summary>
public enum IcebergKernelWriteMode
{
    /// <summary>Adds the rows to the table.</summary>
    Append,
    /// <summary>Replaces the table's rows (or those <c>overwriteWhere</c> matches).</summary>
    Overwrite,
    /// <summary>Replaces the partitions the rows fall into.</summary>
    OverwritePartitions,
    /// <summary>Refuses to write.</summary>
    ErrorIfExists,
    /// <summary>Writes nothing.</summary>
    Ignore,
}

/// <summary>
/// Writes Apache Iceberg tables at a path (as Iceberg's Hadoop catalog keeps them: <c>metadata/vN.metadata.json</c>
/// and <c>version-hint.text</c>) with Polars.NET's own Iceberg kernel, format version 2.
/// </summary>
public static class IcebergKernelWrite
{
    /// <summary>The properties Iceberg keeps for itself (they describe the metadata, not settings of the table).</summary>
    private static readonly string[] Reserved =
    [
        "uuid", "snapshot-count", "current-snapshot-id", "current-snapshot-summary", "current-snapshot-timestamp-ms", "current-schema",
        "default-partition-spec", "default-sort-order",
    ];

    /// <summary>Creates an empty table of format version 2.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="schema">Its columns (every one optional, as Iceberg reads Polars' columns).</param>
    /// <param name="partitionColumns">The partition fields' source columns (dotted for a struct's field); null for none.</param>
    /// <param name="partitionTransforms">Their transforms, as the spec writes them (<c>bucket[16]</c>).</param>
    /// <param name="partitionNames">Their names.</param>
    /// <param name="properties">Table properties; <c>format-version</c> may only be 2.</param>
    /// <param name="cloud">Cloud settings for a cloud URL; null for a local table.</param>
    /// <exception cref="IcebergException">A table exists there, a column's type has no Iceberg type this writer writes,
    /// the partitioning is not valid, or a property is reserved.</exception>
    public static void CreateTable(
        string location, SchemaHandle schema, string[]? partitionColumns, string[]? partitionTransforms, string[]? partitionNames,
        IReadOnlyDictionary<string, string>? properties, CloudArgs? cloud)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(location);
        ArgumentNullException.ThrowIfNull(schema);
        (IcebergSchema table, int lastColumnId) = NewTables.AssignIds(Columns(schema));
        PartitionSpec spec = NewTables.Spec(table, Partitioning(partitionColumns, partitionTransforms, partitionNames));
        Dictionary<string, string> settings = NewProperties(properties);

        using IcebergKernelDml.Table t = Open(location, cloud);
        {
            PathTables.Create(t.Store, new NewTableMetadata(Guid.NewGuid().ToString(), t.Root, table, lastColumnId, spec, new SortOrder(0, []), settings,
                DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()), location);
        }
    }

    /// <summary>
    /// Writes rows to the table at a path (format version 2), creating it from the rows' columns (and
    /// <paramref name="partitionColumns"/>, <paramref name="properties"/>) when there is none. The rows are aligned to the
    /// table's columns by name: a column the rows lack is null (refused for a required one), one the table lacks is
    /// refused, and each is cast to its column's type where no value can change (int to long, float to double, a wider
    /// decimal); other types are refused. The data files are written by the managed Parquet writer (field ids, the
    /// table's compression, cut at <c>write.target-file-size-bytes</c>), their metrics read from their footers, and the
    /// files committed as one snapshot: appended, replacing every row (<see cref="IcebergKernelWriteMode.Overwrite"/>),
    /// the rows <paramref name="overwriteWhere"/> matches (the rows written must match it too), or the partitions the
    /// rows fall into (<see cref="IcebergKernelWriteMode.OverwritePartitions"/>; the table's current partitioning).
    /// </summary>
    /// <param name="rows">The rows (consumed).</param>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="mode">What to do with a table that is there.</param>
    /// <param name="overwriteWhere">With <see cref="IcebergKernelWriteMode.Overwrite"/>, the rows replaced (a row for which
    /// it is null is kept); null replaces every row. Consumed.</param>
    /// <param name="partitionColumns">A new table's partition fields' source columns; must be the table's when it is there.</param>
    /// <param name="partitionTransforms">Their transforms.</param>
    /// <param name="partitionNames">Their names.</param>
    /// <param name="properties">A new table's properties; refused when the table is there.</param>
    /// <param name="cloud">Cloud settings for a cloud URL; null for a local table.</param>
    /// <exception cref="ArgumentException"><paramref name="overwriteWhere"/> is given with another mode than Overwrite.</exception>
    /// <exception cref="IcebergException">The table is there (with <see cref="IcebergKernelWriteMode.ErrorIfExists"/>), is
    /// not one this writer writes (another format version, a catalog's), the rows do not fit its columns (or do not
    /// match <paramref name="overwriteWhere"/>), or the commit failed.</exception>
    public static void Write(
        LazyFrameHandle rows, string location, IcebergKernelWriteMode mode, ExprHandle? overwriteWhere, string[]? partitionColumns,
        string[]? partitionTransforms, string[]? partitionNames, IReadOnlyDictionary<string, string>? properties, CloudArgs? cloud)
    {
        ArgumentNullException.ThrowIfNull(rows);
        LazyFrameHandle? owned = rows;
        try
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(location);
            if (overwriteWhere is not null && mode != IcebergKernelWriteMode.Overwrite)
                throw new ArgumentException($"overwriteWhere replaces rows: it is given with the save mode Overwrite, not {mode}.", nameof(overwriteWhere));
            NewPartitionField[] partitioning = Partitioning(partitionColumns, partitionTransforms, partitionNames);
            using IcebergKernelDml.Table t = Open(location, cloud);
            {
                PathTable? table = PathCommits.Load(t.Store, t.Root);
                try
                {
                    bool created = table is null;
                    if (table is not null)
                    {
                        if (mode == IcebergKernelWriteMode.ErrorIfExists) throw new IcebergException($"An Iceberg table exists at {location} already.");
                        if (mode == IcebergKernelWriteMode.Ignore) return;
                        CheckDefinition(table.Metadata, partitioning, properties, location);
                    }
                    else
                    {
                        using (SchemaHandle schema = PolarsWrapper.GetLazySchema(rows))
                        {
                            (IcebergSchema made, int lastColumnId) = NewTables.AssignIds(Columns(schema));
                            PathTables.Create(t.Store, new NewTableMetadata(Guid.NewGuid().ToString(), t.Root, made, lastColumnId,
                                NewTables.Spec(made, partitioning), new SortOrder(0, []), NewProperties(properties),
                                DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()), location);
                        }
                        table = PathCommits.Load(t.Store, t.Root)!;
                    }
                    owned = null;
                    using var target = new PathTarget(t.Store, table, t.Root);
                    Commit(t, target, rows, created ? IcebergKernelWriteMode.Append : mode, overwriteWhere);
                }
                finally
                {
                    table?.Dispose();
                }
            }
        }
        finally
        {
            owned?.Dispose();
            overwriteWhere?.Dispose();
        }
    }

    /// <summary>
    /// Deletes the rows of the table at a path that <paramref name="predicate"/> matches (a row for which it is null is
    /// kept), copy-on-write: a data file whose every row matches is removed, one holding some is written again without
    /// them, as one snapshot (<c>delete</c>, or <c>overwrite</c> when a file was written again). When no row matches,
    /// nothing is committed.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="predicate">The rows to delete, over the table's columns (consumed).</param>
    /// <param name="cloud">Cloud settings for a cloud URL; null for a local table.</param>
    /// <exception cref="IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="IcebergException">The table is not one this writer writes, or the commit failed.</exception>
    public static void Delete(string location, ExprHandle predicate, CloudArgs? cloud)
    {
        ArgumentNullException.ThrowIfNull(predicate);
        try
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(location);
            using IcebergKernelDml.Table t = Open(location, cloud);
            using PathTable table = PathCommits.Load(t.Store, t.Root) ?? throw new IcebergTableNotFoundException($"No Iceberg table is at {location}.");
            using var target = new PathTarget(t.Store, table, t.Root);
            IcebergKernelDml.ReplaceRows(t, target, predicate, [], operation: null);
        }
        finally
        {
            predicate.Dispose();
        }
    }

    /// <summary>
    /// Writes <paramref name="rows"/> (consumed) to the table <paramref name="target"/> holds and commits them as
    /// <paramref name="mode"/> says (Append, ErrorIfExists and Ignore append: the table's existence was dealt with);
    /// <paramref name="overwriteWhere"/> not consumed. The data files written are removed when the commit fails, unless
    /// whether it took is not known.
    /// </summary>
    internal static void Commit(IcebergKernelDml.Table t, ICommitTarget target, LazyFrameHandle rows, IcebergKernelWriteMode mode, ExprHandle? overwriteWhere)
    {
        TableMetadata m = target.Metadata;
        List<ContentFile> files = WriteDataFiles(t, m, rows, overwriteWhere is null ? null : PolarsWrapper.CloneExpr(overwriteWhere));
        try
        {
            TableLocations locations = TableLocations.Of(m);
            IWritableFileSystem store = t.Files(locations);
            if (mode is IcebergKernelWriteMode.Append or IcebergKernelWriteMode.ErrorIfExists or IcebergKernelWriteMode.Ignore)
            {
                if (files.Count > 0) PathCommits.Commit(target, store, locations, new SnapshotChange { Added = files });
            }
            else if (overwriteWhere is not null)
            {
                IcebergKernelDml.ReplaceRows(t, target, overwriteWhere, files, "overwrite");
            }
            else if (mode == IcebergKernelWriteMode.Overwrite)
            {
                PathCommits.Commit(target, store, locations, new SnapshotChange { Operation = "overwrite", Added = files, Removes = static _ => true });
            }
            else if (files.Count > 0)
            {
                PathCommits.Commit(target, store, locations, ReplacePartitions(m, files));
            }
        }
        catch (Exception e) when (e is not IcebergCommitStateUnknownException)
        {
            DeleteDataFiles(t, m, files);
            throw;
        }
    }

    /// <summary>
    /// The partitions of <paramref name="files"/> replaced by them (Java's ReplacePartitions): the data files of the
    /// table's current partitioning in those partitions removed (an unpartitioned table's every file), re-chosen on the
    /// table as each attempt of the commit finds it.
    /// </summary>
    private static SnapshotChange ReplacePartitions(TableMetadata m, List<ContentFile> files)
    {
        PartitionSpec spec = m.Spec(m.DefaultSpecId);
        if (spec.Fields.Count == 0)
            return new SnapshotChange { Operation = "overwrite", Added = files, Removes = static _ => true, ReplacePartitions = true };
        HashSet<string> partitions = [.. files.Select(static f => PartitionKey(f.Partition))];
        return new SnapshotChange
        {
            Operation = "overwrite", Added = files, ReplacePartitions = true,
            Removes = f => f.SpecId == spec.SpecId && partitions.Contains(PartitionKey(f.Partition)),
        };

        static string PartitionKey(object?[] values) => string.Join("\u0001", values.Select(static v => v switch
        {
            null => "\u0000",
            byte[] b => "b" + Convert.ToHexString(b),
            float f => "f" + BitConverter.SingleToInt32Bits(f).ToString(System.Globalization.CultureInfo.InvariantCulture),
            double d => "d" + BitConverter.DoubleToInt64Bits(d).ToString(System.Globalization.CultureInfo.InvariantCulture),
            IFormattable x => x.GetType().Name + x.ToString(null, System.Globalization.CultureInfo.InvariantCulture),
            _ => v.GetType().Name + v,
        }));
    }

    /// <summary>Refuses a definition given for a table that is there and differs from its own.</summary>
    internal static void CheckDefinition(TableMetadata m, NewPartitionField[] partitioning, IReadOnlyDictionary<string, string>? properties, string location)
    {
        if (properties is { Count: > 0 })
            throw new IcebergException($"Table properties are set when a table is created; the table at {location} is there already.");
        if (partitioning.Length == 0) return;
        PartitionSpec asked = NewTables.Spec(m.CurrentSchema, partitioning);
        PartitionSpec own = m.Spec(m.DefaultSpecId);
        bool same = asked.Fields.Count == own.Fields.Count && asked.Fields.Zip(own.Fields).All(static p =>
            p.First.SourceIds.SequenceEqual(p.Second.SourceIds) && p.First.Transform.Kind == p.Second.Transform.Kind
            && p.First.Transform.Parameter == p.Second.Transform.Parameter && p.First.Name == p.Second.Name);
        if (!same)
            throw new IcebergException($"The table at {location} is partitioned by [{string.Join(", ", own.Fields.Select(f => f.Transform.Text + " " + f.Name))}], "
                                       + "not as the write asks; leave the partitioning out to write into the table as it is.");
    }

    /// <summary>
    /// Writes the rows' data files for the table (aligned to its columns, partitioned by its current spec), their
    /// metrics read from their footers; the files written are removed when this throws. With
    /// <paramref name="mustMatch"/> (consumed), a row it does not match (false or null) is refused.
    /// </summary>
    /// <param name="rows">The rows (consumed).</param>
    internal static List<ContentFile> WriteDataFiles(IcebergKernelDml.Table t, TableMetadata m, LazyFrameHandle rows, ExprHandle? mustMatch)
    {
        string location = t.Location;
        TableLocations locations = TableLocations.Of(m);
        IWritableFileSystem store = t.Files(locations);
        // Each file's location, by its path in the store (paths are named one at a time).
        Dictionary<string, string> locationOf = new(StringComparer.Ordinal);
        IcebergSchema schema = m.CurrentSchema;
        PartitionSpec spec = m.Spec(m.DefaultSpecId);
        int trailing = mustMatch is null ? 0 : 1;
        LazyFrameHandle shaped;
        try
        {
            shaped = Aligned(rows, schema, location);
            // The rows' match, as a last column that is checked, not written.
            if (mustMatch is not null)
            {
                ExprHandle check = mustMatch;
                mustMatch = null;
                shaped = PolarsWrapper.LazyWithColumns(shaped, [PolarsWrapper.Alias(PolarsWrapper.FillNull(check, PolarsWrapper.Lit(false)), MatchColumn)]);
            }
        }
        finally
        {
            mustMatch?.Dispose();
        }
        Action<RecordBatch>? inspect = trailing == 1 ? chunk => CheckMatched(chunk, location) : null;
        KernelWriteOptions options = WriteOptions(m.Properties);
        string writeId = Guid.NewGuid().ToString();
        // The table's data file format (write.format.default): Parquet, or Avro as Iceberg's Java library writes it.
        bool avro = DataFormat(m.Properties, $"The table at {location}") == "avro";
        DatasetFileFormat? format = avro ? AvroFormat(schema, m.Properties) : null;
        string extension = avro ? ".avro" : ".parquet";
        // Each file's partition values, by its path (paths are named one at a time).
        Dictionary<string, object?[]> partitionOf = new(StringComparer.Ordinal);
        ManagedSink.SinkResult sunk;
        if (spec.Fields.Count == 0)
        {
            sunk = ManagedSink.Sink<object?>(store, shaped, [], false, exported => WriterSchema(exported, schema),
                static _ => null, (_, index) => Named(null, $"{index:D5}-0-{writeId}-00001{extension}"), options, TargetFileSize(m.Properties), inspect, trailing,
                format);
        }
        else
        {
            var keys = new PartitionKeys(spec, schema);
            sunk = ManagedSink.SinkKeyed(store, shaped, keys.Count, keys.Compute, row => keys.Values(row.Keys, row.Row),
                exported => WriterSchema(exported, schema), PathFor, options, TargetFileSize(m.Properties), inspect, trailing, format);

            string PathFor(object?[] values, long index)
            {
                string relative = Named(keys.PathOf(values), $"{index:D5}-0-{writeId}-00001{extension}");
                partitionOf[relative] = values;
                return relative;
            }
        }
        List<ContentFile> files = [];
        try
        {
            var config = new MetricsConfig(schema, m.Properties);
            foreach (ManagedSink.Written file in sunk.Files)
            {
                object?[] partition = partitionOf.GetValueOrDefault(file.Relative) ?? [];
                files.Add(file.Footer is { } footer
                    ? DataFileMetrics.Of(locationOf[file.Relative], file.Size, footer.Metadata.Thrift!, schema, config, partition, spec.SpecId, footer.Exact)
                    : AvroDataFiles.Of(locationOf[file.Relative], file.Size, file.Rows, partition, spec.SpecId));
            }
            return files;
        }
        catch
        {
            foreach (ManagedSink.Written file in sunk.Files) store.Delete(file.Relative);
            throw;
        }
        finally
        {
            foreach (ManagedSink.Written file in sunk.Files) file.Footer?.Dispose();
        }

        // A new data file's path in the store, its location noted.
        string Named(string? partitionPath, string fileName)
        {
            string at = locations.DataFile(partitionPath, fileName), relative = locations.Relative(at);
            lock (locationOf) locationOf[relative] = at;
            return relative;
        }
    }

    /// <summary>Removes data files this write made (they are not the table's).</summary>
    internal static void DeleteDataFiles(IcebergKernelDml.Table t, TableMetadata m, IEnumerable<ContentFile> files)
    {
        TableLocations locations = TableLocations.Of(m);
        IWritableFileSystem store = t.Files(locations);
        foreach (ContentFile file in files) store.Delete(locations.Relative(file.FilePath));
    }

    /// <summary>The last column of rows written with overwriteWhere: whether the row matches it.</summary>
    private const string MatchColumn = "__iceberg_overwrite_matches";

    /// <summary>Refuses a chunk of the rows holding one that overwriteWhere does not match (its last column).</summary>
    private static void CheckMatched(RecordBatch chunk, string location)
    {
        var matches = (Apache.Arrow.BooleanArray)chunk.Column(chunk.ColumnCount - 1);
        for (int i = 0; i < matches.Length; i++)
        {
            if (matches.GetValue(i) == true) continue;
            string values = string.Join(", ", Enumerable.Range(0, Math.Min(chunk.ColumnCount - 1, 6))
                .Select(c => $"{chunk.Schema.FieldsList[c].Name}={Shown(chunk.Column(c), i)}"));
            throw new IcebergException($"A row written to the table at {location} does not match overwriteWhere ({values}): the rows that replace the rows "
                                       + "it matches must match it too.");
        }

        static string Shown(IArrowArray a, int i) => a.IsNull(i) ? "null" : a switch
        {
            Apache.Arrow.Int32Array x => x.GetValue(i)!.Value.ToString(System.Globalization.CultureInfo.InvariantCulture),
            Apache.Arrow.Int64Array x => x.GetValue(i)!.Value.ToString(System.Globalization.CultureInfo.InvariantCulture),
            Apache.Arrow.DoubleArray x => x.GetValue(i)!.Value.ToString("R", System.Globalization.CultureInfo.InvariantCulture),
            Apache.Arrow.FloatArray x => x.GetValue(i)!.Value.ToString("R", System.Globalization.CultureInfo.InvariantCulture),
            Apache.Arrow.BooleanArray x => x.GetValue(i)!.Value ? "true" : "false",
            Apache.Arrow.StringArray or Apache.Arrow.LargeStringArray or Apache.Arrow.StringViewArray => $"'{System.Text.Encoding.UTF8.GetString(Kaminari.Sazanami.Arrow.Compute.ArrowBytes.Of(a, i))}'",
            _ => $"({a.Data.DataType.Name})",
        };
    }

    /// <summary>The table's data file format, <c>write.format.default</c> (lower case): <c>parquet</c> (the default) or <c>avro</c>.</summary>
    /// <exception cref="IcebergException">Another format (ORC).</exception>
    /// <param name="p">The table's properties.</param>
    /// <param name="table">The table, as the message names it ("The table at …", "A new table").</param>
    internal static string DataFormat(IReadOnlyDictionary<string, string> p, string table)
    {
        string format = p.TryGetValue("write.format.default", out string? f) ? f.Trim().ToLowerInvariant() : "parquet";
        return format is "parquet" or "avro"
            ? format
            : throw new IcebergException($"{table} writes its data files as {f} (write.format.default): this writer writes Parquet and Avro data "
                                         + "files; set write.format.default to parquet or avro.");
    }

    /// <summary>
    /// Avro data files as Iceberg's Java library writes them: its writer schema (<see cref="IcebergAvroSchema"/>), the
    /// table's schema in the header (<c>iceberg.schema</c>), compressed as <c>write.avro.compression-codec</c> says (gzip,
    /// that is deflate, by default; <c>-level</c>).
    /// </summary>
    private static AvroFileFormat AvroFormat(IcebergSchema schema, IReadOnlyDictionary<string, string> p)
    {
        IAvroCompression compression = AvroCompression(p);
        using var json = new NativeBufferWriter(1024);
        using (var w = new System.Text.Json.Utf8JsonWriter(json)) MetadataJson.WriteSchema(w, schema);
        return new AvroFileFormat(new AvroWriteOptions
        {
            WriterSchema = IcebergAvroSchema.Of(schema),
            Compression = compression,
            Metadata = new Dictionary<string, byte[]>(StringComparer.Ordinal) { ["iceberg.schema"] = json.WrittenSpan.ToArray() },
        });
    }

    /// <summary>
    /// The Avro data files' compression: <c>write.avro.compression-codec</c> (gzip, that is deflate, by default) and
    /// <c>-level</c> (gzip 0–9, -1 its default; zstd 1–22, 0 its default; other codecs have none).
    /// </summary>
    /// <exception cref="IcebergException">A codec this writer does not write, or a level that is not one of the codec's.</exception>
    private static IAvroCompression AvroCompression(IReadOnlyDictionary<string, string> p)
    {
        string codec = p.TryGetValue("write.avro.compression-codec", out string? c) ? c.Trim().ToLowerInvariant() : "gzip";
        int? level = Level(p, "write.avro.compression-level", codec);
        return codec switch
        {
            "gzip" => level switch
            {
                null or -1 => new DeflateCompression(),
                >= 0 and <= 9 and int g => new DeflateCompression(g),
                _ => throw Refused("gzip", "0 to 9 (-1: the default)"),
            },
            "zstd" => level switch
            {
                null or 0 => new ZstandardCompression(),
                >= 1 and <= 22 and int z => new ZstandardCompression(z),
                _ => throw Refused("zstd", "1 to 22 (0: the default)"),
            },
            "snappy" => SnappyCompression.Instance,
            "uncompressed" or "none" => NoCompression.Instance,
            _ => throw new IcebergException($"The table's write.avro.compression-codec is '{c}', which this writer does not write: use gzip, zstd, snappy or uncompressed."),
        };

        IcebergException Refused(string name, string levels) => NotALevel("write.avro.compression-level", level!.Value, name, levels);
    }

    /// <summary>
    /// The table's Parquet settings: its compression (<c>write.parquet.compression-codec</c>, <c>-level</c>: gzip 1–9,
    /// -1 its default; zstd 1–22, 0 its default; brotli 0–11; other codecs have none).
    /// </summary>
    /// <exception cref="IcebergException">A codec this writer does not write, or a level that is not one of the codec's.</exception>
    private static KernelWriteOptions WriteOptions(IReadOnlyDictionary<string, string> p)
    {
        string codec = p.TryGetValue("write.parquet.compression-codec", out string? c) ? c.Trim().ToLowerInvariant() : "gzip";
        PlParquetCompression compression = codec switch
        {
            "zstd" => PlParquetCompression.ZSTD,
            "gzip" => PlParquetCompression.Gzip,
            "snappy" => PlParquetCompression.Snappy,
            "lz4" => PlParquetCompression.Lz4Raw,
            "brotli" => PlParquetCompression.Brotli,
            "uncompressed" or "none" => PlParquetCompression.Uncompressed,
            _ => throw new IcebergException($"The table's write.parquet.compression-codec is '{c}', which this writer does not write: use zstd, gzip, snappy, lz4, brotli or uncompressed."),
        };
        int? given = Level(p, "write.parquet.compression-level", codec);
        // -1: the codec's default.
        int level = compression switch
        {
            PlParquetCompression.Gzip => given switch
            {
                null or -1 => -1,
                >= 1 and <= 9 and int g => g,
                _ => throw NotALevel("write.parquet.compression-level", given.Value, "gzip", "1 to 9 (-1: the default)"),
            },
            PlParquetCompression.ZSTD => given switch
            {
                null or 0 => -1,
                >= 1 and <= 22 and int z => z,
                _ => throw NotALevel("write.parquet.compression-level", given.Value, "zstd", "1 to 22 (0: the default)"),
            },
            PlParquetCompression.Brotli => given switch
            {
                null => -1,
                >= 0 and <= 11 and int b => b,
                _ => throw NotALevel("write.parquet.compression-level", given.Value, "brotli", "0 to 11"),
            },
            _ => -1,
        };
        // Times of day in microseconds, Iceberg's unit (the engine's nanoseconds taken only when exact).
        return new KernelWriteOptions(Compression: compression, CompressionLevel: level, TimeOfDayUnit: Apache.Arrow.Types.TimeUnit.Microsecond);
    }

    /// <summary>A compression level property: null when not set (or blank).</summary>
    /// <exception cref="IcebergException">The value is not a whole number.</exception>
    private static int? Level(IReadOnlyDictionary<string, string> p, string property, string codec)
    {
        if (!p.TryGetValue(property, out string? l) || string.IsNullOrWhiteSpace(l)) return null;
        return int.TryParse(l.Trim(), System.Globalization.NumberStyles.AllowLeadingSign, System.Globalization.CultureInfo.InvariantCulture, out int n)
            ? n
            : throw new IcebergException($"The table's {property} is '{l}', which is not a whole number: give the {codec} level as one.");
    }

    private static IcebergException NotALevel(string property, int level, string codec, string levels) =>
        new($"The table's {property} is {level}, which is not a {codec} level: this writer writes {codec} at levels {levels}.");

    /// <summary>The size a data file is cut at on disk: <c>write.target-file-size-bytes</c>, 512 MiB by default.</summary>
    private static ulong TargetFileSize(IReadOnlyDictionary<string, string> p) =>
        p.TryGetValue("write.target-file-size-bytes", out string? v) && ulong.TryParse(v, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out ulong n) && n > 0
            ? n
            : 512UL * 1024 * 1024;

    // ------------------------------------------------------------------ rows into the table's columns

    /// <summary>The rows as the table's columns, in its order (see <see cref="Write"/>); <paramref name="rows"/> consumed.</summary>
    private static LazyFrameHandle Aligned(LazyFrameHandle rows, IcebergSchema schema, string location)
    {
        Dictionary<string, IcebergType> given = new(StringComparer.Ordinal);
        try
        {
            foreach (var (name, type) in PolarsSchemaExtractor.GetFields(rows))
            {
                using (type)
                    given[name] = IcebergTypeOf(type, name);
            }
            foreach (string extra in given.Keys.Where(k => schema.Fields.All(f => f.Name != k)))
                throw new IcebergException($"The rows have a column '{extra}' the table at {location} lacks (its columns: {string.Join(", ", schema.Fields.Select(f => f.Name))}).");
            var columns = new ExprHandle[schema.Fields.Count];
            for (int i = 0; i < columns.Length; i++)
            {
                IcebergField field = schema.Fields[i];
                ExprHandle value;
                if (given.TryGetValue(field.Name, out IcebergType? data))
                {
                    CheckFits(data, field.Type, field.Name);
                    value = PolarsWrapper.Col(field.Name);
                }
                else if (field.Required)
                {
                    throw new IcebergException($"The rows lack the column '{field.Name}', which the table at {location} requires.");
                }
                else
                {
                    value = PolarsWrapper.LitNull();
                }
                using DataTypeHandle engine = EngineType(field.Type, field.Name);
                columns[i] = PolarsWrapper.Alias(PolarsWrapper.ExprCast(value, PolarsWrapper.DataTypeExprFromDataType(engine), strict: true, wrapNumerical: false), field.Name);
            }
            return PolarsWrapper.LazySelect(rows, columns);
        }
        catch
        {
            rows.Dispose();
            throw;
        }
    }

    /// <summary>Refuses data of a type the table's column cannot take without changing values (or meaning).</summary>
    private static void CheckFits(IcebergType data, IcebergType table, string column)
    {
        switch (data, table)
        {
            case (IcebergPrimitive d, IcebergPrimitive t):
                bool fits = d.Kind == t.Kind && (d.Kind != PrimitiveKind.Decimal || (d.Scale == t.Scale && d.Precision <= t.Precision))
                            || (d.Kind, t.Kind) is (PrimitiveKind.Int, PrimitiveKind.Long) or (PrimitiveKind.Float, PrimitiveKind.Double);
                if (!fits)
                    throw new IcebergException($"The column '{column}' holds {d} values; the table's column is {t}, which cannot take them without changing "
                                               + "them: cast the column first.");
                return;
            case (IcebergStruct d, IcebergStruct t):
                if (!d.Fields.Select(f => f.Name).SequenceEqual(t.Fields.Select(f => f.Name), StringComparer.Ordinal))
                    throw new IcebergException($"The struct column '{column}' has the fields [{string.Join(", ", d.Fields.Select(f => f.Name))}]; the table's has "
                                               + $"[{string.Join(", ", t.Fields.Select(f => f.Name))}], in that order.");
                foreach (var (df, tf) in d.Fields.Zip(t.Fields)) CheckFits(df.Type, tf.Type, $"{column}.{df.Name}");
                return;
            case (IcebergList d, IcebergList t):
                CheckFits(d.Element, t.Element, column + "[]");
                return;
            case (IcebergMap d, IcebergMap t):
                CheckFits(d.Key, t.Key, column + ".key");
                CheckFits(d.Value, t.Value, column + ".value");
                return;
            default:
                throw new IcebergException($"The column '{column}' holds {data} values; the table's column is {table}.");
        }
    }

    /// <summary>The engine type a table column is written from (timestamps in microseconds; with a time zone, in UTC).</summary>
    /// <exception cref="IcebergException">A type this writer does not write yet.</exception>
    private static DataTypeHandle EngineType(IcebergType type, string column)
    {
        switch (type)
        {
            case IcebergPrimitive p:
                return p.Kind switch
                {
                    PrimitiveKind.Boolean => PolarsWrapper.NewPrimitiveType((int)PlDataType.Boolean),
                    PrimitiveKind.Int => PolarsWrapper.NewPrimitiveType((int)PlDataType.Int32),
                    PrimitiveKind.Long => PolarsWrapper.NewPrimitiveType((int)PlDataType.Int64),
                    PrimitiveKind.Float => PolarsWrapper.NewPrimitiveType((int)PlDataType.Float32),
                    PrimitiveKind.Double => PolarsWrapper.NewPrimitiveType((int)PlDataType.Float64),
                    PrimitiveKind.String => PolarsWrapper.NewPrimitiveType((int)PlDataType.String),
                    PrimitiveKind.Binary => PolarsWrapper.NewPrimitiveType((int)PlDataType.Binary),
                    PrimitiveKind.Date => PolarsWrapper.NewPrimitiveType((int)PlDataType.Date),
                    PrimitiveKind.Time => PolarsWrapper.NewPrimitiveType((int)PlDataType.Time),
                    PrimitiveKind.Timestamp => PolarsWrapper.NewDateTimeType((byte)PlTimeUnit.Microseconds, null),
                    PrimitiveKind.TimestampTz => PolarsWrapper.NewDateTimeType((byte)PlTimeUnit.Microseconds, "UTC"),
                    PrimitiveKind.Decimal => PolarsWrapper.NewDecimalType(p.Precision, p.Scale),
                    _ => throw new IcebergException($"The table's column '{column}' is of type {p}, which this writer does not write yet."),
                };
            case IcebergList l:
            {
                using DataTypeHandle inner = EngineType(l.Element, column + "[]");
                return PolarsWrapper.NewListType(inner);
            }
            case IcebergMap m:
            {
                using DataTypeHandle key = EngineType(m.Key, column + ".key");
                using DataTypeHandle value = EngineType(m.Value, column + ".value");
                return PolarsWrapper.NewMapType(key, value);
            }
            case IcebergStruct s:
            {
                DataTypeHandle[] types = [.. s.Fields.Select(f => EngineType(f.Type, $"{column}.{f.Name}"))];
                try
                {
                    return PolarsWrapper.NewStructType([.. s.Fields.Select(f => f.Name)], types);
                }
                finally
                {
                    foreach (DataTypeHandle t in types) t.Dispose();
                }
            }
            default:
                throw new IcebergException($"The table's column '{column}' is of type {type}, which this writer does not write.");
        }
    }

    /// <summary>
    /// The schema the data files are written with: the rows' (the table's columns, in its order), each field with its
    /// id and required-ness, at any depth (struct fields, list elements, map keys and values).
    /// </summary>
    private static (Apache.Arrow.Schema Schema, IReadOnlySet<string>? Maps) WriterSchema(Apache.Arrow.Schema exported, IcebergSchema table)
    {
        List<Apache.Arrow.Field> fields = [.. exported.FieldsList];
        for (int i = 0; i < fields.Count && i < table.Fields.Count; i++)
            fields[i] = With(fields[i], table.Fields[i].Type, table.Fields[i].Id, table.Fields[i].Required);
        return (new Apache.Arrow.Schema(fields, null), null);

        static Apache.Arrow.Field With(Apache.Arrow.Field field, IcebergType type, int id, bool required)
        {
            Apache.Arrow.Types.IArrowType arrow = (type, field.DataType) switch
            {
                (IcebergStruct s, Apache.Arrow.Types.StructType st) => new Apache.Arrow.Types.StructType(
                    [.. st.Fields.Select((child, i) => i < s.Fields.Count ? With(child, s.Fields[i].Type, s.Fields[i].Id, s.Fields[i].Required) : child)]),
                (IcebergList l, Apache.Arrow.Types.ListType lt) => new Apache.Arrow.Types.ListType(With(lt.ValueField, l.Element, l.ElementId, l.ElementRequired)),
                (IcebergList l, Apache.Arrow.Types.LargeListType lt) => new Apache.Arrow.Types.LargeListType(With(lt.ValueField, l.Element, l.ElementId, l.ElementRequired)),
                (IcebergMap m, Apache.Arrow.Types.MapType mt) => new Apache.Arrow.Types.MapType(
                    With(mt.KeyField, m.Key, m.KeyId, true), With(mt.ValueField, m.Value, m.ValueId, m.ValueRequired), mt.KeySorted),
                _ => field.DataType,
            };
            return Kaminari.Sazanami.Arrow.TypeSystem.ArrowFieldIds.With(
                new Apache.Arrow.Field(field.Name, arrow, !required, field.HasMetadata ? field.Metadata : null), id);
        }
    }

    /// <summary>The table's storage, its location as the metadata names it (a local table by its full path) and the cloud settings.</summary>
    private static IcebergKernelDml.Table Open(string location, CloudArgs? cloud)
    {
        (string root, string? metadataFile) = IcebergKernelScan.Split(location.Trim());
        if (metadataFile is not null)
            throw new IcebergException($"{location} is a metadata file; a table is written by its directory (the one above its metadata directory).");
        cloud = (cloud ?? CloudArgs.Local).WithProviderFrom(root);
        (IWritableFileSystem store, string opened) = TableStorage.Open(root, cloud);
        return new IcebergKernelDml.Table(store, opened, cloud, location);
    }

    internal static NewPartitionField[] Partitioning(string[]? columns, string[]? transforms, string[]? names)
    {
        int count = columns?.Length ?? 0;
        if ((transforms?.Length ?? 0) != count || (names?.Length ?? 0) != count)
            throw new ArgumentException("Every partition field needs its column, transform and name.");
        return [.. Enumerable.Range(0, count).Select(i => new NewPartitionField(columns![i], transforms![i], names![i]))];
    }

    /// <summary>
    /// A new table's properties: the given ones, Parquet compressed with ZSTD unless they say otherwise (as Iceberg's
    /// Java library sets it for new tables); <c>format-version</c> taken out (it is the metadata's own field).
    /// </summary>
    internal static Dictionary<string, string> NewProperties(IReadOnlyDictionary<string, string>? given)
    {
        Dictionary<string, string> properties = new(StringComparer.Ordinal);
        foreach (var (key, value) in given ?? new Dictionary<string, string>())
        {
            if (key == "format-version")
            {
                if (value.Trim() != "2")
                    throw new IcebergException($"Tables are created in format version 2 (format-version '{value}' was asked for): this writer writes version 2 only.");
                continue;
            }
            if (Reserved.Contains(key)) throw new IcebergException($"The table property '{key}' is reserved: Iceberg sets it from the table's metadata.");
            properties[key] = value;
        }
        properties.TryAdd("write.parquet.compression-codec", "zstd");
        // A table this writer could not write into is not made: its data file format and (Avro) codec checked now.
        if (DataFormat(properties, "A new table") == "avro") AvroCompression(properties);
        else WriteOptions(properties);
        return properties;
    }

    // ------------------------------------------------------------------ types

    /// <summary>The columns of a schema as Iceberg fields (ids to be assigned), every one optional.</summary>
    internal static IcebergStruct Columns(SchemaHandle schema)
    {
        ulong count = PolarsWrapper.GetSchemaLen(schema);
        var fields = new IcebergField[count];
        for (ulong i = 0; i < count; i++)
        {
            PolarsWrapper.GetSchemaFieldAt(schema, i, out string? name, out DataTypeHandle type);
            using (type)
                fields[i] = new IcebergField(0, name ?? "", false, IcebergTypeOf(type, name ?? ""));
        }
        return new IcebergStruct(fields);
    }

    /// <summary>
    /// The Iceberg type that holds an engine type's values without loss; types it would lose values of are refused
    /// (nothing is converted with loss behind the caller's back): unsigned 64-bit integers, nanosecond timestamps
    /// (format version 2 has none), durations, 128-bit integers and the null type.
    /// </summary>
    /// <exception cref="IcebergException">No such type.</exception>
    internal static IcebergType IcebergTypeOf(DataTypeHandle type, string column)
    {
        PlDataType kind = PolarsWrapper.GetDataTypeKind(type);
        switch (kind)
        {
            case PlDataType.Boolean: return IcebergPrimitive.Boolean;
            case PlDataType.Int8 or PlDataType.Int16 or PlDataType.Int32 or PlDataType.UInt8 or PlDataType.UInt16: return IcebergPrimitive.Int;
            case PlDataType.Int64 or PlDataType.UInt32: return IcebergPrimitive.Long;
            case PlDataType.Float16 or PlDataType.Float32: return IcebergPrimitive.Float;
            case PlDataType.Float64: return IcebergPrimitive.Double;
            case PlDataType.String or PlDataType.Categorical or PlDataType.Enum: return IcebergPrimitive.String;
            case PlDataType.Binary: return IcebergPrimitive.Binary;
            case PlDataType.Date: return IcebergPrimitive.Date;
            case PlDataType.Time: return IcebergPrimitive.Time;
            case PlDataType.Datetime:
                if (PolarsWrapper.GetTimeUnit(type) == PlTimeUnit.Nanoseconds)
                    throw new IcebergException($"The column '{column}' holds nanosecond timestamps, which format version 2 has no type for: cast it to "
                                               + "microseconds (Datetime(Microseconds)) to write it.");
                return string.IsNullOrEmpty(PolarsWrapper.GetTimeZone(type)) ? IcebergPrimitive.Timestamp : IcebergPrimitive.TimestampTz;
            case PlDataType.Decimal:
            {
                PolarsWrapper.GetDecimalInfo(type, out int precision, out int scale);
                if (precision > 38) throw new IcebergException($"The column '{column}' has decimal precision {precision}; Iceberg allows up to 38.");
                return new IcebergPrimitive(PrimitiveKind.Decimal, Precision: precision, Scale: scale);
            }
            case PlDataType.List or PlDataType.Array:
            {
                using DataTypeHandle inner = PolarsWrapper.GetInnerType(type);
                return new IcebergList(0, false, IcebergTypeOf(inner, $"{column}[]"));
            }
            case PlDataType.Map:
            {
                using DataTypeHandle key = PolarsWrapper.GetMapKeyType(type);
                using DataTypeHandle value = PolarsWrapper.GetMapValueType(type);
                return new IcebergMap(0, IcebergTypeOf(key, $"{column}.key"), 0, false, IcebergTypeOf(value, $"{column}.value"));
            }
            case PlDataType.Struct:
            {
                ulong count = PolarsWrapper.GetStructLen(type);
                var fields = new IcebergField[count];
                for (ulong i = 0; i < count; i++)
                {
                    PolarsWrapper.GetStructField(type, i, out string name, out DataTypeHandle fieldType);
                    using (fieldType)
                        fields[i] = new IcebergField(0, name, false, IcebergTypeOf(fieldType, $"{column}.{name}"));
                }
                return new IcebergStruct(fields);
            }
            case PlDataType.UInt64:
                throw new IcebergException($"The column '{column}' holds unsigned 64-bit integers, which no Iceberg type holds without loss: cast it to "
                                           + "Int64 (values above Int64.MaxValue fail the cast) or Decimal(20, 0).");
            default:
                throw new IcebergException($"The column '{column}' has the type {PolarsWrapper.GetDataTypeString(type)}, which no Iceberg type of "
                                           + "format version 2 holds.");
        }
    }
}
