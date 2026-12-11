using Kaminari.Seseragi.Files.Orc;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Writing;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Engine;
using Polars.NET.Core.Arrow;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Wrappers;
using ArrowTypes = Apache.Arrow.Types;
using DeltaArray = Kaminari.Seseragi.Lakehouse.Delta.Schema.ArrayType;
using DeltaMap = Kaminari.Seseragi.Lakehouse.Delta.Schema.MapType;
using DeltaStruct = Kaminari.Seseragi.Lakehouse.Delta.Schema.StructType;
using DeltaType = Kaminari.Seseragi.Lakehouse.Delta.Schema.DeltaType;
using StructField = Kaminari.Seseragi.Lakehouse.Delta.Schema.StructField;
using Kaminari.Sazanami.Concurrency;

namespace Polars.NET.Core.Delta;

/// <summary>
/// Writes a table's data files with the managed Parquet writer: the engine streams the rows (its streaming engine,
/// batch by batch, as Arrow), the writer encodes them and the store takes the bytes as they come (in parts on a cloud
/// store the managed clients serve, a temporary file renamed on a local disk; a store the native object store serves
/// holds each file in native memory, counted against <see cref="MemoryBudget"/>, and takes it whole when it is closed). Files are split by size on disk
/// (and by rows), maps are written as Parquet maps, field ids come from the table's column mapping, and each file's
/// footer comes from the writer (nothing read back).
/// </summary>
internal static class ManagedSink
{
    /// <summary>The rows of a row group (and of a batch the engine hands over): the Parquet writer's default, the engine's own sink's row groups.</summary>
    internal const int DefaultRowGroupRows = ParquetWriteOptions.DefaultRowGroupRows;

    /// <summary>
    /// A file written: its path relative to the table, size, rows and, for a Parquet file, footer (its bytes in native
    /// memory: the caller disposes it; null for a file of another format); for an ORC file, what its writer gathered
    /// (statistics, stripes, types).
    /// </summary>
    public readonly record struct Written(string Relative, long Size, long Rows, ParquetFooter? Footer, OrcWriteResult? Orc = null);

    /// <summary>
    /// The files written, partition by partition in the order the partitions first came (each partition's in order),
    /// and how many of them were closed before their size to keep the buffered bytes under <see cref="MemoryBudget"/>.
    /// </summary>
    public sealed record SinkResult(List<Written> Files, int ClosedForMemory);

    /// <summary>
    /// The environment variable that sets <see cref="MemoryBudget"/>: a size (<c>2GiB</c>, <c>512MiB</c>) or a share of
    /// the memory the process may use (<c>25%</c>).
    /// </summary>
    public const string MemoryVariable = "POLARS_NET_DELTA_SINK_MEMORY";

    /// <summary>
    /// The bytes the files of a sink may hold in memory together (the open files' pages not written yet, their writers'
    /// scratch, and what the streams buffer: a cloud upload's parts, the files still being published); beyond, the
    /// files being published are waited for, then the largest row groups ended early, then the largest files closed
    /// early. The fixed buffers of each open writer come on top. <see cref="MemoryVariable"/> when set, else an eighth of
    /// the memory the process may use (as the runtime sees it: a container's limit, not the machine's), at least
    /// 256 MiB. Read when a sink starts.
    /// </summary>
    /// <exception cref="ArgumentException"><see cref="MemoryVariable"/> holds neither a size nor a share.</exception>
    internal static long MemoryBudget => MemoryBudgetOverride ?? Budget(Environment.GetEnvironmentVariable(MemoryVariable), GC.GetGCMemoryInfo().TotalAvailableMemoryBytes);

    /// <summary>A budget that takes the place of <see cref="MemoryBudget"/>'s (tests set it).</summary>
    internal static long? MemoryBudgetOverride { get; set; }

    /// <summary>The budget a <paramref name="setting"/> (null or blank: the default) gives with <paramref name="available"/> bytes.</summary>
    internal static long Budget(string? setting, long available) => DatasetSink<object>.Budget(setting, available, MemoryVariable);

    /// <summary>
    /// Sinks <paramref name="rows"/> (consumed: the <paramref name="keys"/> columns, then the data columns under their
    /// physical names in <paramref name="dataFields"/>' order, then any extra columns) as files, split by the keys'
    /// values (each value a partition: rows of one partition only in a file, the key columns left out), by size on disk
    /// and by rows. <paramref name="describe"/> describes a partition from a one-row frame of its rows (null without
    /// keys), once, when its first rows come; <paramref name="pathFor"/> names its file of an index (0, 1, …), when the
    /// file opens (calls are serialized). A file is committed when it is full, or at the end. No rows, no file. On a
    /// failure (a cancellation too) every open file is given up and the files committed before are deleted again:
    /// nothing of a failed sink stays; the first error, in the order of the rows, is rethrown. The files are written by the shared
    /// <see cref="DatasetSink{TPartition}"/> (as the dataset writers write theirs).
    /// </summary>
    /// <param name="keysPreGrouped">Whether the rows come grouped by their keys (each partition's rows together): then
    /// not sorted, and a partition's file is closed once the next partition's rows come.</param>
    /// <param name="approxBytesPerFile">The size a file closes at on disk (the last rows cut to fit); 0 for no limit.</param>
    public static SinkResult Sink<TPartition>(
        IWritableFileSystem fileSystem, LazyFrameHandle rows, string[] keys, bool keysPreGrouped, StructField[] dataFields,
        Func<DataFrameHandle?, TPartition> describe, Func<TPartition, long, string> pathFor, KernelWriteOptions options, ulong approxBytesPerFile,
        CancellationToken cancellationToken = default) =>
        Sink(fileSystem, rows, keys, keysPreGrouped, schema => WriterSchema(schema, dataFields), describe, pathFor, options, approxBytesPerFile,
            cancellationToken: cancellationToken);

    /// <summary>
    /// As <see cref="Sink{TPartition}(IWritableFileSystem, LazyFrameHandle, string[], bool, StructField[], Func{DataFrameHandle?, TPartition}, Func{TPartition, long, string}, KernelWriteOptions, ulong)"/>,
    /// the files' schema given by <paramref name="writerSchema"/>: from the first batch's schema, the schema the files
    /// are written with (field ids in each field's metadata) and the paths of the columns to write as Parquet maps.
    /// Each chunk is shown to <paramref name="inspect"/> first (it may throw to refuse the rows); its last
    /// <paramref name="trailing"/> columns are not written. A cancellation is seen between the engine's batches: the
    /// engine stops, the open files are given up (as on a failure) and <see cref="OperationCanceledException"/> thrown.
    /// With <paramref name="reshape"/>, each chunk is converted first (before it is inspected and written).
    /// </summary>
    public static SinkResult Sink<TPartition>(
        IWritableFileSystem fileSystem, LazyFrameHandle rows, string[] keys, bool keysPreGrouped,
        Func<Schema, (Schema Schema, IReadOnlySet<string>? Maps)> writerSchema,
        Func<DataFrameHandle?, TPartition> describe, Func<TPartition, long, string> pathFor, KernelWriteOptions options, ulong approxBytesPerFile,
        Action<RecordBatch>? inspect = null, int trailing = 0, DatasetFileFormat? format = null, CancellationToken cancellationToken = default,
        Func<RecordBatch, ReshapedBatch>? reshape = null)
    {
        int rowGroupRows = options.RowGroupSize > 0 ? options.RowGroupSize : DefaultRowGroupRows;
        long budget = MemoryBudget;
        DatasetSink<TPartition>? sink = null;
        // The batch being written and the rows before each of its chunks: a partition is described from its first row.
        DataFrameHandle? frame = null;
        List<int> rowsBefore = [];
        try
        {
            using CollectBatchesHandle batches = PolarsWrapper.LazyCollectBatches(rows, PlEngine.Streaming, options.MaintainOrder, (nuint)rowGroupRows);
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested(); // disposing the batches then stops the engine
                using DataFrameHandle batch = PolarsWrapper.CollectBatchesNext(batches, out bool done);
                if (done) break;
                cancellationToken.ThrowIfCancellationRequested();
                if (keys.Length == 0)
                {
                    // Without keys each chunk is written as it comes and let go: a frame's chunks are not held together.
                    foreach (RecordBatch chunk in Chunks(batch))
                    {
                        using (chunk)
                        {
                            using ReshapedBatch shaped = Reshape(reshape, chunk);
                            inspect?.Invoke(shaped.Batch);
                            sink ??= new DatasetSink<TPartition>(Settings(shaped.Batch.ColumnCount), Describe, pathFor);
                            sink.Write([shaped.Batch]);
                        }
                    }
                    sink?.HoldMemory();
                    continue;
                }
                List<RecordBatch> chunks = [.. Chunks(batch)];
                List<ReshapedBatch> reshaped = [];
                try
                {
                    if (chunks.Count == 0) continue;
                    if (reshape is not null)
                    {
                        foreach (RecordBatch chunk in chunks) reshaped.Add(reshape(chunk));
                        chunks = [.. reshaped.Select(static r => r.Batch)];
                    }
                    if (inspect is not null) foreach (RecordBatch chunk in chunks) inspect(chunk);
                    // The columns are known with the first batch: the keys first, every other one written.
                    sink ??= new DatasetSink<TPartition>(Settings(chunks[0].ColumnCount), Describe, pathFor);
                    frame = batch;
                    rowsBefore.Clear();
                    int before = 0;
                    foreach (RecordBatch chunk in chunks)
                    {
                        rowsBefore.Add(before);
                        before += chunk.Length;
                    }
                    sink.Write(chunks, keysPreGrouped);
                }
                finally
                {
                    frame = null;
                    // Converted chunks own only their converted arrays: the chunks they came of are disposed after them.
                    foreach (ReshapedBatch r in reshaped) r.Dispose();
                    foreach (RecordBatch chunk in reshaped.Count > 0 ? reshaped.Select(static r => r.Source) : chunks) chunk.Dispose();
                }
                sink.HoldMemory();
            }
            if (sink is null) return new SinkResult([], 0);
            return new SinkResult([.. sink.Finish().Select(static f => new Written(f.Path, f.Bytes, f.Rows, f.Footer as ParquetFooter, f.Footer as OrcWriteResult))], sink.ClosedForMemory);
        }
        catch
        {
            GiveUp(fileSystem, sink);
            throw;
        }
        finally
        {
            sink?.Dispose();
        }

        // A partition from its first row, sliced from the batch (the engine renders its values).
        TPartition Describe(PartitionRow? row)
        {
            if (row is not { } first) return describe(null);
            using DataFrameHandle one = PolarsWrapper.Slice(frame!, rowsBefore[first.Chunk] + first.Row, 1);
            return describe(one);
        }

        // Keys as Hive takes them (an empty string is a null), the files written side by side on every processor.
        DatasetSinkSettings Settings(int columns) => new(
            new TableFileStore(fileSystem), format ?? new ManagedParquetFormat(writerSchema, options, rowGroupRows),
            [.. Enumerable.Range(0, keys.Length)], [.. keys.Select(static _ => true)], [.. Enumerable.Range(keys.Length, columns - keys.Length - trailing)],
            (long)Math.Min(options.MaxRowsPerFile, long.MaxValue), (long)Math.Min(approxBytesPerFile, long.MaxValue), budget,
            Environment.ProcessorCount, options.SyncOnClose != PlSyncOnClose.None);
    }

    /// <summary>
    /// Sinks <paramref name="rows"/> (consumed; every column written) as files split by keys computed from each chunk
    /// (<paramref name="keysOf"/>: <paramref name="keyCount"/> columns of the chunk's length, disposed here; not written
    /// into the files), by size on disk and by rows, as the other overloads do. A partition is described from its first
    /// row of the keys (<paramref name="describe"/>); an empty string is a partition of its own, apart from null.
    /// Each chunk is shown to <paramref name="inspect"/> first (it may throw to refuse the rows); its last
    /// <paramref name="trailing"/> columns are not written.
    /// </summary>
    public static SinkResult SinkKeyed<TPartition>(
        IWritableFileSystem fileSystem, LazyFrameHandle rows, int keyCount, Func<RecordBatch, IArrowArray[]> keysOf,
        Func<PartitionRow, TPartition> describe, Func<Schema, (Schema Schema, IReadOnlySet<string>? Maps)> writerSchema,
        Func<TPartition, long, string> pathFor, KernelWriteOptions options, ulong approxBytesPerFile,
        Action<RecordBatch>? inspect = null, int trailing = 0, DatasetFileFormat? format = null, CancellationToken cancellationToken = default,
        Func<RecordBatch, ReshapedBatch>? reshape = null)
    {
        int rowGroupRows = options.RowGroupSize > 0 ? options.RowGroupSize : DefaultRowGroupRows;
        long budget = MemoryBudget;
        DatasetSink<TPartition>? sink = null;
        try
        {
            using CollectBatchesHandle batches = PolarsWrapper.LazyCollectBatches(rows, PlEngine.Streaming, options.MaintainOrder, (nuint)rowGroupRows);
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested(); // disposing the batches then stops the engine
                using DataFrameHandle batch = PolarsWrapper.CollectBatchesNext(batches, out bool done);
                if (done) break;
                cancellationToken.ThrowIfCancellationRequested();
                List<RecordBatch> chunks = [.. Chunks(batch)];
                List<IArrowArray> keys = [];
                List<ReshapedBatch> reshaped = [];
                try
                {
                    if (chunks.Count == 0) continue;
                    // Each chunk with its keys first; the keyed batches share the chunks' arrays (never disposed apart).
                    List<RecordBatch> keyed = [];
                    foreach (RecordBatch source in chunks)
                    {
                        ReshapedBatch shaped = Reshape(reshape, source);
                        reshaped.Add(shaped);
                        RecordBatch chunk = shaped.Batch;
                        inspect?.Invoke(chunk);
                        IArrowArray[] chunkKeys = keysOf(chunk);
                        keys.AddRange(chunkKeys);
                        Field[] keyFields = [.. chunkKeys.Select(static (k, i) => new Field($"__partition_key_{i}", k.Data.DataType, true))];
                        keyed.Add(new RecordBatch(new Schema([.. keyFields, .. chunk.Schema.FieldsList], null), [.. chunkKeys, .. chunk.Arrays], chunk.Length));
                    }
                    int columns = reshaped[0].Batch.ColumnCount;
                    sink ??= new DatasetSink<TPartition>(new DatasetSinkSettings(
                        new TableFileStore(fileSystem), format ?? new ManagedParquetFormat(writerSchema, options, rowGroupRows),
                        [.. Enumerable.Range(0, keyCount)], new bool[keyCount], [.. Enumerable.Range(keyCount, columns - trailing)],
                        (long)Math.Min(options.MaxRowsPerFile, long.MaxValue), (long)Math.Min(approxBytesPerFile, long.MaxValue), budget,
                        Environment.ProcessorCount, options.SyncOnClose != PlSyncOnClose.None), row => describe(row!.Value), pathFor);
                    sink.Write(keyed, options.KeysPreGrouped);
                }
                finally
                {
                    foreach (IArrowArray key in keys) key.Dispose();
                    foreach (ReshapedBatch r in reshaped) r.Dispose();
                    foreach (RecordBatch chunk in chunks) chunk.Dispose();
                }
                sink?.HoldMemory();
            }
            if (sink is null) return new SinkResult([], 0);
            return new SinkResult([.. sink.Finish().Select(static f => new Written(f.Path, f.Bytes, f.Rows, f.Footer as ParquetFooter, f.Footer as OrcWriteResult))], sink.ClosedForMemory);
        }
        catch
        {
            GiveUp(fileSystem, sink);
            throw;
        }
        finally
        {
            sink?.Dispose();
        }
    }

    private static ReshapedBatch Reshape(Func<RecordBatch, ReshapedBatch>? reshape, RecordBatch chunk) => reshape is null ? new(chunk, chunk, []) : reshape(chunk);

    /// <summary>
    /// A chunk converted before it is written (<see cref="Batch"/>): the arrays it converted are its own (disposed with it),
    /// the others are the chunk's (<see cref="Source"/>, disposed by its owner after it).
    /// </summary>
    internal sealed class ReshapedBatch(RecordBatch source, RecordBatch batch, IArrowArray[] converted) : IDisposable
    {
        public RecordBatch Source { get; } = source;

        public RecordBatch Batch { get; } = batch;

        public void Dispose()
        {
            foreach (IArrowArray array in converted) array.Dispose();
        }
    }

    /// <summary>
    /// A failed sink: its open files given up, then the files it committed deleted again (best effort: a file that
    /// cannot be deleted is left, the failure reported stays the first one).
    /// </summary>
    private static void GiveUp<TPartition>(IWritableFileSystem fileSystem, DatasetSink<TPartition>? sink)
    {
        if (sink is null) return;
        sink.GiveUp();
        foreach (SunkFile<TPartition> file in sink.Landed())
        {
            try
            {
                fileSystem.Delete(file.Path);
            }
            catch (Exception e)
            {
                System.Diagnostics.Trace.TraceWarning($"Could not delete {file.Path} after a failed write: {e.Message}");
            }
        }
    }

    /// <summary>
    /// Parquet files as the lakehouse tables write them: the writer schema (field ids, maps) and options taken from the
    /// first batch's schema, then written as the dataset writers write theirs; the caller's rows always encoded at once.
    /// </summary>
    /// <remarks>
    /// A file written alone could take its rows as batches of its own (row groups encoded side by side), as a dataset
    /// writer's does. Measured on an unpartitioned OPTIMIZE (850 MiB, 2026-11-20): no faster (one file of the whole
    /// table 730–830 ms either way; three files 730–813 vs 815–840 ms), with 25–30 % more CPU and 1.6–1.8× the peak
    /// anonymous memory: the engine reading the rows keeps the processors busy already.
    /// </remarks>
    private sealed class ManagedParquetFormat(Func<Schema, (Schema Schema, IReadOnlySet<string>? Maps)> schemaOf, KernelWriteOptions options, int rowGroupRows)
        : DatasetFileFormat
    {
        private ParquetFileFormat? _parquet;

        public override string Extension => ".parquet";

        public override void Prepare(Schema schema, bool sideBySide, int threads, bool measured)
        {
            (Schema writerSchema, IReadOnlySet<string>? maps) = schemaOf(schema);
            _parquet = new ParquetFileFormat(WriterOptions(options, rowGroupRows, maps), takeBatches: false);
            _parquet.Prepare(writerSchema, sideBySide, threads, measured);
        }

        public override DatasetFileWriter Open(Stream stream) => _parquet!.Open(stream);
    }

    /// <summary>
    /// An engine batch as Arrow, chunk by chunk as the engine holds it: nothing copied (one Arrow batch for the whole
    /// would concatenate its chunks, and compact a join's gathered strings); each chunk owns its memory.
    /// </summary>
    private static IEnumerable<RecordBatch> Chunks(DataFrameHandle frame)
    {
        using IArrowArrayStream stream = ArrowStreamInterop.ExportToStream(frame);
        while (DualMode.Sync(stream.ReadNextRecordBatchAsync()) is { } chunk) yield return chunk;
    }

    private static ParquetWriteOptions WriterOptions(KernelWriteOptions options, int rowGroupRows, IReadOnlySet<string>? maps) => new()
    {
        Compression = ParquetCompression(options.Compression, options.CompressionLevel),
        RowGroupRows = rowGroupRows,
        DataPageBytes = options.DataPageSize > 0 ? options.DataPageSize : new ParquetWriteOptions().DataPageBytes,
        // Whole bounds: the table's statistics are taken from them (and cut to their own rules there).
        StatisticsTruncateLength = null,
        StoreArrowSchema = false,
        MapColumns = maps,
        TimeOfDayUnit = options.TimeOfDayUnit,
        LeaveOpen = true,
    };

    /// <summary>The managed writer's codec for an engine codec and level (-1: the codec's default).</summary>
    internal static IParquetCompression ParquetCompression(PlParquetCompression codec, int level) => codec switch
    {
        PlParquetCompression.Uncompressed => NoCompression.Instance,
        PlParquetCompression.Gzip => level < 0 ? new GzipCompression() : new GzipCompression(level),
        PlParquetCompression.Brotli => level < 0 ? new BrotliCompression() : new BrotliCompression(level),
        PlParquetCompression.ZSTD => level < 0 ? new ZstandardCompression() : new ZstandardCompression(level),
        PlParquetCompression.Lz4Raw => Lz4RawCompression.Instance,
        _ => SnappyCompression.Instance,
    };

    /// <summary>
    /// The schema the files are written with: the engine's, the table's field ids on the data columns' struct fields
    /// at any depth (as Spark writes them), and the paths of the map columns that come as lists of key/value structs,
    /// to be written as Parquet maps (Arrow maps are written as maps anyway).
    /// </summary>
    internal static (Schema Schema, IReadOnlySet<string>? Maps) WriterSchema(Schema exported, StructField[] dataFields)
    {
        HashSet<string> maps = [];
        List<Field> fields = [.. exported.FieldsList];
        for (int f = 0; f < dataFields.Length && f < fields.Count; f++)
            fields[f] = With(fields[f], dataFields[f].Type, dataFields[f].FieldId, fields[f].Name, IcebergCompat.NestedIds(dataFields[f]), dataFields[f].PhysicalName);
        return (new Schema(fields, null), maps.Count == 0 ? null : maps);

        // The field with its id, its nested fields with theirs, map paths noted (named as the writer names columns).
        // List elements and map keys and values take their ids from the nearest struct field's nested ids
        // (IcebergCompat 2 and 3), keyed by the path from its physical name.
        Field With(Field field, DeltaType type, int? id, string where, IReadOnlyDictionary<string, int> nested, string idPath)
        {
            ArrowTypes.IArrowType arrow = (type, field.DataType) switch
            {
                (DeltaStruct s, ArrowTypes.StructType st) => new ArrowTypes.StructType(
                    [.. st.Fields.Select((child, i) => i < s.Fields.Count
                        ? With(child, s.Fields[i].Type, s.Fields[i].FieldId, $"{where}.{child.Name}", IcebergCompat.NestedIds(s.Fields[i]), s.Fields[i].PhysicalName)
                        : child)]),
                (DeltaArray a, ArrowTypes.ListType l) =>
                    new ArrowTypes.ListType(With(l.ValueField, a.ElementType, Nested(idPath + ".element"), where + "[]", nested, idPath + ".element")),
                (DeltaArray a, ArrowTypes.LargeListType l) =>
                    new ArrowTypes.LargeListType(With(l.ValueField, a.ElementType, Nested(idPath + ".element"), where + "[]", nested, idPath + ".element")),
                (DeltaMap m, ArrowTypes.MapType map) => new ArrowTypes.MapType(
                    With(map.KeyField, m.KeyType, Nested(idPath + ".key"), where + ".key", nested, idPath + ".key"),
                    With(map.ValueField, m.ValueType, Nested(idPath + ".value"), where + ".value", nested, idPath + ".value"), map.KeySorted),
                (DeltaMap m, ArrowTypes.ListType { ValueDataType: ArrowTypes.StructType { Fields.Count: 2 } entry } l) =>
                    new ArrowTypes.ListType(new Field(l.ValueField.Name, Entries(entry, m, where, nested, idPath), l.ValueField.IsNullable)),
                (DeltaMap m, ArrowTypes.LargeListType { ValueDataType: ArrowTypes.StructType { Fields.Count: 2 } entry } l) =>
                    new ArrowTypes.LargeListType(new Field(l.ValueField.Name, Entries(entry, m, where, nested, idPath), l.ValueField.IsNullable)),
                _ => field.DataType,
            };
            return ArrowFieldIds.With(new Field(field.Name, arrow, field.IsNullable, field.HasMetadata ? field.Metadata : null), id);

            int? Nested(string path) => nested.TryGetValue(path, out int nestedId) ? nestedId : null;
        }

        ArrowTypes.StructType Entries(ArrowTypes.StructType entry, DeltaMap map, string where, IReadOnlyDictionary<string, int> nested, string idPath)
        {
            maps.Add(where);
            return new ArrowTypes.StructType(
            [
                With(entry.Fields[0], map.KeyType, nested.TryGetValue(idPath + ".key", out int key) ? key : null, where + ".key", nested, idPath + ".key"),
                With(entry.Fields[1], map.ValueType, nested.TryGetValue(idPath + ".value", out int value) ? value : null, where + ".value", nested, idPath + ".value"),
            ]);
        }
    }
}
