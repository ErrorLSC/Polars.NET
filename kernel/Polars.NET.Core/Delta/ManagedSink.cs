using Kaminari.Seseragi.Files.Orc;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Writing;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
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
    /// The files written, partition by partition in the order the partitions first came (each partition's in order),
    /// and how many of them were closed before their size to keep the buffered bytes under <see cref="MemoryBudget"/>.
    /// A Parquet file's footer is a <see cref="ParquetFooter"/> (its bytes in native memory: the caller disposes it), an
    /// ORC file's what its writer gathered (statistics, stripes, types).
    /// </summary>
    public sealed record SinkResult<TPartition>(List<SunkFile<TPartition>> Files, int ClosedForMemory)
    {
        /// <summary>Disposes the footers.</summary>
        public void Release()
        {
            foreach (SunkFile<TPartition> file in Files) (file.Footer as IDisposable)?.Dispose();
        }
    }

    /// <summary>The columns whose values split the rows into files (each value a partition, whose files hold its rows alone); they are not written.</summary>
    /// <param name="Count">How many there are.</param>
    /// <param name="EmptyIsNull">Whether an empty string is the same partition as a null, or one of its own.</param>
    /// <param name="Of">Computes them from each chunk, of its length (disposed by the sink); null: they are the rows' first columns.</param>
    public sealed record Keys(int Count, bool EmptyIsNull, Func<RecordBatch, IArrowArray[]>? Of = null)
    {
        public static Keys None { get; } = new(0, false);
    }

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
    /// Sinks <paramref name="rows"/> (consumed: the keys' columns if they are among them, then the data columns, then any
    /// extra ones) as files split by <paramref name="keys"/>, by size on disk and by rows. <paramref name="describe"/>
    /// describes a partition from its first row (null without keys), once, when that comes;
    /// <paramref name="pathFor"/> names its file of an index (0, 1, …), when the file opens (calls are serialized). A
    /// file is committed when it is full, or at the end. No rows, no file. On a failure (a cancellation too) every open
    /// file is given up and the files committed before are deleted again: nothing of a failed sink stays; the first
    /// error, in the order of the rows, is rethrown. The files are written by the shared
    /// <see cref="DatasetSink{TPartition}"/> (as the dataset writers write theirs).
    /// </summary>
    /// <param name="writerSchema">From the first batch's schema, the schema the files are written with (field ids in each
    /// field's metadata) and the paths of the columns to write as Parquet maps.</param>
    /// <param name="options">How the files are laid out; rows grouped by their keys already are not gathered, and a
    /// partition's file is closed once the next partition's rows come.</param>
    /// <param name="approxBytesPerFile">The size a file closes at on disk (the last rows cut to fit); 0 for no limit.</param>
    /// <param name="inspect">Shown each chunk before any row of it is written (it may throw to refuse the rows).</param>
    /// <param name="trailing">How many of the last columns are not written.</param>
    /// <param name="format">The files' format; null for Parquet.</param>
    /// <param name="cancellationToken">Seen between the engine's batches: the engine stops, and the sink fails.</param>
    /// <param name="reshape">Converts each chunk first, before it is inspected and its keys computed.</param>
    public static SinkResult<TPartition> Sink<TPartition>(
        IWritableFileSystem fileSystem, LazyFrameHandle rows, Keys keys, Func<PartitionRow?, TPartition> describe,
        Func<Schema, (Schema Schema, IReadOnlySet<string>? Maps)> writerSchema, Func<TPartition, long, string> pathFor,
        KernelWriteOptions options, ulong approxBytesPerFile, Action<RecordBatch>? inspect = null, int trailing = 0,
        DatasetFileFormat? format = null, CancellationToken cancellationToken = default, Func<RecordBatch, ReshapedBatch>? reshape = null)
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
                // Without keys each chunk is written as it comes and let go: a frame's chunks are not held together.
                if (keys.Count > 0) Write([.. Chunks(batch)]);
                else foreach (RecordBatch chunk in Chunks(batch)) Write([chunk]);
                sink?.HoldMemory();
            }
            return sink is null ? new([], 0) : new(sink.Finish(), sink.ClosedForMemory);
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

        // Writes chunks of one batch together, and disposes them.
        void Write(RecordBatch[] chunks)
        {
            List<IArrowArray> computed = [];
            List<ReshapedBatch> reshaped = [];
            try
            {
                List<RecordBatch> ready = [];
                foreach (RecordBatch chunk in chunks)
                {
                    ReshapedBatch shaped = Reshape(reshape, chunk);
                    reshaped.Add(shaped);
                    inspect?.Invoke(shaped.Batch);
                    ready.Add(keys.Of is null ? shaped.Batch : Keyed(shaped.Batch, keys.Of));
                }
                if (ready.Count == 0) return;
                // The columns are known with the first batch: the keys first, every other one written. The files are
                // written side by side on every processor.
                sink ??= new DatasetSink<TPartition>(new DatasetSinkSettings(
                    new TableFileStore(fileSystem), format ?? new ManagedParquetFormat(writerSchema, options, rowGroupRows),
                    [.. Enumerable.Range(0, keys.Count)], [.. Enumerable.Repeat(keys.EmptyIsNull, keys.Count)],
                    [.. Enumerable.Range(keys.Count, ready[0].ColumnCount - keys.Count - trailing)],
                    (long)Math.Min(options.MaxRowsPerFile, long.MaxValue), (long)Math.Min(approxBytesPerFile, long.MaxValue), budget,
                    Environment.ProcessorCount, options.SyncOnClose != PlSyncOnClose.None), describe, pathFor);
                sink.Write(ready, options.KeysPreGrouped);
            }
            finally
            {
                foreach (IArrowArray key in computed) key.Dispose();
                foreach (ReshapedBatch shaped in reshaped) shaped.Dispose();
                foreach (RecordBatch chunk in chunks) chunk.Dispose();
            }

            // A chunk with its keys first; it shares the chunk's arrays (never disposed apart).
            RecordBatch Keyed(RecordBatch chunk, Func<RecordBatch, IArrowArray[]> keysOf)
            {
                IArrowArray[] own = keysOf(chunk);
                computed.AddRange(own);
                IEnumerable<Field> fields = own.Select(static (k, i) => new Field($"__partition_key_{i}", k.Data.DataType, true));
                return new(new Schema([.. fields, .. chunk.Schema.FieldsList], null), [.. own, .. chunk.Arrays], chunk.Length);
            }
        }
    }

    private static ReshapedBatch Reshape(Func<RecordBatch, ReshapedBatch>? reshape, RecordBatch chunk) => reshape is null ? new(chunk, chunk, []) : reshape(chunk);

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

}
