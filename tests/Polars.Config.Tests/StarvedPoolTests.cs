using System.Diagnostics;
using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Linq;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.Excel;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Json;
using Kaminari.Seseragi.Files.Orc;
using Kaminari.Seseragi.Files.Parquet;
using Microsoft.FSharp.Collections;
using Polars.CSharp.Linq;
using Xunit.Abstractions;
using static Polars.CSharp.Polars;

namespace Polars.Config.Tests;

/// <summary>
/// Blocking calls finish on a thread pool with no worker to spare: every worker but the caller's own is held and the
/// pool may not grow, so work a blocking call queued to the pool and then waits for never runs unless the caller does
/// it itself. Work on the pool is help, never a dependency (a caller on a busy pool — a web server, a parallel loop,
/// parallel tests — otherwise waits for the pool to add threads, about one a second). The pool's limits are
/// process-wide, hence here, in the serial project.
/// </summary>
public sealed class StarvedPoolTests(ITestOutputHelper output) : IDisposable
{
    // A call that needs a worker of its own waits until the held workers let go after this long.
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(10);

    private const int Rows = 20_000;

    private readonly string _dir = Path.Combine(Path.GetTempPath(), $"starved_pool_{Guid.NewGuid():N}");

    public void Dispose()
    {
        if (Directory.Exists(_dir)) Directory.Delete(_dir, true);
    }

    /// <summary>
    /// The cases of this shard when <c>POLARS_TEST_SHARD=i/n</c> (1 ≤ i ≤ n) is set, every case otherwise: the
    /// cases run about a second each, one after another (the pool's limits are process-wide), so scripts/regress.sh runs
    /// them in n processes side by side. Shard i takes the cases whose index is i − 1 modulo n; a theory with fewer
    /// cases than shards gives each shard one of them (xunit fails a theory left without data).
    /// </summary>
    private static IEnumerable<object[]> Shard(IEnumerable<object[]> cases)
    {
        if (Environment.GetEnvironmentVariable("POLARS_TEST_SHARD") is not { Length: > 0 } shard) return cases;
        string[] parts = shard.Split('/');
        if (parts.Length != 2 || !int.TryParse(parts[0], out int i) || !int.TryParse(parts[1], out int n) || n < 1 || i < 1 || i > n)
            throw new ArgumentException($"POLARS_TEST_SHARD is '{shard}': expected i/n with 1 ≤ i ≤ n, e.g. 2/4.");
        object[][] all = [.. cases];
        return all.Length < n ? [all[(i - 1) % all.Length]] : all.Where((_, index) => index % n == i - 1);
    }

    private static readonly string[] Finishing =
    [
        "nothing queued (control)", "iceberg append", "iceberg append partitioned", "iceberg append orc", "delta append", "delta read from a checkpoint",
        "parquet writer, caller's batches", "parquet dataset writer partitioned", "ipc dataset writer", "avro dataset writer",
        "ipc reader", "ipc stream reader", "avro reader", "avro typed reader", "polars ReadAvro, a stream", "csv reader", "csv reader, columns from every row", "csv reader, UTF-16 stream", "json reader", "json reader, columns from every record", "json dataset reader, columns from every record", "csv parse, long text", "json parse, long text", "parquet reader", "orc reader", "orc reader, stream that cannot seek",
        "orc reader, source not local", "parquet reader, source not local", "parquet reader, nested pages counted",
        "parquet typed reader", "parquet reader, rows filtered", "parquet reader, source not local, rows by the page index", "parquet reader, a row group in slices",
        "parquet dataset reader", "parquet dataset reader, one thread", "csv dataset reader", "json dataset reader", "ipc dataset reader",
        "avro dataset reader", "orc dataset reader", "orc dataset reader, a stripe in slices", "orc dataset reader, one thread", "parquet dataset united", "csv dataset united", "json dataset united", "ipc dataset united", "avro dataset united",
        "orc dataset united", "dataset readers, one request at a time", "iceberg read", "iceberg delete merge-on-read", "iceberg delete copy-on-write", "iceberg merge",
        "iceberg publish (a copy)",
        "csv writer", "json writer", "csv dataset writer", "json dataset writer", "ipc writer",
        "parquet writer, writer's batches", "parquet dataset writer", "delta checkpoint read side by side",
        "request gate, a place freed by another thread", "csv typed reader", "json typed reader",
        "database read (prefetched batches)", "ordered maps, stopped early",
        "managed engine, a filter", "managed engine, a filter left early", "managed engine, rows limited", "managed engine, groups sorted", "managed engine, rows joined", "managed engine, rows windowed", "managed engine, groups leveled",
        "managed engine, a LINQ query over rows", "managed engine, a LINQ query over rows left early", "managed engine, a LINQ query of groups sorted", "managed engine, a LINQ query of rows joined", "managed engine, a LINQ query of the last row", "managed engine, a LINQ query over a list held",
        "iceberg compaction, groups side by side", "delta optimize, bins side by side",
        "excel writer", "excel reader", "excel reader, stream that cannot seek",
        "excel reader, ods", "excel reader, xls", "excel workbook sheets, ods", "excel workbook sheets, xls",
        "parquet writer, Bloom filters and order checked", "parquet writer, encrypted",
        "parquet dataset rows counted", "parquet dataset rows counted, filtered", "parquet dataset typed rows, filtered",
        "parquet footers, tails read", "parquet footers, sizes listed",
        "linq method over groups, a batch in parts",
        "managed engine, files joined by their keys", "managed engine, files joined by their keys beside a filter",
        "managed engine, a sorted file read with its order checked", "managed engine, a file read from its end", "managed engine, a sorted file sorted the other way round", "managed engine, sorted files merged by their keys", "managed engine, a sorted file grouped as its rows come",
        "managed engine, a sorted file grouped as its rows come, a group over many batches",
        "managed engine, sorted files merged by their keys, hardly a byte held ahead", "managed engine, files sorted in opposite orders merged by their keys",
        "managed engine, a LINQ query scans parquet files", "managed engine, a LINQ query scans csv files", "managed engine, a LINQ query scans json files", "managed engine, a LINQ query scans ipc files", "managed engine, a LINQ query scans orc files", "managed engine, a LINQ query scans avro files", "managed engine, a LINQ query scans an xlsx file",
        "a LINQ query written to parquet", "a LINQ query written to csv", "a LINQ query written to json", "a LINQ query written to ipc", "a LINQ query written to avro", "a LINQ query written to excel",
        "a LINQ query written as a dataset, partitioned",
        "managed engine, a SQL query read as objects", "managed engine, a SQL query read by a data reader", "managed engine, a SQL query of files its text names, read as objects", "managed engine, a SQL query of a Delta table",
        "managed engine, a frame of a data reader's rows",
    ];

    // Where the call runs: a worker of the pool can run work it queued itself (its own queue); a thread of its own
    // (a caller's, a long-running one) cannot.
    private static readonly string[] Places = ["on a pool thread", "on a thread of its own"];

    public static IEnumerable<object[]> Calls() => Shard(Finishing.SelectMany(call => Places.Select(place => (object[])[call, place])));

    [Theory]
    [MemberData(nameof(Calls))]
    public void A_blocking_call_finishes_with_no_worker_to_spare(string call, string place)
    {
        Directory.CreateDirectory(_dir);
        TimeSpan took = Measure(Arrange(call), place, spare: 0);
        output.WriteLine($"{call} {place}: {took.TotalMilliseconds:F0} ms");
        Assert.True(took < Limit, $"{call} {place} waited for a thread-pool worker ({took.TotalSeconds:F1} s): work it queued to the pool ran only once the held workers let go.");
    }

    private static readonly string[] AsyncCalls = ["ipc stream write async", "ipc sink async", "parquet sink async"];

    public static IEnumerable<object[]> Asynchronous() => Shard(AsyncCalls.SelectMany(call => Places.Select(place => (object[])[call, place])));

    /// <summary>
    /// An asynchronous call waited for with one worker of the pool free (its continuations' worker) finishes: none of its
    /// parts holds a worker while it waits for another (native output written on a thread of its own, its pump on the
    /// pool), so one is enough.
    /// </summary>
    [Theory]
    [MemberData(nameof(Asynchronous))]
    public void An_async_call_finishes_with_one_worker_to_spare(string call, string place)
    {
        // Output past the pipe's pause threshold (about 1 MB): the native writer waits for the pump.
        DataFrame frame = Frame(200_000);
        Func<Stream, Task> write = call switch
        {
            "ipc stream write async" => stream => frame.WriteIpcStreamAsync(stream),
            "ipc sink async" => stream => frame.Lazy().SinkIpcAsync(stream),
            "parquet sink async" => stream => frame.Lazy().SinkParquetAsync(stream, ParquetCompression.None),
            _ => throw new ArgumentException(call),
        };
        long written = 0;
        TimeSpan took = Measure(() =>
        {
            using var stream = new MemoryStream();
            write(stream).GetAwaiter().GetResult();
            written = stream.Length;
        }, place, spare: 1);
        frame.Dispose();
        output.WriteLine($"{call} {place}: {took.TotalMilliseconds:F0} ms, {written} bytes");
        Assert.True(written > 2 << 20, $"{call} wrote {written} bytes: too few to fill the pipe");
        Assert.True(took < Limit, $"{call} {place} waited for a second thread-pool worker ({took.TotalSeconds:F1} s).");
    }

    public static IEnumerable<object[]> AllPlaces() => Shard(Places.Select(place => (object[])[place]));

    private static readonly string[] ManagedAsyncWrites = ["parquet writer async, caller's batches", "parquet writer async, writer's batches", "parquet typed writer async"];

    public static IEnumerable<object[]> ManagedAsynchronous() => Shard(ManagedAsyncWrites.SelectMany(call => Places.Select(place => (object[])[call, place])));

    /// <summary>
    /// A managed asynchronous write (its row groups written behind as tasks), waited for with one worker of the pool
    /// free, finishes.
    /// </summary>
    [Theory]
    [MemberData(nameof(ManagedAsynchronous))]
    public void A_managed_async_write_finishes_with_one_worker_to_spare(string call, string place)
    {
        Directory.CreateDirectory(_dir);
        TimeSpan took = Measure(() =>
        {
            using var stream = File.Create(At("w.parquet"));
            switch (call)
            {
                case "parquet typed writer async":
                    TypedAsync(stream).GetAwaiter().GetResult();
                    break;
                default:
                    var ownership = call.EndsWith("caller's batches") ? BatchOwnership.Caller : BatchOwnership.Writer;
                    BatchesAsync(stream, ownership).GetAwaiter().GetResult();
                    break;
            }
        }, place, spare: 1);
        output.WriteLine($"{call} {place}: {took.TotalMilliseconds:F0} ms");
        Assert.True(took < Limit, $"{call} {place} waited for a second thread-pool worker ({took.TotalSeconds:F1} s).");

        static async Task TypedAsync(Stream stream)
        {
            await using var writer = ParquetWriter<Row>.Create(stream, new ParquetWriteOptions { RowGroupRows = 4096 }, leaveOpen: true, ownership: BatchOwnership.Writer);
            await writer.WriteRowsAsync(AsyncRows(Make(Rows)));
            await writer.CompleteAsync();
        }

        static async Task BatchesAsync(Stream stream, BatchOwnership ownership)
        {
            await using var writer = ParquetWriter.Create(stream, SortedIds(1000).Schema, new ParquetWriteOptions { RowGroupRows = 30_000 }, leaveOpen: true, ownership: ownership);
            await foreach (RecordBatch batch in Batches()) await writer.WriteAsync(batch);
            await writer.CompleteAsync();
        }

        static async IAsyncEnumerable<RecordBatch> Batches()
        {
            for (int k = 0; k < 8; k++)
            {
                await Task.Yield();
                yield return SortedIds(20_000);
            }
        }

        static async IAsyncEnumerable<Row> AsyncRows(Row[] rows)
        {
            foreach (Row row in rows)
            {
                if (row.Id % 4096 == 0) await Task.Yield();
                yield return row;
            }
        }
    }

    private static readonly string[] AsyncDatasetWrites =
    [
        "parquet dataset writer", "csv dataset writer", "json dataset writer", "ipc dataset writer", "avro dataset writer",
        "parquet typed dataset writer", "csv typed dataset writer", "json typed dataset writer", "ipc typed dataset writer", "avro typed dataset writer",
        "a LINQ query written as a parquet dataset",
    ];

    public static IEnumerable<object[]> AsynchronousDatasetWrites() => Shard(AsyncDatasetWrites.SelectMany(call => Places.Select(place => (object[])[call, place])));

    /// <summary>
    /// An asynchronous dataset write to a local store, waited for with no worker of the pool to spare, finishes: its rows
    /// are grouped and encoded on the calling thread, a file published there when no helper takes it (no hop to the pool).
    /// </summary>
    [Theory]
    [MemberData(nameof(AsynchronousDatasetWrites))]
    public void An_async_dataset_write_finishes_with_no_worker_to_spare(string call, string place)
    {
        Directory.CreateDirectory(_dir);
        string path = At("d");
        Func<Task> write = call switch
        {
            "parquet dataset writer" => () => ParquetDatasetWriter.WriteAsync(path, PartedSchema, PartedBatches(), dataset: new() { PartitionBy = ["Part"] }),
            "csv dataset writer" => () => CsvDatasetWriter.WriteAsync(path, PartedSchema, PartedBatches(), dataset: new() { PartitionBy = ["Part"] }),
            "json dataset writer" => () => JsonDatasetWriter.WriteAsync(path, PartedSchema, PartedBatches(), dataset: new() { PartitionBy = ["Part"] }),
            "ipc dataset writer" => () => IpcDatasetWriter.WriteAsync(path, PartedSchema, PartedBatches(), dataset: new() { PartitionBy = ["Part"] }),
            "avro dataset writer" => () => AvroDatasetWriter.WriteAsync(path, PartedSchema, PartedBatches(), dataset: new() { PartitionBy = ["Part"] }),
            "parquet typed dataset writer" => () => ParquetDatasetWriter.WriteRowsAsync(path, Make(Rows), dataset: new() { PartitionBy = ["Part"] }),
            "csv typed dataset writer" => () => CsvDatasetWriter.WriteRowsAsync(path, Make(Rows), dataset: new() { PartitionBy = ["Part"] }),
            "json typed dataset writer" => () => JsonDatasetWriter.WriteRowsAsync(path, Make(Rows), dataset: new() { PartitionBy = ["Part"] }),
            "ipc typed dataset writer" => () => IpcDatasetWriter.WriteRowsAsync(path, Make(Rows), dataset: new() { PartitionBy = ["Part"] }),
            "a LINQ query written as a parquet dataset" => () => Asked().WriteParquetDatasetAsync(path, dataset: new() { PartitionBy = ["Part"] }),
            _ => () => AvroDatasetWriter.WriteRowsAsync(path, Make(Rows), dataset: new() { PartitionBy = ["Part"] }),
        };
        TimeSpan took = Measure(() => write().GetAwaiter().GetResult(), place, spare: 0);
        output.WriteLine($"{call} async {place}: {took.TotalMilliseconds:F0} ms");
        Assert.True(took < Limit, $"{call} async {place} waited for a thread-pool worker ({took.TotalSeconds:F1} s).");
        Assert.Equal(4, Directory.GetDirectories(path).Length);
    }

    private static readonly Schema PartedSchema = new(
        [new Apache.Arrow.Field("Id", Apache.Arrow.Types.Int64Type.Default, false), new Apache.Arrow.Field("Part", Apache.Arrow.Types.StringType.Default, false)], null);

    // Batches of rows in 4 parts, made on the caller's thread (no hop to the pool of their own).
    private static async IAsyncEnumerable<RecordBatch> PartedBatches()
    {
        for (int b = 0; b < 4; b++)
        {
            await Task.CompletedTask;
            int rows = Rows / 4, first = b * rows;
            yield return new RecordBatch(PartedSchema,
            [
                new Int64Array.Builder().AppendRange(Enumerable.Range(first, rows).Select(i => (long)i)).Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance),
                new StringArray.Builder().AppendRange(Enumerable.Range(first, rows).Select(i => $"p{i % 4}")).Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance),
            ], rows);
        }
    }

    private static readonly string[] AsyncClosedSources = ["parquet", "csv", "json", "ipc", "avro", "orc"];

    public static IEnumerable<object[]> AsynchronouslyClosedSources() => Shard(AsyncClosedSources.SelectMany(call => Places.Select(place => (object[])[call, place])));

    /// <summary>
    /// A blocking dataset read whose store opens sources that close only asynchronously, and need the pool to (an
    /// outside store's), finishes with no worker of the pool to spare: a file let go starts its source's disposal and
    /// does not wait for it; every source is closed once the pool is free again.
    /// </summary>
    [Theory]
    [MemberData(nameof(AsynchronouslyClosedSources))]
    public void A_dataset_read_of_sources_closed_asynchronously_finishes_with_no_worker_to_spare(string format, string place)
    {
        Directory.CreateDirectory(_dir);
        string glob = format switch
        {
            "orc" => OrcCopies("d"),
            _ => DatasetOf(format),
        };
        var store = new ClosedAsynchronously(new Kaminari.Seseragi.Files.IO.LocalFileStore());
        long expected = format == "orc" ? 7500 : Rows;
        TimeSpan took = Measure(() =>
        {
            long rows;
            switch (format)
            {
                case "parquet": { using var d = ParquetDataset.Open(glob, new ParquetDatasetOptions { Store = store }); using var r = d.OpenReader(); rows = Count(r.ReadBatches()); break; }
                case "csv": { using var d = CsvDataset.Open(glob, new CsvDatasetOptions { Store = store }); using var r = d.OpenReader(); rows = Count(r.ReadBatches()); break; }
                case "json": { using var d = JsonDataset.Open(glob, new JsonDatasetOptions { Store = store }); using var r = d.OpenReader(); rows = Count(r.ReadBatches()); break; }
                case "ipc": { using var d = IpcDataset.Open(glob, new IpcDatasetOptions { Store = store }); using var r = d.OpenReader(); rows = Count(r.ReadBatches()); break; }
                case "avro": { using var d = AvroDataset.Open(glob, new AvroDatasetOptions { Store = store }); using var r = d.OpenReader(); rows = Count(r.ReadBatches()); break; }
                default: { using var d = OrcDataset.Open(glob, new OrcDatasetOptions { Store = store }); using var r = d.OpenReader(); rows = Count(r.ReadBatches()); break; }
            }
            Assert.Equal(expected, rows);
        }, place, spare: 0);
        output.WriteLine($"{format} dataset read, sources closed asynchronously, {place}: {took.TotalMilliseconds:F0} ms, {store.Opened} sources");
        Assert.True(took < Limit, $"{format} dataset read {place} waited for a thread-pool worker ({took.TotalSeconds:F1} s): a source's disposal was waited for.");
        Assert.True(store.Opened > 0);
        for (var waited = Stopwatch.StartNew(); store.Closed < store.Opened && waited.Elapsed < TimeSpan.FromSeconds(10);) Thread.Sleep(10);
        Assert.Equal(store.Opened, store.Closed);
    }

    /// <summary>
    /// Iceberg's position deletes read blocking from a store whose sources close only asynchronously, and need the pool
    /// to, finish with no worker of the pool to spare: the delete file's source is let go without waiting for its
    /// disposal, which ends once the pool is free again.
    /// </summary>
    [Theory]
    [MemberData(nameof(AllPlaces))]
    public void Position_deletes_read_from_sources_closed_asynchronously_finish_with_no_worker_to_spare(string place)
    {
        Directory.CreateDirectory(_dir);
        string deletes = At("deletes.parquet");
        var path = new StringArray.Builder().AppendRange(["data.parquet", "data.parquet", "other.parquet"]).Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance);
        var pos = new Int64Array.Builder().AppendRange([2L, 7L, 1L]).Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance);
        var schema = new Schema([new Apache.Arrow.Field("file_path", path.Data.DataType, false), new Apache.Arrow.Field("pos", pos.Data.DataType, false)], null);
        using (var batch = new RecordBatch(schema, [path, pos], 3))
        using (var writer = ParquetWriter.Create(File.Create(deletes), schema))
        {
            writer.Write(batch);
            writer.Complete();
        }
        Kaminari.Seseragi.Lakehouse.Iceberg.Manifests.ContentFile Entry(string at, Kaminari.Seseragi.Lakehouse.Iceberg.Manifests.FileContent content, long rows, long size) => new()
        {
            Status = Kaminari.Seseragi.Lakehouse.Iceberg.Manifests.EntryStatus.Added, DataSequenceNumber = 1, FileSequenceNumber = 1, Content = content,
            FilePath = at, FileFormat = "PARQUET", SpecId = 0, Partition = [], RecordCount = rows, FileSizeInBytes = size,
        };
        var task = new Kaminari.Seseragi.Lakehouse.Iceberg.Scan.ScanTask(
            Entry("data.parquet", Kaminari.Seseragi.Lakehouse.Iceberg.Manifests.FileContent.Data, 10, 100),
            [Entry(deletes, Kaminari.Seseragi.Lakehouse.Iceberg.Manifests.FileContent.PositionDeletes, 3, new FileInfo(deletes).Length)], null, []);
        var store = new ClosedAsynchronously(new Kaminari.Seseragi.Files.IO.LocalFileStore());
        long kept = 0;
        TimeSpan took = Measure(() => kept = new Kaminari.Seseragi.Lakehouse.Iceberg.Scan.PositionDeletes(store, static p => p).Kept(task)!.RowCount, place, spare: 0);
        output.WriteLine($"position deletes, source closed asynchronously, {place}: {took.TotalMilliseconds:F0} ms");
        Assert.True(took < Limit, $"position deletes {place} waited for a thread-pool worker ({took.TotalSeconds:F1} s): a source's disposal was waited for.");
        Assert.Equal(8, kept);
        Assert.Equal(1, store.Opened);
        for (var waited = Stopwatch.StartNew(); store.Closed < store.Opened && waited.Elapsed < TimeSpan.FromSeconds(10);) Thread.Sleep(10);
        Assert.Equal(1, store.Closed);
    }

    /// <summary>A dataset of the format written under d (4 partitions), its glob.</summary>
    private string DatasetOf(string format)
    {
        string path = At("d");
        switch (format)
        {
            case "parquet":
                ParquetDatasetWriter.WriteRows(path, Make(Rows), dataset: new() { PartitionBy = ["Part"] });
                return path + "/**/*.parquet";
            case "csv":
                CsvDatasetWriter.WriteRows(path, Make(Rows), dataset: new() { PartitionBy = ["Part"] });
                return path + "/**/*.csv";
            case "json":
                JsonDatasetWriter.WriteRows(path, Make(Rows), dataset: new() { PartitionBy = ["Part"] });
                return path + "/**/*.json*";
            case "ipc":
                IpcDatasetWriter.WriteRows(path, Make(Rows), dataset: new() { PartitionBy = ["Part"] });
                return path + "/**/*.arrow";
            default:
                AvroDatasetWriter.WriteRows(path, Make(Rows), dataset: new() { PartitionBy = ["Part"] });
                return path + "/**/*.avro";
        }
    }

    /// <summary>
    /// A local store whose sources are only <see cref="IAsyncDisposable"/>, their disposal finishing on the pool (as an
    /// outside store's might); read as local files are (local limits, mapped, small reads cheap: a remote store's blocking
    /// reads wait for the pool anyway).
    /// </summary>
    private sealed class ClosedAsynchronously(Kaminari.Seseragi.Files.IO.LocalFileStore inner)
        : Kaminari.Seseragi.Files.IO.IFileStore, Kaminari.Seseragi.Files.IO.IDirectoryAware, Kaminari.Seseragi.Files.IO.ILocalFileStore
    {
        public bool IsDirectory(string path) => ((Kaminari.Seseragi.Files.IO.IDirectoryAware)inner).IsDirectory(path);

        private int _opened, _closed;

        public int Opened => Volatile.Read(ref _opened);

        public int Closed => Volatile.Read(ref _closed);

        public bool CanList => inner.CanList;

        public IAsyncEnumerable<Kaminari.Seseragi.Files.IO.StoredFile> ListAsync(string prefix, bool recursive, CancellationToken cancellationToken = default) =>
            inner.ListAsync(prefix, recursive, cancellationToken);

        public ValueTask<Kaminari.Seseragi.Files.IO.StoredFile?> StatAsync(string path, CancellationToken cancellationToken = default) => inner.StatAsync(path, cancellationToken);

        public async ValueTask<Kaminari.Seseragi.Files.IO.IRandomAccess> OpenAsync(Kaminari.Seseragi.Files.IO.StoredFile file, CancellationToken cancellationToken = default) =>
            Wrap(await inner.OpenAsync(file, cancellationToken).ConfigureAwait(false));

        public async ValueTask<Kaminari.Seseragi.Files.IO.IRandomAccess?> OpenAsync(string path, CancellationToken cancellationToken = default) =>
            await inner.OpenAsync(path, cancellationToken).ConfigureAwait(false) is { } source ? Wrap(source) : null;

        private Source Wrap(Kaminari.Seseragi.Files.IO.IRandomAccess source)
        {
            Interlocked.Increment(ref _opened);
            return new Source(source, this);
        }

        private sealed class Source(Kaminari.Seseragi.Files.IO.IRandomAccess inner, ClosedAsynchronously owner)
            : Kaminari.Seseragi.Files.IO.IRandomAccess, Kaminari.Seseragi.Files.IO.ILocalSource, IAsyncDisposable
        {
            private int _disposed;

            public long Length => inner.Length;

            public int ReadAt(long offset, Span<byte> destination) => inner.ReadAt(offset, destination);

            public ValueTask<int> ReadAtAsync(long offset, Memory<byte> destination, CancellationToken cancellationToken) =>
                inner.ReadAtAsync(offset, destination, cancellationToken);

            public bool TryGetMemory(out ReadOnlyMemory<byte> memory) => ((Kaminari.Seseragi.Files.IO.ILocalSource)inner).TryGetMemory(out memory);

            public bool SmallReadsAreCheap => ((Kaminari.Seseragi.Files.IO.ILocalSource)inner).SmallReadsAreCheap;

            public Kaminari.Sazanami.Buffers.MappedFile? Map(out long start) => ((Kaminari.Seseragi.Files.IO.ILocalSource)inner).Map(out start);

            public async ValueTask DisposeAsync()
            {
                if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
                await Task.Yield(); // on the pool from here
                (inner as IDisposable)?.Dispose();
                Interlocked.Increment(ref owner._closed);
            }
        }
    }

    // Rows of increasing ids and a few strings.
    private static RecordBatch SortedIds(int rows, Func<int, int>? id = null)
    {
        var ids = new Int64Array.Builder();
        var names = new StringArray.Builder();
        for (int i = 0; i < rows; i++)
        {
            ids.Append(id is null ? i : id(i));
            names.Append($"name {i % 100}");
        }
        Int64Array column = ids.Build();
        StringArray name = names.Build();
        return new RecordBatch(new Schema([new Apache.Arrow.Field("id", column.Data.DataType, false), new Apache.Arrow.Field("name", name.Data.DataType, true)], null), [column, name], rows);
    }

    /// <summary>
    /// An asynchronous read of an IPC stream that reads ahead (a task reading the stream asynchronously, the decodes as
    /// work items), waited for with one worker of the pool free, finishes.
    /// </summary>
    [Theory]
    [MemberData(nameof(AllPlaces))]
    public void An_async_ipc_stream_read_finishes_with_one_worker_to_spare(string place)
    {
        Directory.CreateDirectory(_dir);
        Written("w.arrows", path => { using var writer = IpcWriter<Row>.Create(File.Create(path), new IpcWriteOptions { Format = IpcFormat.Stream }); writer.WriteRows(Make(Rows)); writer.Flush(); writer.WriteRows(Make(Rows)); writer.Complete(); });
        long rows = 0;
        TimeSpan took = Measure(() =>
        {
            rows = Read().GetAwaiter().GetResult();

            async Task<long> Read()
            {
                await using IpcStreamReader reader = await IpcStreamReader.OpenAsync(File.OpenRead(At("w.arrows")), new IpcReadOptions { MaxDegreeOfParallelism = 4 });
                long n = 0;
                await foreach (RecordBatch batch in reader.ReadBatchesAsync()) using (batch) n += batch.Length;
                return n;
            }
        }, place, spare: 1);
        output.WriteLine($"ipc stream read async {place}: {took.TotalMilliseconds:F0} ms");
        Assert.Equal(2 * Rows, rows);
        Assert.True(took < Limit, $"ipc stream read async {place} waited for a second thread-pool worker ({took.TotalSeconds:F1} s).");
    }

    // Runs the call on a full pool (see OnAFullPool) from the place given: a worker of the pool or a thread of its own.
    private static TimeSpan Measure(Action blocking, string place, int spare)
    {
        bool pool = place == Places[0];
        TimeSpan took = default;
        Exception? failure = null;
        void Run()
        {
            try
            {
                Assert.Equal(pool, Thread.CurrentThread.IsThreadPoolThread);
                took = OnAFullPool(blocking, spare);
            }
            catch (Exception e)
            {
                failure = e;
            }
        }
        if (pool)
        {
            using var ran = new ManualResetEventSlim();
            ThreadPool.UnsafeQueueUserWorkItem(_ =>
            {
                Run();
                ran.Set();
            }, null);
            ran.Wait();
        }
        else
        {
            var own = new Thread(Run);
            own.Start();
            own.Join();
        }
        if (failure is not null) System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(failure);
        return took;
    }

    /// <summary>
    /// Runs <paramref name="call"/> on this thread while every other worker of the thread pool is held and the pool may
    /// not grow (checked: a work item queued then does not run). After <see cref="Limit"/> a watchdog thread (not the
    /// pool's) lets the held workers go and the pool grow again, so a call that waits for the pool still ends — even one
    /// whose own workers wait for one another. Returns how long the call took.
    /// </summary>
    /// <param name="call">The call.</param>
    /// <param name="spare">Workers let go before the call starts (free for it: an asynchronous call's continuations).</param>
    internal static TimeSpan OnAFullPool(Action call, int spare = 0)
    {
        ThreadPool.GetMaxThreads(out int workers, out int ports);
        ThreadPool.GetMinThreads(out int minWorkers, out _);
        // As many as there are (the earlier tests' may be more than the processors), each held or busy already: the
        // pool may not grow past them.
        int threads = Math.Max(Math.Max(Environment.ProcessorCount, minWorkers), ThreadPool.ThreadCount);
        Assert.True(ThreadPool.SetMaxThreads(threads, ports), $"the pool's workers could not be limited to {threads}");
        // Not disposed: a held worker or the watchdog may still be leaving its wait.
        var release = new ManualResetEventSlim();
        var spared = new SemaphoreSlim(0);
        var calling = new ManualResetEventSlim();
        var finished = new ManualResetEventSlim();
        var watch = new Stopwatch();
        var watchdog = new Thread(() =>
        {
            calling.Wait();
            if (finished.Wait(Limit)) return;
            ThreadPool.SetMaxThreads(workers, ports);
            release.Set();
        }) { IsBackground = true, Name = "starved pool watchdog" };
        try
        {
            // Some workers are busy already (the test runner's own): a holder for every worker, those that find none
            // free wait in the queue, ahead of anything the call queues, and take a worker as soon as one is free.
            int holding = 0;
            for (int i = 0; i < threads; i++)
                ThreadPool.UnsafeQueueUserWorkItem(_ =>
                {
                    Interlocked.Increment(ref holding);
                    while (!release.IsSet && !spared.Wait(50)) { }
                    Interlocked.Decrement(ref holding);
                }, null);
            var started = Stopwatch.StartNew();
            // Every free worker takes a holder at once; settled once no more start for a while (a worker busy already —
            // a server's loop an earlier test left — is as good as held: it runs nothing the call queues either).
            for (int seen = -1; seen != Volatile.Read(ref holding) && started.Elapsed < TimeSpan.FromSeconds(5);)
            {
                seen = Volatile.Read(ref holding);
                Thread.Sleep(300);
            }
            int ran = 0;
            ThreadPool.UnsafeQueueUserWorkItem(_ => Volatile.Write(ref ran, 1), null);
            Thread.Sleep(200);
            Assert.True(Volatile.Read(ref ran) == 0, "a worker of the pool was still free");
            if (spare > 0)
            {
                // The holders still queued (no worker free for them) leave as soon as they start, then `spare` of those
                // holding go: that many workers free.
                int held = Volatile.Read(ref holding);
                spared.Release(threads - held + spare);
                var letting = Stopwatch.StartNew();
                while (Volatile.Read(ref holding) > held - spare && letting.Elapsed < TimeSpan.FromSeconds(5)) Thread.Sleep(10);
                Assert.True(Volatile.Read(ref holding) <= held - spare, $"{spare} held workers were not let go");
            }
            watchdog.Start();
            watch.Start();
            calling.Set();
            call();
            watch.Stop();
        }
        finally
        {
            finished.Set();
            calling.Set();
            release.Set();
            ThreadPool.SetMaxThreads(workers, ports);
        }
        return watch.Elapsed;
    }

    private string At(string name) => Path.Combine(_dir, name);

    private static string ExcelFixture(string name) => Path.Combine(AppContext.BaseDirectory, "TestData", "excel", name);

    /// <summary>An ORC file of 25 stripes (ORC Java's, kept in the Files tests' data).</summary>
    private static string OrcFixture => Path.Combine(AppContext.BaseDirectory, "TestData", "orc", "TestOrcFile.testMemoryManagementV11.orc");

    /// <summary>Three copies of <see cref="OrcFixture"/> (75 stripes, 7500 rows) in directory <paramref name="name"/>; its glob.</summary>
    private string OrcCopies(string name)
    {
        Directory.CreateDirectory(At(name));
        for (int i = 0; i < 3; i++) File.Copy(OrcFixture, Path.Combine(At(name), $"{i}.orc"));
        return At(name) + "/*.orc";
    }

    /// <summary>An ORC file of one stripe of 1.3 million random doubles, uncompressed (about 10 MB).</summary>
    private static void BigOrc(string path)
    {
        var random = new Random(1);
        var x = new DoubleArray.Builder().AppendRange(Enumerable.Range(0, 1_300_000).Select(_ => random.NextDouble()))
            .Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance);
        var schema = new Apache.Arrow.Schema([new Apache.Arrow.Field("x", x.Data.DataType, false)], null);
        using var writer = OrcWriter.Create(File.Create(path), schema, new OrcWriteOptions { Compression = OrcCompression.None });
        writer.Write(new RecordBatch(schema, [x], x.Length));
        writer.Complete();
    }

    /// <summary>A file read as a store's object is (not a local source).</summary>
    private sealed class NotLocal(string path) : Kaminari.Seseragi.Files.IO.IRandomAccess, IDisposable
    {
        private readonly Microsoft.Win32.SafeHandles.SafeFileHandle _handle = File.OpenHandle(path);

        public long Length => RandomAccess.GetLength(_handle);

        public int ReadAt(long offset, Span<byte> destination)
        {
            int total = 0;
            for (int n; total < destination.Length && (n = RandomAccess.Read(_handle, destination[total..], offset + total)) > 0;) total += n;
            return total;
        }

        public ValueTask<int> ReadAtAsync(long offset, Memory<byte> destination, CancellationToken cancellationToken) =>
            ValueTask.FromResult(ReadAt(offset, destination.Span));

        public void Dispose() => _handle.Dispose();
    }

    /// <summary>A stream that cannot seek (a socket, a pipe).</summary>
    private sealed class ForwardOnly(Stream inner) : Stream
    {
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override int Read(byte[] buffer, int offset, int count) => inner.Read(buffer, offset, count);
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        protected override void Dispose(bool disposing)
        {
            if (disposing) inner.Dispose();
            base.Dispose(disposing);
        }
    }

    // Rows of an integer and a string column, for Excel (written with shared strings).
    private static RecordBatch ExcelBatch()
    {
        var ids = new Int64Array.Builder();
        var names = new StringArray.Builder();
        for (int i = 0; i < Rows; i++)
        {
            ids.Append(i);
            names.Append($"name {i % 100}");
        }
        Int64Array id = ids.Build();
        StringArray name = names.Build();
        return new RecordBatch(new Schema([new Apache.Arrow.Field("id", id.Data.DataType, true), new Apache.Arrow.Field("name", name.Data.DataType, true)], null), [id, name], Rows);
    }

    // A query with something to do before its rows are written.
    private static IQueryable<Row> Asked() => Kaminari.Linq.QueryExtensions.AsQuery(Make(Rows)).Where(static r => r.Id >= 0).OrderByDescending(static r => r.Id);

    private static Row[] Make(int count, int from = 0) =>
        [.. Enumerable.Range(from, count).Select(i => new Row(i, $"p{i % 4}", i * 0.5, $"row {i}"))];

    private static DataFrame Frame(int count, int from = 0) => DataFrame.From(Make(count, from));

    private static long Count(IEnumerable<RecordBatch> batches)
    {
        long rows = 0;
        foreach (RecordBatch batch in batches)
        {
            rows += batch.Length;
            batch.Dispose();
        }
        return rows;
    }

    /// <summary>Makes what the call needs (on a pool free to grow) and returns the call.</summary>
    /// <summary>A file system that does not read tails (its sizes come from listings).</summary>
    private sealed class Listed(Kaminari.Seseragi.Lakehouse.Engine.IFileSystem inner) : Kaminari.Seseragi.Lakehouse.Engine.IFileSystem
    {
        public ValueTask<IReadOnlyList<Kaminari.Seseragi.Lakehouse.Engine.FileEntry>> ListAsync(string directory, string? startFrom, bool async, CancellationToken cancellationToken) =>
            inner.ListAsync(directory, startFrom, async, cancellationToken);

        public ValueTask<bool> TryReadAllAsync(string path, System.Buffers.IBufferWriter<byte> into, bool async, CancellationToken cancellationToken) =>
            inner.TryReadAllAsync(path, into, async, cancellationToken);

        public ValueTask<Kaminari.Seseragi.Lakehouse.Engine.FileRead?> ReadRangeAsync(string path, long offset, Memory<byte> destination, string? version, bool async,
            CancellationToken cancellationToken) =>
            inner.ReadRangeAsync(path, offset, destination, version, async, cancellationToken);
    }

    /// <summary>A query of the managed engine, waited for: its threads are help, its reads are done on this one.</summary>
    private static void Engine(string call)
    {
        RecordBatch[] batches = [.. Enumerable.Range(0, 8).Select(static _ => SortedIds(10_000))];
        MemoryBatchSource source = new("rows", batches[0].Schema, batches);
        string id = source.Schema.Fields.First().Name;
        LogicalPlan rows = LogicalPlan.NewFilter(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), source.Schema), ScalarExpr.NewUnary(UnaryOp.IsNotNull, ScalarExpr.NewColumn(id)));
        LogicalPlan plan = call.EndsWith("sorted")
            ? LogicalPlan.NewSort(LogicalPlan.NewGroupBy(rows, ListModule.OfSeq([ScalarExpr.NewColumn(id)]), ListModule.OfSeq([Tuple.Create("n", ScalarExpr.NewAggregation(AggKind.Len, null, false))]), null, false),
                ListModule.OfSeq([new SortOrder(ScalarExpr.NewColumn(id), false, false)]))
            // Its build side, table and all, then the probe.
            : call.EndsWith("joined") ? LogicalPlan.NewJoin(rows, rows, ListModule.OfSeq([ScalarExpr.NewColumn(id)]), ListModule.OfSeq([ScalarExpr.NewColumn(id)]), JoinKind.Semi, null, JoinKeyCoalescing.Default, false, false)
            // By groups, and by the rows of each partition put together.
            : call.EndsWith("windowed") ? LogicalPlan.NewWithColumns(rows, ListModule.OfSeq([
                Tuple.Create("n", ScalarExpr.NewWindow(ScalarExpr.NewAggregation(AggKind.Len, null, false), ListModule.OfSeq([ScalarExpr.NewColumn(id)]), ListModule.OfSeq<SortOrder>([]), WindowFrame.Partition)),
                Tuple.Create("r", ScalarExpr.NewWindow(ScalarExpr.NewFunction(ScalarFunction.NewRank(Kaminari.Samidare.IR.RankMethod.Dense, null), ListModule.OfSeq<ScalarExpr>([]), LogicalType.Unknown), ListModule.OfSeq<ScalarExpr>([]), ListModule.OfSeq([new SortOrder(ScalarExpr.NewColumn(id), true, false)]), WindowFrame.Partition))]))
            // More groups than one thread puts together: every row, then each id of theirs.
            : call.EndsWith("leveled") ? LogicalPlan.NewGroupingSets(LogicalPlan.NewWithRowIndex(rows, "row", null), new(ListModule.OfSeq([Tuple.Create("row", ScalarExpr.NewColumn("row")), Tuple.Create("id", ScalarExpr.NewColumn(id))]),
                ListModule.OfSeq([Tuple.Create("n", ScalarExpr.NewAggregation(AggKind.Len, null, false))]), ListModule.OfSeq([Level(0, 1), Level(1), Level()]), ListModule.OfSeq(["row", "id", "n"]), false, null))
            // The rows up to the limit are made by a run of their own, which the thread that reads them waits for.
            : call.EndsWith("limited") ? LogicalPlan.NewFilter(LogicalPlan.NewLimit(rows, 1000, 70_000), ScalarExpr.NewUnary(UnaryOp.IsNotNull, ScalarExpr.NewColumn(id)))
            : rows;
        static Tuple<FSharpList<int>, FSharpMap<string, ScalarExpr>> Level(params int[] keys) => Tuple.Create(ListModule.OfArray(keys), MapModule.Empty<string, ScalarExpr>());
        using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], new EngineOptions(BatchRows: 1000, Threads: 4, MorselRows: 2048)).Execute();
        long count = 0;
        while (stream.ReadNextRecordBatch() is { } batch)
        {
            using (batch) count += batch.Length;
            if (call.EndsWith("early")) break;
        }
        if (!call.EndsWith("early")) Assert.Equal(call.EndsWith("sorted") ? 10_000 : call.EndsWith("leveled") ? 90_001 : call.EndsWith("limited") ? 70_000 : 80_000, count);
        foreach (RecordBatch batch in batches) batch.Dispose();
    }

    private sealed record Queried(int Id, string Part);

    private sealed record WidelyQueried(long Id, string Part);

    private static void Scanned(string format, string path, Queried[] rows)
    {
        switch (format)
        {
            case "parquet": { using var w = ParquetWriter<Queried>.Create(path, new ParquetWriteOptions { RowGroupRows = 5_000 }); w.WriteRows(rows); break; }
            case "csv": { using var w = Kaminari.Seseragi.Files.Csv.CsvWriter<Queried>.Create(path); w.WriteRows(rows); break; }
            case "json": { using var w = Kaminari.Seseragi.Files.Json.JsonWriter<Queried>.Create(path); w.WriteRows(rows); break; }
            case "ipc": { using var w = Kaminari.Seseragi.Files.Ipc.IpcWriter<Queried>.Create(path); w.WriteRows(rows); break; }
            case "avro": { using var w = Kaminari.Seseragi.Files.Avro.AvroWriter<Queried>.Create(path); w.WriteRows(rows); break; }
            default:
            {
                using Kaminari.Sazanami.Data.Building.ArrowRowBuilder<Queried> builder = new();
                builder.AppendRange(rows);
                using RecordBatch batch = builder.ExportBatch();
                using FileStream file = File.Create(path);
                using Kaminari.Seseragi.Files.Orc.OrcWriter w = Kaminari.Seseragi.Files.Orc.OrcWriter.Create(file, batch.Schema);
                w.Write(batch);
                w.Complete();
                break;
            }
        }
    }

    /// <summary>A LINQ query of the facade, its rows asked for: the rows it is over are enumerated and its batches read on the threads that run it.</summary>
    private static void Facade(string call)
    {
        IEnumerable<Queried> rows = Enumerable.Range(0, 80_000).Select(static i => new Queried(i, $"p{i % 1000}"));
        if (call.EndsWith("held")) rows = rows.ToList(); // several threads make its rows batches
        Kaminari.Query<Queried> query = Kaminari.Linq.QueryExtensions.AsQuery(rows, new EngineOptions(BatchRows: 1000, Threads: 4, MorselRows: 2048), 1000);
        if (call.EndsWith("sorted"))
        {
            var groups = query.Where(static r => r.Id >= 0).GroupBy(static r => r.Part).Select(static g => new { g.Key, N = g.Count() }).OrderBy(static r => r.Key).ToList();
            Assert.Equal(1000, groups.Count);
            Assert.All(groups, static g => Assert.Equal(80, g.N));
        }
        else if (call.EndsWith("held"))
        {
            Assert.Equal(40_000, query.Count(static r => r.Id % 2 == 0));
        }
        else if (call.EndsWith("last row"))
        {
            Assert.Equal(79_999, query.Last(static r => r.Id >= 0).Id);
        }
        else if (call.EndsWith("joined"))
        {
            Assert.Equal(40_000, query.Join(query.Where(static r => r.Id % 2 == 0), static r => r.Id, static r => r.Id, static (a, b) => new { a.Id, b.Part }).ToList().Count);
        }
        else if (call.EndsWith("early"))
        {
            foreach (Queried row in query.Where(static r => r.Id >= 0))
            {
                Assert.StartsWith("p", row.Part);
                break;
            }
        }
        else
        {
            Assert.Equal(80_000, query.Where(static r => r.Id >= 0).ToList().Count);
        }
    }

    private Action Arrange(string call)
    {
        string table = At("t");
        switch (call)
        {
            case "nothing queued (control)":
                return () => File.WriteAllText(At("control.txt"), "a file written on this thread");
            case "iceberg append":
                Iceberg.CreateTable(table, PolarsSchema.From<Row>());
                return () => { using DataFrame rows = Frame(Rows); rows.WriteIceberg(table); };
            case "iceberg append orc":
                // One ORC file: its columns written side by side, their chunks compressed by helpers.
                Iceberg.CreateTable(table, PolarsSchema.From<Row>(), properties: new Dictionary<string, string> { ["write.format.default"] = "orc" });
                return () => { using DataFrame rows = Frame(Rows); rows.WriteIceberg(table); };
            case "iceberg append partitioned":
                Iceberg.CreateTable(table, PolarsSchema.From<Row>(), [IcebergPartitionField.Identity("Part")]);
                return () => { using DataFrame rows = Frame(Rows); rows.WriteIceberg(table); };
            case "iceberg delete merge-on-read" or "iceberg delete copy-on-write":
                Iceberg.CreateTable(table, PolarsSchema.From<Row>(), [IcebergPartitionField.Identity("Part")],
                    properties: new Dictionary<string, string> { ["write.delete.mode"] = call.EndsWith("merge-on-read") ? "merge-on-read" : "copy-on-write" });
                using (DataFrame rows = Frame(Rows)) rows.WriteIceberg(table);
                return () => Iceberg.Delete(table, Col("Id") % 3L == 0L);
            case "iceberg merge":
                Iceberg.CreateTable(table, PolarsSchema.From<Row>(), [IcebergPartitionField.Identity("Part")]);
                using (DataFrame rows = Frame(Rows)) rows.WriteIceberg(table);
                return () => { using DataFrame source = Frame(Rows / 2, Rows / 4 * 3); source.MergeIceberg(table, ["Id"]).Execute(); };
            case "iceberg publish (a copy)":
                // A staged write published after main moved: the staged files read, a new snapshot committed.
                Iceberg.CreateTable(table, PolarsSchema.From<Row>(), [IcebergPartitionField.Identity("Part")]);
                using (DataFrame rows = Frame(Rows)) rows.WriteIceberg(table, wapId: "staged");
                using (DataFrame rows = Frame(Rows, Rows)) rows.WriteIceberg(table);
                return () => Iceberg.PublishChanges(table, "staged");
            case "iceberg read":
                Iceberg.CreateTable(table, PolarsSchema.From<Row>(), [IcebergPartitionField.Identity("Part")]);
                for (int i = 0; i < 3; i++)
                    using (DataFrame rows = Frame(Rows, i * Rows)) rows.WriteIceberg(table);
                return () => { using DataFrame read = DataFrame.ReadIceberg(table); Assert.Equal(3 * Rows, read.Height); };
            case "iceberg compaction, groups side by side":
                // Six files in each of four partitions: four groups.
                Iceberg.CreateTable(table, PolarsSchema.From<Row>(), [IcebergPartitionField.Identity("Part")]);
                for (int i = 0; i < 6; i++)
                {
                    using DataFrame rows = Frame(Rows / 10, i * Rows);
                    rows.WriteIceberg(table);
                }
                return () => Iceberg.RewriteDataFiles(table);
            case "delta optimize, bins side by side":
                for (int i = 0; i < 3; i++)
                {
                    using DataFrame rows = Frame(Rows / 10, i * Rows);
                    rows.WriteDelta(table, partitionBy: "Part", mode: DeltaSaveMode.Append);
                }
                return () => Delta.Optimize(table);
            case "delta append":
                using (DataFrame rows = Frame(Rows)) rows.WriteDelta(table);
                return () => { using DataFrame rows = Frame(Rows, Rows); rows.WriteDelta(table, mode: DeltaSaveMode.Append); };
            case "delta checkpoint read side by side":
            {
                // A checkpoint of more actions than one batch's few: their actions made side by side.
                var fs = new Kaminari.Seseragi.Lakehouse.Engine.LocalFileSystem(table);
                var create = Kaminari.Seseragi.Lakehouse.Delta.Transaction.Create(fs,
                    new Kaminari.Seseragi.Lakehouse.Delta.Actions.ProtocolAction { MinReaderVersion = 1, MinWriterVersion = 2 },
                    new Kaminari.Seseragi.Lakehouse.Delta.Actions.MetadataAction
                    {
                        Id = "t", SchemaString = """{"type":"struct","fields":[{"name":"id","type":"long","nullable":true,"metadata":{}}]}""",
                    });
                for (int n = 0; n < 40_000; n++)
                    create.Add(new Kaminari.Seseragi.Lakehouse.Delta.Actions.AddAction { Path = $"f{n}.parquet", Size = 100 + n, ModificationTime = n });
                create.Commit();
                Kaminari.Seseragi.Lakehouse.Delta.Checkpoints.Write(fs, Kaminari.Seseragi.Lakehouse.Delta.Snapshot.Load(fs));
                return () => Assert.Equal(40_000, Kaminari.Seseragi.Lakehouse.Delta.Snapshot.Load(new Kaminari.Seseragi.Lakehouse.Engine.LocalFileSystem(table)).Files.Count);
            }
            case "delta read from a checkpoint":
                for (int i = 0; i < 12; i++)
                    using (DataFrame rows = Frame(100, i * 100)) rows.WriteDelta(table, mode: DeltaSaveMode.Append);
                Assert.True(Directory.GetFiles(Path.Combine(table, "_delta_log"), "*.checkpoint.parquet").Length > 0, "no checkpoint was written");
                return () => { using DataFrame read = DataFrame.ReadDelta(table); Assert.Equal(1200, read.Height); };

            case "parquet writer, caller's batches" or "parquet writer, writer's batches":
                var ownership = call.EndsWith("caller's batches") ? BatchOwnership.Caller : BatchOwnership.Writer;
                return () =>
                {
                    using var writer = ParquetWriter<Row>.Create(File.Create(At("w.parquet")), new ParquetWriteOptions { RowGroupRows = 4096 }, ownership: ownership);
                    writer.WriteRows(Make(Rows));
                    writer.Complete();
                };
            case "parquet writer, Bloom filters and order checked":
                // A chunk of many distinct values (its filter finished in parts by helpers), its order checked beside its encoding.
                return () => ParquetWriter.Write(At("w.parquet"), SortedIds(300_000).Schema, [SortedIds(300_000)], new ParquetWriteOptions
                {
                    RowGroupRows = 400_000, SortingColumns = [new ParquetSortingColumn("id")], VerifySortingColumns = true,
                    Columns = new Dictionary<string, ParquetColumnOptions> { ["id"] = new() { BloomFilter = new() } },
                });
            case "parquet writer, encrypted":
                return () =>
                {
                    using var writer = ParquetWriter<Row>.Create(File.Create(At("w.parquet")), new ParquetWriteOptions
                    {
                        RowGroupRows = 4096, Encryption = new ParquetEncryptionOptions("0123456789012345"u8.ToArray()),
                    });
                    writer.WriteRows(Make(Rows));
                    writer.Complete();
                };
            case "excel writer":
                return () => ExcelWriter.Write(At("w.xlsx"), ExcelBatch().Schema, [ExcelBatch()]);
            case "excel reader":
                Written("r.xlsx", path => ExcelWriter.Write(path, ExcelBatch().Schema, [ExcelBatch()]));
                return () => { using var reader = ExcelReader.Open(At("r.xlsx")); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "excel reader, stream that cannot seek":
                // Copied into native memory first (NativeCopy), then read at offsets.
                Written("r.xlsx", path => ExcelWriter.Write(path, ExcelBatch().Schema, [ExcelBatch()]));
                return () => { using var reader = ExcelReader.Open(new ForwardOnly(File.OpenRead(At("r.xlsx")))); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "excel reader, ods":
                return () => { using var reader = ExcelReader.Open(ExcelFixture("types_openpyxl.ods")); Assert.True(Count(reader.ReadBatches()) > 0); };
            case "excel reader, xls":
                return () => { using var reader = ExcelReader.Open(ExcelFixture("types_openpyxl.xls")); Assert.True(Count(reader.ReadBatches()) > 0); };
            case "excel workbook sheets, ods":
            case "excel workbook sheets, xls":
                return () =>
                {
                    using var workbook = ExcelWorkbook.Open(ExcelFixture(call.EndsWith("ods", StringComparison.Ordinal) ? "workbook_xlsxwriter.ods" : "workbook_xlsxwriter.xls"));
                    Assert.True(workbook.Sheets.Count > 1);
                    using var reader = workbook.OpenSheet();
                    Assert.True(Count(reader.ReadBatches()) > 0);
                };
            case "csv writer":
                return () => { using var writer = CsvWriter<Row>.Create(At("w.csv")); writer.WriteRows(Make(Rows)); writer.Complete(); };
            case "json writer":
                return () => { using var writer = JsonWriter<Row>.Create(At("w.json")); writer.WriteRows(Make(Rows)); writer.Complete(); };
            case "ipc writer":
                return () => { using var writer = IpcWriter<Row>.Create(File.Create(At("w.arrow"))); writer.WriteRows(Make(Rows)); writer.Complete(); };
            case "parquet dataset writer":
                return () => { using var writer = ParquetDatasetWriter<Row>.Create(At("d"), dataset: new() { MaxRowsPerFile = 6000 }); writer.WriteRows(Make(Rows)); writer.Complete(); };
            case "parquet dataset writer partitioned":
                return () => { using var writer = ParquetDatasetWriter<Row>.Create(At("d"), dataset: new() { PartitionBy = ["Part"] }); writer.WriteRows(Make(Rows)); writer.Complete(); };
            case "csv dataset writer":
                return () => { using var writer = CsvDatasetWriter<Row>.Create(At("d"), dataset: new() { PartitionBy = ["Part"] }); writer.WriteRows(Make(Rows)); writer.Complete(); };
            case "json dataset writer":
                return () => { using var writer = JsonDatasetWriter<Row>.Create(At("d"), dataset: new() { PartitionBy = ["Part"] }); writer.WriteRows(Make(Rows)); writer.Complete(); };
            case "ipc dataset writer":
                return () => { using var writer = IpcDatasetWriter<Row>.Create(At("d"), dataset: new() { PartitionBy = ["Part"] }); writer.WriteRows(Make(Rows)); writer.Complete(); };
            case "avro dataset writer":
                return () => { using var writer = AvroDatasetWriter<Row>.Create(At("d"), dataset: new() { PartitionBy = ["Part"] }); writer.WriteRows(Make(Rows)); writer.Complete(); };

            case "parquet reader":
                Written("w.parquet", path => { using var writer = ParquetWriter<Row>.Create(File.Create(path), new ParquetWriteOptions { RowGroupRows = 2048 }); writer.WriteRows(Make(Rows)); writer.Complete(); });
                return () => { using ParquetFile file = ParquetFile.Open(At("w.parquet")); using ParquetReader reader = file.OpenReader(); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "parquet reader, nested pages counted":
                // A list column without an offset index, read in slices: its pages' records counted from their levels,
                // side by side as items of the reader's decodes, the reader counting them itself when no helper starts.
                Written("nested.parquet", path =>
                {
                    var lists = new ListArray.Builder(Apache.Arrow.Types.Int32Type.Default);
                    var items = (Int32Array.Builder)lists.ValueBuilder;
                    for (int i = 0; i < Rows; i++)
                    {
                        lists.Append();
                        for (int k = i % 4; k > 0; k--) items.Append(i + k);
                    }
                    ListArray l = lists.Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance);
                    using var batch = new RecordBatch(new Schema([new Apache.Arrow.Field("l", l.Data.DataType, true)], null), [l], Rows);
                    using FileStream stream = File.Create(path);
                    ParquetWriter.Write(stream, batch.Schema, [batch], new ParquetWriteOptions { PageIndex = false, DataPageRows = 1000 });
                });
                return () =>
                {
                    using ParquetFile file = ParquetFile.Open(At("nested.parquet"));
                    using ParquetReader reader = file.OpenReader(new ParquetReadOptions { MaxDegreeOfParallelism = 4, BatchSize = 1000, SliceTarget = 4000 });
                    Assert.Equal(Rows, Count(reader.ReadBatches()));
                    Assert.Equal(20, reader.PagesCounted);
                    Assert.Equal(5, reader.SlicesDecoded);
                };
            case "parquet typed reader":
                // Batches turned into rows side by side, the predicate pushed into the read.
                Written("w.parquet", path => { using var writer = ParquetWriter<Row>.Create(File.Create(path), new ParquetWriteOptions { RowGroupRows = 2048 }); writer.WriteRows(Make(Rows)); writer.Complete(); });
                return () => Assert.Equal(Rows - 100, ParquetFile.ReadList<Row>(At("w.parquet"), r => r.Id >= 100, new ParquetReadOptions { MaxDegreeOfParallelism = 4, BatchSize = 1000 }).Count);
            case "parquet reader, rows filtered":
                // The filter's columns decoded first, the others for the rows it keeps (late materialization).
                Written("w.parquet", path => { using var writer = ParquetWriter<Row>.Create(File.Create(path), new ParquetWriteOptions { RowGroupRows = 2048 }); writer.WriteRows(Make(Rows)); writer.Complete(); });
                return () =>
                {
                    using ParquetFile file = ParquetFile.Open(At("w.parquet"));
                    var filter = Kaminari.Samidare.IR.ScalarExpr.NewBinary(Kaminari.Samidare.IR.BinaryOp.GtEq, Kaminari.Samidare.IR.ScalarExpr.NewColumn("Id"),
                        Kaminari.Samidare.IR.ScalarExpr.NewLiteral(Kaminari.Samidare.IR.LiteralValue.NewInt64(5000)));
                    using ParquetReader reader = file.OpenReader(new ParquetReadOptions { Filter = filter, FilterRows = true });
                    Assert.Equal(Rows - 5000, Count(reader.ReadBatches()));
                };
            case "parquet reader, source not local, rows by the page index":
            {
                // Rows selected from a source that is not local: only the pages holding them fetched (by the offset index).
                Written("big.parquet", path =>
                {
                    using var writer = ParquetWriter<Row>.Create(File.Create(path), new ParquetWriteOptions { RowGroupRows = 100_000, Compression = NoCompression.Instance, Dictionary = false });
                    writer.WriteRows(Make(400_000));
                    writer.Complete();
                });
                return () =>
                {
                    using var source = new NotLocal(At("big.parquet"));
                    using ParquetFile file = ParquetFile.Open(source);
                    using ParquetReader reader = file.OpenReader(new ParquetReadOptions { Rows = Kaminari.Sazanami.Rows.RowRanges.Of([(1000, 5000), (150_000, 70_000), (390_000, 10)]) });
                    Assert.Equal(75_010, Count(reader.ReadBatches()));
                    Assert.True(reader.PagesSkipped > 0, "no page was skipped by the offset index");
                };
            }
            case "parquet reader, a row group in slices":
            {
                // One row group of a local file, its columns decoded in slices (a dictionary shared by them, pages read ahead).
                Written("one.parquet", path =>
                {
                    using var writer = ParquetWriter<Row>.Create(File.Create(path), new ParquetWriteOptions { RowGroupRows = 400_000 });
                    writer.WriteRows(Make(400_000));
                    writer.Complete();
                });
                return () =>
                {
                    using ParquetFile file = ParquetFile.Open(At("one.parquet"));
                    using ParquetReader reader = file.OpenReader(new ParquetReadOptions { MaxDegreeOfParallelism = 4, BatchSize = 10_000, SliceTarget = 50_000 });
                    Assert.Equal(400_000, Count(reader.ReadBatches()));
                    Assert.True(reader.SlicesDecoded > 0, "the row group was not decoded in slices");
                };
            }
            case "avro reader":
                // Read ahead by a thread of the reader's own, the runs of blocks decoded by the consumer when no helper is free.
                Written("w.avro", path => AvroWriter.WriteRows(path, Make(Rows), new AvroWriteOptions { BlockSize = 16 * 1024 }));
                return () => { using AvroReader reader = AvroReader.Open(At("w.avro"), new AvroReadOptions { MaxDegreeOfParallelism = 4, BatchSize = 1000 }); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "avro typed reader":
                Written("w.avro", path => AvroWriter.WriteRows(path, Make(Rows), new AvroWriteOptions { BlockSize = 16 * 1024 }));
                return () => Assert.Equal(Rows, AvroReader.ReadList<Row>(At("w.avro"), options: new AvroReadOptions { MaxDegreeOfParallelism = 4, BatchSize = 1000 }).Count);
            case "polars ReadAvro, a stream":
                // DataFrame.ReadAvro decodes in parallel by default.
                Written("w.avro", path => AvroWriter.WriteRows(path, Make(Rows), new AvroWriteOptions { BlockSize = 16 * 1024 }));
                return () => { using var stream = File.OpenRead(At("w.avro")); using DataFrame frame = DataFrame.ReadAvro(stream); Assert.Equal(Rows, (int)frame.Height); };
            case "ipc reader":
                Written("w.arrow", path => { using var writer = IpcWriter<Row>.Create(File.Create(path)); writer.WriteRows(Make(Rows)); writer.Complete(); });
                return () => { using IpcFile file = IpcFile.Open(At("w.arrow")); using IpcReader reader = file.OpenReader(); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "ipc stream reader":
                // Read ahead by a thread of the reader's own, the decodes run by the consumer when no helper is free.
                Written("w.arrows", path => { using var writer = IpcWriter<Row>.Create(File.Create(path), new IpcWriteOptions { Format = IpcFormat.Stream }); writer.WriteRows(Make(Rows)); writer.Flush(); writer.WriteRows(Make(Rows)); writer.Complete(); });
                return () => { using IpcStreamReader reader = IpcStreamReader.Open(File.OpenRead(At("w.arrows")), new IpcReadOptions { MaxDegreeOfParallelism = 4 }); Assert.Equal(2 * Rows, Count(reader.ReadBatches())); };
            case "orc reader":
                return () => { using OrcFile file = OrcFile.Open(OrcFixture); using OrcReader reader = file.OpenReader(); Assert.Equal(2500, Count(reader.ReadBatches())); };
            case "orc reader, stream that cannot seek":
                // Copied into native memory first (NativeCopy), then read at offsets.
                return () =>
                {
                    using OrcFile file = OrcFile.Open(new ForwardOnly(File.OpenRead(OrcFixture)));
                    using OrcReader reader = file.OpenReader();
                    Assert.Equal(2500, Count(reader.ReadBatches()));
                };
            case "orc reader, source not local":
            {
                // A stripe of about 10 MB from a source that is not local, read blocking: whole, on the calling thread.
                Written("big.orc", BigOrc);
                return () =>
                {
                    using var source = new NotLocal(At("big.orc"));
                    using OrcFile file = OrcFile.Open(source);
                    using OrcReader reader = file.OpenReader();
                    Assert.Equal(1_300_000, Count(reader.ReadBatches()));
                };
            }
            case "parquet reader, source not local":
            {
                // A row group of about 13 MB from a source that is not local, read blocking: whole, on the calling thread.
                Written("big.parquet", path =>
                {
                    using var writer = ParquetWriter<Row>.Create(File.Create(path), new ParquetWriteOptions { RowGroupRows = 400_000, Compression = NoCompression.Instance, Dictionary = false });
                    writer.WriteRows(Make(400_000));
                    writer.Complete();
                });
                return () =>
                {
                    using var source = new NotLocal(At("big.parquet"));
                    using ParquetFile file = ParquetFile.Open(source);
                    using ParquetReader reader = file.OpenReader();
                    Assert.Equal(400_000, Count(reader.ReadBatches()));
                };
            }
            case "csv reader":
                Written("w.csv", path => { using var writer = CsvWriter<Row>.Create(path); writer.WriteRows(Make(Rows)); writer.Complete(); });
                return () => { using CsvReader reader = CsvReader.Open(At("w.csv"), new CsvReadOptions { UnitBytes = 64 << 10 }); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "csv reader, columns from every row":
                Written("w.csv", path => { using var writer = CsvWriter<Row>.Create(path); writer.WriteRows(Make(Rows)); writer.Complete(); });
                return () => { using CsvReader reader = CsvReader.Open(At("w.csv"), new CsvReadOptions { UnitBytes = 64 << 10, InferSchemaLength = null }); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "csv reader, UTF-16 stream":
                // A stream that cannot seek, transcoded in blocks side by side (ParallelTextDecodingStream): the reader
                // decodes the next block itself when no helper has started it.
                Written("w16.csv", path =>
                {
                    using (var writer = CsvWriter<Row>.Create(path + ".utf8"))
                    {
                        writer.WriteRows(Make(Rows));
                        writer.Complete();
                    }
                    File.WriteAllBytes(path, [.. System.Text.Encoding.Unicode.GetPreamble(), .. System.Text.Encoding.Unicode.GetBytes(File.ReadAllText(path + ".utf8"))]);
                });
                return () =>
                {
                    using CsvReader reader = CsvReader.Open(new ForwardOnly(File.OpenRead(At("w16.csv"))), new CsvReadOptions { UnitBytes = 64 << 10 });
                    Assert.Equal(Rows, Count(reader.ReadBatches()));
                };
            case "database read (prefetched batches)":
            {
                var rows = new System.Data.DataTable();
                rows.Columns.Add("Id", typeof(long));
                for (long i = 0; i < Rows; i++) rows.Rows.Add(i);
                return () =>
                {
                    using var reader = rows.CreateDataReader();
                    using var frame = Polars.CSharp.DataFrame.ReadDatabase(reader, batchSize: 500);
                    Assert.Equal(Rows, frame.Height);
                };
            }
            case "a LINQ query written to parquet" or "a LINQ query written to csv" or "a LINQ query written to json" or "a LINQ query written to ipc" or "a LINQ query written to avro" or "a LINQ query written to excel":
                return () =>
                {
                    IQueryable<Row> query = Asked();
                    long written = call[(call.LastIndexOf(' ') + 1)..] switch
                    {
                        "parquet" => query.WriteParquet(At("q"), new() { RowGroupRows = 4096 }),
                        "csv" => query.WriteCsv(At("q")),
                        "json" => query.WriteJson(At("q")),
                        "ipc" => query.WriteIpc(At("q"), new() { Compression = Compression.Lz4Frame }),
                        "avro" => query.WriteAvro(At("q")),
                        _ => query.WriteExcel(At("q")),
                    };
                    Assert.Equal(Rows, written);
                };
            case "a LINQ query written as a dataset, partitioned":
                return () => Assert.Equal(Rows, Asked().WriteParquetDataset(At("d"), dataset: new() { PartitionBy = ["Part"] }).Files.Sum(static f => f.Rows));
            case "linq method over groups, a batch in parts":
                // A batch of 2,000 groups is called in parts side by side (WorkGroup.For), from the engine's thread.
                return () =>
                {
                    using var frame = DataFrame.From<Row>([.. Enumerable.Range(0, 200_000).Select(i => new Row(i, $"p{i % 2000}", i, ""))]);
                    var sums = frame.AsQueryable<Row>().GroupBy(r => r.Part).Select(g => new { g.Key, S = Spread(g.Select(r => r.Id)) }).ToList();
                    Assert.Equal(2000, sums.Count);
                };
            case "managed engine, a filter" or "managed engine, a filter left early" or "managed engine, rows limited" or "managed engine, groups sorted" or "managed engine, rows joined" or "managed engine, rows windowed" or "managed engine, groups leveled":
                return () => Engine(call);
            case "managed engine, a LINQ query over rows" or "managed engine, a LINQ query over rows left early" or "managed engine, a LINQ query of groups sorted" or "managed engine, a LINQ query of rows joined" or "managed engine, a LINQ query of the last row" or "managed engine, a LINQ query over a list held":
                return () => Facade(call);
            case "managed engine, a SQL query read as objects" or "managed engine, a SQL query read by a data reader" or "managed engine, a SQL query of files its text names, read as objects":
            {
                string folder = At("asked");
                Directory.CreateDirectory(folder);
                for (int f = 0; f < 3; f++) Scanned("parquet", Path.Combine(folder, $"{f}.parquet"), [.. Enumerable.Range(f * 20_000, 20_000).Select(static i => new Queried(i, $"p{i % 1000}"))]);
                return () =>
                {
                    Kaminari.Sql.SqlCatalog catalog = new() { AllowFileReads = true };
                    catalog.Add("files", Kaminari.Query.ScanParquet(folder));
                    string files = call.Contains("its text names", StringComparison.Ordinal) ? $"'{folder}/*.parquet'" : "files";
                    Kaminari.Query query = catalog.Query("SELECT a.* FROM files a JOIN files b USING (Id) WHERE a.Id >= @least ORDER BY a.Id DESC".Replace("files", files), ("least", 1000));
                    if (call.EndsWith("objects", StringComparison.Ordinal))
                    {
                        Assert.Equal(59_000, query.ToList<Queried>().Count);
                        return;
                    }
                    using System.Data.Common.DbDataReader rows = query.ToDataReader();
                    int read = 0;
                    while (rows.Read()) read++;
                    Assert.Equal(59_000, read);
                };
            }
            case "managed engine, a SQL query of a Delta table":
            {
                // The log looked for and read, and files opened side by side, one of them with a deletion vector, read as the file is opened.
                string lake = At("lake");
                using (var frame = DataFrame.From<Row>([.. Enumerable.Range(0, Rows).Select(static i => new Row(i, $"p{i % 4}", i, ""))]))
                    frame.WriteDelta(lake, partitionBy: "Part", mkdir: true);
                Delta.SetTableProperties(lake, new() { ["delta.enableDeletionVectors"] = "true" });
                Delta.Delete(lake, Col("Id") == Lit(1));
                return () =>
                {
                    using Kaminari.Sql.SqlCatalog catalog = new() { AllowFileReads = true };
                    Assert.Equal([Rows - 1L], catalog.Query("SELECT count(*) FROM delta_scan('" + lake + "') WHERE Id >= 0").ToList<long>());
                    catalog.Add("root", Kaminari.Sql.Lakehouse.Delta(Path.GetDirectoryName(lake)!, canWrite: true));
                    Assert.Equal([Rows - 1L], catalog.Query("SELECT count(*) FROM root.lake WHERE Id >= 0").ToList<long>());
                    Assert.Equal(Rows - 1L, catalog.Execute("CREATE OR REPLACE TABLE root.copied PARTITIONED BY (Part) AS SELECT * FROM root.lake"));
                    // (Files written again, then rows marked in them: Polars reads the same.)
                    Assert.Equal(1L, catalog.Execute("UPDATE root.copied SET Id = -1 WHERE Id = 2"));
                    Assert.Equal(1L, catalog.Execute("DELETE FROM root.copied WHERE Id = 3"));
                    Assert.Equal(1L, catalog.Execute("DELETE FROM root.lake WHERE Id = 3"));
                    Assert.Equal(2L, catalog.Execute("MERGE INTO root.lake USING (SELECT Id + n AS Id, Part FROM root.copied, (VALUES (0), (-10)) v(n) WHERE Id = 4) s ON lake.Id = s.Id WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT (Id, Part) VALUES (s.Id, s.Part)"));
                    catalog.Execute("ALTER TABLE root.copied ADD COLUMN Note VARCHAR");
                    // (One of its files has deleted rows, which are left out of the one in its place.)
                    Assert.True(catalog.Execute("OPTIMIZE root.lake") > 0);
                    Assert.True(catalog.Execute("OPTIMIZE root.lake ZORDER BY (Id)") > 0);
                    catalog.Execute("CREATE OR REPLACE TABLE root.clustered CLUSTER BY (Id) TBLPROPERTIES ('delta.targetFileSize' = '4096') AS SELECT Id FROM root.lake");
                    Assert.True(catalog.Execute("OPTIMIZE root.clustered") > 0);
                    foreach (string changed in (string[])["lake", "copied"])
                    {
                        using DataFrame left = LazyFrame.ScanDelta(Path.Combine(Path.GetDirectoryName(lake)!, changed)).Collect();
                        Assert.Equal(Rows - 2L, left.Height);
                    }
                    catalog.Execute("RESTORE TABLE root.copied TO VERSION AS OF 0");
                    Assert.Equal([(Rows - 1L, (long)Rows)], catalog.Query("SELECT a.n, b.n FROM (SELECT count(*) AS n FROM root.copied) a, (SELECT count(*) AS n FROM root.lake VERSION AS OF 0) b").ToList<(long, long)>());
                    Assert.Equal(0L, catalog.Execute("VACUUM root.copied"));
                    using Kaminari.DataFrame history = catalog.Query("DESCRIBE HISTORY root.copied LIMIT 2").ToDataFrame();
                    Assert.Equal(2, history.RowCount);
                };
            }
            case "managed engine, a frame of a data reader's rows":
                return () =>
                {
                    // (The Guids are turned into UUIDs by a query.)
                    using Kaminari.DataFrame<(int, Guid)> rows = Kaminari.DataFrame.From(Enumerable.Range(0, 60_000).Select(static i => (i, Guid.NewGuid())));
                    using System.Data.Common.DbDataReader reader = rows.ToDataReader();
                    using Kaminari.DataFrame read = Kaminari.DataFrame.FromReader(reader);
                    Assert.Equal((60_000, rows[^1].Item2), (read.RowCount, read.As<(int, Guid)>()[^1].Item2));
                };
            case "managed engine, a LINQ query scans an xlsx file":
                Kaminari.Linq.QueryExtensions.AsQuery((Queried[])[.. Enumerable.Range(0, 60_000).Select(static i => new Queried(i, $"p{i % 1000}"))]).WriteExcel(At("scanned.xlsx"));
                return () =>
                {
                    Kaminari.Query<WidelyQueried> query = Kaminari.Query.ScanExcel<WidelyQueried>(At("scanned.xlsx"));
                    Assert.Equal(30_000, query.Where(static r => r.Id % 2 == 0).ToList().Count);
                    Assert.Equal(60_000, query.Count());
                    Assert.Equal(1000, query.GroupBy(static r => r.Part).Select(static g => g.Count()).ToList().Count);
                };
            case { } scan when scan.StartsWith("managed engine, a LINQ query scans ", StringComparison.Ordinal):
            {
                // The files listed, opened and matched with the members (a column widened, so that the reader converts it), then read ahead by the reader's helpers.
                string format = scan.Split(' ')[^2], folder = At("scanned");
                Directory.CreateDirectory(folder);
                for (int f = 0; f < 3; f++) Scanned(format, Path.Combine(folder, $"{f}.{format}"), [.. Enumerable.Range(f * 20_000, 20_000).Select(static i => new Queried(i, $"p{i % 1000}"))]);
                return () =>
                {
                    Kaminari.Query<WidelyQueried> query = format switch
                    {
                        "parquet" => Kaminari.Query.ScanParquet<WidelyQueried>(folder),
                        "csv" => Kaminari.Query.ScanCsv<WidelyQueried>(folder),
                        "json" => Kaminari.Query.ScanJson<WidelyQueried>(folder),
                        "ipc" => Kaminari.Query.ScanIpc<WidelyQueried>(folder),
                        "orc" => Kaminari.Query.ScanOrc<WidelyQueried>(folder),
                        _ => Kaminari.Query.ScanAvro<WidelyQueried>(folder),
                    };
                    Assert.Equal(30_000, query.Where(static r => r.Id % 2 == 0).ToList().Count);
                    Assert.Equal(20_000, query.Count(static r => r.Id >= 40_000));
                    Assert.Equal(1000, query.GroupBy(static r => r.Part).Select(static g => g.Count()).ToList().Count);
                };
            }
            case "managed engine, files joined by their keys" or "managed engine, files joined by their keys beside a filter":
            {
                // Beside a filter of the plan on another column, the reader decodes the keys after the filter, for the rows it keeps,
                // and asks the table then: columns decoded and batches asked a second time, each forked and joined. The keys are
                // strings there: nothing of them can be asked as a filter, which would have the reader read them first.
                bool filtered = call.EndsWith("filter", StringComparison.Ordinal);
                // A join tells the files' reader which rows it keeps: the reader asks the join's table as it decodes, the batches of a
                // row group side by side (work forked and joined), and the last to let go of the table frees it.
                string folder = At("joined");
                Directory.CreateDirectory(folder);
                Written(Path.Combine("joined", "rows.parquet"), path =>
                {
                    // A column more than the keys and the filter's: what a test spares the reader (the same arrays, which the first batch owns).
                    using RecordBatch ids = SortedIds(20_000);
                    RecordBatch more = new(new Schema([.. ids.Schema.FieldsList, new Apache.Arrow.Field("more", ids.Column(0).Data.DataType, false)], null), [ids.Column(0), ids.Column(1), ids.Column(0)], ids.Length);
                    ParquetWriter.Write(path, more.Schema, [.. Enumerable.Range(0, 8).Select(_ => more)], new ParquetWriteOptions { RowGroupRows = 80_000 });
                });
                return () =>
                {
                    using ParquetDataset dataset = ParquetDataset.Open(folder);
                    Kaminari.Inazuma.Files.ParquetBatchSource files = new("rows", dataset);
                    // More keys than a reader is asked for one by one, with gaps: their range, and the table itself, which has a
                    // match for one row in four.
                    var keys = new Int64Array.Builder();
                    for (int i = 1; i < 20_000; i += 4) keys.Append(i);
                    var names = new StringArray.Builder();
                    for (int i = 1; i < 100; i += 4) names.Append($"name {i}");
                    string on = filtered ? "name" : "id";
                    IArrowArray key = filtered ? names.Build() : keys.Build();
                    using RecordBatch few = new(new Schema([new Apache.Arrow.Field(on, key.Data.DataType, false)], null), [key], key.Length);
                    MemoryBatchSource built = new("keys", few.Schema, [few]);
                    LogicalPlan rows = LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), files.Schema);
                    if (filtered) rows = LogicalPlan.NewFilter(rows, ScalarExpr.NewBinary(BinaryOp.GtEq, ScalarExpr.NewColumn("id"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(1000))));
                    LogicalPlan plan = LogicalPlan.NewJoin(rows, LogicalPlan.NewScan(LogicalPlanSource.NewSlot(1), built.Schema),
                        ListModule.OfSeq([ScalarExpr.NewColumn(on)]), ListModule.OfSeq([ScalarExpr.NewColumn(on)]), JoinKind.Semi, null, JoinKeyCoalescing.Default, false, false);
                    Told told = new(files);
                    using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(told), SourceBinding.NewTable(built)],
                        new EngineOptions(BatchRows: 1000, Threads: 4, MorselRows: 2048, Build: Kaminari.Inazuma.JoinSide.Right, KeyTestRows: 0)).Execute();
                    long count = 0;
                    while (stream.ReadNextRecordBatch() is { } batch)
                    {
                        using (batch) count += batch.Length;
                    }
                    // A row in four has a match; the filter leaves out the first thousand of each twenty thousand.
                    int each = filtered ? 4750 : 5000;
                    Assert.Equal(8 * each, count);
                    // The reader asked the join's table, and gave the rows with a match alone.
                    Assert.Equal((1, 8 * each), (told.Tests, told.Rows));
                };
            }
            case "managed engine, a sorted file read with its order checked":
            {
                // A Sort by the order the file says is left out, and the file read with that order checked: the key column, which
                // the plan no longer reads, decoded beside the others for the check, row group by row group, on the reader's threads.
                string folder = At("ordered");
                Directory.CreateDirectory(folder);
                Written(Path.Combine("ordered", "rows.parquet"), path =>
                {
                    using RecordBatch ids = SortedIds(160_000);
                    ParquetWriter.Write(path, ids.Schema, [ids], new ParquetWriteOptions { RowGroupRows = 20_000, SortingColumns = [new ParquetSortingColumn("id")] });
                });
                return () =>
                {
                    using ParquetDataset dataset = ParquetDataset.Open(folder);
                    Kaminari.Inazuma.Files.ParquetBatchSource files = new("rows", dataset, DeclaredOrder.Check);
                    LogicalPlan sorted = LogicalPlan.NewSort(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), files.Schema), ListModule.OfSeq([new SortOrder(ScalarExpr.NewColumn("id"), false, true)]));
                    LogicalPlan names = LogicalPlan.NewProject(sorted, ListModule.OfSeq([Tuple.Create("name", ScalarExpr.NewColumn("name"))]));
                    SourceBinding[] sources = [SourceBinding.NewTable(files)];
                    var (plan, inOrder) = LogicalOptimizer.optimizeCompleteInOrder(false, false, sources, names);
                    Assert.Equal([0], inOrder);
                    Assert.DoesNotContain("Sort", IrOps.Format(plan));
                    using IBatchStream stream = CompiledQuery.Create(plan, sources, new EngineOptions(BatchRows: 1000, Threads: 4, MorselRows: 2048), [.. inOrder]).Execute();
                    long count = 0;
                    while (stream.ReadNextRecordBatch() is { } batch)
                    {
                        using (batch) count += batch.Length;
                    }
                    Assert.Equal(160_000, count);
                };
            }
            case "managed engine, a sorted file sorted the other way round":
            {
                // Three files whose footers are read to tell that they follow each other; read from the end by the reader's helpers, the rows of equal keys turned back by the engine's, a batch each: whoever waits for a batch turns it where none is free.
                string path = At("turned");
                Directory.CreateDirectory(path);
                for (int f = 0; f < 3; f++)
                {
                    Written(Path.Combine("turned", $"rows{f}.parquet"), path =>
                    {
                        using RecordBatch ids = SortedIds(15_000, i => f * 15_000 + i);
                        ParquetWriter.Write(path, ids.Schema, [ids], new ParquetWriteOptions { RowGroupRows = 5_000, SortingColumns = [new ParquetSortingColumn("id")] });
                    });
                }
                return () =>
                {
                    Kaminari.Inazuma.Files.ParquetBatchSource file = Kaminari.Inazuma.Files.ParquetBatchSource.Open(path);
                    LogicalPlan sorted = LogicalPlan.NewSort(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), file.Schema), Microsoft.FSharp.Collections.ListModule.OfArray([new SortOrder(ScalarExpr.NewColumn("id"), true, true)]));
                    foreach (var (plan, rows) in ((LogicalPlan, long)[])[(sorted, 45_000), (LogicalPlan.NewLimit(sorted, 0, 7000), 7000)])
                    {
                        CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(file)], new EngineOptions(BatchRows: 1000, Threads: 4, MorselRows: 2048));
                        Assert.Equal([0], query.LeansOn);
                        using IBatchStream stream = query.Execute();
                        long count = 0;
                        while (stream.ReadNextRecordBatch() is { } batch)
                        {
                            using (batch) count += batch.Length;
                        }
                        Assert.Equal(rows, count);
                    }
                };
            }
            case "managed engine, a file read from its end":
            {
                // The row groups of files read backwards, each turned round where it is decoded, by the reader's helpers or by who waits for it;
                // the last rows a filter keeps too, for which the read begins with one row group and goes on with more; and rows behind others that are
                // passed over by the files' footers.
                string folder = At("ends");
                Directory.CreateDirectory(folder);
                for (int f = 0; f < 3; f++)
                {
                    Written(Path.Combine("ends", $"rows{f}.parquet"), path =>
                    {
                        using RecordBatch ids = SortedIds(40_000);
                        ParquetWriter.Write(path, ids.Schema, [ids], new ParquetWriteOptions { RowGroupRows = 5_000 });
                    });
                }
                return () =>
                {
                    using ParquetDataset dataset = ParquetDataset.Open(folder);
                    Kaminari.Inazuma.Files.ParquetBatchSource files = new("rows", dataset);
                    LogicalPlan scan = LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), files.Schema);
                    LogicalPlan early = LogicalPlan.NewFilter(scan, ScalarExpr.NewBinary(BinaryOp.Lt, ScalarExpr.NewColumn("id"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(1000))));
                    foreach (var (plan, rows) in ((LogicalPlan, long)[])[(LogicalPlan.NewReverse(scan), 120_000), (LogicalPlan.NewLimit(early, -1500, 1500), 1500), (LogicalPlan.NewLimit(scan, 85_000, 50_000), 35_000)])
                    {
                        using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(files)], new EngineOptions(BatchRows: 1000, Threads: 4, MorselRows: 2048)).Execute();
                        long count = 0;
                        while (stream.ReadNextRecordBatch() is { } batch)
                        {
                            using (batch) count += batch.Length;
                        }
                        Assert.Equal(rows, count);
                    }
                };
            }
            case "managed engine, sorted files merged by their keys":
            case "managed engine, sorted files merged by their keys, hardly a byte held ahead":
            {
                // A join of two files sorted by its key, merged: each side is a query of its own, read by the thread that reads the
                // pairs as it needs them, the order of its keys checked row group by row group; a filter the files are not handed
                // gives each side a step, so that its stage forks work too, as the stage behind the join does. The join forks each
                // left batch with its right batches as an item, for whichever thread is free: here none is, and the reading thread
                // pairs each as it comes to it. Where hardly a byte may be held ahead, a left batch that needs a second right batch is
                // no item: the reading thread takes the items before it and pairs it alone, reading the right side on as it goes.
                bool alone = call.EndsWith("held ahead");
                foreach (var (side, rows) in ((string, int)[])[("mergedLeft", 160_000), ("mergedRight", 80_000)])
                {
                    Directory.CreateDirectory(At(side));
                    Written(Path.Combine(side, "rows.parquet"), path =>
                    {
                        using RecordBatch ids = SortedIds(rows);
                        ParquetWriter.Write(path, ids.Schema, [ids], new ParquetWriteOptions { RowGroupRows = 20_000, SortingColumns = [new ParquetSortingColumn("id")] });
                    });
                }
                return () =>
                {
                    using ParquetDataset left = ParquetDataset.Open(At("mergedLeft")), right = ParquetDataset.Open(At("mergedRight"));
                    Unfiltered[] files = [new(new("left", left, DeclaredOrder.Check)), new(new("right", right, DeclaredOrder.Check))];
                    // True of every row; the files' reader is not handed it.
                    ScalarExpr kept = ScalarExpr.NewBinary(BinaryOp.NotEq, ScalarExpr.NewBinary(BinaryOp.Add, ScalarExpr.NewColumn("id"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(1))), ScalarExpr.NewColumn("id"));
                    LogicalPlan Side(int slot) => LogicalPlan.NewFilter(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(slot), files[slot].Schema), kept);
                    LogicalPlan plan = LogicalPlan.NewJoin(Side(0), Side(1), ListModule.OfSeq([ScalarExpr.NewColumn("id")]), ListModule.OfSeq([ScalarExpr.NewColumn("id")]), JoinKind.Inner, Microsoft.FSharp.Core.FSharpOption<string>.Some("_r"), JoinKeyCoalescing.KeepBoth, false, false);
                    MergingWatch watch = new();
                    CompiledQuery query = CompiledQuery.Create(plan, [.. files.Select(SourceBinding.NewTable)], new EngineOptions(BatchRows: 1000, Threads: 4, MorselRows: 2048, Merge: true, AheadBytes: alone ? 1 : 64 << 20) { Merging = watch });
                    Assert.Equal(1, query.Merged);
                    Assert.Equal([0, 1], query.LeansOn);
                    using IBatchStream stream = query.Execute();
                    long count = 0;
                    while (stream.ReadNextRecordBatch() is { } batch)
                    {
                        using (batch) count += batch.Length;
                    }
                    // Every row of the smaller file has its one match.
                    Assert.Equal(80_000, count);
                    // No path of one thread alone: the left batches were forked as items. With hardly a byte the reading thread began to
                    // pair alone, and went on so: the batches of both files end at the same numbers, so that it stands at the end of a
                    // right batch, with the row of the last number copied, whenever a left batch ends.
                    Assert.True(alone ? watch.Alone >= 1 && watch.Items <= 2 : watch.Items >= 20 && watch.Alone == 0, $"{watch.Items} items, {watch.Alone} times alone");
                };
            }
            case "managed engine, files sorted in opposite orders merged by their keys":
            {
                // The smaller file is read from its end: its rows turned round by the reader's helpers, those of equal keys back by the engine's, for
                // the merge that reads both sides; whoever waits does the work where none is free.
                foreach (var (side, rows) in ((string, int)[])[("upwards", 160_000), ("downwards", 80_000)])
                {
                    Written($"{side}.parquet", path =>
                    {
                        using RecordBatch ids = side == "upwards" ? SortedIds(rows) : SortedIds(rows, i => rows - 1 - i);
                        ParquetWriter.Write(path, ids.Schema, [ids], new ParquetWriteOptions { RowGroupRows = 20_000, SortingColumns = [new ParquetSortingColumn("id", descending: side == "downwards")] });
                    });
                }
                return () =>
                {
                    Kaminari.Inazuma.Files.ParquetBatchSource[] files = [.. ((string[])["upwards", "downwards"]).Select(side => Kaminari.Inazuma.Files.ParquetBatchSource.Open(At($"{side}.parquet"), declaredOrder: DeclaredOrder.Check))];
                    LogicalPlan Side(int slot) => LogicalPlan.NewScan(LogicalPlanSource.NewSlot(slot), files[slot].Schema);
                    LogicalPlan plan = LogicalPlan.NewJoin(Side(0), Side(1), ListModule.OfSeq([ScalarExpr.NewColumn("id")]), ListModule.OfSeq([ScalarExpr.NewColumn("id")]), JoinKind.Inner, Microsoft.FSharp.Core.FSharpOption<string>.Some("_r"), JoinKeyCoalescing.KeepBoth, false, false);
                    CompiledQuery query = CompiledQuery.Create(plan, [.. files.Select(SourceBinding.NewTable)], new EngineOptions(BatchRows: 1000, Threads: 4, MorselRows: 2048));
                    Assert.Equal(1, query.Merged);
                    using IBatchStream stream = query.Execute();
                    long count = 0;
                    while (stream.ReadNextRecordBatch() is { } batch)
                    {
                        using (batch) count += batch.Length;
                    }
                    Assert.Equal(80_000, count);
                };
            }
            case "managed engine, a sorted file grouped as its rows come":
            case "managed engine, a sorted file grouped as its rows come, a group over many batches":
            {
                // A grouping of a file sorted by its key, done as the rows come: the input is a query of its own, read by the thread
                // that groups as it needs rows, the order of the keys checked; a filter the file is not handed gives the input a
                // step, so that its stage forks work too, as the stage that reads the groups does. The grouping forks its rows as
                // items, cut where a group ends, for whichever thread is free: here none is, and the reading thread groups each as it
                // comes to it. Where a quarter of the rows have one key, that group is too long for an item, and the reading thread
                // takes the items before it and then groups it batch by batch.
                bool lasting = call.EndsWith("many batches");
                string directory = lasting ? "grouped-long" : "grouped";
                Directory.CreateDirectory(At(directory));
                Written(Path.Combine(directory, "rows.parquet"), path =>
                {
                    using RecordBatch ids = lasting ? SortedIds(160_000, static i => i < 60_000 ? i : i < 100_000 ? 60_000 : i) : SortedIds(160_000);
                    ParquetWriter.Write(path, ids.Schema, [ids], new ParquetWriteOptions { RowGroupRows = 20_000, SortingColumns = [new ParquetSortingColumn("id")] });
                });
                return () =>
                {
                    using ParquetDataset rows = ParquetDataset.Open(At(directory));
                    Unfiltered file = new(new("rows", rows, DeclaredOrder.Check));
                    // True of every row; the file's reader is not handed it.
                    ScalarExpr kept = ScalarExpr.NewBinary(BinaryOp.NotEq, ScalarExpr.NewBinary(BinaryOp.Add, ScalarExpr.NewColumn("id"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(1))), ScalarExpr.NewColumn("id"));
                    LogicalPlan input = LogicalPlan.NewFilter(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), file.Schema), kept);
                    LogicalPlan plan = LogicalPlan.NewGroupBy(input, ListModule.OfSeq([ScalarExpr.NewColumn("id")]),
                        ListModule.OfSeq([Tuple.Create("n", ScalarExpr.NewAggregation(AggKind.Len, Microsoft.FSharp.Core.FSharpOption<ScalarExpr>.None, false))]), Microsoft.FSharp.Core.FSharpOption<ScalarExpr>.None, false);
                    GroupingWatch watch = new();
                    CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(file)], new EngineOptions(BatchRows: 1000, Threads: 4, MorselRows: 2048, Group: true, GroupRows: 2048) { Watch = watch });
                    Assert.Equal(1, query.Grouped);
                    Assert.Equal([0], query.LeansOn);
                    using IBatchStream stream = query.Execute();
                    long count = 0;
                    while (stream.ReadNextRecordBatch() is { } batch)
                    {
                        using (batch) count += batch.Length;
                    }
                    Assert.Equal(lasting ? 120_001 : 160_000, count);
                    // No path of one thread alone: the rows were forked as items, and the long group left to the reading thread.
                    Assert.True(watch.Items >= 20, $"{watch.Items} items");
                    Assert.Equal(lasting ? 1 : 0, watch.Alone);
                };
            }
            case "ordered maps, stopped early":
                // Maps taken from the source but not started when the consumer stops (no helper ever starts one here)
                // are run all the same: each map owns its item.
                return () =>
                {
                    int taken = 0, mapped = 0;
                    IEnumerable<int> Source()
                    {
                        for (int i = 0; i < 40; i++)
                        {
                            taken++;
                            yield return i;
                        }
                    }
                    Assert.Equal([0, 1, 2, 3, 4], OrderedParallel.Map(Source(), i => { Interlocked.Increment(ref mapped); return i; }, 8).Take(5));
                    Assert.True(taken > 5, "no map was left when the consumer stopped");
                    Assert.Equal(taken, mapped);
                };
            case "csv typed reader":
                Written("w.csv", path => { using var writer = CsvWriter<Row>.Create(path); writer.WriteRows(Make(Rows)); writer.Complete(); });
                return () => { using var reader = CsvReader<Row>.Open(At("w.csv"), options: new CsvReadOptions { UnitBytes = 64 << 10 }); Assert.Equal(Rows, reader.ReadRows().Count()); };
            case "json typed reader":
                Written("w.json", path => { using var writer = JsonWriter<Row>.Create(path); writer.WriteRows(Make(Rows)); writer.Complete(); });
                return () => { using var reader = JsonReader<Row>.Open(At("w.json")); Assert.Equal(Rows, reader.ReadRows().Count()); };
            case "json reader":
                Written("w.json", path => { using var writer = JsonWriter<Row>.Create(path); writer.WriteRows(Make(Rows)); writer.Complete(); });
                return () => { using JsonReader reader = JsonReader.Open(At("w.json")); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "json reader, columns from every record":
                Written("w.json", path => { using var writer = JsonWriter<Row>.Create(path); writer.WriteRows(Make(Rows)); writer.Complete(); });
                return () => { using JsonReader reader = JsonReader.Open(At("w.json"), new JsonReadOptions { UnitBytes = 64 << 10, InferSchemaLength = null }); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "json dataset reader, columns from every record": // several units of the default size
                Written("w10.json", path => { using var writer = JsonWriter<Row>.Create(path); writer.WriteRows(Make(10 * Rows)); writer.Complete(); });
                return () =>
                {
                    Assert.True(new FileInfo(At("w10.json")).Length > 5 << 20);
                    using var dataset = JsonDataset.Open(At("w10.json"), new JsonDatasetOptions { InferSchemaLength = null });
                    using var reader = dataset.OpenReader();
                    Assert.Equal(10 * Rows, Count(reader.ReadBatches()));
                };
            case "csv parse, long text" or "json parse, long text":
            {
                // Text encoded into UTF-8 in pieces side by side (WorkGroup.For): the caller runs the pieces no helper took.
                bool csv = call.StartsWith("csv");
                var text = new System.Text.StringBuilder(csv ? "id,name\n" : "");
                int lines = 0;
                for (; text.Length < 2_500_000; lines++)
                    text.Append(csv ? $"{lines},東京{lines % 10}\n" : $"{{\"id\":{lines},\"name\":\"東京{lines % 10}\"}}\n");
                string parsed = text.ToString();
                return csv
                    ? () => { using CsvReader reader = CsvReader.Parse(parsed); Assert.Equal(lines, Count(reader.ReadBatches())); }
                    : () => { using JsonReader reader = JsonReader.Parse(parsed); Assert.Equal(lines, Count(reader.ReadBatches())); };
            }
            case "parquet dataset reader":
                using (var writer = ParquetDatasetWriter<Row>.Create(At("d"), dataset: new() { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () => { using var dataset = ParquetDataset.Open(At("d") + "/**/*.parquet"); using var reader = dataset.OpenReader(); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "parquet footers, tails read":
            case "parquet footers, sizes listed":
            {
                // Footers read side by side (a commit's add actions), from tails or after listings.
                using (var writer = ParquetDatasetWriter<Row>.Create(At("d"), dataset: new() { PartitionBy = ["Part"], MaxRowsPerFile = 500 })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                string[] files = [.. Directory.EnumerateFiles(At("d"), "*.parquet", SearchOption.AllDirectories).Select(f => Path.GetRelativePath(At("d"), f).Replace('\\', '/'))];
                Assert.True(files.Length > Kaminari.Seseragi.Lakehouse.Parquet.ParquetFooters.Parallelism);
                var local = new Kaminari.Seseragi.Lakehouse.Engine.LocalFileSystem(At("d"));
                Kaminari.Seseragi.Lakehouse.Engine.IFileSystem fs = call.EndsWith("tails read", StringComparison.Ordinal) ? local : new Listed(local);
                return () => Assert.Equal(Rows, Kaminari.Seseragi.Lakehouse.Parquet.ParquetFooters.Read(fs, files).Sum(f => f.Footer.RowCount));
            }
            case "parquet dataset rows counted":
                using (var writer = ParquetDatasetWriter<Row>.Create(At("d"), dataset: new() { PartitionBy = ["Part"], MaxRowsPerFile = 1000 })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () => { using var dataset = ParquetDataset.Open(At("d") + "/**/*.parquet"); using var reader = dataset.OpenReader(new ParquetReadOptions { MaxRows = Rows - 5 }); Assert.Equal(Rows - 5, reader.CountRows()); };
            case "parquet dataset rows counted, filtered":
                using (var writer = ParquetDatasetWriter<Row>.Create(At("d"), dataset: new() { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () =>
                {
                    using var dataset = ParquetDataset.Open(At("d") + "/**/*.parquet");
                    var filter = Kaminari.Samidare.IR.ScalarExpr.NewBinary(Kaminari.Samidare.IR.BinaryOp.Lt, Kaminari.Samidare.IR.ScalarExpr.NewColumn("Id"),
                        Kaminari.Samidare.IR.ScalarExpr.NewLiteral(Kaminari.Samidare.IR.LiteralValue.NewInt64(100)));
                    using var reader = dataset.OpenReader(new ParquetReadOptions { Filter = filter, FilterRows = true });
                    Assert.Equal(100, reader.CountRows());
                };
            case "parquet dataset typed rows, filtered":
                using (var writer = ParquetDatasetWriter<Row>.Create(At("d"), dataset: new() { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () =>
                {
                    using var dataset = ParquetDataset.Open(At("d")); // a directory: Hive partitions
                    using var reader = dataset.OpenReader<Row>(r => r.Id >= 100 && r.Part == "p1");
                    Assert.Equal((Rows - 100) / 4, reader.ReadRows().Count());
                };
            case "parquet dataset reader, one thread": // the files opened ahead, read one after another
                using (var writer = ParquetDatasetWriter<Row>.Create(At("d"), dataset: new() { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () =>
                {
                    using var dataset = ParquetDataset.Open(At("d") + "/**/*.parquet");
                    using var reader = dataset.OpenReader(new ParquetReadOptions { MaxDegreeOfParallelism = 1 });
                    Assert.Equal(Rows, Count(reader.ReadBatches()));
                };
            case "csv dataset reader":
                using (var writer = CsvDatasetWriter<Row>.Create(At("d"), dataset: new() { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () => { using var dataset = CsvDataset.Open(At("d") + "/**/*.csv"); using var reader = dataset.OpenReader(); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "json dataset reader":
                using (var writer = JsonDatasetWriter<Row>.Create(At("d"), dataset: new() { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () => { using var dataset = JsonDataset.Open(At("d") + "/**/*.json*"); using var reader = dataset.OpenReader(); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "ipc dataset reader":
                using (var writer = IpcDatasetWriter<Row>.Create(At("d"), dataset: new() { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () => { using var dataset = IpcDataset.Open(At("d") + "/**/*.arrow"); using var reader = dataset.OpenReader(); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "avro dataset reader":
                using (var writer = AvroDatasetWriter<Row>.Create(At("d"), dataset: new() { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () => { using var dataset = AvroDataset.Open(At("d") + "/**/*.avro"); using var reader = dataset.OpenReader(); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "orc dataset reader": // stripes of several files decoded side by side, their columns side by side
            {
                string glob = OrcCopies("o");
                return () =>
                {
                    using var dataset = OrcDataset.Open(glob);
                    using var reader = dataset.OpenReader(new OrcReadOptions { MaxDegreeOfParallelism = 4 });
                    Assert.Equal(7500, Count(reader.ReadBatches()));
                    Assert.Equal(75, reader.StripesSideBySide);
                };
            }
            case "orc dataset reader, a stripe in slices": // one stripe of 130 row groups, decoded in 5 slices side by side
            {
                Written("big.orc", BigOrc);
                return () =>
                {
                    using var dataset = OrcDataset.Open(At("big.orc"));
                    using var reader = dataset.OpenReader(new OrcReadOptions { MaxDegreeOfParallelism = 4 });
                    Assert.Equal(1_300_000, Count(reader.ReadBatches()));
                    Assert.Equal((1, 5L), reader.Sliced);
                };
            }
            case "orc dataset reader, one thread":
            {
                string glob = OrcCopies("o");
                return () => { using var dataset = OrcDataset.Open(glob); using var reader = dataset.OpenReader(new OrcReadOptions { MaxDegreeOfParallelism = 1 }); Assert.Equal(7500, Count(reader.ReadBatches())); };
            }
            // Every file's footer or head read to unite their columns.
            case "parquet dataset united":
                using (var writer = ParquetDatasetWriter<Row>.Create(At("d"), dataset: new() { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () => { using var dataset = ParquetDataset.Open(At("d") + "/**/*.parquet", new ParquetDatasetOptions { SchemaMode = DatasetSchemaMode.UnionByName }); using var reader = dataset.OpenReader(); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "csv dataset united":
                using (var writer = CsvDatasetWriter<Row>.Create(At("d"), dataset: new() { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () => { using var dataset = CsvDataset.Open(At("d") + "/**/*.csv", new CsvDatasetOptions { SchemaMode = DatasetSchemaMode.UnionByName }); using var reader = dataset.OpenReader(); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "json dataset united":
                using (var writer = JsonDatasetWriter<Row>.Create(At("d"), dataset: new() { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () => { using var dataset = JsonDataset.Open(At("d") + "/**/*.json*", new JsonDatasetOptions { SchemaMode = DatasetSchemaMode.UnionByName }); using var reader = dataset.OpenReader(); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "ipc dataset united":
                using (var writer = IpcDatasetWriter<Row>.Create(At("d"), dataset: new() { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () => { using var dataset = IpcDataset.Open(At("d") + "/**/*.arrow", new IpcDatasetOptions { SchemaMode = DatasetSchemaMode.UnionByName }); using var reader = dataset.OpenReader(); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "avro dataset united":
                using (var writer = AvroDatasetWriter<Row>.Create(At("d"), dataset: new() { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () => { using var dataset = AvroDataset.Open(At("d") + "/**/*.avro", new AvroDatasetOptions { SchemaMode = DatasetSchemaMode.UnionByName }); using var reader = dataset.OpenReader(); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "orc dataset united":
            {
                string glob = OrcCopies("o");
                return () => { using var dataset = OrcDataset.Open(glob, new OrcDatasetOptions { SchemaMode = DatasetSchemaMode.UnionByName }); using var reader = dataset.OpenReader(); Assert.Equal(7500, Count(reader.ReadBatches())); };
            }
            case "request gate, a place freed by another thread":
                // The gate's one place held by a thread of its own, freed while the call waits for it: woken by that
                // thread (no continuation on the pool). The starved readers never contend: no helper ever holds a place.
                return () =>
                {
                    var gate = new Kaminari.Sazanami.Network.RequestGate(1);
                    Kaminari.Sazanami.Network.RequestGate.Lease held = gate.Enter(0);
                    var freeing = new Thread(() =>
                    {
                        Thread.Sleep(100);
                        held.Dispose();
                    });
                    freeing.Start();
                    using (gate.Enter(1)) Assert.Equal(1, gate.Inside);
                    freeing.Join();
                };
            case "dataset readers, one request at a time": // a gate of one place, entered by work items once they run
                using (var writer = ParquetDatasetWriter<Row>.Create(At("p"), dataset: new() { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                using (var writer = CsvDatasetWriter<Row>.Create(At("c"), dataset: new() { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                using (var writer = JsonDatasetWriter<Row>.Create(At("j"), dataset: new() { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                using (var writer = IpcDatasetWriter<Row>.Create(At("i"), dataset: new() { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                using (var writer = AvroDatasetWriter<Row>.Create(At("a"), dataset: new() { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                string orcGlob = OrcCopies("o");
                return () =>
                {
                    using (var dataset = ParquetDataset.Open(At("p") + "/**/*.parquet", new ParquetDatasetOptions { MaxRequestsInFlight = 1 }))
                    using (var reader = dataset.OpenReader()) Assert.Equal(Rows, Count(reader.ReadBatches()));
                    using (var dataset = CsvDataset.Open(At("c") + "/**/*.csv", new CsvDatasetOptions { MaxRequestsInFlight = 1 }))
                    using (var reader = dataset.OpenReader()) Assert.Equal(Rows, Count(reader.ReadBatches()));
                    using (var dataset = JsonDataset.Open(At("j") + "/**/*.json*", new JsonDatasetOptions { MaxRequestsInFlight = 1 }))
                    using (var reader = dataset.OpenReader()) Assert.Equal(Rows, Count(reader.ReadBatches()));
                    using (var dataset = IpcDataset.Open(At("i") + "/**/*.arrow", new IpcDatasetOptions { MaxRequestsInFlight = 1 }))
                    using (var reader = dataset.OpenReader()) Assert.Equal(Rows, Count(reader.ReadBatches()));
                    using (var dataset = AvroDataset.Open(At("a") + "/**/*.avro", new AvroDatasetOptions { MaxRequestsInFlight = 1 }))
                    using (var reader = dataset.OpenReader()) Assert.Equal(Rows, Count(reader.ReadBatches()));
                    using (var dataset = OrcDataset.Open(orcGlob, new OrcDatasetOptions { MaxRequestsInFlight = 1 }))
                    using (var reader = dataset.OpenReader(new OrcReadOptions { MaxDegreeOfParallelism = 4 })) Assert.Equal(7500, Count(reader.ReadBatches()));
                };
            default:
                throw new ArgumentException($"no call {call}", nameof(call));
        }
    }

    private void Written(string name, Action<string> write) => write(At(name));

    /// <summary>Sorted files as they are, their order said and checked as they have it, that take no filter: a plan's filter stays a step of the engine's.</summary>
    private sealed class Unfiltered(Kaminari.Inazuma.Files.ParquetBatchSource source) : IBatchSource, ISourceOrdering
    {
        public string Name => source.Name;

        public LogicalSchema Schema => source.Schema;

        public FSharpList<ColumnOrder> RowOrder => source.RowOrder;

        public bool ChecksOrder => source.ChecksOrder;

        public IBatchStream Open(IReadOnlyList<int> columns) => source.Open(columns);

        public IBatchStream Open(SourceRead read) => source.Open(read);
    }

    /// <summary>A source as it is, saying how many tests of rows it was handed and how many rows it gave.</summary>
    private sealed class Told(Kaminari.Inazuma.Files.ParquetBatchSource source) : IBatchSource, ISourceStatistics, IColumnStatisticsSource
    {
        public int Tests;
        public long Rows;

        public string Name => source.Name;

        public LogicalSchema Schema => source.Schema;

        public Microsoft.FSharp.Core.FSharpOption<long>? EstimatedRows => source.EstimatedRows;

        public Microsoft.FSharp.Core.FSharpOption<ColumnStatistics>? TryGetColumnStatistics(string column) => source.TryGetColumnStatistics(column);

        public Microsoft.FSharp.Core.FSharpOption<Tuple<LiteralValue, LiteralValue>>? TryGetColumnRange(string column) => source.TryGetColumnRange(column);

        public bool Filters(ScalarExpr filter) => source.Filters(filter);

        public IBatchStream Open(IReadOnlyList<int> columns) => Open(new SourceRead(columns));

        public IBatchStream Open(SourceRead read)
        {
            Tests += read.Tests.Count;
            return new Counting(this, source.Open(read));
        }

        private sealed class Counting(Told owner, IBatchStream inner) : IBatchStream
        {
            public Schema Schema => inner.Schema;

            public async ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => Count(await inner.ReadNextRecordBatchAsync(cancellationToken).ConfigureAwait(false));

            public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default) => Count(inner.ReadNextRecordBatch(cancellationToken));

            private RecordBatch? Count(RecordBatch? batch)
            {
                Interlocked.Add(ref owner.Rows, batch?.Length ?? 0);
                return batch;
            }

            public void Dispose() => inner.Dispose();
        }
    }

    private sealed record Row(long Id, string Part, double X, string Text);

    // A method of the user's own in a query (an expression tree cannot call a local function).
    private static long Spread(IEnumerable<long> ids) => ids.Max() - ids.Min();
}
