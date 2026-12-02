using System.Diagnostics;
using Apache.Arrow;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Json;
using Kaminari.Seseragi.Files.Parquet;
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

    private static readonly string[] Finishing =
    [
        "nothing queued (control)", "iceberg append", "iceberg append partitioned", "delta append", "delta read from a checkpoint",
        "parquet writer, caller's batches", "parquet dataset writer partitioned", "ipc dataset writer", "avro dataset writer",
        "ipc reader", "csv reader", "json reader", "parquet reader",
        "parquet dataset reader", "parquet dataset reader, one thread", "csv dataset reader", "json dataset reader", "ipc dataset reader",
        "avro dataset reader", "parquet dataset united", "csv dataset united", "json dataset united", "ipc dataset united", "avro dataset united",
        "dataset readers, one request at a time", "iceberg read", "iceberg delete merge-on-read", "iceberg delete copy-on-write", "iceberg merge",
        "csv writer", "json writer", "csv dataset writer", "json dataset writer", "ipc writer",
        "parquet writer, writer's batches", "parquet dataset writer", "delta checkpoint read side by side",
        "request gate, a place freed by another thread",
    ];

    // Where the call runs: a worker of the pool can run work it queued itself (its own queue); a thread of its own
    // (a caller's, a long-running one) cannot.
    private static readonly string[] Places = ["on a pool thread", "on a thread of its own"];

    public static IEnumerable<object[]> Calls() => Finishing.SelectMany(call => Places.Select(place => (object[])[call, place]));

    [Theory]
    [MemberData(nameof(Calls))]
    public void A_blocking_call_finishes_with_no_worker_to_spare(string call, string place)
    {
        Directory.CreateDirectory(_dir);
        Action blocking = Arrange(call);
        bool pool = place == Places[0];
        TimeSpan took = default;
        Exception? failure = null;
        void Run()
        {
            try
            {
                Assert.Equal(pool, Thread.CurrentThread.IsThreadPoolThread);
                took = OnAFullPool(blocking);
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
        output.WriteLine($"{call} {place}: {took.TotalMilliseconds:F0} ms");
        Assert.True(took < Limit, $"{call} {place} waited for a thread-pool worker ({took.TotalSeconds:F1} s): work it queued to the pool ran only once the held workers let go.");
    }

    /// <summary>
    /// Runs <paramref name="call"/> on this thread while every other worker of the thread pool is held and the pool may
    /// not grow (checked: a work item queued then does not run). After <see cref="Limit"/> a watchdog thread (not the
    /// pool's) lets the held workers go and the pool grow again, so a call that waits for the pool still ends — even one
    /// whose own workers wait for one another. Returns how long the call took.
    /// </summary>
    private static TimeSpan OnAFullPool(Action call)
    {
        ThreadPool.GetMaxThreads(out int workers, out int ports);
        ThreadPool.GetMinThreads(out int minWorkers, out _);
        // As many as there are (the earlier tests' may be more than the processors), each held or busy already: the
        // pool may not grow past them.
        int threads = Math.Max(Math.Max(Environment.ProcessorCount, minWorkers), ThreadPool.ThreadCount);
        Assert.True(ThreadPool.SetMaxThreads(threads, ports), $"the pool's workers could not be limited to {threads}");
        // Not disposed: a held worker or the watchdog may still be leaving its wait.
        var release = new ManualResetEventSlim();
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
                    release.Wait();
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
            case "iceberg read":
                Iceberg.CreateTable(table, PolarsSchema.From<Row>(), [IcebergPartitionField.Identity("Part")]);
                for (int i = 0; i < 3; i++)
                    using (DataFrame rows = Frame(Rows, i * Rows)) rows.WriteIceberg(table);
                return () => { using DataFrame read = DataFrame.ReadIceberg(table); Assert.Equal(3 * Rows, read.Height); };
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
                    using var writer = ParquetWriter<Row>.Create(File.Create(At("w.parquet")), new ParquetWriteOptions { BatchOwnership = ownership, RowGroupRows = 4096 });
                    writer.WriteRows(Make(Rows));
                    writer.Complete();
                };
            case "csv writer":
                return () => { using var writer = CsvWriter<Row>.Create(At("w.csv")); writer.WriteRows(Make(Rows)); writer.Complete(); };
            case "json writer":
                return () => { using var writer = JsonWriter<Row>.Create(At("w.json")); writer.WriteRows(Make(Rows)); writer.Complete(); };
            case "ipc writer":
                return () => { using var writer = IpcWriter<Row>.Create(File.Create(At("w.arrow"))); writer.WriteRows(Make(Rows)); writer.Complete(); };
            case "parquet dataset writer":
                return () => { using var writer = ParquetDatasetWriter<Row>.Create(At("d"), new ParquetDatasetWriteOptions { MaxRowsPerFile = 6000 }); writer.WriteRows(Make(Rows)); writer.Complete(); };
            case "parquet dataset writer partitioned":
                return () => { using var writer = ParquetDatasetWriter<Row>.Create(At("d"), new ParquetDatasetWriteOptions { PartitionBy = ["Part"] }); writer.WriteRows(Make(Rows)); writer.Complete(); };
            case "csv dataset writer":
                return () => { using var writer = CsvDatasetWriter<Row>.Create(At("d"), new CsvDatasetWriteOptions { PartitionBy = ["Part"] }); writer.WriteRows(Make(Rows)); writer.Complete(); };
            case "json dataset writer":
                return () => { using var writer = JsonDatasetWriter<Row>.Create(At("d"), new JsonDatasetWriteOptions { PartitionBy = ["Part"] }); writer.WriteRows(Make(Rows)); writer.Complete(); };
            case "ipc dataset writer":
                return () => { using var writer = IpcDatasetWriter<Row>.Create(At("d"), new IpcDatasetWriteOptions { PartitionBy = ["Part"] }); writer.WriteRows(Make(Rows)); writer.Complete(); };
            case "avro dataset writer":
                return () => { using var writer = AvroDatasetWriter<Row>.Create(At("d"), new AvroDatasetWriteOptions { PartitionBy = ["Part"] }); writer.WriteRows(Make(Rows)); writer.Complete(); };

            case "parquet reader":
                Written("w.parquet", path => { using var writer = ParquetWriter<Row>.Create(File.Create(path), new ParquetWriteOptions { RowGroupRows = 2048 }); writer.WriteRows(Make(Rows)); writer.Complete(); });
                return () => { using ParquetFile file = ParquetFile.Open(At("w.parquet")); using ParquetReader reader = file.OpenReader(); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "ipc reader":
                Written("w.arrow", path => { using var writer = IpcWriter<Row>.Create(File.Create(path)); writer.WriteRows(Make(Rows)); writer.Complete(); });
                return () => { using IpcFile file = IpcFile.Open(At("w.arrow")); using IpcReader reader = file.OpenReader(); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "csv reader":
                Written("w.csv", path => { using var writer = CsvWriter<Row>.Create(path); writer.WriteRows(Make(Rows)); writer.Complete(); });
                return () => { using CsvReader reader = CsvReader.Open(At("w.csv"), new CsvReadOptions { UnitBytes = 64 << 10 }); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "json reader":
                Written("w.json", path => { using var writer = JsonWriter<Row>.Create(path); writer.WriteRows(Make(Rows)); writer.Complete(); });
                return () => { using JsonReader reader = JsonReader.Open(At("w.json")); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "parquet dataset reader":
                using (var writer = ParquetDatasetWriter<Row>.Create(At("d"), new ParquetDatasetWriteOptions { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () => { using var dataset = ParquetDataset.Open(At("d") + "/**/*.parquet"); using var reader = dataset.OpenReader(); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "parquet dataset reader, one thread": // the files opened ahead, read one after another
                using (var writer = ParquetDatasetWriter<Row>.Create(At("d"), new ParquetDatasetWriteOptions { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () =>
                {
                    using var dataset = ParquetDataset.Open(At("d") + "/**/*.parquet");
                    using var reader = dataset.OpenReader(new ParquetReadOptions { MaxDegreeOfParallelism = 1 });
                    Assert.Equal(Rows, Count(reader.ReadBatches()));
                };
            case "csv dataset reader":
                using (var writer = CsvDatasetWriter<Row>.Create(At("d"), new CsvDatasetWriteOptions { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () => { using var dataset = CsvDataset.Open(At("d") + "/**/*.csv"); using var reader = dataset.OpenReader(); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "json dataset reader":
                using (var writer = JsonDatasetWriter<Row>.Create(At("d"), new JsonDatasetWriteOptions { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () => { using var dataset = JsonDataset.Open(At("d") + "/**/*.json*"); using var reader = dataset.OpenReader(); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "ipc dataset reader":
                using (var writer = IpcDatasetWriter<Row>.Create(At("d"), new IpcDatasetWriteOptions { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () => { using var dataset = IpcDataset.Open(At("d") + "/**/*.arrow"); using var reader = dataset.OpenReader(); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "avro dataset reader":
                using (var writer = AvroDatasetWriter<Row>.Create(At("d"), new AvroDatasetWriteOptions { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () => { using var dataset = AvroDataset.Open(At("d") + "/**/*.avro"); using var reader = dataset.OpenReader(); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            // Every file's footer or head read to unite their columns.
            case "parquet dataset united":
                using (var writer = ParquetDatasetWriter<Row>.Create(At("d"), new ParquetDatasetWriteOptions { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () => { using var dataset = ParquetDataset.Open(At("d") + "/**/*.parquet", new ParquetDatasetOptions { SchemaMode = DatasetSchemaMode.UnionByName }); using var reader = dataset.OpenReader(); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "csv dataset united":
                using (var writer = CsvDatasetWriter<Row>.Create(At("d"), new CsvDatasetWriteOptions { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () => { using var dataset = CsvDataset.Open(At("d") + "/**/*.csv", new CsvDatasetOptions { SchemaMode = DatasetSchemaMode.UnionByName }); using var reader = dataset.OpenReader(); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "json dataset united":
                using (var writer = JsonDatasetWriter<Row>.Create(At("d"), new JsonDatasetWriteOptions { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () => { using var dataset = JsonDataset.Open(At("d") + "/**/*.json*", new JsonDatasetOptions { SchemaMode = DatasetSchemaMode.UnionByName }); using var reader = dataset.OpenReader(); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "ipc dataset united":
                using (var writer = IpcDatasetWriter<Row>.Create(At("d"), new IpcDatasetWriteOptions { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () => { using var dataset = IpcDataset.Open(At("d") + "/**/*.arrow", new IpcDatasetOptions { SchemaMode = DatasetSchemaMode.UnionByName }); using var reader = dataset.OpenReader(); Assert.Equal(Rows, Count(reader.ReadBatches())); };
            case "avro dataset united":
                using (var writer = AvroDatasetWriter<Row>.Create(At("d"), new AvroDatasetWriteOptions { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                return () => { using var dataset = AvroDataset.Open(At("d") + "/**/*.avro", new AvroDatasetOptions { SchemaMode = DatasetSchemaMode.UnionByName }); using var reader = dataset.OpenReader(); Assert.Equal(Rows, Count(reader.ReadBatches())); };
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
                using (var writer = ParquetDatasetWriter<Row>.Create(At("p"), new ParquetDatasetWriteOptions { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                using (var writer = CsvDatasetWriter<Row>.Create(At("c"), new CsvDatasetWriteOptions { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                using (var writer = JsonDatasetWriter<Row>.Create(At("j"), new JsonDatasetWriteOptions { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                using (var writer = IpcDatasetWriter<Row>.Create(At("i"), new IpcDatasetWriteOptions { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
                using (var writer = AvroDatasetWriter<Row>.Create(At("a"), new AvroDatasetWriteOptions { PartitionBy = ["Part"] })) { writer.WriteRows(Make(Rows)); writer.Complete(); }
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
                };
            default:
                throw new ArgumentException($"no call {call}", nameof(call));
        }
    }

    private void Written(string name, Action<string> write) => write(At(name));

    private sealed record Row(long Id, string Part, double X, string Text);
}
