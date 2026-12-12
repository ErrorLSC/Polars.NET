using System.Diagnostics;
using System.Globalization;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Polars.NET.Core.Helpers;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;
using Cs = Polars.CSharp.Polars.Selectors;

namespace Polars.CSharp.Tests;

/// <summary>
/// The asynchronous Delta and Iceberg operations of the public API: they leave the tables as the blocking ones do, the
/// caller is not held while the engine works, a cancellation stops the engine within a few batches, and writers that
/// race commit one after another.
/// </summary>
public class LakeAsyncApiTests
{
    private sealed record Row(long id, string part, double x);

    private static readonly Row[] First = [new(1, "a", 1.5), new(2, "a", 2.5), new(3, "b", -1), new(4, "c", 0)];
    private static readonly Row[] More = [new(5, "a", 5), new(6, "d", 6)];
    private static readonly Row[] Source = [new(2, "a", 20), new(3, "b", 30), new(7, "d", 70)];

    private static string[] Rows(DataFrame read)
    {
        using DataFrame sorted = read.Sort(Col("id"));
        long[] ids = sorted["id"].ToArray<long>();
        string[] parts = sorted["part"].ToArray<string>();
        double[] xs = sorted["x"].ToArray<double>();
        return [.. ids.Select((id, i) => $"{id}:{parts[i]}:{xs[i].ToString(CultureInfo.InvariantCulture)}").Order(StringComparer.Ordinal)];
    }

    private static string[] Rows(LazyFrame scan)
    {
        using DataFrame read = scan.Collect();
        return Rows(read);
    }

    /// <summary>A sequence of Delta operations through the public API, blocking or asynchronous; what they leave.</summary>
    private static async Task<(string[] Rows, long Version, long Versions, string[] Columns, string[] Changes)> DeltaSequence(string table, bool async)
    {
        using DataFrame first = DataFrame.From(First), more = DataFrame.From(More), source = DataFrame.From(Source);
        var set = new Dictionary<string, Expr> { ["x"] = Col("x") * 2.0 };
        var properties = new Dictionary<string, string> { ["delta.enableChangeDataFeed"] = "true" };
        DeltaNewColumn[] added = [new("note", DataType.String)];
        if (async)
        {
            await first.WriteDeltaAsync(table, partitionBy: Cs.ByName("part"));
            await Delta.SetTablePropertiesAsync(table, properties);
            await more.WriteDeltaAsync(table);
            await Delta.DeleteAsync(table, Col("id") == 1L);
            await Delta.UpdateAsync(table, Col("part") == "a", set);
            using (LazyFrame lazy = source.Lazy()) await lazy.MergeDeltaOrdered(table, ["id"]).ExecuteAsync();
            await Delta.AddColumnsAsync(table, added);
            await Delta.OptimizeAsync(table);
        }
        else
        {
            first.WriteDelta(table, partitionBy: Cs.ByName("part"));
            Delta.SetTableProperties(table, properties);
            more.WriteDelta(table);
            Delta.Delete(table, Col("id") == 1L);
            Delta.Update(table, Col("part") == "a", set);
            using (LazyFrame lazy = source.Lazy()) lazy.MergeDeltaOrdered(table, ["id"]).Execute();
            Delta.AddColumns(table, added);
            Delta.Optimize(table);
        }
        DeltaTableDetail detail = async ? await Delta.DetailAsync(table) : Delta.Detail(table);
        using DataFrame history = async ? await Delta.HistoryAsync(table) : Delta.History(table);
        using LazyFrame scan = async ? await LazyFrame.ScanDeltaAsync(table) : LazyFrame.ScanDelta(table);
        using LazyFrame changes = async ? await Delta.ReadChangeDataFeedAsync(table, 2, 2) : Delta.ReadChangeDataFeed(table, 2, 2);
        using DataFrame changed = changes.Collect();
        return (Rows(scan), detail.Version, history.Height, [.. scan.CollectSchema().Keys],
            [.. changed["_change_type"].ToArray<string>().Order(StringComparer.Ordinal)]);
    }

    [Fact]
    public async Task Delta_operations_made_asynchronously_leave_the_table_as_blocking_ones()
    {
        using var dir = new TempDirectory("delta-async-api-");
        var blocking = await DeltaSequence(Path.Combine(dir.Path, "blocking"), async: false);
        var asynchronous = await DeltaSequence(Path.Combine(dir.Path, "async"), async: true);

        Assert.Equal(["2:a:20", "3:b:30", "4:c:0", "5:a:10", "6:d:6", "7:d:70"], blocking.Rows);
        Assert.Equal(blocking.Rows, asynchronous.Rows);
        Assert.Equal((blocking.Version, blocking.Versions), (asynchronous.Version, asynchronous.Versions));
        Assert.Equal(["id", "part", "x", "note"], asynchronous.Columns);
        Assert.Equal(["insert", "insert"], asynchronous.Changes);
        Assert.Equal(blocking.Changes, asynchronous.Changes);
    }

    /// <summary>A sequence of Iceberg operations through the public API, blocking or asynchronous; what they leave.</summary>
    private static async Task<(string[] Rows, int Snapshots, long? Records)> IcebergSequence(string table, bool async)
    {
        using DataFrame first = DataFrame.From(First), more = DataFrame.From(More), source = DataFrame.From(Source);
        var set = new Dictionary<string, Expr> { ["x"] = Col("x") * 2.0 };
        IcebergPartitionField[] byPart = [IcebergPartitionField.Identity("part")];
        if (async)
        {
            await first.WriteIcebergAsync(table, partitionBy: byPart);
            await more.WriteIcebergAsync(table);
            await Iceberg.DeleteAsync(table, Col("id") == 1L);
            await Iceberg.UpdateAsync(table, Col("part") == "a", set);
            await source.MergeIceberg(table, ["id"]).ExecuteAsync();
        }
        else
        {
            first.WriteIceberg(table, partitionBy: byPart);
            more.WriteIceberg(table);
            Iceberg.Delete(table, Col("id") == 1L);
            Iceberg.Update(table, Col("part") == "a", set);
            source.MergeIceberg(table, ["id"]).Execute();
        }
        IcebergTableDetail detail = async ? await Iceberg.DetailAsync(table) : Iceberg.Detail(table);
        using DataFrame snapshots = async ? await Iceberg.SnapshotsAsync(table) : Iceberg.Snapshots(table);
        using LazyFrame scan = async ? await LazyFrame.ScanIcebergAsync(table) : LazyFrame.ScanIceberg(table);
        Assert.Equal(detail.SnapshotCount, snapshots.Height);
        return (Rows(scan), detail.SnapshotCount, detail.NumRecords);
    }

    [Fact]
    public async Task Iceberg_operations_made_asynchronously_leave_the_table_as_blocking_ones()
    {
        using var dir = new TempDirectory("iceberg-async-api-");
        var blocking = await IcebergSequence(Path.Combine(dir.Path, "blocking"), async: false);
        var asynchronous = await IcebergSequence(Path.Combine(dir.Path, "async"), async: true);

        Assert.Equal(["2:a:20", "3:b:30", "4:c:0", "5:a:10", "6:d:6", "7:d:70"], blocking.Rows);
        Assert.Equal(blocking.Rows, asynchronous.Rows);
        Assert.Equal((blocking.Snapshots, blocking.Records), (asynchronous.Snapshots, asynchronous.Records));
    }

    /// <summary>The engine's part runs on a thread of its own when asynchronous (not a pool thread), in place when blocking.</summary>
    [Fact]
    public async Task The_engine_part_runs_on_a_thread_of_its_own_only_asynchronously()
    {
        int caller = Environment.CurrentManagedThreadId;
        (int Thread, bool Pooled) Where(CancellationToken _) => (Environment.CurrentManagedThreadId, Thread.CurrentThread.IsThreadPoolThread);

        (int thread, bool pooled) = await EngineWork.RunAsync(Where, async: false, default);
        Assert.Equal(caller, thread);
        (thread, pooled) = await EngineWork.RunAsync(Where, async: true, default);
        Assert.NotEqual(caller, thread);
        Assert.False(pooled);
    }

    /// <summary>The rows, through a column that waits on <paramref name="gate"/> as the engine computes it.</summary>
    private static LazyFrame Gated(DataFrame rows, ManualResetEventSlim gate, ManualResetEventSlim reached) =>
        rows.Lazy().WithColumns(Col("x").MapBatches((Series s) =>
        {
            reached.Set();
            gate.Wait(TimeSpan.FromSeconds(30));
            return s;
        }, DataType.Float64).Alias("x"));

    [Fact]
    public async Task The_caller_is_not_held_while_the_engine_writes()
    {
        using var dir = new TempDirectory("lake-async-api-");
        using DataFrame rows = DataFrame.From(First);
        using var gate = new ManualResetEventSlim();
        using var reached = new ManualResetEventSlim();
        (string, Func<LazyFrame, string, Task>)[] writes = [("delta", static (lf, t) => lf.SinkDeltaAsync(t)), ("iceberg", static (lf, t) => lf.SinkIcebergAsync(t))];
        foreach ((string name, Func<LazyFrame, string, Task> write) in writes)
        {
            gate.Reset();
            reached.Reset();
            string table = Path.Combine(dir.Path, name);
            using LazyFrame gated = Gated(rows, gate, reached);
            var started = Stopwatch.StartNew();
            Task writing = write(gated, table);
            TimeSpan returned = started.Elapsed;

            // The call came back while the engine is held in the middle of the rows.
            Assert.True(reached.Wait(TimeSpan.FromSeconds(20)), $"{name}: the engine did not start");
            Assert.True(returned < TimeSpan.FromSeconds(10), $"{name}: the call held the caller for {returned}");
            Assert.False(writing.IsCompleted, $"{name}: the write ended while the engine was held");
            gate.Set();
            await writing;
        }
        using DataFrame delta = DataFrame.ReadDelta(Path.Combine(dir.Path, "delta")), iceberg = DataFrame.ReadIceberg(Path.Combine(dir.Path, "iceberg"));
        Assert.Equal(Rows(rows), Rows(delta));
        Assert.Equal(Rows(rows), Rows(iceberg));
    }

    /// <summary>
    /// <paramref name="count"/> batches of 50,000 rows (id, x), each counted in <paramref name="pulled"/> as the engine pulls
    /// it; the pull of batch <paramref name="cancelAt"/> cancels <paramref name="cancel"/>.
    /// </summary>
    private sealed record Point(long id, double x);

    private static IEnumerable<RecordBatch> Batches(int count, StrongBox<int> pulled, CancellationTokenSource cancel, int cancelAt)
    {
        for (int b = 0; b < count; b++)
        {
            if (Interlocked.Increment(ref pulled.Value) == cancelAt) cancel.Cancel();
            using DataFrame batch = DataFrame.From(Enumerable.Range(0, 50_000).Select(i => new Point(b * 50_000L + i, i)));
            yield return batch.ToArrow();
        }
    }

    private static Schema BatchSchema
    {
        get
        {
            using DataFrame empty = DataFrame.From<Point>([]);
            return empty.ToArrow().Schema;
        }
    }

    [Fact]
    public async Task A_cancellation_stops_the_engine_within_a_few_batches()
    {
        using var dir = new TempDirectory("lake-async-api-");
        const int count = 400;
        foreach ((string name, Func<LazyFrame, string, CancellationToken, Task> write) in
                 ((string, Func<LazyFrame, string, CancellationToken, Task>)[])
                 [("delta", static (lf, t, ct) => lf.SinkDeltaAsync(t, cancellationToken: ct)), ("iceberg", static (lf, t, ct) => lf.SinkIcebergAsync(t, cancellationToken: ct))])
        {
            var pulled = new StrongBox<int>();
            using var cancel = new CancellationTokenSource();
            using LazyFrame rows = LazyFrame.ScanRecordBatches(Batches(count, pulled, cancel, 5), BatchSchema);
            string table = Path.Combine(dir.Path, name);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => write(rows, table, cancel.Token));
            await Task.Delay(300);

            // The engine pulls a batch or two ahead of the files; it stops once the sink lets go of it.
            Assert.True(pulled.Value < 20, $"{name}: cancelled at batch 5 of {count}, the engine pulled {pulled.Value}");
            Assert.False(Directory.Exists(Path.Combine(table, "_delta_log")) || Directory.Exists(Path.Combine(table, "metadata")), $"{name}: a table was made");
        }
    }

    [Fact]
    public async Task Writers_racing_asynchronously_commit_one_after_another()
    {
        using var dir = new TempDirectory("lake-async-api-");
        string delta = Path.Combine(dir.Path, "delta"), iceberg = Path.Combine(dir.Path, "iceberg");
        using (DataFrame first = DataFrame.From(First))
        {
            first.WriteDelta(delta);
            first.WriteIceberg(iceberg, properties: new Dictionary<string, string> { ["commit.retry.num-retries"] = "20", ["commit.retry.min-wait-ms"] = "1" });
        }
        Row[][] batches = [.. Enumerable.Range(0, 8).Select(static i => new[] { new Row(100 + i, "w", i) })];
        await Task.WhenAll(batches.Select(async b =>
        {
            using DataFrame df = DataFrame.From(b);
            await Task.WhenAll(df.WriteDeltaAsync(delta), df.WriteIcebergAsync(iceberg));
        }));

        using (DataFrame read = DataFrame.ReadDelta(delta)) Assert.Equal(12, read.Height);
        Assert.Equal(9, (await Delta.DetailAsync(delta)).Version + 1);
        using (DataFrame read = DataFrame.ReadIceberg(iceberg)) Assert.Equal(12, read.Height);
        Assert.Equal(9, (await Iceberg.DetailAsync(iceberg)).SnapshotCount);
    }
}
