using System.Text;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Log;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Seseragi.Lakehouse.Tests;

/// <summary>
/// The Delta kernel in both modes: every operation runs blocking over a file system that refuses asynchronous calls,
/// and asynchronously over one that refuses blocking calls (and yields on each), giving the same table either way.
/// </summary>
public class DeltaDualModeTests
{
    private const string Schema =
        """{"type":"struct","fields":[{"name":"id","type":"long","nullable":true,"metadata":{}},{"name":"p","type":"string","nullable":true,"metadata":{}}]}""";

    private static readonly DateTimeOffset Now = DateTimeOffset.FromUnixTimeMilliseconds(1_700_000_000_000);

    private static string TablePath(string name) => Path.Combine(AppContext.BaseDirectory, "TestData", name);

    private static AddAction Add(string path, string p = "x") => new()
    {
        Path = path, PartitionValues = new Dictionary<string, string?> { ["p"] = p }, Size = 10, ModificationTime = 5, Stats = """{"numRecords":3}""",
    };

    private static string Describe(Snapshot snapshot) =>
        $"v{snapshot.Version} {Encoding.UTF8.GetString(ActionWriter.WriteCommit([snapshot.Protocol, snapshot.Metadata]))} " +
        string.Join(',', snapshot.Files.Select(f => f.Path + (f.DeletionVector?.UniqueId ?? "")).Order(StringComparer.Ordinal));

    [Theory]
    [InlineData("app-txn-checkpoint")]
    [InlineData("v2-parquet-sidecars-struct-stats-only")]
    [InlineData("v2-json-sidecars-struct-stats-only")]
    [InlineData("v1-multi-part-struct-stats-only")]
    [InlineData("with_checkpoint_no_last_checkpoint")]
    [InlineData("table-with-dv-small")]
    [InlineData("table-with-cdf")]
    public async Task A_table_loads_alike_in_both_modes(string table)
    {
        var blocking = new StrictFileSystem(new LocalFileSystem(TablePath(table)), asynchronous: false);
        var asynchronous = new StrictFileSystem(new LocalFileSystem(TablePath(table)), asynchronous: true);

        Snapshot read = Snapshot.Load(blocking);
        Snapshot awaited = await Snapshot.LoadAsync(asynchronous, null, async: true, default);
        Assert.Equal(Describe(read), Describe(awaited));
        Assert.NotEmpty(asynchronous.Calls);

        foreach (AddAction file in awaited.Files.Where(f => f.DeletionVector is not null))
        {
            using DeletionVector vector = DeletionVector.Read(blocking, file.DeletionVector!);
            using DeletionVector awaitedVector = await DeletionVector.ReadAsync(asynchronous, file.DeletionVector!, async: true, default);
            Assert.Equal(vector.Cardinality, awaitedVector.Cardinality);
        }
    }

    [Fact]
    public async Task History_time_travel_and_the_change_feed_read_alike_in_both_modes()
    {
        var blocking = new StrictFileSystem(new LocalFileSystem(TablePath("table-with-cdf")), asynchronous: false);
        var asynchronous = new StrictFileSystem(new LocalFileSystem(TablePath("table-with-cdf")), asynchronous: true);

        List<HistoryEntry> history = History.Read(blocking);
        List<HistoryEntry> awaitedHistory = await History.ReadAsync(asynchronous, 0, async: true, default);
        Assert.Equal(history.Select(h => (h.Version, h.Timestamp)), awaitedHistory.Select(h => (h.Version, h.Timestamp)));

        DateTimeOffset second = history[^2].Timestamp;
        Assert.Equal(Describe(Snapshot.LoadAsOf(blocking, second)), Describe(await Snapshot.LoadAsOfAsync(asynchronous, second, async: true, default)));

        ChangeRange changes = ChangeFeed.ReadRange(blocking, 0, requireEnabled: false);
        ChangeRange awaitedChanges = await ChangeFeed.ReadRangeAsync(asynchronous, 0, null, false, false, async: true, default);
        Assert.Equal(changes.Files.Select(f => (f.Version, f.Path)), awaitedChanges.Files.Select(f => (f.Version, f.Path)));
    }

    /// <summary>Creates, appends, alters, checkpoints, restores, cleans up and vacuums one table, in one mode.</summary>
    private static async Task<List<string>> WriteAsync(bool async)
    {
        var memory = new MemoryFileSystem();
        var fs = new StrictFileSystem(memory, async);
        ValueTask<Snapshot> Latest() => Snapshot.LoadAsync(fs, null, async, default);

        var protocol = new ProtocolAction { MinReaderVersion = 1, MinWriterVersion = 2 };
        var metadata = new MetadataAction { Id = "t1", SchemaString = Schema, PartitionColumns = ["p"], CreatedTime = 1 };
        Assert.Equal(0, await Transaction.Create(fs, protocol, metadata).Add(Add("a.parquet")).CommitAsync(Now, async, default));
        Snapshot v0 = await Latest();
        // Two writers on version 0: the second one moves past the first (blind appends do not conflict).
        Transaction first = Transaction.Start(fs, v0, "WRITE").Add(Add("b.parquet"));
        Transaction second = Transaction.Start(fs, v0, "WRITE").Add(Add("c.parquet", "y"));
        Assert.Equal(1, await first.CommitAsync(Now, async, default));
        Assert.Equal(2, await second.CommitAsync(Now, async, default));

        Assert.Equal(3, await AlterTable.SetPropertiesAsync(fs, await Latest(), new Dictionary<string, string> { ["delta.appendOnly"] = "false" }, true,
            Now, async, default));
        Assert.Equal(4, await AlterTable.AddFeaturesAsync(fs, await Latest(), ["checkConstraints"], true, Now, async, default));
        Assert.Equal(5, await DropFeature.RunAsync(fs, (a, ct) => Snapshot.LoadAsync(fs, null, a, ct), "checkConstraints", null, Now, false, null,
            null, async, default));
        await Checkpoints.WriteAsync(fs, await Latest(), Now, async, default);

        Snapshot latest = await Latest();
        Snapshot atOne = await Snapshot.LoadAsync(fs, 1, async, default);
        RestoreResult restored = await Restore.RunAsync(fs, latest, atOne, true, false, Now, async, default);
        Assert.Equal(6, restored.Version);
        // Column changes that only change the schema commit in the operation's mode too.
        Assert.Equal(7, await AlterTable.SetCommentAsync(fs, await Latest(), "id", "the key", Now, async, default));
        Assert.Equal(8, await AlterTable.MoveColumnAsync(fs, await Latest(), "id", null, Now, async, default));
        Assert.Equal(9, await AlterTable.DropNotNullAsync(fs, await Latest(), "id", Now, async, default));
        await LogCleanup.RunAsync(fs, await Latest(), Now, async, default);
        VacuumResult vacuum = await Vacuum.RunAsync(fs, await Latest(), TimeSpan.Zero, false, true, VacuumMode.Lite, Now, async, default);
        Assert.True(vacuum.DryRun);

        List<string> log = [];
        foreach (LogFile commit in await LogSegment.ListCommitsAsync(fs, async, default))
        {
            // The actions without their commitInfo (which holds the writer's clock and engine).
            List<DeltaAction> actions = (await ActionParser.ParseFileAsync(fs, commit.Entry.Path, async, default))!;
            log.Add($"{commit.Version}: {Encoding.UTF8.GetString(ActionWriter.WriteCommit([.. actions.Where(a => a is not CommitInfoAction)]))}");
        }
        log.Add(Describe(await Latest()));
        return log;
    }

    [Fact]
    public async Task Writes_commit_the_same_log_in_both_modes()
    {
        List<string> blocking = await WriteAsync(async: false);
        List<string> awaited = await WriteAsync(async: true);
        Assert.Equal(blocking, awaited);
        Assert.Equal(10, blocking.Count - 1);
    }

    [Fact]
    public async Task A_commit_cancelled_before_it_is_sent_writes_nothing()
    {
        var memory = new MemoryFileSystem();
        var fs = new StrictFileSystem(memory, asynchronous: true);
        var protocol = new ProtocolAction { MinReaderVersion = 1, MinWriterVersion = 2 };
        var metadata = new MetadataAction { Id = "t1", SchemaString = Schema, PartitionColumns = ["p"], CreatedTime = 1 };
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await Transaction.Create(fs, protocol, metadata).Add(Add("a.parquet")).CommitAsync(Now, async: true, cancelled.Token));
        Assert.Empty(memory.List(LogFile.LogDirectory));
        Assert.DoesNotContain(nameof(IWritableFileSystem.TryCreateAsync), fs.Calls);
    }
}
