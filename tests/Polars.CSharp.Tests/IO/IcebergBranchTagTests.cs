using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;

namespace Polars.CSharp.Tests;

/// <summary>
/// Branches and tags of Iceberg tables at a path through the public API: refs made, moved, renamed and dropped, reads
/// that follow them, rollbacks and the history they leave, the listings, the empty snapshot of a branch made on a table
/// without one, and refusals that commit nothing. (Against Spark: the integration tests.)
/// </summary>
public class IcebergBranchTagTests
{
    private sealed record Row(long id, string part);

    private static TableMetadata Metadata(string table) => MetadataFiles.Load(new LocalFileSystem(table)).Metadata;

    private static int Versions(string table) => Directory.GetFiles(Path.Combine(table, "metadata"), "*.metadata.json").Length;

    private static string[] Lines(DataFrame frame)
    {
        string lines = System.Text.Encoding.UTF8.GetString(frame.WriteJsonMemory(JsonFormat.JsonLines));
        return lines.Split('\n', StringSplitOptions.RemoveEmptyEntries);
    }

    private static long[] Ids(string table, string reference = null)
    {
        using DataFrame read = DataFrame.ReadIceberg(table, reference: reference);
        return [.. read["id"].ToArray<long>().Order()];
    }

    /// <summary>A table of two snapshots: rows 1 and 2, then row 3 appended; their ids.</summary>
    private static (string Table, long First, long Second) TwoSnapshots(TempDirectory dir)
    {
        string table = Path.Combine(dir.Path, "t");
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a"), new(2, "b")])) rows.WriteIceberg(table, partitionBy: [IcebergPartitionField.Identity("part")]);
        long first = Metadata(table).CurrentSnapshotId!.Value;
        using (DataFrame more = DataFrame.From<Row>([new(3, "a")])) more.WriteIceberg(table);
        return (table, first, Metadata(table).CurrentSnapshotId!.Value);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Branches_and_tags_name_snapshots_and_reads_follow_them(bool async)
    {
        using var dir = new TempDirectory("iceberg-refs-");
        var (table, first, second) = TwoSnapshots(dir);
        if (async)
        {
            await Iceberg.CreateTagAsync(table, "v1", first, maxRefAge: TimeSpan.FromDays(30));
            await Iceberg.CreateBranchAsync(table, "dev", first, maxRefAge: TimeSpan.FromDays(7), minSnapshotsToKeep: 2, maxSnapshotAge: TimeSpan.FromDays(3));
            await Iceberg.CreateBranchAsync(table, "head");
        }
        else
        {
            Iceberg.CreateTag(table, "v1", first, maxRefAge: TimeSpan.FromDays(30));
            Iceberg.CreateBranch(table, "dev", first, maxRefAge: TimeSpan.FromDays(7), minSnapshotsToKeep: 2, maxSnapshotAge: TimeSpan.FromDays(3));
            Iceberg.CreateBranch(table, "head");
        }

        using (DataFrame refs = async ? await Iceberg.RefsAsync(table) : Iceberg.Refs(table))
        {
            Assert.Equal(["name", "type", "snapshot_id", "max_reference_age_in_ms", "min_snapshots_to_keep", "max_snapshot_age_in_ms"], refs.Columns);
            Assert.Equal([
                $$"""{"name":"dev","type":"BRANCH","snapshot_id":{{first}},"max_reference_age_in_ms":604800000,"min_snapshots_to_keep":2,"max_snapshot_age_in_ms":259200000}""",
                $$"""{"name":"head","type":"BRANCH","snapshot_id":{{second}},"max_reference_age_in_ms":null,"min_snapshots_to_keep":null,"max_snapshot_age_in_ms":null}""",
                $$"""{"name":"main","type":"BRANCH","snapshot_id":{{second}},"max_reference_age_in_ms":null,"min_snapshots_to_keep":null,"max_snapshot_age_in_ms":null}""",
                $$"""{"name":"v1","type":"TAG","snapshot_id":{{first}},"max_reference_age_in_ms":2592000000,"min_snapshots_to_keep":null,"max_snapshot_age_in_ms":null}"""],
                Lines(refs));
        }
        IcebergTableDetail detail = Iceberg.Detail(table);
        Assert.Equal(["dev", "head", "main"], detail.Branches);
        Assert.Equal(["v1"], detail.Tags);
        Assert.Equal(second, detail.CurrentSnapshotId);
        Assert.Equal([1L, 2L], Ids(table, "v1"));
        Assert.Equal([1L, 2L], Ids(table, "dev"));
        Assert.Equal([1L, 2L, 3L], Ids(table, "head"));

        // Moved, renamed, given a retention, dropped: all in one commit.
        int files = Versions(table);
        Iceberg.AlterTable(table, [IcebergChange.ReplaceTag("v1"), IcebergChange.RenameBranch("dev", "feature"), IcebergChange.SetRetention("feature", minSnapshotsToKeep: 5),
            IcebergChange.DropBranch("head")]);
        Assert.Equal(files + 1, Versions(table));
        TableMetadata m = Metadata(table);
        Assert.Equal(["feature", "main", "v1"], m.Refs.Keys.Order(StringComparer.Ordinal));
        Assert.Equal(new SnapshotRef("feature", first, false, 5, 259_200_000, 604_800_000), m.Refs["feature"]);
        Assert.Equal(new SnapshotRef("v1", second, true, null, null, 2_592_000_000), m.Refs["v1"]);
        Assert.Equal([1L, 2L, 3L], Ids(table, "v1"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_single_forms_pass_every_retention_on(bool async)
    {
        using var dir = new TempDirectory("iceberg-refs-");
        var (table, first, second) = TwoSnapshots(dir);
        TimeSpan refAge = TimeSpan.FromDays(7), snapshotAge = TimeSpan.FromHours(6);
        if (async)
        {
            await Iceberg.ReplaceBranchAsync(table, "x", first, maxRefAge: refAge, minSnapshotsToKeep: 4, maxSnapshotAge: snapshotAge, orCreate: true);
            await Iceberg.SetRetentionAsync(table, "main", maxRefAge: snapshotAge, minSnapshotsToKeep: 2, maxSnapshotAge: refAge);
            await Iceberg.ReplaceTagAsync(table, "t", second, maxRefAge: refAge, orCreate: true);
        }
        else
        {
            Iceberg.ReplaceBranch(table, "x", first, maxRefAge: refAge, minSnapshotsToKeep: 4, maxSnapshotAge: snapshotAge, orCreate: true);
            Iceberg.SetRetention(table, "main", maxRefAge: snapshotAge, minSnapshotsToKeep: 2, maxSnapshotAge: refAge);
            Iceberg.ReplaceTag(table, "t", second, maxRefAge: refAge, orCreate: true);
        }
        TableMetadata m = Metadata(table);
        Assert.Equal(new SnapshotRef("x", first, false, 4, 21_600_000, 604_800_000), m.Refs["x"]);
        Assert.Equal(new SnapshotRef("main", second, false, 2, 604_800_000, 21_600_000), m.Refs["main"]);
        Assert.Equal(new SnapshotRef("t", second, true, null, null, 604_800_000), m.Refs["t"]);
    }

    [Fact]
    public void Changes_say_what_Sparks_statements_say()
    {
        Assert.Equal("CREATE BRANCH dev AS OF VERSION 5 RETAIN 7 DAYS WITH SNAPSHOT RETENTION 2 SNAPSHOTS 6 HOURS",
            IcebergChange.CreateBranch("dev", 5, TimeSpan.FromDays(7), 2, TimeSpan.FromHours(6)).ToString());
        Assert.Equal("CREATE BRANCH IF NOT EXISTS dev", IcebergChange.CreateBranch("dev", ifNotExists: true).ToString());
        Assert.Equal("CREATE TAG v1 RETAIN 30 DAYS", IcebergChange.CreateTag("v1", maxRefAge: TimeSpan.FromDays(30)).ToString());
        Assert.Equal("CREATE OR REPLACE BRANCH dev AS OF VERSION 5", IcebergChange.ReplaceBranch("dev", 5, orCreate: true).ToString());
        Assert.Equal("REPLACE TAG v1 RETAIN 90 MINUTES", IcebergChange.ReplaceTag("v1", maxRefAge: TimeSpan.FromMinutes(90)).ToString());
        Assert.Equal("DROP BRANCH IF EXISTS dev", IcebergChange.DropBranch("dev", ifExists: true).ToString());
        Assert.Equal("DROP TAG v1", IcebergChange.DropTag("v1").ToString());
        Assert.Equal("CALL fast_forward('main', 'dev')", IcebergChange.FastForward("main", "dev").ToString());
        Assert.Equal("CALL rollback_to_snapshot(5)", IcebergChange.RollbackTo(5).ToString());
        Assert.Equal("CALL rollback_to_timestamp(TIMESTAMP '2026-12-02 01:02:03.004')",
            IcebergChange.RollbackTo(new DateTimeOffset(2026, 12, 2, 10, 2, 3, 4, TimeSpan.FromHours(9))).ToString());
        Assert.Equal("CALL set_current_snapshot(ref => 'dev')", IcebergChange.SetCurrentSnapshot("dev").ToString());
    }

    [Fact]
    public void Rollbacks_change_the_current_snapshot_and_the_history_tells_what_was_current()
    {
        using var dir = new TempDirectory("iceberg-refs-");
        var (table, first, second) = TwoSnapshots(dir);
        Iceberg.RollbackTo(table, first);
        Assert.Equal([1L, 2L], Ids(table));
        Assert.Equal(first, Metadata(table).CurrentSnapshotId);
        using (DataFrame history = Iceberg.History(table))
        {
            Assert.Equal(["made_current_at", "snapshot_id", "parent_id", "is_current_ancestor"], history.Columns);
            string[] rows = Lines(history);
            Assert.Equal(3, rows.Length);
            Assert.EndsWith($$""","snapshot_id":{{first}},"parent_id":null,"is_current_ancestor":true}""", rows[0]);
            Assert.EndsWith($$""","snapshot_id":{{second}},"parent_id":{{first}},"is_current_ancestor":false}""", rows[1]);
            Assert.EndsWith($$""","snapshot_id":{{first}},"parent_id":null,"is_current_ancestor":true}""", rows[2]);
        }
        // Back to the snapshot the rollback left: not an ancestor, so set, not rolled back to.
        Assert.Contains($"snapshot {second} is not an ancestor of the current snapshot", Assert.Throws<IcebergException>(() => Iceberg.RollbackTo(table, second)).Message);
        Iceberg.SetCurrentSnapshot(table, second);
        Assert.Equal([1L, 2L, 3L], Ids(table));
        // To a time: the newest ancestor made before it.
        DateTimeOffset secondMade = DateTimeOffset.FromUnixTimeMilliseconds(Metadata(table).FindSnapshot(second)!.TimestampMs);
        Iceberg.RollbackTo(table, secondMade);
        Assert.Equal(first, Metadata(table).CurrentSnapshotId);
        // To a ref's snapshot, and main fast-forwarded to a branch ahead of it.
        Iceberg.CreateBranch(table, "ahead", second);
        Iceberg.FastForward(table, "main", "ahead");
        Assert.Equal(second, Metadata(table).CurrentSnapshotId);
        Iceberg.CreateTag(table, "v1", first);
        Iceberg.SetCurrentSnapshot(table, "v1");
        Assert.Equal(first, Metadata(table).CurrentSnapshotId);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_branch_of_a_table_without_a_snapshot_starts_at_an_empty_one(bool async)
    {
        using var dir = new TempDirectory("iceberg-refs-");
        string table = Path.Combine(dir.Path, "t");
        Iceberg.CreateTable(table, PolarsSchema.From<Row>());
        Assert.Contains("it has no current snapshot for the tag 'v1' to name", Assert.Throws<IcebergException>(() => Iceberg.CreateTag(table, "v1")).Message);
        if (async) await Iceberg.CreateBranchAsync(table, "b");
        else Iceberg.CreateBranch(table, "b");

        TableMetadata m = Metadata(table);
        Assert.Null(m.CurrentSnapshotId);
        Assert.Equal(["b"], m.Refs.Keys);
        Snapshot empty = Assert.Single(m.Snapshots);
        Assert.Equal((m.Refs["b"].SnapshotId, (long?)null, 1L, "0"), (empty.SnapshotId, empty.ParentSnapshotId, empty.SequenceNumber, empty.Summary["total-records"]));
        Assert.True(File.Exists(empty.ManifestList!.Replace("file:", "")));
        using (DataFrame read = DataFrame.ReadIceberg(table, reference: "b"))
        {
            Assert.Equal(0, read.Height);
            Assert.Equal(["id", "part"], read.Columns);
        }
        using (DataFrame main = DataFrame.ReadIceberg(table)) Assert.Equal(0, main.Height);
        // A second branch made at the same time names its own empty snapshot, as Java's library makes one per branch.
        Iceberg.CreateBranch(table, "c");
        Assert.Equal(2, Metadata(table).Snapshots.Count);
        // Made again only when missing: nothing written.
        int files = Directory.GetFiles(Path.Combine(table, "metadata")).Length;
        Iceberg.CreateBranch(table, "b", ifNotExists: true);
        Assert.Equal(files, Directory.GetFiles(Path.Combine(table, "metadata")).Length);
        // Not needed by a change that commits otherwise (the branch there, a tag of the empty snapshot made): no manifest list left.
        int lists = Directory.GetFiles(Path.Combine(table, "metadata"), "*.avro").Length;
        Iceberg.AlterTable(table, [IcebergChange.CreateBranch("b", ifNotExists: true), IcebergChange.CreateTag("v1", empty.SnapshotId)]);
        Assert.Equal(lists, Directory.GetFiles(Path.Combine(table, "metadata"), "*.avro").Length);
        Assert.True(Metadata(table).Refs["v1"].IsTag);

        // A table of branches but no main: a delete finds nothing, expiry keeps the branches' snapshots, a write makes main.
        Iceberg.Delete(table, Col("id") == 1);
        Iceberg.ExpireSnapshots(table, olderThan: TimeSpan.Zero, retainLast: 1);
        Assert.Equal(2, Metadata(table).Snapshots.Count);
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a")])) rows.WriteIceberg(table);
        m = Metadata(table);
        Assert.Equal(["b", "c", "main", "v1"], m.Refs.Keys.Order(StringComparer.Ordinal));
        Assert.Null(m.CurrentSnapshot!.ParentSnapshotId);
        Assert.Equal([1L], Ids(table));
        Assert.Empty(Ids(table, "b"));
    }

    [Fact]
    public void Refused_changes_commit_nothing_and_bad_arguments_are_refused_before()
    {
        using var dir = new TempDirectory("iceberg-refs-");
        var (table, first, _) = TwoSnapshots(dir);
        Iceberg.CreateTag(table, "v1", first);
        int files = Versions(table);
        foreach (IcebergChange[] refused in (IcebergChange[][])[
            [IcebergChange.CreateBranch("v1")], [IcebergChange.DropBranch("main")], [IcebergChange.DropBranch("v1")], [IcebergChange.DropTag("nope")],
            [IcebergChange.CreateBranch("x"), IcebergChange.ReplaceBranch("nope")], [IcebergChange.FastForward("main", "nope")], [IcebergChange.RollbackTo(12345)],
            [IcebergChange.SetRetention("v1", minSnapshotsToKeep: 2)], [IcebergChange.RenameBranch("main", "m")]])
            Assert.StartsWith($"The table at {table} was not changed: ", Assert.Throws<IcebergException>(() => Iceberg.AlterTable(table, refused)).Message);
        Assert.Equal(files, Versions(table));
        Iceberg.DropTag(table, "nope", ifExists: true); // nothing to change: no commit
        Assert.Equal(files, Versions(table));

        Assert.Throws<ArgumentOutOfRangeException>(() => IcebergChange.CreateBranch("b", minSnapshotsToKeep: 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => IcebergChange.CreateBranch("b", maxSnapshotAge: TimeSpan.Zero));
        Assert.Throws<ArgumentOutOfRangeException>(() => IcebergChange.CreateTag("t", maxRefAge: TimeSpan.FromMilliseconds(-1)));
        Assert.Throws<ArgumentException>(() => IcebergChange.SetRetention("b"));
        Assert.Throws<ArgumentException>(() => IcebergChange.CreateBranch(" "));
        Assert.Throws<ArgumentException>(() => IcebergChange.RenameBranch("b", ""));
    }

    [Fact]
    public void A_dropped_branch_leaves_its_snapshots_to_expiry_and_a_kept_one_keeps_them()
    {
        using var dir = new TempDirectory("iceberg-refs-");
        var (table, first, second) = TwoSnapshots(dir);
        Iceberg.CreateTag(table, "v1", first);
        Iceberg.ExpireSnapshots(table, olderThan: TimeSpan.Zero, retainLast: 1);
        long[] both = [first, second];
        Assert.Equal(both.Order(), Metadata(table).Snapshots.Select(static s => s.SnapshotId).Order());
        Iceberg.DropTag(table, "v1");
        Iceberg.ExpireSnapshots(table, olderThan: TimeSpan.Zero, retainLast: 1);
        Assert.Equal([second], Metadata(table).Snapshots.Select(static s => s.SnapshotId));
    }
}
