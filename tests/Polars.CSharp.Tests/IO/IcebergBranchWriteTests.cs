using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Iceberg;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;

namespace Polars.CSharp.Tests;

/// <summary>
/// Writes, deletes, updates and merges to a branch of an Iceberg table at a path through the public API: each snapshot
/// made on the branch's and committed to it, main (the table's current snapshot, its log) left as it is; a branch
/// behind the current schema read and written by the current one (as Spark reads a branch); refusals; a commit another
/// writer beat made again on the branch as it is then. (Against Spark: the integration tests.)
/// </summary>
public class IcebergBranchWriteTests
{
    private sealed record Row(long id, string part);

    private sealed record WithQ(long id, string part, int? q);

    private sealed record Wider(long id, string part, string extra);

    private static TableMetadata Metadata(string table) => MetadataFiles.Load(new LocalFileSystem(table)).Metadata;

    private static string[] Rows(string table, string reference = null)
    {
        using DataFrame read = DataFrame.ReadIceberg(table, reference: reference);
        using DataFrame sorted = read.Sort(Col("id"));
        string lines = System.Text.Encoding.UTF8.GetString(sorted.WriteJsonMemory(JsonFormat.JsonLines));
        return lines.Split('\n', StringSplitOptions.RemoveEmptyEntries);
    }

    private static int DataFiles(string table) => Directory.GetFiles(Path.Combine(table, "data"), "*", SearchOption.AllDirectories).Length;

    /// <summary>A table of rows 1 (a) and 2 (b), and a branch dev at its snapshot.</summary>
    private static string Table(TempDirectory dir, Dictionary<string, string> properties = null)
    {
        string table = Path.Combine(dir.Path, "t");
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a"), new(2, "b")])) rows.WriteIceberg(table, partitionBy: [IcebergPartitionField.Identity("part")], properties: properties);
        Iceberg.CreateBranch(table, "dev");
        return table;
    }

    [Theory]
    [InlineData("copy-on-write", false)]
    [InlineData("merge-on-read", true)]
    public async Task Every_change_to_a_branch_goes_to_it_alone(string mode, bool async)
    {
        using var dir = new TempDirectory("iceberg-branch-write-");
        string table = Table(dir, new() { ["write.delete.mode"] = mode, ["write.update.mode"] = mode, ["write.merge.mode"] = mode });
        TableMetadata before = Metadata(table);
        using DataFrame three = DataFrame.From<Row>([new(3, "a")]);
        using DataFrame source = DataFrame.From<Row>([new(3, "c"), new(4, "d")]);
        if (async)
        {
            await three.WriteIcebergAsync(table, branch: "dev");
            await Iceberg.DeleteAsync(table, Col("id") == 1, branch: "dev");
            await Iceberg.UpdateAsync(table, Col("id") == 2, new Dictionary<string, Expr> { ["part"] = Lit("z") }, branch: "dev");
            await source.MergeIceberg(table, ["id"], branch: "dev").WhenMatchedUpdate().WhenNotMatchedInsert().ExecuteAsync();
        }
        else
        {
            three.WriteIceberg(table, branch: "dev");
            Iceberg.Delete(table, Col("id") == 1, branch: "dev");
            Iceberg.Update(table, Col("id") == 2, new Dictionary<string, Expr> { ["part"] = Lit("z") }, branch: "dev");
            source.MergeIceberg(table, ["id"], branch: "dev").WhenMatchedUpdate().WhenNotMatchedInsert().Execute();
        }

        Assert.Equal(["""{"id":2,"part":"z"}""", """{"id":3,"part":"c"}""", """{"id":4,"part":"d"}"""], Rows(table, "dev"));
        // Main as it was: its snapshot, the snapshot log; the table's sequence numbers went on.
        Assert.Equal(["""{"id":1,"part":"a"}""", """{"id":2,"part":"b"}"""], Rows(table));
        TableMetadata m = Metadata(table);
        Assert.Equal(before.CurrentSnapshotId, m.CurrentSnapshotId);
        Assert.Equal(before.SnapshotLog, m.SnapshotLog);
        Assert.Equal(before.LastSequenceNumber + 4, m.LastSequenceNumber);
        // dev's line of snapshots: each on the one before, back to main's.
        List<long> line = [];
        for (Snapshot s = m.FindSnapshot(m.Refs["dev"].SnapshotId); s is not null; s = s.ParentSnapshotId is long p ? m.FindSnapshot(p) : null) line.Add(s.SequenceNumber);
        Assert.Equal([5L, 4, 3, 2, 1], line);
        Assert.Equal(["append", "overwrite"], m.Snapshots.Where(static s => s.SequenceNumber is 2 or 5).Select(static s => s.Operation));
    }

    [Fact]
    public void Overwrites_replace_the_branchs_rows()
    {
        using var dir = new TempDirectory("iceberg-branch-write-");
        string table = Table(dir);
        using (DataFrame rows = DataFrame.From<Row>([new(5, "a")])) rows.WriteIceberg(table, IcebergSaveMode.OverwritePartitions, branch: "dev");
        Assert.Equal(["""{"id":2,"part":"b"}""", """{"id":5,"part":"a"}"""], Rows(table, "dev"));
        using (DataFrame rows = DataFrame.From<Row>([new(6, "b")])) rows.WriteIceberg(table, IcebergSaveMode.Overwrite, overwriteWhere: Col("part") == "b", branch: "dev");
        Assert.Equal(["""{"id":5,"part":"a"}""", """{"id":6,"part":"b"}"""], Rows(table, "dev"));
        using (DataFrame rows = DataFrame.From<Row>([new(7, "c")])) rows.WriteIceberg(table, IcebergSaveMode.Overwrite, branch: "dev");
        Assert.Equal(["""{"id":7,"part":"c"}"""], Rows(table, "dev"));
        Assert.Equal(["""{"id":1,"part":"a"}""", """{"id":2,"part":"b"}"""], Rows(table));
    }

    [Fact]
    public void A_branch_behind_the_current_schema_is_read_and_written_by_it()
    {
        using var dir = new TempDirectory("iceberg-branch-write-");
        string table = Table(dir);
        Iceberg.AddColumns(table, [new("q", DataType.Int32)]);
        using (DataFrame rows = DataFrame.From<WithQ>([new(3, "c", 7)])) rows.WriteIceberg(table, branch: "dev");
        Iceberg.Update(table, Col("id") == 1, new Dictionary<string, Expr> { ["q"] = Lit(5) }, branch: "dev");
        Assert.Equal(["""{"id":1,"part":"a","q":5}""", """{"id":2,"part":"b","q":null}""", """{"id":3,"part":"c","q":7}"""], Rows(table, "dev"));
        TableMetadata m = Metadata(table);
        Assert.Equal(m.CurrentSchemaId, m.FindSnapshot(m.Refs["dev"].SnapshotId)!.SchemaId);
        // A write that evolves the schema on a branch: the schema is the table's, the rows the branch's.
        using (DataFrame wider = DataFrame.From<Wider>([new(4, "d", "x")])) wider.WriteIceberg(table, canEvolve: true, branch: "dev");
        Assert.Equal(["id", "part", "q", "extra"], Metadata(table).CurrentSchema.Fields.Select(static f => f.Name));
        Assert.Equal(["""{"id":1,"part":"a","q":null,"extra":null}""", """{"id":2,"part":"b","q":null,"extra":null}"""], Rows(table));
    }

    [Fact]
    public void A_write_to_a_ref_that_is_no_branch_is_refused_before_its_rows_are_written()
    {
        using var dir = new TempDirectory("iceberg-branch-write-");
        string table = Table(dir);
        Iceberg.CreateTag(table, "v1");
        int files = DataFiles(table);
        using DataFrame rows = DataFrame.From<Row>([new(9, "a")]);
        Assert.Contains("has no branch 'nope' to write to", Assert.Throws<IcebergException>(() => rows.WriteIceberg(table, branch: "nope")).Message);
        Assert.Contains("'v1' is a tag of the table", Assert.Throws<IcebergException>(() => rows.WriteIceberg(table, branch: "v1")).Message);
        // Refused before the rows are looked at: rows the table would refuse for their columns are refused for the branch.
        using (DataFrame wider = DataFrame.From<Wider>([new(9, "a", "x")]))
            Assert.Contains("has no branch 'nope' to write to", Assert.Throws<IcebergException>(() => wider.WriteIceberg(table, branch: "nope")).Message);
        Assert.Contains("has no branch 'nope'", Assert.Throws<IcebergException>(() => Iceberg.Delete(table, Col("id") == 1, branch: "nope")).Message);
        Assert.Contains("has no branch 'nope'", Assert.Throws<IcebergException>(() => Iceberg.Update(table, null, new Dictionary<string, Expr> { ["part"] = Lit("x") }, branch: "nope")).Message);
        Assert.Contains("'v1' is a tag", Assert.Throws<IcebergException>(() => rows.MergeIceberg(table, ["id"], branch: "v1").WhenNotMatchedInsert().Execute()).Message);
        Assert.Throws<ArgumentException>(() => rows.WriteIceberg(table, branch: " "));
        Assert.Equal(files, DataFiles(table));
        // A table is made on main: a write that would make one is refused with a branch, and makes nothing.
        string none = Path.Combine(dir.Path, "none");
        Assert.Contains("a table is made on its main branch", Assert.Throws<IcebergException>(() => rows.WriteIceberg(none, branch: "dev")).Message);
        Assert.False(Directory.Exists(none));
    }

    /// <summary>A path table as a target whose first commit another writer beats with <paramref name="meanwhile"/>.</summary>
    private sealed class Racing(IcebergTableFiles t, PathTable table, Action meanwhile) : ICommitTarget
    {
        private readonly PathTarget _inner = new(t.Store, table, t.Root);
        private bool _raced;

        /// <summary>How often the table was read again: once for a lost commit made again, once more for a change planned again (a conflict).</summary>
        public int Refreshes { get; private set; }

        public string Name => _inner.Name;

        public TableMetadata Metadata => _inner.Metadata;

        public ValueTask<bool> TryCommitAsync(TableChange change, bool async)
        {
            if (!_raced)
            {
                _raced = true;
                meanwhile();
            }
            return _inner.TryCommitAsync(change, async);
        }

        public ValueTask RefreshAsync(bool async, CancellationToken cancellationToken)
        {
            Refreshes++;
            return _inner.RefreshAsync(async, cancellationToken);
        }

        public void Dispose() => _inner.Dispose();
    }

    /// <summary>
    /// Deletes the rows of dev that <paramref name="predicate"/> matches, its first commit beaten by <paramref name="meanwhile"/>;
    /// how often the table was read again.
    /// </summary>
    private static async Task<int> RacedDeleteAsync(string table, Expr predicate, Action meanwhile)
    {
        using IcebergTableFiles t = Kaminari.Sazanami.Concurrency.DualMode.Sync(IcebergKernelWrite.OpenAsync(table, null, async: false, default));
        using PathTable loaded = PathTables.Load(t.Store, t.Root)!;
        using var target = new Racing(t, loaded, meanwhile);
        using Expr owned = predicate;
        await IcebergRowLevel.DeleteAsync(t, target, owned.CloneHandle(), async: true, default, "dev");
        return target.Refreshes;
    }

    [Theory]
    [InlineData("copy-on-write")]
    [InlineData("merge-on-read")]
    public async Task A_commit_to_a_branch_another_writer_beat_is_made_again_on_the_branch(string mode)
    {
        using var dir = new TempDirectory("iceberg-branch-write-");
        string table = Table(dir, new() { ["write.delete.mode"] = mode });
        using (DataFrame own = DataFrame.From<Row>([new(4, "a")])) own.WriteIceberg(table, branch: "dev");
        // main moved meanwhile: no conflict with dev's change (dev's own earlier rows are not another writer's), the commit
        // made again on dev as it is without planning the change again (the table read again once, main's row not seen).
        Assert.Equal(1, await RacedDeleteAsync(table, Col("part") == "a", () =>
        {
            using DataFrame rows = DataFrame.From<Row>([new(10, "a")]);
            rows.WriteIceberg(table);
        }));
        Assert.Equal(["""{"id":2,"part":"b"}"""], Rows(table, "dev"));
        Assert.Equal(["""{"id":1,"part":"a"}""", """{"id":2,"part":"b"}""", """{"id":10,"part":"a"}"""], Rows(table));

        // dev moved meanwhile by a row the delete matches: a conflict (serializable), made again on dev's new snapshot.
        TableMetadata m = Metadata(table);
        long head = m.Refs["dev"].SnapshotId;
        // A conflict: the change planned again (the table read once more).
        Assert.Equal(2, await RacedDeleteAsync(table, Col("part") == "b", () =>
        {
            using DataFrame rows = DataFrame.From<Row>([new(11, "b")]);
            rows.WriteIceberg(table, branch: "dev");
        }));
        Assert.Empty(Rows(table, "dev"));
        m = Metadata(table);
        Snapshot deleted = m.FindSnapshot(m.Refs["dev"].SnapshotId)!;
        Snapshot raced = m.FindSnapshot(deleted.ParentSnapshotId!.Value)!;
        Assert.Equal(head, raced.ParentSnapshotId);

        // dev pointed at a snapshot that does not descend from the one the delete read: made again on it.
        using (DataFrame rows = DataFrame.From<Row>([new(12, "b")])) rows.WriteIceberg(table, branch: "dev");
        long first = m.Snapshots.MinBy(static s => s.SequenceNumber)!.SnapshotId;
        await RacedDeleteAsync(table, Col("part") == "b", () => Iceberg.ReplaceBranch(table, "dev", first));
        Assert.Equal(["""{"id":1,"part":"a"}"""], Rows(table, "dev"));
        m = Metadata(table);
        Assert.Equal(first, m.FindSnapshot(m.Refs["dev"].SnapshotId)!.ParentSnapshotId);
    }

    [Fact]
    public async Task A_branch_moved_to_a_snapshot_off_its_line_is_a_conflict_whatever_the_isolation()
    {
        using var dir = new TempDirectory("iceberg-branch-write-");
        string table = Table(dir, new() { ["write.delete.isolation-level"] = "snapshot" });
        long first = Metadata(table).CurrentSnapshotId!.Value;
        using (DataFrame own = DataFrame.From<Row>([new(3, "a")])) own.WriteIceberg(table, branch: "dev");
        // dev pointed back at main's snapshot meanwhile: what changed is not known, so the delete is planned again on it.
        Assert.Equal(2, await RacedDeleteAsync(table, Col("part") == "b", () => Iceberg.ReplaceBranch(table, "dev", first)));
        Assert.Equal(["""{"id":1,"part":"a"}"""], Rows(table, "dev"));
        TableMetadata m = Metadata(table);
        Assert.Equal(first, m.FindSnapshot(m.Refs["dev"].SnapshotId)!.ParentSnapshotId);
    }

    [Fact]
    public void Rows_deleted_by_position_and_rows_merged_in_alone_go_to_the_branch()
    {
        using var dir = new TempDirectory("iceberg-branch-write-");
        string table = Path.Combine(dir.Path, "t");
        // One data file of two rows: a merge-on-read delete of one writes a position delete file (a row delta).
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a"), new(3, "a")]))
            rows.WriteIceberg(table, properties: new Dictionary<string, string> { ["write.delete.mode"] = "merge-on-read" });
        Iceberg.CreateBranch(table, "dev");
        Iceberg.Delete(table, Col("id") == 1, branch: "dev");
        TableMetadata m = Metadata(table);
        Assert.Equal("1", m.FindSnapshot(m.Refs["dev"].SnapshotId)!.Summary["added-position-deletes"]);
        // A merge that matches nothing appends its rows.
        using (DataFrame source = DataFrame.From<Row>([new(7, "c")])) source.MergeIceberg(table, ["id"], branch: "dev").WhenMatchedUpdate().WhenNotMatchedInsert().Execute();
        Assert.Equal("append", Metadata(table).FindSnapshot(Metadata(table).Refs["dev"].SnapshotId)!.Operation);
        Assert.Equal(["""{"id":3,"part":"a"}""", """{"id":7,"part":"c"}"""], Rows(table, "dev"));
        Assert.Equal(["""{"id":1,"part":"a"}""", """{"id":3,"part":"a"}"""], Rows(table));
    }

    [Fact]
    public async Task A_delete_that_writes_a_file_again_checks_what_others_committed_since_the_branchs_snapshot()
    {
        using var dir = new TempDirectory("iceberg-branch-write-");
        string table = Path.Combine(dir.Path, "t");
        // One data file of two rows: deleting one writes the file again (copy-on-write, an overwrite).
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a"), new(3, "a")])) rows.WriteIceberg(table, partitionBy: [IcebergPartitionField.Identity("part")]);
        Iceberg.CreateBranch(table, "dev");
        // dev's own rows, which a delete of id 1 may meet by their metrics (ids 0 to 2): dev's, not another writer's.
        using (DataFrame own = DataFrame.From<Row>([new(0, "a"), new(2, "a")])) own.WriteIceberg(table, branch: "dev");
        Assert.Equal(1, await RacedDeleteAsync(table, Col("id") == 1, () =>
        {
            using DataFrame rows = DataFrame.From<Row>([new(10, "a")]);
            rows.WriteIceberg(table);
        }));
        Assert.Equal(["""{"id":0,"part":"a"}""", """{"id":2,"part":"a"}""", """{"id":3,"part":"a"}"""], Rows(table, "dev"));
        TableMetadata m = Metadata(table);
        Assert.Equal("overwrite", m.FindSnapshot(m.Refs["dev"].SnapshotId)!.Operation);
    }
}
