using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Iceberg;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;

namespace Polars.CSharp.Tests;

/// <summary>
/// Write-audit-publish and cherry-picks on an Iceberg table at a path through the public API, by the rules Spark 4.1 +
/// Iceberg 1.12 showed (P0 probes, 2026-12-04): writes staged under an id (no ref moved, <c>wap.id</c> in the summary),
/// published by a fast-forward (no new snapshot) or as a new snapshot (<c>source-snapshot-id</c>, <c>published-wap-id</c>),
/// and every refusal. (Against Spark: the integration tests.)
/// </summary>
public class IcebergWapTests
{
    private sealed record Row(long id, string part);

    private static TableMetadata Metadata(string table) => MetadataFiles.Load(new LocalFileSystem(table)).Metadata;

    private static string[] Rows(string table, long? snapshotId = null)
    {
        using DataFrame read = DataFrame.ReadIceberg(table, snapshotId: snapshotId);
        using DataFrame sorted = read.Sort(Col("id"));
        string lines = System.Text.Encoding.UTF8.GetString(sorted.WriteJsonMemory(JsonFormat.JsonLines));
        return lines.Split('\n', StringSplitOptions.RemoveEmptyEntries);
    }

    private static string Json(long id, string part) => $$"""{"id":{{id}},"part":"{{part}}"}""";

    /// <summary>The snapshot staged under <paramref name="wapId"/>.</summary>
    private static Snapshot Staged(TableMetadata m, string wapId) => m.Snapshots.Single(s => s.Summary.GetValueOrDefault("wap.id") == wapId);

    /// <summary>A table of rows 1 (a) and 2 (b), partitioned by part.</summary>
    private static string Table(TempDirectory dir, Dictionary<string, string> properties = null)
    {
        string table = Path.Combine(dir.Path, "t");
        using DataFrame rows = DataFrame.From<Row>([new(1, "a"), new(2, "b")]);
        rows.WriteIceberg(table, partitionBy: [IcebergPartitionField.Identity("part")], properties: properties);
        return table;
    }

    private static void Append(string table, long id, string part, string wapId = null, string branch = null)
    {
        using DataFrame rows = DataFrame.From<Row>([new(id, part)]);
        rows.WriteIceberg(table, branch: branch, wapId: wapId);
    }

    [Theory]
    [InlineData("copy-on-write", false)]
    [InlineData("merge-on-read", true)]
    public async Task Every_staged_change_leaves_main_as_it_was(string mode, bool async)
    {
        using var dir = new TempDirectory("iceberg-wap-");
        string table = Table(dir, new() { ["write.delete.mode"] = mode, ["write.update.mode"] = mode, ["write.merge.mode"] = mode });
        TableMetadata before = Metadata(table);
        long head = before.CurrentSnapshotId!.Value;
        using DataFrame three = DataFrame.From<Row>([new(3, "a")]);
        using DataFrame source = DataFrame.From<Row>([new(3, "c"), new(4, "d")]);
        using DataFrame five = DataFrame.From<Row>([new(5, "a")]);
        if (async)
        {
            await three.WriteIcebergAsync(table, wapId: "append");
            await Iceberg.DeleteAsync(table, Col("id") == 1, wapId: "delete");
            await Iceberg.UpdateAsync(table, Col("id") == 2, new Dictionary<string, Expr> { ["part"] = Lit("z") }, wapId: "update");
            await source.MergeIceberg(table, ["id"], wapId: "merge").WhenMatchedUpdate().WhenNotMatchedInsert().ExecuteAsync();
            await Iceberg.DeleteAsync(table, Col("part") == "b", wapId: "files");
            await five.WriteIcebergAsync(table, IcebergSaveMode.OverwritePartitions, wapId: "partitions");
        }
        else
        {
            three.WriteIceberg(table, wapId: "append");
            Iceberg.Delete(table, Col("id") == 1, wapId: "delete");
            Iceberg.Update(table, Col("id") == 2, new Dictionary<string, Expr> { ["part"] = Lit("z") }, wapId: "update");
            source.MergeIceberg(table, ["id"], wapId: "merge").WhenMatchedUpdate().WhenNotMatchedInsert().Execute();
            // Whole files deleted by the metadata alone: staged too (Spark commits such a delete to main).
            Iceberg.Delete(table, Col("part") == "b", wapId: "files");
            five.WriteIceberg(table, IcebergSaveMode.OverwritePartitions, wapId: "partitions");
        }

        // Main as it was: its snapshot, refs, log and rows; the table's sequence numbers went on.
        TableMetadata m = Metadata(table);
        Assert.Equal(head, m.CurrentSnapshotId);
        Assert.Equal(before.SnapshotLog, m.SnapshotLog);
        Assert.Equal(["main"], m.Refs.Keys);
        Assert.Equal(head, m.Refs["main"].SnapshotId);
        Assert.Equal(before.LastSequenceNumber + 6, m.LastSequenceNumber);
        Assert.Equal([Json(1, "a"), Json(2, "b")], Rows(table));
        // Each staged on main's snapshot, its id in its summary, read by its id.
        (string Id, string Operation, string[] Rows)[] expected =
        [
            ("append", "append", [Json(1, "a"), Json(2, "b"), Json(3, "a")]),
            ("delete", "delete", [Json(2, "b")]),
            ("update", "overwrite", [Json(1, "a"), Json(2, "z")]),
            ("merge", "append", [Json(1, "a"), Json(2, "b"), Json(3, "c"), Json(4, "d")]),
            ("files", "delete", [Json(1, "a")]),
            ("partitions", "overwrite", [Json(2, "b"), Json(5, "a")]),
        ];
        foreach ((string id, string operation, string[] rows) in expected)
        {
            Snapshot s = Staged(m, id);
            Assert.Equal(head, s.ParentSnapshotId);
            Assert.Equal(operation, s.Operation);
            Assert.Equal(rows, Rows(table, s.SnapshotId));
        }
        Assert.Equal("true", Staged(m, "partitions").Summary["replace-partitions"]);
    }

    [Fact]
    public void A_staged_snapshot_on_mains_snapshot_is_published_by_a_fast_forward()
    {
        using var dir = new TempDirectory("iceberg-wap-");
        string table = Table(dir);
        Append(table, 3, "a", wapId: "w1");
        TableMetadata m = Metadata(table);
        Snapshot staged = Staged(m, "w1");
        // As Java writes it: the operation, then the id.
        Assert.Contains("""{"operation":"append","wap.id":"w1",""", File.ReadAllText(Path.Combine(table, PathTables.MetadataPath(m.MetadataLog.Count + 1))));

        Iceberg.PublishChanges(table, "w1");
        TableMetadata after = Metadata(table);
        // No snapshot made: main moved to the staged one (its wap.id kept), with an entry in the snapshot log.
        Assert.Equal(m.Snapshots.Count, after.Snapshots.Count);
        Assert.Equal(staged.SnapshotId, after.CurrentSnapshotId);
        Assert.Equal(staged.SnapshotId, after.SnapshotLog[^1].SnapshotId);
        Assert.Equal(m.LastSequenceNumber, after.LastSequenceNumber);
        Assert.Equal([Json(1, "a"), Json(2, "b"), Json(3, "a")], Rows(table));

        // Published already: by its id and as a cherry-pick (it is main's snapshot now).
        var again = Assert.Throws<IcebergException>(() => Iceberg.PublishChanges(table, "w1"));
        Assert.Contains("history of main already", again.Message);
        Assert.Throws<IcebergException>(() => Iceberg.CherryPick(table, staged.SnapshotId));
        // Staging under a published id is refused (W3): published by the fast-forward.
        var reused = Assert.Throws<IcebergException>(() => Append(table, 4, "a", wapId: "w1"));
        Assert.Contains("'w1' already (published)", reused.Message);
    }

    [Fact]
    public async Task A_staged_append_published_after_main_moved_is_a_new_snapshot()
    {
        using var dir = new TempDirectory("iceberg-wap-");
        string table = Table(dir);
        Append(table, 3, "a", wapId: "w2");
        Append(table, 4, "z", wapId: "w3");
        Append(table, 5, "b");
        TableMetadata m = Metadata(table);
        Snapshot staged = Staged(m, "w2");

        await Iceberg.PublishChangesAsync(table, "w2");
        TableMetadata after = Metadata(table);
        Snapshot published = after.CurrentSnapshot!;
        Assert.Equal(m.CurrentSnapshotId, published.ParentSnapshotId);
        Assert.Equal(m.LastSequenceNumber + 1, published.SequenceNumber);
        Assert.Equal("append", published.Operation);
        Assert.Equal(staged.SnapshotId.ToString(), published.Summary["source-snapshot-id"]);
        Assert.Equal("w2", published.Summary["published-wap-id"]);
        Assert.False(published.Summary.ContainsKey("wap.id"));
        Assert.Equal("1", published.Summary["added-data-files"]);
        Assert.Equal("4", published.Summary["total-records"]);
        Assert.Contains("""{"operation":"append","source-snapshot-id":""", File.ReadAllText(Path.Combine(table, PathTables.MetadataPath(after.MetadataLog.Count + 1))));
        Assert.Equal([Json(1, "a"), Json(2, "b"), Json(3, "a"), Json(5, "b")], Rows(table));

        // Published already: by its wap id, or the staged snapshot cherry-picked again.
        Assert.Contains("published already", Assert.Throws<IcebergException>(() => Iceberg.PublishChanges(table, "w2")).Message);
        Assert.Contains("published already", Assert.Throws<IcebergException>(() => Iceberg.CherryPick(table, staged.SnapshotId)).Message);

        // The other staged one goes on top (a different partition).
        Iceberg.PublishChanges(table, "w3");
        Assert.Equal([Json(1, "a"), Json(2, "b"), Json(3, "a"), Json(4, "z"), Json(5, "b")], Rows(table));
    }

    [Theory]
    [InlineData("copy-on-write")]
    [InlineData("merge-on-read")]
    public void A_staged_row_level_change_is_published_only_while_main_is_at_its_parent(string mode)
    {
        using var dir = new TempDirectory("iceberg-wap-");
        string table = Path.Combine(dir.Path, "t");
        // One data file of three rows: deleting one writes it again (copy-on-write) or a position delete (merge-on-read).
        using (DataFrame rows = DataFrame.From<Row>([new(1, "x"), new(2, "x"), new(3, "x")]))
            rows.WriteIceberg(table, properties: new Dictionary<string, string> { ["write.delete.mode"] = mode });
        Iceberg.Delete(table, Col("id") == 1, wapId: "d1");
        Iceberg.Delete(table, Col("id") == 2, wapId: "d2");
        Iceberg.PublishChanges(table, "d1");
        Assert.Equal([Json(2, "x"), Json(3, "x")], Rows(table));
        // d2 was made on the snapshot before d1: main has moved on, and a delete is not applied to a later snapshot.
        var refused = Assert.Throws<IcebergException>(() => Iceberg.PublishChanges(table, "d2"));
        Assert.Contains("cannot be cherry-picked: main has moved on", refused.Message);
        Assert.Contains($"({(mode == "copy-on-write" ? "overwrite" : "delete")})", refused.Message);
    }

    [Fact]
    public void A_staged_partition_overwrite_is_published_unless_main_added_files_to_its_partitions()
    {
        using var dir = new TempDirectory("iceberg-wap-");
        string table = Table(dir);
        using (DataFrame ten = DataFrame.From<Row>([new(10, "a")])) ten.WriteIceberg(table, IcebergSaveMode.OverwritePartitions, wapId: "ow1");
        using (DataFrame twenty = DataFrame.From<Row>([new(20, "b")])) twenty.WriteIceberg(table, IcebergSaveMode.OverwritePartitions, wapId: "ow2");
        Append(table, 3, "a");
        // ow1 replaces part a, which main added a file to since: publishing it would drop row 3.
        var refused = Assert.Throws<IcebergException>(() => Iceberg.PublishChanges(table, "ow1"));
        Assert.Contains("added files to since", refused.Message);
        // ow2 replaces part b, untouched since: its file added, the one it replaced removed.
        Iceberg.PublishChanges(table, "ow2");
        Snapshot published = Metadata(table).CurrentSnapshot!;
        Assert.Equal("overwrite", published.Operation);
        Assert.Equal("1", published.Summary["deleted-data-files"]);
        Assert.Equal("ow2", published.Summary["published-wap-id"]);
        Assert.False(published.Summary.ContainsKey("replace-partitions"));
        Assert.Equal([Json(1, "a"), Json(3, "a"), Json(20, "b")], Rows(table));
    }

    [Fact]
    public void Cherry_picks_of_other_branches_and_their_refusals()
    {
        using var dir = new TempDirectory("iceberg-wap-");
        string table = Table(dir);
        long first = Metadata(table).CurrentSnapshotId!.Value;
        Iceberg.CreateBranch(table, "dev");
        Append(table, 3, "c", branch: "dev");
        Append(table, 4, "a");
        TableMetadata m = Metadata(table);
        long dev = m.Refs["dev"].SnapshotId;

        Assert.Contains("history of main already", Assert.Throws<IcebergException>(() => Iceberg.CherryPick(table, first)).Message);
        Assert.Contains("keeps no snapshot 12345", Assert.Throws<IcebergException>(() => Iceberg.CherryPick(table, 12345)).Message);
        Iceberg.CherryPick(table, dev);
        Snapshot picked = Metadata(table).CurrentSnapshot!;
        Assert.Equal(dev.ToString(), picked.Summary["source-snapshot-id"]);
        Assert.False(picked.Summary.ContainsKey("published-wap-id"));
        Assert.Equal([Json(1, "a"), Json(2, "b"), Json(3, "c"), Json(4, "a")], Rows(table));
        var twice = Assert.Throws<IcebergException>(() => Iceberg.CherryPick(table, dev));
        Assert.Contains($"cherry-picked into main already: main's snapshot {picked.SnapshotId}", twice.Message);

        // A delete on dev, off main's line: not applied to main.
        Iceberg.Delete(table, Col("id") == 1, branch: "dev");
        long delete = Metadata(table).Refs["dev"].SnapshotId;
        Assert.Contains("only an append or a dynamic partition overwrite", Assert.Throws<IcebergException>(() => Iceberg.CherryPick(table, delete)).Message);
    }

    [Fact]
    public void Write_audit_publish_ids_are_checked()
    {
        using var dir = new TempDirectory("iceberg-wap-");
        string table = Table(dir);
        Assert.Throws<ArgumentException>(() => Append(table, 3, "a", wapId: " "));
        Assert.Throws<ArgumentException>(() => Iceberg.PublishChanges(table, ""));
        Assert.Contains("No snapshot of the table", Assert.Throws<IcebergException>(() => Iceberg.PublishChanges(table, "nope")).Message);
        Append(table, 3, "a", wapId: "dup");
        var twice = Assert.Throws<IcebergException>(() => Append(table, 4, "a", wapId: "dup"));
        Assert.Contains("has the write-audit-publish id 'dup' already (staged)", twice.Message);
        // Refused before rows are written: no file left behind.
        Assert.Equal(3, Directory.GetFiles(Path.Combine(table, "data"), "*.parquet", SearchOption.AllDirectories).Length);
        Assert.Throws<IcebergException>(() => Iceberg.Delete(table, Col("id") == 1, wapId: "dup"));
    }

    [Fact]
    public void A_table_without_a_snapshot_gets_main_when_its_staged_snapshot_is_published()
    {
        using var dir = new TempDirectory("iceberg-wap-");
        // A table this write makes: staged, no main.
        string made = Path.Combine(dir.Path, "made");
        Append(made, 1, "a", wapId: "first");
        TableMetadata m = Metadata(made);
        Assert.Null(m.CurrentSnapshotId);
        Assert.Empty(m.Refs);
        Assert.Empty(m.SnapshotLog);
        Snapshot staged = Staged(m, "first");
        Assert.Null(staged.ParentSnapshotId);
        Assert.Empty(Rows(made));
        Iceberg.PublishChanges(made, "first");
        m = Metadata(made);
        Assert.Equal(staged.SnapshotId, m.CurrentSnapshotId);
        Assert.Equal(staged.SnapshotId, m.Refs["main"].SnapshotId);
        Assert.Equal([Json(1, "a")], Rows(made));

        // A table made empty first.
        string empty = Path.Combine(dir.Path, "empty");
        Iceberg.CreateTable(empty, PolarsSchema.From<Row>());
        Append(empty, 2, "b", wapId: "e");
        Assert.Null(Metadata(empty).CurrentSnapshotId);
        Iceberg.PublishChanges(empty, "e");
        Assert.Equal([Json(2, "b")], Rows(empty));
    }

    [Fact]
    public void A_write_to_a_branch_staged_is_made_on_the_branch_and_published_onto_main()
    {
        using var dir = new TempDirectory("iceberg-wap-");
        string table = Table(dir);
        Iceberg.CreateBranch(table, "dev");
        Append(table, 3, "a");
        TableMetadata before = Metadata(table);
        Append(table, 4, "c", wapId: "b1", branch: "dev");
        TableMetadata m = Metadata(table);
        Snapshot staged = Staged(m, "b1");
        // Made on dev's snapshot, dev not moved.
        Assert.Equal(before.Refs["dev"].SnapshotId, staged.ParentSnapshotId);
        Assert.Equal(before.Refs["dev"].SnapshotId, m.Refs["dev"].SnapshotId);
        Iceberg.PublishChanges(table, "b1");
        m = Metadata(table);
        Assert.Equal(before.CurrentSnapshotId, m.CurrentSnapshot!.ParentSnapshotId);
        Assert.Equal(before.Refs["dev"].SnapshotId, m.Refs["dev"].SnapshotId);
        Assert.Equal([Json(1, "a"), Json(2, "b"), Json(3, "a"), Json(4, "c")], Rows(table));
    }

    [Fact]
    public void Row_ids_stay_on_a_fast_forward_and_are_new_on_a_published_copy()
    {
        using var dir = new TempDirectory("iceberg-wap-");
        string table = Table(dir, new() { ["format-version"] = "3" });
        using (DataFrame rows = DataFrame.From<Row>([new(3, "a"), new(4, "a"), new(5, "a")])) rows.WriteIceberg(table, wapId: "v3a");
        Append(table, 6, "b");
        TableMetadata m = Metadata(table);
        Assert.Equal(2, Staged(m, "v3a").FirstRowId);
        Assert.Equal(5, m.CurrentSnapshot!.FirstRowId);
        Iceberg.PublishChanges(table, "v3a");
        m = Metadata(table);
        // Rows 3..5 get the ids from the table's next one on (6), and the new snapshot's sequence number.
        Assert.Equal(6, m.CurrentSnapshot!.FirstRowId);
        Assert.Equal(9, m.NextRowId);
        using DataFrame read = DataFrame.ReadIceberg(table, includeRowLineage: true);
        using DataFrame sorted = read.Sort(Col("id"));
        string lines = System.Text.Encoding.UTF8.GetString(sorted.Select(Col("id"), Col("_row_id"), Col("_last_updated_sequence_number")).WriteJsonMemory(JsonFormat.JsonLines));
        string[] lineage = lines.Split('\n', StringSplitOptions.RemoveEmptyEntries);
        Assert.Equal("""{"id":3,"_row_id":6,"_last_updated_sequence_number":4}""", lineage[2]);
        Assert.Equal("""{"id":5,"_row_id":8,"_last_updated_sequence_number":4}""", lineage[4]);
        Assert.Equal("""{"id":6,"_row_id":5,"_last_updated_sequence_number":3}""", lineage[5]);

        // A fast-forward keeps the staged snapshot's ids.
        using (DataFrame rows = DataFrame.From<Row>([new(7, "c")])) rows.WriteIceberg(table, wapId: "v3b");
        long staged = Staged(Metadata(table), "v3b").FirstRowId!.Value;
        Iceberg.PublishChanges(table, "v3b");
        Assert.Equal(staged, Metadata(table).CurrentSnapshot!.FirstRowId);
    }

    [Fact]
    public void A_published_file_keeps_the_partition_spec_it_was_written_by()
    {
        using var dir = new TempDirectory("iceberg-wap-");
        string table = Table(dir);
        Append(table, 3, "b", wapId: "l1");
        Iceberg.AlterTable(table, [IcebergChange.AddPartitionField(IcebergPartitionField.Bucket("id", 4))]);
        Append(table, 4, "a");
        Iceberg.PublishChanges(table, "l1");
        TableMetadata m = Metadata(table);
        Assert.Equal(1, m.DefaultSpecId);
        // The new snapshot's own manifest of the files added is of spec 0, the picked file's.
        var store = new LocalFileSystem(table);
        Snapshot published = m.CurrentSnapshot!;
        ManifestFile own = ManifestReader.ReadList(store, PathTables.Relative(published.ManifestList!, m.Location)!)
            .Single(f => f.AddedSnapshotId == published.SnapshotId && f.Content == ManifestContent.Data);
        Assert.Equal(0, own.SpecId);
        Assert.Equal([Json(1, "a"), Json(2, "b"), Json(3, "b"), Json(4, "a")], Rows(table));
    }

    [Fact]
    public void Expiry_removes_an_unpublished_staged_snapshot_and_keeps_a_published_copys_files()
    {
        using var dir = new TempDirectory("iceberg-wap-");
        string table = Table(dir);
        Append(table, 3, "a", wapId: "kept");
        Append(table, 4, "a", wapId: "gone");
        Append(table, 5, "b");
        Iceberg.PublishChanges(table, "kept");
        Thread.Sleep(5);
        Iceberg.ExpireSnapshots(table, olderThan: TimeSpan.Zero, retainLast: 1);
        TableMetadata m = Metadata(table);
        Assert.Single(m.Snapshots);
        Assert.Equal([Json(1, "a"), Json(2, "b"), Json(3, "a"), Json(5, "b")], Rows(table));
        // Four data files live; the unpublished one's gone with its snapshot.
        Assert.Equal(4, Directory.GetFiles(Path.Combine(table, "data"), "*.parquet", SearchOption.AllDirectories).Length);
        // The staged snapshot is gone, its published copy names the id: still used.
        Assert.Contains("'kept' already (published)", Assert.Throws<IcebergException>(() => Append(table, 6, "a", wapId: "kept")).Message);
    }

    [Fact]
    public async Task A_cherry_pick_another_writer_beat_checks_its_rules_again()
    {
        using var dir = new TempDirectory("iceberg-wap-");
        string table = Table(dir);
        Append(table, 3, "a", wapId: "w");
        Append(table, 4, "b");
        // Main moved meanwhile by another append: the copy made again on it.
        Assert.Equal(1, await RacedPublishAsync(table, "w", () => Append(table, 5, "c")));
        Assert.Equal([Json(1, "a"), Json(2, "b"), Json(3, "a"), Json(4, "b"), Json(5, "c")], Rows(table));

        // A partition overwrite whose partition main added a file to meanwhile: refused on the second attempt.
        using (DataFrame ten = DataFrame.From<Row>([new(10, "d")])) ten.WriteIceberg(table, IcebergSaveMode.OverwritePartitions, wapId: "ow");
        Append(table, 6, "e");
        var refused = await Assert.ThrowsAsync<IcebergException>(() => RacedPublishAsync(table, "ow", () => Append(table, 11, "d")));
        Assert.Contains("added files to since", refused.Message);

        // A staged snapshot published meanwhile by another writer: refused on the second attempt.
        Append(table, 7, "f", wapId: "raced");
        Append(table, 8, "f");
        var published = await Assert.ThrowsAsync<IcebergException>(() => RacedPublishAsync(table, "raced", () => Iceberg.PublishChanges(table, "raced")));
        Assert.Contains("published already", published.Message);
    }

    [Fact]
    public void A_partition_overwrite_off_mains_line_or_whose_replaced_file_is_gone_is_refused()
    {
        using var dir = new TempDirectory("iceberg-wap-");
        string table = Table(dir);
        // An overwrite on dev, made on a snapshot main never had.
        Iceberg.CreateBranch(table, "dev");
        Append(table, 3, "c", branch: "dev");
        Append(table, 4, "a");
        using (DataFrame ten = DataFrame.From<Row>([new(10, "b")])) ten.WriteIceberg(table, IcebergSaveMode.OverwritePartitions, branch: "dev");
        long overwrite = Metadata(table).Refs["dev"].SnapshotId;
        Assert.Contains("which is not in the history of main", Assert.Throws<IcebergException>(() => Iceberg.CherryPick(table, overwrite)).Message);

        // A staged overwrite of part b, whose file main deleted meanwhile (nothing added there: only the file it removes is gone).
        using (DataFrame twenty = DataFrame.From<Row>([new(20, "b")])) twenty.WriteIceberg(table, IcebergSaveMode.OverwritePartitions, wapId: "ow");
        Iceberg.Delete(table, Col("part") == "b");
        // Not a conflict to retry: the overwrite cannot be applied to main any more.
        Assert.Contains("no longer holds", Assert.Throws<IcebergException>(() => Iceberg.PublishChanges(table, "ow")).Message);
        Assert.Equal([Json(1, "a"), Json(4, "a")], Rows(table));
    }

    [Fact]
    public void An_id_more_than_one_snapshot_is_staged_under_is_published_by_snapshot_id()
    {
        using var dir = new TempDirectory("iceberg-wap-");
        string table = Table(dir);
        Append(table, 3, "a", wapId: "x");
        Append(table, 4, "a", wapId: "y");
        // As Spark leaves a table it staged two writes of one id in: our writes refuse that, so the metadata is edited.
        TableMetadata m = Metadata(table);
        string file = Path.Combine(table, PathTables.MetadataPath(m.MetadataLog.Count + 1));
        File.WriteAllText(file, File.ReadAllText(file).Replace("\"wap.id\":\"y\"", "\"wap.id\":\"x\""));
        var refused = Assert.Throws<IcebergException>(() => Iceberg.PublishChanges(table, "x"));
        Assert.Contains("2 snapshots of the table", refused.Message);
        Assert.Contains("cherry-pick the one to publish by its id", refused.Message);
    }

    private sealed record Wider(long id, string part, string extra);

    [Fact]
    public void A_staged_write_that_evolves_the_schema_changes_it_for_every_reader_at_once()
    {
        // As Spark's staged merge-schema write (probe 2026-12-04): the schema change is the table's at once, the rows stay staged.
        using var dir = new TempDirectory("iceberg-wap-");
        string table = Table(dir);
        using (DataFrame wider = DataFrame.From<Wider>([new(3, "a", "x")])) wider.WriteIceberg(table, canEvolve: true, wapId: "evolve");
        TableMetadata m = Metadata(table);
        Assert.Equal(1, m.CurrentSchemaId);
        Assert.Equal(0, m.CurrentSnapshot!.SchemaId); // main's snapshot as it was
        Assert.Equal(1, Staged(m, "evolve").SchemaId);
        Assert.Equal(["""{"id":1,"part":"a","extra":null}""", """{"id":2,"part":"b","extra":null}"""], Rows(table));
        Iceberg.PublishChanges(table, "evolve");
        Assert.Equal("""{"id":3,"part":"a","extra":"x"}""", Rows(table)[^1]);
    }

    [Fact]
    public void A_typed_merge_is_staged_too()
    {
        using var dir = new TempDirectory("iceberg-wap-");
        string table = Table(dir);
        Iceberg.Table<Row>(table, wapId: "typed").Merge([new Row(3, "c")], t => t.id, s => s.id).WhenNotMatchedByTarget(s => s.id > 0, n => n.Insert()).Execute();
        TableMetadata m = Metadata(table);
        Assert.Equal([Json(1, "a"), Json(2, "b")], Rows(table));
        Assert.Equal([Json(1, "a"), Json(2, "b"), Json(3, "c")], Rows(table, Staged(m, "typed").SnapshotId));
    }

    [Fact]
    public async Task A_staged_write_another_writer_beat_under_the_same_id_is_refused()
    {
        using var dir = new TempDirectory("iceberg-wap-");
        string table = Table(dir);
        using IcebergTableFiles t = Kaminari.Sazanami.Concurrency.DualMode.Sync(IcebergKernelWrite.OpenAsync(table, null, async: false, default));
        using PathTable loaded = PathTables.Load(t.Store, t.Root)!;
        using var target = new Racing(t, loaded, () => Append(table, 9, "z", wapId: "same"));
        using DataFrame three = DataFrame.From<Row>([new(3, "a")]);
        using LazyFrame rows = three.Lazy();
        var refused = await Assert.ThrowsAsync<IcebergException>(() =>
            IcebergKernelWrite.CommitAsync(t, target, rows.CloneHandle(), IcebergKernelWriteMode.Append, null, false, async: true, default, wapId: "same").AsTask());
        Assert.Contains("'same' already (staged)", refused.Message);
        Assert.Single(Metadata(table).Snapshots, s => s.Summary.GetValueOrDefault("wap.id") == "same");
    }

    /// <summary>Publishes <paramref name="wapId"/>, its first commit beaten by <paramref name="meanwhile"/>; how often the table was read again.</summary>
    private static async Task<int> RacedPublishAsync(string table, string wapId, Action meanwhile)
    {
        using IcebergTableFiles t = Kaminari.Sazanami.Concurrency.DualMode.Sync(IcebergKernelWrite.OpenAsync(table, null, async: false, default));
        using PathTable loaded = PathTables.Load(t.Store, t.Root)!;
        using var target = new Racing(t, loaded, meanwhile);
        await IcebergMaintenance.CherryPickAsync(t, target, null, wapId, async: true, default);
        return target.Refreshes;
    }

    /// <summary>A path table as a target whose first commit another writer beats with <paramref name="meanwhile"/>.</summary>
    private sealed class Racing(IcebergTableFiles t, PathTable table, Action meanwhile) : ICommitTarget
    {
        private readonly PathTarget _inner = new(t.Store, table, t.Root);
        private bool _raced;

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
}
