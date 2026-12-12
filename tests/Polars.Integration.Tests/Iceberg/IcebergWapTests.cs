using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Polars.CSharp;
using Polars.Integration.Tests.Fixtures;
using static Polars.Integration.Tests.Iceberg.IcebergTwins;

namespace Polars.Integration.Tests.Iceberg;

/// <summary>
/// Write-audit-publish and cherry-picks of Iceberg tables at paths by Polars.NET's kernel against Spark 4.1 + Iceberg 1.12
/// (a Hadoop catalog over the warehouse): twin tables staged and published by the same steps (Spark's <c>spark.wap.id</c>
/// and <c>publish_changes</c>, ours the writes' <c>wapId</c> and <see cref="Polars.CSharp.Iceberg.PublishChanges(string, string, CloudOptions?)"/>)
/// hold the same snapshots, refs and log; each engine publishes what the other staged.
/// </summary>
[Trait("Iceberg", "Path")]
public class IcebergWapTests
{
    private sealed record Row(long id, string p);

    private static IEnumerable<string> Twins(string name, params string[] statements) =>
        [.. statements.Select(s => s.Replace("{t}", $"local.db.{name}_spark")), .. statements.Select(s => s.Replace("{t}", $"local.db.{name}_ours"))];

    private const string Create = "CREATE TABLE {t} (id bigint, p string) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ('format-version'='2', 'write.wap.enabled'='true')";

    /// <summary>
    /// A table's refs, current snapshot, log and snapshots, named by their sequence numbers (the twins' ids differ): each
    /// snapshot's parent, operation and summary (files and records, the write-audit-publish members; not sizes or engines).
    /// </summary>
    private static string Shape(string table)
    {
        TableMetadata m = Metadata(table);
        string Seq(long? id) => id is long i ? $"s{m.FindSnapshot(i)?.SequenceNumber.ToString() ?? "?"}" : "none";
        string Summary(Snapshot s) => string.Join(",", s.Summary
            .Where(static p => !p.Key.Contains("size") && !p.Key.Contains("app") && !p.Key.Contains("engine") && p.Key != "iceberg-version" && !p.Key.StartsWith("manifests-"))
            .OrderBy(static p => p.Key, StringComparer.Ordinal)
            .Select(p => $"{p.Key}={(p.Key == "source-snapshot-id" ? Seq(long.Parse(p.Value)) : p.Value)}"));
        return string.Join("\n", [
            .. m.Refs.Values.OrderBy(static r => r.Name, StringComparer.Ordinal).Select(r => $"{r.Name} {Seq(r.SnapshotId)}"),
            $"current {Seq(m.CurrentSnapshotId)}",
            $"log {string.Join(" ", m.SnapshotLog.Select(e => Seq(e.SnapshotId)))}",
            .. m.Snapshots.OrderBy(static s => s.SequenceNumber).Select(s => $"{Seq(s.SnapshotId)} parent {Seq(s.ParentSnapshotId)} {Summary(s)}"),
        ]);
    }

    private static string[] SparkRows(Warehouse wh, string table) => wh.Spark($"Q:SELECT concat_ws('|', CAST(id AS STRING), p) FROM {table} ORDER BY id")[0];

    private static void Write(string table, long id, string p, string? wapId = null, IcebergSaveMode mode = IcebergSaveMode.Append)
    {
        using DataFrame rows = DataFrame.From<Row>([new(id, p)]);
        rows.WriteIceberg(table, mode, wapId: wapId);
    }

    [IcebergSparkFact]
    public void Staged_writes_and_their_publishing_commit_what_Sparks_commit()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("p", Create, "INSERT INTO {t} VALUES (1, 'x'), (2, 'y')")]);
        // Three staged on main's snapshot; the first published by a fast-forward, the others as new snapshots after main moved
        // (an append, and a dynamic overwrite of a partition main did not add to since).
        List<string[]> refused = wh.Spark(
            "SET spark.wap.id = w1", "INSERT INTO local.db.p_spark VALUES (3, 'x')",
            "SET spark.wap.id = w2", "INSERT INTO local.db.p_spark VALUES (4, 'y')",
            "SET spark.sql.sources.partitionOverwriteMode = dynamic", "SET spark.wap.id = ow", "INSERT OVERWRITE local.db.p_spark VALUES (20, 'y')",
            "RESET spark.wap.id",
            "CALL local.system.publish_changes('db.p_spark', 'w1')",
            "INSERT INTO local.db.p_spark VALUES (5, 'z')",
            "CALL local.system.publish_changes('db.p_spark', 'ow')",
            "CALL local.system.publish_changes('db.p_spark', 'w2')",
            "E:CALL local.system.publish_changes('db.p_spark', 'w1')");
        Assert.Contains("Duplicate request to cherry pick wap id that was published already: w1", refused[0][0]);
        string t = wh.Table("p_ours");
        Write(t, 3, "x", "w1");
        Write(t, 4, "y", "w2");
        Write(t, 20, "y", "ow", IcebergSaveMode.OverwritePartitions);
        Polars.CSharp.Iceberg.PublishChanges(t, "w1");
        Write(t, 5, "z");
        Polars.CSharp.Iceberg.PublishChanges(t, "ow");
        Polars.CSharp.Iceberg.PublishChanges(t, "w2");
        Assert.Throws<IcebergException>(() => Polars.CSharp.Iceberg.PublishChanges(t, "w1"));

        Assert.Equal(Shape(wh.Table("p_spark")), Shape(t));
        string[] rows = ["1|x", "3|x", "4|y", "5|z", "20|y"];
        Assert.Equal(rows, SparkRows(wh, "local.db.p_spark"));
        Assert.Equal(rows, SparkRows(wh, "local.db.p_ours"));
    }

    [IcebergSparkFact]
    public void Each_engine_publishes_what_the_other_staged()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("x", Create.Replace("'write.wap.enabled'='true'", "'write.wap.enabled'='true', 'write.delete.mode'='merge-on-read'"),
            "INSERT INTO {t} VALUES (1, 'x'), (2, 'x'), (3, 'y')")]);
        string ours = wh.Table("x_ours"), spark = wh.Table("x_spark");
        // Spark stages on ours; we publish it (a fast-forward), then refuse it again.
        wh.Spark("SET spark.wap.id = s1", "INSERT INTO local.db.x_ours VALUES (4, 'x')", "RESET spark.wap.id");
        Polars.CSharp.Iceberg.PublishChanges(ours, "s1");
        Assert.Contains("history of main already", Assert.Throws<IcebergException>(() => Polars.CSharp.Iceberg.PublishChanges(ours, "s1")).Message);
        // Spark stages a delete (a position delete) and an append on ours; main moves; we publish the append as a copy and refuse the delete.
        wh.Spark("SET spark.wap.id = s2", "DELETE FROM local.db.x_ours WHERE id = 1", "SET spark.wap.id = s3", "INSERT INTO local.db.x_ours VALUES (5, 'y')", "RESET spark.wap.id",
            "INSERT INTO local.db.x_ours VALUES (6, 'z')");
        Polars.CSharp.Iceberg.PublishChanges(ours, "s3");
        Assert.Contains("cannot be cherry-picked", Assert.Throws<IcebergException>(() => Polars.CSharp.Iceberg.PublishChanges(ours, "s2")).Message);

        // We stage on Spark's: an append Spark publishes as a copy after main moved, and a delete it fast-forwards to.
        Write(spark, 4, "x", "o1");
        wh.Spark("INSERT INTO local.db.x_spark VALUES (6, 'z')", "CALL local.system.publish_changes('db.x_spark', 'o1')");
        Polars.CSharp.Iceberg.Delete(spark, Polars.CSharp.Polars.Col("id") == 1L, wapId: "o2");
        List<string[]> read = wh.Spark("CALL local.system.publish_changes('db.x_spark', 'o2')", "E:CALL local.system.publish_changes('db.x_spark', 'o1')",
            "Q:SELECT CAST(count(*) AS STRING) FROM local.db.x_spark.snapshots WHERE summary['published-wap-id'] = 'o1'");
        Assert.Contains("published already: o1", read[0][0]);
        Assert.Equal(["1"], read[1]);
        TableMetadata m = Metadata(spark);
        Assert.Equal("o2", m.CurrentSnapshot!.Summary["wap.id"]);

        Assert.Equal(["2|x", "3|y", "4|x", "6|z"], SparkRows(wh, "local.db.x_spark"));
        Assert.Equal(["1|x", "2|x", "3|y", "4|x", "5|y", "6|z"], SparkRows(wh, "local.db.x_ours"));
    }
}

/// <summary>
/// Write-audit-publish through Apache Iceberg's REST catalog test server by <see cref="IcebergRestCatalog"/>: a staged commit
/// (a snapshot added, no ref set), publishing by a fast-forward and as a copy, a table made by a staged write.
/// </summary>
[Trait("Iceberg", "Rest")]
public class IcebergRestWapTests(IcebergRestFixture rest) : IClassFixture<IcebergRestFixture>
{
    private sealed record Row(long id, string part);

    [Fact]
    public async Task Writes_are_staged_and_published_through_the_catalog()
    {
        using var catalog = new IcebergRestCatalog(rest.Url);
        string ns = IcebergRestFixture.NewNamespace();
        catalog.CreateNamespace([ns]);
        // A table a staged write makes: no main until it is published.
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a"), new(2, "b")])) catalog.WriteTable([ns], "t", rows, wapId: "first");
        IcebergTableDetail detail = catalog.Detail([ns], "t");
        Assert.Null(detail.CurrentSnapshotId);
        Assert.Equal(1, detail.SnapshotCount);
        await catalog.PublishChangesAsync([ns], "t", "first");
        using (DataFrame read = catalog.ReadTable([ns], "t")) Assert.Equal(2, read.Height);

        // Staged writes leave main; one is fast-forwarded to, one published as a copy after main moved.
        long head = catalog.Detail([ns], "t").CurrentSnapshotId!.Value;
        using (DataFrame rows = DataFrame.From<Row>([new(3, "a")])) catalog.WriteTable([ns], "t", rows, wapId: "w1");
        catalog.Delete([ns], "t", Polars.CSharp.Polars.Col("id") == 2L, wapId: "d1");
        Assert.Equal(head, catalog.Detail([ns], "t").CurrentSnapshotId);
        using (DataFrame snapshots = catalog.Snapshots([ns], "t")) Assert.Equal(3, snapshots.Height);
        catalog.PublishChanges([ns], "t", "d1");
        using (DataFrame read = catalog.ReadTable([ns], "t")) Assert.Equal([1L], read["id"].ToArray<long>());
        catalog.PublishChanges([ns], "t", "w1");
        using (DataFrame read = catalog.ReadTable([ns], "t")) Assert.Equal([1L, 3], read["id"].ToArray<long>().Order());
        Assert.Contains("published already", Assert.Throws<IcebergException>(() => catalog.PublishChanges([ns], "t", "w1")).Message);
        Assert.Contains("'w1' already", Assert.Throws<IcebergException>(() =>
        {
            using DataFrame rows = DataFrame.From<Row>([new(4, "a")]);
            catalog.WriteTable([ns], "t", rows, wapId: "w1");
        }).Message);

        // Updates, merges and typed merges staged through the catalog: main as it was; the newest read by its id.
        long published = catalog.Detail([ns], "t").CurrentSnapshotId!.Value;
        catalog.Update([ns], "t", Polars.CSharp.Polars.Col("id") == 1L, new Dictionary<string, Expr> { ["part"] = Polars.CSharp.Polars.Lit("u") }, wapId: "u1");
        using (DataFrame source = DataFrame.From<Row>([new(7, "m")]))
            catalog.MergeTable([ns], "t", source, ["id"], wapId: "m1").WhenMatchedUpdate().WhenNotMatchedInsert().Execute();
        catalog.Table<Row>([ns], "t", wapId: "t1").Merge([new Row(8, "q")], t => t.id, s => s.id).WhenNotMatchedByTarget(s => s.id > 0, n => n.Insert()).Execute();
        Assert.Equal(published, catalog.Detail([ns], "t").CurrentSnapshotId);
        using (DataFrame read = catalog.ReadTable([ns], "t")) Assert.Equal([1L, 3], read["id"].ToArray<long>().Order());
        long typed;
        using (DataFrame snapshots = catalog.Snapshots([ns], "t")) typed = snapshots["snapshot_id"].ToArray<long>()[^1];
        using (DataFrame read = catalog.ReadTable([ns], "t", snapshotId: typed)) Assert.Equal([1L, 3, 8], read["id"].ToArray<long>().Order());

        // A cherry-pick by id through the catalog: a branch's append.
        catalog.CreateBranch([ns], "t", "dev");
        using (DataFrame rows = DataFrame.From<Row>([new(5, "c")])) catalog.WriteTable([ns], "t", rows, branch: "dev");
        using (DataFrame rows = DataFrame.From<Row>([new(6, "c")])) catalog.WriteTable([ns], "t", rows);
        long dev;
        using (DataFrame refs = catalog.Refs([ns], "t")) dev = refs["snapshot_id"].ToArray<long>()[0]; // dev, before main
        await catalog.CherryPickAsync([ns], "t", dev);
        using (DataFrame read = catalog.ReadTable([ns], "t")) Assert.Equal([1L, 3, 5, 6], read["id"].ToArray<long>().Order());
    }
}
