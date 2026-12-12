using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Polars.CSharp;
using Polars.Integration.Tests.Fixtures;
using static Polars.Integration.Tests.Iceberg.IcebergTwins;

namespace Polars.Integration.Tests.Iceberg;

/// <summary>
/// Branches and tags of Iceberg tables at paths by Polars.NET's kernel against Spark 4.1 + Iceberg 1.12 (a Hadoop catalog
/// over the warehouse): twin tables made by the same statements, Spark's refs changed by its <c>ALTER TABLE … BRANCH|TAG</c>
/// statements and snapshot procedures, ours by the same changes through <see cref="Polars.CSharp.Iceberg"/>, hold the same
/// refs (snapshots, retention), current snapshot and snapshot log; Spark reads and writes ours by them.
/// </summary>
[Trait("Iceberg", "Path")]
public class IcebergBranchTagTests
{
    private static IEnumerable<string> Twins(string name, params string[] statements) =>
        [.. statements.Select(s => s.Replace("{t}", $"local.db.{name}_spark")), .. statements.Select(s => s.Replace("{t}", $"local.db.{name}_ours"))];

    /// <summary>
    /// What a table's metadata says of its refs and history, its snapshots named by their sequence numbers (the twins'
    /// snapshot ids differ): each ref, the current snapshot, the snapshot log, and each snapshot's parent, operation and total.
    /// </summary>
    private static string Shape(string table)
    {
        TableMetadata m = Metadata(table);
        string Seq(long? id) => id is long i ? $"s{m.FindSnapshot(i)?.SequenceNumber.ToString() ?? "?"}" : "none";
        return string.Join("\n", [
            .. m.Refs.Values.OrderBy(static r => r.Name, StringComparer.Ordinal)
                .Select(r => $"{r.Name} {(r.IsTag ? "tag" : "branch")} {Seq(r.SnapshotId)} min={r.MinSnapshotsToKeep} age={r.MaxSnapshotAgeMs} ref-age={r.MaxRefAgeMs}"),
            $"current {Seq(m.CurrentSnapshotId)}",
            $"log {string.Join(" ", m.SnapshotLog.Select(e => Seq(e.SnapshotId)))}",
            .. m.Snapshots.OrderBy(static s => s.SequenceNumber).Select(s => $"{Seq(s.SnapshotId)} parent {Seq(s.ParentSnapshotId)} {s.Operation} records {s.Summary.GetValueOrDefault("total-records")}"),
        ]);
    }

    /// <summary>A table's snapshot ids in the order they were made.</summary>
    private static long[] Ids(string table) => [.. Metadata(table).Snapshots.OrderBy(static s => s.SequenceNumber).Select(static s => s.SnapshotId)];

    [IcebergSparkFact]
    public void Refs_are_made_moved_and_dropped_as_Spark_changes_them()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("r",
            "CREATE TABLE {t} (id bigint, p string) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ('format-version'='2')",
            "INSERT INTO {t} VALUES (1, 'x')", "INSERT INTO {t} VALUES (2, 'y')", "INSERT INTO {t} VALUES (3, 'x')")]);
        long[] s = Ids(wh.Table("r_spark"));
        string[] statements =
        [
            $"ALTER TABLE {{t}} CREATE BRANCH dev AS OF VERSION {s[0]} RETAIN 7 DAYS WITH SNAPSHOT RETENTION 2 SNAPSHOTS 3 DAYS",
            $"ALTER TABLE {{t}} CREATE TAG v1 AS OF VERSION {s[1]} RETAIN 30 DAYS",
            "ALTER TABLE {t} CREATE BRANCH b4 WITH SNAPSHOT RETENTION 6 HOURS",
            "ALTER TABLE {t} CREATE BRANCH IF NOT EXISTS dev",
            $"ALTER TABLE {{t}} REPLACE BRANCH dev AS OF VERSION {s[1]}",
            $"ALTER TABLE {{t}} CREATE OR REPLACE BRANCH b5 AS OF VERSION {s[0]}",
            "ALTER TABLE {t} REPLACE TAG v1",
            "ALTER TABLE {t} DROP BRANCH b4",
            "ALTER TABLE {t} DROP TAG IF EXISTS gone",
            $"ALTER TABLE {{t}} REPLACE BRANCH main AS OF VERSION {s[1]}",
            "CALL local.system.fast_forward('db.r_spark', 'b5', 'main')",
            $"CALL local.system.rollback_to_snapshot('db.r_spark', {s[0]})",
            $"CALL local.system.set_current_snapshot('db.r_spark', {s[2]})",
        ];
        wh.Spark([.. statements.Select(static q => q.Replace("{t}", "local.db.r_spark"))]);

        string t = wh.Table("r_ours");
        long[] o = Ids(t);
        Polars.CSharp.Iceberg.CreateBranch(t, "dev", o[0], maxRefAge: TimeSpan.FromDays(7), minSnapshotsToKeep: 2, maxSnapshotAge: TimeSpan.FromDays(3));
        Polars.CSharp.Iceberg.CreateTag(t, "v1", o[1], maxRefAge: TimeSpan.FromDays(30));
        Polars.CSharp.Iceberg.CreateBranch(t, "b4", maxSnapshotAge: TimeSpan.FromHours(6));
        Polars.CSharp.Iceberg.CreateBranch(t, "dev", ifNotExists: true);
        Polars.CSharp.Iceberg.ReplaceBranch(t, "dev", o[1]);
        Polars.CSharp.Iceberg.ReplaceBranch(t, "b5", o[0], orCreate: true);
        Polars.CSharp.Iceberg.ReplaceTag(t, "v1");
        Polars.CSharp.Iceberg.DropBranch(t, "b4");
        Polars.CSharp.Iceberg.DropTag(t, "gone", ifExists: true);
        Polars.CSharp.Iceberg.ReplaceBranch(t, "main", o[1]);
        Polars.CSharp.Iceberg.FastForward(t, "b5", "main");
        Polars.CSharp.Iceberg.RollbackTo(t, o[0]);
        Polars.CSharp.Iceberg.SetCurrentSnapshot(t, o[2]);

        Assert.Equal(Shape(wh.Table("r_spark")), Shape(t));
        // Refused as Spark refuses them.
        foreach (IcebergChange refused in (IcebergChange[])[IcebergChange.CreateBranch("dev"), IcebergChange.CreateTag("dev"), IcebergChange.DropBranch("v1"),
                     IcebergChange.DropTag("dev"), IcebergChange.DropBranch("main"), IcebergChange.ReplaceBranch("nope", o[0]), IcebergChange.ReplaceTag("dev", o[0]),
                     IcebergChange.FastForward("main", "dev"), IcebergChange.RollbackTo(12345)])
            Assert.StartsWith($"The table at {t} was not changed: ", Assert.Throws<IcebergException>(() => Polars.CSharp.Iceberg.AlterTable(t, [refused])).Message);
        Assert.Equal(Shape(wh.Table("r_spark")), Shape(t));

        // Spark reads ours by its refs, and writes to its branch; we read Spark's.
        List<string[]> read = wh.Spark([.. Twins("r",
            "Q:SELECT CAST(count(*) AS STRING) FROM {t} VERSION AS OF 'v1'", "Q:SELECT CAST(count(*) AS STRING) FROM {t}.branch_dev",
            "Q:SELECT CAST(count(*) AS STRING) FROM {t}", "INSERT INTO {t}.branch_dev VALUES (9, 'z')", "Q:SELECT CAST(count(*) AS STRING) FROM {t}.branch_dev"),
            // Spark's refs and history metadata tables of ours, against our listings.
            "Q:SELECT concat_ws('|', name, type, CAST(snapshot_id AS STRING), coalesce(CAST(max_reference_age_in_ms AS STRING), '-'), "
            + "coalesce(CAST(min_snapshots_to_keep AS STRING), '-'), coalesce(CAST(max_snapshot_age_in_ms AS STRING), '-')) FROM local.db.r_ours.refs ORDER BY name",
            "Q:SELECT concat_ws('|', CAST(unix_micros(made_current_at) AS STRING), CAST(snapshot_id AS STRING), coalesce(CAST(parent_id AS STRING), '-'), "
            + "CAST(is_current_ancestor AS STRING)) FROM local.db.r_ours.history"]);
        Assert.Equal([["3"], ["2"], ["3"], ["3"]], read[..4]);
        Assert.Equal(read[..4], read[4..8]);
        using (DataFrame refs = Polars.CSharp.Iceberg.Refs(t))
            Assert.Equal(string.Join("\n", read[8]), string.Join("\n", Enumerable.Range(0, (int)refs.Height).Select(i => string.Join("|", refs["name"].ToArray<string>()[i], refs["type"].ToArray<string>()[i],
                refs["snapshot_id"].ToArray<long>()[i], Dash(refs["max_reference_age_in_ms"].ToArray<long?>()[i]), Dash(refs["min_snapshots_to_keep"].ToArray<int?>()[i]),
                Dash(refs["max_snapshot_age_in_ms"].ToArray<long?>()[i])))));
        using (DataFrame history = Polars.CSharp.Iceberg.History(t))
        {
            TableMetadata m = Metadata(t);
            Assert.Equal(string.Join("\n", read[9]), string.Join("\n", m.SnapshotLog.Select((e, i) => string.Join("|", e.TimestampMs * 1000, e.SnapshotId, Dash(m.FindSnapshot(e.SnapshotId)?.ParentSnapshotId),
                history["is_current_ancestor"].ToArray<bool>()[i] ? "true" : "false"))));
            Assert.Equal(m.SnapshotLog.Select(static e => e.SnapshotId), history["snapshot_id"].ToArray<long>());
        }
        Assert.Equal(Shape(wh.Table("r_spark")), Shape(t));
        using DataFrame tagged = DataFrame.ReadIceberg(wh.Table("r_spark"), reference: "v1");
        Assert.Equal(3, tagged.Height);
    }

    private static string Dash<T>(T? value) where T : struct => value?.ToString() ?? "-";

    private sealed record Row(long id, string p);

    private static string[] SparkRows(Warehouse wh, string table) => wh.Spark($"Q:SELECT concat_ws('|', CAST(id AS STRING), p) FROM {table} ORDER BY id")[0];

    [IcebergSparkFact]
    public void Writes_deletes_updates_and_merges_to_a_branch_commit_what_Sparks_commit()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("w",
            "CREATE TABLE {t} (id bigint, p string) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ('format-version'='2')",
            "INSERT INTO {t} VALUES (1, 'x'), (2, 'y')", "ALTER TABLE {t} CREATE BRANCH dev")]);
        wh.Spark("INSERT INTO local.db.w_spark.branch_dev VALUES (3, 'x')", "DELETE FROM local.db.w_spark.branch_dev WHERE id = 1",
            "UPDATE local.db.w_spark.branch_dev SET p = 'z' WHERE id = 2",
            "CREATE TEMPORARY VIEW src AS SELECT * FROM VALUES (3L, 'q'), (4L, 'x') AS s(id, p)",
            "MERGE INTO local.db.w_spark.branch_dev t USING src s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *");
        string t = wh.Table("w_ours");
        using (DataFrame rows = DataFrame.From<Row>([new(3, "x")])) rows.WriteIceberg(t, branch: "dev");
        Polars.CSharp.Iceberg.Delete(t, Polars.CSharp.Polars.Col("id") == 1L, branch: "dev");
        Polars.CSharp.Iceberg.Update(t, Polars.CSharp.Polars.Col("id") == 2L, new Dictionary<string, Expr> { ["p"] = Polars.CSharp.Polars.Lit("z") }, branch: "dev");
        using (DataFrame source = DataFrame.From<Row>([new(3, "q"), new(4, "x")]))
            source.MergeIceberg(t, ["id"], branch: "dev").WhenMatchedUpdate().WhenNotMatchedInsert().Execute();

        Assert.Equal(Shape(wh.Table("w_spark")), Shape(t));
        string[] dev = ["2|z", "3|q", "4|x"], main = ["1|x", "2|y"];
        Assert.Equal(dev, SparkRows(wh, "local.db.w_ours.branch_dev"));
        Assert.Equal(main, SparkRows(wh, "local.db.w_ours"));
        // Each engine goes on from the other's branch: Spark appends to ours, we to Spark's.
        wh.Spark("INSERT INTO local.db.w_ours.branch_dev VALUES (5, 'x')");
        using (DataFrame rows = DataFrame.From<Row>([new(5, "x")])) rows.WriteIceberg(wh.Table("w_spark"), branch: "dev");
        Assert.Equal(Shape(wh.Table("w_spark")), Shape(t));
        using DataFrame read = DataFrame.ReadIceberg(wh.Table("w_spark"), reference: "dev");
        Assert.Equal(4, read.Height);
    }

    [IcebergSparkFact]
    public void A_branch_of_a_table_without_a_snapshot_starts_at_an_empty_one_as_Sparks_does()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("e", "CREATE TABLE {t} (id bigint, p string) USING iceberg TBLPROPERTIES ('format-version'='2')")]);
        wh.Spark("ALTER TABLE local.db.e_spark CREATE BRANCH b", "E:ALTER TABLE local.db.e_spark CREATE TAG v");
        string t = wh.Table("e_ours");
        Polars.CSharp.Iceberg.CreateBranch(t, "b");
        Assert.Throws<IcebergException>(() => Polars.CSharp.Iceberg.CreateTag(t, "v"));

        Assert.Equal(Shape(wh.Table("e_spark")), Shape(t));
        TableMetadata spark = Metadata(wh.Table("e_spark")), ours = Metadata(t);
        Assert.Equal(Totals(spark.Snapshots[0]), Totals(ours.Snapshots[0]));
        // Spark reads our branch and writes to it; main stays without a snapshot.
        List<string[]> read = wh.Spark([.. Twins("e",
            "Q:SELECT CAST(count(*) AS STRING) FROM {t}.branch_b", "INSERT INTO {t}.branch_b VALUES (1, 'x')", "Q:SELECT CAST(count(*) AS STRING) FROM {t}.branch_b",
            "Q:SELECT CAST(count(*) AS STRING) FROM {t}")]);
        Assert.Equal([["0"], ["1"], ["0"]], read[..3]);
        Assert.Equal(read[..3], read[3..]);
        Assert.Equal(Shape(wh.Table("e_spark")), Shape(t));

        static string Totals(Snapshot s) => string.Join(",", s.Summary.Where(static p => !p.Key.Contains("app") && !p.Key.Contains("engine") && !p.Key.Contains("iceberg-version"))
            .OrderBy(static p => p.Key, StringComparer.Ordinal).Select(static p => $"{p.Key}={p.Value}"));
    }
}

/// <summary>
/// Branches and tags through Apache Iceberg's REST catalog test server by <see cref="IcebergRestCatalog"/>: refs made,
/// moved and dropped by the catalog's commits (Java's updates and requirements), the empty snapshot of a branch made on
/// a table without one, the listings.
/// </summary>
[Trait("Iceberg", "Rest")]
public class IcebergRestBranchTagTests(IcebergRestFixture rest) : IClassFixture<IcebergRestFixture>
{
    private sealed record Row(long id, string part);

    private sealed record Wider(long id, string part, string extra);

    [Fact]
    public async Task Refs_are_changed_through_the_catalog()
    {
        using var catalog = new IcebergRestCatalog(rest.Url);
        string ns = IcebergRestFixture.NewNamespace();
        catalog.CreateNamespace([ns]);
        catalog.CreateTable([ns], "t", PolarsSchema.From<Row>());
        // A table of no snapshot: the branch's empty snapshot written and committed with it.
        await catalog.CreateBranchAsync([ns], "t", "b", maxRefAge: TimeSpan.FromDays(7));
        IcebergTableDetail detail = catalog.Detail([ns], "t");
        Assert.Null(detail.CurrentSnapshotId);
        Assert.Equal(1, detail.SnapshotCount);
        Assert.Equal(["b"], detail.Branches);
        using (DataFrame empty = catalog.ReadTable([ns], "t", reference: "b")) Assert.Equal(0, empty.Height);

        using (DataFrame rows = DataFrame.From<Row>([new(1, "a"), new(2, "b")])) catalog.WriteTable([ns], "t", rows);
        long first = catalog.Detail([ns], "t").CurrentSnapshotId!.Value;
        using (DataFrame more = DataFrame.From<Row>([new(3, "a")])) catalog.WriteTable([ns], "t", more);
        catalog.AlterTable([ns], "t", [IcebergChange.CreateTag("v1", first), IcebergChange.RenameBranch("b", "dev"), IcebergChange.SetRetention("main", minSnapshotsToKeep: 3)]);
        catalog.RollbackTo([ns], "t", first);
        using (DataFrame read = catalog.ReadTable([ns], "t")) Assert.Equal(2, read.Height);

        using (DataFrame refs = catalog.Refs([ns], "t"))
        {
            Assert.Equal(["dev", "main", "v1"], refs["name"].ToArray<string>());
            Assert.Equal([604_800_000L, null, null], refs["max_reference_age_in_ms"].ToArray<long?>());
            Assert.Equal([null, 3, null], refs["min_snapshots_to_keep"].ToArray<int?>());
        }
        // A write to main keeps main's retention (sent with the snapshot, as Java sends it).
        using (DataFrame again = DataFrame.From<Row>([new(4, "c")])) catalog.WriteTable([ns], "t", again);
        using (DataFrame refs = catalog.Refs([ns], "t")) Assert.Equal([null, 3, null], refs["min_snapshots_to_keep"].ToArray<int?>());
        using (DataFrame history = catalog.History([ns], "t")) Assert.Equal([true, false, false, true, true], history["is_current_ancestor"].ToArray<bool>());
        catalog.DropBranch([ns], "t", "dev");
        Assert.Equal(["main"], catalog.Detail([ns], "t").Branches);

        // Every retention passed on through the catalog's single forms.
        TimeSpan refAge = TimeSpan.FromDays(7), snapshotAge = TimeSpan.FromHours(6);
        catalog.ReplaceBranch([ns], "t", "x", first, maxRefAge: refAge, minSnapshotsToKeep: 4, maxSnapshotAge: snapshotAge, orCreate: true);
        await catalog.SetRetentionAsync([ns], "t", "v1", maxRefAge: snapshotAge);
        using (DataFrame refs = catalog.Refs([ns], "t"))
        {
            Assert.Equal(["main", "v1", "x"], refs["name"].ToArray<string>());
            Assert.Equal([null, 21_600_000L, 604_800_000L], refs["max_reference_age_in_ms"].ToArray<long?>());
            Assert.Equal([3, null, 4], refs["min_snapshots_to_keep"].ToArray<int?>());
            Assert.Equal([null, null, 21_600_000L], refs["max_snapshot_age_in_ms"].ToArray<long?>());
        }

        // Writes to a branch through the catalog: x moves, main stays; a tag is no branch.
        using (DataFrame rows = DataFrame.From<Row>([new(5, "e")])) catalog.WriteTable([ns], "t", rows, branch: "x");
        catalog.Delete([ns], "t", Polars.CSharp.Polars.Col("id") == 1L, branch: "x");
        catalog.Update([ns], "t", Polars.CSharp.Polars.Col("id") == 2L, new Dictionary<string, Expr> { ["part"] = Polars.CSharp.Polars.Lit("z") }, branch: "x");
        using (DataFrame source = DataFrame.From<Row>([new(5, "f"), new(6, "g")]))
            await catalog.MergeTable([ns], "t", source, ["id"], branch: "x").WhenMatchedUpdate().WhenNotMatchedInsert().ExecuteAsync();
        using (DataFrame x = catalog.ReadTable([ns], "t", reference: "x"))
        {
            Assert.Equal([2L, 5, 6], x["id"].ToArray<long>().Order());
            Assert.Equal(["f", "g", "z"], x["part"].ToArray<string>().Order());
        }
        using (DataFrame main = catalog.ReadTable([ns], "t")) Assert.Equal(3, main.Height);
        // Refused before the rows are looked at (these the table would refuse for their columns).
        using (DataFrame rows = DataFrame.From<Wider>([new(7, "h", "x")]))
            Assert.Contains("'v1' is a tag", Assert.Throws<IcebergException>(() => catalog.WriteTable([ns], "t", rows, branch: "v1")).Message);
    }
}
