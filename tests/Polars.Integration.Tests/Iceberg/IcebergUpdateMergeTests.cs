using Polars.CSharp;
using Polars.Integration.Tests.Fixtures;
using static Polars.CSharp.Polars;
using static Polars.Integration.Tests.Iceberg.IcebergTwins;

namespace Polars.Integration.Tests.Iceberg;

/// <summary>
/// Updates and merges of Iceberg tables at paths by Polars.NET's kernel against Spark 4.1 + Iceberg 1.12: the same
/// UPDATE and MERGE of twin tables commit the same snapshots, manifests and delete files, copy-on-write and
/// merge-on-read (<c>write.update.mode</c>, <c>write.merge.mode</c>); every reader reads the same rows.
/// </summary>
[Trait("Iceberg", "Path")]
public class IcebergUpdateMergeTests
{
    private sealed record Change(long id, string s, string part, string op);

    private static readonly Row[] First = [new(1, "x", "a"), new(2, "y", "a"), new(3, "z", "a"), new(4, "w", "b"), new(5, "v", "b")];
    private static readonly Row[] Second = [new(6, "u", "a"), new(7, "t", "c")];

    /// <summary>Twin tables made by Spark alike (one data file per partition and insert), with <paramref name="properties"/>.</summary>
    private static (string Spark, string Ours) Twins(Warehouse wh, string properties, params string[] more)
    {
        List<string> statements = [];
        foreach (string name in (string[])["spark", "ours"])
        {
            statements.AddRange(
            [
                $"CREATE TABLE local.db.{name} (id BIGINT, s STRING, part STRING) USING iceberg PARTITIONED BY (part) TBLPROPERTIES ('format-version'='2'{properties})",
                $"INSERT INTO local.db.{name} SELECT /*+ COALESCE(1) */ * FROM VALUES {Values(First)} AS v(id, s, part)",
                $"INSERT INTO local.db.{name} SELECT /*+ COALESCE(1) */ * FROM VALUES {Values(Second)} AS v(id, s, part)",
            ]);
        }
        wh.Spark([.. statements, .. more]);
        return (wh.Table("spark"), wh.Table("ours"));
    }

    private static void Same(string what, string spark, string ours)
    {
        Assert.True(Summary(spark) == Summary(ours), $"{what}:\n Spark {Summary(spark)}\n ours  {Summary(ours)}");
        Assert.True(Manifests(spark) == Manifests(ours), $"{what}:\nSpark\n{Manifests(spark)}\nours\n{Manifests(ours)}");
        Assert.Equal(Rows(spark), Rows(ours));
    }

    [IcebergSparkTheory]
    [InlineData("copy-on-write")]
    [InlineData("merge-on-read")]
    public void The_same_updates_commit_what_Spark_commits(string mode)
    {
        using var wh = new Warehouse();
        (string spark, string ours) = Twins(wh, $", 'write.update.mode'='{mode}'");

        Step("some rows of a file", "SET s = 'X' WHERE id = 2", Col("id") == 2L, new() { ["s"] = Lit("X") });
        Step("a file updated again", "SET s = 'Y' WHERE id = 3", Col("id") == 3L, new() { ["s"] = Lit("Y") });
        Step("rows moved to another partition", "SET part = 'b', s = 'M' WHERE id = 1 OR id = 7", Col("id") == 1L | Col("id") == 7L,
            new() { ["part"] = Lit("b"), ["s"] = Lit("M") });
        Step("every row of a partition, from its own values", "SET id = id + 100 WHERE part = 'b'", Col("part") == "b", new() { ["id"] = Col("id") + 100L });
        Assert.Equal(Rows(spark), AllRead(wh, "ours"));

        void Step(string what, string sql, Expr predicate, Dictionary<string, Expr> set)
        {
            wh.Spark($"UPDATE local.db.spark {sql}");
            Polars.CSharp.Iceberg.Update(ours, predicate, set);
            Same($"{mode}: {what}", spark, ours);
        }
    }

    [IcebergSparkTheory]
    [InlineData("copy-on-write")]
    [InlineData("merge-on-read")]
    public void The_same_merges_commit_what_Spark_commits(string mode)
    {
        using var wh = new Warehouse();
        Change[] changes = [new(1, "-", "a", "delete"), new(2, "Y2", "a", "update"), new(4, "W4", "b", "update"), new(9, "N9", "c", "insert"), new(10, "N10", "d", "skip")];
        string values = string.Join(", ", changes.Select(c => FormattableString.Invariant($"({c.id}L, '{c.s}', '{c.part}', '{c.op}')")));
        (string spark, string ours) = Twins(wh, $", 'write.merge.mode'='{mode}'",
            "CREATE TABLE local.db.src (id BIGINT, s STRING, part STRING, op STRING) USING iceberg",
            $"INSERT INTO local.db.src VALUES {values}");
        using DataFrame source = DataFrame.From<Change>(changes);

        // Every clause: matched delete and update (some columns, from both sides), insert of named columns, and the rows
        // no source row matches updated in one partition and deleted in another.
        wh.Spark("""
            MERGE INTO local.db.spark t USING local.db.src s ON t.id = s.id
            WHEN MATCHED AND s.op = 'delete' THEN DELETE
            WHEN MATCHED THEN UPDATE SET s = concat(t.s, s.s)
            WHEN NOT MATCHED AND s.op = 'insert' THEN INSERT (id, part) VALUES (s.id, s.part)
            WHEN NOT MATCHED BY SOURCE AND t.part = 'c' THEN DELETE
            WHEN NOT MATCHED BY SOURCE AND t.id = 3 THEN UPDATE SET s = 'Z3'
            """);
        source.MergeIceberg(ours, ["id"])
            .WhenMatchedDelete(m => m.Source("op") == "delete")
            .WhenMatchedUpdate(set: s => s.Set("s", m => ConcatString("", false, m.Target("s"), m.Source("s"))))
            .WhenNotMatchedInsert(m => m.Source("op") == "insert", s => s.Set("id", m => m.Source("id")).Set("part", m => m.Source("part")))
            .WhenNotMatchedBySourceDelete(m => m.Target("part") == "c")
            .WhenNotMatchedBySourceUpdate(s => s.Set("s", Lit("Z3")), m => m.Target("id") == 3L)
            .Execute();
        Same($"{mode}: every clause", spark, ours);

        // An upsert of whole rows from a source of the table's columns, then a merge that only inserts (an append).
        Row[] upsert = [new(2, "U2", "a"), new(11, "N11", "a")];
        wh.Spark($"MERGE INTO local.db.spark t USING (SELECT * FROM VALUES {Values(upsert)} AS v(id, s, part)) s ON t.id = s.id "
                 + "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *");
        using (DataFrame rows = DataFrame.From<Row>(upsert)) rows.MergeIceberg(ours, ["id"]).Execute();
        Same($"{mode}: an upsert", spark, ours);

        // The same from a source with a column the table lacks: SET * and INSERT * pass it over.
        Change[] wider = [new(11, "W11", "b", "x"), new(13, "N13", "c", "y")];
        string widerValues = string.Join(", ", wider.Select(c => FormattableString.Invariant($"({c.id}L, '{c.s}', '{c.part}', '{c.op}')")));
        wh.Spark($"MERGE INTO local.db.spark t USING (SELECT * FROM VALUES {widerValues} AS v(id, s, part, op)) s ON t.id = s.id "
                 + "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *");
        using (DataFrame rows = DataFrame.From<Change>(wider)) rows.MergeIceberg(ours, ["id"]).Execute();
        Same($"{mode}: an upsert with a column the table lacks", spark, ours);

        Row[] inserts = [new(12, "N12", "b"), new(2, "dup", "a")];
        wh.Spark($"MERGE INTO local.db.spark t USING (SELECT * FROM VALUES {Values(inserts)} AS v(id, s, part)) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *");
        using (DataFrame rows = DataFrame.From<Row>(inserts)) rows.MergeIceberg(ours, ["id"]).WhenNotMatchedInsert().Execute();
        Same($"{mode}: inserts only", spark, ours);
        Assert.Equal(Rows(spark), AllRead(wh, "ours"));
    }

    [IcebergSparkFact]
    public void A_merge_with_repeated_source_keys_fails_as_Sparks_does_and_deletes_once()
    {
        using var wh = new Warehouse();
        (string spark, string ours) = Twins(wh, ", 'write.merge.mode'='merge-on-read'",
            "CREATE TABLE local.db.dup (id BIGINT, s STRING, part STRING) USING iceberg", "INSERT INTO local.db.dup VALUES (2L, 'p', 'a'), (2L, 'q', 'a')");
        using DataFrame source = DataFrame.From<Row>([new(2, "p", "a"), new(2, "q", "a")]);
        Assert.Throws<Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException>(() =>
            source.MergeIceberg(ours, ["id"]).WhenMatchedUpdate(m => m.Source("s") == "never").Execute());

        wh.Spark("MERGE INTO local.db.spark t USING local.db.dup s ON t.id = s.id WHEN MATCHED THEN DELETE");
        source.MergeIceberg(ours, ["id"]).WhenMatchedDelete().Execute();
        Same("a delete of a row two source rows match", spark, ours);
    }
}
