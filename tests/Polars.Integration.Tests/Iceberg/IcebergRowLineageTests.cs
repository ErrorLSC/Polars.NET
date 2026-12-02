using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Polars.CSharp;
using Polars.Integration.Tests.Fixtures;
using static Polars.CSharp.Polars;
using static Polars.Integration.Tests.Iceberg.IcebergTwins;

namespace Polars.Integration.Tests.Iceberg;

/// <summary>
/// Row lineage of Iceberg tables of format version 3 at paths by Polars.NET's kernel against Spark 4.1 + Iceberg 1.12 (a
/// Hadoop catalog over the warehouse): twin tables made by the same statements, then changed alike (appends, branch writes,
/// schema changes, manifest rewrites, an upgrade from version 2) by Spark and by us, hold the same row lineage state
/// (next-row-id, each snapshot's first-row-id and added-rows, each manifest's first row id); Spark reads the rows of ours
/// with the <c>_row_id</c> and <c>_last_updated_sequence_number</c> we read.
/// </summary>
[Trait("Iceberg", "Path")]
public class IcebergRowLineageTests
{
    private static IEnumerable<string> Twins(string name, params string[] statements) =>
        [.. statements.Select(s => s.Replace("{t}", $"local.db.{name}_spark")), .. statements.Select(s => s.Replace("{t}", $"local.db.{name}_ours"))];

    /// <summary>
    /// A table's row lineage state, its snapshots by sequence number (the twins' ids differ): the format version and
    /// next-row-id, each snapshot's first-row-id and added-rows, and the first row ids and row counts of the manifests of
    /// the current snapshot and of each branch's.
    /// </summary>
    private static string State(string table)
    {
        TableMetadata m = Metadata(table);
        var fs = new LocalFileSystem(table);
        string Lists(Snapshot s) => string.Join(" ", ManifestReader.ReadList(fs, Relative(m, s.ManifestList!))
            .Select(f => $"{f.Content}:{f.FirstRowId?.ToString() ?? "-"}:+{f.AddedRows}={f.ExistingRows}-{f.DeletedRows}"));
        return string.Join("\n", [
            $"v{m.FormatVersion} next-row-id {m.NextRowId?.ToString() ?? "-"}",
            .. m.Snapshots.OrderBy(static s => s.SequenceNumber).Select(s => $"s{s.SequenceNumber} {s.Operation} first-row-id {s.FirstRowId?.ToString() ?? "-"} added-rows {s.AddedRows?.ToString() ?? "-"}"),
            .. m.Refs.Values.OrderBy(static r => r.Name, StringComparer.Ordinal).Select(r => $"{r.Name}: {Lists(m.FindSnapshot(r.SnapshotId)!)}"),
        ]);
    }

    /// <summary>The rows as Spark reads them (at a branch when given): <c>id:row id:sequence</c>, a null as <c>-</c>, by id.</summary>
    private static string[] SparkLineage(Warehouse wh, string table, string? branch = null) =>
        [.. wh.Spark($"Q:SELECT concat_ws(':', CAST(id AS STRING), coalesce(CAST(_row_id AS STRING), '-'), coalesce(CAST(_last_updated_sequence_number AS STRING), '-')) "
                     + $"FROM local.db.{table}{(branch is null ? "" : $".branch_{branch}")}")[0]
            .OrderBy(static r => long.Parse(r.Split(':')[0], System.Globalization.CultureInfo.InvariantCulture))];

    /// <summary>The rows as we read them, as <see cref="SparkLineage"/> shows them.</summary>
    private static string[] OurLineage(string table, string? branch = null)
    {
        using DataFrame read = DataFrame.ReadIceberg(table, reference: branch, includeRowLineage: true);
        using DataFrame sorted = read.Sort(Col("id"));
        long[] ids = sorted["id"].ToArray<long>();
        long?[] rowIds = sorted["_row_id"].ToArray<long?>(), sequences = sorted["_last_updated_sequence_number"].ToArray<long?>();
        return [.. ids.Select((id, i) => $"{id}:{rowIds[i]?.ToString() ?? "-"}:{sequences[i]?.ToString() ?? "-"}")];
    }

    /// <summary>Each row's id and sequence number with the set of row ids (the twins' files may hold the rows in another order).</summary>
    private static string Shape(string[] rows) =>
        $"{string.Join(" ", rows.Select(static r => $"{r.Split(':')[0]}:{r.Split(':')[2]}"))} | {string.Join(" ", rows.Select(static r => r.Split(':')[1]).Order(StringComparer.Ordinal))}";

    [IcebergSparkFact]
    public void Writes_branches_schema_changes_and_manifest_rewrites_assign_row_ids_as_Spark_does()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("a",
            "CREATE TABLE {t} (id bigint, s string, part string) USING iceberg PARTITIONED BY (part) TBLPROPERTIES ('format-version'='3')",
            "INSERT INTO {t} VALUES (1L, 'a', 'x'), (2L, 'b', 'y'), (3L, 'c', 'x')", "INSERT INTO {t} VALUES (4L, 'd', 'y')")]);
        wh.Spark(
            "INSERT INTO local.db.a_spark VALUES (5L, 'e', 'x'), (6L, 'f', 'y')",
            "ALTER TABLE local.db.a_spark CREATE BRANCH dev",
            "INSERT INTO local.db.a_spark.branch_dev VALUES (7L, 'g', 'x')",
            "ALTER TABLE local.db.a_spark ADD COLUMN q int",
            "INSERT INTO local.db.a_spark VALUES (8L, 'h', 'y', 1)",
            "CALL local.system.rewrite_manifests('db.a_spark')");
        string ours = wh.Table("a_ours");
        using (DataFrame rows = DataFrame.From<Row>([new(5, "e", "x"), new(6, "f", "y")])) rows.WriteIceberg(ours);
        Polars.CSharp.Iceberg.CreateBranch(ours, "dev");
        using (DataFrame rows = DataFrame.From<Row>([new(7, "g", "x")])) rows.WriteIceberg(ours, branch: "dev");
        Polars.CSharp.Iceberg.AlterTable(ours, [IcebergChange.AddColumn("q", DataType.Int32)]);
        using (DataFrame rows = DataFrame.From<WithQ>([new(8, "h", "y", 1)])) rows.WriteIceberg(ours);
        Polars.CSharp.Iceberg.RewriteManifests(ours);

        Assert.Equal(State(wh.Table("a_spark")), State(ours));
        foreach (string? branch in (string?[])[null, "dev"])
        {
            // Spark reads ours as we do; and the twins hold the same sequence numbers and row ids.
            string[] read = OurLineage(ours, branch);
            Assert.Equal(read, SparkLineage(wh, "a_ours", branch));
            Assert.Equal(Shape(SparkLineage(wh, "a_spark", branch)), Shape(read));
        }
    }

    [IcebergSparkFact]
    public void An_upgrade_from_version_2_starts_row_lineage_as_Spark_does()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("u",
            $"CREATE TABLE {{t}} (id bigint, s string, part string) USING iceberg PARTITIONED BY (part) TBLPROPERTIES ({MergeOnRead})",
            "INSERT INTO {t} VALUES (1L, 'a', 'x'), (2L, 'b', 'y')", "INSERT INTO {t} VALUES (3L, 'c', 'x'), (4L, 'd', 'y')",
            "DELETE FROM {t} WHERE part = 'y'")]);
        wh.Spark("ALTER TABLE local.db.u_spark SET TBLPROPERTIES ('format-version'='3')");
        string ours = wh.Table("u_ours");
        Polars.CSharp.Iceberg.AlterTable(ours, [IcebergChange.UpgradeFormatVersion(3)]);
        Assert.Equal(State(wh.Table("u_spark")), State(ours));
        Assert.Equal(SparkLineage(wh, "u_ours"), OurLineage(ours));

        wh.Spark("INSERT INTO local.db.u_spark VALUES (5L, 'e', 'x')");
        using (DataFrame rows = DataFrame.From<Row>([new(5, "e", "x")])) rows.WriteIceberg(ours);
        Assert.Equal(State(wh.Table("u_spark")), State(ours));
        string[] read = OurLineage(ours);
        Assert.Equal(read, SparkLineage(wh, "u_ours"));
        Assert.Equal(Shape(SparkLineage(wh, "u_spark")), Shape(read));
    }

    [IcebergSparkFact]
    public void Spark_reads_the_row_lineage_of_a_table_we_made_in_version_3()
    {
        using var wh = new Warehouse();
        string ours = wh.Table("n");
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", "x"), new(2, "b", "y"), new(3, "c", "x")]))
            rows.WriteIceberg(ours, partitionBy: [IcebergPartitionField.Identity("part")], properties: new Dictionary<string, string> { ["format-version"] = "3" });
        using (DataFrame rows = DataFrame.From<Row>([new(4, "d", "y")])) rows.WriteIceberg(ours);
        using (DataFrame rows = DataFrame.From<Row>([new(5, "e", "y")])) rows.WriteIceberg(ours, IcebergSaveMode.OverwritePartitions);
        string[] read = OurLineage(ours);
        Assert.Equal(read, SparkLineage(wh, "n"));
        Assert.Equal(["1", "3", "5"], read.Select(static r => r.Split(':')[0]));
        // Spark writes to it after us, and reads its own rows' lineage as we do.
        wh.Spark("INSERT INTO local.db.n VALUES (6L, 'f', 'x')");
        Assert.Equal(OurLineage(ours), SparkLineage(wh, "n"));
        Assert.Equal(Metadata(ours).NextRowId, Metadata(ours).Snapshots.Sum(static s => s.AddedRows ?? 0));
    }

    [IcebergSparkTheory]
    [InlineData("copy-on-write")]
    [InlineData("merge-on-read")]
    public void Rows_moved_by_updates_deletes_merges_and_compaction_keep_the_lineage_Spark_keeps(string mode)
    {
        using var wh = new Warehouse();
        // Twins of the same rows (so the same row ids): a partition of four rows in one file, another of one, then five
        // small files in the first (a compaction rewrites them).
        wh.Spark([.. Twins("m", [
            $"CREATE TABLE {{t}} (id bigint, s string, part string) USING iceberg PARTITIONED BY (part) TBLPROPERTIES ('format-version'='3', "
            + $"'write.delete.mode'='{mode}', 'write.update.mode'='{mode}', 'write.merge.mode'='{mode}')",
            $"INSERT INTO {{t}} SELECT /*+ COALESCE(1) */ * FROM VALUES {Values(new(1, "a", "a"), new(2, "b", "a"), new(3, "c", "a"), new(4, "d", "a"), new(5, "e", "b"))} AS v(id, s, part)",
            .. Enumerable.Range(10, 5).Select(i => $"INSERT INTO {{t}} VALUES ({i}L, 's{i}', 'a')")])]);
        string ours = wh.Table("m_ours");
        Assert.Equal(SparkLineage(wh, "m_spark"), OurLineage(ours));

        HashSet<string> inserted = [];
        Step("UPDATE local.db.m_spark SET s = 'X' WHERE id = 2",
            () => Polars.CSharp.Iceberg.Update(ours, Col("id") == 2L, new Dictionary<string, Expr> { ["s"] = Lit("X") }));
        Step("DELETE FROM local.db.m_spark WHERE id = 3", () => Polars.CSharp.Iceberg.Delete(ours, Col("id") == 3L));
        Step("MERGE INTO local.db.m_spark t USING (SELECT * FROM VALUES (5L, 'M', 'b'), (9L, 'N', 'a') AS v(id, s, part)) v ON t.id = v.id "
             + "WHEN MATCHED THEN UPDATE SET s = v.s WHEN NOT MATCHED THEN INSERT *", () =>
        {
            using DataFrame source = DataFrame.From<Row>([new(5, "M", "b"), new(9, "N", "a")]);
            source.MergeIceberg(ours, ["id"]).WhenMatchedUpdate().WhenNotMatchedInsert().Execute();
        });
        string[] merged = OurLineage(ours);
        Step("CALL local.system.rewrite_data_files(table => 'db.m_spark')", () => Polars.CSharp.Iceberg.RewriteDataFiles(ours));
        Assert.Equal(merged, OurLineage(ours)); // compaction moves rows, their lineage stays
        Assert.Equal(State(wh.Table("m_spark")), State(ours));

        // Rows there before a change keep (or take) the same lineage in both, and every row's sequence number agrees; a row
        // a merge inserts takes one of the snapshot's new ids, which one depending on where it lands among the commit's new
        // files (Spark orders them by partition, we as written).
        void Step(string statement, Action change)
        {
            // Rows a merge inserted earlier stay out of the comparison (their ids differ between the twins).
            HashSet<string> present = [.. OurLineage(ours).Select(static r => r.Split(':')[0])], before = [.. present.Where(id => !inserted.Contains(id))];
            wh.Spark(statement);
            change();
            string[] read = OurLineage(ours), spark = SparkLineage(wh, "m_spark");
            string Old(string[] rows) => string.Join(" ", rows.Where(r => before.Contains(r.Split(':')[0])));
            Assert.True(Old(spark) == Old(read), $"{statement}:\n Spark {string.Join(" ", spark)}\n ours  {string.Join(" ", read)}");
            Assert.Equal(Shape(spark).Split(" | ")[0], Shape(read).Split(" | ")[0]);
            Snapshot head = Metadata(ours).CurrentSnapshot!;
            Assert.All(read.Where(r => !present.Contains(r.Split(':')[0])), r =>
                Assert.InRange(long.Parse(r.Split(':')[1], System.Globalization.CultureInfo.InvariantCulture), head.FirstRowId!.Value, head.FirstRowId.Value + head.AddedRows!.Value - 1));
            Assert.Equal(read, SparkLineage(wh, "m_ours"));
            inserted.UnionWith(read.Select(static r => r.Split(':')[0]).Where(id => !present.Contains(id)));
        }
    }

    [IcebergSparkFact]
    public void Spark_reads_the_row_lineage_of_our_Avro_data_files()
    {
        using var wh = new Warehouse();
        string ours = wh.Table("av");
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", "x"), new(2, "b", "x"), new(3, "c", "x")]))
            rows.WriteIceberg(ours, properties: new Dictionary<string, string>
            {
                ["format-version"] = "3", ["write.format.default"] = "avro", ["write.update.mode"] = "merge-on-read", ["write.delete.mode"] = "merge-on-read",
            });
        Polars.CSharp.Iceberg.Update(ours, Col("id") == 2L, new Dictionary<string, Expr> { ["s"] = Lit("B") });
        Polars.CSharp.Iceberg.Delete(ours, Col("id") == 3L);
        Assert.Equal(OurLineage(ours), SparkLineage(wh, "av"));
        Polars.CSharp.Iceberg.RewriteDataFiles(ours);
        Assert.Equal(OurLineage(ours), SparkLineage(wh, "av"));
        Assert.Equal(["1:0:1", "2:1:2"], OurLineage(ours));
    }

    private sealed record WithQ(long id, string s, string part, int? q);
}
