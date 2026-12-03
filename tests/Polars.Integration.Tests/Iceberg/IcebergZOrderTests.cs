using Apache.Arrow;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using static Polars.Integration.Tests.Iceberg.IcebergTwins;

namespace Polars.Integration.Tests.Iceberg;

/// <summary>
/// Z-order compaction of Iceberg tables at paths by Polars.NET's kernel against Spark 4.1 + Iceberg 1.12 (a Hadoop
/// catalog over the warehouse): twin tables written by Spark alike, Spark's rewritten by
/// <c>rewrite_data_files(strategy =&gt; 'sort', sort_order =&gt; 'zorder(...)', options =&gt; map('rewrite-all', 'true'))</c>,
/// ours by <c>RewriteDataFiles(zOrderColumns: ...)</c>. Both lay every partition's rows out along the same curve: the keys
/// our kernel makes order the rows of Spark's files as Spark sorted them, and ours as well, each file a contiguous range
/// (where the files are cut differs: Spark cuts by range partitions, ours by size), with no sort order recorded. With many
/// columns only each one's top bits decide; the tables of one type each, clustered values beside a small column, pin
/// the low bits (Spark's timestamps by whole seconds, strings cut before a character that does not fit).
/// </summary>
[Trait("Iceberg", "Path")]
public class IcebergZOrderTests
{
    private static IEnumerable<string> Twins(string name, params string[] statements) =>
        [.. statements.Select(s => s.Replace("{t}", $"local.db.{name}_spark")), .. statements.Select(s => s.Replace("{t}", $"local.db.{name}_ours"))];

    private static List<ContentFile> DataFiles(string table)
    {
        var fs = new LocalFileSystem(table);
        TableMetadata m = Metadata(table);
        return [.. ManifestReader.ReadList(fs, Relative(m, m.CurrentSnapshot!.ManifestList!))
            .SelectMany(f => ManifestReader.ReadEntries(fs, f with { Path = Relative(m, f.Path) }))
            .Where(static e => e.Status != EntryStatus.Deleted && e.Content == FileContent.Data)];
    }

    /// <summary>
    /// Checks that each data file of the table records no sort order and holds its rows in the order of the keys our
    /// kernel makes over <paramref name="columns"/>, and that a partition's files hold ranges that do not overlap.
    /// </summary>
    private static void LaidOutAlongTheCurve(string table, string[] columns)
    {
        TableMetadata m = Metadata(table);
        IReadOnlyList<ZOrderColumn> z = ZOrdering.Columns(m, columns, "");
        Dictionary<string, List<(string First, string Last)>> ranges = [];
        foreach (ContentFile file in DataFiles(table))
        {
            Assert.Equal(0, file.SortOrderId);
            List<string> keys = [];
            using (ParquetFile parquet = ParquetFile.Open(file.FilePath.Replace("file:", "")))
            using (ParquetReader reader = parquet.OpenReader())
            {
                foreach (RecordBatch batch in reader.ReadBatches())
                {
                    using (batch)
                    using (Apache.Arrow.Arrays.FixedSizeBinaryArray made = ZOrdering.Keys([.. z.Select(c => batch.Column(c.Name))], z))
                    {
                        for (int i = 0; i < made.Length; i++) keys.Add(Convert.ToHexStringLower(made.GetBytes(i)));
                    }
                }
            }
            for (int i = 1; i < keys.Count; i++)
                Assert.True(string.CompareOrdinal(keys[i - 1], keys[i]) <= 0, $"{table}: {Path.GetFileName(file.FilePath)} row {i} sorts before the row above it");
            string partition = string.Join(",", file.Partition);
            (ranges.TryGetValue(partition, out var list) ? list : ranges[partition] = []).Add((keys[0], keys[^1]));
        }
        foreach ((string partition, List<(string First, string Last)> list) in ranges)
        {
            list.Sort(static (x, y) => string.CompareOrdinal(x.First, y.First));
            for (int i = 1; i < list.Count; i++)
                Assert.True(string.CompareOrdinal(list[i - 1].Last, list[i].First) <= 0, $"{table}: files of partition {partition} overlap");
        }
    }

    private static string[] SparkRows(Warehouse wh, string table, string columns) =>
        [.. wh.Spark($"Q:SELECT concat_ws('|', {columns}) FROM local.db.{table} ORDER BY id")[0]];

    private static readonly string[] Counted = ["operation", "deleted-data-files", "added-records", "deleted-records", "total-records", "changed-partition-count"];

    private static string Counts(string table) => string.Join(" ", Counted.Select(k => $"{k}={Snapshot(table).GetValueOrDefault(k, "-")}"));

    // Every type Spark Z-orders, nulls, NaN and -0.0, strings of several-byte characters, timestamps a few seconds
    // around the epoch (so that whole seconds tie), binaries of 0 to 9 bytes.
    private const string Generated = """
        id,
        CASE WHEN id % 11 = 0 THEN NULL ELSE CAST(pmod(hash(id), 2000) - 1000 AS INT) END,
        CAST(hash(id, 7) AS BIGINT) * 1000003,
        CASE WHEN id % 13 = 0 THEN CAST('NaN' AS DOUBLE) WHEN id % 17 = 0 THEN -0.0D WHEN id % 7 = 0 THEN NULL ELSE hash(id, 3) / 1000.0D END,
        CASE WHEN id % 5 = 0 THEN NULL ELSE id % 3 = 0 END,
        CASE WHEN id % 9 = 0 THEN NULL ELSE concat(substr('aé字zbq字éa', 1 + pmod(hash(id, 4), 5), pmod(hash(id, 5), 7)), CAST(pmod(hash(id, 6), 100) AS STRING)) END,
        date_add(DATE'2020-01-01', pmod(hash(id, 8), 80) - 40),
        CASE WHEN id % 8 = 0 THEN NULL ELSE timestamp_micros(pmod(hash(id, 9), 5000000) - 2500000) END,
        CAST(timestamp_micros(pmod(hash(id, 11), 6000000) - 3000000) AS TIMESTAMP_NTZ),
        unhex(substr(sha1(CAST(id AS STRING)), 1, 2 * pmod(id, 10))),
        CAST(hash(id, 12) / 1e7 AS FLOAT),
        CASE WHEN id % 2 = 0 THEN 'x' ELSE 'y' END
        """;

    private static readonly string[] ZColumns = ["part", "a", "s", "d", "bo", "dt", "ts", "tn", "bi", "f", "b"];

    [IcebergSparkFact]
    public void Z_ordering_lays_rows_out_as_Sparks_by_Javas_bytes_in_a_sorted_partitioned_table()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("z", [
            "CREATE TABLE {t} (id bigint, a int, b bigint, d double, bo boolean, s string, dt date, ts timestamp, tn timestamp_ntz, bi binary, f float, "
            + "part string) USING iceberg PARTITIONED BY (part) TBLPROPERTIES ('format-version'='2', 'write.target-file-size-bytes'='20000')",
            "ALTER TABLE {t} WRITE ORDERED BY b",
            .. Enumerable.Range(0, 6).Select(i => $"INSERT INTO {{t}} SELECT /*+ REPARTITION(1) */ {Generated} FROM range({i * 400}, {(i + 1) * 400})")])]);
        const string all = "id, a, b, d, bo, s, dt, ts, tn, hex(bi), f, part";
        string[] before = SparkRows(wh, "z_ours", all);
        Assert.Equal(before, SparkRows(wh, "z_spark", all));
        Assert.All(DataFiles(wh.Table("z_ours")), static f => Assert.Equal(1, f.SortOrderId));

        wh.Spark($"CALL local.system.rewrite_data_files(table => 'db.z_spark', strategy => 'sort', sort_order => 'zorder({string.Join(", ", ZColumns)})', "
                 + "options => map('rewrite-all', 'true'))");
        Polars.CSharp.Iceberg.RewriteDataFiles(wh.Table("z_ours"), zOrderColumns: ZColumns);

        // Spark reads the same rows from both; the commits count alike.
        Assert.Equal(before, SparkRows(wh, "z_spark", all));
        Assert.Equal(before, SparkRows(wh, "z_ours", all));
        Assert.Equal(Counts(wh.Table("z_spark")), Counts(wh.Table("z_ours")));
        Assert.Equal("operation=replace deleted-data-files=12 added-records=2400 deleted-records=2400 total-records=2400 changed-partition-count=2",
            Counts(wh.Table("z_ours")));
        Assert.True(DataFiles(wh.Table("z_spark")).Count > 2 && DataFiles(wh.Table("z_ours")).Count > 2, "the partitions' rows are cut into files");
        // Our keys put Spark's rows in Spark's order: the same curve; ours lie along it too.
        LaidOutAlongTheCurve(wh.Table("z_spark"), ZColumns);
        LaidOutAlongTheCurve(wh.Table("z_ours"), ZColumns);
    }

    // One table per type, its values clustered so that their low bits decide (a in 0..3 beside them), a tenth null.
    private static readonly (string Name, string Type, string Values)[] Kinds =
    [
        ("int", "int", "CAST(pmod(hash(id), 600) - 300 AS INT)"),
        ("long", "bigint", "CAST(pmod(hash(id), 600) - 300 AS BIGINT) * 1000003"),
        ("double", "double", "CASE WHEN id % 13 = 0 THEN CAST('NaN' AS DOUBLE) WHEN id % 11 = 0 THEN -0.0D WHEN id % 9 = 0 THEN 0.0D "
                             + "ELSE (1.0D + pmod(hash(id), 1000) * 1e-12D) * CASE WHEN id % 2 = 0 THEN 1.0D ELSE -1.0D END END"),
        ("float", "float", "CAST((1.0D + pmod(hash(id), 1000) * 1.1920929e-7D) * CASE WHEN id % 2 = 0 THEN 1.0D ELSE -1.0D END AS FLOAT)"),
        ("boolean", "boolean", "id % 2 = 0"),
        ("string", "string", "concat('abcd', substr('aé字z', 1 + pmod(hash(id), 4), pmod(hash(id, 1), 4)), substr('é字za', 1 + pmod(hash(id, 2), 4), pmod(hash(id, 3), 3)))"),
        ("binary", "binary", "unhex(concat('01020304', substr(sha1(CAST(id AS STRING)), 1, 2 * pmod(id, 7))))"),
        ("date", "date", "date_add(DATE'2020-01-01', pmod(hash(id), 80) - 40)"),
        ("ts", "timestamp", "timestamp_micros(pmod(hash(id), 5000000) - 2500000)"),
        ("ntz", "timestamp_ntz", "CAST(timestamp_micros(pmod(hash(id), 5000000) - 2500000) AS TIMESTAMP_NTZ)"),
    ];

    [IcebergSparkFact]
    public void Each_type_is_keyed_by_Javas_bytes_down_to_its_low_bits()
    {
        using var wh = new Warehouse();
        List<string> statements = [];
        foreach ((string name, string type, string values) in Kinds)
        {
            statements.AddRange(Twins($"k_{name}", [
                $"CREATE TABLE {{t}} (id bigint, c {type}, a int) USING iceberg TBLPROPERTIES ('format-version'='2')",
                .. Enumerable.Range(0, 3).Select(i => $"INSERT INTO {{t}} SELECT /*+ REPARTITION(1) */ id, CASE WHEN id % 10 = 0 THEN NULL ELSE {values} END, "
                                                      + $"CAST(pmod(hash(id, 99), 4) AS INT) FROM range({i * 300}, {(i + 1) * 300})")]));
            statements.Add($"CALL local.system.rewrite_data_files(table => 'db.k_{name}_spark', strategy => 'sort', sort_order => 'zorder(c, a)', "
                           + "options => map('rewrite-all', 'true'))");
        }
        wh.Spark([.. statements]);
        foreach ((string name, _, _) in Kinds) Polars.CSharp.Iceberg.RewriteDataFiles(wh.Table($"k_{name}_ours"), zOrderColumns: ["c", "a"]);

        List<string[]> rows = wh.Spark([.. Kinds.SelectMany(k => ((string[])["spark", "ours"]).Select(side =>
            $"Q:SELECT concat_ws('|', id, {(k.Type == "binary" ? "hex(c)" : "c")}, a) FROM local.db.k_{k.Name}_{side} ORDER BY id"))]);
        for (int k = 0; k < Kinds.Length; k++)
        {
            Assert.Equal(rows[2 * k], rows[2 * k + 1]);
            // Spark's files in Spark's order by our keys: the same bytes, low bits too.
            LaidOutAlongTheCurve(wh.Table($"k_{Kinds[k].Name}_spark"), ["c", "a"]);
            LaidOutAlongTheCurve(wh.Table($"k_{Kinds[k].Name}_ours"), ["c", "a"]);
        }
    }

    [IcebergSparkFact]
    public void Uuid_and_fixed_columns_are_z_ordered_as_Sparks_by_the_uuids_text()
    {
        using var wh = new Warehouse();
        const string fields = """
            {"id": 1, "name": "id", "required": false, "type": "long"}, {"id": 2, "name": "f", "required": false, "type": "fixed[5]"},
            {"id": 3, "name": "u", "required": false, "type": "uuid"}
            """;
        // uuids sharing their first hex digits (so that later characters decide), some given in upper case; fixed of 5 bytes.
        const string rows = """
            SELECT /*+ REPARTITION(1) */ id,
                   CASE WHEN id % 7 = 0 THEN NULL ELSE unhex(concat('0102', substr(sha1(CAST(id AS STRING)), 1, 6))) END,
                   CASE WHEN id % 9 = 0 THEN NULL
                        ELSE concat(CASE WHEN id % 2 = 0 THEN 'abcd' ELSE 'ABCD' END, substr(sha1(CAST(id AS STRING)), 1, 4), '-1234-4abc-8def-0123456789ab') END
            """;
        wh.Spark([.. ((string[])["spark", "ours"]).SelectMany(side => (string[])[
            $$$"""JCREATE:{"name": "u_{{{side}}}", "schema": {"type": "struct", "schema-id": 0, "fields": [{{{fields}}}]}, "spec": []}""",
            .. Enumerable.Range(0, 5).Select(i => $"INSERT INTO local.db.u_{side} {rows} FROM range({i * 200}, {(i + 1) * 200})")])]);

        wh.Spark("CALL local.system.rewrite_data_files(table => 'db.u_spark', strategy => 'sort', sort_order => 'zorder(u, f, id)', options => map('rewrite-all', 'true'))");
        Polars.CSharp.Iceberg.RewriteDataFiles(wh.Table("u_ours"), zOrderColumns: ["u", "f", "id"]);

        Assert.Equal(SparkRows(wh, "u_spark", "id, hex(f), u"), SparkRows(wh, "u_ours", "id, hex(f), u"));
        Assert.Equal(Counts(wh.Table("u_spark")), Counts(wh.Table("u_ours")));
        LaidOutAlongTheCurve(wh.Table("u_spark"), ["u", "f", "id"]);
        LaidOutAlongTheCurve(wh.Table("u_ours"), ["u", "f", "id"]);
    }
}
