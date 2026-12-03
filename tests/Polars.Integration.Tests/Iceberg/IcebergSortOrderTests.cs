using System.Text;
using System.Text.Json;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.CSharp;
using static Polars.CSharp.Polars;
using static Polars.Integration.Tests.Iceberg.IcebergTwins;

namespace Polars.Integration.Tests.Iceberg;

/// <summary>
/// Sort orders of Iceberg tables at paths by Polars.NET against Spark 4.1 + Iceberg 1.12 (a Hadoop catalog over the
/// warehouse): orders set by our API hold the ids and fields Spark's <c>WRITE ORDERED BY</c> statements give; rows we
/// write into a table Spark sorted are sorted and say so to Spark; our compaction sorts as Spark's <c>sort</c> strategy
/// does; bucket orders sort our rows by Spark's own bucket function, type by type.
/// </summary>
[Trait("Iceberg", "Path")]
public class IcebergSortOrderTests
{
    private sealed record Reading(long id, int? x, string s, DateTimeOffset? ts);

    private sealed record Typed(long id, int? i, long? l, DateOnly? d, DateTimeOffset? ts, DateTime? tn, decimal? dec, string? s, byte[]? b);

    private static IEnumerable<string> Twins(string name, params string[] statements) =>
        [.. statements.Select(s => s.Replace("{t}", $"local.db.{name}_spark")), .. statements.Select(s => s.Replace("{t}", $"local.db.{name}_ours"))];

    private static string Json(Action<Utf8JsonWriter> write)
    {
        using var stream = new MemoryStream();
        using (var w = new Utf8JsonWriter(stream)) write(w);
        return Encoding.UTF8.GetString(stream.ToArray());
    }

    /// <summary>A table's sort orders as JSON, the default one's id, and how many metadata files it has.</summary>
    private static string Orders(string table)
    {
        TableMetadata m = Metadata(table);
        return string.Join("\n", [.. m.SortOrders.Select(o => Json(w => MetadataJson.WriteSortOrder(w, o))), $"default {m.DefaultSortOrderId}",
            $"versions {Directory.GetFiles(Path.Combine(table, "metadata"), "*.metadata.json").Length}"]);
    }

    /// <summary>The live data files of the current snapshot.</summary>
    private static List<ContentFile> DataFiles(string table)
    {
        var fs = new LocalFileSystem(table);
        TableMetadata m = Metadata(table);
        return [.. ManifestReader.ReadList(fs, Relative(m, m.CurrentSnapshot!.ManifestList!))
            .SelectMany(f => ManifestReader.ReadEntries(fs, f with { Path = Relative(m, f.Path) }))
            .Where(static e => e.Status != EntryStatus.Deleted && e.Content == FileContent.Data)];
    }

    /// <summary>A data file's x values in the file's order.</summary>
    private static int?[] Xs(string table, ContentFile file)
    {
        using DataFrame read = DataFrame.ReadParquet(Path.Combine(table, Relative(Metadata(table), file.FilePath)));
        return read["x"].ToArray<int?>();
    }

    /// <summary>x DESC NULLS LAST within each file (and, with <paramref name="disjoint"/>, the files' ranges apart).</summary>
    private static void AssertXDescending(string table, bool disjoint)
    {
        List<(int? First, int? Last)> ranges = [];
        foreach (ContentFile file in DataFiles(table))
        {
            int?[] x = Xs(table, file);
            Assert.Equal(1, file.SortOrderId);
            for (int i = 1; i < x.Length; i++)
                Assert.True(x[i - 1] is null ? x[i] is null : x[i] is null || x[i] <= x[i - 1], $"{Path.GetFileName(file.FilePath)} row {i}: {x[i - 1]} then {x[i]}");
            ranges.Add((x[0], x[^1]));
        }
        if (!disjoint) return;
        // Sorted by where they start: each starts at or below where the one before ended.
        var ordered = ranges.OrderByDescending(static r => r.First ?? int.MinValue).ToList();
        for (int i = 1; i < ordered.Count; i++)
            Assert.True(ordered[i].First is null || ordered[i - 1].Last is not null && ordered[i].First <= ordered[i - 1].Last, $"ranges {ordered[i - 1]} and {ordered[i]} overlap");
    }

    private static string Insert(int from, int count) =>
        $"INSERT INTO {{t}} SELECT id, CASE WHEN id % 17 = 0 THEN NULL ELSE CAST(((id * 7919) % 10007) AS INT) END, CAST(id AS STRING), timestamp_seconds(id * 3600) FROM range({from}, {from + count})";

    [IcebergSparkFact]
    public void Orders_are_set_as_Spark_sets_them()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("o", "CREATE TABLE {t} (id bigint, x int, s string, ts timestamp, st struct<y:int>) USING iceberg TBLPROPERTIES ('format-version'='2')")]);
        wh.Spark(
            "ALTER TABLE local.db.o_spark WRITE ORDERED BY x DESC NULLS FIRST, truncate(2, s)",
            "ALTER TABLE local.db.o_spark WRITE ORDERED BY id",
            "ALTER TABLE local.db.o_spark WRITE ORDERED BY x DESC NULLS FIRST, truncate(2, s)",
            "ALTER TABLE local.db.o_spark WRITE ORDERED BY x DESC NULLS FIRST, truncate(2, s)",
            "ALTER TABLE local.db.o_spark WRITE ORDERED BY days(ts), st.y DESC, hours(ts) ASC NULLS LAST",
            "ALTER TABLE local.db.o_spark WRITE UNORDERED",
            "ALTER TABLE local.db.o_spark WRITE ORDERED BY id");
        string t = wh.Table("o_ours");
        IcebergSortField[] first = [IcebergSortField.Desc("x", nullsFirst: true), IcebergSortField.Asc("s", IcebergTransform.Truncate, 2)];
        Polars.CSharp.Iceberg.SetSortOrder(t, first);
        Polars.CSharp.Iceberg.SetSortOrder(t, [IcebergSortField.Asc("id")]);
        Polars.CSharp.Iceberg.SetSortOrder(t, first);
        Polars.CSharp.Iceberg.SetSortOrder(t, first);
        Polars.CSharp.Iceberg.AlterTable(t, [IcebergChange.SetSortOrder([IcebergSortField.Asc("ts", IcebergTransform.Day), IcebergSortField.Desc("st.y"),
            IcebergSortField.Asc("ts", IcebergTransform.Hour, nullsFirst: false)])]);
        Polars.CSharp.Iceberg.RemoveSortOrder(t);
        Polars.CSharp.Iceberg.SetSortOrder(t, [IcebergSortField.Asc("id")]);
        Assert.Equal(Orders(wh.Table("o_spark")), Orders(t));

        // A column of the order is not dropped (Spark: "Cannot find source column for sort field"); one of an older order is.
        Assert.Contains("Cannot find source column for sort field", string.Join("\n", wh.Spark("E:ALTER TABLE local.db.o_spark DROP COLUMN id")[0]));
        Assert.Contains("is sorted by in the table's sort order", Assert.Throws<IcebergException>(() => Polars.CSharp.Iceberg.DropColumns(t, ["id"])).Message);
        wh.Spark("ALTER TABLE local.db.o_spark DROP COLUMN s");
        Polars.CSharp.Iceberg.DropColumns(t, ["s"]);
        Assert.Equal(Orders(wh.Table("o_spark")), Orders(t));
        // Spark reads our order: its writes into our table are sorted by it and say so.
        wh.Spark("INSERT INTO local.db.o_ours VALUES (3, 1, current_timestamp(), named_struct('y', 1)), (1, 2, current_timestamp(), named_struct('y', 2)), (2, 3, current_timestamp(), named_struct('y', 3))");
        Assert.Equal(["2"], wh.Spark("Q:SELECT CAST(sort_order_id AS STRING) FROM local.db.o_ours.files")[0]);
    }

    [IcebergSparkFact]
    public void Rows_we_write_into_a_table_Spark_sorted_are_sorted_and_Spark_reads_them_so()
    {
        using var wh = new Warehouse();
        wh.Spark("CREATE TABLE local.db.w (id bigint, x int, s string, ts timestamp) USING iceberg TBLPROPERTIES ('format-version'='2')",
            "ALTER TABLE local.db.w WRITE ORDERED BY x DESC NULLS LAST");
        string t = wh.Table("w");
        var random = new Random(3);
        using (DataFrame rows = DataFrame.From<Reading>([.. Enumerable.Range(0, 3000).Select(i => new Reading(i, i % 17 == 0 ? null : random.Next(-5000, 5000),
                   i.ToString(System.Globalization.CultureInfo.InvariantCulture), DateTimeOffset.UnixEpoch.AddMinutes(i)))]))
            rows.WriteIceberg(t);
        AssertXDescending(t, disjoint: true);
        Assert.All(wh.Spark("Q:SELECT CAST(sort_order_id AS STRING) FROM local.db.w.files")[0], static id => Assert.Equal("1", id));
        Assert.Equal(["3000"], wh.Spark("Q:SELECT CAST(count(*) AS STRING) FROM local.db.w")[0]);

        // Spark's own writes and ours, compacted by us: sorted, the rows all there.
        wh.Spark([.. Enumerable.Range(0, 4).Select(i => Insert(10_000 + i * 500, 500).Replace("{t}", "local.db.w"))]);
        Polars.CSharp.Iceberg.RewriteDataFiles(t);
        AssertXDescending(t, disjoint: true);
        Assert.Equal(["5000"], wh.Spark("Q:SELECT CAST(count(*) AS STRING) FROM local.db.w")[0]);
    }

    [IcebergSparkFact]
    public void Compaction_sorts_as_Sparks_sort_strategy_does()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("c",
            "CREATE TABLE {t} (id bigint, x int, s string, ts timestamp) USING iceberg TBLPROPERTIES ('format-version'='2', 'write.target-file-size-bytes'='20000')"),
            .. Enumerable.Range(0, 6).SelectMany(i => Twins("c", Insert(i * 1000, 1000))),
            .. Twins("c", "ALTER TABLE {t} WRITE ORDERED BY x DESC NULLS LAST")]);
        wh.Spark("CALL local.system.rewrite_data_files(table => 'db.c_spark', strategy => 'sort')");
        Polars.CSharp.Iceberg.RewriteDataFiles(wh.Table("c_ours"));

        string Counts(string name)
        {
            IReadOnlyDictionary<string, string> s = Snapshot(wh.Table(name));
            return string.Join(" ", ((string[])["operation", "deleted-data-files", "deleted-records", "added-records", "total-records"]).Select(k => $"{k}={s[k]}"));
        }
        Assert.Equal(Counts("c_spark"), Counts("c_ours"));
        // Spark's files: disjoint ranges, each sorted, order id 1; ours alike.
        AssertXDescending(wh.Table("c_spark"), disjoint: true);
        AssertXDescending(wh.Table("c_ours"), disjoint: true);
        Assert.Equal(wh.Spark("Q:SELECT to_json(struct(*)) FROM local.db.c_spark ORDER BY id")[0], wh.Spark("Q:SELECT to_json(struct(*)) FROM local.db.c_ours ORDER BY id")[0]);
    }

    /// <summary>
    /// Bucket orders, type by type (ascending and descending in turn, then id): the rows we write, and those we compact
    /// (Spark's and ours), lie in every file in the order of Spark's own bucket function (<c>system.bucket</c>), and the
    /// files carry the order's id. A uuid is not compared: Spark sorts it by its text's hash, we by its bytes' (the spec's).
    /// </summary>
    [IcebergSparkFact]
    public void Bucket_orders_sort_our_rows_by_Sparks_bucket_function()
    {
        (string Column, string Type, bool Descending, string Spark)[] columns =
        [
            ("i", "int", false, "CAST((id * 7919) % 100003 - 50000 AS INT)"),
            ("l", "bigint", true, "(id * 104729) % 1000000007 - 500000000"),
            ("d", "date", false, "date_add(DATE '1960-01-01', CAST((id * 37) % 30000 AS INT))"),
            ("ts", "timestamp", true, "TIMESTAMP '1965-01-01 00:00:00' + make_interval(0, 0, 0, 0, 0, 0, CAST((id * 7907) % 900000000 AS DOUBLE) + 0.123456)"),
            ("tn", "timestamp_ntz", false, "TIMESTAMP_NTZ '1965-01-01 00:00:00' + make_interval(0, 0, 0, 0, 0, 0, CAST((id * 6007) % 900000000 AS DOUBLE))"),
            ("dec", "decimal(10,2)", true, "CAST(((id * 3571) % 200001 - 100000) / 100.0 AS DECIMAL(10, 2))"),
            ("s", "string", false, "concat('k', CAST((id * 613) % 5000 AS STRING), CASE WHEN id % 3 = 0 THEN 'é字' ELSE '' END)"),
            ("b", "binary", true, "unhex(lpad(hex((id * 2654435761) % 4294967291), 10, '0'))"),
        ];
        using var wh = new Warehouse();
        wh.Spark([.. columns.SelectMany(c => ((string[])["w", "h"]).SelectMany(t => (string[])[
            $"CREATE TABLE local.db.{t}_{c.Column} (id bigint, v {c.Type}) USING iceberg TBLPROPERTIES ('format-version'='2', 'write.target-file-size-bytes'='20000')",
            $"ALTER TABLE local.db.{t}_{c.Column} WRITE ORDERED BY bucket(8, v) {(c.Descending ? "DESC NULLS LAST" : "ASC NULLS FIRST")}, id"])),
            .. columns.Select(c => $"INSERT INTO local.db.h_{c.Column} SELECT id, CASE WHEN id % 17 = 0 THEN NULL ELSE {c.Spark} END FROM range(0, 1000)")]);

        // Ours: values over decades before and after the epoch, nulls among them.
        var random = new Random(8);
        Typed[] rows = [.. Enumerable.Range(1000, 1500).Select(id => id % 13 == 0
            ? new Typed(id, null, null, null, null, null, null, null, null)
            : new Typed(id, random.Next(-1_000_000, 1_000_000), random.NextInt64(-4_000_000_000_000, 4_000_000_000_000),
                DateOnly.FromDayNumber(DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber + random.Next(-20_000, 20_000)),
                DateTimeOffset.UnixEpoch.AddTicks(random.NextInt64(-20_000_000_000_000_000, 20_000_000_000_000_000) / 10 * 10),
                DateTime.UnixEpoch.AddTicks(random.NextInt64(-20_000_000_000_000_000, 20_000_000_000_000_000) / 10 * 10),
                Math.Round((decimal)(random.NextDouble() * 2_000_000 - 1_000_000), 2), $"k{random.Next(5000)}{(id % 3 == 0 ? "é字" : "")}",
                [.. Enumerable.Range(0, random.Next(0, 6)).Select(_ => (byte)random.Next(256))]))];
        using DataFrame all = DataFrame.From(rows);
        foreach (var c in columns)
        {
            using DataFrame one = all.Select(Col("id"), (c.Column == "dec" ? Col("dec").Cast(DataType.Decimal(10, 2)) : Col(c.Column)).Alias("v"));
            one.WriteIceberg(wh.Table($"w_{c.Column}"));
            one.WriteIceberg(wh.Table($"h_{c.Column}"));
            Polars.CSharp.Iceberg.RewriteDataFiles(wh.Table($"h_{c.Column}"));
        }

        List<string[]> layouts = wh.Spark([.. columns.SelectMany(c => ((string[])["w", "h"]).Select(t =>
            $"Q:SELECT concat_ws('|', _file, CAST(_pos AS STRING), coalesce(CAST(local.system.bucket(8, v) AS STRING), ''), CAST(id AS STRING)) FROM local.db.{t}_{c.Column}"))]);
        for (int k = 0; k < layouts.Count; k++)
        {
            var c = columns[k / 2];
            string table = $"{(k % 2 == 0 ? "w" : "h")}_{c.Column}";
            Assert.Equal(k % 2 == 0 ? 1500 : 2500, layouts[k].Length);
            Assert.All(DataFiles(wh.Table(table)), static f => Assert.Equal(1, f.SortOrderId));
            foreach (IGrouping<string, string[]> file in layouts[k].Select(static l => l.Split('|')).GroupBy(static p => p[0]))
            {
                // The order's key: the bucket (nulls first ascending, last descending), then id.
                (long Bucket, long Id)[] keys = [.. file.OrderBy(static p => long.Parse(p[1], System.Globalization.CultureInfo.InvariantCulture)).Select(p =>
                    (p[2].Length == 0 ? (c.Descending ? long.MaxValue : -1) : (c.Descending ? -1 : 1) * long.Parse(p[2], System.Globalization.CultureInfo.InvariantCulture),
                     long.Parse(p[3], System.Globalization.CultureInfo.InvariantCulture)))];
                for (int i = 1; i < keys.Length; i++)
                    Assert.True(keys[i - 1].CompareTo(keys[i]) <= 0, $"{table} {Path.GetFileName(file.Key)} row {i}: {keys[i - 1]} then {keys[i]}");
            }
        }
    }
}
