using System.Text;
using System.Text.Json;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.CSharp;
using static Polars.Integration.Tests.Iceberg.IcebergTwins;

namespace Polars.Integration.Tests.Iceberg;

/// <summary>
/// Sort orders of Iceberg tables at paths by Polars.NET against Spark 4.1 + Iceberg 1.12 (a Hadoop catalog over the
/// warehouse): orders set by our API hold the ids and fields Spark's <c>WRITE ORDERED BY</c> statements give; rows we
/// write into a table Spark sorted are sorted and say so to Spark; our compaction sorts as Spark's <c>sort</c> strategy
/// does; a bucket order (which we do not apply) leaves our writes and compaction working.
/// </summary>
[Trait("Iceberg", "Path")]
public class IcebergSortOrderTests
{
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

    [Fact]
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

    [Fact]
    public void Rows_we_write_into_a_table_Spark_sorted_are_sorted_and_Spark_reads_them_so()
    {
        using var wh = new Warehouse();
        wh.Spark("CREATE TABLE local.db.w (id bigint, x int, s string, ts timestamp) USING iceberg TBLPROPERTIES ('format-version'='2')",
            "ALTER TABLE local.db.w WRITE ORDERED BY x DESC NULLS LAST");
        string t = wh.Table("w");
        var random = new Random(3);
        using (DataFrame rows = DataFrame.FromColumns(new
               {
                   id = Enumerable.Range(0, 3000).Select(static i => (long)i).ToArray(),
                   x = Enumerable.Range(0, 3000).Select(i => i % 17 == 0 ? (int?)null : random.Next(-5000, 5000)).ToArray(),
                   s = Enumerable.Range(0, 3000).Select(static i => i.ToString(System.Globalization.CultureInfo.InvariantCulture)).ToArray(),
                   ts = Enumerable.Range(0, 3000).Select(static i => (DateTimeOffset?)DateTimeOffset.UnixEpoch.AddMinutes(i)).ToArray(),
               }))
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

    [Fact]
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

    [Fact]
    public void A_bucket_order_leaves_our_writes_unsorted_and_compaction_by_size()
    {
        using var wh = new Warehouse();
        wh.Spark("CREATE TABLE local.db.b (id bigint, x int, s string, ts timestamp) USING iceberg TBLPROPERTIES ('format-version'='2')",
            "ALTER TABLE local.db.b WRITE ORDERED BY bucket(4, id)");
        string t = wh.Table("b");
        Assert.Equal(IcebergTransform.Bucket, Assert.Single(Polars.CSharp.Iceberg.Detail(t).SortOrder).Transform);
        using (DataFrame rows = DataFrame.FromColumns(new { id = new long[] { 3, 1, 2 }, x = new int?[] { 1, 2, 3 }, s = new[] { "c", "a", "b" },
                   ts = new DateTimeOffset?[] { DateTimeOffset.UnixEpoch, DateTimeOffset.UnixEpoch, DateTimeOffset.UnixEpoch } }))
            rows.WriteIceberg(t);
        ContentFile file = Assert.Single(DataFiles(t));
        Assert.Equal(0, file.SortOrderId);
        Assert.Equal([1, 2, 3], Xs(t, file));
        int snapshots = Metadata(t).Snapshots.Count;
        Polars.CSharp.Iceberg.RewriteDataFiles(t);
        Assert.Equal(snapshots, Metadata(t).Snapshots.Count);
        Assert.Equal(["3"], wh.Spark("Q:SELECT CAST(count(*) AS STRING) FROM local.db.b")[0]);
    }
}
