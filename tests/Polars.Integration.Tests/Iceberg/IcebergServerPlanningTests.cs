using Kaminari.Seseragi.Lakehouse.Iceberg;
using Polars.CSharp;
using Polars.Integration.Tests.Fixtures;
using static Polars.CSharp.Polars;

namespace Polars.Integration.Tests.Iceberg;

/// <summary>
/// Tables whose catalog plans their scans (<c>scan-planning-mode</c> <c>server</c>) on Iceberg's own REST test server,
/// planning asynchronously in plan tasks of two files (<see cref="IcebergPlanningFixture"/>): what the catalog plans is
/// read as what the client plans from the same metadata (partitions of each transform, position deletes, deletion
/// vectors, filters, time travel), the filters reach the catalog and the files it plans out are not read, and deletes,
/// updates and merges plan their files through it. Tables made by Spark (4.1, Iceberg 1.12).
/// </summary>
[Trait("Iceberg", "Rest")]
public class IcebergServerPlanningTests(IcebergPlanningFixture server) : IClassFixture<IcebergPlanningFixture>
{
    private sealed record Change(long id, string s);

    private IcebergRestCatalog Catalog() => new(server.Url);

    private static string NewNamespace() => $"n{Guid.NewGuid():N}"[..12];

    /// <summary>Rows as sorted text (id first), for comparing reads.</summary>
    private static string[] Rows(DataFrame frame)
    {
        using DataFrame sorted = frame.Sort("id");
        frame.Dispose();
        var columns = sorted.Columns.Select(c => sorted[c]).ToArray();
        return [.. Enumerable.Range(0, (int)sorted.Height).Select(i => string.Join("|", columns.Select(c => c[i]?.ToString() ?? "null")))];
    }

    /// <summary>A partitioned v2 table of six files over four Spark writes, with position deletes, and a v3 one with a deletion vector.</summary>
    private (string Ns, string Metadata, string V3Metadata) Tables(IcebergRestCatalog catalog)
    {
        string ns = NewNamespace();
        server.Spark(
            $"CREATE NAMESPACE rest.{ns}",
            $"CREATE TABLE rest.{ns}.t (id BIGINT, s STRING, d DATE, ts TIMESTAMP, dec DECIMAL(9,2)) USING iceberg PARTITIONED BY (days(ts), bucket(4, id), truncate(1, s)) "
            + "TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read')",
            $"INSERT INTO rest.{ns}.t VALUES (1, 'a', DATE '2026-01-01', TIMESTAMP '2026-01-01 01:00:00', 1.10), (2, 'b', DATE '2026-01-01', TIMESTAMP '2026-01-01 02:00:00', 2.20)",
            $"INSERT INTO rest.{ns}.t VALUES (3, 'a', DATE '2026-01-02', TIMESTAMP '2026-01-02 01:00:00', 3.30), (4, null, DATE '2026-01-02', TIMESTAMP '2026-01-02 05:00:00', 12.34)",
            $"INSERT INTO rest.{ns}.t VALUES (5, 'c', DATE '2026-01-03', TIMESTAMP '2026-01-03 01:00:00', -1.50)",
            $"INSERT INTO rest.{ns}.t VALUES (6, 'ab', DATE '2026-01-03', TIMESTAMP '2026-01-03 23:00:00', 0.01), (7, 'ac', DATE '2026-01-04', TIMESTAMP '2026-01-04 00:00:00', 7.70)",
            $"DELETE FROM rest.{ns}.t WHERE id = 3",
            $"UPDATE rest.{ns}.t SET s = 'U' WHERE id = 5",
            $"CREATE TABLE rest.{ns}.v3 (id BIGINT, s STRING) USING iceberg TBLPROPERTIES ('format-version'='3', 'write.delete.mode'='merge-on-read')",
            $"INSERT INTO rest.{ns}.v3 SELECT /*+ COALESCE(1) */ * FROM VALUES (1L, 'a'), (2L, 'b'), (3L, 'c') AS v(id, s)",
            $"DELETE FROM rest.{ns}.v3 WHERE id = 2");
        return (ns, catalog.Detail([ns], "t").MetadataLocation!, catalog.Detail([ns], "v3").MetadataLocation!);
    }

    [PlanningSparkFact]
    public async Task Scans_the_catalog_plans_read_what_planning_from_the_metadata_reads()
    {
        using IcebergRestCatalog catalog = Catalog();
        var (ns, metadata, v3) = Tables(catalog);
        int before = (await server.PlannedScansAsync()).Length;

        string[] planned = Rows(catalog.ReadTable([ns], "t"));
        Assert.Equal(Rows(DataFrame.ReadIceberg(metadata)), planned);
        Assert.Equal(6, planned.Length);
        Assert.Contains(planned, r => r.StartsWith("5|U|", StringComparison.Ordinal));
        Assert.DoesNotContain(planned, r => r.StartsWith("3|", StringComparison.Ordinal));
        Assert.Equal(["1|a", "3|c"], Rows(catalog.ReadTable([ns], "v3")));
        Assert.Equal(Rows(DataFrame.ReadIceberg(v3)), Rows(catalog.ReadTable([ns], "v3")));
        Assert.True((await server.PlannedScansAsync()).Length > before, "the catalog planned the scans");
    }

    public static TheoryData<string, Expr> Filters => new()
    {
        { "id", Col("id") == 4L },
        { "range", (Col("id") > 1L) & (Col("id") <= 6L) },
        { "date", Col("d") >= Lit(new DateOnly(2026, 1, 3)) },
        { "timestamp", Col("ts") < Lit(new DateTime(2026, 1, 2, 3, 0, 0)).Cast(DataType.Datetime(TimeUnit.Microseconds, "UTC")) },
        { "decimal", Col("dec") == Lit(12.34m) },
        { "starts-with", Col("s").Str.StartsWith("a") },
        { "in", Col("id").IsIn(Lit(new[] { 1L, 6L, 9L })) },
        { "is-null", Col("s").IsNull() },
        { "or", (Col("id") < 2L) | (Col("s") == "ac") },
        { "not", !(Col("id") == 2L) },
    };

    [PlanningTheory]
    [MemberData(nameof(Filters))]
    public void Filtered_scans_the_catalog_plans_keep_the_rows_planning_from_the_metadata_keeps(string what, Expr filter)
    {
        using IcebergRestCatalog catalog = Catalog();
        var (ns, metadata, _) = server.Once("tables", () => Tables(catalog));
        string[] expected = Rows(LazyFrame.ScanIceberg(metadata).Filter(filter).Collect());
        Assert.True(expected.Length > 0, what);
        Assert.Equal(expected, Rows(catalog.ScanTable([ns], "t").Filter(filter).Collect()));
    }

    [PlanningSparkFact]
    public async Task The_catalog_plans_with_the_filter_and_files_it_plans_out_are_not_read()
    {
        using IcebergRestCatalog catalog = Catalog();
        var (ns, metadata, _) = Tables(catalog);
        // A data file without id 7, damaged: a read of id 7 plans it out at the catalog, so it is not read.
        using DataFrame files = LazyFrame.ScanIceberg(metadata, includePathColumn: "file").Select(Col("id"), Col("file")).Collect();
        string damaged = files["file"].ToArray<string>().Distinct().First(f => !files.Filter(Col("file") == f)["id"].ToArray<long>().Contains(7));
        File.WriteAllBytes(new Uri(damaged).IsAbsoluteUri ? new Uri(damaged).LocalPath : damaged, "not parquet"u8.ToArray());
        int before = (await server.PlannedScansAsync()).Length;

        using (DataFrame seven = catalog.ScanTable([ns], "t").Filter(Col("id") == 7L).Select(Col("id"), Col("s")).Collect())
            Assert.Equal(["7|ac"], Rows(seven.Clone()));
        // Java logs the filter it planned with, its literals hidden: this read's plan.
        Assert.Contains((await server.PlannedScansAsync())[before..], l => l.Contains("with filter id = (1-digit-int)", StringComparison.Ordinal));
        Assert.ThrowsAny<Exception>(() => catalog.ReadTable([ns], "t"));
    }

    [PlanningSparkFact]
    public async Task Time_travel_plans_the_snapshot_asked_for()
    {
        using IcebergRestCatalog catalog = Catalog();
        var (ns, _, _) = Tables(catalog);
        long first = long.Parse(server.Spark($"Q:SELECT CAST(snapshot_id AS STRING) FROM rest.{ns}.t.snapshots ORDER BY committed_at LIMIT 1")[0][0],
            System.Globalization.CultureInfo.InvariantCulture);
        Assert.Equal(["1", "2"], Rows(catalog.ScanTable([ns], "t", snapshotId: first).Select(Col("id")).Collect()));

        // A column renamed since: the old snapshot is read (and its filter planned) by its own schema.
        server.Spark($"ALTER TABLE rest.{ns}.t RENAME COLUMN s TO s2");
        int before = (await server.PlannedScansAsync()).Length;
        Assert.Equal(["2|b"], Rows(catalog.ScanTable([ns], "t", snapshotId: first).Filter(Col("s") == "b").Select(Col("id"), Col("s")).Collect()));
        Assert.Contains((await server.PlannedScansAsync())[before..], l => l.Contains($"snapshot {first} ", StringComparison.Ordinal)
                                                                        && l.Contains("with filter s = ", StringComparison.Ordinal));
        Assert.Contains("s2", catalog.ScanTable([ns], "t").Collect().Columns);
    }

    [PlanningSparkFact]
    public async Task Deletes_updates_and_merges_plan_their_files_through_the_catalog()
    {
        using IcebergRestCatalog catalog = Catalog();
        var (ns, _, _) = Tables(catalog);
        int before = (await server.PlannedScansAsync()).Length;

        catalog.Delete([ns], "t", Col("id") == 1L);
        catalog.Update([ns], "t", Col("id") == 2L, new Dictionary<string, Expr> { ["s"] = Lit("B") });
        using (DataFrame changes = DataFrame.From<Change>([new(6, "AB"), new(9, "new")]))
            catalog.MergeTable([ns], "t", changes, ["id"]).WhenMatchedUpdate(set: s => s.Set("s", m => m.Source("s"))).WhenNotMatchedInsert(set: s => s.Set("id", m => m.Source("id")).Set("s", m => m.Source("s"))).Execute();
        int planned = (await server.PlannedScansAsync()).Length - before;

        Assert.Equal(["2|B", "4|null", "5|U", "6|AB", "7|ac", "9|new"], Rows(catalog.ScanTable([ns], "t").Select(Col("id"), Col("s")).Collect()));
        Assert.Equal(["2|B", "4|null", "5|U", "6|AB", "7|ac", "9|new"],
            server.Spark($"Q:SELECT concat_ws('|', CAST(id AS STRING), coalesce(s, 'null')) FROM rest.{ns}.t ORDER BY id")[0]);
        Assert.True(planned >= 3, $"each change planned its files through the catalog ({planned} plans)");
    }
}

/// <summary>
/// A theory that runs only where the planning server can be compiled (see <see cref="IcebergPlanningFixture"/>); it
/// starts Spark too, so it is off unless <see cref="SparkTests.Enabled"/>.
/// </summary>
public sealed class PlanningTheoryAttribute : TheoryAttribute
{
    public PlanningTheoryAttribute() =>
        Skip = IcebergOracles.SparkSkipReason ?? (IcebergPlanningFixture.Available ? null : "No javac to compile the planning server with.");
}
