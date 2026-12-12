using System.Text.Json;
using Polars.CSharp;
using Polars.Integration.Tests.Fixtures;
using static Polars.CSharp.Polars;

namespace Polars.Integration.Tests;

/// <summary>
/// Managed tables with UniForm Iceberg (IcebergCompatV3) on an open-source Unity Catalog 0.7 server, created and
/// written by the kernel alone: as with Delta Spark, each commit carries its Iceberg metadata, which the catalog
/// records (it refuses a commit of such a table without) and serves through its Iceberg REST API. The oracle is the
/// Delta table read through the catalog.
/// </summary>
[Trait("DeltaKernel", "UnityManaged")]
public class UnityUniformTests(UnityCatalogFixture uc) : IClassFixture<UnityCatalogFixture>
{
    private sealed record Row(long id, string s, string p);

    private static Dictionary<string, string> UniformV3 => new()
    {
        ["delta.enableIcebergCompatV3"] = "true",
        ["delta.universalFormat.enabledFormats"] = "iceberg",
    };

    /// <summary>The catalog's <c>uniform.iceberg</c> record of a table, and the table's latest version.</summary>
    private (string MetadataLocation, long Converted, long Latest) Uniform(string catalog, string name = "t")
    {
        using var http = new HttpClient();
        using JsonDocument state = JsonDocument.Parse(http.GetStringAsync($"{uc.Url}/api/2.1/unity-catalog/delta/v1/catalogs/{catalog}/schemas/s/tables/{name}").Result);
        JsonElement iceberg = state.RootElement.GetProperty("uniform").GetProperty("iceberg");
        return (iceberg.GetProperty("metadata-location").GetString()!, iceberg.GetProperty("converted-delta-version").GetInt64(),
            state.RootElement.GetProperty("latest-table-version").GetInt64());
    }

    private static string Rows(DataFrame df) =>
        string.Join(" ", Enumerable.Range(0, (int)df.Height).Select(i => $"({df["id"][i]}, {df["s"][i]}, {df["p"][i]})"));

    /// <summary>Asserts the Iceberg table (by the catalog's pointer, and through its Iceberg REST API) reads the Delta table's rows.</summary>
    private void AssertIcebergReadsTheTable(UnityCatalog client, string catalog)
    {
        var (location, converted, latest) = Uniform(catalog);
        Assert.Equal(latest, converted);
        string expected;
        using (DataFrame delta = client.ScanCatalogTable(catalog, "s", "t").Sort("id").Collect()) expected = Rows(delta);
        using (DataFrame byPointer = LazyFrame.ScanIceberg(new Uri(location).LocalPath).Sort("id").Collect())
            Assert.Equal(expected, Rows(byPointer));
        using var rest = new IcebergRestCatalog($"{uc.Url}/api/2.1/unity-catalog/iceberg", warehouse: catalog);
        using (DataFrame byRest = rest.ScanTable(["s"], "t").Sort("id").Collect())
            Assert.Equal(expected, Rows(byRest));
    }

    [Fact]
    public async Task CreatedHere_EachCommitCarriesItsIcebergMetadata_AndIcebergReadersReadTheTable()
    {
        string catalog = await uc.NewCatalogAsync();
        using var client = new UnityCatalog(uc.Url, "");
        using (PolarsSchema schema = PolarsSchema.From<Row>())
            client.CreateCatalogTable(catalog, "s", "t", schema, partitionBy: ["p"], properties: UniformV3);

        // Version 0: the table's first Iceberg metadata, registered with it (no snapshot yet).
        var (first, converted, _) = Uniform(catalog);
        Assert.Equal(0, converted);
        Assert.Contains("/metadata/00000-", first);
        using (JsonDocument m = JsonDocument.Parse(File.ReadAllText(new Uri(first).LocalPath)))
        {
            Assert.Equal(3, m.RootElement.GetProperty("format-version").GetInt32());
            Assert.Equal(0, m.RootElement.GetProperty("snapshots").GetArrayLength());
        }

        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", "x"), new(2, "b", "x"), new(3, "c", "y z%")]))
            rows.Lazy().SinkCatalogTable(client, catalog, "s", "t");
        AssertIcebergReadsTheTable(client, catalog);
        AssertMark(catalog); // a commit that assigns row ids
        client.DeleteCatalogRecords(catalog, "s", "t", Col("id") == 1);                                     // a deletion vector
        AssertIcebergReadsTheTable(client, catalog);
        client.UpdateCatalogRecords(catalog, "s", "t", Col("id") == 3, new Dictionary<string, Expr> { ["s"] = Lit("C") });
        AssertIcebergReadsTheTable(client, catalog);
        using (DataFrame more = DataFrame.From<Row>([new(4, "d", "y z%")])) more.Lazy().SinkCatalogTable(client, catalog, "s", "t");
        client.DeleteCatalogRecords(catalog, "s", "t", Col("p") == "y z%");                                 // whole files, escaped partition
        AssertIcebergReadsTheTable(client, catalog);

        // One Iceberg metadata file per commit, numbered on from 00000; one snapshot per commit that changed files.
        AssertMark(catalog);
        var (last, version, _) = Uniform(catalog);
        Assert.Contains($"/metadata/{version:D5}-", last);
        using (JsonDocument m = JsonDocument.Parse(File.ReadAllText(new Uri(last).LocalPath)))
        {
            Assert.Equal(version, m.RootElement.GetProperty("last-sequence-number").GetInt64());
            Assert.Equal([.. Enumerable.Range(1, (int)version).Select(v => (long)v)],
                m.RootElement.GetProperty("snapshots").EnumerateArray().Select(s => s.GetProperty("sequence-number").GetInt64()));
        }
    }

    private const string SparkV3 = "'delta.universalFormat.enabledFormats'='iceberg','delta.enableIcebergCompatV3'='true'";

    /// <summary>Runs statements in Spark 4.1 with Delta's Iceberg converter, the catalog Spark's catalog of its name.</summary>
    private List<string[]> Spark(string catalog, params string[] statements) =>
        IcebergOracles.Spark("delta_uniform.py", $"uc={uc.Url}", [$"UC:{catalog}", .. statements]);

    /// <summary>
    /// What two converters must agree on in a table's Iceberg metadata (ids, names and locations aside): the format,
    /// sequence numbers, properties Delta's converter sets, the schemas, the spec, and per snapshot its operation and
    /// row counts. The next row id is left out (Delta's converter sets it from the high water mark; the kernel keeps
    /// the spec's rule): see <see cref="NextRowId"/>.
    /// </summary>
    private static string[] Comparable(string metadataLocation)
    {
        using JsonDocument m = JsonDocument.Parse(File.ReadAllText(new Uri(metadataLocation).LocalPath));
        JsonElement root = m.RootElement;
        JsonElement properties = root.GetProperty("properties");
        string Property(string name) => properties.TryGetProperty(name, out JsonElement v) ? v.GetString()! : "(none)";
        List<string> facts =
        [
            $"format-version {root.GetProperty("format-version")}",
            $"last-sequence-number {root.GetProperty("last-sequence-number")}",
            $"last-column-id {root.GetProperty("last-column-id")}",
            $"current-schema-id {root.GetProperty("current-schema-id")}",
            $"metadata-log {root.GetProperty("metadata-log").GetArrayLength()}",
            .. ((string[])["delta-version", "base-delta-version", "delta-high-water-mark", "delta-timestamp", "write.parquet.compression-codec",
                "schema.name-mapping.default"]).Select(p => $"property {p} {Property(p)}"),
            .. root.GetProperty("schemas").EnumerateArray().Select(s => $"schema {s.GetProperty("schema-id")} {s.GetProperty("fields").GetRawText()}"),
            $"specs {root.GetProperty("partition-specs").GetRawText()}",
        ];
        foreach (JsonElement snapshot in root.GetProperty("snapshots").EnumerateArray())
        {
            JsonElement summary = snapshot.GetProperty("summary");
            string Count(string name) => summary.TryGetProperty(name, out JsonElement v) ? v.GetString()! : "-";
            facts.Add($"snapshot {snapshot.GetProperty("sequence-number")} {Count("operation")} added-records {Count("added-records")} " +
                      $"deleted-records {Count("deleted-records")} total-records {Count("total-records")} " +
                      $"total-position-deletes {Count("total-position-deletes")} added-dvs {Count("added-dvs")} removed-dvs {Count("removed-dvs")}");
        }
        return [.. facts];
    }

    private static void AssertSame(string[] sparks, string[] ours)
    {
        for (int i = 0; i < Math.Min(sparks.Length, ours.Length); i++)
        {
            if (sparks[i] != ours[i]) Assert.Fail($"Spark's: {sparks[i]}\nours:    {ours[i]}");
        }
        Assert.Equal(sparks.Length, ours.Length);
    }

    /// <summary>Asserts the Iceberg metadata holds Delta's row id high water mark (as the log has it), its next row id above it.</summary>
    private void AssertMark(string catalog)
    {
        var (last, version, _) = Uniform(catalog);
        string metadata = new Uri(last).LocalPath;
        var log = new Kaminari.Seseragi.Lakehouse.Engine.LocalFileSystem(metadata[..metadata.IndexOf("/metadata/", StringComparison.Ordinal)]);
        long mark = LongRange(version).Select(v => Kaminari.Seseragi.Lakehouse.Delta.Actions.ActionParser.ParseFile(log, Kaminari.Seseragi.Lakehouse.Delta.Log.LogFile.CommitPath(v))!
                .OfType<Kaminari.Seseragi.Lakehouse.Delta.Actions.DomainMetadataAction>().LastOrDefault(d => d.Domain == Kaminari.Seseragi.Lakehouse.Delta.RowTracking.Domain))
            .Where(d => d is not null).Select(d => Kaminari.Seseragi.Lakehouse.Delta.RowTracking.HighWaterMark(d!)!.Value).First();
        using JsonDocument m = JsonDocument.Parse(File.ReadAllText(metadata));
        Assert.Equal(mark.ToString(), m.RootElement.GetProperty("properties").GetProperty("delta-high-water-mark").GetString());
        Assert.True(m.RootElement.GetProperty("next-row-id").GetInt64() >= mark + 1);
    }

    /// <summary>Versions from <paramref name="latest"/> down to 0.</summary>
    private static IEnumerable<long> LongRange(long latest)
    {
        for (long v = latest; v >= 0; v--) yield return v;
    }

    private static long NextRowId(string metadataLocation)
    {
        using JsonDocument m = JsonDocument.Parse(File.ReadAllText(new Uri(metadataLocation).LocalPath));
        return m.RootElement.GetProperty("next-row-id").GetInt64();
    }

    private static string RowsOf(DataFrame df) => string.Join(" ", Enumerable.Range(0, (int)df.Height).Select(i => $"({df["id"][i]}, {df["s"][i]}, {df["p"][i]})"));

    [IcebergSparkFact]
    public async Task SparksAndOurs_TheSameChanges_GiveTheSameIcebergMetadata_AndEachConvertsOnTheOthers()
    {
        string catalog = await uc.NewCatalogAsync();
        using var client = new UnityCatalog(uc.Url, "");
        using (PolarsSchema schema = PolarsSchema.From<Row>())
            client.CreateCatalogTable(catalog, "s", "t", schema, partitionBy: ["p"], properties: UniformV3);
        string spark = $"{catalog}.s.spark";
        Spark(catalog, $"CREATE TABLE {spark} (id BIGINT, s STRING, p STRING) USING delta PARTITIONED BY (p) TBLPROPERTIES ({SparkV3})");
        AssertSame(Comparable(Uniform(catalog, "spark").MetadataLocation), Comparable(Uniform(catalog).MetadataLocation));

        // The same changes: an insert, a row deleted (a deletion vector), a row updated, a partition deleted. Spark's
        // insert runs as one task, so that it writes one file a partition, as the kernel does.
        Spark(catalog,
            $"INSERT INTO {spark} SELECT /*+ COALESCE(1) */ * FROM VALUES (1L, 'a', 'x'), (2L, 'b', 'x'), (3L, 'c', 'y z%') AS v(id, s, p)",
            $"DELETE FROM {spark} WHERE id = 1",
            $"UPDATE {spark} SET s = 'B' WHERE id = 2",
            $"DELETE FROM {spark} WHERE p = 'y z%'");
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", "x"), new(2, "b", "x"), new(3, "c", "y z%")]))
            rows.Lazy().SinkCatalogTable(client, catalog, "s", "t");
        client.DeleteCatalogRecords(catalog, "s", "t", Col("id") == 1);
        client.UpdateCatalogRecords(catalog, "s", "t", Col("id") == 2, new Dictionary<string, Expr> { ["s"] = Lit("B") });
        client.DeleteCatalogRecords(catalog, "s", "t", Col("p") == "y z%");
        string sparks = Uniform(catalog, "spark").MetadataLocation, ours = Uniform(catalog).MetadataLocation;
        AssertSame(Comparable(sparks), Comparable(ours));
        Assert.True(NextRowId(ours) >= NextRowId(sparks));

        // Each converts on the other's Iceberg metadata: Spark writes the kernel's table, the kernel Spark's.
        Spark(catalog, $"INSERT INTO {catalog}.s.t VALUES (5, 'e', 'x')", $"DELETE FROM {catalog}.s.t WHERE id = 2");
        using (DataFrame more = DataFrame.From<Row>([new(5, "e", "x")])) more.Lazy().SinkCatalogTable(client, catalog, "s", "spark");
        client.DeleteCatalogRecords(catalog, "s", "spark", Col("id") == 2);
        foreach (string name in (string[])["t", "spark"])
        {
            var (location, converted, latest) = Uniform(catalog, name);
            Assert.Equal(latest, converted);
            string expected;
            using (DataFrame delta = client.ScanCatalogTable(catalog, "s", name).Sort("id").Collect()) expected = RowsOf(delta);
            Assert.Equal("(5, e, x)", expected);
            using (DataFrame byKernel = LazyFrame.ScanIceberg(new Uri(location).LocalPath).Sort("id").Collect()) Assert.Equal(expected, RowsOf(byKernel));
            Assert.Equal(["""{"id":5,"s":"e","p":"x"}"""], Spark(catalog, $"ICE:{new Uri(location).LocalPath}")[0]);
        }
    }

    private sealed record Widened(long id, string s, string p, string extra);

    [Fact]
    public async Task Replaced_TheIcebergTableLosesItsRows_AndGetsTheNewSchema()
    {
        string catalog = await uc.NewCatalogAsync();
        using var client = new UnityCatalog(uc.Url, "");
        using (PolarsSchema schema = PolarsSchema.From<Row>())
            client.CreateCatalogTable(catalog, "s", "t", schema, partitionBy: ["p"], properties: UniformV3);
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", "x"), new(2, "b", "y")])) rows.Lazy().SinkCatalogTable(client, catalog, "s", "t");

        // As Spark's REPLACE with the same partition columns: every file removed, a new schema.
        using (PolarsSchema widened = PolarsSchema.From<Widened>())
            client.ReplaceCatalogTable(catalog, "s", "t", widened, partitionBy: ["p"], properties: UniformV3);
        var (location, converted, latest) = Uniform(catalog);
        Assert.Equal(latest, converted);
        using (JsonDocument m = JsonDocument.Parse(File.ReadAllText(new Uri(location).LocalPath)))
        {
            JsonElement root = m.RootElement;
            Assert.Equal("delete", root.GetProperty("snapshots").EnumerateArray().Last().GetProperty("summary").GetProperty("operation").GetString());
            Assert.Equal(["id", "s", "p", "extra"], root.GetProperty("schemas").EnumerateArray().Last().GetProperty("fields").EnumerateArray()
                .Select(f => f.GetProperty("name").GetString()));
        }
        using (DataFrame empty = LazyFrame.ScanIceberg(new Uri(location).LocalPath).Collect()) Assert.Equal(0, empty.Height);
        using (DataFrame more = DataFrame.From<Widened>([new(3, "c", "x", "e")])) more.Lazy().SinkCatalogTable(client, catalog, "s", "t");
        using (DataFrame read = LazyFrame.ScanIceberg(new Uri(Uniform(catalog).MetadataLocation).LocalPath).Collect())
        {
            Assert.Equal(1, read.Height);
            Assert.Equal("e", read["extra"][0]);
        }
    }

    [Fact]
    public async Task UniformV2_OnAManagedTable_IsRefused()
    {
        string catalog = await uc.NewCatalogAsync();
        using var client = new UnityCatalog(uc.Url, "");
        using PolarsSchema schema = PolarsSchema.From<Row>();
        var e = Assert.ThrowsAny<Exception>(() => client.CreateCatalogTable(catalog, "s", "t", schema,
            properties: new() { ["delta.enableIcebergCompatV2"] = "true", ["delta.universalFormat.enabledFormats"] = "iceberg" }));
        Assert.Contains("IcebergCompatV", e.Message);
    }
}
