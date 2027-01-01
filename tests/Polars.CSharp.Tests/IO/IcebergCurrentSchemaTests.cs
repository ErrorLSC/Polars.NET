using Kaminari.Seseragi.Lakehouse.Storage;
using System.Text;
using System.Text.Json;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Polars.NET.Core.Iceberg;
using Polars.NET.Core.Storage;
using Polars.TestSupport;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;

namespace Polars.CSharp.Tests;

/// <summary>
/// Snapshots, tags and times read in the table's current schema (<c>useCurrentSchema</c>): the snapshot's rows, its
/// deletes applied, under the columns' names and types of today, exactly as a branch at the same snapshot is read; the
/// same with filters, which prune files by the current names; and without the option, by the snapshot's own schema.
/// </summary>
public class IcebergCurrentSchemaTests
{
    private sealed record Point(int a, string b);

    private sealed record Row(long id, string part, int n, string gone, string again, Point s);

    private sealed record Small(long id, string part);

    private static TableMetadata Metadata(string table) => MetadataFiles.Load(new LocalFileSystem(table)).Metadata;

    private static string[] Lines(DataFrame read)
    {
        using DataFrame sorted = read.Sort(Col("id"));
        return Encoding.UTF8.GetString(sorted.WriteJsonMemory(JsonFormat.JsonLines)).Split('\n', StringSplitOptions.RemoveEmptyEntries);
    }

    private static string[] Rows(LazyFrame scan)
    {
        using (scan)
        using (DataFrame read = scan.Collect()) return Lines(read);
    }

    /// <summary>The ways to pick the snapshot tagged v1 (the branch b1 is at it too).</summary>
    private static (long? Id, string Reference, DateTimeOffset? AsOf)[] Selectors(TableMetadata m)
    {
        long id = m.Refs["v1"].SnapshotId;
        return [(null, "b1", null), (null, "v1", null), (id, null, null), (null, null, DateTimeOffset.FromUnixTimeMilliseconds(m.FindSnapshot(id).TimestampMs))];
    }

    /// <summary>
    /// Rows 1 (a), 2 (b) and 4 (a) in files of their partitions, a row deleted by a delete file, tagged v1 (branch b1);
    /// then every kind of column change, and a row written in the new schema.
    /// </summary>
    private static string Evolved(TempDirectory dir, string format)
    {
        string table = Path.Combine(dir.Path, "t");
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", 10, "x1", "y1", new(1, "p")), new(2, "b", 20, "x2", "y2", new(2, "q")), new(3, "a", 30, "x3", "y3", new(3, "r")),
            new(4, "a", 40, "x4", "y4", new(4, "s"))]))
            rows.WriteIceberg(table, partitionBy: [IcebergPartitionField.Identity("part")],
                properties: new Dictionary<string, string> { ["format-version"] = "3", ["write.format.default"] = format, ["write.delete.mode"] = "merge-on-read" });
        Iceberg.Delete(table, Col("id") == 3);
        Iceberg.AlterTable(table, [IcebergChange.CreateTag("v1"), IcebergChange.CreateBranch("b1")]);
        Iceberg.AlterTable(table,
        [
            IcebergChange.RenameColumn("part", "area"), IcebergChange.RenameColumn("s.a", "x"), IcebergChange.ChangeColumnType("n", DataType.Int64),
            IcebergChange.DropColumn("gone"), IcebergChange.DropColumn("again"),
        ]);
        Iceberg.AlterTable(table,
        [
            IcebergChange.AddColumn("again", DataType.String), IcebergChange.AddColumn("extra", DataType.Int32, defaultValue: 7), IcebergChange.AddColumn("note", DataType.String),
        ]);
        using DataFrame more = DataFrame.FromColumns(new { id = new long[] { 5 }, area = new[] { "b" }, n = new[] { 5_000_000_000 }, note = new[] { "new" } });
        more.WriteIceberg(table);
        return table;
    }

    [Theory]
    [InlineData("parquet", false)]
    [InlineData("parquet", true)]
    [InlineData("avro", false)]
    [InlineData("orc", false)]
    public async Task A_snapshot_a_tag_and_a_time_are_read_in_the_current_schema_as_a_branch_is(string format, bool async)
    {
        using var dir = new TempDirectory("iceberg-current-schema-");
        string table = Evolved(dir, format);
        string[] now =
        [
            """{"id":1,"area":"a","n":10,"s":{"x":1,"b":"p"},"again":null,"extra":7,"note":null}""",
            """{"id":2,"area":"b","n":20,"s":{"x":2,"b":"q"},"again":null,"extra":7,"note":null}""",
            """{"id":4,"area":"a","n":40,"s":{"x":4,"b":"s"},"again":null,"extra":7,"note":null}""",
        ];
        string[] then =
        [
            """{"id":1,"part":"a","n":10,"gone":"x1","again":"y1","s":{"a":1,"b":"p"}}""",
            """{"id":2,"part":"b","n":20,"gone":"x2","again":"y2","s":{"a":2,"b":"q"}}""",
            """{"id":4,"part":"a","n":40,"gone":"x4","again":"y4","s":{"a":4,"b":"s"}}""",
        ];
        foreach (var (id, reference, asOf) in Selectors(Metadata(table)))
        {
            LazyFrame scan = async
                ? await LazyFrame.ScanIcebergAsync(table, id, reference, asOf, useCurrentSchema: true)
                : LazyFrame.ScanIceberg(table, id, reference, asOf, useCurrentSchema: true);
            Assert.Equal(DataType.Int64, scan.Schema["n"]);
            Assert.Equal(now, Rows(scan));
            using DataFrame read = DataFrame.ReadIceberg(table, id, reference, asOf, useCurrentSchema: true);
            Assert.Equal(now, Lines(read));
            // Without the option: a branch by the current schema, the others by their snapshot's.
            Assert.Equal(reference == "b1" ? now : then, Rows(LazyFrame.ScanIceberg(table, id, reference, asOf)));
        }
        // The current snapshot is read in the current schema either way.
        Assert.Equal([.. now, """{"id":5,"area":"b","n":5000000000,"s":null,"again":null,"extra":7,"note":"new"}"""], Rows(LazyFrame.ScanIceberg(table, useCurrentSchema: true)));
        Assert.Equal(Rows(LazyFrame.ScanIceberg(table)), Rows(LazyFrame.ScanIceberg(table, useCurrentSchema: true)));
    }

    public static TheoryData<string, Expr, long[], int> Filters => new()
    {
        { "renamed partition column", Col("area") == "b", [2], 1 },
        { "widened column, a value of the wide type", Col("n") > 4_000_000_000L, [], 0 },
        { "widened column", Col("n") >= 40L, [4], 1 },
        { "renamed nested field", Col("s").Struct.Field("x") == 2, [2], -1 },
        { "added column by its default", Col("extra") == 7, [1, 2, 4], 2 },
        { "added again: not the old values", Col("again") == "y1", [], -1 },
        { "added again: null", Col("again").IsNull(), [1, 2, 4], 2 },
    };

    [Theory]
    [MemberData(nameof(Filters), DisableDiscoveryEnumeration = true)]
    public void Filters_name_the_current_columns_and_prune_the_snapshots_files(string what, Expr filter, long[] ids, int files)
    {
        using var dir = new TempDirectory("iceberg-current-schema-");
        string table = Evolved(dir, "parquet");
        foreach (var (id, reference, asOf) in Selectors(Metadata(table)))
        {
            List<int> read = [];
            using var scan = new LazyFrame(IcebergKernelScan.Scan(new LocalFileSystem(table), null, id, reference, asOf, null, path => StorageLocations.Combine(table, path),
                CloudArgs.Local, table, r => read.Add(r.DataFiles), useCurrentSchema: true));
            using DataFrame rows = scan.Filter(filter).Select(Col("id")).Sort("id").Collect();
            Assert.Equal(ids, rows["id"].ToArray<long>());
            // -1: how many files are read is not told by the schema alone (metrics of nested fields, a file without the column).
            if (files >= 0) Assert.True(read is [var n] && n == files, $"{what}: {string.Join(", ", read)} files read, not {files}");
        }
    }

    [Fact]
    public void A_snapshot_partitioned_by_a_column_dropped_since_is_read_without_it()
    {
        using var dir = new TempDirectory("iceberg-current-schema-");
        string table = Path.Combine(dir.Path, "t");
        using (DataFrame rows = DataFrame.From<Small>([new(1, "a"), new(2, "b")])) rows.WriteIceberg(table, partitionBy: [IcebergPartitionField.Identity("part")]);
        Iceberg.CreateTag(table, "v1");
        Iceberg.AlterTable(table, [IcebergChange.DropPartitionField("part")]);
        Iceberg.DropColumns(table, ["part"]);
        Assert.Equal(["""{"id":1}""", """{"id":2}"""], Rows(LazyFrame.ScanIceberg(table, reference: "v1", useCurrentSchema: true)));
        Assert.Equal(["""{"id":2}"""], Rows(LazyFrame.ScanIceberg(table, reference: "v1", useCurrentSchema: true).Filter(Col("id") > 1)));
        Assert.Equal(["""{"id":1,"part":"a"}""", """{"id":2,"part":"b"}"""], Rows(LazyFrame.ScanIceberg(table, reference: "v1")));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_catalog_that_plans_the_scan_is_asked_once_for_the_files_and_by_the_schema_read(bool useCurrentSchema)
    {
        using var dir = new TempDirectory("iceberg-current-schema-");
        string table = Path.Combine(dir.Path, "t");
        using (DataFrame rows = DataFrame.From<Small>([new(1, "a"), new(2, "b")])) rows.WriteIceberg(table);
        Iceberg.CreateTag(table, "v1");
        Iceberg.RenameColumn(table, "part", "area");
        string metadata = File.ReadAllText(Directory.GetFiles(Path.Combine(table, "metadata"), "v*.metadata.json").MaxBy(static f => int.Parse(Path.GetFileName(f)[1..^".metadata.json".Length])));
        var file = new FileInfo(Assert.Single(Directory.GetFiles(Path.Combine(table, "data"), "*.parquet", SearchOption.AllDirectories)));
        const string At = "/v1/namespaces/ns/tables/t";
        using var server = new FakeHttpServer(seen => (seen.Method, seen.PathAndQuery) switch
        {
            ("GET", var path) when path.StartsWith("/v1/config", StringComparison.Ordinal) => (200, """
                {"defaults": {}, "overrides": {}, "endpoints": ["GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                  "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan", "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/tasks"]}
                """),
            ("GET", var path) when path.StartsWith(At, StringComparison.Ordinal) => (200, $$$"""{"metadata": {{{metadata}}}, "config": {"scan-planning-mode": "server"}}"""),
            ("POST", At + "/plan") => (200, $$$"""
                {"status": "completed", "plan-id": "p", "plan-tasks": [], "file-scan-tasks": [{"residual-filter": true, "data-file":
                  {"spec-id": 0, "content": "data", "file-path": "{{{file.FullName}}}", "file-format": "parquet", "partition": [], "file-size-in-bytes": {{{file.Length}}}, "record-count": 2}}]}
                """),
            _ => (404, "{}"),
        });
        using var catalog = new IcebergRestCatalog(server.Url);
        string column = useCurrentSchema ? "area" : "part";

        JsonElement[] Plans() => [.. server.Requests.Where(static r => r.Method == "POST").Select(static r => JsonDocument.Parse(r.Body).RootElement)];

        using (DataFrame all = catalog.ReadTable(["ns"], "t", reference: "v1", useCurrentSchema: useCurrentSchema))
            Assert.Equal([$$"""{"id":1,"{{column}}":"a"}""", $$"""{"id":2,"{{column}}":"b"}"""], Lines(all));
        JsonElement plan = Assert.Single(Plans());
        Assert.Equal(!useCurrentSchema, plan.TryGetProperty("use-snapshot-schema", out _));

        Assert.Equal([$$"""{"id":2,"{{column}}":"b"}"""], Rows(catalog.ScanTable(["ns"], "t", reference: "v1", useCurrentSchema: useCurrentSchema).Filter(Col(column) == "b")));
        JsonElement filtered = Plans()[^1];
        Assert.Equal(!useCurrentSchema, filtered.TryGetProperty("use-snapshot-schema", out _));
        Assert.Contains($"\"term\":\"{column}\"", filtered.GetProperty("filter").GetRawText());
    }
}
