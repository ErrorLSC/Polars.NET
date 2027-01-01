using System.Net;
using System.Text;
using System.Text.Json;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Catalog;
using Kaminari.Seseragi.Lakehouse.Catalog.IcebergRest;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Microsoft.FSharp.Collections;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// A REST catalog's scan planning as the client follows it (plans asked for, waited for, their plan tasks fetched, a
/// plan given up cancelled), the tasks it reads (files typed as manifests type them), and the filters it sends. The
/// answers are shaped as Iceberg's REST test server sends them (probed 2026-12-01); the server itself is in the
/// integration tests.
/// </summary>
public class IcebergRestPlanningTests
{
    /// <summary>A table partitioned by day(d), hour(ts), bucket(4, id), truncate(2, s), dec, b, as the probed one.</summary>
    private const string Metadata = """
        {"format-version": 2, "table-uuid": "6d5f1f0e-3f5a-4a52-9f0a-1d2c3b4a5e6f", "location": "/w/c/t",
         "last-sequence-number": 2, "last-updated-ms": 1795000000000, "last-column-id": 7, "current-schema-id": 0,
         "schemas": [{"type": "struct", "schema-id": 0, "fields": [
           {"id": 1, "name": "id", "required": false, "type": "long"}, {"id": 2, "name": "s", "required": false, "type": "string"},
           {"id": 3, "name": "d", "required": false, "type": "date"}, {"id": 4, "name": "ts", "required": false, "type": "timestamptz"},
           {"id": 5, "name": "dec", "required": false, "type": "decimal(9, 2)"}, {"id": 6, "name": "b", "required": false, "type": "binary"},
           {"id": 7, "name": "f", "required": false, "type": "float"}]}],
         "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": [
           {"source-id": 3, "field-id": 1000, "name": "d", "transform": "identity"}, {"source-id": 4, "field-id": 1001, "name": "ts_hour", "transform": "hour"},
           {"source-id": 1, "field-id": 1002, "name": "id_bucket", "transform": "bucket[4]"}, {"source-id": 2, "field-id": 1003, "name": "s_trunc", "transform": "truncate[2]"},
           {"source-id": 5, "field-id": 1004, "name": "dec", "transform": "identity"}, {"source-id": 6, "field-id": 1005, "name": "b", "transform": "identity"}]}],
         "last-partition-id": 1005, "default-sort-order-id": 0, "sort-orders": [{"order-id": 0, "fields": []}], "properties": {},
         "current-snapshot-id": 7, "refs": {"main": {"snapshot-id": 7, "type": "branch"}},
         "snapshots": [{"snapshot-id": 7, "sequence-number": 2, "timestamp-ms": 1795000000000, "manifest-list": "/w/c/t/metadata/snap-7.avro",
           "summary": {"operation": "append"}, "schema-id": 0}],
         "snapshot-log": [], "metadata-log": []}
        """;

    private static TableMetadata Table() => MetadataParser.Parse(Encoding.UTF8.GetBytes(Metadata));

    private const string Partition = """["2026-01-02", 490923, 0, "ab", "12.34", "CAFE"]""";

    private static string DataFile(string name) => $$"""
        {"spec-id": 0, "content": "data", "file-path": "/w/c/t/data/{{name}}.parquet", "file-format": "parquet", "partition": {{Partition}},
         "file-size-in-bytes": 1753, "record-count": 2, "split-offsets": [4], "sort-order-id": 0}
        """;

    private static string Tasks(string[] names, string planTasks = "[]") =>
        $$"""{"file-scan-tasks": [{{string.Join(", ", names.Select(n => $$"""{"data-file": {{DataFile(n)}}, "residual-filter": true}"""))}}], "plan-tasks": {{planTasks}}}""";

    private const string AllEndpoints = """
        {"defaults": {}, "overrides": {}, "endpoints": ["GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
          "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan", "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}",
          "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/tasks", "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}"]}
        """;

    private static readonly RetrySettings Fast = new(2, TimeSpan.FromSeconds(30), TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(2));

    private sealed record Seen(string Method, string Path, string Body);

    /// <summary>A catalog answering by method, path and body; the configuration lists every planning endpoint unless told otherwise.</summary>
    private sealed class Server(Func<Seen, (HttpStatusCode, string)> answer, string config = AllEndpoints) : HttpMessageHandler
    {
        public List<Seen> Requests { get; } = [];

        protected override HttpResponseMessage Send(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var seen = new Seen(request.Method.Method, request.RequestUri!.PathAndQuery, request.Content?.ReadAsStringAsync(cancellationToken).Result ?? "");
            if (seen.Path == "/v1/config") return Answer(HttpStatusCode.OK, config);
            Requests.Add(seen);
            var (status, body) = answer(seen);
            return Answer(status, body);
        }

        private static HttpResponseMessage Answer(HttpStatusCode status, string body) =>
            new(status) { Content = new StringContent(body, Encoding.UTF8, "application/json") };

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(Send(request, cancellationToken));
    }

    private static (IcebergRestPlanner Planner, Server Server, List<IcebergStorageCredential[]> Vended) Make(Func<Seen, (HttpStatusCode, string)> answer,
        string config = AllEndpoints)
    {
        var server = new Server(answer, config);
        var client = new IcebergRestClient("http://rest.test", null, null, new HttpClient(server), Fast);
        List<IcebergStorageCredential[]> vended = [];
        return (new IcebergRestPlanner(client, ["c"], "t", vended.Add), server, vended);
    }

    private const string Plan = "/v1/namespaces/c/tables/t/plan", FetchTasks = "/v1/namespaces/c/tables/t/tasks";

    [Theory]
    [InlineData("\"123.45\"", 12345)]
    [InlineData("\"-1.5\"", -150)]
    [InlineData("\"1.25e1\"", 1250)]
    [InlineData("\"1.500\"", 150)]
    public void PlannedDecimals_AreReadExactly(string json, long unscaled)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(json);
        Assert.Equal(new IcebergDecimal(unscaled, 2),
            PlannedTasks.Value(bytes, JsonFields.Root(bytes), new IcebergPrimitive(PrimitiveKind.Decimal, Precision: 5, Scale: 2), "partition"));
    }

    [Theory]
    [InlineData("\"1234.5\"")]   // six digits at scale 2: beyond the precision 5
    [InlineData("\"1.234\"")]
    [InlineData("\" 1.5\"")]
    [InlineData("\"\"")]
    public void PlannedDecimals_NotOfTheType_AreRefused(string json)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(json);
        Assert.Contains("not a value of decimal(5, 2)", Assert.Throws<IcebergException>(() =>
            PlannedTasks.Value(bytes, JsonFields.Root(bytes), new IcebergPrimitive(PrimitiveKind.Decimal, Precision: 5, Scale: 2), "partition")).Message);
    }

    private static object PlannedValue(string json, IcebergPrimitive type)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(json);
        return PlannedTasks.Value(bytes, JsonFields.Root(bytes), type, "partition")!;
    }

    [Fact]
    public void PlannedTemporals_AreReadAsJavasSingleValueParserReadsThem()
    {
        Assert.Equal(17486, PlannedValue("\"2017-11-16\"", IcebergPrimitive.Date));
        Assert.Equal(81068123456L, PlannedValue("\"22:31:08.123456\"", IcebergPrimitive.Time));
        Assert.Equal(1510871468000001L, PlannedValue("\"2017-11-16T22:31:08.000001\"", IcebergPrimitive.Timestamp)); // the wall clock as UTC, whatever the machine's zone
        Assert.Equal(1510871468000001L - 3_600_000_000, PlannedValue("\"2017-11-16T22:31:08.000001+01:00\"", IcebergPrimitive.TimestampTz));
        Assert.Equal(1510871468000001L, PlannedValue("\"2017-11-16T22:31:08.000001Z\"", IcebergPrimitive.TimestampTz));
        Assert.Equal(1510871468000001234L, PlannedValue("\"2017-11-16T22:31:08.000001234\"", IcebergPrimitive.TimestampNs));
        Assert.Equal(1510871468000001234L, PlannedValue("\"2017-11-16T22:31:08.000001234+00:00\"", IcebergPrimitive.TimestampTzNs));
        Assert.Equal(253402214400000000L, PlannedValue("\"9999-12-31T00:00:00\"", IcebergPrimitive.Timestamp)); // microseconds past 2262 (no long of nanoseconds)
        Assert.Contains("not a value of timestamp_ns", Assert.Throws<IcebergException>(() => PlannedValue("\"9999-12-31T00:00:00\"", IcebergPrimitive.TimestampNs)).Message);
    }

    [Theory]
    [InlineData("\"2017-11-16T22:31:08\"", "timestamptz")]          // a timestamptz takes an offset (never the machine's zone)
    [InlineData("\"2017-11-16T22:31:08+01:00\"", "timestamp")]      // a timestamp takes none
    [InlineData("\"2017-11-16 22:31:08\"", "timestamp")]
    [InlineData("\"2017-11-16\"", "timestamp")]
    [InlineData("\"16.11.2017\"", "date")]
    [InlineData("\"Nov 16, 2017\"", "date")]
    [InlineData("\"10:31 PM\"", "time")]
    public void PlannedTemporals_NotOfTheirTypesForm_AreRefused(string json, string type)
    {
        IcebergPrimitive t = type switch { "timestamptz" => IcebergPrimitive.TimestampTz, "timestamp" => IcebergPrimitive.Timestamp, "date" => IcebergPrimitive.Date, _ => IcebergPrimitive.Time };
        Assert.Contains($"not a value of {type}", Assert.Throws<IcebergException>(() => PlannedValue(json, t)).Message);
    }

    [Fact]
    public void A_completed_plan_brings_its_tasks_and_those_of_its_plan_tasks_each_fetch_naming_the_next()
    {
        var (planner, server, _) = Make(seen => (seen.Method, seen.Path, seen.Body) switch
        {
            ("POST", Plan, _) => (HttpStatusCode.OK, Tasks(["a"], """["pt-1"]""")[..^1] + """, "status": "completed", "plan-id": "sync-1"}"""),
            ("POST", FetchTasks, var body) when body.Contains("pt-1", StringComparison.Ordinal) => (HttpStatusCode.OK, Tasks(["b", "c"], """["pt-2"]""")),
            ("POST", FetchTasks, var body) when body.Contains("pt-2", StringComparison.Ordinal) => (HttpStatusCode.OK, Tasks(["d"])),
            _ => (HttpStatusCode.NotFound, "{}"),
        });

        IReadOnlyList<ScanTask> tasks = planner.Plan(Table(), 7, useSnapshotSchema: false, filter: null);

        Assert.Equal(["a", "b", "c", "d"], tasks.Select(t => Path.GetFileNameWithoutExtension(t.File.FilePath)));
        Assert.Equal(["POST " + Plan, "POST " + FetchTasks, "POST " + FetchTasks], server.Requests.Select(r => $"{r.Method} {r.Path}"));
        using JsonDocument request = JsonDocument.Parse(server.Requests[0].Body);
        Assert.Equal(7, request.RootElement.GetProperty("snapshot-id").GetInt64());
        Assert.False(request.RootElement.TryGetProperty("filter", out _));
        Assert.False(request.RootElement.TryGetProperty("use-snapshot-schema", out _));
    }

    [Fact]
    public void Scan_tasks_are_fetched_again_when_the_catalog_fails_for_a_moment()
    {
        int fetches = 0;
        var (planner, server, _) = Make(seen => seen.Path switch
        {
            Plan => (HttpStatusCode.OK, Tasks([], """["pt-1"]""")[..^1] + """, "status": "completed", "plan-id": "sync-1"}"""),
            FetchTasks when ++fetches > 1 => (HttpStatusCode.OK, Tasks(["a"])),
            _ => (HttpStatusCode.ServiceUnavailable, "{}"),
        });
        Assert.Single(planner.Plan(Table(), 7, useSnapshotSchema: false, filter: null));
        Assert.DoesNotContain(server.Requests, r => r.Method == "DELETE");
    }

    [Fact]
    public void The_plan_of_every_file_is_kept_for_the_same_snapshot_and_asked_again_for_another()
    {
        int plans = 0;
        var (planner, _, _) = Make(seen => seen.Path == Plan
            ? (HttpStatusCode.OK, Tasks([$"f{++plans}"])[..^1] + """, "status": "completed", "plan-id": "sync"}""")
            : (HttpStatusCode.NotFound, "{}"));
        TableMetadata metadata = Table();
        IReadOnlyList<ScanTask> first = planner.Plan(metadata, 7, false, null);
        Assert.Same(first, planner.Plan(metadata, 7, false, null));
        Assert.NotSame(first, planner.Plan(metadata, 7, true, null));
        Assert.Equal(2, plans);
    }

    [Fact]
    public void A_submitted_plan_is_asked_for_until_it_completes()
    {
        int polls = 0;
        var (planner, server, _) = Make(seen => (seen.Method, seen.Path) switch
        {
            ("POST", Plan) => (HttpStatusCode.OK, """{"status": "submitted", "plan-id": "async-9"}"""),
            ("GET", Plan + "/async-9") when ++polls < 3 => (HttpStatusCode.OK, """{"status": "submitted"}"""),
            ("GET", Plan + "/async-9") => (HttpStatusCode.OK, Tasks(["a"])[..^1] + """, "status": "completed"}"""),
            _ => (HttpStatusCode.NotFound, "{}"),
        });

        Assert.Single(planner.Plan(Table(), 7, false, null));
        Assert.Equal(3, polls);
        Assert.DoesNotContain(server.Requests, r => r.Method == "DELETE");
    }

    [Fact]
    public void A_plan_given_up_before_its_tasks_are_fetched_is_cancelled()
    {
        var (planner, server, _) = Make(seen => (seen.Method, seen.Path) switch
        {
            ("POST", Plan) => (HttpStatusCode.OK, Tasks(["a"], """["pt-1"]""")[..^1] + """, "status": "completed", "plan-id": "async-3"}"""),
            ("POST", FetchTasks) => (HttpStatusCode.InternalServerError, """{"error": {"message": "boom", "type": "RuntimeException", "code": 500}}"""),
            ("DELETE", Plan + "/async-3") => (HttpStatusCode.NoContent, ""),
            _ => (HttpStatusCode.NotFound, "{}"),
        });

        Assert.Throws<CatalogException>(() => planner.Plan(Table(), 7, false, null));
        Assert.Equal("DELETE " + Plan + "/async-3", server.Requests.Select(r => $"{r.Method} {r.Path}").Last());
    }

    [Theory]
    [InlineData("""{"status": "failed", "error": {"message": "no such snapshot", "type": "NotFoundException", "code": 404}}""", "NotFoundException: no such snapshot")]
    [InlineData("""{"status": "failed", "error": {"message": "no such snapshot", "code": 404}}""", "c.t: no such snapshot.")]
    [InlineData("""{"status": "failed", "error": {"type": "NotFoundException"}}""", "c.t: NotFoundException.")]
    [InlineData("""{"status": "failed", "error": {}}""", "c.t: (no message).")]
    [InlineData("""{"status": "failed"}""", "c.t: no reason given.")]
    [InlineData("""{"status": "cancelled"}""", "is cancelled")]
    public void A_plan_that_failed_or_was_cancelled_is_an_error_and_not_cancelled_again(string answer, string message)
    {
        var (planner, server, _) = Make(seen => seen.Path == Plan ? (HttpStatusCode.OK, answer) : (HttpStatusCode.NotFound, "{}"));
        Assert.Contains(message, Assert.Throws<IcebergException>(() => planner.Plan(Table(), 7, false, null)).Message);
        Assert.DoesNotContain(server.Requests, r => r.Method == "DELETE");
    }

    [Fact]
    public void Credentials_vended_with_a_plan_are_handed_over_and_a_filter_and_the_snapshot_schema_are_asked_with()
    {
        var (planner, server, vended) = Make(seen => seen.Path == Plan
            ? (HttpStatusCode.OK, Tasks(["a"])[..^1] + """, "status": "completed", "plan-id": "p", "storage-credentials": [{"prefix": "s3", "config": {"s3.access-key-id": "AK"}}]}""")
            : (HttpStatusCode.NotFound, "{}"));
        ScalarExpr filter = ScalarExpr.NewBinary(BinaryOp.And,
            ScalarExpr.NewBinary(BinaryOp.Gt, ScalarExpr.NewColumn("id"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(5))),
            ScalarExpr.NewBinary(BinaryOp.Eq, ScalarExpr.NewColumn("s"), ScalarExpr.NewLiteral(LiteralValue.NewString("x"))));

        planner.Plan(Table(), 7, useSnapshotSchema: true, filter);

        Assert.Equal("AK", vended.Single().Single().Config["s3.access-key-id"]);
        using JsonDocument request = JsonDocument.Parse(server.Requests.Single().Body);
        Assert.True(request.RootElement.GetProperty("use-snapshot-schema").GetBoolean());
        Assert.Equal("""{"type":"and","left":{"type":"gt","term":"id","value":5},"right":{"type":"eq","term":"s","value":"x"}}""",
            request.RootElement.GetProperty("filter").GetRawText());
    }

    [Fact]
    public void A_catalog_that_does_not_serve_planning_is_named()
    {
        var (planner, _, _) = Make(_ => (HttpStatusCode.NotFound, "{}"), """{"defaults": {}, "overrides": {}, "endpoints": ["GET /v1/{prefix}/namespaces/{namespace}/tables/{table}"]}""");
        Assert.Contains("POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan", Assert.Throws<CatalogException>(() => planner.Plan(Table(), 7, false, null)).Message);
    }

    // ------------------------------------------------------------------ the tasks

    [Fact]
    public void Planned_files_are_typed_as_manifests_type_them_and_deletes_go_to_their_tasks()
    {
        string json = $$$"""
            {"delete-files": [
              {"spec-id": 0, "content": "position-deletes", "file-path": "/w/p.parquet", "file-format": "parquet", "partition": {{{Partition}}},
               "file-size-in-bytes": 10, "record-count": 1, "referenced-data-file": "/w/c/t/data/a.parquet"},
              {"spec-id": 0, "content": "position-deletes", "file-path": "/w/dv.puffin", "file-format": "puffin", "partition": {{{Partition}}},
               "file-size-in-bytes": 523, "record-count": 1, "referenced-data-file": "/w/c/t/data/b.parquet", "content-offset": 4, "content-size-in-bytes": 42},
              {"spec-id": 0, "content": "equality-deletes", "file-path": "/w/e.parquet", "file-format": "parquet", "partition": {{{Partition}}},
               "file-size-in-bytes": 11, "record-count": 2, "equality-ids": [1, 2]}],
             "file-scan-tasks": [
              {"data-file": {"spec-id": 0, "content": "data", "file-path": "/w/c/t/data/a.parquet", "file-format": "parquet",
                "partition": ["2026-01-02", 490923, 3, "ab", "-1.5", "00"], "file-size-in-bytes": 1, "record-count": 3, "first-row-id": 12,
                "column-sizes": {"keys": [1], "values": [112]}, "null-value-counts": {"keys": [1, 2], "values": [0, 1]},
                "lower-bounds": {"keys": [1], "values": ["0300000000000000"]}, "upper-bounds": {"keys": [1], "values": ["0500000000000000"]}},
               "delete-file-references": [0, 2], "residual-filter": true},
              {"data-file": {"spec-id": 0, "content": "data", "file-path": "/w/c/t/data/b.parquet", "file-format": "parquet",
                "partition": [null, null, null, null, null, null], "file-size-in-bytes": 1, "record-count": 3},
               "delete-file-references": [1, 2]}],
             "plan-tasks": ["next"]}
            """;
        byte[] bytes = Encoding.UTF8.GetBytes(json);
        (List<ScanTask> tasks, string[] planTasks) = PlannedTasks.Read(bytes, JsonFields.Root(bytes), Table());

        Assert.Equal(["next"], planTasks);
        ScanTask a = tasks[0];
        Assert.Equal(new object?[] { 20455, 490923, 3, "ab", new IcebergDecimal(-150, 2), new byte[] { 0 } }, a.File.Partition);
        Assert.Equal(("PARQUET", 12L), (a.File.FileFormat, a.File.FirstRowId));
        Assert.Equal([(1, 112L)], a.File.ColumnSizes);
        Assert.Equal([(1, 0L), (2, 1L)], a.File.NullValueCounts);
        Assert.Equal([(1, new byte[] { 3, 0, 0, 0, 0, 0, 0, 0 })], a.File.LowerBounds.Select(b => (b.Id, b.Value)).ToArray(), new BoundsComparer());
        Assert.Equal(["/w/p.parquet"], a.PositionDeletes.Select(d => d.FilePath));
        Assert.Equal(["/w/e.parquet"], a.EqualityDeletes.Select(d => d.FilePath));
        Assert.Null(a.DeletionVector);
        Assert.Equal([1, 2], a.EqualityDeletes[0].EqualityIds!);

        ScanTask b = tasks[1];
        Assert.All(b.File.Partition, Assert.Null);
        Assert.Equal(("/w/dv.puffin", 4L, 42L), (b.DeletionVector!.FilePath, b.DeletionVector.ContentOffset, b.DeletionVector.ContentSizeInBytes));
        Assert.Empty(b.PositionDeletes);
        Assert.Equal(FileContent.EqualityDeletes, b.EqualityDeletes.Single().Content);
    }

    private sealed class BoundsComparer : IEqualityComparer<(int, byte[])>
    {
        public bool Equals((int, byte[]) x, (int, byte[]) y) => x.Item1 == y.Item1 && x.Item2.AsSpan().SequenceEqual(y.Item2);

        public int GetHashCode((int, byte[]) obj) => obj.Item1;
    }

    [Theory]
    [InlineData("""{"spec-id": 0, "content": "data", "file-path": "/x", "file-format": "parquet", "partition": [], "file-size-in-bytes": 1, "record-count": 1}""", "6 fields")]
    [InlineData("""{"spec-id": 0, "content": "mystery", "file-path": "/x", "file-format": "parquet", "partition": [], "file-size-in-bytes": 1, "record-count": 1}""", "'mystery'")]
    [InlineData("""{"spec-id": 0, "content": "data", "file-path": "/x", "file-format": "parquet", "partition": ["2026-13-40", 1, 1, "a", "1.00", "00"], "file-size-in-bytes": 1, "record-count": 1}""", "not a value of date")]
    [InlineData("""{"spec-id": 0, "content": "data", "file-path": "/x", "file-format": "parquet", "partition": ["2026-01-02", 1, 1, "a", "1.234", "00"], "file-size-in-bytes": 1, "record-count": 1}""", "decimal")]
    public void Planned_files_that_are_not_valid_are_refused_naming_what_is_wrong(string file, string message)
    {
        byte[] bytes = Encoding.UTF8.GetBytes("""{"file-scan-tasks": [{"data-file": """ + file + "}]}");
        Assert.Contains(message, Assert.Throws<IcebergException>(() => PlannedTasks.Read(bytes, JsonFields.Root(bytes), Table())).Message);
    }

    // ------------------------------------------------------------------ the filters

    private static ScalarExpr Col(string name) => ScalarExpr.NewColumn(name);

    private static ScalarExpr Lit(LiteralValue v) => ScalarExpr.NewLiteral(v);

    private static ScalarExpr Bin(BinaryOp op, ScalarExpr l, ScalarExpr r) => ScalarExpr.NewBinary(op, l, r);

    private static string? Json(ScalarExpr filter)
    {
        IcebergSchema schema = Table().CurrentSchema;
        if (IcebergExpressions.Of(filter, schema) is not { } write) return null;
        using var stream = new MemoryStream();
        using (var w = new Utf8JsonWriter(stream, new JsonWriterOptions { Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping })) write(w);
        return Encoding.UTF8.GetString(stream.ToArray());
    }

    public static TheoryData<string, ScalarExpr, string?> Filters => new()
    {
        { "flipped", Bin(BinaryOp.Lt, Lit(LiteralValue.NewInt32(5)), Col("id")), """{"type":"gt","term":"id","value":5}""" },
        { "date", Bin(BinaryOp.GtEq, Col("d"), Lit(LiteralValue.NewDate(new DateOnly(2026, 1, 2)))), """{"type":"gt-eq","term":"d","value":"2026-01-02"}""" },
        { "timestamptz in UTC", Bin(BinaryOp.Lt, Col("ts"), Lit(LiteralValue.NewDateTimeOffset(new DateTimeOffset(2026, 1, 3, 9, 0, 0, TimeSpan.FromHours(9))))),
            """{"type":"lt","term":"ts","value":"2026-01-03T00:00:00.000000+00:00"}""" },
        { "decimal at its scale", Bin(BinaryOp.Eq, Col("dec"), Lit(LiteralValue.NewDecimal(12.3m))), """{"type":"eq","term":"dec","value":"12.30"}""" },
        { "decimal beyond its scale", Bin(BinaryOp.Eq, Col("dec"), Lit(LiteralValue.NewDecimal(12.345m))), null },
        { "float not written", Bin(BinaryOp.Gt, Col("f"), Lit(LiteralValue.NewFloat64(0.1))), null },
        { "binary not written", Bin(BinaryOp.Eq, Col("b"), Lit(LiteralValue.NewString("x"))), null },
        { "ordered string beyond U+D800", Bin(BinaryOp.Gt, Col("s"), Lit(LiteralValue.NewString("�"))), null },
        { "equal string beyond U+D800", Bin(BinaryOp.Eq, Col("s"), Lit(LiteralValue.NewString("�"))), """{"type":"eq","term":"s","value":"�"}""" },
        { "starts-with", Bin(BinaryOp.StartsWith, Col("s"), Lit(LiteralValue.NewString("ab"))), """{"type":"starts-with","term":"s","value":"ab"}""" },
        { "in", ScalarExpr.NewInList(Col("id"), InListSource.NewLiterals(ListModule.OfSeq([LiteralValue.NewInt64(1), LiteralValue.NewInt64(2)])), true, false),
            """{"type":"not-in","term":"id","values":[1,2]}""" },
        { "is-null under not", ScalarExpr.NewUnary(UnaryOp.Not, ScalarExpr.NewUnary(UnaryOp.IsNull, Col("s"))), """{"type":"not","child":{"type":"is-null","term":"s"}}""" },
        { "an and keeps its written part", Bin(BinaryOp.And, Bin(BinaryOp.Gt, Col("f"), Lit(LiteralValue.NewFloat64(1))), Bin(BinaryOp.Eq, Col("id"), Lit(LiteralValue.NewInt64(1)))),
            """{"type":"eq","term":"id","value":1}""" },
        { "an or is whole or nothing", Bin(BinaryOp.Or, Bin(BinaryOp.Gt, Col("f"), Lit(LiteralValue.NewFloat64(1))), Bin(BinaryOp.Eq, Col("id"), Lit(LiteralValue.NewInt64(1)))), null },
        { "a not is whole or nothing", ScalarExpr.NewUnary(UnaryOp.Not, Bin(BinaryOp.And, Bin(BinaryOp.Gt, Col("f"), Lit(LiteralValue.NewFloat64(1))),
            Bin(BinaryOp.Eq, Col("id"), Lit(LiteralValue.NewInt64(1))))), null },
        { "int literal out of an int column's range", Bin(BinaryOp.Eq, Col("id"), Lit(LiteralValue.NewInt64(long.MaxValue))), """{"type":"eq","term":"id","value":9223372036854775807}""" },
    };

    [Theory]
    [MemberData(nameof(Filters))]
    public void Filters_are_written_as_supersets_of_what_they_keep(string what, ScalarExpr filter, string? expected)
    {
        Assert.True(expected == Json(filter), $"{what}: {Json(filter) ?? "null"}");
    }
}
