using System.Net;
using System.Text;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Catalog;
using Kaminari.Seseragi.Lakehouse.Catalog.IcebergRest;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Storage;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Iceberg;
using Polars.NET.Core.Storage;
using Polars.TestSupport;

namespace Polars.CSharp.Tests;

/// <summary>
/// The settings a REST catalog's table is read with: the caller's cloud options, the catalog's settings over them,
/// the vended credentials over both and named as renewed through the catalog.
/// </summary>
public class IcebergRestOptionsTests
{
    private static Dictionary<string, string> Keys(CloudArgs cloud) =>
        cloud.Keys!.Zip(cloud.Values!).ToDictionary(p => p.First, p => p.Second, StringComparer.Ordinal);

    [Fact]
    public void The_catalogs_settings_lie_over_the_callers_and_its_credentials_over_both()
    {
        var caller = new CloudArgs(Retries: 7, Keys: ["aws_region", "aws_endpoint", "aws_access_key_id", "proxy_url"],
            Values: ["us-east-1", "http://mine", "mine", "http://proxy:3128"]);
        var storage = new IcebergFileIO.Storage(new Dictionary<string, string> { ["aws_region"] = "eu-west-1" },
            new VendedCredentials(new Dictionary<string, string> { ["aws_access_key_id"] = "vended", ["aws_secret_access_key"] = "s" }, null));
        VendedCredentials registered = null;

        CloudArgs cloud = IcebergRestCatalogHandle.Options(caller, storage, "s3://bucket/wh/t", vended =>
        {
            registered = vended;
            return 42;
        });

        Assert.Equal(new Dictionary<string, string>
        {
            ["aws_region"] = "eu-west-1", ["aws_endpoint"] = "http://mine", ["aws_access_key_id"] = "vended", ["proxy_url"] = "http://proxy:3128",
            ["aws_secret_access_key"] = "s", [HostCredentials.Key] = "42",
        }, Keys(cloud));
        Assert.Same(storage.Credentials, registered);
        Assert.Equal((PlCloudProvider.Aws, (nuint)7), (cloud.Provider, cloud.Retries)); // the caller's retry settings stay
    }

    [Fact]
    public void Without_vended_credentials_nothing_is_renewed()
    {
        var storage = new IcebergFileIO.Storage([], null);

        CloudArgs cloud = IcebergRestCatalogHandle.Options(null, storage, "/wh/sales/orders", _ => throw new InvalidOperationException("not renewed"));

        Assert.Empty(cloud.Keys!);
        Assert.Equal(PlCloudProvider.None, cloud.Provider);
    }

    // ------------------------------------------------------------------ renewal

    /// <summary>The metadata of an empty table, as a catalog sends it.</summary>
    private const string Metadata = """
        {"format-version": 2, "table-uuid": "6d5f1f0e-3f5a-4a52-9f0a-1d2c3b4a5e6f", "location": "s3://bucket/wh/sales/orders",
         "last-sequence-number": 0, "last-updated-ms": 1795000000000, "last-column-id": 1, "current-schema-id": 0,
         "schemas": [{"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]}],
         "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}], "last-partition-id": 999, "properties": {},
         "current-snapshot-id": -1, "snapshots": []}
        """;

    private sealed class Server(Func<string, (HttpStatusCode, string)> answer) : HttpMessageHandler
    {
        public List<string> Paths { get; } = [];

        protected override HttpResponseMessage Send(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Paths.Add(request.RequestUri!.PathAndQuery);
            var (status, body) = answer(request.RequestUri.PathAndQuery);
            return new HttpResponseMessage(status) { Content = new StringContent(body, Encoding.UTF8, "application/json") };
        }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(Send(request, cancellationToken));
    }

    private static (IcebergRestCatalogHandle Handle, Server Server) Catalog(string config, string table, string credentials = "{}")
    {
        var server = new Server(path => path switch
        {
            "/v1/config" => (HttpStatusCode.OK, config),
            "/v1/namespaces/sales/tables/orders" => (HttpStatusCode.OK, table),
            "/v1/namespaces/sales/tables/orders/credentials" => (HttpStatusCode.OK, credentials),
            _ => (HttpStatusCode.NotFound, "{}"),
        });
        var fast = new RetrySettings(0, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero);
        return (new IcebergRestCatalogHandle(new IcebergRestClient("http://rest.test", null, null, new HttpClient(server), fast)), server);
    }

    private const string Plain = """{"defaults": {}, "overrides": {}}""";

    private const string WithCredentialsEndpoint = """
        {"defaults": {}, "overrides": {}, "endpoints": ["GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials"]}
        """;

    private static string Table(string credentials) => $$$"""{"metadata": {{{Metadata}}}, "storage-credentials": {{{credentials}}}}""";

    private const string Chosen = "s3://bucket/wh/sales/orders/metadata/00001.metadata.json";

    [Fact]
    public void Renewal_asks_the_credentials_endpoint_when_the_catalog_serves_it()
    {
        var (handle, server) = Catalog(WithCredentialsEndpoint, Table("[]"), """
            {"storage-credentials": [{"prefix": "s3://bucket/", "config": {"s3.access-key-id": "fresh", "s3.secret-access-key": "k",
              "s3.session-token": "t", "s3.session-token-expires-at-ms": "1795000000000"}}]}
            """);

        VendedCredentials renewed = handle.Renew(["sales"], "orders", Chosen, "sales.orders");

        Assert.Equal(("fresh", "k", "t"), (renewed.Options["aws_access_key_id"], renewed.Options["aws_secret_access_key"], renewed.Options["aws_session_token"]));
        Assert.Equal(1795000000000, renewed.Expires!.Value.ToUnixTimeMilliseconds());
        Assert.Equal("/v1/namespaces/sales/tables/orders/credentials", server.Paths[^1]);
    }

    [Fact]
    public void Renewal_loads_the_table_again_when_the_catalog_has_no_credentials_endpoint()
    {
        var (handle, server) = Catalog(Plain, Table("""[{"prefix": "s3://bucket/wh/", "config": {"s3.access-key-id": "again", "s3.secret-access-key": "k"}}]"""));

        VendedCredentials renewed = handle.Renew(["sales"], "orders", Chosen, "sales.orders");

        Assert.Equal("again", renewed.Options["aws_access_key_id"]);
        Assert.Equal("/v1/namespaces/sales/tables/orders", server.Paths[^1]);
    }

    [Fact]
    public void Renewal_without_credentials_or_after_dispose_fails()
    {
        var (handle, server) = Catalog(Plain, Table("[]"));

        Assert.Equal("The catalog vended no credentials for sales.orders when they were renewed.",
            Assert.Throws<CatalogException>(() => handle.Renew(["sales"], "orders", Chosen, "sales.orders")).Message);

        int asked = server.Paths.Count;
        handle.Dispose();
        Assert.Contains("is closed, so the table's credentials cannot be renewed",
            Assert.Throws<ObjectDisposedException>(() => handle.Renew(["sales"], "orders", Chosen, "sales.orders")).Message);
        Assert.Equal(asked, server.Paths.Count);
    }

    [Fact]
    public async Task A_change_whose_empty_snapshot_the_storage_refuses_says_what_privilege_is_missing()
    {
        using var s3 = new FakeHttpServer(_ => (403, "<Error><Code>AccessDenied</Code></Error>"));
        string config = $$"""{"s3.endpoint": "{{s3.Url}}", "s3.region": "us-east-1", "s3.path-style-access": "true", "s3.access-key-id": "a", "s3.secret-access-key": "k"}""";
        var (handle, _) = Catalog(Plain, $$"""{"metadata": {{Metadata}}, "config": {{config}}}""");

        // A branch on a table without a snapshot: an empty one is written for it.
        var refused = await Assert.ThrowsAsync<IcebergException>(() =>
            handle.AlteredAsync(["sales"], "orders", [IcebergAlter.CreateBranch("b", null, null, null, null, false)], async: true, default).AsTask());

        Assert.Contains("refused to write the files of sales.orders", refused.Message);
        Assert.Contains("lets this principal read the table but not write it", refused.Message);
    }

    [Fact]
    public void A_later_load_offers_its_longer_lived_credentials_to_the_tables_source()
    {
        var (handle, _) = Catalog(Plain, Table("[]"));
        DateTimeOffset soon = DateTimeOffset.UtcNow.AddMinutes(30), later = DateTimeOffset.UtcNow.AddHours(2);

        ulong id = handle.Renewable(["sales"], "t", "s3://bucket/wh/sales/t", Chosen, "sales.t",
            new VendedCredentials(new Dictionary<string, string> { ["aws_access_key_id"] = "first" }, soon));
        handle.Renewable(["sales"], "t", "s3://bucket/wh/sales/t", Chosen, "sales.t", new VendedCredentials(new Dictionary<string, string> { ["aws_access_key_id"] = "second" }, later));

        Assert.Equal("second", HostCredentials.Get(id).Current(out _).Options["aws_access_key_id"]);
    }

    [Fact]
    public void Each_table_has_one_renewable_source_and_a_dotted_level_is_another_namespace()
    {
        var (handle, _) = Catalog(Plain, Table("[]"));
        var vended = new VendedCredentials(new Dictionary<string, string> { ["aws_access_key_id"] = "a" }, null);

        ulong first = handle.Renewable(["sales", "eu"], "t", "s3://bucket/wh/sales/eu/t", Chosen, "sales.eu.t", vended);
        ulong again = handle.Renewable(["sales", "eu"], "t", "s3://bucket/wh/sales/eu/t", Chosen, "sales.eu.t", vended);
        ulong dotted = handle.Renewable(["sales.eu"], "t", "s3://bucket/wh/sales/eu/t", Chosen, "sales.eu.t", vended);

        ulong elsewhere = handle.Renewable(["sales", "eu"], "t", "s3://bucket/wh/sales/eu/t-2", Chosen, "sales.eu.t", vended);

        Assert.Equal(first, again);
        Assert.NotEqual(first, dotted);
        Assert.NotEqual(first, elsewhere); // made again under the name, elsewhere
    }

    [Fact]
    public void Sigv4_needs_a_region_and_a_signing_name_and_one_way_to_authenticate()
    {
        Assert.Throws<ArgumentException>(() => IcebergRestCredentials.SigV4(" "));
        Assert.Throws<ArgumentException>(() => IcebergRestCredentials.SigV4("us-east-1", ""));
        Assert.Throws<ArgumentException>(() => new IcebergRestCatalogHandle("http://rest.test", null, "token", null, null, null, null, "us-east-1"));
    }

    [Fact]
    public void The_one_way_to_authenticate_given_is_the_one_requests_use()
    {
        Assert.IsType<Kaminari.Seseragi.Lakehouse.Catalog.Http.BearerAuth>(IcebergRestCatalogHandle.Auth("http://r", "t", null, null, null, null, null, null));
        Assert.IsType<OAuth2ClientCredentials>(IcebergRestCatalogHandle.Auth("http://r", null, "id", "secret", null, null, null, null));
        var aws = new Dictionary<string, string> { ["AWS_ACCESS_KEY_ID"] = "AK", ["AWS_SECRET_ACCESS_KEY"] = "SK" };
        Assert.IsType<RestSigV4Auth>(IcebergRestCatalogHandle.Auth("http://r", null, null, null, null, null, "us-east-1", "glue", aws));
        Assert.Null(IcebergRestCatalogHandle.Auth("http://r", null, null, null, null, null, null, null));
        Assert.Throws<ArgumentException>(() => IcebergRestCatalogHandle.Auth("http://r", null, "id", null, null, null, null, null));
    }

    // ------------------------------------------------------------------ writes

    private sealed record Row(long id, string part);

    /// <summary>A catalog that makes a table when asked to stage it (as one without staged creates would): requests recorded.</summary>
    private sealed class MakesAtOnce(string location) : HttpMessageHandler
    {
        public List<string> Requests { get; } = [];

        protected override HttpResponseMessage Send(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            string path = request.RequestUri!.AbsolutePath;
            lock (Requests) Requests.Add($"{request.Method} {path}");
            (HttpStatusCode status, string body) = (request.Method.Method, path) switch
            {
                (_, "/v1/config") => (HttpStatusCode.OK, """{"defaults": {}, "overrides": {}}"""),
                ("GET", _) => (HttpStatusCode.NotFound, """{"error": {"message": "no table", "type": "NoSuchTableException", "code": 404}}"""),
                ("POST", "/v1/namespaces/db/tables") => (HttpStatusCode.OK, Made()),
                ("DELETE", _) => (HttpStatusCode.NoContent, ""),
                _ => (HttpStatusCode.BadRequest, """{"error": {"message": "unexpected", "type": "X", "code": 400}}"""),
            };
            return new HttpResponseMessage(status) { Content = new StringContent(body, Encoding.UTF8, "application/json") };
        }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(Send(request, cancellationToken));

        // An empty table of id and part at the location, as a catalog sends it.
        private string Made() => $$$"""
            {"metadata-location": "{{{location}}}/metadata/00000-x.metadata.json", "metadata":
             {"format-version": 2, "table-uuid": "6d5f1f0e-3f5a-4a52-9f0a-1d2c3b4a5e6f", "location": "{{{location}}}",
              "last-sequence-number": 0, "last-updated-ms": 1795000000000, "last-column-id": 2, "current-schema-id": 0,
              "schemas": [{"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "id", "required": false, "type": "long"},
                {"id": 2, "name": "part", "required": false, "type": "string"}]}],
              "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}], "last-partition-id": 999, "properties": {},
              "current-snapshot-id": -1, "snapshots": []}}
            """;
    }

    [Fact]
    public void A_table_a_catalog_made_at_once_for_a_write_that_fails_is_dropped_again()
    {
        using var dir = new Seseragi.Lakehouse.Tests.Iceberg.TempDirectory("iceberg-rest-made-");
        var server = new MakesAtOnce(dir.Path);
        var client = new IcebergRestClient("http://rest.test", null, null, new HttpClient(server),
            new RetrySettings(2, TimeSpan.FromSeconds(30), TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(2)));
        using var handle = new IcebergRestCatalogHandle(client);
        using DataFrame rows = DataFrame.From<Row>([new(1, "y")]);
        using Expr where = Polars.Col("part") == "x";

        // The rows do not match overwriteWhere: the write fails after the catalog made the table, which is dropped.
        Assert.Throws<Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException>(() =>
            handle.Write(["db"], "t", rows.Lazy().CloneHandle(), IcebergKernelWriteMode.Overwrite, where.CloneHandle(), null, null, null, null, false, null));

        Assert.Contains("DELETE /v1/namespaces/db/tables/t", server.Requests);
    }
}

