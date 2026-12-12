using System.Collections.Frozen;
using System.Net;
using System.Text;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Catalog;
using Kaminari.Seseragi.Lakehouse.Catalog.IcebergRest;
using Kaminari.Seseragi.Lakehouse.Iceberg;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// Loading a table through the REST client (its metadata as the answer holds it, the settings and vended credentials,
/// the refusals the spec asks for), fresh credentials, and how the FileIO properties become object-store settings.
/// </summary>
public class IcebergRestTableTests
{
    /// <summary>The metadata of an empty v2 table, as Iceberg's REST test server creates it (location shortened).</summary>
    internal const string Metadata = """
        {"format-version": 2, "table-uuid": "6d5f1f0e-3f5a-4a52-9f0a-1d2c3b4a5e6f", "location": "s3://bucket/wh/sales/orders",
         "last-sequence-number": 0, "last-updated-ms": 1795000000000, "last-column-id": 2, "current-schema-id": 0,
         "schemas": [{"type": "struct", "schema-id": 0, "fields": [
           {"id": 1, "name": "id", "required": true, "type": "long"}, {"id": 2, "name": "s", "required": false, "type": "string"}]}],
         "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}], "last-partition-id": 999,
         "default-sort-order-id": 0, "sort-orders": [{"order-id": 0, "fields": []}], "properties": {"owner": "x"},
         "current-snapshot-id": -1, "refs": {}, "snapshots": [], "snapshot-log": [], "metadata-log": []}
        """;

    private static readonly RetrySettings Fast = new(2, TimeSpan.FromSeconds(30), TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(2));

    internal sealed record Seen(string PathAndQuery, string? Delegation);

    private sealed class Server(Func<string, (HttpStatusCode, string)> answer) : HttpMessageHandler
    {
        public List<Seen> Requests { get; } = [];

        /// <summary>The requests sent by the blocking <c>HttpClient.Send</c>.</summary>
        public int SentBlocking { get; private set; }

        protected override HttpResponseMessage Send(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            SentBlocking++;
            return Answer(request);
        }

        private HttpResponseMessage Answer(HttpRequestMessage request)
        {
            Requests.Add(new Seen(request.RequestUri!.PathAndQuery,
                request.Headers.TryGetValues("X-Iceberg-Access-Delegation", out var values) ? values.Single() : null));
            var (status, body) = answer(request.RequestUri.PathAndQuery);
            return new HttpResponseMessage(status) { Content = new StringContent(body, Encoding.UTF8, "application/json") };
        }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(Answer(request));
    }

    private static (IcebergRestClient Client, Server Server) Make(string table, string config = """{"defaults": {}, "overrides": {}}""")
    {
        var server = new Server(path => path switch
        {
            "/v1/config" => (HttpStatusCode.OK, config),
            "/v1/namespaces/sales/tables/orders" => (HttpStatusCode.OK, table),
            "/v1/namespaces/sales/tables/orders/credentials" => (HttpStatusCode.OK,
                """{"storage-credentials": [{"prefix": "s3://bucket/", "config": {"s3.access-key-id": "fresh", "s3.secret-access-key": "k"}}]}"""),
            _ => (HttpStatusCode.NotFound, """{"error": {"message": "Table does not exist: sales.missing", "type": "NoSuchTableException", "code": 404}}"""),
        });
        return (new IcebergRestClient("http://rest.test", null, null, new HttpClient(server), Fast), server);
    }

    private static string Table(string more = "") => $$$"""
        {"metadata-location": "s3://bucket/wh/sales/orders/metadata/00000-a.metadata.json", "metadata": {{{Metadata}}},
         "config": {"client.region": "eu-west-1"},
         "storage-credentials": [{"prefix": "s3://bucket/wh/", "config": {"s3.access-key-id": "AK", "s3.secret-access-key": "SK"}}]{{{more}}}}
        """;

    // ------------------------------------------------------------------ loading

    [Fact]
    public void A_table_is_loaded_with_its_metadata_settings_and_credentials_asking_for_vended_credentials()
    {
        var (client, server) = Make(Table());

        IcebergRestTable table = client.LoadTable(["sales"], "orders");

        Assert.Equal("vended-credentials", server.Requests.Single(r => r.PathAndQuery.EndsWith("/orders", StringComparison.Ordinal)).Delegation);
        Assert.Equal("sales.orders", table.Name);
        Assert.Equal("s3://bucket/wh/sales/orders/metadata/00000-a.metadata.json", table.MetadataLocation);
        Assert.Equal(("s3://bucket/wh/sales/orders", 2, "x"), (table.Metadata.Location, table.Metadata.FormatVersion, table.Metadata.Properties["owner"]));
        Assert.Equal("eu-west-1", table.Config["client.region"]);
        IcebergStorageCredential credential = Assert.Single(table.StorageCredentials);
        Assert.Equal(("s3://bucket/wh/", "AK"), (credential.Prefix, credential.Config["s3.access-key-id"]));
        Assert.False(table.ReadRestrictions);
        table.CheckReadable();
    }

    [Fact]
    public void A_table_the_catalog_lacks_is_not_found()
    {
        var (client, _) = Make(Table());

        var e = Assert.Throws<IcebergTableNotFoundException>(() => client.LoadTable(["sales"], "missing"));

        Assert.StartsWith("The catalog has no table sales.missing: GET /v1/namespaces/sales/tables/missing failed with status 404", e.Message);
        Assert.Equal(HttpStatusCode.NotFound, Assert.IsType<CatalogException>(e.InnerException).StatusCode); // the catalog's answer inside
    }

    [Fact]
    public void An_answer_without_valid_metadata_is_refused()
    {
        var (noMetadata, _) = Make("""{"metadata-location": "x"}""");
        Assert.Contains("holds no metadata object", Assert.Throws<CatalogException>(() => noMetadata.LoadTable(["sales"], "orders")).Message);

        var (bad, _) = Make("""{"metadata": {"format-version": 9}}""");
        Assert.Contains("format version 9", Assert.Throws<IcebergException>(() => bad.LoadTable(["sales"], "orders")).Message);
    }

    [Theory]
    [InlineData(""", "read-restrictions": {"required-row-filter": {"type": "eq", "term": "id", "value": 1}}""", "restricts reads")]
    [InlineData(""", "read-restrictions": {"required-column-projections": [{"field-id": 2, "action": "replace-with-null"}]}""", "restricts reads")]
    public void A_table_whose_reads_are_restricted_is_refused(string more, string message)
    {
        var (client, _) = Make(Table(more));

        IcebergRestTable table = client.LoadTable(["sales"], "orders");

        Assert.True(table.ReadRestrictions);
        Assert.Contains(message, Assert.Throws<IcebergException>(table.CheckReadable).Message);
    }

    [Fact]
    public void Empty_restrictions_restrict_nothing_and_server_planning_is_told()
    {
        var (empty, _) = Make(Table(""", "read-restrictions": {"required-column-projections": []}"""));
        IcebergRestTable plain = empty.LoadTable(["sales"], "orders");
        plain.CheckReadable();
        Assert.False(plain.PlansOnServer);

        var (planned, _) = Make(Table().Replace("\"client.region\": \"eu-west-1\"", "\"scan-planning-mode\": \"Server\"", StringComparison.Ordinal));
        IcebergRestTable table = planned.LoadTable(["sales"], "orders");
        table.CheckReadable();
        Assert.True(table.PlansOnServer);
    }

    [Fact]
    public void Fresh_credentials_come_from_the_credentials_endpoint_when_served_else_from_loading_the_table()
    {
        var (withEndpoint, served) = Make(Table(), """
            {"defaults": {}, "overrides": {}, "endpoints": ["GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials",
              "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}"]}
            """);
        var (_, fresh) = withEndpoint.LoadCredentials(["sales"], "orders");
        Assert.Equal("fresh", Assert.Single(fresh).Config["s3.access-key-id"]);
        Assert.Equal("/v1/namespaces/sales/tables/orders/credentials", served.Requests[^1].PathAndQuery);

        var (without, loaded) = Make(Table());
        var (config, reloaded) = without.LoadCredentials(["sales"], "orders");
        Assert.Equal(("AK", "eu-west-1"), (Assert.Single(reloaded).Config["s3.access-key-id"], config["client.region"]));
        Assert.Equal("/v1/namespaces/sales/tables/orders", loaded.Requests[^1].PathAndQuery);
    }

    [Fact]
    public async Task Fresh_credentials_asked_for_asynchronously_load_the_table_asynchronously()
    {
        var (client, server) = Make(Table());
        var (_, reloaded) = await client.LoadCredentialsAsync(["sales"], "orders", async: true, default);
        Assert.Equal("AK", Assert.Single(reloaded).Config["s3.access-key-id"]);
        Assert.Equal("/v1/namespaces/sales/tables/orders", server.Requests[^1].PathAndQuery);
        Assert.Equal(0, server.SentBlocking);
    }

    // ------------------------------------------------------------------ FileIO properties

    private static FrozenDictionary<string, string> Props(params (string Key, string Value)[] pairs) =>
        pairs.ToFrozenDictionary(p => p.Key, p => p.Value, StringComparer.Ordinal);

    private static IcebergStorageCredential Credential(string prefix, params (string Key, string Value)[] pairs) => new(prefix, Props(pairs));

    [Fact]
    public void S3_properties_become_settings_and_credentials()
    {
        IcebergFileIO.Storage storage = IcebergFileIO.For(Props(
            ("client.region", "us-east-1"), ("s3.region", "eu-west-1"), ("s3.endpoint", "http://minio:9000"), ("s3.path-style-access", "true"),
            ("client.access-key-id", "client"), ("s3.access-key-id", "AK"), ("s3.secret-access-key", "SK"), ("s3.session-token", "ST"),
            ("s3.session-token-expires-at-ms", "1795000000000"), ("write.format.default", "parquet")), [], "s3://bucket/t", "t");

        Assert.Equal(new Dictionary<string, string>
        {
            ["aws_region"] = "eu-west-1", ["aws_endpoint"] = "http://minio:9000", ["aws_allow_http"] = "true",
            ["aws_virtual_hosted_style_request"] = "false",
        }, storage.Settings);
        Assert.Equal(new Dictionary<string, string> { ["aws_access_key_id"] = "AK", ["aws_secret_access_key"] = "SK", ["aws_session_token"] = "ST" },
            storage.Credentials!.Options);
        Assert.Equal(1795000000000, storage.Credentials.Expires!.Value.ToUnixTimeMilliseconds());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void S3_properties_win_over_client_ones_whatever_their_order(bool s3First)
    {
        (string, string)[] s3 = [("s3.access-key-id", "s3"), ("s3.region", "eu-west-1")];
        (string, string)[] client = [("client.access-key-id", "client"), ("client.region", "us-east-1")];
        var config = new Dictionary<string, string>(StringComparer.Ordinal); // enumerated in the order of its adds
        (string Key, string Value)[] ordered = s3First ? [.. s3, .. client] : [.. client, .. s3];
        foreach (var (key, value) in ordered) config[key] = value;

        IcebergFileIO.Storage storage = IcebergFileIO.For(config, [], "s3://bucket/t", "t");

        Assert.Equal(("s3", "eu-west-1"), (storage.Credentials!.Options["aws_access_key_id"], storage.Settings["aws_region"]));
    }

    [Fact]
    public void Client_properties_count_when_no_s3_ones_are_there_and_virtual_addressing_can_be_forced()
    {
        IcebergFileIO.Storage storage = IcebergFileIO.For(Props(
            ("client.access-key-id", "AK"), ("client.secret-access-key", "SK"), ("client.region", "us-east-1"),
            ("s3.force-virtual-addressing", "true"), ("s3.endpoint", "https://s3.example")), [], "s3://bucket/t", "t");

        Assert.Equal(("AK", "SK"), (storage.Credentials!.Options["aws_access_key_id"], storage.Credentials.Options["aws_secret_access_key"]));
        Assert.Equal(("us-east-1", "true", false), (storage.Settings["aws_region"], storage.Settings["aws_virtual_hosted_style_request"],
            storage.Settings.ContainsKey("aws_allow_http")));
        Assert.Null(storage.Credentials.Expires);
    }

    [Fact]
    public void The_longest_covering_prefix_s_credential_wins_over_the_config()
    {
        IcebergFileIO.Storage storage = IcebergFileIO.For(Props(("s3.access-key-id", "config"), ("s3.secret-access-key", "c")),
        [
            Credential("s3://bucket/", ("s3.access-key-id", "wide"), ("s3.secret-access-key", "w")),
            Credential("s3://bucket/wh/t", ("s3.access-key-id", "near"), ("s3.secret-access-key", "n")),
            Credential("s3://other/wh/t/longer/prefix", ("s3.access-key-id", "other"), ("s3.secret-access-key", "o")),
        ], "s3://bucket/wh/t/metadata/00001.metadata.json", "t");

        Assert.Equal(("near", "n"), (storage.Credentials!.Options["aws_access_key_id"], storage.Credentials.Options["aws_secret_access_key"]));

        IcebergFileIO.Storage none = IcebergFileIO.For(Props(("s3.access-key-id", "config"), ("s3.secret-access-key", "c")),
            [Credential("s3://other/", ("s3.access-key-id", "other"))], "s3://bucket/t", "t");
        Assert.Equal("config", none.Credentials!.Options["aws_access_key_id"]);
    }

    [Fact]
    public void Adls_sas_tokens_are_taken_for_the_tables_account()
    {
        IcebergFileIO.Storage storage = IcebergFileIO.For(Props(
            ("adls.sas-token.other.dfs.core.windows.net", "sv=other"), ("adls.sas-token.mine.dfs.core.windows.net", "sv=mine"),
            ("adls.sas-token-expires-at-ms.mine.dfs.core.windows.net", "1795000000000"),
            ("adls.sas-token-expires-at-ms.other.dfs.core.windows.net", "1700000000000")),
            [], "abfss://data@mine.dfs.core.windows.net/wh/t", "t");

        Assert.Equal("sv=mine", storage.Credentials!.Options["azure_storage_sas_token"]);
        Assert.Equal("mine", storage.Settings["azure_storage_account_name"]);
        Assert.Equal(1795000000000, storage.Credentials.Expires!.Value.ToUnixTimeMilliseconds());

        IcebergFileIO.Storage plain = IcebergFileIO.For(Props(("adls.sas-token", "sv=plain"), ("adls.account-name", "acct")), [],
            "abfss://data@acct.dfs.core.windows.net/t", "t");
        Assert.Equal(("sv=plain", "acct"), (plain.Credentials!.Options["azure_storage_sas_token"], plain.Settings["azure_storage_account_name"]));
    }

    [Fact]
    public void Gcs_tokens_and_their_expiry_are_taken_and_the_earliest_expiry_counts()
    {
        IcebergFileIO.Storage storage = IcebergFileIO.For(Props(
            ("gcs.oauth2.token", "ya29.x"), ("gcs.oauth2.token-expires-at", "1795000000000"), ("gcs.project-id", "p")), [], "gs://bucket/t", "t");

        Assert.Equal("ya29.x", storage.Credentials!.Options["google_oauth_token"]);
        Assert.Equal(1795000000000, storage.Credentials.Expires!.Value.ToUnixTimeMilliseconds());
        Assert.Empty(storage.Settings);

        IcebergFileIO.Storage both = IcebergFileIO.For(Props(
            ("s3.access-key-id", "a"), ("s3.secret-access-key", "b"), ("s3.session-token-expires-at-ms", "1795000000000"),
            ("gcs.oauth2.token", "t"), ("gcs.oauth2.token-expires-at", "1794000000000")), [], "s3://bucket/t", "t");
        Assert.Equal(1794000000000, both.Credentials!.Expires!.Value.ToUnixTimeMilliseconds());
    }

    [Fact]
    public void Without_credentials_there_are_none_and_remote_signing_without_them_is_refused()
    {
        IcebergFileIO.Storage local = IcebergFileIO.For(FrozenDictionary<string, string>.Empty, [], "/wh/sales/orders", "sales.orders");
        Assert.Null(local.Credentials);
        Assert.Empty(local.Settings);

        var e = Assert.Throws<IcebergException>(() => IcebergFileIO.For(Props(("s3.remote-signing-enabled", "true"), ("client.region", "eu-west-1")), [],
            "s3://bucket/t", "sales.orders"));
        Assert.Contains("s3.remote-signing-enabled", e.Message);
        Assert.Contains("sales.orders", e.Message);

        IcebergFileIO.Storage signedButVended = IcebergFileIO.For(Props(("s3.remote-signing-enabled", "true"), ("s3.access-key-id", "a"),
            ("s3.secret-access-key", "b")), [], "s3://bucket/t", "t");
        Assert.NotNull(signedButVended.Credentials);
    }
}
