using System.Net;
using System.Text;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Catalog;
using Kaminari.Seseragi.Lakehouse.Catalog.IcebergRest;
using Kaminari.Seseragi.Lakehouse.Iceberg;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// The Iceberg REST client against a scripted server: the configuration's layering (defaults, the client's warehouse,
/// overrides), paths (prefix, separator, escaped levels), the endpoints a server lists, paging, idempotency keys,
/// error messages, and OAuth2 client credentials with their renewal.
/// </summary>
public class IcebergRestClientTests
{
    private const string Uri = "http://rest.test";

    private static readonly RetrySettings Fast = new(2, TimeSpan.FromSeconds(30), TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(2));

    internal sealed record Seen(string Method, string PathAndQuery, string Body, string? Authorization, string? ContentType, string? IdempotencyKey,
        string Host = "");

    /// <summary>Answers by a script and records every request.</summary>
    private sealed class Server(Func<Seen, (HttpStatusCode Status, string Body)> answer) : HttpMessageHandler
    {
        private readonly Lock _gate = new();

        public List<Seen> Requests { get; } = [];

        protected override HttpResponseMessage Send(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            string body = request.Content is null ? "" : new StreamReader(request.Content.ReadAsStream(cancellationToken)).ReadToEnd();
            var seen = new Seen(request.Method.Method, request.RequestUri!.PathAndQuery, body, request.Headers.Authorization?.ToString(),
                request.Content?.Headers.ContentType?.ToString(),
                request.Headers.TryGetValues("Idempotency-Key", out var keys) ? keys.Single() : null, request.RequestUri.Authority);
            lock (_gate) Requests.Add(seen);
            var (status, text) = answer(seen);
            return new HttpResponseMessage(status) { Content = new StringContent(text, Encoding.UTF8, "application/json") };
        }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(Send(request, cancellationToken));

        public List<Seen> Except(string path) => [.. Requests.Where(r => !r.PathAndQuery.StartsWith(path, StringComparison.Ordinal))];
    }

    private const string PlainConfig = """{"defaults": {}, "overrides": {}}""";

    /// <summary>The query of a list's first page: the default page size and an empty page token.</summary>
    private const string FirstPage = "pageSize=1000&pageToken=";

    private static (IcebergRestClient Client, Server Server) Make(Func<Seen, (HttpStatusCode, string)> answer, string? warehouse = null,
        AuthFactory? auth = null)
    {
        var server = new Server(answer);
        var http = new HttpClient(server);
        return (new IcebergRestClient(Uri, auth?.Make(http), warehouse, http, Fast), server);
    }

    /// <summary>Makes the auth over the same scripted server.</summary>
    private sealed class AuthFactory(Func<HttpClient, Kaminari.Seseragi.Lakehouse.Catalog.Http.ICatalogAuth> make)
    {
        public Kaminari.Seseragi.Lakehouse.Catalog.Http.ICatalogAuth Make(HttpClient http) => make(http);
    }

    /// <summary>A server whose configuration is <paramref name="config"/> and whose other answers come from <paramref name="answer"/>.</summary>
    private static Func<Seen, (HttpStatusCode, string)> With(string config, Func<Seen, (HttpStatusCode, string)> answer) =>
        r => r.PathAndQuery.StartsWith("/v1/config", StringComparison.Ordinal) ? (HttpStatusCode.OK, config) : answer(r);

    // ------------------------------------------------------------------ configuration

    [Fact]
    public void The_configuration_is_asked_for_once_with_the_warehouse()
    {
        var (client, server) = Make(With(PlainConfig, _ => (HttpStatusCode.OK, """{"namespaces": []}""")), warehouse: "s3://wh/a b");

        client.ListNamespaces();
        client.ListNamespaces();

        Assert.Equal(["/v1/config?warehouse=s3%3A%2F%2Fwh%2Fa%20b", $"/v1/namespaces?{FirstPage}", $"/v1/namespaces?{FirstPage}"], server.Requests.Select(r => r.PathAndQuery));
    }

    [Fact]
    public void Settings_are_the_defaults_then_the_clients_then_the_overrides()
    {
        var (client, _) = Make(With("""
            {"defaults": {"prefix": "d", "clients": "4", "warehouse": "default-wh", "a": "1"}, "overrides": {"prefix": "o", "a": "2"}}
            """, _ => (HttpStatusCode.OK, "{}")), warehouse: "mine");

        var properties = client.Properties;

        Assert.Equal(("o", "4", "mine", "2"), (properties["prefix"], properties["clients"], properties["warehouse"], properties["a"]));
        var (overridden, _) = Make(With("""{"defaults": {}, "overrides": {"warehouse": "theirs"}}""", _ => (HttpStatusCode.OK, "{}")), warehouse: "mine");
        Assert.Equal("theirs", overridden.Properties["warehouse"]);
    }

    [Fact]
    public void An_override_of_the_uri_moves_the_client_there_as_pyiceberg_does()
    {
        var (client, server) = Make(With("""{"defaults": {}, "overrides": {"uri": "http://moved.test:9000/base/"}}""",
            _ => (HttpStatusCode.OK, """{"namespaces": []}""")));

        client.ListNamespaces();

        Assert.Equal(("rest.test", "/v1/config"), (server.Requests[0].Host, server.Requests[0].PathAndQuery));
        Assert.Equal(("moved.test:9000", $"/base/v1/namespaces?{FirstPage}"), (server.Requests[1].Host, server.Requests[1].PathAndQuery));
        Assert.Equal("http://moved.test:9000/base/", client.Properties["uri"]);
    }

    [Fact]
    public void A_url_where_no_catalog_answers_is_told_with_what_the_url_should_be()
    {
        var (client, _) = Make(_ => (HttpStatusCode.NotFound, "<html>Not Found</html>"));

        var e = Assert.Throws<CatalogException>(() => client.ListNamespaces());

        Assert.StartsWith("No Iceberg REST catalog answered at http://rest.test (its URL is the address before /v1, such as http://localhost:8181): GET /v1/config failed with status 404", e.Message);
        Assert.Equal(HttpStatusCode.NotFound, e.StatusCode);
    }

    [Fact]
    public void A_warehouse_the_catalog_does_not_know_is_told_as_such()
    {
        var (client, _) = Make(_ => (HttpStatusCode.NotFound,
            """{"error": {"message": "Unable to find warehouse nosuch", "type": "NotFoundException", "code": 404}}"""), warehouse: "nosuch");

        var e = Assert.Throws<CatalogException>(() => client.ListNamespaces());

        Assert.Equal("The catalog at http://rest.test has no warehouse 'nosuch' (check its name; Apache Polaris names a warehouse after its "
                     + "catalog): GET /v1/config failed with status 404 (Not Found): NotFoundException: Unable to find warehouse nosuch", e.Message);
        Assert.Equal(HttpStatusCode.NotFound, e.StatusCode);
        // A 404 that is no Iceberg error is no catalog's, warehouse or not.
        var (none, _) = Make(_ => (HttpStatusCode.NotFound, "<html>Not Found</html>"), warehouse: "nosuch");
        Assert.StartsWith("No Iceberg REST catalog answered at http://rest.test", Assert.Throws<CatalogException>(() => none.ListNamespaces()).Message);
        // Without a warehouse, an Iceberg 404 for the configuration is still told as no catalog there.
        var (bare, _) = Make(_ => (HttpStatusCode.NotFound, """{"error": {"message": "x", "type": "NotFoundException", "code": 404}}"""));
        Assert.StartsWith("No Iceberg REST catalog answered at http://rest.test", Assert.Throws<CatalogException>(() => bare.ListNamespaces()).Message);
        // An error longer than the body kept in the exception (a stack trace in it, say): still the catalog's.
        string trace = new('x', 6000);
        var (verbose, _) = Make(_ => (HttpStatusCode.NotFound,
            $$$"""{"error": {"message": "Unable to find warehouse nosuch", "type": "NotFoundException", "code": 404, "stack": ["{{{trace}}}"]}}"""), warehouse: "nosuch");
        var long404 = Assert.Throws<CatalogException>(() => verbose.ListNamespaces());
        Assert.StartsWith("The catalog at http://rest.test has no warehouse 'nosuch'", long404.Message);
        Assert.EndsWith("...", long404.ResponseBody);
        Assert.Equal(4096 + 3, long404.ResponseBody!.Length);
    }

    [Fact]
    public void A_failed_configuration_is_asked_for_again_at_the_next_call()
    {
        int configs = 0;
        var (client, _) = Make(r => r.PathAndQuery.StartsWith("/v1/config", StringComparison.Ordinal)
            ? ++configs <= 3 ? (HttpStatusCode.ServiceUnavailable, "{}") : (HttpStatusCode.OK, PlainConfig)
            : (HttpStatusCode.OK, """{"namespaces": [["a"]]}"""));

        Assert.Equal(HttpStatusCode.ServiceUnavailable, Assert.Throws<CatalogException>(() => client.ListNamespaces()).StatusCode);
        Assert.Equal(["a"], Assert.Single(client.ListNamespaces()));
    }

    // ------------------------------------------------------------------ paths

    [Fact]
    public void Paths_carry_the_prefix_and_the_namespace_levels_escaped_and_joined_by_the_separator()
    {
        var (client, server) = Make(With("""{"defaults": {}, "overrides": {"prefix": "/cat/one/", "namespace-separator": "%2E"}}""",
            _ => (HttpStatusCode.OK, """{"namespaces": [], "identifiers": [], "namespace": ["a"], "properties": {}}""")));

        client.ListNamespaces(["a b", "x/y"]);
        client.ListTables(["sales", "eu"]);
        client.NamespaceProperties(["a+b"]);

        Assert.Equal(
            [$"/v1/cat/one/namespaces?parent=a%20b%2Ex%2Fy&{FirstPage}", $"/v1/cat/one/namespaces/sales%2Eeu/tables?{FirstPage}", "/v1/cat/one/namespaces/a%2Bb"],
            server.Except("/v1/config").Select(r => r.PathAndQuery));
    }

    [Fact]
    public void Without_a_separator_the_unit_separator_joins_levels()
    {
        var (client, server) = Make(With(PlainConfig, _ => (HttpStatusCode.OK, """{"identifiers": []}""")));

        client.ListTables(["a", "b"]);

        Assert.Equal($"/v1/namespaces/a%1Fb/tables?{FirstPage}", server.Except("/v1/config").Single().PathAndQuery);
    }

    [Fact]
    public void A_namespace_needs_non_empty_levels()
    {
        var (client, server) = Make(With(PlainConfig, _ => (HttpStatusCode.OK, "{}")));

        Assert.Throws<ArgumentException>(() => client.ListTables([]));
        Assert.Throws<ArgumentException>(() => client.ListTables(["a", ""]));
        Assert.Throws<ArgumentException>(() => client.DropNamespace(null!));
        Assert.Throws<ArgumentException>(() => client.TableExists(["a"], ""));
        Assert.Empty(server.Except("/v1/config"));
    }

    [Theory]
    [InlineData("")]
    [InlineData("localhost:8181")]
    [InlineData("ftp://host")]
    public void The_catalog_url_must_be_http(string uri) =>
        Assert.Contains("http://localhost:8181", Assert.Throws<ArgumentException>(() => new IcebergRestClient(uri, null, null, null)).Message);

    // ------------------------------------------------------------------ endpoints

    [Fact]
    public void Without_listed_endpoints_the_specs_defaults_are_served_and_existence_is_asked_by_loading()
    {
        var (client, server) = Make(With(PlainConfig, r => r.PathAndQuery.EndsWith("/missing", StringComparison.Ordinal)
            ? (HttpStatusCode.NotFound, """{"error": {"message": "no", "type": "NoSuchTableException", "code": 404}}""")
            : (HttpStatusCode.OK, """{"metadata": {}}""")));

        Assert.True(client.TableExists(["a"], "t"));
        Assert.False(client.TableExists(["a"], "missing"));

        Assert.All(server.Except("/v1/config"), r => Assert.Equal("GET", r.Method));
    }

    [Fact]
    public void A_listed_head_endpoint_is_used_and_entries_of_other_shapes_are_passed_over()
    {
        var (client, server) = Make(With("""
            {"defaults": {}, "overrides": {}, "endpoints": ["head /v1/{prefix}/namespaces/{namespace}", "POST v1/oauth/tokens",
              "POST https://auth-server.com/token", "GET v1/config", "nonsense"]}
            """, _ => (HttpStatusCode.NoContent, "")));

        Assert.True(client.NamespaceExists(["a"]));
        Assert.Equal("HEAD", server.Except("/v1/config").Single().Method);

        var e = Assert.Throws<CatalogException>(() => client.ListTables(["a"]));
        Assert.Equal("The catalog does not serve listing tables: its configuration does not list the endpoint 'GET /v1/{prefix}/namespaces/{namespace}/tables'.", e.Message);
        Assert.Throws<CatalogException>(() => client.TableExists(["a"], "t")); // neither HEAD nor GET of tables
        Assert.Single(server.Except("/v1/config"));
    }

    // ------------------------------------------------------------------ lists

    [Fact]
    public void Lists_follow_their_page_tokens()
    {
        var (client, server) = Make(With(PlainConfig, r => r.PathAndQuery switch
        {
            $"/v1/namespaces?{FirstPage}" => (HttpStatusCode.OK, """{"namespaces": [["a"], ["b", "c"]], "next-page-token": "p/2"}"""),
            "/v1/namespaces?pageSize=1000&pageToken=p%2F2" => (HttpStatusCode.OK, """{"namespaces": [["d"]], "next-page-token": null}"""),
            $"/v1/namespaces?parent=a&{FirstPage}" => (HttpStatusCode.OK, """{"namespaces": [["a", "b"]], "next-page-token": "n"}"""),
            "/v1/namespaces?parent=a&pageSize=1000&pageToken=n" => (HttpStatusCode.OK, """{"namespaces": [["a", "c"]], "next-page-token": ""}"""),
            $"/v1/namespaces/a/tables?{FirstPage}" => (HttpStatusCode.OK, """{"identifiers": [{"namespace": ["a"], "name": "t1"}], "next-page-token": "x"}"""),
            "/v1/namespaces/a/tables?pageSize=1000&pageToken=x" => (HttpStatusCode.OK, """{"identifiers": [{"namespace": ["a"], "name": "t2"}]}"""),
            _ => (HttpStatusCode.NotFound, "{}"),
        }));

        Assert.Equal([["a"], ["b", "c"], ["d"]], client.ListNamespaces());
        Assert.Equal([["a", "b"], ["a", "c"]], client.ListNamespaces(["a"])); // an empty token ends the list as null does
        Assert.Equal(["t1", "t2"], client.ListTables(["a"]));
        Assert.Equal(7, server.Requests.Count);
    }

    [Theory]
    [InlineData("""{"defaults": {"rest-page-size": "25"}, "overrides": {}}""", 25)]
    [InlineData("""{"defaults": {"rest-page-size": "25"}, "overrides": {"rest-page-size": "7"}}""", 7)]
    [InlineData("""{"defaults": {"rest-page-size": "0"}, "overrides": {}}""", 1000)]
    [InlineData("""{"defaults": {"rest-page-size": "-3"}, "overrides": {}}""", 1000)]
    [InlineData("""{"defaults": {"rest-page-size": "many"}, "overrides": {}}""", 1000)]
    public void Lists_ask_for_the_page_size_the_catalog_names_or_the_default(string config, int size)
    {
        var (client, server) = Make(With(config, _ => (HttpStatusCode.OK, """{"namespaces": [], "identifiers": []}""")));

        client.ListNamespaces();
        client.ListTables(["a"]);

        Assert.Equal([$"/v1/namespaces?pageSize={size}&pageToken=", $"/v1/namespaces/a/tables?pageSize={size}&pageToken="],
            server.Except("/v1/config").Select(r => r.PathAndQuery));
    }

    // ------------------------------------------------------------------ namespaces

    [Fact]
    public void A_namespace_is_created_with_its_properties_and_the_catalogs_are_returned()
    {
        var (client, server) = Make(With(PlainConfig, _ => (HttpStatusCode.OK,
            """{"namespace": ["sales", "eu"], "properties": {"owner": "x", "location": "/wh/sales/eu"}}""")));

        var properties = client.CreateNamespace(["sales", "eu"], new Dictionary<string, string> { ["owner"] = "x" });

        Seen post = server.Except("/v1/config").Single();
        Assert.Equal(("POST", "/v1/namespaces"), (post.Method, post.PathAndQuery));
        Assert.Equal("""{"namespace":["sales","eu"],"properties":{"owner":"x"}}""", post.Body);
        Assert.Equal("application/json; charset=utf-8", post.ContentType);
        Assert.Equal("/wh/sales/eu", properties["location"]);
    }

    [Fact]
    public void Namespace_properties_are_updated_and_the_outcome_read()
    {
        var (client, server) = Make(With(PlainConfig, _ => (HttpStatusCode.OK, """{"updated": ["a"], "removed": ["b"], "missing": ["zz"]}""")));

        IcebergNamespaceUpdate update = client.UpdateNamespaceProperties(["s"], new Dictionary<string, string> { ["a"] = "1" }, ["b", "zz"]);

        Seen post = server.Except("/v1/config").Single();
        Assert.Equal("/v1/namespaces/s/properties", post.PathAndQuery);
        Assert.Equal("""{"removals":["b","zz"],"updates":{"a":"1"}}""", post.Body);
        Assert.Equal(["a"], update.Updated);
        Assert.Equal(["b"], update.Removed);
        Assert.Equal(["zz"], update.Missing);
    }

    [Fact]
    public void A_namespace_is_dropped()
    {
        var (client, server) = Make(With(PlainConfig, _ => (HttpStatusCode.NoContent, "")));

        client.DropNamespace(["a", "b"]);

        Seen delete = server.Except("/v1/config").Single();
        Assert.Equal(("DELETE", "/v1/namespaces/a%1Fb", null), (delete.Method, delete.PathAndQuery, delete.IdempotencyKey));
    }

    // ------------------------------------------------------------------ table operations

    [Fact]
    public void Tables_are_dropped_purged_renamed_and_registered_by_the_specs_requests()
    {
        var (client, server) = Make(With("""{"defaults": {}, "overrides": {"namespace-separator": "%2E"}}""", _ => (HttpStatusCode.NoContent, "")));

        client.DropTable(["a", "b"], "t", purge: false);
        client.DropTable(["a"], "t u", purge: true);
        client.RenameTable(["a"], "t", ["x", "y"], "u");
        client.RegisterTable(["a"], "r", "s3://b/wh/r/metadata/00003-x.metadata.json");

        Assert.Equal(
        [
            ("DELETE", "/v1/namespaces/a%2Eb/tables/t", ""),
            ("DELETE", "/v1/namespaces/a/tables/t%20u?purgeRequested=true", ""),
            ("POST", "/v1/tables/rename", """{"source":{"namespace":["a"],"name":"t"},"destination":{"namespace":["x","y"],"name":"u"}}"""),
            ("POST", "/v1/namespaces/a/register", """{"name":"r","metadata-location":"s3://b/wh/r/metadata/00003-x.metadata.json"}"""),
        ], server.Except("/v1/config").Select(r => (r.Method, r.PathAndQuery, r.Body)));
    }

    [Fact]
    public void Dropping_or_renaming_a_table_the_catalog_lacks_is_not_found_and_a_taken_name_is_refused()
    {
        const string missing = """{"error": {"message": "Table does not exist: a.t", "type": "NoSuchTableException", "code": 404}}""";
        var (client, _) = Make(With(PlainConfig, r => r.PathAndQuery.Contains("register", StringComparison.Ordinal)
            ? (HttpStatusCode.Conflict, """{"error": {"message": "Table already exists: a.r", "type": "AlreadyExistsException", "code": 409}}""")
            : (HttpStatusCode.NotFound, missing)));

        var dropped = Assert.Throws<IcebergTableNotFoundException>(() => client.DropTable(["a"], "t", false));
        Assert.StartsWith("The catalog has no table a.t: DELETE", dropped.Message);
        Assert.Equal(HttpStatusCode.NotFound, Assert.IsType<CatalogException>(dropped.InnerException).StatusCode);
        Assert.StartsWith("The catalog has no table a.t (or no namespace b): POST",
            Assert.Throws<IcebergTableNotFoundException>(() => client.RenameTable(["a"], "t", ["b"], "u")).Message);
        var taken = Assert.Throws<CatalogException>(() => client.RegisterTable(["a"], "r", "/wh/r/metadata/v1.metadata.json"));
        Assert.Equal(HttpStatusCode.Conflict, taken.StatusCode);
        Assert.EndsWith("AlreadyExistsException: Table already exists: a.r", taken.Message);
        Assert.Throws<ArgumentException>(() => client.RenameTable(["a"], "t", [], "u"));
        Assert.Throws<ArgumentException>(() => client.RegisterTable(["a"], "r", " "));
    }

    // ------------------------------------------------------------------ idempotency

    [Fact]
    public void A_server_taking_idempotency_keys_gets_one_per_change_and_the_same_one_on_a_retry()
    {
        int posts = 0;
        var (client, server) = Make(With("""{"defaults": {}, "overrides": {}, "idempotency-key-lifetime": "PT30M"}""", r => r.Method switch
        {
            "POST" => ++posts == 1 ? (HttpStatusCode.ServiceUnavailable, "{}") : (HttpStatusCode.OK, """{"namespace": ["a"]}"""),
            _ => (HttpStatusCode.OK, """{"namespaces": []}"""),
        }));

        client.CreateNamespace(["a"]);
        client.CreateNamespace(["b"]);
        client.ListNamespaces();

        List<Seen> requests = server.Except("/v1/config");
        Assert.Equal(4, requests.Count);
        Assert.Equal(requests[0].IdempotencyKey, requests[1].IdempotencyKey); // the retry
        Assert.Equal(7, Guid.Parse(requests[0].IdempotencyKey!).Version); // UUIDv7, as the spec asks
        Assert.NotEqual(requests[1].IdempotencyKey, requests[2].IdempotencyKey);
        Assert.Null(requests[3].IdempotencyKey); // a read
    }

    [Fact]
    public void Without_idempotency_keys_a_change_is_sent_once()
    {
        var (client, server) = Make(With(PlainConfig, _ => (HttpStatusCode.ServiceUnavailable, "{}")));

        Assert.Throws<CatalogException>(() => client.CreateNamespace(["a"]));

        Assert.Null(Assert.Single(server.Except("/v1/config")).IdempotencyKey);
    }

    // ------------------------------------------------------------------ errors

    [Fact]
    public void An_iceberg_error_is_told_by_its_type_and_message_without_its_stack()
    {
        const string error = """
            {"error": {"message": "Namespace already exists: sales", "type": "AlreadyExistsException", "code": 409,
              "stack": ["org.apache.iceberg.exceptions.AlreadyExistsException: Namespace already exists: sales", "\tat ..."]}}
            """;
        var (client, _) = Make(With(PlainConfig, _ => (HttpStatusCode.Conflict, error)));

        var e = Assert.Throws<CatalogException>(() => client.CreateNamespace(["sales"]));

        Assert.Equal("POST /v1/namespaces failed with status 409 (Conflict): AlreadyExistsException: Namespace already exists: sales", e.Message);
        Assert.Equal(HttpStatusCode.Conflict, e.StatusCode);
        Assert.Contains("\"stack\"", e.ResponseBody);
    }

    [Fact]
    public void An_error_that_is_not_icebergs_shows_its_body()
    {
        var (client, _) = Make(With(PlainConfig, _ => (HttpStatusCode.BadRequest, "<html>Suspicious Path Character</html>")));

        var e = Assert.Throws<CatalogException>(() => client.ListTables(["a"]));

        Assert.Equal("GET /v1/namespaces/a/tables failed with status 400 (Bad Request), response body: <html>Suspicious Path Character</html>", e.Message);
    }

    [Fact]
    public void Existence_is_false_only_for_not_found()
    {
        var (client, _) = Make(With(PlainConfig, _ => (HttpStatusCode.Forbidden, """{"error": {"message": "no", "type": "ForbiddenException", "code": 403}}""")));

        Assert.Equal(HttpStatusCode.Forbidden, Assert.Throws<CatalogException>(() => client.NamespaceExists(["a"])).StatusCode);
    }

    [Fact]
    public void A_disposed_client_refuses_every_call()
    {
        var (client, server) = Make(With(PlainConfig, _ => (HttpStatusCode.OK, "{}")));
        client.Dispose();

        Assert.Throws<ObjectDisposedException>(() => client.ListNamespaces());
        Assert.Throws<ObjectDisposedException>(() => client.Properties);
        Assert.Empty(server.Requests);
    }

    // ------------------------------------------------------------------ OAuth2

    private sealed class Clock
    {
        public DateTimeOffset Now { get; set; } = new(2026, 11, 29, 0, 0, 0, TimeSpan.Zero);
    }

    private static AuthFactory OAuth(Clock clock, string? scope = null) =>
        new(http => new OAuth2ClientCredentials($"{Uri}/v1/oauth/tokens", "my id", "s&cret", scope, http, () => clock.Now, Fast));

    private static Func<Seen, (HttpStatusCode, string)> Tokens(Func<int, (HttpStatusCode, string)> token)
    {
        int issued = 0;
        return r => r.PathAndQuery == "/v1/oauth/tokens"
            ? token(++issued)
            : r.PathAndQuery.StartsWith("/v1/config", StringComparison.Ordinal) ? (HttpStatusCode.OK, PlainConfig) : (HttpStatusCode.OK, """{"namespaces": []}""");
    }

    [Fact]
    public void A_token_is_asked_for_with_the_client_credentials_and_sent_with_every_request()
    {
        var clock = new Clock();
        var (client, server) = Make(Tokens(n => (HttpStatusCode.OK, $$"""{"access_token": "tok{{n}}", "token_type": "bearer", "expires_in": 3600}""")),
            auth: OAuth(clock));

        client.ListNamespaces();
        client.ListNamespaces();

        Seen token = server.Requests[0];
        Assert.Equal(("POST", "/v1/oauth/tokens", null), (token.Method, token.PathAndQuery, token.Authorization));
        Assert.Equal("grant_type=client_credentials&client_id=my%20id&client_secret=s%26cret&scope=catalog", token.Body);
        Assert.Equal("application/x-www-form-urlencoded", token.ContentType);
        Assert.All(server.Requests.Skip(1), r => Assert.Equal("Bearer tok1", r.Authorization));
        Assert.Equal(4, server.Requests.Count); // one token, the configuration, two lists
    }

    [Theory]
    [InlineData(3600, 3299, 1)] // renewed five minutes before it expires
    [InlineData(3600, 3300, 2)]
    [InlineData(60, 29, 1)] // a short life: renewed at half of it
    [InlineData(60, 30, 2)]
    public void A_token_is_renewed_before_it_expires(int life, int later, int tokens)
    {
        var clock = new Clock();
        var (client, server) = Make(Tokens(n => (HttpStatusCode.OK, $$"""{"access_token": "tok{{n}}", "token_type": "Bearer", "expires_in": {{life}}}""")),
            auth: OAuth(clock));

        client.ListNamespaces();
        clock.Now = clock.Now.AddSeconds(later);
        client.ListNamespaces();

        Assert.Equal(tokens, server.Requests.Count(r => r.PathAndQuery == "/v1/oauth/tokens"));
        Assert.Equal($"Bearer tok{tokens}", server.Requests[^1].Authorization);
    }

    [Fact]
    public void A_token_without_a_lifetime_is_kept()
    {
        var clock = new Clock();
        var (client, server) = Make(Tokens(_ => (HttpStatusCode.OK, """{"access_token": "client-credentials-token:sub=a", "token_type": "Bearer"}""")),
            auth: OAuth(clock, scope: "PRINCIPAL_ROLE:ALL"));

        client.ListNamespaces();
        clock.Now = clock.Now.AddDays(30);
        client.ListNamespaces();

        Assert.Single(server.Requests, r => r.PathAndQuery == "/v1/oauth/tokens");
        Assert.EndsWith("&scope=PRINCIPAL_ROLE%3AALL", server.Requests[0].Body);
    }

    [Fact]
    public void A_request_refused_as_unauthorized_gets_a_fresh_token_and_is_sent_once_more()
    {
        int lists = 0;
        int issued = 0;
        var (client, server) = Make(r => r.PathAndQuery switch
        {
            "/v1/oauth/tokens" => (HttpStatusCode.OK, $$"""{"access_token": "tok{{++issued}}", "token_type": "Bearer"}"""),
            "/v1/config" => (HttpStatusCode.OK, PlainConfig),
            _ => ++lists == 1 ? (HttpStatusCode.Unauthorized, """{"error": {"message": "expired", "type": "NotAuthorizedException", "code": 401}}""")
                : (HttpStatusCode.OK, """{"namespaces": []}"""),
        }, auth: OAuth(new Clock()));

        client.ListNamespaces();

        Assert.Equal(["Bearer tok1", "Bearer tok2"], server.Requests.Where(r => r.PathAndQuery == $"/v1/namespaces?{FirstPage}").Select(r => r.Authorization));
        Assert.Equal(2, issued);
    }

    [Fact]
    public void A_request_refused_twice_or_with_a_fixed_token_is_not_sent_again()
    {
        var (client, server) = Make(r => r.PathAndQuery switch
        {
            "/v1/oauth/tokens" => (HttpStatusCode.OK, """{"access_token": "t", "token_type": "Bearer"}"""),
            "/v1/config" => (HttpStatusCode.OK, PlainConfig),
            _ => (HttpStatusCode.Unauthorized, "{}"),
        }, auth: OAuth(new Clock()));
        Assert.Equal(HttpStatusCode.Unauthorized, Assert.Throws<CatalogException>(() => client.ListNamespaces()).StatusCode);
        Assert.Equal(2, server.Requests.Count(r => r.PathAndQuery == $"/v1/namespaces?{FirstPage}")); // once more with a fresh token, then given up
        Assert.Equal(2, server.Requests.Count(r => r.PathAndQuery == "/v1/oauth/tokens"));

        var (fixedToken, fixedServer) = Make(With(PlainConfig, _ => (HttpStatusCode.Unauthorized, "{}")),
            auth: new AuthFactory(_ => new Kaminari.Seseragi.Lakehouse.Catalog.Http.BearerAuth("t")));
        Assert.Throws<CatalogException>(() => fixedToken.ListNamespaces());
        Assert.Single(fixedServer.Requests, r => r.PathAndQuery == $"/v1/namespaces?{FirstPage}");
    }

    [Fact]
    public void A_token_held_is_used_while_renewing_it_fails_and_until_it_expires()
    {
        var clock = new Clock();
        int issued = 0;
        bool down = false;
        var (client, _) = Make(r => r.PathAndQuery switch
        {
            "/v1/oauth/tokens" => down ? (HttpStatusCode.ServiceUnavailable, "{}")
                : (HttpStatusCode.OK, $$"""{"access_token": "tok{{++issued}}", "token_type": "Bearer", "expires_in": 3600}"""),
            "/v1/config" => (HttpStatusCode.OK, PlainConfig),
            _ => (HttpStatusCode.OK, """{"namespaces": []}"""),
        }, auth: OAuth(clock));

        client.ListNamespaces();
        down = true;
        clock.Now = clock.Now.AddSeconds(3400); // due for renewal, still valid
        client.ListNamespaces();
        clock.Now = clock.Now.AddSeconds(300); // expired
        Assert.Contains("gave no token", Assert.Throws<CatalogAuthorizationException>(() => client.ListNamespaces()).Message);
        down = false;
        client.ListNamespaces();

        Assert.Equal(2, issued);
    }

    /// <summary>
    /// The token endpoint failing (with any status) is no answer of the catalog's: not "no table", not "does not exist",
    /// not a commit whose fate is unknown (it was never sent).
    /// </summary>
    [Theory]
    [InlineData(HttpStatusCode.NotFound)]
    [InlineData(HttpStatusCode.Conflict)]
    [InlineData(HttpStatusCode.InternalServerError)]
    public void A_token_endpoint_failure_is_no_answer_of_the_catalog(HttpStatusCode status)
    {
        var clock = new Clock();
        bool down = false;
        var (client, server) = Make(r => r.PathAndQuery switch
        {
            "/v1/oauth/tokens" => down ? (status, "{}") : (HttpStatusCode.OK, """{"access_token": "t", "token_type": "Bearer", "expires_in": 60}"""),
            "/v1/config" => (HttpStatusCode.OK, PlainConfig),
            _ => (HttpStatusCode.OK, """{"namespaces": []}"""),
        }, auth: OAuth(clock));
        client.ListNamespaces();
        down = true;
        clock.Now = clock.Now.AddMinutes(5); // the token expired: a new one is needed
        int sent = server.Requests.Count(r => r.PathAndQuery != "/v1/oauth/tokens");

        Assert.Equal(status, Assert.Throws<CatalogAuthorizationException>(() => client.TableExists(["a"], "t")).StatusCode);
        Assert.Throws<CatalogAuthorizationException>(() => client.LoadTable(["a"], "t"));
        Assert.Throws<CatalogAuthorizationException>(() => client.CommitTable(["a"], "t", static _ => { }, static _ => { }));
        Assert.Equal(sent, server.Requests.Count(r => r.PathAndQuery != "/v1/oauth/tokens")); // nothing reached the catalog
    }

    [Fact]
    public void A_token_answer_that_is_not_JSON_is_an_authorization_failure_and_a_held_token_stays_in_use()
    {
        var clock = new Clock();
        bool broken = false;
        var (client, _) = Make(r => r.PathAndQuery switch
        {
            "/v1/oauth/tokens" => broken ? (HttpStatusCode.OK, "<html>maintenance</html>")
                : (HttpStatusCode.OK, """{"access_token": "t", "token_type": "Bearer", "expires_in": 3600}"""),
            "/v1/config" => (HttpStatusCode.OK, PlainConfig),
            _ => (HttpStatusCode.OK, """{"namespaces": []}"""),
        }, auth: OAuth(clock));
        client.ListNamespaces();
        broken = true;
        clock.Now = clock.Now.AddSeconds(3400); // due for renewal, still good: the held token goes on
        client.ListNamespaces();
        clock.Now = clock.Now.AddSeconds(300); // expired
        var e = Assert.Throws<CatalogAuthorizationException>(() => client.ListNamespaces());
        Assert.StartsWith("The catalog's OAuth2 token endpoint (http://rest.test/v1/oauth/tokens) answered no token: ", e.Message);
    }

    [Fact]
    public void A_refused_token_tells_the_oauth_error()
    {
        var (client, server) = Make(Tokens(_ => (HttpStatusCode.Unauthorized, """{"error": "invalid_client", "error_description": "Bad secret"}""")),
            auth: OAuth(new Clock()));

        var e = Assert.Throws<CatalogAuthorizationException>(() => client.ListNamespaces());
        // The token endpoint's 401 is no refusal of a catalog request: nothing is sent again for a fresh token.
        Assert.Single(server.Requests, r => r.PathAndQuery == "/v1/oauth/tokens");

        Assert.Equal(
            "The catalog's OAuth2 token endpoint (http://rest.test/v1/oauth/tokens) gave no token for the client credentials: "
            + "POST /v1/oauth/tokens failed with status 401 (Unauthorized): invalid_client: Bad secret", e.Message);
        Assert.Equal(HttpStatusCode.Unauthorized, e.StatusCode);
    }

    [Theory]
    [InlineData(null, "catalog")]
    [InlineData("PRINCIPAL_ROLE:reader", "PRINCIPAL_ROLE:reader")]
    public void A_scope_the_catalog_does_not_grant_is_told_with_the_scope_to_ask_for(string? scope, string asked)
    {
        var (client, _) = Make(Tokens(_ => (HttpStatusCode.BadRequest, """{"error": "invalid_scope", "error_description": "The scope is invalid", "error_uri": null}""")),
            auth: OAuth(new Clock(), scope));

        var e = Assert.Throws<CatalogAuthorizationException>(() => client.ListNamespaces());

        Assert.EndsWith(
            $"failed with status 400 (Bad Request): invalid_scope: The scope is invalid (the scope asked for is '{asked}': pass the scope "
            + "the catalog grants; Apache Polaris grants PRINCIPAL_ROLE:ALL or PRINCIPAL_ROLE:<role>)", e.Message);
        Assert.Equal(HttpStatusCode.BadRequest, e.StatusCode);
    }

    [Fact]
    public void A_catalog_that_asks_for_credentials_none_were_given_for_says_to_pass_them()
    {
        var (client, _) = Make(_ => (HttpStatusCode.Unauthorized, ""));

        var e = Assert.Throws<CatalogException>(() => client.ListNamespaces());

        Assert.StartsWith("The catalog at http://rest.test asks for credentials and none were given: pass its credentials (IcebergRestCredentials: "
                          + "OAuth2 client credentials, a bearer token or SigV4). GET /v1/config failed with status 401", e.Message);
        Assert.Equal(HttpStatusCode.Unauthorized, e.StatusCode);
        // With credentials, a refusal is the catalog's word on them, not a missing credential.
        var (fixedToken, _) = Make(With(PlainConfig, _ => (HttpStatusCode.Unauthorized, "{}")),
            auth: new AuthFactory(_ => new Kaminari.Seseragi.Lakehouse.Catalog.Http.BearerAuth("t")));
        Assert.StartsWith("GET /v1/namespaces", Assert.Throws<CatalogException>(() => fixedToken.ListNamespaces()).Message);
    }

    [Theory]
    [InlineData("""{"token_type": "Bearer"}""", "answered without an access_token")]
    [InlineData("""{"access_token": "t", "token_type": "mac"}""", "gave a token of type 'mac'")]
    public void A_token_answer_that_cannot_be_used_is_refused(string answer, string message)
    {
        var (client, _) = Make(Tokens(_ => (HttpStatusCode.OK, answer)), auth: OAuth(new Clock()));

        Assert.Contains(message, Assert.Throws<CatalogAuthorizationException>(() => client.ListNamespaces()).Message);
    }
}
