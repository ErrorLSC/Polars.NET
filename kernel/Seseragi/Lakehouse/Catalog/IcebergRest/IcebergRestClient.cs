using System.Collections.Frozen;
using System.Net;
using System.Text.Json;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Identifiers;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Catalog.Http;

namespace Kaminari.Seseragi.Lakehouse.Catalog.IcebergRest;

/// <summary>What a change of a namespace's properties did, as the catalog reports it.</summary>
/// <param name="Updated">The properties set.</param>
/// <param name="Removed">The properties removed.</param>
/// <param name="Missing">The properties asked to be removed that were not there.</param>
internal sealed record IcebergNamespaceUpdate(string[] Updated, string[] Removed, string[] Missing);

/// <summary>
/// A client for an Iceberg REST catalog (the REST catalog OpenAPI spec): its configuration, namespaces and tables. The
/// configuration is asked for at the first call (<c>GET /v1/config</c>) and its settings laid out as the spec says:
/// the server's defaults, then the client's (<c>uri</c>, the warehouse), then the server's overrides; they give the
/// catalog's URL (an override of <c>uri</c> moves the client there, as pyiceberg does), the path prefix, the namespace
/// separator, the endpoints the server serves and whether it takes idempotency keys (UUIDv7). Thread-safe.
/// </summary>
internal sealed class IcebergRestClient : IDisposable
{
    /// <summary>The separator of namespace levels in paths when the configuration names none (the unit separator).</summary>
    internal const string DefaultSeparator = "%1F";

    /// <summary>The endpoints a server serves when its configuration does not list them (the spec's list).</summary>
    private static readonly FrozenSet<string> DefaultEndpoints = FrozenSet.ToFrozenSet<string>(
    [
        "GET /v1/{prefix}/namespaces", "POST /v1/{prefix}/namespaces", "GET /v1/{prefix}/namespaces/{namespace}",
        "DELETE /v1/{prefix}/namespaces/{namespace}", "POST /v1/{prefix}/namespaces/{namespace}/properties",
        "GET /v1/{prefix}/namespaces/{namespace}/tables", "POST /v1/{prefix}/namespaces/{namespace}/tables",
        "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}", "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}",
        "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}", "POST /v1/{prefix}/namespaces/{namespace}/register",
        "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/metrics", "POST /v1/{prefix}/tables/rename",
        "POST /v1/{prefix}/transactions/commit",
    ], StringComparer.Ordinal);

    private const string ListNamespacesEndpoint = "GET /v1/{prefix}/namespaces";
    private const string CreateNamespaceEndpoint = "POST /v1/{prefix}/namespaces";
    private const string NamespaceExistsEndpoint = "HEAD /v1/{prefix}/namespaces/{namespace}";
    private const string LoadNamespaceEndpoint = "GET /v1/{prefix}/namespaces/{namespace}";
    private const string DropNamespaceEndpoint = "DELETE /v1/{prefix}/namespaces/{namespace}";
    private const string NamespacePropertiesEndpoint = "POST /v1/{prefix}/namespaces/{namespace}/properties";
    private const string ListTablesEndpoint = "GET /v1/{prefix}/namespaces/{namespace}/tables";
    private const string TableExistsEndpoint = "HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}";
    private const string LoadTableEndpoint = "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}";

    private static readonly byte[][] ConfigNames = JsonFields.Names("defaults", "overrides", "endpoints", "idempotency-key-lifetime");
    private static readonly byte[][] ErrorNames = JsonFields.Names("error");
    private static readonly byte[][] ErrorModelNames = JsonFields.Names("message", "type", "code");
    private static readonly byte[][] NamespacesPage = JsonFields.Names("namespaces", "next-page-token");
    private static readonly byte[][] TablesPage = JsonFields.Names("identifiers", "next-page-token");
    private static readonly byte[][] IdentifierNames = JsonFields.Names("namespace", "name");
    private static readonly byte[][] NamespaceNames = JsonFields.Names("namespace", "properties");
    private static readonly byte[][] UpdateNames = JsonFields.Names("updated", "removed", "missing");

    private readonly string _uri;
    private readonly string? _warehouse;
    private readonly CatalogTransport _transport;
    private readonly object _lock = new();
    private Session? _session;
    private volatile bool _disposed;

    /// <summary>The settings the configuration gave.</summary>
    /// <param name="Base">The URL paths start with: the catalog's <c>/v1</c> and the prefix, if any.</param>
    /// <param name="Separator">The namespace separator in paths, URL-encoded.</param>
    /// <param name="Endpoints">The endpoints the server serves (<c>VERB /v1/...</c>).</param>
    /// <param name="Idempotency">Whether the server takes idempotency keys.</param>
    /// <param name="Properties">The catalog's settings.</param>
    private sealed record Session(string Base, string Separator, FrozenSet<string> Endpoints, bool Idempotency, FrozenDictionary<string, string> Properties);

    /// <param name="uri">The catalog's URL, before <c>/v1</c> (for example <c>http://localhost:8181</c>).</param>
    /// <param name="auth">How requests are authorized; null for none.</param>
    /// <param name="warehouse">The warehouse to ask the configuration for; null for the server's default.</param>
    /// <param name="httpClient">The client to send through (the caller keeps ownership); null for the shared one.</param>
    /// <param name="retry">How safe requests are retried (tests make it fast).</param>
    public IcebergRestClient(string uri, ICatalogAuth? auth, string? warehouse, HttpClient? httpClient, RetrySettings? retry = null)
    {
        if (string.IsNullOrWhiteSpace(uri) || !Uri.TryCreate(uri.Trim(), UriKind.Absolute, out Uri? parsed) || parsed.Scheme is not ("http" or "https"))
            throw new ArgumentException($"The catalog URL must be an absolute http:// or https:// URL, such as http://localhost:8181; '{uri}' is not.", nameof(uri));
        _uri = uri.Trim().TrimEnd('/');
        _warehouse = string.IsNullOrEmpty(warehouse) ? null : warehouse;
        _transport = new CatalogTransport(auth, httpClient, retry, Explain);
    }

    /// <summary>The catalog's settings: its configuration's defaults, the client's, then its overrides.</summary>
    /// <exception cref="CatalogException">The configuration could not be read.</exception>
    public FrozenDictionary<string, string> Properties => Current().Properties;

    // ------------------------------------------------------------------
    // Namespaces
    // ------------------------------------------------------------------

    /// <summary>The namespaces directly under <paramref name="parent"/> (the top level for null or none), each by its levels.</summary>
    /// <exception cref="CatalogException">The catalog refused it (a parent it lacks: status 404) or could not be reached.</exception>
    public List<string[]> ListNamespaces(string[]? parent = null)
    {
        Session session = Require(ListNamespacesEndpoint, "listing namespaces");
        string url = $"{session.Base}/namespaces";
        if (parent is { Length: > 0 }) url += $"?parent={Path(session, parent, nameof(parent))}";
        List<string[]> namespaces = [];
        Pages(url, NamespacesPage, (s, item) => namespaces.Add(CatalogJson.Strings(s, item)));
        return namespaces;
    }

    /// <summary>Creates a namespace with properties.</summary>
    /// <returns>The namespace's properties as the catalog keeps them (it may add some, such as <c>location</c>).</returns>
    /// <exception cref="CatalogException">It exists (status 409), or the catalog refused it or could not be reached.</exception>
    public Dictionary<string, string> CreateNamespace(string[] ns, IReadOnlyDictionary<string, string>? properties = null)
    {
        Session session = Require(CreateNamespaceEndpoint, "creating namespaces");
        string[] levels = Levels(ns, nameof(ns));
        using NativeBufferWriter body = CatalogJson.Write(w =>
        {
            w.WriteStartArray("namespace");
            foreach (string level in levels) w.WriteStringValue(level);
            w.WriteEndArray();
            w.WriteStartObject("properties");
            foreach (var (key, value) in properties ?? EmptyProperties) w.WriteString(key, value);
            w.WriteEndObject();
        });
        using HttpAnswer answer = Mutate(session, HttpMethod.Post, $"{session.Base}/namespaces", body.WrittenMemory);
        return NamespaceProperties(answer);
    }

    /// <summary>Whether the namespace exists (by <c>HEAD</c> when the server serves it, else by loading it).</summary>
    /// <exception cref="CatalogException">The catalog could not answer.</exception>
    public bool NamespaceExists(string[] ns)
    {
        Session session = Current();
        string url = $"{session.Base}/namespaces/{Path(session, ns, nameof(ns))}";
        return Exists(session, NamespaceExistsEndpoint, LoadNamespaceEndpoint, url, "loading namespaces");
    }

    /// <summary>The namespace's properties.</summary>
    /// <exception cref="CatalogException">The namespace does not exist (status 404), or the catalog could not answer.</exception>
    public Dictionary<string, string> NamespaceProperties(string[] ns)
    {
        Session session = Require(LoadNamespaceEndpoint, "loading namespaces");
        using HttpAnswer answer = Send(HttpMethod.Get, $"{session.Base}/namespaces/{Path(session, ns, nameof(ns))}");
        return NamespaceProperties(answer);
    }

    /// <summary>Sets and removes properties of a namespace.</summary>
    /// <exception cref="CatalogException">The namespace does not exist (status 404), a property is both set and removed
    /// (status 422), or the catalog refused it or could not be reached.</exception>
    public IcebergNamespaceUpdate UpdateNamespaceProperties(string[] ns, IReadOnlyDictionary<string, string>? updates, IEnumerable<string>? removals)
    {
        Session session = Require(NamespacePropertiesEndpoint, "changing namespace properties");
        string path = Path(session, ns, nameof(ns));
        string[] removed = [.. removals ?? []];
        using NativeBufferWriter body = CatalogJson.Write(w =>
        {
            w.WriteStartArray("removals");
            foreach (string key in removed) w.WriteStringValue(key);
            w.WriteEndArray();
            w.WriteStartObject("updates");
            foreach (var (key, value) in updates ?? EmptyProperties) w.WriteString(key, value);
            w.WriteEndObject();
        });
        using HttpAnswer answer = Mutate(session, HttpMethod.Post, $"{session.Base}/namespaces/{path}/properties", body.WrittenMemory);
        ReadOnlySpan<byte> s = answer.Body;
        Span<JsonSlot> f = stackalloc JsonSlot[UpdateNames.Length];
        CatalogJson.Fields(s, CatalogJson.Root(s), UpdateNames, f);
        return new IcebergNamespaceUpdate(CatalogJson.Strings(s, f[0]), CatalogJson.Strings(s, f[1]), CatalogJson.Strings(s, f[2]));
    }

    /// <summary>Drops an empty namespace.</summary>
    /// <exception cref="CatalogException">The namespace does not exist (status 404), is not empty (status 409), or the
    /// catalog refused it or could not be reached.</exception>
    public void DropNamespace(string[] ns)
    {
        Session session = Require(DropNamespaceEndpoint, "dropping namespaces");
        using HttpAnswer answer = Mutate(session, HttpMethod.Delete, $"{session.Base}/namespaces/{Path(session, ns, nameof(ns))}", null);
    }

    // ------------------------------------------------------------------
    // Tables
    // ------------------------------------------------------------------

    /// <summary>The names of the tables in a namespace.</summary>
    /// <exception cref="CatalogException">The namespace does not exist (status 404), or the catalog could not answer.</exception>
    public List<string> ListTables(string[] ns)
    {
        Session session = Require(ListTablesEndpoint, "listing tables");
        List<string> tables = [];
        Pages($"{session.Base}/namespaces/{Path(session, ns, nameof(ns))}/tables", TablesPage, (s, item) =>
        {
            Span<JsonSlot> f = stackalloc JsonSlot[IdentifierNames.Length];
            CatalogJson.Fields(s, item, IdentifierNames, f);
            tables.Add(CatalogJson.Required(s, f[1], "name"));
        });
        return tables;
    }

    /// <summary>Whether the table exists (by <c>HEAD</c> when the server serves it, else by loading it).</summary>
    /// <exception cref="CatalogException">The catalog could not answer.</exception>
    public bool TableExists(string[] ns, string table)
    {
        Session session = Current();
        string url = $"{session.Base}/namespaces/{Path(session, ns, nameof(ns))}/tables/{Name(table)}";
        return Exists(session, TableExistsEndpoint, LoadTableEndpoint, url, "loading tables");
    }

    /// <summary>Closes the client: every later call throws <see cref="ObjectDisposedException"/>.</summary>
    public void Dispose() => _disposed = true;

    // ------------------------------------------------------------------
    // Requests
    // ------------------------------------------------------------------

    private static readonly FrozenDictionary<string, string> EmptyProperties = FrozenDictionary<string, string>.Empty;

    private delegate void ItemReader(ReadOnlySpan<byte> source, JsonSlot item);

    private HttpAnswer Send(HttpMethod method, string url, ReadOnlyMemory<byte>? body = null, bool idempotent = false,
        IReadOnlyList<KeyValuePair<string, string>>? headers = null)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        return _transport.SendAsync(method, url, body, async: false, default, idempotent, headers).GetAwaiter().GetResult();
    }

    /// <summary>A request that changes the catalog: with an idempotency key when the server takes them (and then safe to retry).</summary>
    private HttpAnswer Mutate(Session session, HttpMethod method, string url, ReadOnlyMemory<byte>? body) =>
        session.Idempotency
            ? Send(method, url, body, idempotent: true, headers: [new("Idempotency-Key", Uuid7.New().ToString())])
            : Send(method, url, body);

    /// <summary>Reads every page of a list, following <c>next-page-token</c>; <paramref name="names"/>: the list's name, then the token's.</summary>
    private void Pages(string url, byte[][] names, ItemReader read)
    {
        string? token = null;
        Span<JsonSlot> f = stackalloc JsonSlot[2];
        do
        {
            string page = token is null ? url : $"{url}{(url.Contains('?') ? '&' : '?')}pageToken={Uri.EscapeDataString(token)}";
            using HttpAnswer answer = Send(HttpMethod.Get, page);
            ReadOnlySpan<byte> s = answer.Body;
            CatalogJson.Fields(s, CatalogJson.Root(s), names, f);
            foreach (JsonSlot item in CatalogJson.Items(s, f[0])) read(s, item);
            token = CatalogJson.Str(s, f[1]);
        }
        while (!string.IsNullOrEmpty(token));
    }

    private bool Exists(Session session, string headEndpoint, string getEndpoint, string url, string what)
    {
        bool head = session.Endpoints.Contains(headEndpoint);
        if (!head && !session.Endpoints.Contains(getEndpoint)) throw NotServed(getEndpoint, what);
        try
        {
            using HttpAnswer answer = Send(head ? HttpMethod.Head : HttpMethod.Get, url);
            return true;
        }
        catch (CatalogException e) when (e.StatusCode == HttpStatusCode.NotFound)
        {
            return false;
        }
    }

    private static Dictionary<string, string> NamespaceProperties(HttpAnswer answer)
    {
        ReadOnlySpan<byte> s = answer.Body;
        if (s.IsEmpty) return new(StringComparer.Ordinal);
        Span<JsonSlot> f = stackalloc JsonSlot[NamespaceNames.Length];
        CatalogJson.Fields(s, CatalogJson.Root(s), NamespaceNames, f);
        return CatalogJson.Map(s, f[1]) ?? new(StringComparer.Ordinal);
    }

    // ------------------------------------------------------------------
    // Configuration
    // ------------------------------------------------------------------

    /// <summary>The configuration, asked for once (again after a failure).</summary>
    private Session Current()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_session is { } session) return session;
        lock (_lock)
        {
            return _session ??= Configure();
        }
    }

    /// <summary>The configuration when the server serves <paramref name="endpoint"/>.</summary>
    /// <exception cref="CatalogException">It does not.</exception>
    private Session Require(string endpoint, string what)
    {
        Session session = Current();
        return session.Endpoints.Contains(endpoint) ? session : throw NotServed(endpoint, what);
    }

    private static CatalogException NotServed(string endpoint, string what) =>
        new($"The catalog does not serve {what}: its configuration does not list the endpoint '{endpoint}'.");

    private Session Configure()
    {
        string url = _warehouse is null ? $"{_uri}/v1/config" : $"{_uri}/v1/config?warehouse={Uri.EscapeDataString(_warehouse)}";
        HttpAnswer answer;
        try
        {
            answer = Send(HttpMethod.Get, url);
        }
        catch (CatalogException e) when (e.StatusCode == HttpStatusCode.NotFound && e is not CatalogAuthorizationException)
        {
            throw e.Explained(
                $"No Iceberg REST catalog answered at {_uri} (its URL is the address before /v1, such as http://localhost:8181): {e.Message}");
        }
        using (answer)
        {
            return Configure(answer.Body);
        }
    }

    private Session Configure(ReadOnlySpan<byte> s)
    {
        Span<JsonSlot> f = stackalloc JsonSlot[ConfigNames.Length];
        CatalogJson.Fields(s, CatalogJson.Root(s), ConfigNames, f);

        var properties = CatalogJson.Map(s, f[0]) ?? new Dictionary<string, string>(StringComparer.Ordinal);
        properties["uri"] = _uri;
        if (_warehouse is not null) properties["warehouse"] = _warehouse;
        if (CatalogJson.Map(s, f[1]) is { } overrides)
        {
            foreach (var (key, value) in overrides) properties[key] = value;
        }

        string root = properties["uri"].Trim().TrimEnd('/') + "/v1";
        string prefix = properties.TryGetValue("prefix", out string? p) ? p.Trim('/') : "";
        string separator = properties.TryGetValue("namespace-separator", out string? sep) && sep.Length > 0 ? sep : DefaultSeparator;
        FrozenSet<string> endpoints = f[2].Type == JsonTokenType.StartArray
            ? CatalogJson.Strings(s, f[2]).Select(Endpoint).OfType<string>().ToFrozenSet(StringComparer.Ordinal)
            : DefaultEndpoints;
        return new Session(prefix.Length == 0 ? root : $"{root}/{prefix}", separator, endpoints, CatalogJson.Str(s, f[3]) is not null,
            properties.ToFrozenDictionary(StringComparer.Ordinal));

        // "VERB /v1/..." with one space; entries of other shapes (seen: "POST v1/oauth/tokens", a token server's URL) are not ours.
        static string? Endpoint(string entry)
        {
            int space = entry.IndexOf(' ');
            if (space <= 0) return null;
            string path = entry[(space + 1)..].Trim();
            return path.StartsWith("/v1/", StringComparison.Ordinal) ? $"{entry[..space].ToUpperInvariant()} {path}" : null;
        }
    }

    // ------------------------------------------------------------------
    // Paths and errors
    // ------------------------------------------------------------------

    /// <summary>A namespace in a path: its levels URL-encoded, joined by the configuration's separator.</summary>
    private static string Path(Session session, string[] ns, string parameter) =>
        string.Join(session.Separator, Levels(ns, parameter).Select(Uri.EscapeDataString));

    private static string[] Levels(string[] ns, string parameter)
    {
        if (ns is not { Length: > 0 } || ns.Any(string.IsNullOrEmpty))
            throw new ArgumentException("A namespace is one or more non-empty names, such as [\"sales\"] or [\"sales\", \"eu\"].", parameter);
        return ns;
    }

    private static string Name(string table) =>
        string.IsNullOrEmpty(table) ? throw new ArgumentException("The table name is required.", nameof(table)) : Uri.EscapeDataString(table);

    /// <summary>An Iceberg error answer (<c>{"error": {"message", "type", "code"}}</c>) as "type: message", its stack left out.</summary>
    private static string? Explain(ReadOnlySpan<byte> body)
    {
        JsonSlot root;
        try
        {
            root = CatalogJson.Root(body);
        }
        catch (CatalogException)
        {
            return null;
        }
        Span<JsonSlot> f = stackalloc JsonSlot[1];
        CatalogJson.Fields(body, root, ErrorNames, f);
        if (!CatalogJson.IsObject(f[0])) return null;
        Span<JsonSlot> e = stackalloc JsonSlot[ErrorModelNames.Length];
        CatalogJson.Fields(body, f[0], ErrorModelNames, e);
        return (CatalogJson.Str(body, e[1]), CatalogJson.Str(body, e[0])) switch
        {
            ({ } type, { } message) => $"{type}: {message}",
            (null, { } message) => message,
            ({ } type, null) => type,
            _ => null,
        };
    }
}
