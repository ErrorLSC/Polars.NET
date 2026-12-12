using System.Collections.Frozen;
using System.Globalization;
using System.Net;
using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Identifiers;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Catalog.Http;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Kaminari.Seseragi.Lakehouse.Catalog.IcebergRest;

/// <summary>What a change of a namespace's properties did, as the catalog reports it.</summary>
/// <param name="Updated">The properties set.</param>
/// <param name="Removed">The properties removed.</param>
/// <param name="Missing">The properties asked to be removed that were not there.</param>
internal sealed record IcebergNamespaceUpdate(string[] Updated, string[] Removed, string[] Missing);

/// <summary>Credentials a catalog vends for the files under a location (<c>storage-credentials</c>).</summary>
/// <param name="Prefix">The location prefix they serve.</param>
/// <param name="Config">The FileIO properties (<c>s3.access-key-id</c>, ...).</param>
internal sealed record IcebergStorageCredential(string Prefix, FrozenDictionary<string, string> Config);

/// <summary>A table as the catalog loaded it (<c>LoadTableResult</c>).</summary>
/// <param name="Name">The table's name in the catalog (namespace levels and name, joined by dots), for messages.</param>
/// <param name="MetadataLocation">The metadata file; null for a table not yet committed.</param>
/// <param name="Metadata">The table metadata the answer holds.</param>
/// <param name="Config">The table's settings for its files and requests (<c>config</c>).</param>
/// <param name="StorageCredentials">Credentials vended for its files.</param>
/// <param name="ReadRestrictions">Whether the catalog restricts reading (<c>read-restrictions</c> with a row filter or
/// column projections).</param>
internal sealed record IcebergRestTable(
    string Name, string? MetadataLocation, TableMetadata Metadata, FrozenDictionary<string, string> Config,
    IcebergStorageCredential[] StorageCredentials, bool ReadRestrictions)
{
    /// <summary>
    /// Refuses a table this client cannot read as the catalog requires: one whose reads the catalog restricts (the spec
    /// forbids reading it without applying them).
    /// </summary>
    /// <exception cref="IcebergException">The table is one of those.</exception>
    public void CheckReadable()
    {
        if (ReadRestrictions)
            throw new IcebergException($"The catalog restricts reads of {Name} (read-restrictions: a row filter or masked columns), which this "
                                       + "reader does not apply yet; the REST spec forbids reading the table without them.");
    }

    /// <summary>Whether the catalog plans the table's scans itself (<c>scan-planning-mode</c> <c>server</c>: clients must ask it to).</summary>
    public bool PlansOnServer => Config.TryGetValue("scan-planning-mode", out string? mode) && mode.Equals("server", StringComparison.OrdinalIgnoreCase);
}

/// <summary>
/// A client for an Iceberg REST catalog (the REST catalog OpenAPI spec): its configuration, namespaces and tables. The
/// configuration is asked for at the first call (<c>GET /v1/config</c>) and its settings laid out as the spec says:
/// the server's defaults, then the client's (<c>uri</c>, the warehouse), then the server's overrides; they give the
/// catalog's URL (an override of <c>uri</c> moves the client there, as pyiceberg does), the path prefix, the namespace
/// separator, the endpoints the server serves, whether it takes idempotency keys (UUIDv7) and the page size of lists
/// (<c>rest-page-size</c>). Lists are asked for page by page, as Iceberg's Java client asks: the first request with an
/// empty <c>pageToken</c>, each with <c>pageSize</c>; servers that page only when asked to may refuse a list too long
/// for one page otherwise (Apache Polaris with a largest page size). Thread-safe.
/// </summary>
internal sealed partial class IcebergRestClient : IDisposable
{
    /// <summary>The separator of namespace levels in paths when the configuration names none (the unit separator).</summary>
    internal const string DefaultSeparator = "%1F";

    /// <summary>
    /// The most entries asked for per page of a list when the catalog's settings name no <c>rest-page-size</c>: servers
    /// that page cap it to their own largest page, servers that do not ignore it.
    /// </summary>
    internal const int DefaultPageSize = 1000;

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
    private const string DropTableEndpoint = "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}";
    private const string RenameTableEndpoint = "POST /v1/{prefix}/tables/rename";
    private const string RegisterTableEndpoint = "POST /v1/{prefix}/namespaces/{namespace}/register";
    private const string LoadCredentialsEndpoint = "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials";
    private const string CreateTableEndpoint = "POST /v1/{prefix}/namespaces/{namespace}/tables";
    private const string UpdateTableEndpoint = "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}";

    /// <summary>The access delegation asked for when loading a table: credentials (remote signing is not done).</summary>
    private static readonly KeyValuePair<string, string>[] VendedCredentials = [new("X-Iceberg-Access-Delegation", "vended-credentials")];

    private static readonly byte[][] ConfigNames = JsonFields.Names("defaults", "overrides", "endpoints", "idempotency-key-lifetime");
    private static readonly byte[][] ErrorNames = JsonFields.Names("error");
    private static readonly byte[][] ErrorModelNames = JsonFields.Names("message", "type", "code");
    private static readonly byte[][] NamespacesPage = JsonFields.Names("namespaces", "next-page-token");
    private static readonly byte[][] TablesPage = JsonFields.Names("identifiers", "next-page-token");
    private static readonly byte[][] IdentifierNames = JsonFields.Names("namespace", "name");
    private static readonly byte[][] NamespaceNames = JsonFields.Names("namespace", "properties");
    private static readonly byte[][] UpdateNames = JsonFields.Names("updated", "removed", "missing");
    private static readonly byte[][] TableNames = JsonFields.Names("metadata-location", "metadata", "config", "storage-credentials", "read-restrictions");
    private static readonly byte[][] CredentialsNames = JsonFields.Names("storage-credentials");
    private static readonly byte[][] CredentialNames = JsonFields.Names("prefix", "config");
    private static readonly byte[][] RestrictionNames = JsonFields.Names("required-column-projections", "required-row-filter");

    private readonly string _uri;
    private readonly string? _warehouse;
    private readonly CatalogTransport _transport;
    private readonly bool _anonymous;
    private Session? _session;
    private volatile bool _disposed;

    /// <summary>The settings the configuration gave.</summary>
    /// <param name="Base">The URL paths start with: the catalog's <c>/v1</c> and the prefix, if any.</param>
    /// <param name="Separator">The namespace separator in paths, URL-encoded.</param>
    /// <param name="Endpoints">The endpoints the server serves (<c>VERB /v1/...</c>).</param>
    /// <param name="Idempotency">Whether the server takes idempotency keys.</param>
    /// <param name="Properties">The catalog's settings.</param>
    /// <param name="PageSize">The most entries asked for per page of a list.</param>
    private sealed record Session(
        string Base, string Separator, FrozenSet<string> Endpoints, bool Idempotency, FrozenDictionary<string, string> Properties, int PageSize);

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
        _anonymous = auth is null;
    }

    /// <summary>The catalog's settings: its configuration's defaults, the client's, then its overrides.</summary>
    /// <exception cref="CatalogException">The configuration could not be read.</exception>
    public FrozenDictionary<string, string> Properties => Current().Properties;

    // ------------------------------------------------------------------
    // Namespaces
    // ------------------------------------------------------------------

    /// <summary>The namespaces directly under <paramref name="parent"/> (the top level for null or none), each by its levels.</summary>
    /// <exception cref="CatalogException">The catalog refused it (a parent it lacks: status 404) or could not be reached.</exception>
    public List<string[]> ListNamespaces(string[]? parent = null) =>
        DualMode.Sync(ListNamespacesAsync(parent, async: false, default));

    /// <inheritdoc cref="ListNamespaces"/>
    public async ValueTask<List<string[]>> ListNamespacesAsync(string[]? parent, bool async, CancellationToken cancellationToken)
    {
        Session session = await RequireAsync(async, cancellationToken, ListNamespacesEndpoint, "listing namespaces").ConfigureAwait(false);
        string url = $"{session.Base}/namespaces";
        if (parent is { Length: > 0 }) url += $"?parent={Path(session, parent, nameof(parent))}";
        List<string[]> namespaces = [];
        await PagesAsync(async, cancellationToken, session, url, NamespacesPage, (s, item) => namespaces.Add(CatalogJson.Strings(s, item))).ConfigureAwait(false);
        return namespaces;
    }

    /// <summary>Creates a namespace with properties.</summary>
    /// <returns>The namespace's properties as the catalog keeps them (it may add some, such as <c>location</c>).</returns>
    /// <exception cref="CatalogException">It exists (status 409), or the catalog refused it or could not be reached.</exception>
    public Dictionary<string, string> CreateNamespace(string[] ns, IReadOnlyDictionary<string, string>? properties = null) =>
        DualMode.Sync(CreateNamespaceAsync(ns, properties, async: false, default));

    /// <inheritdoc cref="CreateNamespace"/>
    public async ValueTask<Dictionary<string, string>> CreateNamespaceAsync(string[] ns, IReadOnlyDictionary<string, string>? properties, bool async, CancellationToken cancellationToken)
    {
        Session session = await RequireAsync(async, cancellationToken, CreateNamespaceEndpoint, "creating namespaces").ConfigureAwait(false);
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
        using HttpAnswer answer = await MutateAsync(async, cancellationToken, session, HttpMethod.Post, $"{session.Base}/namespaces", body.WrittenMemory).ConfigureAwait(false);
        return NamespaceProperties(answer);
    }

    /// <summary>Whether the namespace exists (by <c>HEAD</c> when the server serves it, else by loading it).</summary>
    /// <exception cref="CatalogException">The catalog could not answer.</exception>
    public bool NamespaceExists(string[] ns) =>
        DualMode.Sync(NamespaceExistsAsync(ns, async: false, default));

    /// <inheritdoc cref="NamespaceExists"/>
    public async ValueTask<bool> NamespaceExistsAsync(string[] ns, bool async, CancellationToken cancellationToken)
    {
        Session session = await CurrentAsync(async, cancellationToken).ConfigureAwait(false);
        string url = $"{session.Base}/namespaces/{Path(session, ns, nameof(ns))}";
        return await ExistsAsync(async, cancellationToken, session, NamespaceExistsEndpoint, LoadNamespaceEndpoint, url, "loading namespaces").ConfigureAwait(false);
    }

    /// <summary>The namespace's properties.</summary>
    /// <exception cref="CatalogException">The namespace does not exist (status 404), or the catalog could not answer.</exception>
    public Dictionary<string, string> NamespaceProperties(string[] ns) =>
        DualMode.Sync(NamespacePropertiesAsync(ns, async: false, default));

    /// <inheritdoc cref="NamespaceProperties(string[])"/>
    public async ValueTask<Dictionary<string, string>> NamespacePropertiesAsync(string[] ns, bool async, CancellationToken cancellationToken)
    {
        Session session = await RequireAsync(async, cancellationToken, LoadNamespaceEndpoint, "loading namespaces").ConfigureAwait(false);
        using HttpAnswer answer = await SendAsync(async, cancellationToken, HttpMethod.Get, $"{session.Base}/namespaces/{Path(session, ns, nameof(ns))}").ConfigureAwait(false);
        return NamespaceProperties(answer);
    }

    /// <summary>Sets and removes properties of a namespace.</summary>
    /// <exception cref="CatalogException">The namespace does not exist (status 404), a property is both set and removed
    /// (status 422), or the catalog refused it or could not be reached.</exception>
    public IcebergNamespaceUpdate UpdateNamespaceProperties(string[] ns, IReadOnlyDictionary<string, string>? updates, IEnumerable<string>? removals) =>
        DualMode.Sync(UpdateNamespacePropertiesAsync(ns, updates, removals, async: false, default));

    /// <inheritdoc cref="UpdateNamespaceProperties"/>
    public async ValueTask<IcebergNamespaceUpdate> UpdateNamespacePropertiesAsync(string[] ns, IReadOnlyDictionary<string, string>? updates, IEnumerable<string>? removals, bool async, CancellationToken cancellationToken)
    {
        Session session = await RequireAsync(async, cancellationToken, NamespacePropertiesEndpoint, "changing namespace properties").ConfigureAwait(false);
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
        using HttpAnswer answer = await MutateAsync(async, cancellationToken, session, HttpMethod.Post, $"{session.Base}/namespaces/{path}/properties", body.WrittenMemory).ConfigureAwait(false);
        ReadOnlySpan<byte> s = answer.Body;
        Span<JsonSlot> f = stackalloc JsonSlot[UpdateNames.Length];
        CatalogJson.Fields(s, CatalogJson.Root(s), UpdateNames, f);
        return new IcebergNamespaceUpdate(CatalogJson.Strings(s, f[0]), CatalogJson.Strings(s, f[1]), CatalogJson.Strings(s, f[2]));
    }

    /// <summary>Drops an empty namespace.</summary>
    /// <exception cref="CatalogException">The namespace does not exist (status 404), is not empty (status 409), or the
    /// catalog refused it or could not be reached.</exception>
    public void DropNamespace(string[] ns) =>
        DualMode.Sync(DropNamespaceAsync(ns, async: false, default));

    /// <inheritdoc cref="DropNamespace"/>
    public async ValueTask DropNamespaceAsync(string[] ns, bool async, CancellationToken cancellationToken)
    {
        Session session = await RequireAsync(async, cancellationToken, DropNamespaceEndpoint, "dropping namespaces").ConfigureAwait(false);
        using HttpAnswer answer = await MutateAsync(async, cancellationToken, session, HttpMethod.Delete, $"{session.Base}/namespaces/{Path(session, ns, nameof(ns))}", null).ConfigureAwait(false);
    }

    // ------------------------------------------------------------------
    // Tables
    // ------------------------------------------------------------------

    /// <summary>The names of the tables in a namespace.</summary>
    /// <exception cref="CatalogException">The namespace does not exist (status 404), or the catalog could not answer.</exception>
    public List<string> ListTables(string[] ns) =>
        DualMode.Sync(ListTablesAsync(ns, async: false, default));

    /// <inheritdoc cref="ListTables"/>
    public async ValueTask<List<string>> ListTablesAsync(string[] ns, bool async, CancellationToken cancellationToken)
    {
        Session session = await RequireAsync(async, cancellationToken, ListTablesEndpoint, "listing tables").ConfigureAwait(false);
        List<string> tables = [];
        await PagesAsync(async, cancellationToken, session, $"{session.Base}/namespaces/{Path(session, ns, nameof(ns))}/tables", TablesPage, (s, item) =>
        {
            Span<JsonSlot> f = stackalloc JsonSlot[IdentifierNames.Length];
            CatalogJson.Fields(s, item, IdentifierNames, f);
            tables.Add(CatalogJson.Required(s, f[1], "name"));
        }).ConfigureAwait(false);
        return tables;
    }

    /// <summary>Whether the table exists (by <c>HEAD</c> when the server serves it, else by loading it).</summary>
    /// <exception cref="CatalogException">The catalog could not answer.</exception>
    public bool TableExists(string[] ns, string table) =>
        DualMode.Sync(TableExistsAsync(ns, table, async: false, default));

    /// <inheritdoc cref="TableExists"/>
    public async ValueTask<bool> TableExistsAsync(string[] ns, string table, bool async, CancellationToken cancellationToken)
    {
        Session session = await CurrentAsync(async, cancellationToken).ConfigureAwait(false);
        string url = $"{session.Base}/namespaces/{Path(session, ns, nameof(ns))}/tables/{Name(table)}";
        return await ExistsAsync(async, cancellationToken, session, TableExistsEndpoint, LoadTableEndpoint, url, "loading tables").ConfigureAwait(false);
    }

    /// <summary>Loads a table: its metadata, settings and the credentials the catalog vends for its files.</summary>
    /// <exception cref="IcebergTableNotFoundException">The catalog has no such table (status 404).</exception>
    /// <exception cref="IcebergException">The answer's metadata is not valid table metadata.</exception>
    /// <exception cref="CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    public IcebergRestTable LoadTable(string[] ns, string table) =>
        DualMode.Sync(LoadTableAsync(ns, table, async: false, default));

    /// <inheritdoc cref="LoadTable"/>
    public async ValueTask<IcebergRestTable> LoadTableAsync(string[] ns, string table, bool async, CancellationToken cancellationToken)
    {
        Session session = await RequireAsync(async, cancellationToken, LoadTableEndpoint, "loading tables").ConfigureAwait(false);
        string url = $"{session.Base}/namespaces/{Path(session, ns, nameof(ns))}/tables/{Name(table)}";
        string name = $"{string.Join('.', ns)}.{table}";
        HttpAnswer answer;
        try
        {
            answer = await SendAsync(async, cancellationToken, HttpMethod.Get, url, headers: VendedCredentials).ConfigureAwait(false);
        }
        catch (CatalogException e) when (e is not CatalogAuthorizationException && e.StatusCode == HttpStatusCode.NotFound)
        {
            throw new IcebergTableNotFoundException($"The catalog has no table {name}: {e.Message}");
        }
        using (answer)
        {
            return ReadTable(answer.Body, name);
        }
    }

    /// <summary>
    /// Fresh credentials for a table's files: by the credentials endpoint when the server serves it, else by loading
    /// the table again (servers without it, such as Iceberg's test server, vend them with the table).
    /// </summary>
    /// <exception cref="IcebergTableNotFoundException">The catalog no longer has the table.</exception>
    /// <exception cref="CatalogException">The catalog refused it or could not be reached.</exception>
    public (FrozenDictionary<string, string> Config, IcebergStorageCredential[] StorageCredentials) LoadCredentials(string[] ns, string table) =>
        DualMode.Sync(LoadCredentialsAsync(ns, table, async: false, default));

    /// <inheritdoc cref="LoadCredentials"/>
    public async ValueTask<(FrozenDictionary<string, string> Config, IcebergStorageCredential[] StorageCredentials)> LoadCredentialsAsync(string[] ns, string table, bool async, CancellationToken cancellationToken)
    {
        Session session = await CurrentAsync(async, cancellationToken).ConfigureAwait(false);
        if (!session.Endpoints.Contains(LoadCredentialsEndpoint))
        {
            IcebergRestTable loaded = await LoadTableAsync(ns, table, async, cancellationToken).ConfigureAwait(false);
            return (loaded.Config, loaded.StorageCredentials);
        }
        string url = $"{session.Base}/namespaces/{Path(session, ns, nameof(ns))}/tables/{Name(table)}/credentials";
        HttpAnswer answer;
        try
        {
            answer = await SendAsync(async, cancellationToken, HttpMethod.Get, url).ConfigureAwait(false);
        }
        catch (CatalogException e) when (e is not CatalogAuthorizationException && e.StatusCode == HttpStatusCode.NotFound)
        {
            throw new IcebergTableNotFoundException($"The catalog has no table {string.Join('.', ns)}.{table}: {e.Message}");
        }
        using (answer)
        {
            ReadOnlySpan<byte> s = answer.Body;
            Span<JsonSlot> f = stackalloc JsonSlot[1];
            CatalogJson.Fields(s, CatalogJson.Root(s), CredentialsNames, f);
            return (FrozenDictionary<string, string>.Empty, StorageCredentials(s, f[0]));
        }
    }

    /// <summary>
    /// Drops a table from the catalog; with <paramref name="purge"/> the catalog is asked to delete its files too
    /// (<c>purgeRequested</c>; Iceberg's test server deletes its metadata files).
    /// </summary>
    /// <exception cref="IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    public void DropTable(string[] ns, string table, bool purge) =>
        DualMode.Sync(DropTableAsync(ns, table, purge, async: false, default));

    /// <inheritdoc cref="DropTable"/>
    public async ValueTask DropTableAsync(string[] ns, string table, bool purge, bool async, CancellationToken cancellationToken)
    {
        Session session = await RequireAsync(async, cancellationToken, DropTableEndpoint, "dropping tables").ConfigureAwait(false);
        string url = $"{session.Base}/namespaces/{Path(session, ns, nameof(ns))}/tables/{Name(table)}{(purge ? "?purgeRequested=true" : "")}";
        try
        {
            using HttpAnswer answer = await MutateAsync(async, cancellationToken, session, HttpMethod.Delete, url, null).ConfigureAwait(false);
        }
        catch (CatalogException e) when (e is not CatalogAuthorizationException && e.StatusCode == HttpStatusCode.NotFound)
        {
            throw new IcebergTableNotFoundException($"The catalog has no table {string.Join('.', ns)}.{table}: {e.Message}");
        }
    }

    /// <summary>Renames a table, possibly into another namespace.</summary>
    /// <exception cref="IcebergTableNotFoundException">The catalog has no such table (or no such namespace to move it to).</exception>
    /// <exception cref="CatalogException">A table of the new name exists (status 409), or the catalog refused it otherwise.</exception>
    public void RenameTable(string[] ns, string table, string[] toNamespace, string toTable) =>
        DualMode.Sync(RenameTableAsync(ns, table, toNamespace, toTable, async: false, default));

    /// <inheritdoc cref="RenameTable"/>
    public async ValueTask RenameTableAsync(string[] ns, string table, string[] toNamespace, string toTable, bool async, CancellationToken cancellationToken)
    {
        Session session = await RequireAsync(async, cancellationToken, RenameTableEndpoint, "renaming tables").ConfigureAwait(false);
        string[] from = Levels(ns, nameof(ns)), to = Levels(toNamespace, nameof(toNamespace));
        Name(table);
        Name(toTable);
        using NativeBufferWriter body = CatalogJson.Write(w =>
        {
            Identifier(w, "source", from, table);
            Identifier(w, "destination", to, toTable);
        });
        try
        {
            using HttpAnswer answer = await MutateAsync(async, cancellationToken, session, HttpMethod.Post, $"{session.Base}/tables/rename", body.WrittenMemory).ConfigureAwait(false);
        }
        catch (CatalogException e) when (e is not CatalogAuthorizationException && e.StatusCode == HttpStatusCode.NotFound)
        {
            throw new IcebergTableNotFoundException($"The catalog has no table {string.Join('.', ns)}.{table} (or no namespace {string.Join('.', toNamespace)}): {e.Message}");
        }

        static void Identifier(Utf8JsonWriter w, string name, string[] levels, string table)
        {
            w.WriteStartObject(name);
            w.WriteStartArray("namespace");
            foreach (string level in levels) w.WriteStringValue(level);
            w.WriteEndArray();
            w.WriteString("name", table);
            w.WriteEndObject();
        }
    }

    /// <summary>Registers a table the catalog does not know yet, from its metadata file.</summary>
    /// <exception cref="CatalogException">A table of that name exists (status 409), the namespace does not (status 404), or
    /// the catalog refused it otherwise (a metadata file it cannot read).</exception>
    public void RegisterTable(string[] ns, string table, string metadataLocation) =>
        DualMode.Sync(RegisterTableAsync(ns, table, metadataLocation, async: false, default));

    /// <inheritdoc cref="RegisterTable"/>
    public async ValueTask RegisterTableAsync(string[] ns, string table, string metadataLocation, bool async, CancellationToken cancellationToken)
    {
        Session session = await RequireAsync(async, cancellationToken, RegisterTableEndpoint, "registering tables").ConfigureAwait(false);
        ArgumentException.ThrowIfNullOrWhiteSpace(metadataLocation);
        string path = Path(session, ns, nameof(ns));
        Name(table);
        using NativeBufferWriter body = CatalogJson.Write(w =>
        {
            w.WriteString("name", table);
            w.WriteString("metadata-location", metadataLocation);
        });
        using HttpAnswer answer = await MutateAsync(async, cancellationToken, session, HttpMethod.Post, $"{session.Base}/namespaces/{path}/register", body.WrittenMemory).ConfigureAwait(false);
    }

    /// <summary>
    /// Creates a table (<c>CreateTableRequest</c>): its columns, partitioning, sort order, properties and location (null
    /// for the catalog's choice). The catalog numbers the fields afresh, as Java's library numbers a new table's: the
    /// answer's metadata is the table's. A staged create (<paramref name="stage"/>) makes nothing yet: the table is
    /// the catalog's once a commit asserting its creation takes (see <see cref="CommitTable"/>); the answer names no
    /// metadata file.
    /// </summary>
    /// <exception cref="CatalogException">A table of that name exists (status 409), the namespace does not (404), or the
    /// catalog refused it otherwise.</exception>
    public IcebergRestTable CreateTable(string[] ns, string table, IcebergSchema schema, PartitionSpec spec, SortOrder order,
        IReadOnlyDictionary<string, string> properties, string? location, bool stage) =>
        DualMode.Sync(CreateTableAsync(ns, table, schema, spec, order, properties, location, stage, async: false, default));

    /// <inheritdoc cref="CreateTable"/>
    public async ValueTask<IcebergRestTable> CreateTableAsync(string[] ns, string table, IcebergSchema schema, PartitionSpec spec, SortOrder order, IReadOnlyDictionary<string, string> properties, string? location, bool stage, bool async, CancellationToken cancellationToken)
    {
        Session session = await RequireAsync(async, cancellationToken, CreateTableEndpoint, "creating tables").ConfigureAwait(false);
        string path = Path(session, ns, nameof(ns));
        Name(table);
        using NativeBufferWriter body = CatalogJson.Write(w =>
        {
            w.WriteString("name", table);
            if (location is not null) w.WriteString("location", location);
            w.WritePropertyName("schema");
            MetadataJson.WriteSchema(w, schema);
            w.WritePropertyName("partition-spec");
            MetadataJson.WriteSpec(w, spec);
            w.WritePropertyName("write-order");
            MetadataJson.WriteSortOrder(w, order);
            w.WriteBoolean("stage-create", stage);
            w.WriteStartObject("properties");
            foreach (var (key, value) in properties) w.WriteString(key, value);
            w.WriteEndObject();
        });
        using HttpAnswer answer = await MutateAsync(async, cancellationToken, session, HttpMethod.Post, $"{session.Base}/namespaces/{path}/tables", body.WrittenMemory,
            headers: VendedCredentials).ConfigureAwait(false);
        return ReadTable(answer.Body, $"{string.Join('.', ns)}.{table}");
    }

    /// <summary>
    /// Commits changes to a table (<c>CommitTableRequest</c>): the <paramref name="requirements"/> the table must meet and
    /// the <paramref name="updates"/> made to it, each written as the items of its array.
    /// </summary>
    /// <returns>The table as committed; null when a requirement failed (status 409: another writer committed first).</returns>
    /// <exception cref="IcebergCommitStateUnknownException">The catalog answered 5xx or not at all: whether it committed is
    /// not known.</exception>
    /// <exception cref="IcebergTableNotFoundException">The catalog has no such table (404).</exception>
    /// <exception cref="CatalogException">The catalog refused the commit otherwise (it is not the table's).</exception>
    public IcebergRestTable? CommitTable(string[] ns, string table, Action<Utf8JsonWriter> requirements, Action<Utf8JsonWriter> updates) =>
        DualMode.Sync(CommitTableAsync(ns, table, requirements, updates, async: false, default));

    /// <inheritdoc cref="CommitTable"/>
    public async ValueTask<IcebergRestTable?> CommitTableAsync(string[] ns, string table, Action<Utf8JsonWriter> requirements, Action<Utf8JsonWriter> updates, bool async, CancellationToken cancellationToken)
    {
        Session session = await RequireAsync(async, cancellationToken, UpdateTableEndpoint, "committing to tables").ConfigureAwait(false);
        string name = $"{string.Join('.', ns)}.{table}";
        string url = $"{session.Base}/namespaces/{Path(session, ns, nameof(ns))}/tables/{Name(table)}";
        using NativeBufferWriter body = CatalogJson.Write(w =>
        {
            w.WriteStartArray("requirements");
            requirements(w);
            w.WriteEndArray();
            w.WriteStartArray("updates");
            updates(w);
            w.WriteEndArray();
        });
        HttpAnswer answer;
        try
        {
            answer = await MutateAsync(async, cancellationToken, session, HttpMethod.Post, url, body.WrittenMemory).ConfigureAwait(false);
        }
        catch (CatalogException e) when (e is not CatalogAuthorizationException && e.StatusCode == HttpStatusCode.Conflict)
        {
            return null;
        }
        catch (CatalogException e) when (e is not CatalogAuthorizationException && e.StatusCode == HttpStatusCode.NotFound)
        {
            throw new IcebergTableNotFoundException($"The catalog has no table {name}: {e.Message}");
        }
        catch (CatalogException e) when (e is not CatalogAuthorizationException && e.StatusCode is null or >= HttpStatusCode.InternalServerError)
        {
            throw new IcebergCommitStateUnknownException($"Whether the catalog committed to {name} is not known ({e.Message}): the files written are "
                                                         + "kept, as they may be the table's now. Look at the table before writing again.", e);
        }
        using (answer)
        {
            return ReadTable(answer.Body, name);
        }
    }

    /// <summary>Closes the client: every later call throws <see cref="ObjectDisposedException"/>.</summary>
    public void Dispose() => _disposed = true;

    // ------------------------------------------------------------------
    // Requests
    // ------------------------------------------------------------------

    private static readonly FrozenDictionary<string, string> EmptyProperties = FrozenDictionary<string, string>.Empty;

    private delegate void ItemReader(ReadOnlySpan<byte> source, JsonSlot item);

    private async ValueTask<HttpAnswer> SendAsync(bool async, CancellationToken cancellationToken, HttpMethod method, string url,
        ReadOnlyMemory<byte>? body = null, bool idempotent = false, IReadOnlyList<KeyValuePair<string, string>>? headers = null)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        try
        {
            return await _transport.SendAsync(method, url, body, async, cancellationToken, idempotent, headers).ConfigureAwait(false);
        }
        catch (CatalogException e) when (e.StatusCode == HttpStatusCode.Unauthorized && _anonymous)
        {
            throw e.Explained($"The catalog at {_uri} asks for credentials and none were given: pass its credentials (IcebergRestCredentials: "
                              + $"OAuth2 client credentials, a bearer token or SigV4). {e.Message}");
        }
    }

    /// <summary>A request that changes the catalog: with an idempotency key when the server takes them (and then safe to retry).</summary>
    private ValueTask<HttpAnswer> MutateAsync(bool async, CancellationToken cancellationToken, Session session, HttpMethod method, string url,
        ReadOnlyMemory<byte>? body, IReadOnlyList<KeyValuePair<string, string>>? headers = null) =>
        session.Idempotency
            ? SendAsync(async, cancellationToken, method, url, body, idempotent: true, headers: [new("Idempotency-Key", Uuid7.New().ToString()), .. headers ?? []])
            : SendAsync(async, cancellationToken, method, url, body, headers: headers);

    /// <summary>
    /// Reads every page of a list: the first asked for with an empty <c>pageToken</c>, the next ones with the
    /// <c>next-page-token</c> of the one before, each with the session's page size; <paramref name="names"/>: the
    /// list's name, then the token's.
    /// </summary>
    private async ValueTask PagesAsync(bool async, CancellationToken cancellationToken, Session session, string url, byte[][] names, ItemReader read)
    {
        string token = "";
        string query = $"{url}{(url.Contains('?') ? '&' : '?')}pageSize={session.PageSize}&pageToken=";
        do
        {
            string page = query + Uri.EscapeDataString(token);
            using HttpAnswer answer = await SendAsync(async, cancellationToken, HttpMethod.Get, page).ConfigureAwait(false);
            token = ReadPage(answer.Body, names, read);
        }
        while (token.Length > 0);

        static string ReadPage(ReadOnlySpan<byte> s, byte[][] names, ItemReader read)
        {
            Span<JsonSlot> f = stackalloc JsonSlot[2];
            CatalogJson.Fields(s, CatalogJson.Root(s), names, f);
            foreach (JsonSlot item in CatalogJson.Items(s, f[0])) read(s, item);
            return CatalogJson.Str(s, f[1]) ?? "";
        }
    }

    private async ValueTask<bool> ExistsAsync(bool async, CancellationToken cancellationToken, Session session, string headEndpoint, string getEndpoint,
        string url, string what)
    {
        bool head = session.Endpoints.Contains(headEndpoint);
        if (!head && !session.Endpoints.Contains(getEndpoint)) throw NotServed(getEndpoint, what);
        try
        {
            using HttpAnswer answer = await SendAsync(async, cancellationToken, head ? HttpMethod.Head : HttpMethod.Get, url).ConfigureAwait(false);
            return true;
        }
        catch (CatalogException e) when (e is not CatalogAuthorizationException && e.StatusCode == HttpStatusCode.NotFound)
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

    private static IcebergRestTable ReadTable(ReadOnlySpan<byte> s, string name)
    {
        Span<JsonSlot> f = stackalloc JsonSlot[TableNames.Length];
        CatalogJson.Fields(s, CatalogJson.Root(s), TableNames, f);
        if (!CatalogJson.IsObject(f[1])) throw new CatalogException($"The catalog's answer for table {name} holds no metadata object.");
        TableMetadata metadata = MetadataParser.Parse(JsonFields.Text(s, f[1]));
        bool restricted = false;
        if (CatalogJson.IsObject(f[4]))
        {
            Span<JsonSlot> r = stackalloc JsonSlot[RestrictionNames.Length];
            CatalogJson.Fields(s, f[4], RestrictionNames, r);
            restricted = CatalogJson.Items(s, r[0]).Length > 0 || r[1].HasValue;
        }
        return new IcebergRestTable(name, CatalogJson.Str(s, f[0]), metadata,
            (CatalogJson.Map(s, f[2]) ?? []).ToFrozenDictionary(StringComparer.Ordinal), StorageCredentials(s, f[3]), restricted);
    }

    private static IcebergStorageCredential[] StorageCredentials(ReadOnlySpan<byte> s, JsonSlot list)
    {
        JsonSlot[] items = CatalogJson.Items(s, list);
        var credentials = new IcebergStorageCredential[items.Length];
        Span<JsonSlot> c = stackalloc JsonSlot[CredentialNames.Length];
        for (int i = 0; i < items.Length; i++)
        {
            CatalogJson.Fields(s, items[i], CredentialNames, c);
            credentials[i] = new IcebergStorageCredential(CatalogJson.Str(s, c[0]) ?? "",
                (CatalogJson.Map(s, c[1]) ?? []).ToFrozenDictionary(StringComparer.Ordinal));
        }
        return credentials;
    }

    // ------------------------------------------------------------------
    // Configuration
    // ------------------------------------------------------------------

    /// <summary>The configuration, asked for once (again after a failure).</summary>
    private Session Current() => DualMode.Sync(CurrentAsync(async: false, default));

    /// <summary>
    /// The configuration, asked for once (again after a failure); callers arriving together before it is known may each
    /// ask (the first answer is kept).
    /// </summary>
    private async ValueTask<Session> CurrentAsync(bool async, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (Volatile.Read(ref _session) is { } session) return session;
        Session configured = await ConfigureAsync(async, cancellationToken).ConfigureAwait(false);
        return Interlocked.CompareExchange(ref _session, configured, null) ?? configured;
    }

    /// <summary>The configuration when the server serves <paramref name="endpoint"/>.</summary>
    /// <exception cref="CatalogException">It does not.</exception>
    private async ValueTask<Session> RequireAsync(bool async, CancellationToken cancellationToken, string endpoint, string what)
    {
        Session session = await CurrentAsync(async, cancellationToken).ConfigureAwait(false);
        return session.Endpoints.Contains(endpoint) ? session : throw NotServed(endpoint, what);
    }

    private static CatalogException NotServed(string endpoint, string what) =>
        new($"The catalog does not serve {what}: its configuration does not list the endpoint '{endpoint}'.");

    private async ValueTask<Session> ConfigureAsync(bool async, CancellationToken cancellationToken)
    {
        string url = _warehouse is null ? $"{_uri}/v1/config" : $"{_uri}/v1/config?warehouse={Uri.EscapeDataString(_warehouse)}";
        HttpAnswer answer;
        try
        {
            answer = await SendAsync(async, cancellationToken, HttpMethod.Get, url).ConfigureAwait(false);
        }
        catch (CatalogException e) when (e.StatusCode == HttpStatusCode.NotFound && e is not CatalogAuthorizationException)
        {
            // An Iceberg error answer is a catalog's: with a warehouse asked for, that is what it does not know.
            throw e.Explained(_warehouse is not null && e.ResponseBody is { } said && Explain(Encoding.UTF8.GetBytes(said)) is not null
                ? $"The catalog at {_uri} has no warehouse '{_warehouse}' (check its name; Apache Polaris names a warehouse after its "
                  + $"catalog): {e.Message}"
                : $"No Iceberg REST catalog answered at {_uri} (its URL is the address before /v1, such as http://localhost:8181): {e.Message}");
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
        // A page size that is not a positive number is the catalog's mistake, not a reason to refuse lists: the default serves.
        int pageSize = properties.TryGetValue("rest-page-size", out string? size)
                       && int.TryParse(size, NumberStyles.None, CultureInfo.InvariantCulture, out int n) && n > 0
            ? n
            : DefaultPageSize;
        return new Session(prefix.Length == 0 ? root : $"{root}/{prefix}", separator, endpoints, CatalogJson.Str(s, f[3]) is not null,
            properties.ToFrozenDictionary(StringComparer.Ordinal), pageSize);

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
