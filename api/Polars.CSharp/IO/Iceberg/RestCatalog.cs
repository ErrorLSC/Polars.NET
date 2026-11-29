using Polars.NET.Core.Iceberg;

namespace Polars.CSharp;

/// <summary>How a client authenticates to an Iceberg REST catalog.</summary>
public abstract record IcebergRestCredentials
{
    private protected IcebergRestCredentials() { }

    /// <summary>A bearer token sent with every request.</summary>
    /// <param name="token">The token.</param>
    public static IcebergRestCredentials Bearer(string token)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(token);
        return new BearerToken(token);
    }

    /// <summary>
    /// OAuth2 client credentials: a token is asked for with them at the first request and asked for again before it
    /// expires (and when the catalog refuses it).
    /// </summary>
    /// <param name="clientId">The client id.</param>
    /// <param name="clientSecret">The client secret.</param>
    /// <param name="scope">The scope asked for; null for <c>catalog</c>, as Iceberg's clients ask. Catalogs that grant other
    /// scopes refuse that one: Apache Polaris grants <c>PRINCIPAL_ROLE:ALL</c> (or <c>PRINCIPAL_ROLE:</c> and a role's name).</param>
    /// <param name="tokenUri">The token endpoint; null for the catalog's own <c>/v1/oauth/tokens</c>.</param>
    public static IcebergRestCredentials OAuth2(string clientId, string clientSecret, string? scope = null, string? tokenUri = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(clientId);
        ArgumentNullException.ThrowIfNull(clientSecret);
        return new ClientCredentials(clientId, clientSecret, scope, tokenUri);
    }

    /// <summary>
    /// AWS Signature Version 4, for catalogs AWS serves (behind an API Gateway, Glue's or S3 Tables' Iceberg REST
    /// endpoints), with the AWS credentials of the environment as the S3 clients find them (<c>AWS_ACCESS_KEY_ID</c> and the other variables, <c>~/.aws</c>, a web identity, a container's
    /// or the instance's credentials). Requests are signed as pyiceberg and Iceberg's Java client sign them.
    /// </summary>
    /// <param name="region">The region of the catalog.</param>
    /// <param name="signingName">The service to sign for, as the service's documentation names it; <c>execute-api</c>
    /// (API Gateway), as Iceberg's clients default to.</param>
    public static IcebergRestCredentials SigV4(string region, string signingName = "execute-api")
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(region);
        ArgumentException.ThrowIfNullOrWhiteSpace(signingName);
        return new AwsSigV4(region, signingName);
    }

    internal sealed record AwsSigV4(string Region, string SigningName) : IcebergRestCredentials;

    internal sealed record BearerToken(string Token) : IcebergRestCredentials
    {
        public override string ToString() => "Bearer(***)";
    }

    internal sealed record ClientCredentials(string ClientId, string ClientSecret, string? Scope, string? TokenUri) : IcebergRestCredentials
    {
        public override string ToString() => $"OAuth2({ClientId}, ***)";
    }
}

/// <summary>
/// A catalog that serves the Apache Iceberg REST catalog API: its namespaces and tables, and scans of its tables read
/// by Polars.NET's own Iceberg reader with the storage settings and credentials the catalog vends. Vended credentials are renewed before
/// they expire; once the catalog is disposed, a frame made from it works until the credentials it holds expire.
/// </summary>
/// <param name="uri">The catalog's URL, before <c>/v1</c> (for example <c>http://localhost:8181</c>).</param>
/// <param name="credentials">How to authenticate; null for an open catalog.</param>
/// <param name="warehouse">The warehouse to ask the catalog for; null for its default.</param>
/// <remarks>Namespaces are given by their levels, such as <c>["sales"]</c> or <c>["sales", "eu"]</c>.</remarks>
public sealed class IcebergRestCatalog(string uri, IcebergRestCredentials? credentials = null, string? warehouse = null) : IDisposable
{
    private readonly IcebergRestCatalogHandle _handle = credentials switch
    {
        IcebergRestCredentials.BearerToken bearer => new(uri, warehouse, bearer.Token, null, null, null, null),
        IcebergRestCredentials.ClientCredentials client => new(uri, warehouse, null, client.ClientId, client.ClientSecret, client.Scope, client.TokenUri),
        IcebergRestCredentials.AwsSigV4 sigV4 => new(uri, warehouse, null, null, null, null, null, sigV4.Region, sigV4.SigningName),
        _ => new(uri, warehouse, null, null, null, null, null),
    };

    /// <summary>The namespaces directly under <paramref name="parent"/> (the top level when null), each by its levels.</summary>
    public List<string[]> ListNamespaces(string[]? parent = null) => _handle.ListNamespaces(parent);

    /// <summary>Creates a namespace (the catalog may add properties, such as <c>location</c>: see <see cref="NamespaceProperties"/>).</summary>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Catalog.CatalogException">It exists (status 409), or the catalog refused it.</exception>
    public void CreateNamespace(string[] ns, IReadOnlyDictionary<string, string>? properties = null) => _handle.CreateNamespace(ns, properties);

    /// <summary>Whether the namespace exists.</summary>
    public bool NamespaceExists(string[] ns) => _handle.NamespaceExists(ns);

    /// <summary>The namespace's properties.</summary>
    public Dictionary<string, string> NamespaceProperties(string[] ns) => _handle.NamespaceProperties(ns);

    /// <summary>Sets and removes properties of a namespace (removing one it does not have is no error).</summary>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Catalog.CatalogException">The namespace does not exist (status 404), a
    /// property is both set and removed (status 422), or the catalog refused it.</exception>
    public void UpdateNamespaceProperties(string[] ns, IReadOnlyDictionary<string, string>? updates = null, IEnumerable<string>? removals = null) =>
        _handle.UpdateNamespaceProperties(ns, updates, removals);

    /// <summary>Drops an empty namespace.</summary>
    public void DropNamespace(string[] ns) => _handle.DropNamespace(ns);

    /// <summary>The names of the tables in a namespace.</summary>
    public List<string> ListTables(string[] ns) => _handle.ListTables(ns);

    /// <summary>Whether the table exists.</summary>
    public bool TableExists(string[] ns, string table) => _handle.TableExists(ns, table);

    /// <summary>
    /// Drops a table from the catalog. Its files stay unless <paramref name="purge"/> asks the catalog to delete them
    /// too (what it deletes is the catalog's choice).
    /// </summary>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Catalog.CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    public void DropTable(string[] ns, string table, bool purge = false) => _handle.DropTable(ns, table, purge);

    /// <summary>Renames a table, possibly into another namespace.</summary>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Catalog.CatalogException">A table of the new name exists (status 409), or
    /// the catalog refused it otherwise.</exception>
    public void RenameTable(string[] ns, string table, string[] toNamespace, string toTable) => _handle.RenameTable(ns, table, toNamespace, toTable);

    /// <summary>Registers an existing table (written elsewhere) under a name, from its metadata file.</summary>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Catalog.CatalogException">A table of that name exists (status 409), or the
    /// catalog refused it otherwise.</exception>
    public void RegisterTable(string[] ns, string table, string metadataLocation) => _handle.RegisterTable(ns, table, metadataLocation);

    /// <summary>What the table's current metadata tells about it, as the catalog sends it (no data file is read).</summary>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Catalog.CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    public IcebergTableDetail Detail(string[] ns, string table) => IcebergTableDetail.Of(_handle.Detail(ns, table));

    /// <summary>
    /// Scans a table of the catalog into a <see cref="LazyFrame"/>, as <see cref="LazyFrame.ScanIceberg"/> scans a
    /// table at a path: the catalog sends the table's metadata, and its files are read with the storage settings and
    /// credentials the catalog vends, laid over <paramref name="cloudOptions"/> (a key the catalog sends replaces the
    /// key of exactly the same spelling).
    /// </summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="snapshotId">The snapshot to read; null for the current one.</param>
    /// <param name="reference">The branch or tag whose snapshot to read; null for the current one.</param>
    /// <param name="asOf">Read the snapshot that was current at this time; null for the current one.</param>
    /// <param name="includePathColumn">Adds a last column of this name holding each row's data file.</param>
    /// <param name="cloudOptions">Storage settings under the catalog's (for example an endpoint or credentials the
    /// catalog does not vend).</param>
    /// <exception cref="ArgumentException">More than one of <paramref name="snapshotId"/>, <paramref name="reference"/> and <paramref name="asOf"/> is given.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">The table cannot be read (reads the catalog
    /// restricts, scans it plans itself, a snapshot it lacks, a file that cannot be read).</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Catalog.CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    public LazyFrame ScanTable(
        string[] ns,
        string table,
        long? snapshotId = null,
        string? reference = null,
        DateTimeOffset? asOf = null,
        string? includePathColumn = null,
        CloudOptions? cloudOptions = null) =>
        new(_handle.Scan(ns, table, snapshotId, reference, asOf, includePathColumn, CloudOptions.ToCloudArgs(cloudOptions)));

    /// <summary>Reads a table of the catalog into a new DataFrame.</summary>
    /// <inheritdoc cref="ScanTable"/>
    public DataFrame ReadTable(
        string[] ns,
        string table,
        long? snapshotId = null,
        string? reference = null,
        DateTimeOffset? asOf = null,
        string? includePathColumn = null,
        CloudOptions? cloudOptions = null)
    {
        using LazyFrame lf = ScanTable(ns, table, snapshotId, reference, asOf, includePathColumn, cloudOptions);
        return lf.CollectEagerRead();
    }

    /// <summary>Closes the catalog: later calls throw <see cref="ObjectDisposedException"/>.</summary>
    public void Dispose() => _handle.Dispose();
}
