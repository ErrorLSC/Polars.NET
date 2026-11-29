using System.Collections.Concurrent;
using System.Globalization;
using Kaminari.Seseragi.Lakehouse.Catalog;
using Kaminari.Seseragi.Lakehouse.Catalog.Http;
using Kaminari.Seseragi.Lakehouse.Catalog.IcebergRest;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Storage;
using Polars.NET.Core.Delta;

namespace Polars.NET.Core.Iceberg;

/// <summary>
/// An Iceberg REST catalog: its namespaces and tables, and scans of its tables read by the managed Iceberg reader
/// with the storage settings and credentials the catalog vends. Vended credentials are renewed before they expire
/// (through the catalog, also when a frame is collected long after it was made); once the handle is disposed, a
/// frame works until the credentials it holds expire.
/// </summary>
public sealed class IcebergRestCatalogHandle : IDisposable
{
    private readonly IcebergRestClient _client;
    // The renewable credential source of each table scanned through this handle, by its namespace levels, name and location.
    private readonly ConcurrentDictionary<string, ulong> _credentials = new(StringComparer.Ordinal);
    private volatile bool _disposed;

    /// <summary>Opens a catalog. At most one way to authenticate: a token, OAuth2 client credentials, or AWS SigV4.</summary>
    /// <param name="uri">The catalog's URL, before <c>/v1</c>.</param>
    /// <param name="warehouse">The warehouse to ask the configuration for; null for the server's default.</param>
    /// <param name="token">A bearer token; null for none.</param>
    /// <param name="clientId">The OAuth2 client id; null for none.</param>
    /// <param name="clientSecret">The OAuth2 client secret.</param>
    /// <param name="scope">The OAuth2 scope; null for <c>catalog</c>.</param>
    /// <param name="tokenUri">The OAuth2 token endpoint; null for the catalog's <c>/v1/oauth/tokens</c>.</param>
    /// <param name="sigV4Region">The region to sign requests for with AWS SigV4 (the environment's AWS credentials); null for none.</param>
    /// <param name="sigV4Service">The SigV4 signing name; null for <c>execute-api</c>.</param>
    public IcebergRestCatalogHandle(string uri, string? warehouse, string? token, string? clientId, string? clientSecret, string? scope, string? tokenUri,
        string? sigV4Region = null, string? sigV4Service = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(uri);
        _client = new IcebergRestClient(uri, Auth(uri, token, clientId, clientSecret, scope, tokenUri, sigV4Region, sigV4Service), warehouse, null);
    }

    /// <summary>How requests are authorized, from the one way to authenticate given (none: null).</summary>
    /// <param name="awsEnvironment">Tests only: the environment SigV4 takes its AWS credentials from, instead of the process's (and no ~/.aws).</param>
    internal static ICatalogAuth? Auth(string uri, string? token, string? clientId, string? clientSecret, string? scope, string? tokenUri,
        string? sigV4Region, string? sigV4Service, IReadOnlyDictionary<string, string>? awsEnvironment = null)
    {
        if ((token is null ? 0 : 1) + (clientId is null ? 0 : 1) + (sigV4Region is null ? 0 : 1) > 1)
            throw new ArgumentException("Give one way to authenticate: a token, OAuth2 client credentials, or SigV4.");
        return (token, clientId, sigV4Region) switch
        {
            ({ } t, null, null) => new BearerAuth(t),
            (null, { } id, null) => new OAuth2ClientCredentials(tokenUri ?? $"{uri.Trim().TrimEnd('/')}/v1/oauth/tokens", id,
                clientSecret ?? throw new ArgumentException("OAuth2 client credentials need the client secret.", nameof(clientSecret)), scope, null),
            (null, null, { } region) => awsEnvironment is null
                ? RestSigV4Auth.FromEnvironment(region, sigV4Service ?? RestSigV4Auth.DefaultService)
                : RestSigV4Auth.From(region, sigV4Service ?? RestSigV4Auth.DefaultService, awsEnvironment, null, null),
            _ => null,
        };
    }

    /// <summary>Tests only: a handle over a client.</summary>
    internal IcebergRestCatalogHandle(IcebergRestClient client) => _client = client;

    /// <inheritdoc cref="IcebergRestClient.ListNamespaces"/>
    public List<string[]> ListNamespaces(string[]? parent) => _client.ListNamespaces(parent);

    /// <inheritdoc cref="IcebergRestClient.CreateNamespace"/>
    public void CreateNamespace(string[] ns, IReadOnlyDictionary<string, string>? properties) => _client.CreateNamespace(ns, properties);

    /// <inheritdoc cref="IcebergRestClient.NamespaceExists"/>
    public bool NamespaceExists(string[] ns) => _client.NamespaceExists(ns);

    /// <inheritdoc cref="IcebergRestClient.NamespaceProperties"/>
    public Dictionary<string, string> NamespaceProperties(string[] ns) => _client.NamespaceProperties(ns);

    /// <inheritdoc cref="IcebergRestClient.UpdateNamespaceProperties"/>
    public void UpdateNamespaceProperties(string[] ns, IReadOnlyDictionary<string, string>? updates, IEnumerable<string>? removals) =>
        _client.UpdateNamespaceProperties(ns, updates, removals);

    /// <inheritdoc cref="IcebergRestClient.DropNamespace"/>
    public void DropNamespace(string[] ns) => _client.DropNamespace(ns);

    /// <inheritdoc cref="IcebergRestClient.ListTables"/>
    public List<string> ListTables(string[] ns) => _client.ListTables(ns);

    /// <inheritdoc cref="IcebergRestClient.TableExists"/>
    public bool TableExists(string[] ns, string table) => _client.TableExists(ns, table);

    /// <inheritdoc cref="IcebergRestClient.DropTable"/>
    public void DropTable(string[] ns, string table, bool purge) => _client.DropTable(ns, table, purge);

    /// <inheritdoc cref="IcebergRestClient.RenameTable"/>
    public void RenameTable(string[] ns, string table, string[] toNamespace, string toTable) => _client.RenameTable(ns, table, toNamespace, toTable);

    /// <inheritdoc cref="IcebergRestClient.RegisterTable"/>
    public void RegisterTable(string[] ns, string table, string metadataLocation) => _client.RegisterTable(ns, table, metadataLocation);

    /// <summary>The detail of a table as the catalog loads it (its metadata as the catalog sends it).</summary>
    /// <exception cref="IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    public IcebergDetailInfo Detail(string[] ns, string table)
    {
        IcebergRestTable loaded = _client.LoadTable(ns, table);
        return IcebergKernelDetail.Of(loaded.Metadata, loaded.MetadataLocation);
    }

    /// <summary>
    /// Scans a table of the catalog: loaded by the catalog (its metadata as the catalog sends it), its files read with
    /// <paramref name="cloud"/>'s settings under the catalog's (vended credentials win), as
    /// <see cref="IcebergKernelScan.Scan(string, long?, string?, DateTimeOffset?, string?, CloudArgs?)"/> reads a table at a path.
    /// </summary>
    /// <exception cref="IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="IcebergException">The table cannot be read (restricted reads, server-side planning, remote
    /// signing, a snapshot it lacks, a file it cannot read).</exception>
    /// <exception cref="CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    public LazyFrameHandle Scan(string[] ns, string table, long? snapshotId, string? reference, DateTimeOffset? asOf, string? includePathColumn,
        CloudArgs? cloud)
    {
        IcebergRestTable loaded = _client.LoadTable(ns, table);
        loaded.CheckReadable();
        // A local table's location may be a file: URI; the reader takes its path.
        string location = DeltaKernelScan.Combine("", loaded.Metadata.Location);
        string chosenFor = loaded.MetadataLocation ?? loaded.Metadata.Location;
        IcebergFileIO.Storage storage = IcebergFileIO.For(loaded.Config, loaded.StorageCredentials, chosenFor, loaded.Name);

        cloud = Options(cloud, storage, location, vended => Renewable(ns, table, loaded.Metadata.Location, chosenFor, loaded.Name, vended));

        IFileSystem fileSystem = location.Contains("://", StringComparison.Ordinal) ? new ObjectStoreFileSystem(location, cloud) : new LocalFileSystem(location);
        return IcebergKernelScan.Scan(fileSystem, loaded.MetadataLocation, snapshotId, reference, asOf, includePathColumn, Resolve, cloud, loaded.Name,
            owner: fileSystem as IDisposable, loaded: loaded.Metadata);

        string Resolve(string path) => DeltaKernelScan.Combine(location, path);
    }

    /// <summary>
    /// The settings a table's files are read with: the caller's, the catalog's over them, the vended credentials over
    /// both (a key replaces a key of exactly the same spelling, as for Unity Catalog's vended credentials), named as
    /// renewed by the source <paramref name="renewable"/> registers for them.
    /// </summary>
    internal static CloudArgs Options(CloudArgs? cloud, IcebergFileIO.Storage storage, string location, Func<VendedCredentials, ulong> renewable)
    {
        cloud ??= CloudArgs.Local;
        var options = new Dictionary<string, string>(StringComparer.Ordinal);
        for (int i = 0; i < (cloud.Keys?.Length ?? 0); i++) options[cloud.Keys![i]] = cloud.Values![i];
        foreach (var (key, value) in storage.Settings) options[key] = value;
        if (storage.Credentials is { } vended)
        {
            foreach (var (key, value) in vended.Options) options[key] = value;
            options[HostCredentials.Key] = renewable(vended).ToString(CultureInfo.InvariantCulture);
        }
        return (cloud with { Keys = [.. options.Keys], Values = [.. options.Values] }).WithProviderFrom(location);
    }

    /// <summary>
    /// The id of the renewable credential source of a table (one per table and handle, taking the credentials just
    /// vended): renewal asks the catalog again; after this handle is disposed, the credentials held are used until they
    /// expire.
    /// </summary>
    internal ulong Renewable(string[] ns, string table, string tableLocation, string chosenFor, string name, VendedCredentials vended)
    {
        // Levels, name and location joined by the unit separator, which none holds: ["a.b"] and ["a", "b"] are
        // different namespaces, and a table made again under a dropped one's name (elsewhere) is another table.
        string key = string.Join('\u001f', ns.Append(table).Append(tableLocation));
        ulong id = _credentials.GetOrAdd(key, _ => HostCredentials.Register(new RenewableCredentials(() => Renew(ns, table, chosenFor, name), vended)));
        HostCredentials.Get(id).Offer(vended);
        return id;
    }

    /// <summary>Fresh credentials for a table's files, from the catalog.</summary>
    /// <exception cref="ObjectDisposedException">The handle is disposed.</exception>
    /// <exception cref="CatalogException">The catalog vended none, refused, or could not be reached.</exception>
    internal VendedCredentials Renew(string[] ns, string table, string chosenFor, string name)
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(IcebergRestCatalogHandle), "The Iceberg REST catalog is closed, so the table's credentials cannot be renewed.");
        var (config, credentials) = _client.LoadCredentials(ns, table);
        return IcebergFileIO.For(config, credentials, chosenFor, name).Credentials
               ?? throw new CatalogException($"The catalog vended no credentials for {name} when they were renewed.");
    }

    /// <summary>Closes the catalog: later calls throw <see cref="ObjectDisposedException"/>; frames made keep their credentials until they expire.</summary>
    public void Dispose()
    {
        _disposed = true;
        _client.Dispose();
    }
}
