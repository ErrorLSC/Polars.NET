using System.Collections.Concurrent;
using System.Globalization;
using Kaminari.Seseragi.Lakehouse.Catalog;
using Kaminari.Seseragi.Lakehouse.Catalog.Http;
using Kaminari.Seseragi.Lakehouse.Catalog.IcebergRest;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Kaminari.Seseragi.Lakehouse.Storage;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Merging;
using Polars.NET.Core.Wrappers;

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
    /// <exception cref="IcebergException">The table cannot be read (restricted reads, remote signing, a snapshot it
    /// lacks, a file it cannot read, a scan the catalog failed to plan).</exception>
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

        // A table whose catalog plans its scans: the plan of every file asked for first (the scan reads its first file to
        // learn its rows' layout), its credentials those of the files when the table came with none.
        ServerPlanning? planning = loaded.PlansOnServer ? new ServerPlanning(_client, ns, table, loaded, chosenFor) : null;
        if (planning is not null)
        {
            (Snapshot? snapshot, bool ownSchema) = TableScan.Choose(loaded.Metadata, new SnapshotSelector(snapshotId, reference, asOf?.ToUnixTimeMilliseconds()));
            if (snapshot is not null) planning.Planner.Plan(loaded.Metadata, snapshot.SnapshotId, ownSchema, null);
            if (storage.Credentials is null && planning.First is { } first) storage = IcebergFileIO.For(loaded.Config, first, chosenFor, loaded.Name);
        }

        cloud = Options(cloud, storage, location, vended => Bound(planning, Renewable(ns, table, loaded.Metadata.Location, chosenFor, loaded.Name, vended)));

        IFileSystem fileSystem = location.Contains("://", StringComparison.Ordinal) ? new ObjectStoreFileSystem(location, cloud) : new LocalFileSystem(location);
        return IcebergKernelScan.Scan(fileSystem, loaded.MetadataLocation, snapshotId, reference, asOf, includePathColumn, Resolve, cloud, loaded.Name,
            owner: fileSystem as IDisposable, loaded: loaded.Metadata, planner: planning?.Planner);

        string Resolve(string path) => DeltaKernelScan.Combine(location, path);
    }

    // ------------------------------------------------------------------ writes

    /// <summary>
    /// Creates an empty table of format version 2 in the catalog, as <see cref="IcebergKernelWrite.CreateTable"/> creates
    /// one at a path (the catalog numbers its fields afresh and chooses its location unless one is given).
    /// </summary>
    /// <exception cref="CatalogException">A table of that name exists (409), the namespace does not (404), or the catalog
    /// refused it otherwise.</exception>
    public void CreateTable(string[] ns, string table, SchemaHandle schema, string[]? partitionColumns, string[]? partitionTransforms,
        string[]? partitionNames, IReadOnlyDictionary<string, string>? properties, string? location)
    {
        ArgumentNullException.ThrowIfNull(schema);
        (IcebergSchema draft, _) = NewTables.AssignIds(IcebergWriteColumns.Columns(schema));
        PartitionSpec spec = NewTables.Spec(draft, IcebergKernelWrite.Partitioning(partitionColumns, partitionTransforms, partitionNames));
        _client.CreateTable(ns, table, draft, spec, new SortOrder(0, []), IcebergKernelWrite.NewProperties(properties), location, stage: false);
    }

    /// <summary>
    /// Writes rows to a table of the catalog as <see cref="IcebergKernelWrite.Write"/> writes them to one at a path: the
    /// data files, manifests and manifest lists written to the table's locations with the credentials the catalog
    /// vends, the snapshot committed through the catalog (another writer's commit first: made again on the table as it
    /// is then, <c>commit.retry.*</c>). A table the catalog does not have is staged and made by the commit of the rows
    /// (or of none), so that it is there with its rows, or not at all.
    /// </summary>
    /// <param name="rows">The rows (consumed).</param>
    /// <param name="overwriteWhere">With Overwrite, the rows replaced; consumed.</param>
    /// <exception cref="IcebergException">The table is there (ErrorIfExists), the rows do not fit it, or the commit failed
    /// (<see cref="IcebergCommitStateUnknownException"/> when whether it took is not known).</exception>
    /// <exception cref="CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    public void Write(string[] ns, string table, LazyFrameHandle rows, IcebergKernelWriteMode mode, ExprHandle? overwriteWhere,
        string[]? partitionColumns, string[]? partitionTransforms, string[]? partitionNames, IReadOnlyDictionary<string, string>? properties,
        CloudArgs? cloud)
    {
        try
        {
            WriteCore(ns, table, rows, mode, overwriteWhere, partitionColumns, partitionTransforms, partitionNames, properties, cloud);
        }
        catch (Exception e) when (Denied(e))
        {
            throw WritesDenied(ns, table, e);
        }
    }

    private void WriteCore(string[] ns, string table, LazyFrameHandle rows, IcebergKernelWriteMode mode, ExprHandle? overwriteWhere,
        string[]? partitionColumns, string[]? partitionTransforms, string[]? partitionNames, IReadOnlyDictionary<string, string>? properties,
        CloudArgs? cloud)
    {
        ArgumentNullException.ThrowIfNull(rows);
        LazyFrameHandle? owned = rows;
        try
        {
            if (overwriteWhere is not null && mode != IcebergKernelWriteMode.Overwrite)
                throw new ArgumentException($"overwriteWhere replaces rows: it is given with the save mode Overwrite, not {mode}.", nameof(overwriteWhere));
            NewPartitionField[] partitioning = IcebergKernelWrite.Partitioning(partitionColumns, partitionTransforms, partitionNames);
            IcebergRestTable? loaded;
            try
            {
                loaded = _client.LoadTable(ns, table);
            }
            catch (IcebergTableNotFoundException)
            {
                loaded = null;
            }
            if (loaded is not null)
            {
                if (mode == IcebergKernelWriteMode.ErrorIfExists) throw new IcebergException($"The catalog has a table {loaded.Name} already.");
                if (mode == IcebergKernelWriteMode.Ignore) return;
                IcebergKernelWrite.CheckDefinition(loaded.Metadata, partitioning, properties, loaded.Name);
                using IcebergTableFiles t = Files(ns, table, loaded, cloud);
                using var target = new RestTarget(_client, ns, table, loaded);
                owned = null;
                IcebergKernelWrite.Commit(t, target, rows, mode, overwriteWhere);
                return;
            }

            // No table: staged, made by the first commit (rows replaced or not, a new table has only these).
            IcebergRestTable staged;
            using (SchemaHandle schema = PolarsWrapper.GetLazySchema(rows))
            {
                (IcebergSchema draft, _) = NewTables.AssignIds(IcebergWriteColumns.Columns(schema));
                staged = _client.CreateTable(ns, table, draft, NewTables.Spec(draft, partitioning), new SortOrder(0, []),
                    IcebergKernelWrite.NewProperties(properties), null, stage: true);
            }
            using IcebergTableFiles files = Files(ns, table, staged, cloud);
            owned = null;
            if (staged.MetadataLocation is not null)
            {
                // A catalog that made the table at once: written as any, and dropped again when the write fails.
                using var made = new RestTarget(_client, ns, table, staged);
                try
                {
                    IcebergKernelWrite.Commit(files, made, rows, IcebergKernelWriteMode.Append, overwriteWhere);
                }
                catch (Exception e) when (e is not IcebergCommitStateUnknownException)
                {
                    _client.DropTable(ns, table, purge: false);
                    throw;
                }
                return;
            }
            using var target2 = new StagedTarget(_client, ns, table, staged);
            IcebergKernelWrite.Commit(files, target2, rows, IcebergKernelWriteMode.Append, overwriteWhere);
            if (target2.Current.MetadataLocation is null) target2.CommitCreate(); // no rows: the table is made empty
        }
        finally
        {
            owned?.Dispose();
            overwriteWhere?.Dispose();
        }
    }

    /// <summary>
    /// Merges <paramref name="source"/> (consumed) into a table of the catalog with <paramref name="clauses"/>
    /// (consumed), as <see cref="IcebergKernelWrite.Merge"/> merges into one at a path.
    /// </summary>
    /// <exception cref="IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="IcebergException">The merge is not valid for the table, or the commit failed.</exception>
    /// <exception cref="CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    internal void Merge(string[] ns, string table, LazyFrameHandle source, string[] keys, IReadOnlyList<MergeClause> clauses, CloudArgs? cloud)
    {
        ArgumentNullException.ThrowIfNull(source);
        IReadOnlyList<MergeClause> used = clauses.Count == 0 ? IcebergKernelWrite.Upsert() : clauses;
        try
        {
            IcebergRestTable loaded = _client.LoadTable(ns, table);
            using IcebergTableFiles t = Files(ns, table, loaded, cloud);
            using var target = new RestTarget(_client, ns, table, loaded);
            using DataFrameHandle rows = PolarsWrapper.LazyCollect(source, PlEngine.Auto);
            source = null!;
            IcebergMerge.Merge(t, target, rows, keys, used);
        }
        catch (Exception e) when (Denied(e))
        {
            throw WritesDenied(ns, table, e);
        }
        finally
        {
            source?.Dispose();
            foreach (MergeClause clause in used) clause.Dispose();
            if (!ReferenceEquals(used, clauses)) foreach (MergeClause clause in clauses) clause.Dispose();
        }
    }

    /// <summary>
    /// Updates the rows of a table of the catalog that <paramref name="predicate"/> matches (consumed; null: every row),
    /// as <see cref="IcebergKernelWrite.Update"/> updates them in one at a path.
    /// </summary>
    /// <exception cref="IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="IcebergException">A column set is not the table's, or the commit failed.</exception>
    /// <exception cref="CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    public void Update(string[] ns, string table, ExprHandle? predicate, string[] columns, ExprHandle[] values, CloudArgs? cloud)
    {
        List<MergeAssignment> set = IcebergKernelWrite.Assignments(columns, values);
        ExprHandle matches = predicate ?? PolarsWrapper.Lit(true);
        try
        {
            IcebergRestTable loaded = _client.LoadTable(ns, table);
            using IcebergTableFiles t = Files(ns, table, loaded, cloud);
            using var target = new RestTarget(_client, ns, table, loaded);
            IcebergUpdate.Update(t, target, matches, set);
        }
        catch (Exception e) when (Denied(e))
        {
            throw WritesDenied(ns, table, e);
        }
        finally
        {
            matches.Dispose();
            foreach (MergeAssignment a in set) a.Value.Dispose();
        }
    }

    /// <summary>
    /// Deletes the rows of a table of the catalog that <paramref name="predicate"/> matches (consumed), as
    /// <see cref="IcebergKernelWrite.Delete"/> deletes them from one at a path.
    /// </summary>
    /// <exception cref="IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="IcebergException">The commit failed.</exception>
    /// <exception cref="CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    public void Delete(string[] ns, string table, ExprHandle predicate, CloudArgs? cloud)
    {
        ArgumentNullException.ThrowIfNull(predicate);
        try
        {
            IcebergRestTable loaded = _client.LoadTable(ns, table);
            using IcebergTableFiles t = Files(ns, table, loaded, cloud);
            using var target = new RestTarget(_client, ns, table, loaded);
            IcebergRowLevel.Delete(t, target, predicate);
        }
        catch (Exception e) when (Denied(e))
        {
            throw WritesDenied(ns, table, e);
        }
        finally
        {
            predicate.Dispose();
        }
    }

    /// <summary>The snapshots of a table of the catalog, as <see cref="IcebergKernelDetail.Snapshots(string, CloudArgs?)"/> lists them.</summary>
    /// <exception cref="IcebergTableNotFoundException">The catalog has no such table.</exception>
    public DataFrameHandle Snapshots(string[] ns, string table) => IcebergKernelDetail.Snapshots(_client.LoadTable(ns, table).Metadata);

    /// <summary>Whether storage refused a write (HTTP 403): the credentials the catalog vended do not allow it.</summary>
    private static bool Denied(Exception e)
    {
        for (Exception? x = e; x is not null; x = x.InnerException)
        {
            if (x is StorageException { Status: System.Net.HttpStatusCode.Forbidden }) return true;
        }
        return false;
    }

    private static IcebergException WritesDenied(string[] ns, string table, Exception e) =>
        new($"The storage refused to write the files of {string.Join('.', ns)}.{table} with the credentials the catalog vended ({e.Message}): the "
            + "catalog lets this principal read the table but not write it. Ask for the privilege to write its data (Apache Polaris: "
            + "TABLE_WRITE_DATA, on the table, its namespace or the catalog).", e);

    /// <summary>
    /// The storage of a table's files, with the settings and credentials the catalog sent with it (renewed through it);
    /// the scans of a table whose catalog plans them planned by it.
    /// </summary>
    private IcebergTableFiles Files(string[] ns, string table, IcebergRestTable loaded, CloudArgs? cloud)
    {
        string location = DeltaKernelScan.Combine("", loaded.Metadata.Location);
        string chosenFor = loaded.MetadataLocation ?? loaded.Metadata.Location;
        IcebergFileIO.Storage storage = IcebergFileIO.For(loaded.Config, loaded.StorageCredentials, chosenFor, loaded.Name);
        ServerPlanning? planning = loaded.PlansOnServer ? new ServerPlanning(_client, ns, table, loaded, chosenFor) : null;
        CloudArgs options = Options(cloud, storage, location, vended => Bound(planning, Renewable(ns, table, loaded.Metadata.Location, chosenFor, loaded.Name, vended)));
        (IWritableFileSystem store, string root) = TableStorage.Open(location, options);
        return new IcebergTableFiles(store, root, options, loaded.Name) { Planner = planning?.Planner };
    }

    private static ulong Bound(ServerPlanning? planning, ulong source)
    {
        planning?.Bind(source);
        return source;
    }

    /// <summary>
    /// The planning of a table's scans by its catalog: credentials the catalog vends with its plans go to the table's
    /// renewable credentials once they are made (<see cref="Bind"/>); those of the plans before are kept (<see cref="First"/>).
    /// </summary>
    private sealed class ServerPlanning
    {
        private readonly object _lock = new();
        private readonly IcebergRestTable _loaded;
        private readonly string _chosenFor;
        private ulong? _source;

        public ServerPlanning(IcebergRestClient client, string[] ns, string table, IcebergRestTable loaded, string chosenFor)
        {
            _loaded = loaded;
            _chosenFor = chosenFor;
            Planner = new IcebergRestPlanner(client, ns, table, Offered);
        }

        public IcebergRestPlanner Planner { get; }

        /// <summary>The credentials of the first plan that vended some, before the table's renewable credentials were made.</summary>
        public IcebergStorageCredential[]? First { get; private set; }

        public void Bind(ulong source)
        {
            lock (_lock) _source = source;
        }

        private void Offered(IcebergStorageCredential[] credentials)
        {
            ulong? source;
            lock (_lock)
            {
                source = _source;
                if (source is null) First ??= credentials;
            }
            if (source is ulong id && IcebergFileIO.For(_loaded.Config, credentials, _chosenFor, _loaded.Name).Credentials is { } vended)
                HostCredentials.Get(id).Offer(vended);
        }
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
