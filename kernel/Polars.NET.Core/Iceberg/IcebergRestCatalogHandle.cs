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
using Kaminari.Sazanami.Concurrency;
using Polars.NET.Core.Storage;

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

    /// <inheritdoc cref="IcebergRestClient.ListNamespacesAsync"/>
    public ValueTask<List<string[]>> ListNamespacesAsync(string[]? parent, bool async, CancellationToken cancellationToken) =>
        _client.ListNamespacesAsync(parent, async, cancellationToken);

    /// <inheritdoc cref="IcebergRestClient.CreateNamespace"/>
    public void CreateNamespace(string[] ns, IReadOnlyDictionary<string, string>? properties) => _client.CreateNamespace(ns, properties);

    /// <inheritdoc cref="IcebergRestClient.CreateNamespaceAsync"/>
    public async ValueTask CreateNamespaceAsync(string[] ns, IReadOnlyDictionary<string, string>? properties, bool async, CancellationToken cancellationToken) =>
        await _client.CreateNamespaceAsync(ns, properties, async, cancellationToken).ConfigureAwait(false);

    /// <inheritdoc cref="IcebergRestClient.NamespaceExists"/>
    public bool NamespaceExists(string[] ns) => _client.NamespaceExists(ns);

    /// <inheritdoc cref="IcebergRestClient.NamespaceExistsAsync"/>
    public ValueTask<bool> NamespaceExistsAsync(string[] ns, bool async, CancellationToken cancellationToken) => _client.NamespaceExistsAsync(ns, async, cancellationToken);

    /// <inheritdoc cref="IcebergRestClient.NamespaceProperties"/>
    public Dictionary<string, string> NamespaceProperties(string[] ns) => _client.NamespaceProperties(ns);

    /// <inheritdoc cref="IcebergRestClient.NamespacePropertiesAsync"/>
    public ValueTask<Dictionary<string, string>> NamespacePropertiesAsync(string[] ns, bool async, CancellationToken cancellationToken) =>
        _client.NamespacePropertiesAsync(ns, async, cancellationToken);

    /// <inheritdoc cref="IcebergRestClient.UpdateNamespaceProperties"/>
    public void UpdateNamespaceProperties(string[] ns, IReadOnlyDictionary<string, string>? updates, IEnumerable<string>? removals) =>
        _client.UpdateNamespaceProperties(ns, updates, removals);

    /// <inheritdoc cref="IcebergRestClient.UpdateNamespacePropertiesAsync"/>
    public async ValueTask UpdateNamespacePropertiesAsync(string[] ns, IReadOnlyDictionary<string, string>? updates, IEnumerable<string>? removals, bool async,
        CancellationToken cancellationToken) =>
        await _client.UpdateNamespacePropertiesAsync(ns, updates, removals, async, cancellationToken).ConfigureAwait(false);

    /// <inheritdoc cref="IcebergRestClient.DropNamespace"/>
    public void DropNamespace(string[] ns) => _client.DropNamespace(ns);

    /// <inheritdoc cref="IcebergRestClient.DropNamespaceAsync"/>
    public ValueTask DropNamespaceAsync(string[] ns, bool async, CancellationToken cancellationToken) => _client.DropNamespaceAsync(ns, async, cancellationToken);

    /// <inheritdoc cref="IcebergRestClient.ListTables"/>
    public List<string> ListTables(string[] ns) => _client.ListTables(ns);

    /// <inheritdoc cref="IcebergRestClient.ListTablesAsync"/>
    public ValueTask<List<string>> ListTablesAsync(string[] ns, bool async, CancellationToken cancellationToken) => _client.ListTablesAsync(ns, async, cancellationToken);

    /// <inheritdoc cref="IcebergRestClient.TableExists"/>
    public bool TableExists(string[] ns, string table) => _client.TableExists(ns, table);

    /// <inheritdoc cref="IcebergRestClient.TableExistsAsync"/>
    public ValueTask<bool> TableExistsAsync(string[] ns, string table, bool async, CancellationToken cancellationToken) =>
        _client.TableExistsAsync(ns, table, async, cancellationToken);

    /// <inheritdoc cref="IcebergRestClient.DropTable"/>
    public void DropTable(string[] ns, string table, bool purge) => _client.DropTable(ns, table, purge);

    /// <inheritdoc cref="IcebergRestClient.DropTableAsync"/>
    public ValueTask DropTableAsync(string[] ns, string table, bool purge, bool async, CancellationToken cancellationToken) =>
        _client.DropTableAsync(ns, table, purge, async, cancellationToken);

    /// <inheritdoc cref="IcebergRestClient.RenameTable"/>
    public void RenameTable(string[] ns, string table, string[] toNamespace, string toTable) => _client.RenameTable(ns, table, toNamespace, toTable);

    /// <inheritdoc cref="IcebergRestClient.RenameTableAsync"/>
    public ValueTask RenameTableAsync(string[] ns, string table, string[] toNamespace, string toTable, bool async, CancellationToken cancellationToken) =>
        _client.RenameTableAsync(ns, table, toNamespace, toTable, async, cancellationToken);

    /// <inheritdoc cref="IcebergRestClient.RegisterTable"/>
    public void RegisterTable(string[] ns, string table, string metadataLocation) => _client.RegisterTable(ns, table, metadataLocation);

    /// <inheritdoc cref="IcebergRestClient.RegisterTableAsync"/>
    public ValueTask RegisterTableAsync(string[] ns, string table, string metadataLocation, bool async, CancellationToken cancellationToken) =>
        _client.RegisterTableAsync(ns, table, metadataLocation, async, cancellationToken);

    /// <summary>The detail of a table as the catalog loads it (its metadata as the catalog sends it).</summary>
    /// <exception cref="IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    public IcebergDetailInfo Detail(string[] ns, string table) => DualMode.Sync(DetailAsync(ns, table, async: false, default));

    /// <inheritdoc cref="Detail"/>
    public async ValueTask<IcebergDetailInfo> DetailAsync(string[] ns, string table, bool async, CancellationToken cancellationToken)
    {
        IcebergRestTable loaded = await _client.LoadTableAsync(ns, table, async, cancellationToken).ConfigureAwait(false);
        return IcebergKernelDetail.Of(loaded.Metadata, loaded.MetadataLocation);
    }

    /// <summary>
    /// Scans a table of the catalog: loaded by the catalog (its metadata as the catalog sends it), its files read with
    /// <paramref name="cloud"/>'s settings under the catalog's (vended credentials win), as
    /// <see cref="IcebergKernelScan.Scan(string, long?, string?, DateTimeOffset?, string?, CloudArgs?, bool, bool)"/> reads a table at a path.
    /// </summary>
    /// <param name="includeRowLineage">Adds the row lineage columns <c>_row_id</c> and <c>_last_updated_sequence_number</c>
    /// after the table's columns (before the path column); tables of format version 3 only.</param>
    /// <param name="useCurrentSchema">Reads a snapshot, a tag or a time in the table's current schema instead of its snapshot's.</param>
    /// <exception cref="IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="IcebergException">The table cannot be read (restricted reads, remote signing, a snapshot it
    /// lacks, a file it cannot read, a scan the catalog failed to plan).</exception>
    /// <exception cref="CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    public LazyFrameHandle Scan(string[] ns, string table, long? snapshotId, string? reference, DateTimeOffset? asOf, string? includePathColumn,
        bool includeRowLineage, CloudArgs? cloud, bool useCurrentSchema = false) =>
        DualMode.Sync(ScanAsync(ns, table, snapshotId, reference, asOf, includePathColumn, includeRowLineage, cloud, async: false, default, useCurrentSchema));

    /// <inheritdoc cref="Scan"/>
    /// <param name="async">Whether the table is loaded, and its scan planned, asynchronously (the schema of its first data
    /// file is read in place).</param>
    /// <param name="cancellationToken">Cancels the calls that make the frame; the frame's runs are not.</param>
    public async ValueTask<LazyFrameHandle> ScanAsync(string[] ns, string table, long? snapshotId, string? reference, DateTimeOffset? asOf,
        string? includePathColumn, bool includeRowLineage, CloudArgs? cloud, bool async, CancellationToken cancellationToken, bool useCurrentSchema = false)
    {
        IcebergRestTable loaded = await _client.LoadTableAsync(ns, table, async, cancellationToken).ConfigureAwait(false);
        loaded.CheckReadable();
        // A local table's location may be a file: URI; the reader takes its path.
        string location = StorageLocations.Combine("", loaded.Metadata.Location);
        string chosenFor = loaded.MetadataLocation ?? loaded.Metadata.Location;
        IcebergFileIO.Storage storage = IcebergFileIO.For(loaded.Config, loaded.StorageCredentials, chosenFor, loaded.Name);

        // A table whose catalog plans its scans: the plan of every file asked for first (the scan reads its first file to
        // learn its rows' layout), its credentials those of the files when the table came with none.
        ServerPlanning? planning = loaded.PlansOnServer ? new ServerPlanning(_client, ns, table, loaded, chosenFor) : null;
        if (planning is not null)
        {
            // The same choice as the scan's below: it finds this plan kept.
            (Snapshot? snapshot, bool ownSchema) = TableScan.Choose(loaded.Metadata, new SnapshotSelector(snapshotId, reference, asOf?.ToUnixTimeMilliseconds(), useCurrentSchema));
            if (snapshot is not null)
                await planning.Planner.PlanAsync(loaded.Metadata, snapshot.SnapshotId, ownSchema, null, async, cancellationToken).ConfigureAwait(false);
            if (storage.Credentials is null && planning.First is { } first) storage = IcebergFileIO.For(loaded.Config, first, chosenFor, loaded.Name);
        }

        cloud = Options(cloud, storage, location, vended => Bound(planning, Renewable(ns, table, loaded.Metadata.Location, chosenFor, loaded.Name, vended)));

        IFileSystem fileSystem = StorageLocations.IsUrl(location)
            ? await ObjectStoreFileSystem.OpenCoreAsync(location, cloud, null, async, cancellationToken).ConfigureAwait(false)
            : new LocalFileSystem(location);
        return await IcebergKernelScan.ScanAsync(fileSystem, loaded.MetadataLocation, snapshotId, reference, asOf, includePathColumn, Resolve, cloud, loaded.Name,
            async, cancellationToken, owner: fileSystem as IDisposable, loaded: loaded.Metadata, planner: planning?.Planner,
            hooks: includeRowLineage ? new IcebergKernelScan.ScanHooks(RowLineage: true) : null, useCurrentSchema: useCurrentSchema).ConfigureAwait(false);

        string Resolve(string path) => StorageLocations.Combine(location, path);
    }

    // ------------------------------------------------------------------ writes

    /// <summary>
    /// Creates an empty table of format version 2 (3 with the property <c>format-version</c> 3) in the catalog, as <see cref="IcebergKernelWrite.CreateTable"/> creates
    /// one at a path (the catalog numbers its fields afresh and chooses its location unless one is given).
    /// </summary>
    /// <exception cref="CatalogException">A table of that name exists (409), the namespace does not (404), or the catalog
    /// refused it otherwise.</exception>
    public void CreateTable(string[] ns, string table, SchemaHandle schema, string[]? partitionColumns, string[]? partitionTransforms,
        string[]? partitionNames, IReadOnlyList<IcebergKernelSortField>? sortOrder, IReadOnlyDictionary<string, string>? properties, string? location) =>
        DualMode.Sync(CreateTableAsync(ns, table, schema, partitionColumns, partitionTransforms, partitionNames, sortOrder, properties, location, async: false, default));

    /// <inheritdoc cref="CreateTable"/>
    public async ValueTask CreateTableAsync(string[] ns, string table, SchemaHandle schema, string[]? partitionColumns, string[]? partitionTransforms,
        string[]? partitionNames, IReadOnlyList<IcebergKernelSortField>? sortOrder, IReadOnlyDictionary<string, string>? properties, string? location,
        bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(schema);
        (IcebergSchema draft, _) = NewTables.AssignIds(IcebergWriteColumns.Columns(schema));
        FormatVersionTypes.Check(draft.Struct, IcebergKernelWrite.NewFormatVersion(properties), $"{string.Join('.', ns)}.{table}");
        PartitionSpec spec = NewTables.Spec(draft, IcebergKernelWrite.Partitioning(partitionColumns, partitionTransforms, partitionNames));
        SortOrder order = IcebergKernelWrite.NewSortOrder(draft, sortOrder, $"The table {string.Join('.', ns)}.{table} was not created: ");
        await _client.CreateTableAsync(ns, table, draft, spec, order, IcebergKernelWrite.NewProperties(properties, keepFormatVersion: true), location, stage: false,
            async, cancellationToken).ConfigureAwait(false);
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
        bool canEvolve, CloudArgs? cloud, string? branch = null, string? wapId = null) =>
        DualMode.Sync(WriteAsync(ns, table, rows, mode, overwriteWhere, partitionColumns, partitionTransforms, partitionNames, properties, canEvolve, cloud,
            async: false, default, branch, wapId));

    /// <inheritdoc cref="Write"/>
    /// <param name="async">Whether to run asynchronously: catalog calls and the commit awaited, the engine's streaming of the
    /// files run on a thread of its own. False: all on the calling thread.</param>
    /// <param name="cancellationToken">Cancels the write until its commit is sent (the files written are then deleted); a
    /// commit sent is not cancelled.</param>
    /// <param name="branch">The branch written to (null: <c>main</c>); one other than <c>main</c> exists already.</param>
    /// <param name="wapId">The write-audit-publish id the snapshot is staged under (no ref moved to it; Iceberg.PublishChanges publishes it); null: committed to the branch.</param>
    public async ValueTask WriteAsync(string[] ns, string table, LazyFrameHandle rows, IcebergKernelWriteMode mode, ExprHandle? overwriteWhere,
        string[]? partitionColumns, string[]? partitionTransforms, string[]? partitionNames, IReadOnlyDictionary<string, string>? properties,
        bool canEvolve, CloudArgs? cloud, bool async, CancellationToken cancellationToken, string? branch = null, string? wapId = null)
    {
        try
        {
            IcebergKernelWrite.CheckWapId(wapId);
            await WriteCoreAsync(ns, table, rows, mode, overwriteWhere, partitionColumns, partitionTransforms, partitionNames, properties, canEvolve, cloud,
                async, cancellationToken, IcebergKernelWrite.Branch(branch), wapId).ConfigureAwait(false);
        }
        catch (Exception e) when (Denied(e))
        {
            throw WritesDenied(ns, table, e);
        }
    }

    private async ValueTask WriteCoreAsync(string[] ns, string table, LazyFrameHandle rows, IcebergKernelWriteMode mode, ExprHandle? overwriteWhere,
        string[]? partitionColumns, string[]? partitionTransforms, string[]? partitionNames, IReadOnlyDictionary<string, string>? properties,
        bool canEvolve, CloudArgs? cloud, bool async, CancellationToken cancellationToken, string branch, string? wapId)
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
                loaded = await _client.LoadTableAsync(ns, table, async, cancellationToken).ConfigureAwait(false);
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
                Kaminari.Seseragi.Lakehouse.Iceberg.Writing.SnapshotProducer.Head(loaded.Metadata, branch, loaded.Name); // refused before rows are written
                if (wapId is not null) Kaminari.Seseragi.Lakehouse.Iceberg.Writing.Wap.CheckNew(loaded.Metadata, wapId, loaded.Name);
                using IcebergTableFiles t = await FilesAsync(ns, table, loaded, cloud, async, cancellationToken).ConfigureAwait(false);
                using var target = new RestTarget(_client, ns, table, loaded);
                owned = null;
                await IcebergKernelWrite.CommitAsync(t, target, rows, mode, overwriteWhere, canEvolve, async, cancellationToken, branch, wapId).ConfigureAwait(false);
                return;
            }
            if (branch != "main")
                throw new IcebergTableNotFoundException($"The catalog has no table {string.Join('.', ns)}.{table}: a table is made on its main branch. Write the "
                                                        + $"table, make the branch '{branch}' (CreateBranch), then write to it.");

            // No table: staged, made by the first commit (rows replaced or not, a new table has only these).
            IcebergSchema draft;
            using (SchemaHandle schema = PolarsWrapper.GetLazySchema(rows)) (draft, _) = NewTables.AssignIds(IcebergWriteColumns.Columns(schema));
            FormatVersionTypes.Check(draft.Struct, IcebergKernelWrite.NewFormatVersion(properties), $"{string.Join('.', ns)}.{table}");
            IcebergRestTable staged = await _client.CreateTableAsync(ns, table, draft, NewTables.Spec(draft, partitioning), new SortOrder(0, []),
                IcebergKernelWrite.NewProperties(properties, keepFormatVersion: true), null, stage: true, async, cancellationToken).ConfigureAwait(false);
            using IcebergTableFiles files = await FilesAsync(ns, table, staged, cloud, async, cancellationToken).ConfigureAwait(false);
            owned = null;
            if (staged.MetadataLocation is not null)
            {
                // A catalog that made the table at once: written as any, and dropped again when the write fails.
                using var made = new RestTarget(_client, ns, table, staged);
                try
                {
                    await IcebergKernelWrite.CommitAsync(files, made, rows, IcebergKernelWriteMode.Append, overwriteWhere, false, async, cancellationToken,
                        wapId: wapId).ConfigureAwait(false);
                }
                catch (Exception e) when (e is not IcebergCommitStateUnknownException)
                {
                    // Not cancelled: the table made for this write goes whatever stopped it.
                    await _client.DropTableAsync(ns, table, purge: false, async, CancellationToken.None).ConfigureAwait(false);
                    throw;
                }
                return;
            }
            using var target2 = new StagedTarget(_client, ns, table, staged);
            await IcebergKernelWrite.CommitAsync(files, target2, rows, IcebergKernelWriteMode.Append, overwriteWhere, false, async, cancellationToken,
                wapId: wapId).ConfigureAwait(false);
            // No rows: the table is made empty (as a commit, once begun, not cancelled).
            if (target2.Current.MetadataLocation is null) await target2.CommitCreateAsync(async).ConfigureAwait(false);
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
    /// <returns>The rows the clauses took, by kind.</returns>
    internal MergeRowCounts Merge(string[] ns, string table, LazyFrameHandle source, string[] keys, IReadOnlyList<MergeClause> clauses, bool canEvolve, CloudArgs? cloud,
        string? branch = null, string? wapId = null) =>
        DualMode.Sync(MergeAsync(ns, table, source, keys, clauses, canEvolve, cloud, async: false, default, branch, wapId));

    /// <inheritdoc cref="Merge"/>
    internal async ValueTask<MergeRowCounts> MergeAsync(string[] ns, string table, LazyFrameHandle source, string[] keys, IReadOnlyList<MergeClause> clauses, bool canEvolve,
        CloudArgs? cloud, bool async, CancellationToken cancellationToken, string? branch = null, string? wapId = null)
    {
        ArgumentNullException.ThrowIfNull(source);
        IReadOnlyList<MergeClause> used = clauses.Count == 0 ? IcebergKernelWrite.Upsert() : clauses;
        try
        {
            IcebergRestTable loaded = await _client.LoadTableAsync(ns, table, async, cancellationToken).ConfigureAwait(false);
            using IcebergTableFiles t = await FilesAsync(ns, table, loaded, cloud, async, cancellationToken).ConfigureAwait(false);
            using var target = new RestTarget(_client, ns, table, loaded);
            using DataFrameHandle rows = await IcebergKernelWrite.CollectSourceAsync(source, async, cancellationToken).ConfigureAwait(false);
            source = null!;
            return await IcebergMerge.MergeAsync(t, target, rows, keys, used, canEvolve, async, cancellationToken, IcebergKernelWrite.Branch(branch),
                IcebergKernelWrite.StagedUnder(target, wapId)).ConfigureAwait(false);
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
    public void Update(string[] ns, string table, ExprHandle? predicate, string[] columns, ExprHandle[] values, CloudArgs? cloud, string? branch = null,
        string? wapId = null) =>
        DualMode.Sync(UpdateAsync(ns, table, predicate, columns, values, cloud, async: false, default, branch, wapId));

    /// <inheritdoc cref="Update"/>
    public async ValueTask UpdateAsync(string[] ns, string table, ExprHandle? predicate, string[] columns, ExprHandle[] values, CloudArgs? cloud, bool async,
        CancellationToken cancellationToken, string? branch = null, string? wapId = null)
    {
        List<MergeAssignment> set = IcebergKernelWrite.Assignments(columns, values);
        ExprHandle matches = predicate ?? PolarsWrapper.Lit(true);
        try
        {
            IcebergRestTable loaded = await _client.LoadTableAsync(ns, table, async, cancellationToken).ConfigureAwait(false);
            using IcebergTableFiles t = await FilesAsync(ns, table, loaded, cloud, async, cancellationToken).ConfigureAwait(false);
            using var target = new RestTarget(_client, ns, table, loaded);
            await IcebergUpdate.UpdateAsync(t, target, matches, set, async, cancellationToken, IcebergKernelWrite.Branch(branch),
                IcebergKernelWrite.StagedUnder(target, wapId)).ConfigureAwait(false);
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
    public void Delete(string[] ns, string table, ExprHandle predicate, CloudArgs? cloud, string? branch = null, string? wapId = null) =>
        DualMode.Sync(DeleteAsync(ns, table, predicate, cloud, async: false, default, branch, wapId));

    /// <inheritdoc cref="Delete"/>
    public async ValueTask DeleteAsync(string[] ns, string table, ExprHandle predicate, CloudArgs? cloud, bool async, CancellationToken cancellationToken,
        string? branch = null, string? wapId = null)
    {
        ArgumentNullException.ThrowIfNull(predicate);
        try
        {
            IcebergRestTable loaded = await _client.LoadTableAsync(ns, table, async, cancellationToken).ConfigureAwait(false);
            using IcebergTableFiles t = await FilesAsync(ns, table, loaded, cloud, async, cancellationToken).ConfigureAwait(false);
            using var target = new RestTarget(_client, ns, table, loaded);
            await IcebergRowLevel.DeleteAsync(t, target, predicate, async, cancellationToken, IcebergKernelWrite.Branch(branch),
                IcebergKernelWrite.StagedUnder(target, wapId)).ConfigureAwait(false);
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

    /// <summary>
    /// Expires the snapshots of a table of the catalog that no branch or tag keeps and deletes the files only they reached,
    /// as <see cref="IcebergMaintenance.ExpireSnapshots"/> does at a path (the commit through the catalog).
    /// </summary>
    /// <exception cref="IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="IcebergException">The table's <c>gc.enabled</c> is not true, the commit failed, or files could not be deleted.</exception>
    /// <exception cref="CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    internal async ValueTask ExpireSnapshotsAsync(string[] ns, string table, TimeSpan? olderThan, int? retainLast, CloudArgs? cloud, bool async,
        CancellationToken cancellationToken) =>
        await ExpiredAsync(ns, table, olderThan, retainLast, cloud, async, cancellationToken).ConfigureAwait(false);

    /// <inheritdoc cref="ExpireSnapshotsAsync"/>
    /// <returns>What was removed (for tests).</returns>
    internal async ValueTask<Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance.ExpiredSnapshots> ExpiredAsync(string[] ns, string table, TimeSpan? olderThan,
        int? retainLast, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        try
        {
            IcebergRestTable loaded = await _client.LoadTableAsync(ns, table, async, cancellationToken).ConfigureAwait(false);
            using IcebergTableFiles t = await FilesAsync(ns, table, loaded, cloud, async, cancellationToken).ConfigureAwait(false);
            using var target = new RestTarget(_client, ns, table, loaded);
            return await IcebergMaintenance.ExpireAsync(t, target, olderThan, retainLast, async, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e) when (Denied(e))
        {
            throw WritesDenied(ns, table, e);
        }
    }

    /// <summary>
    /// Changes a table of the catalog's schema, partitioning or properties in one commit, as
    /// <see cref="IcebergAlter.AlterTable(string, IReadOnlyList{IcebergAlteration}, CloudArgs?)"/> changes one at a path (the
    /// commit through the catalog, requiring the schema and spec the changes were made on).
    /// </summary>
    /// <exception cref="IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="IcebergException">A change is not one the table takes, or the commit failed.</exception>
    /// <exception cref="CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    internal async ValueTask AlterTableAsync(string[] ns, string table, IReadOnlyList<IcebergAlteration> changes, bool async, CancellationToken cancellationToken) =>
        await AlteredAsync(ns, table, changes, async, cancellationToken).ConfigureAwait(false);

    /// <inheritdoc cref="AlterTableAsync"/>
    /// <returns>The change committed, or null (for tests).</returns>
    internal async ValueTask<TableChange?> AlteredAsync(string[] ns, string table, IReadOnlyList<IcebergAlteration> changes, bool async,
        CancellationToken cancellationToken)
    {
        IcebergRestTable loaded = await _client.LoadTableAsync(ns, table, async, cancellationToken).ConfigureAwait(false);
        using var target = new RestTarget(_client, ns, table, loaded);
        // The table's storage is opened only for the empty snapshot of a branch made on a table without one.
        IcebergTableFiles? files = null;
        try
        {
            return await IcebergAlter.AlterAsync(target, changes,
                    async (locations, a, ct) => await (files ??= await FilesAsync(ns, table, target.Current, null, a, ct).ConfigureAwait(false))
                        .FilesAsync(locations, a, ct).ConfigureAwait(false), async, cancellationToken)
                .ConfigureAwait(false);
        }
        finally
        {
            files?.Dispose();
        }
    }

    /// <summary>
    /// Compacts the data files of a table of the catalog, as <see cref="IcebergMaintenance.RewriteDataFiles(string, ExprHandle?, IReadOnlyList{string}?, CloudArgs?)"/>
    /// does at a path (the commit through the catalog).
    /// </summary>
    /// <param name="where">The rows whose files may be rewritten (consumed); null for every file.</param>
    /// <param name="zOrderBy">The columns to Z-order by; null to compact.</param>
    /// <exception cref="IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="IcebergException">The table is not one this writer writes, the predicate cannot choose files, a
    /// column cannot be Z-ordered by, or the commit failed.</exception>
    /// <exception cref="CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    internal async ValueTask RewriteDataFilesAsync(string[] ns, string table, ExprHandle? where, IReadOnlyList<string>? zOrderBy, CloudArgs? cloud, bool async,
        CancellationToken cancellationToken) =>
        await RewrittenAsync(ns, table, where, zOrderBy, cloud, async, cancellationToken).ConfigureAwait(false);

    /// <inheritdoc cref="RewriteDataFilesAsync"/>
    /// <returns>The snapshot committed, or null (for tests).</returns>
    internal async ValueTask<Snapshot?> RewrittenAsync(string[] ns, string table, ExprHandle? where, IReadOnlyList<string>? zOrderBy, CloudArgs? cloud, bool async,
        CancellationToken cancellationToken)
    {
        try
        {
            IcebergRestTable loaded = await _client.LoadTableAsync(ns, table, async, cancellationToken).ConfigureAwait(false);
            using IcebergTableFiles t = await FilesAsync(ns, table, loaded, cloud, async, cancellationToken).ConfigureAwait(false);
            using var target = new RestTarget(_client, ns, table, loaded);
            return await IcebergMaintenance.RewriteDataFilesAsync(t, target, where, zOrderBy, async, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e) when (Denied(e))
        {
            throw WritesDenied(ns, table, e);
        }
        finally
        {
            where?.Dispose();
        }
    }

    /// <summary>
    /// Applies a snapshot of a table of the catalog to its <c>main</c> branch, as
    /// <see cref="IcebergMaintenance.CherryPickAsync(string, long?, string?, CloudArgs?, bool, CancellationToken)"/> does at a path (the commit through the catalog).
    /// </summary>
    /// <exception cref="IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="IcebergException">The snapshot is not one that goes onto <c>main</c>, or the commit failed.</exception>
    /// <exception cref="CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    internal async ValueTask CherryPickAsync(string[] ns, string table, long? snapshotId, string? wapId, CloudArgs? cloud, bool async,
        CancellationToken cancellationToken) =>
        await CherryPickedAsync(ns, table, snapshotId, wapId, cloud, async, cancellationToken).ConfigureAwait(false);

    /// <inheritdoc cref="CherryPickAsync"/>
    /// <returns><c>main</c>'s snapshot after the commit (for tests).</returns>
    internal async ValueTask<Snapshot> CherryPickedAsync(string[] ns, string table, long? snapshotId, string? wapId, CloudArgs? cloud, bool async,
        CancellationToken cancellationToken)
    {
        if (wapId is not null) ArgumentException.ThrowIfNullOrWhiteSpace(wapId, nameof(wapId));
        try
        {
            IcebergRestTable loaded = await _client.LoadTableAsync(ns, table, async, cancellationToken).ConfigureAwait(false);
            using IcebergTableFiles t = await FilesAsync(ns, table, loaded, cloud, async, cancellationToken).ConfigureAwait(false);
            using var target = new RestTarget(_client, ns, table, loaded);
            return await IcebergMaintenance.CherryPickAsync(t, target, snapshotId, wapId, async, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e) when (Denied(e))
        {
            throw WritesDenied(ns, table, e);
        }
    }

    /// <summary>
    /// Rewrites the manifests of a table of the catalog, as <see cref="IcebergMaintenance.RewriteManifests(string, CloudArgs?)"/>
    /// does at a path (the commit through the catalog).
    /// </summary>
    /// <exception cref="IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="IcebergException">The table is not one this writer writes, or the commit failed.</exception>
    /// <exception cref="CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    internal async ValueTask RewriteManifestsAsync(string[] ns, string table, CloudArgs? cloud, bool async, CancellationToken cancellationToken) =>
        await ManifestsRewrittenAsync(ns, table, cloud, async, cancellationToken).ConfigureAwait(false);

    /// <inheritdoc cref="RewriteManifestsAsync"/>
    /// <returns>The snapshot committed, or null (for tests).</returns>
    internal async ValueTask<Snapshot?> ManifestsRewrittenAsync(string[] ns, string table, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        try
        {
            IcebergRestTable loaded = await _client.LoadTableAsync(ns, table, async, cancellationToken).ConfigureAwait(false);
            using IcebergTableFiles t = await FilesAsync(ns, table, loaded, cloud, async, cancellationToken).ConfigureAwait(false);
            using var target = new RestTarget(_client, ns, table, loaded);
            return await IcebergMaintenance.RewriteManifestsAsync(t, target, async, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e) when (Denied(e))
        {
            throw WritesDenied(ns, table, e);
        }
    }

    /// <summary>
    /// Finds (and with <paramref name="remove"/> deletes) the orphan files of a table of the catalog, as
    /// <see cref="IcebergMaintenance.FindOrphanFiles"/> finds them at a path: listed with the credentials the catalog vends.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="olderThan"/> is less than 24 hours.</exception>
    /// <exception cref="IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="IcebergException">The table's <c>gc.enabled</c> is not true, its files are not where its metadata says,
    /// the storage refused to list or delete them, or orphan files could not be deleted.</exception>
    /// <exception cref="CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    internal ValueTask<List<string>> OrphanFilesAsync(string[] ns, string table, TimeSpan? olderThan, bool remove, CloudArgs? cloud, bool async,
        CancellationToken cancellationToken) =>
        OrphanFilesOfAgeAsync(ns, table, Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance.OrphanFiles.Checked(olderThan), remove, cloud, async, cancellationToken);

    /// <summary>As <see cref="OrphanFilesAsync"/>, files older than <paramref name="age"/>, any age (for tests on stores whose files cannot be made old).</summary>
    internal async ValueTask<List<string>> OrphanFilesOfAgeAsync(string[] ns, string table, TimeSpan age, bool remove, CloudArgs? cloud, bool async,
        CancellationToken cancellationToken)
    {
        try
        {
            IcebergRestTable loaded = await _client.LoadTableAsync(ns, table, async, cancellationToken).ConfigureAwait(false);
            using IcebergTableFiles t = await FilesAsync(ns, table, loaded, cloud, async, cancellationToken).ConfigureAwait(false);
            string metadataFile = loaded.MetadataLocation ?? throw new IcebergException($"The catalog sent {loaded.Name} without its metadata file.");
            return await IcebergMaintenance.OrphansAsync(t, loaded.Metadata, loaded.Name, metadataFile, age, remove, async, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e) when (Denied(e))
        {
            throw new IcebergException($"The storage refused to list or delete the files of {string.Join('.', ns)}.{table} with the credentials the catalog "
                                       + $"vended ({e.Message}): removing orphan files lists the table's location and deletes files in it, which those "
                                       + "credentials do not allow. Ask for the privilege to write the table's data.", e);
        }
    }

    /// <summary>The snapshots of a table of the catalog, as <see cref="IcebergKernelDetail.Snapshots(string, CloudArgs?)"/> lists them.</summary>
    /// <exception cref="IcebergTableNotFoundException">The catalog has no such table.</exception>
    public DataFrameHandle Snapshots(string[] ns, string table) => DualMode.Sync(SnapshotsAsync(ns, table, async: false, default));

    /// <inheritdoc cref="Snapshots"/>
    public async ValueTask<DataFrameHandle> SnapshotsAsync(string[] ns, string table, bool async, CancellationToken cancellationToken) =>
        IcebergKernelDetail.Snapshots((await _client.LoadTableAsync(ns, table, async, cancellationToken).ConfigureAwait(false)).Metadata);

    /// <summary>The branches and tags of a table of the catalog, as <see cref="IcebergKernelDetail.Refs(string, CloudArgs?)"/> lists them.</summary>
    /// <exception cref="IcebergTableNotFoundException">The catalog has no such table.</exception>
    public async ValueTask<DataFrameHandle> RefsAsync(string[] ns, string table, bool async, CancellationToken cancellationToken) =>
        IcebergKernelDetail.Refs((await _client.LoadTableAsync(ns, table, async, cancellationToken).ConfigureAwait(false)).Metadata);

    /// <summary>The snapshot log of a table of the catalog, as <see cref="IcebergKernelDetail.History(string, CloudArgs?)"/> lists it.</summary>
    /// <exception cref="IcebergTableNotFoundException">The catalog has no such table.</exception>
    public async ValueTask<DataFrameHandle> HistoryAsync(string[] ns, string table, bool async, CancellationToken cancellationToken) =>
        IcebergKernelDetail.History((await _client.LoadTableAsync(ns, table, async, cancellationToken).ConfigureAwait(false)).Metadata);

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
    private async ValueTask<IcebergTableFiles> FilesAsync(string[] ns, string table, IcebergRestTable loaded, CloudArgs? cloud, bool async,
        CancellationToken cancellationToken)
    {
        string location = StorageLocations.Combine("", loaded.Metadata.Location);
        string chosenFor = loaded.MetadataLocation ?? loaded.Metadata.Location;
        IcebergFileIO.Storage storage = IcebergFileIO.For(loaded.Config, loaded.StorageCredentials, chosenFor, loaded.Name);
        ServerPlanning? planning = loaded.PlansOnServer ? new ServerPlanning(_client, ns, table, loaded, chosenFor) : null;
        CloudArgs options = Options(cloud, storage, location, vended => Bound(planning, Renewable(ns, table, loaded.Metadata.Location, chosenFor, loaded.Name, vended)));
        (IWritableFileSystem store, string root) = await TableStorage.OpenAsync(location, options, async, cancellationToken).ConfigureAwait(false);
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
        ulong id = _credentials.GetOrAdd(key, _ => HostCredentials.Register(new RenewableCredentials(
            (a, ct) => RenewAsync(ns, table, chosenFor, name, a, ct), vended)));
        HostCredentials.Get(id).Offer(vended);
        return id;
    }

    /// <summary>Fresh credentials for a table's files, from the catalog.</summary>
    /// <exception cref="ObjectDisposedException">The handle is disposed.</exception>
    /// <exception cref="CatalogException">The catalog vended none, refused, or could not be reached.</exception>
    internal VendedCredentials Renew(string[] ns, string table, string chosenFor, string name) =>
        DualMode.Sync(RenewAsync(ns, table, chosenFor, name, async: false, default));

    /// <inheritdoc cref="Renew"/>
    internal async ValueTask<VendedCredentials> RenewAsync(string[] ns, string table, string chosenFor, string name, bool async,
        CancellationToken cancellationToken)
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(IcebergRestCatalogHandle), "The Iceberg REST catalog is closed, so the table's credentials cannot be renewed.");
        var (config, credentials) = await _client.LoadCredentialsAsync(ns, table, async, cancellationToken).ConfigureAwait(false);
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
