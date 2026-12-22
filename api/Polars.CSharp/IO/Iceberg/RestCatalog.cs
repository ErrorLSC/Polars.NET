using Polars.NET.Core.Iceberg;
using Kaminari.Sazanami.Concurrency;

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
public sealed partial class IcebergRestCatalog(string uri, IcebergRestCredentials? credentials = null, string? warehouse = null) : IDisposable
{
    private readonly IcebergRestCatalogHandle _handle = credentials switch
    {
        IcebergRestCredentials.BearerToken bearer => new(uri, warehouse, bearer.Token, null, null, null, null),
        IcebergRestCredentials.ClientCredentials client => new(uri, warehouse, null, client.ClientId, client.ClientSecret, client.Scope, client.TokenUri),
        IcebergRestCredentials.AwsSigV4 sigV4 => new(uri, warehouse, null, null, null, null, null, sigV4.Region, sigV4.SigningName),
        _ => new(uri, warehouse, null, null, null, null, null),
    };

    /// <summary>The kernel's handle of the catalog (for tests of what the public calls do not reach, such as orphan files of any age).</summary>
    internal IcebergRestCatalogHandle Handle => _handle;

    /// <summary>The namespaces directly under <paramref name="parent"/> (the top level when null), each by its levels.</summary>
    public List<string[]> ListNamespaces(string[]? parent = null) =>
        DualMode.Sync(ListNamespacesCore(parent, async: false, default));

    /// <inheritdoc cref="ListNamespaces(string[])"/>
    public Task<List<string[]>> ListNamespacesAsync(string[]? parent = null, CancellationToken cancellationToken = default) =>
        ListNamespacesCore(parent, async: true, cancellationToken).AsTask();

    internal async ValueTask<List<string[]>> ListNamespacesCore(string[]? parent, bool async, CancellationToken cancellationToken) =>
        await _handle.ListNamespacesAsync(parent, async, cancellationToken).ConfigureAwait(false);

    /// <summary>Creates a namespace (the catalog may add properties, such as <c>location</c>: see <see cref="NamespaceProperties"/>).</summary>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Catalog.CatalogException">It exists (status 409), or the catalog refused it.</exception>
    public void CreateNamespace(string[] ns, IReadOnlyDictionary<string, string>? properties = null) =>
        DualMode.Sync(CreateNamespaceCore(ns, properties, async: false, default));

    /// <inheritdoc cref="CreateNamespace(string[], IReadOnlyDictionary{string, string})"/>
    public Task CreateNamespaceAsync(string[] ns, IReadOnlyDictionary<string, string>? properties = null,
        CancellationToken cancellationToken = default) =>
        CreateNamespaceCore(ns, properties, async: true, cancellationToken).AsTask();

    internal async ValueTask CreateNamespaceCore(string[] ns, IReadOnlyDictionary<string, string>? properties, bool async,
        CancellationToken cancellationToken) =>
        await _handle.CreateNamespaceAsync(ns, properties, async, cancellationToken).ConfigureAwait(false);

    /// <summary>Whether the namespace exists.</summary>
    public bool NamespaceExists(string[] ns) =>
        DualMode.Sync(NamespaceExistsCore(ns, async: false, default));

    /// <inheritdoc cref="NamespaceExists(string[])"/>
    public Task<bool> NamespaceExistsAsync(string[] ns, CancellationToken cancellationToken = default) =>
        NamespaceExistsCore(ns, async: true, cancellationToken).AsTask();

    internal async ValueTask<bool> NamespaceExistsCore(string[] ns, bool async, CancellationToken cancellationToken) =>
        await _handle.NamespaceExistsAsync(ns, async, cancellationToken).ConfigureAwait(false);

    /// <summary>The namespace's properties.</summary>
    public Dictionary<string, string> NamespaceProperties(string[] ns) =>
        DualMode.Sync(NamespacePropertiesCore(ns, async: false, default));

    /// <inheritdoc cref="NamespaceProperties(string[])"/>
    public Task<Dictionary<string, string>> NamespacePropertiesAsync(string[] ns, CancellationToken cancellationToken = default) =>
        NamespacePropertiesCore(ns, async: true, cancellationToken).AsTask();

    internal async ValueTask<Dictionary<string, string>> NamespacePropertiesCore(string[] ns, bool async, CancellationToken cancellationToken) =>
        await _handle.NamespacePropertiesAsync(ns, async, cancellationToken).ConfigureAwait(false);

    /// <summary>Sets and removes properties of a namespace (removing one it does not have is no error).</summary>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Catalog.CatalogException">The namespace does not exist (status 404), a
    /// property is both set and removed (status 422), or the catalog refused it.</exception>
    public void UpdateNamespaceProperties(string[] ns, IReadOnlyDictionary<string, string>? updates = null, IEnumerable<string>? removals = null) =>
        DualMode.Sync(UpdateNamespacePropertiesCore(ns, updates, removals, async: false, default));

    /// <inheritdoc cref="UpdateNamespaceProperties(string[], IReadOnlyDictionary{string, string}, IEnumerable{string})"/>
    public Task UpdateNamespacePropertiesAsync(string[] ns, IReadOnlyDictionary<string, string>? updates = null,
        IEnumerable<string>? removals = null, CancellationToken cancellationToken = default) =>
        UpdateNamespacePropertiesCore(ns, updates, removals, async: true, cancellationToken).AsTask();

    internal async ValueTask UpdateNamespacePropertiesCore(string[] ns, IReadOnlyDictionary<string, string>? updates, IEnumerable<string>? removals,
        bool async, CancellationToken cancellationToken) =>
        await _handle.UpdateNamespacePropertiesAsync(ns, updates, removals, async, cancellationToken).ConfigureAwait(false);

    /// <summary>Drops an empty namespace.</summary>
    public void DropNamespace(string[] ns) =>
        DualMode.Sync(DropNamespaceCore(ns, async: false, default));

    /// <inheritdoc cref="DropNamespace(string[])"/>
    public Task DropNamespaceAsync(string[] ns, CancellationToken cancellationToken = default) =>
        DropNamespaceCore(ns, async: true, cancellationToken).AsTask();

    internal async ValueTask DropNamespaceCore(string[] ns, bool async, CancellationToken cancellationToken) =>
        await _handle.DropNamespaceAsync(ns, async, cancellationToken).ConfigureAwait(false);

    /// <summary>The names of the tables in a namespace.</summary>
    public List<string> ListTables(string[] ns) =>
        DualMode.Sync(ListTablesCore(ns, async: false, default));

    /// <inheritdoc cref="ListTables(string[])"/>
    public Task<List<string>> ListTablesAsync(string[] ns, CancellationToken cancellationToken = default) =>
        ListTablesCore(ns, async: true, cancellationToken).AsTask();

    internal async ValueTask<List<string>> ListTablesCore(string[] ns, bool async, CancellationToken cancellationToken) =>
        await _handle.ListTablesAsync(ns, async, cancellationToken).ConfigureAwait(false);

    /// <summary>Whether the table exists.</summary>
    public bool TableExists(string[] ns, string table) =>
        DualMode.Sync(TableExistsCore(ns, table, async: false, default));

    /// <inheritdoc cref="TableExists(string[], string)"/>
    public Task<bool> TableExistsAsync(string[] ns, string table, CancellationToken cancellationToken = default) =>
        TableExistsCore(ns, table, async: true, cancellationToken).AsTask();

    internal async ValueTask<bool> TableExistsCore(string[] ns, string table, bool async, CancellationToken cancellationToken) =>
        await _handle.TableExistsAsync(ns, table, async, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Drops a table from the catalog. Its files stay unless <paramref name="purge"/> asks the catalog to delete them
    /// too (what it deletes is the catalog's choice).
    /// </summary>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Catalog.CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    public void DropTable(string[] ns, string table, bool purge = false) =>
        DualMode.Sync(DropTableCore(ns, table, purge, async: false, default));

    /// <inheritdoc cref="DropTable(string[], string, bool)"/>
    public Task DropTableAsync(string[] ns, string table, bool purge = false, CancellationToken cancellationToken = default) =>
        DropTableCore(ns, table, purge, async: true, cancellationToken).AsTask();

    internal async ValueTask DropTableCore(string[] ns, string table, bool purge, bool async, CancellationToken cancellationToken) =>
        await _handle.DropTableAsync(ns, table, purge, async, cancellationToken).ConfigureAwait(false);

    /// <summary>Renames a table, possibly into another namespace.</summary>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Catalog.CatalogException">A table of the new name exists (status 409), or
    /// the catalog refused it otherwise.</exception>
    public void RenameTable(string[] ns, string table, string[] toNamespace, string toTable) =>
        DualMode.Sync(RenameTableCore(ns, table, toNamespace, toTable, async: false, default));

    /// <inheritdoc cref="RenameTable(string[], string, string[], string)"/>
    public Task RenameTableAsync(string[] ns, string table, string[] toNamespace, string toTable, CancellationToken cancellationToken = default) =>
        RenameTableCore(ns, table, toNamespace, toTable, async: true, cancellationToken).AsTask();

    internal async ValueTask RenameTableCore(string[] ns, string table, string[] toNamespace, string toTable, bool async,
        CancellationToken cancellationToken) =>
        await _handle.RenameTableAsync(ns, table, toNamespace, toTable, async, cancellationToken).ConfigureAwait(false);

    /// <summary>Registers an existing table (written elsewhere) under a name, from its metadata file.</summary>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Catalog.CatalogException">A table of that name exists (status 409), or the
    /// catalog refused it otherwise.</exception>
    public void RegisterTable(string[] ns, string table, string metadataLocation) =>
        DualMode.Sync(RegisterTableCore(ns, table, metadataLocation, async: false, default));

    /// <inheritdoc cref="RegisterTable(string[], string, string)"/>
    public Task RegisterTableAsync(string[] ns, string table, string metadataLocation, CancellationToken cancellationToken = default) =>
        RegisterTableCore(ns, table, metadataLocation, async: true, cancellationToken).AsTask();

    internal async ValueTask RegisterTableCore(string[] ns, string table, string metadataLocation, bool async, CancellationToken cancellationToken) =>
        await _handle.RegisterTableAsync(ns, table, metadataLocation, async, cancellationToken).ConfigureAwait(false);

    /// <summary>What the table's current metadata tells about it, as the catalog sends it (no data file is read).</summary>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Catalog.CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    public IcebergTableDetail Detail(string[] ns, string table) =>
        DualMode.Sync(DetailCore(ns, table, async: false, default));

    /// <inheritdoc cref="Detail(string[], string)"/>
    public Task<IcebergTableDetail> DetailAsync(string[] ns, string table, CancellationToken cancellationToken = default) =>
        DetailCore(ns, table, async: true, cancellationToken).AsTask();

    internal async ValueTask<IcebergTableDetail> DetailCore(string[] ns, string table, bool async, CancellationToken cancellationToken) =>
        IcebergTableDetail.Of(await _handle.DetailAsync(ns, table, async, cancellationToken).ConfigureAwait(false));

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
    /// <param name="includeRowLineage">Adds the row lineage columns <c>_row_id</c> and <c>_last_updated_sequence_number</c> after the table's columns (before the path column), as Spark's metadata columns of those names: each row's id, and the sequence number of the commit that last changed it (tables of format version 3; refused for earlier ones).</param>
    /// <param name="cloudOptions">Storage settings under the catalog's (for example an endpoint or credentials the
    /// catalog does not vend).</param>
    /// <param name="useCurrentSchema">Reads a snapshot, a tag or a time in the table's current schema instead of its
    /// snapshot's: the snapshot's rows under the columns' names and types of today (a renamed column by its new name, one
    /// added since as its initial default or null, a widened one in its wide type; one dropped since is not read, also
    /// when a column of the same name was added again). A filter names the columns so too. No effect on the current
    /// snapshot and branches, which are always read so.</param>
    /// <exception cref="ArgumentException">More than one of <paramref name="snapshotId"/>, <paramref name="reference"/> and <paramref name="asOf"/> is given.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">The table cannot be read (reads the catalog
    /// restricts, scans it plans itself, a snapshot it lacks, a file that cannot be read).</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Catalog.CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    public LazyFrame ScanTable(string[] ns, string table, long? snapshotId = null, string? reference = null, DateTimeOffset? asOf = null,
        string? includePathColumn = null, bool includeRowLineage = false, CloudOptions? cloudOptions = null, bool useCurrentSchema = false) =>
        DualMode.Sync(ScanTableCore(ns, table, snapshotId, reference, asOf, includePathColumn, includeRowLineage, cloudOptions, useCurrentSchema, async: false, default));

    /// <inheritdoc cref="ScanTable(string[], string, long?, string?, DateTimeOffset?, string?, bool, CloudOptions?, bool)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="snapshotId">The snapshot to read; null for the current one.</param>
    /// <param name="reference">The branch or tag whose snapshot to read; null for the current one.</param>
    /// <param name="asOf">Read the snapshot that was current at this time; null for the current one.</param>
    /// <param name="includePathColumn">Adds a last column of this name holding each row's data file.</param>
    /// <param name="includeRowLineage">Adds the row lineage columns <c>_row_id</c> and <c>_last_updated_sequence_number</c> after the table's columns (before the path column), as Spark's metadata columns of those names: each row's id, and the sequence number of the commit that last changed it (tables of format version 3; refused for earlier ones).</param>
    /// <param name="cloudOptions">Storage settings under the catalog's (for example an endpoint or credentials the
    /// catalog does not vend).</param>
    /// <param name="useCurrentSchema">Reads a snapshot, a tag or a time in the table's current schema instead of its
    /// snapshot's: the snapshot's rows under the columns' names and types of today (a renamed column by its new name, one
    /// added since as its initial default or null, a widened one in its wide type; one dropped since is not read, also
    /// when a column of the same name was added again). A filter names the columns so too. No effect on the current
    /// snapshot and branches, which are always read so.</param>
    /// <param name="cancellationToken">Cancels the operation until its request (or commit) is sent; a commit sent is not cancelled.</param>
    public Task<LazyFrame> ScanTableAsync(string[] ns, string table, long? snapshotId = null, string? reference = null, DateTimeOffset? asOf = null,
        string? includePathColumn = null, bool includeRowLineage = false, CloudOptions? cloudOptions = null, bool useCurrentSchema = false,
        CancellationToken cancellationToken = default) =>
        ScanTableCore(ns, table, snapshotId, reference, asOf, includePathColumn, includeRowLineage, cloudOptions, useCurrentSchema, async: true, cancellationToken).AsTask();

    internal async ValueTask<LazyFrame> ScanTableCore(string[] ns, string table, long? snapshotId, string? reference, DateTimeOffset? asOf,
        string? includePathColumn, bool includeRowLineage, CloudOptions? cloudOptions, bool useCurrentSchema, bool async, CancellationToken cancellationToken) =>
        new(await _handle.ScanAsync(ns, table, snapshotId, reference, asOf, includePathColumn, includeRowLineage, CloudOptions.ToCloudArgs(cloudOptions),
            async, cancellationToken, useCurrentSchema).ConfigureAwait(false));

    /// <summary>Reads a table of the catalog into a new DataFrame.</summary>
    /// <inheritdoc cref="ScanTable"/>
    public DataFrame ReadTable(
        string[] ns,
        string table,
        long? snapshotId = null,
        string? reference = null,
        DateTimeOffset? asOf = null,
        string? includePathColumn = null,
        bool includeRowLineage = false,
        CloudOptions? cloudOptions = null,
        bool useCurrentSchema = false)
    {
        using LazyFrame lf = ScanTable(ns, table, snapshotId, reference, asOf, includePathColumn, includeRowLineage, cloudOptions, useCurrentSchema);
        return lf.CollectEagerRead();
    }

    /// <summary>
    /// Creates an empty table of format version 2 (3 with the property <c>format-version</c> 3) in the catalog, as <see cref="Iceberg.CreateTable"/> creates one at a
    /// path (the same types, partition fields, sort order and properties); the catalog numbers its fields and chooses its location
    /// unless <paramref name="location"/> is given.
    /// </summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="schema">The columns of the table.</param>
    /// <param name="partitionBy">The partition fields, in order; none when null.</param>
    /// <param name="sortOrder">The sort order's fields, in order; unsorted when null or empty.</param>
    /// <param name="properties">Table properties.</param>
    /// <param name="location">Where the table is kept; null for the catalog's choice.</param>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">A column's type has no Iceberg type, or the
    /// partitioning, the sort order or a property is not valid.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Catalog.CatalogException">A table of that name exists (409), the
    /// namespace does not (404), or the catalog refused it otherwise.</exception>
    public void CreateTable(string[] ns, string table, IntoSchema schema, IEnumerable<IcebergPartitionField>? partitionBy = null,
        IEnumerable<IcebergSortField>? sortOrder = null, IReadOnlyDictionary<string, string>? properties = null, string? location = null) =>
        DualMode.Sync(CreateTableCore(ns, table, schema, partitionBy, sortOrder, properties, location, async: false, default));

    /// <inheritdoc cref="CreateTable(string[], string, IntoSchema, IEnumerable{IcebergPartitionField}, IEnumerable{IcebergSortField}, IReadOnlyDictionary{string, string}, string?)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="schema">The columns of the table.</param>
    /// <param name="partitionBy">The partition fields, in order; none when null.</param>
    /// <param name="sortOrder">The sort order's fields, in order; unsorted when null or empty.</param>
    /// <param name="properties">Table properties.</param>
    /// <param name="location">Where the table is kept; null for the catalog's choice.</param>
    /// <param name="cancellationToken">Cancels the operation until its request (or commit) is sent; a commit sent is not cancelled.</param>
    public Task CreateTableAsync(string[] ns, string table, IntoSchema schema, IEnumerable<IcebergPartitionField>? partitionBy = null,
        IEnumerable<IcebergSortField>? sortOrder = null, IReadOnlyDictionary<string, string>? properties = null, string? location = null,
        CancellationToken cancellationToken = default) =>
        CreateTableCore(ns, table, schema, partitionBy, sortOrder, properties, location, async: true, cancellationToken).AsTask();

    internal async ValueTask CreateTableCore(string[] ns, string table, IntoSchema schema, IEnumerable<IcebergPartitionField>? partitionBy,
        IEnumerable<IcebergSortField>? sortOrder, IReadOnlyDictionary<string, string>? properties, string? location, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(schema);
        IcebergPartitionField[] fields = [.. partitionBy ?? []];
        try
        {
            await _handle.CreateTableAsync(ns, table, schema.Consume().Handle, [.. fields.Select(static f => f.Column)],
                [.. fields.Select(Iceberg.TransformText)],
                [.. fields.Select(static f => f.Name)], IcebergSortField.Kernel(sortOrder), properties, location, async, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            schema.DisposeTempSchema();
        }
    }

    /// <summary>
    /// Writes the rows to a table of the catalog as <see cref="LazyFrame.SinkIceberg"/> writes them to one at a path
    /// (the same save modes, <paramref name="overwriteWhere"/>, alignment and refusals): the files are written to the
    /// table's locations (<c>write.data.path</c>, <c>write.metadata.path</c>, the object-storage layout) with the
    /// credentials the catalog vends, and the snapshot committed through the catalog, made again on the table as it is
    /// then when another writer committed first. A table the catalog does not have is staged and made by the commit,
    /// so that it is there with its rows or not at all. A commit the catalog answered with a server error (or not at
    /// all) may have taken: the files are kept and the exception says so.
    /// </summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="rows">The rows.</param>
    /// <param name="mode">What to do with a table that is there.</param>
    /// <param name="overwriteWhere">With <see cref="IcebergSaveMode.Overwrite"/>, the rows replaced; null replaces every row.</param>
    /// <param name="partitionBy">The partition fields of a table this write creates; for one that is there, its own (or null).</param>
    /// <param name="properties">The properties of a table this write creates.</param>
    /// <param name="canEvolve">Whether rows of another shape evolve the table's schema: it adds the columns the rows have and the table lacks (optional, at the end of the table or of their struct) and widens the columns the rows hold wider values of (int to long, float to double, a decimal's precision) in the same commit as the rows; false refuses such rows. Columns the rows lack are written null either way.</param>
    /// <param name="branch">The branch written to (null: <c>main</c>), as <see cref="LazyFrame.SinkIceberg"/>'s.</param>
    /// <param name="wapId">The write-audit-publish id the snapshot is staged under instead of being committed to the branch
    /// (null: committed), as <see cref="LazyFrame.SinkIceberg"/>'s.</param>
    /// <param name="cloudOptions">Storage settings under the catalog's.</param>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">The table is there (ErrorIfExists), the rows do
    /// not fit it, or the commit failed.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Catalog.CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    public void SinkTable(string[] ns, string table, LazyFrame rows, IcebergSaveMode mode = IcebergSaveMode.Append, Expr? overwriteWhere = null,
        IEnumerable<IcebergPartitionField>? partitionBy = null, IReadOnlyDictionary<string, string>? properties = null,
        bool canEvolve = false, string? branch = null, string? wapId = null, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(SinkTableCore(ns, table, rows, mode, overwriteWhere, partitionBy, properties, canEvolve, branch, wapId, cloudOptions, async: false, default));

    /// <inheritdoc cref="SinkTable(string[], string, LazyFrame, IcebergSaveMode, Expr?, IEnumerable{IcebergPartitionField}, IReadOnlyDictionary{string, string}, bool, string?, string?, CloudOptions?)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="rows">The rows.</param>
    /// <param name="mode">What to do with a table that is there.</param>
    /// <param name="overwriteWhere">With <see cref="IcebergSaveMode.Overwrite"/>, the rows replaced; null replaces every row.</param>
    /// <param name="partitionBy">The partition fields of a table this write creates; for one that is there, its own (or null).</param>
    /// <param name="properties">The properties of a table this write creates.</param>
    /// <param name="canEvolve">Whether rows of another shape evolve the table's schema: it adds the columns the rows have and the table lacks (optional, at the end of the table or of their struct) and widens the columns the rows hold wider values of (int to long, float to double, a decimal's precision) in the same commit as the rows; false refuses such rows. Columns the rows lack are written null either way.</param>
    /// <param name="branch">The branch written to (null: <c>main</c>), as <see cref="LazyFrame.SinkIceberg"/>'s.</param>
    /// <param name="wapId">The write-audit-publish id the snapshot is staged under instead of being committed to the branch
    /// (null: committed), as <see cref="LazyFrame.SinkIceberg"/>'s.</param>
    /// <param name="cloudOptions">Storage settings under the catalog's.</param>
    /// <param name="cancellationToken">Cancels the operation until its request (or commit) is sent; a commit sent is not cancelled.</param>
    public Task SinkTableAsync(string[] ns, string table, LazyFrame rows, IcebergSaveMode mode = IcebergSaveMode.Append, Expr? overwriteWhere = null,
        IEnumerable<IcebergPartitionField>? partitionBy = null, IReadOnlyDictionary<string, string>? properties = null,
        bool canEvolve = false, string? branch = null, string? wapId = null, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        SinkTableCore(ns, table, rows, mode, overwriteWhere, partitionBy, properties, canEvolve, branch, wapId, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask SinkTableCore(string[] ns, string table, LazyFrame rows, IcebergSaveMode mode, Expr? overwriteWhere,
        IEnumerable<IcebergPartitionField>? partitionBy, IReadOnlyDictionary<string, string>? properties, bool canEvolve, string? branch, string? wapId, CloudOptions? cloudOptions,
        bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(rows);
        IcebergPartitionField[] fields = [.. partitionBy ?? []];
        await _handle.WriteAsync(ns, table, rows.CloneHandle(), LazyFrame.KernelMode(mode), overwriteWhere?.CloneHandle(),
            [.. fields.Select(static f => f.Column)],
            [.. fields.Select(Iceberg.TransformText)], [.. fields.Select(static f => f.Name)], properties, canEvolve, CloudOptions.ToCloudArgs(cloudOptions),
                async, cancellationToken, branch, wapId).ConfigureAwait(false);
    }

    /// <summary>Writes the frame's rows to a table of the catalog, as <see cref="SinkTable"/> writes them.</summary>
    /// <inheritdoc cref="SinkTable"/>
    public void WriteTable(string[] ns, string table, DataFrame rows, IcebergSaveMode mode = IcebergSaveMode.Append, Expr? overwriteWhere = null,
        IEnumerable<IcebergPartitionField>? partitionBy = null, IReadOnlyDictionary<string, string>? properties = null,
        bool canEvolve = false, string? branch = null, string? wapId = null, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(WriteTableCore(ns, table, rows, mode, overwriteWhere, partitionBy, properties, canEvolve, branch, wapId, cloudOptions, async: false, default));

    /// <inheritdoc cref="WriteTable(string[], string, DataFrame, IcebergSaveMode, Expr?, IEnumerable{IcebergPartitionField}, IReadOnlyDictionary{string, string}, bool, string?, string?, CloudOptions?)"/>
    public Task WriteTableAsync(string[] ns, string table, DataFrame rows, IcebergSaveMode mode = IcebergSaveMode.Append,
        Expr? overwriteWhere = null, IEnumerable<IcebergPartitionField>? partitionBy = null, IReadOnlyDictionary<string, string>? properties = null,
        bool canEvolve = false, string? branch = null, string? wapId = null, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        WriteTableCore(ns, table, rows, mode, overwriteWhere, partitionBy, properties, canEvolve, branch, wapId, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask WriteTableCore(string[] ns, string table, DataFrame rows, IcebergSaveMode mode, Expr? overwriteWhere,
        IEnumerable<IcebergPartitionField>? partitionBy, IReadOnlyDictionary<string, string>? properties, bool canEvolve, string? branch, string? wapId, CloudOptions? cloudOptions,
        bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(rows);
        using LazyFrame lf = rows.Lazy();
        await SinkTableCore(ns, table, lf, mode, overwriteWhere, partitionBy, properties, canEvolve, branch, wapId, cloudOptions, async,
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Deletes the rows of a table of the catalog that <paramref name="predicate"/> matches, as <see cref="Iceberg.Delete"/>
    /// deletes them from one at a path (as the table's write.delete.mode says, one snapshot committed through the catalog; none when no row matches).
    /// </summary>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">The commit failed.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Catalog.CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    public void Delete(string[] ns, string table, Expr predicate, string? branch = null, string? wapId = null, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(DeleteCore(ns, table, predicate, branch, wapId, cloudOptions, async: false, default));

    /// <inheritdoc cref="Delete(string[], string, Expr, string?, string?, CloudOptions?)"/>
    public Task DeleteAsync(string[] ns, string table, Expr predicate, string? branch = null, string? wapId = null, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        DeleteCore(ns, table, predicate, branch, wapId, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask DeleteCore(string[] ns, string table, Expr predicate, string? branch, string? wapId, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(predicate);
        await _handle.DeleteAsync(ns, table, predicate.CloneHandle(), CloudOptions.ToCloudArgs(cloudOptions), async,
            cancellationToken, branch, wapId).ConfigureAwait(false);
    }

    /// <summary>
    /// Starts a merge of <paramref name="source"/>'s rows into a table of the catalog by <paramref name="mergeKeys"/>, as
    /// <see cref="LazyFrame.MergeIceberg"/> merges into one at a path; <see cref="IcebergMergeBuilder.Execute"/> runs it.
    /// </summary>
    public IcebergMergeBuilder MergeTable(string[] ns, string table, LazyFrame source, string[] mergeKeys, bool canEvolve = false, string? branch = null, string? wapId = null,
        CloudOptions? cloudOptions = null)
    {
        ArgumentNullException.ThrowIfNull(source);
        return new IcebergMergeBuilder(source, mergeKeys, () => ScanTable(ns, table, reference: branch, cloudOptions: cloudOptions),
            (rows, keys, clauses, async, cancellationToken) =>
                _handle.MergeAsync(ns, table, rows.CloneHandle(), keys, clauses, canEvolve, CloudOptions.ToCloudArgs(cloudOptions), async, cancellationToken, branch, wapId));
    }

    /// <inheritdoc cref="MergeTable(string[], string, LazyFrame, string[], bool, string?, string?, CloudOptions?)"/>
    public IcebergMergeBuilder MergeTable(string[] ns, string table, DataFrame source, string[] mergeKeys, bool canEvolve = false, string? branch = null, string? wapId = null,
        CloudOptions? cloudOptions = null)
    {
        ArgumentNullException.ThrowIfNull(source);
        return MergeTable(ns, table, source.Lazy(), mergeKeys, canEvolve, branch, wapId, cloudOptions);
    }

    /// <summary>Updates the rows of a table of the catalog that a predicate matches, as <see cref="Iceberg.Update"/> updates one at a path.</summary>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">A column set is not the table's, or the commit failed.</exception>
    public void Update(string[] ns, string table, Expr? predicate, IReadOnlyDictionary<string, Expr> set, string? branch = null, string? wapId = null, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(UpdateCore(ns, table, predicate, set, branch, wapId, cloudOptions, async: false, default));

    /// <inheritdoc cref="Update(string[], string, Expr?, IReadOnlyDictionary{string, Expr}, string?, string?, CloudOptions?)"/>
    public Task UpdateAsync(string[] ns, string table, Expr? predicate, IReadOnlyDictionary<string, Expr> set, string? branch = null, string? wapId = null,
        CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        UpdateCore(ns, table, predicate, set, branch, wapId, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask UpdateCore(string[] ns, string table, Expr? predicate, IReadOnlyDictionary<string, Expr> set, string? branch, string? wapId,
        CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(set);
        if (set.Count == 0) throw new ArgumentException("An update sets at least one column.", nameof(set));
        await _handle.UpdateAsync(ns, table, predicate?.CloneHandle(), [.. set.Keys], [.. set.Values.Select(static v => v.CloneHandle())],
            CloudOptions.ToCloudArgs(cloudOptions), async, cancellationToken, branch, wapId).ConfigureAwait(false);
    }

    /// <summary>
    /// Expires the old snapshots of a table of the catalog and deletes the files only they reached, as
    /// <see cref="Iceberg.ExpireSnapshots"/> does at a path (the commit made through the catalog, the files deleted with
    /// the credentials it vends).
    /// </summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="olderThan">The age past which snapshots expire; null for the table's setting (five days by default).</param>
    /// <param name="retainLast">The fewest snapshots each branch keeps (1 or more); null for the table's setting (one by default).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication (beside the credentials the catalog vends).</param>
    public void ExpireSnapshots(string[] ns, string table, TimeSpan? olderThan = null, int? retainLast = null, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(ExpireSnapshotsCore(ns, table, olderThan, retainLast, cloudOptions, async: false, default));

    /// <inheritdoc cref="ExpireSnapshots(string[], string, TimeSpan?, int?, CloudOptions?)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="olderThan">The age past which snapshots expire; null for the table's setting (five days by default).</param>
    /// <param name="retainLast">The fewest snapshots each branch keeps (1 or more); null for the table's setting (one by default).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication (beside the credentials the catalog vends).</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled (the files are then deleted).</param>
    public Task ExpireSnapshotsAsync(string[] ns, string table, TimeSpan? olderThan = null, int? retainLast = null, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        ExpireSnapshotsCore(ns, table, olderThan, retainLast, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask ExpireSnapshotsCore(string[] ns, string table, TimeSpan? olderThan, int? retainLast, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken) =>
        await _handle.ExpireSnapshotsAsync(ns, table, olderThan, retainLast, CloudOptions.ToCloudArgs(cloudOptions), async, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Changes a table of the catalog's schema, partitioning or properties in one commit, as <see cref="Iceberg.AlterTable"/>
    /// changes one at a path (committed through the catalog, requiring the schema and partition spec the changes were made on).
    /// </summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="changes">The changes (<see cref="IcebergChange"/>), in order.</param>
    public void AlterTable(string[] ns, string table, IEnumerable<IcebergChange> changes) =>
        DualMode.Sync(AlterCore(ns, table, changes, async: false, default));

    /// <inheritdoc cref="AlterTable(string[], string, IEnumerable{IcebergChange})"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="changes">The changes (<see cref="IcebergChange"/>), in order.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task AlterTableAsync(string[] ns, string table, IEnumerable<IcebergChange> changes, CancellationToken cancellationToken = default) =>
        AlterCore(ns, table, changes, async: true, cancellationToken).AsTask();

    internal async ValueTask AlterCore(string[] ns, string table, IEnumerable<IcebergChange> changes, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(changes);
        await _handle.AlterTableAsync(ns, table, Iceberg.Alterations(changes), async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Adds columns (<see cref="IcebergChange.AddColumn"/>) to a table of the catalog; see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="columns">The columns, added in order.</param>
    public void AddColumns(string[] ns, string table, IEnumerable<IcebergNewColumn> columns) =>
        AlterTable(ns, table, Iceberg.NewColumns(columns));

    /// <inheritdoc cref="AddColumns(string[], string, IEnumerable{IcebergNewColumn})"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="columns">The columns, added in order.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task AddColumnsAsync(string[] ns, string table, IEnumerable<IcebergNewColumn> columns, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, Iceberg.NewColumns(columns), cancellationToken);

    /// <summary>Renames a column (<see cref="IcebergChange.RenameColumn"/>) to a table of the catalog; see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="newName">Its new name.</param>
    public void RenameColumn(string[] ns, string table, string column, string newName) =>
        AlterTable(ns, table, [IcebergChange.RenameColumn(column, newName)]);

    /// <inheritdoc cref="RenameColumn(string[], string, string, string)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="newName">Its new name.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task RenameColumnAsync(string[] ns, string table, string column, string newName, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.RenameColumn(column, newName)], cancellationToken);

    /// <summary>Drops columns (<see cref="IcebergChange.DropColumn"/>) to a table of the catalog; see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="columns">The columns' dotted paths.</param>
    /// <param name="ifExists">Pass over columns the table does not have instead of failing.</param>
    public void DropColumns(string[] ns, string table, IEnumerable<string> columns, bool ifExists = false) =>
        AlterTable(ns, table, Iceberg.Drops(columns, ifExists));

    /// <inheritdoc cref="DropColumns(string[], string, IEnumerable{string}, bool)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="columns">The columns' dotted paths.</param>
    /// <param name="ifExists">Pass over columns the table does not have instead of failing.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task DropColumnsAsync(string[] ns, string table, IEnumerable<string> columns, bool ifExists = false, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, Iceberg.Drops(columns, ifExists), cancellationToken);

    /// <summary>Widens a column's type (<see cref="IcebergChange.ChangeColumnType"/>) to a table of the catalog; see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="type">The wider type.</param>
    public void ChangeColumnType(string[] ns, string table, string column, DataType type) =>
        AlterTable(ns, table, [IcebergChange.ChangeColumnType(column, type)]);

    /// <inheritdoc cref="ChangeColumnType(string[], string, string, DataType)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="type">The wider type.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task ChangeColumnTypeAsync(string[] ns, string table, string column, DataType type, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.ChangeColumnType(column, type)], cancellationToken);

    /// <summary>Makes a required column optional (<see cref="IcebergChange.DropColumnNotNull"/>) to a table of the catalog; see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="column">The column's dotted path.</param>
    public void DropColumnNotNull(string[] ns, string table, string column) =>
        AlterTable(ns, table, [IcebergChange.DropColumnNotNull(column)]);

    /// <inheritdoc cref="DropColumnNotNull(string[], string, string)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task DropColumnNotNullAsync(string[] ns, string table, string column, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.DropColumnNotNull(column)], cancellationToken);

    /// <summary>Sets a column's comment (<see cref="IcebergChange.SetColumnComment"/>) to a table of the catalog; see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="comment">The comment.</param>
    public void SetColumnComment(string[] ns, string table, string column, string comment) =>
        AlterTable(ns, table, [IcebergChange.SetColumnComment(column, comment)]);

    /// <inheritdoc cref="SetColumnComment(string[], string, string, string)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="comment">The comment.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task SetColumnCommentAsync(string[] ns, string table, string column, string comment, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.SetColumnComment(column, comment)], cancellationToken);

    /// <summary>Sets a column's write default (<see cref="IcebergChange.SetColumnDefault"/>; null removes it) of a table of the catalog; see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="value">The value, or null to remove it.</param>
    public void SetColumnDefault(string[] ns, string table, string column, object? value) =>
        AlterTable(ns, table, [IcebergChange.SetColumnDefault(column, value)]);

    /// <inheritdoc cref="SetColumnDefault(string[], string, string, object?)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="value">The value, or null to remove it.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task SetColumnDefaultAsync(string[] ns, string table, string column, object? value, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.SetColumnDefault(column, value)], cancellationToken);

    /// <summary>Moves a column within its struct (<see cref="IcebergChange.MoveColumn"/>) to a table of the catalog; see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="after">The column of the same struct it comes after (its name only); null to place it first.</param>
    public void MoveColumn(string[] ns, string table, string column, string? after = null) =>
        AlterTable(ns, table, [IcebergChange.MoveColumn(column, after)]);

    /// <inheritdoc cref="MoveColumn(string[], string, string, string?)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="after">The column of the same struct it comes after (its name only); null to place it first.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task MoveColumnAsync(string[] ns, string table, string column, string? after = null, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.MoveColumn(column, after)], cancellationToken);

    /// <summary>Partitions by a transform of a column too (<see cref="IcebergChange.AddPartitionField"/>) to a table of the catalog; see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="field">The partition field.</param>
    public void AddPartitionField(string[] ns, string table, IcebergPartitionField field) =>
        AlterTable(ns, table, [IcebergChange.AddPartitionField(field)]);

    /// <inheritdoc cref="AddPartitionField(string[], string, IcebergPartitionField)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="field">The partition field.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task AddPartitionFieldAsync(string[] ns, string table, IcebergPartitionField field, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.AddPartitionField(field)], cancellationToken);

    /// <summary>Stops partitioning by a partition field (<see cref="IcebergChange.DropPartitionField"/>) to a table of the catalog; see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="name">The partition field's name.</param>
    public void DropPartitionField(string[] ns, string table, string name) =>
        AlterTable(ns, table, [IcebergChange.DropPartitionField(name)]);

    /// <inheritdoc cref="DropPartitionField(string[], string, string)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="name">The partition field's name.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task DropPartitionFieldAsync(string[] ns, string table, string name, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.DropPartitionField(name)], cancellationToken);

    /// <summary>Replaces a partition field by another (<see cref="IcebergChange.ReplacePartitionField"/>) to a table of the catalog; see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="name">The partition field replaced.</param>
    /// <param name="field">The one in its place.</param>
    public void ReplacePartitionField(string[] ns, string table, string name, IcebergPartitionField field) =>
        AlterTable(ns, table, [IcebergChange.ReplacePartitionField(name, field)]);

    /// <inheritdoc cref="ReplacePartitionField(string[], string, string, IcebergPartitionField)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="name">The partition field replaced.</param>
    /// <param name="field">The one in its place.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task ReplacePartitionFieldAsync(string[] ns, string table, string name, IcebergPartitionField field, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.ReplacePartitionField(name, field)], cancellationToken);

    /// <summary>Sorts a table of the catalog by <paramref name="fields"/> (<see cref="IcebergChange.SetSortOrder"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="fields">The sort fields, in order; at least one.</param>
    public void SetSortOrder(string[] ns, string table, IEnumerable<IcebergSortField> fields) =>
        AlterTable(ns, table, [IcebergChange.SetSortOrder(fields)]);

    /// <inheritdoc cref="SetSortOrder(string[], string, IEnumerable{IcebergSortField})"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="fields">The sort fields, in order; at least one.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task SetSortOrderAsync(string[] ns, string table, IEnumerable<IcebergSortField> fields, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.SetSortOrder(fields)], cancellationToken);

    /// <summary>Leaves a table of the catalog unsorted (<see cref="IcebergChange.RemoveSortOrder"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    public void RemoveSortOrder(string[] ns, string table) =>
        AlterTable(ns, table, [IcebergChange.RemoveSortOrder()]);

    /// <inheritdoc cref="RemoveSortOrder(string[], string)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task RemoveSortOrderAsync(string[] ns, string table, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.RemoveSortOrder()], cancellationToken);

    /// <summary>Sets table properties (<see cref="IcebergChange.SetTableProperties"/>) to a table of the catalog; see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="properties">The properties and their values.</param>
    public void SetTableProperties(string[] ns, string table, IReadOnlyDictionary<string, string> properties) =>
        AlterTable(ns, table, [IcebergChange.SetTableProperties(properties)]);

    /// <inheritdoc cref="SetTableProperties(string[], string, IReadOnlyDictionary{string, string})"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="properties">The properties and their values.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task SetTablePropertiesAsync(string[] ns, string table, IReadOnlyDictionary<string, string> properties, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.SetTableProperties(properties)], cancellationToken);

    /// <summary>Removes table properties (<see cref="IcebergChange.UnsetTableProperties"/>) to a table of the catalog; see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="keys">The properties.</param>
    /// <param name="ifExists">Pass over properties the table does not have instead of failing.</param>
    public void UnsetTableProperties(string[] ns, string table, IEnumerable<string> keys, bool ifExists = false) =>
        AlterTable(ns, table, [IcebergChange.UnsetTableProperties(keys, ifExists)]);

    /// <inheritdoc cref="UnsetTableProperties(string[], string, IEnumerable{string}, bool)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="keys">The properties.</param>
    /// <param name="ifExists">Pass over properties the table does not have instead of failing.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task UnsetTablePropertiesAsync(string[] ns, string table, IEnumerable<string> keys, bool ifExists = false, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.UnsetTableProperties(keys, ifExists)], cancellationToken);

    /// <summary>
    /// Compacts the data files of a table of the catalog, as <see cref="Iceberg.RewriteDataFiles"/> does at a path (the
    /// files written with the credentials the catalog vends, the commit made through the catalog).
    /// </summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="where">The rows whose data files may be rewritten, over the table's columns; null for every file.</param>
    /// <param name="zOrderColumns">The columns to Z-order the rows by (see <see cref="Iceberg.RewriteDataFiles"/>); null to compact.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication (beside the credentials the catalog vends).</param>
    public void RewriteDataFiles(string[] ns, string table, Expr? where = null, IEnumerable<string>? zOrderColumns = null, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(RewriteDataFilesCore(ns, table, where, zOrderColumns, cloudOptions, async: false, default));

    /// <inheritdoc cref="RewriteDataFiles(string[], string, Expr?, IEnumerable{string}?, CloudOptions?)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="where">The rows whose data files may be rewritten, over the table's columns; null for every file.</param>
    /// <param name="zOrderColumns">The columns to Z-order the rows by; null to compact.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication (beside the credentials the catalog vends).</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task RewriteDataFilesAsync(string[] ns, string table, Expr? where = null, IEnumerable<string>? zOrderColumns = null, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        RewriteDataFilesCore(ns, table, where, zOrderColumns, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask RewriteDataFilesCore(string[] ns, string table, Expr? where, IEnumerable<string>? zOrderColumns, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken) =>
        await _handle.RewriteDataFilesAsync(ns, table, where?.CloneHandle(), zOrderColumns is null ? null : [.. zOrderColumns], CloudOptions.ToCloudArgs(cloudOptions),
            async, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Rewrites the manifests of a table of the catalog, as <see cref="Iceberg.RewriteManifests"/> does at a path (the
    /// commit made through the catalog).
    /// </summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication (beside the credentials the catalog vends).</param>
    public void RewriteManifests(string[] ns, string table, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(RewriteManifestsCore(ns, table, cloudOptions, async: false, default));

    /// <inheritdoc cref="RewriteManifests(string[], string, CloudOptions?)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication (beside the credentials the catalog vends).</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the manifests written are then deleted); a commit sent is not cancelled.</param>
    public Task RewriteManifestsAsync(string[] ns, string table, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        RewriteManifestsCore(ns, table, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask RewriteManifestsCore(string[] ns, string table, CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken) =>
        await _handle.RewriteManifestsAsync(ns, table, CloudOptions.ToCloudArgs(cloudOptions), async, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// The orphan files of a table of the catalog, as <see cref="Iceberg.FindOrphanFiles"/> finds them at a path (its
    /// location listed with the credentials the catalog vends, which must allow listing it).
    /// </summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="olderThan">The age a file must pass, 24 hours at least; null for three days.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication (beside the credentials the catalog vends).</param>
    public List<string> FindOrphanFiles(string[] ns, string table, TimeSpan? olderThan = null, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(OrphanFilesCore(ns, table, olderThan, remove: false, cloudOptions, async: false, default));

    /// <inheritdoc cref="FindOrphanFiles(string[], string, TimeSpan?, CloudOptions?)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="olderThan">The age a file must pass, 24 hours at least; null for three days.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication (beside the credentials the catalog vends).</param>
    /// <param name="cancellationToken">Cancels the search.</param>
    public Task<List<string>> FindOrphanFilesAsync(string[] ns, string table, TimeSpan? olderThan = null, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        OrphanFilesCore(ns, table, olderThan, remove: false, cloudOptions, async: true, cancellationToken).AsTask();

    /// <summary>
    /// Removes the orphan files of a table of the catalog (those <see cref="FindOrphanFiles"/> finds), with the
    /// credentials the catalog vends (which must allow listing its location and deleting files there).
    /// </summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="olderThan">The age a file must pass, 24 hours at least; null for three days.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication (beside the credentials the catalog vends).</param>
    public void RemoveOrphanFiles(string[] ns, string table, TimeSpan? olderThan = null, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(OrphanFilesCore(ns, table, olderThan, remove: true, cloudOptions, async: false, default));

    /// <inheritdoc cref="RemoveOrphanFiles(string[], string, TimeSpan?, CloudOptions?)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="olderThan">The age a file must pass, 24 hours at least; null for three days.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication (beside the credentials the catalog vends).</param>
    /// <param name="cancellationToken">Cancels the removal (the files removed so far stay removed: each was an orphan).</param>
    public Task RemoveOrphanFilesAsync(string[] ns, string table, TimeSpan? olderThan = null, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        OrphanFilesCore(ns, table, olderThan, remove: true, cloudOptions, async: true, cancellationToken).AsTask();

    internal ValueTask<List<string>> OrphanFilesCore(string[] ns, string table, TimeSpan? olderThan, bool remove, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken) =>
        _handle.OrphanFilesAsync(ns, table, olderThan, remove, CloudOptions.ToCloudArgs(cloudOptions), async, cancellationToken);

    /// <summary>The snapshots of a table of the catalog, as <see cref="Iceberg.Snapshots"/> lists them.</summary>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">The catalog has no such table.</exception>
    public DataFrame Snapshots(string[] ns, string table) =>
        DualMode.Sync(SnapshotsCore(ns, table, async: false, default));

    /// <inheritdoc cref="Snapshots(string[], string)"/>
    public Task<DataFrame> SnapshotsAsync(string[] ns, string table, CancellationToken cancellationToken = default) =>
        SnapshotsCore(ns, table, async: true, cancellationToken).AsTask();

    internal async ValueTask<DataFrame> SnapshotsCore(string[] ns, string table, bool async, CancellationToken cancellationToken) =>
        new(await _handle.SnapshotsAsync(ns, table, async, cancellationToken).ConfigureAwait(false));

    /// <summary>
    /// A table of the catalog, its rows as <typeparamref name="TRow"/>s, for typed operations
    /// (<see cref="IcebergTable{TRow}.Merge"/>). Nothing is read until one runs.
    /// </summary>
    public IcebergTable<TRow> Table<TRow>(string[] ns, string table, string? branch = null, string? wapId = null, CloudOptions? cloudOptions = null)
    {
        ArgumentNullException.ThrowIfNull(ns);
        ArgumentNullException.ThrowIfNull(table);
        return new(new TypedTableTarget(() => ScanTable(ns, table, reference: branch, cloudOptions: cloudOptions), global::Polars.NET.Core.Merging.MergeJoin.SourceSuffix,
            (source, keys, clauses, async, cancellationToken) =>
                _handle.MergeAsync(ns, table, source.CloneHandle(), keys, clauses, false, CloudOptions.ToCloudArgs(cloudOptions), async, cancellationToken, branch, wapId)));
    }

    /// <summary>Closes the catalog: later calls throw <see cref="ObjectDisposedException"/>.</summary>
    public void Dispose() => _handle.Dispose();
}
