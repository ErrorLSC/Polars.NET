#pragma warning disable CS1573
using System.Text;
using System.Text.Json;
using Polars.NET.Core;
using Polars.NET.Core.Wrappers;
using Polars.NET.Core.Helpers;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Concurrency;

namespace Polars.CSharp;

/// <summary>
/// Databricks Unity Catalog Client
/// </summary>
/// <remarks>
/// Init Unity Catalog connection
/// </remarks>
public class UnityCatalog(string workspaceUrl, string bearerToken) : IDisposable
{
    internal CatalogHandle Handle { get; } = PolarsWrapper.InitUnityCatalog(workspaceUrl, bearerToken);
    private bool _isDisposed;

    /// <summary>
    /// Scans a table managed by Unity Catalog into a <see cref="LazyFrame"/>.
    /// This method performs a two-step resolution:
    /// 1. It fetches the physical storage location and dynamic credentials from Unity Catalog.
    /// 2. It initializes a Polars scan on the underlying Delta files using the resolved credentials.
    /// Credentials that expire are fetched again before they do, also when the frame is collected long after; once
    /// this catalog is disposed, the frame works until the credentials it holds expire.
    /// </summary>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table to scan.</param>
    /// <inheritdoc cref="LazyFrame.ScanDelta"/>
    /// <param name="rowIdColumn">Adds each row's row id (Int64) under this name: stable across updates, merges and
    /// optimize (Spark's <c>_metadata.row_id</c>). The table must have row tracking on (<c>delta.enableRowTracking</c>).</param>
    /// <param name="rowCommitVersionColumn">Adds the version that last changed each row (Int64) under this name
    /// (Spark's <c>_metadata.row_commit_version</c>). The table must have row tracking on.</param>
    /// <param name="variantAsJson">Reads variant columns (at any depth) as JSON text, as Spark's <c>to_json</c> renders them,
    /// instead of as stored (a struct of the <c>value</c> and <c>metadata</c> binaries). Timestamps in variants are rendered in UTC.
    /// A table with variant columns is read by Polars.NET's own Parquet reader (the engine cannot open its files yet), only the
    /// columns and leading rows a query uses.</param>
    /// <returns>A <see cref="LazyFrame"/> for lazy execution of the catalog table scan.</returns>
    /// <exception cref="ArgumentException">Thrown when both <paramref name="version"/> and <paramref name="asOf"/> are provided.</exception>
    public LazyFrame ScanCatalogTable(string catalogName, string schemaName, string tableName, long? version = null, DateTimeOffset? asOf = null,
        ulong? nRows = null, ParallelStrategy parallel = ParallelStrategy.Auto, bool lowMemory = false, bool useStatistics = true,
        bool rechunk = false, bool cache = true, string? rowIndexName = null, uint rowIndexOffset = 0, string? includePathColumn = null,
        IntoSchema? schema = null, CloudOptions? cloudOptions = null, string? rowIdColumn = null, string? rowCommitVersionColumn = null,
        bool variantAsJson = false) =>
        DualMode.Sync(ScanCatalogTableCore(catalogName, schemaName, tableName, version, asOf, nRows, parallel, lowMemory, useStatistics, rechunk,
            cache, rowIndexName, rowIndexOffset, includePathColumn, schema, cloudOptions, rowIdColumn, rowCommitVersionColumn, variantAsJson,
            async: false, default));

    /// <inheritdoc cref="ScanCatalogTable(string, string, string, long?, DateTimeOffset?, ulong?, ParallelStrategy, bool, bool, bool, bool, string?, uint, string?, IntoSchema?, CloudOptions?, string?, string?, bool)"/>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table to scan.</param>
    /// <param name="rowIdColumn">Adds each row's row id (Int64) under this name: stable across updates, merges and
    /// optimize (Spark's <c>_metadata.row_id</c>). The table must have row tracking on (<c>delta.enableRowTracking</c>).</param>
    /// <param name="rowCommitVersionColumn">Adds the version that last changed each row (Int64) under this name
    /// (Spark's <c>_metadata.row_commit_version</c>). The table must have row tracking on.</param>
    /// <param name="variantAsJson">Reads variant columns (at any depth) as JSON text, as Spark's <c>to_json</c> renders them,
    /// instead of as stored (a struct of the <c>value</c> and <c>metadata</c> binaries). Timestamps in variants are rendered in UTC.
    /// A table with variant columns is read by Polars.NET's own Parquet reader (the engine cannot open its files yet), only the
    /// columns and leading rows a query uses.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task<LazyFrame> ScanCatalogTableAsync(string catalogName, string schemaName, string tableName, long? version = null,
        DateTimeOffset? asOf = null, ulong? nRows = null, ParallelStrategy parallel = ParallelStrategy.Auto, bool lowMemory = false,
        bool useStatistics = true, bool rechunk = false, bool cache = true, string? rowIndexName = null, uint rowIndexOffset = 0,
        string? includePathColumn = null, IntoSchema? schema = null, CloudOptions? cloudOptions = null, string? rowIdColumn = null,
        string? rowCommitVersionColumn = null, bool variantAsJson = false, CancellationToken cancellationToken = default) =>
        ScanCatalogTableCore(catalogName, schemaName, tableName, version, asOf, nRows, parallel, lowMemory, useStatistics, rechunk, cache,
            rowIndexName, rowIndexOffset, includePathColumn, schema, cloudOptions, rowIdColumn, rowCommitVersionColumn, variantAsJson, async: true,
            cancellationToken).AsTask();

    internal async ValueTask<LazyFrame> ScanCatalogTableCore(string catalogName, string schemaName, string tableName, long? version,
        DateTimeOffset? asOf, ulong? nRows, ParallelStrategy parallel, bool lowMemory, bool useStatistics, bool rechunk, bool cache,
        string? rowIndexName, uint rowIndexOffset, string? includePathColumn, IntoSchema? schema, CloudOptions? cloudOptions, string? rowIdColumn,
        string? rowCommitVersionColumn, bool variantAsJson, bool async, CancellationToken cancellationToken)
    {
        if (version.HasValue && asOf.HasValue)
            throw new ArgumentException("Give a version or a time to read the table at, not both.");

        var schemaHandle = schema?.Consume().Handle;

        var (provider, retries, retryTimeoutMs, retryInitBackoffMs, retryMaxBackoffMs, cacheTtl, keys,
            values) = CloudOptions.ParseCloudOptions(cloudOptions);

        var h = await PolarsWrapper.ScanCatalogTableAsync(
            Handle,
            catalogName,
            schemaName,
            tableName,
            version,
            asOf,
            nRows,
            parallel.ToNative(),
            lowMemory,
            useStatistics,
            rechunk,
            cache,
            rowIndexName,
            rowIndexOffset,
            includePathColumn,
            schemaHandle,
            provider.ToNative(),
            retries,
            retryTimeoutMs,
            retryInitBackoffMs,
            retryMaxBackoffMs,
            cacheTtl,
            keys,
            values,
            rowIdColumn,
            rowCommitVersionColumn,
            variantAsJson,
            null,
            null,
            async,
            cancellationToken
        ).ConfigureAwait(false);

        return new LazyFrame(h);
    }
    /// <summary>
    /// Sink the LazyFrame to a Unity Catalog managed Delta Lake table with partition discovery. A table that does not
    /// exist is created as a managed, catalog-managed table with the rows as its version 0, as Spark's
    /// <c>CREATE TABLE AS SELECT</c> (see <see cref="CreateCatalogTable"/>), whatever the mode.
    /// </summary>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table to sink.</param>
    /// <param name="lf">The LazyFrame ready to be sinked.</param>
    /// <inheritdoc cref="LazyFrame.SinkDelta(string, IntoSelector?, DeltaSaveMode, bool, bool, bool, int, long, ParquetCompression, int, bool, uint, uint, int, bool, SyncOnClose, bool, CloudOptions?, IEnumerable{string}?)"/>
    public void SinkCatalogTable(string catalogName, string schemaName, string tableName, LazyFrame lf, IntoSelector? partitionBy = null,
        DeltaSaveMode mode = DeltaSaveMode.Append, bool canEvolve = false, bool includeKeys = true, bool keysPreGrouped = false,
        int maxRowsPerFile = 0, long approxBytesPerFile = 0, ParquetCompression compression = ParquetCompression.Snappy, int compressionLevel = -1,
        bool statistics = true, uint rowGroupSize = 0, uint dataPageSize = 0, int compatLevel = -1, bool maintainOrder = true,
        SyncOnClose syncOnClose = SyncOnClose.None, bool mkdir = false, CloudOptions? cloudOptions = null, IEnumerable<string>? clusterBy = null) =>
        DualMode.Sync(SinkCatalogTableCore(catalogName, schemaName, tableName, lf, partitionBy, mode, canEvolve, includeKeys, keysPreGrouped,
            maxRowsPerFile, approxBytesPerFile, compression, compressionLevel, statistics, rowGroupSize, dataPageSize, compatLevel, maintainOrder,
            syncOnClose, mkdir, cloudOptions, clusterBy, async: false, default));

    /// <inheritdoc cref="SinkCatalogTable(string, string, string, LazyFrame, IntoSelector?, DeltaSaveMode, bool, bool, bool, int, long, ParquetCompression, int, bool, uint, uint, int, bool, SyncOnClose, bool, CloudOptions?, IEnumerable{string})"/>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table to sink.</param>
    /// <param name="lf">The LazyFrame ready to be sinked.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task SinkCatalogTableAsync(string catalogName, string schemaName, string tableName, LazyFrame lf, IntoSelector? partitionBy = null,
        DeltaSaveMode mode = DeltaSaveMode.Append, bool canEvolve = false, bool includeKeys = true, bool keysPreGrouped = false,
        int maxRowsPerFile = 0, long approxBytesPerFile = 0, ParquetCompression compression = ParquetCompression.Snappy, int compressionLevel = -1,
        bool statistics = true, uint rowGroupSize = 0, uint dataPageSize = 0, int compatLevel = -1, bool maintainOrder = true,
        SyncOnClose syncOnClose = SyncOnClose.None, bool mkdir = false, CloudOptions? cloudOptions = null, IEnumerable<string>? clusterBy = null,
        CancellationToken cancellationToken = default) =>
        SinkCatalogTableCore(catalogName, schemaName, tableName, lf, partitionBy, mode, canEvolve, includeKeys, keysPreGrouped, maxRowsPerFile,
            approxBytesPerFile, compression, compressionLevel, statistics, rowGroupSize, dataPageSize, compatLevel, maintainOrder, syncOnClose,
            mkdir, cloudOptions, clusterBy, async: true, cancellationToken).AsTask();

    internal async ValueTask SinkCatalogTableCore(string catalogName, string schemaName, string tableName, LazyFrame lf, IntoSelector? partitionBy,
        DeltaSaveMode mode, bool canEvolve, bool includeKeys, bool keysPreGrouped, int maxRowsPerFile, long approxBytesPerFile,
        ParquetCompression compression, int compressionLevel, bool statistics, uint rowGroupSize, uint dataPageSize, int compatLevel,
        bool maintainOrder, SyncOnClose syncOnClose, bool mkdir, CloudOptions? cloudOptions, IEnumerable<string>? clusterBy, bool async,
        CancellationToken cancellationToken)
    {
        var (provider, retries, retryTimeoutMs, retryInitBackoffMs, retryMaxBackoffMs, cacheTtl, keys, values) =
            CloudOptions.ParseCloudOptions(cloudOptions);
        using var partitionByH = partitionBy?.Consume().CloneHandle();
        await PolarsWrapper.SinkCatalogTableAsync(
            Handle,
            catalogName,
            schemaName,
            tableName,
            lf.CloneHandle(),
            // --- Delta Options ---
            mode.ToNative(),
            canEvolve,
            // --- Partition Params ---
            partitionByH,
            includeKeys,
            keysPreGrouped,
            maxRowsPerFile > 0 ? (nuint)maxRowsPerFile : 0,
            approxBytesPerFile > 0 ? (ulong)approxBytesPerFile : 0,

            // --- Parquet Options ---
            compression.ToNative(),
            compressionLevel,
            statistics,
            rowGroupSize > 0 ? rowGroupSize : 0,
            dataPageSize > 0 ? dataPageSize : 0,
            compatLevel,

            // --- Unified Options ---
            maintainOrder,
            syncOnClose.ToNative(),
            mkdir,

            // --- Cloud Params ---
            provider.ToNative(),
            retries,
            retryTimeoutMs,
            retryInitBackoffMs,
            retryMaxBackoffMs,
            cacheTtl,
            keys,
            values,
            clusterBy?.ToArray(), async, cancellationToken
        ).ConfigureAwait(false);
    }
    /// <summary>
    /// Changes the liquid clustering columns of a catalog table (no columns: none); see <see cref="Delta.ClusterBy"/>.
    /// </summary>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="columns">The clustering columns, dotted for nested fields; at most four. Empty for none.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    public void ClusterCatalogTable(string catalogName, string schemaName, string tableName, IEnumerable<string> columns,
        CloudOptions? cloudOptions = null) =>
        DualMode.Sync(ClusterCatalogTableCore(catalogName, schemaName, tableName, columns, cloudOptions, async: false, default));

    /// <inheritdoc cref="ClusterCatalogTable(string, string, string, IEnumerable{string}, CloudOptions?)"/>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="columns">The clustering columns, dotted for nested fields; at most four. Empty for none.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task ClusterCatalogTableAsync(string catalogName, string schemaName, string tableName, IEnumerable<string> columns,
        CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        ClusterCatalogTableCore(catalogName, schemaName, tableName, columns, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask ClusterCatalogTableCore(string catalogName, string schemaName, string tableName, IEnumerable<string> columns,
        CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(columns);
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.CatalogClusterByAsync(Handle, catalogName, schemaName, tableName, [.. columns], keys, values, async,
            cancellationToken).ConfigureAwait(false);
    }
    /// <summary>Renames a column of a catalog table; see <see cref="Delta.RenameColumn"/>.</summary>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="column">The column, dotted for a nested field.</param>
    /// <param name="newName">The new name.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    public void RenameCatalogColumn(string catalogName, string schemaName, string tableName, string column, string newName,
        CloudOptions? cloudOptions = null) =>
        DualMode.Sync(RenameCatalogColumnCore(catalogName, schemaName, tableName, column, newName, cloudOptions, async: false, default));

    /// <inheritdoc cref="RenameCatalogColumn(string, string, string, string, string, CloudOptions?)"/>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="column">The column, dotted for a nested field.</param>
    /// <param name="newName">The new name.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task RenameCatalogColumnAsync(string catalogName, string schemaName, string tableName, string column, string newName,
        CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        RenameCatalogColumnCore(catalogName, schemaName, tableName, column, newName, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask RenameCatalogColumnCore(string catalogName, string schemaName, string tableName, string column, string newName,
        CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.CatalogRenameColumnAsync(Handle, catalogName, schemaName, tableName, column, newName, keys, values, async,
            cancellationToken).ConfigureAwait(false);
    }
    /// <summary>Drops columns of a catalog table; see <see cref="Delta.DropColumns"/>.</summary>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="columns">The columns, dotted for nested fields.</param>
    /// <param name="ifExists">Skip columns the table does not have.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    public void DropCatalogColumns(string catalogName, string schemaName, string tableName, IEnumerable<string> columns, bool ifExists = false,
        CloudOptions? cloudOptions = null) =>
        DualMode.Sync(DropCatalogColumnsCore(catalogName, schemaName, tableName, columns, ifExists, cloudOptions, async: false, default));

    /// <inheritdoc cref="DropCatalogColumns(string, string, string, IEnumerable{string}, bool, CloudOptions?)"/>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="columns">The columns, dotted for nested fields.</param>
    /// <param name="ifExists">Skip columns the table does not have.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task DropCatalogColumnsAsync(string catalogName, string schemaName, string tableName, IEnumerable<string> columns, bool ifExists = false,
        CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        DropCatalogColumnsCore(catalogName, schemaName, tableName, columns, ifExists, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask DropCatalogColumnsCore(string catalogName, string schemaName, string tableName, IEnumerable<string> columns,
        bool ifExists, CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(columns);
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.CatalogDropColumnsAsync(Handle, catalogName, schemaName, tableName, [.. columns], ifExists, keys, values, async,
            cancellationToken).ConfigureAwait(false);
    }
    /// <summary>Widens the type of a column of a catalog table; see <see cref="Delta.ChangeColumnType"/>.</summary>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="column">The column, dotted for a nested field.</param>
    /// <param name="type">The new type.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    public void ChangeCatalogColumnType(string catalogName, string schemaName, string tableName, string column, DataType type,
        CloudOptions? cloudOptions = null) =>
        DualMode.Sync(ChangeCatalogColumnTypeCore(catalogName, schemaName, tableName, column, type, cloudOptions, async: false, default));

    /// <inheritdoc cref="ChangeCatalogColumnType(string, string, string, string, DataType, CloudOptions?)"/>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="column">The column, dotted for a nested field.</param>
    /// <param name="type">The new type.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task ChangeCatalogColumnTypeAsync(string catalogName, string schemaName, string tableName, string column, DataType type,
        CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        ChangeCatalogColumnTypeCore(catalogName, schemaName, tableName, column, type, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask ChangeCatalogColumnTypeCore(string catalogName, string schemaName, string tableName, string column, DataType type,
        CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(type);
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.CatalogChangeColumnTypeAsync(Handle, catalogName, schemaName, tableName, column, type.Handle, keys, values, async,
            cancellationToken).ConfigureAwait(false);
    }
    /// <summary>Lets a column of a catalog table hold nulls; see <see cref="Delta.DropColumnNotNull"/>.</summary>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="column">The column, dotted for a nested field.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    public void DropCatalogColumnNotNull(string catalogName, string schemaName, string tableName, string column, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(DropCatalogColumnNotNullCore(catalogName, schemaName, tableName, column, cloudOptions, async: false, default));

    /// <inheritdoc cref="DropCatalogColumnNotNull(string, string, string, string, CloudOptions?)"/>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="column">The column, dotted for a nested field.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task DropCatalogColumnNotNullAsync(string catalogName, string schemaName, string tableName, string column,
        CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        DropCatalogColumnNotNullCore(catalogName, schemaName, tableName, column, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask DropCatalogColumnNotNullCore(string catalogName, string schemaName, string tableName, string column,
        CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.CatalogDropColumnNotNullAsync(Handle, catalogName, schemaName, tableName, column, keys, values, async,
            cancellationToken).ConfigureAwait(false);
    }
    /// <summary>Sets the comment of a column of a catalog table; see <see cref="Delta.SetColumnComment"/>.</summary>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="column">The column, dotted for a nested field.</param>
    /// <param name="comment">The comment.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    public void SetCatalogColumnComment(string catalogName, string schemaName, string tableName, string column, string comment,
        CloudOptions? cloudOptions = null) =>
        DualMode.Sync(SetCatalogColumnCommentCore(catalogName, schemaName, tableName, column, comment, cloudOptions, async: false, default));

    /// <inheritdoc cref="SetCatalogColumnComment(string, string, string, string, string, CloudOptions?)"/>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="column">The column, dotted for a nested field.</param>
    /// <param name="comment">The comment.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task SetCatalogColumnCommentAsync(string catalogName, string schemaName, string tableName, string column, string comment,
        CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        SetCatalogColumnCommentCore(catalogName, schemaName, tableName, column, comment, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask SetCatalogColumnCommentCore(string catalogName, string schemaName, string tableName, string column, string comment,
        CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(comment);
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.CatalogSetColumnCommentAsync(Handle, catalogName, schemaName, tableName, column, comment, keys, values, async,
            cancellationToken).ConfigureAwait(false);
    }
    /// <summary>Adds a CHECK constraint to a catalog table; see <see cref="Delta.AddConstraint"/>.</summary>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="name">The constraint's name.</param>
    /// <param name="expression">A Boolean Spark SQL expression over the table's columns.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    public void AddCatalogConstraint(string catalogName, string schemaName, string tableName, string name, string expression,
        CloudOptions? cloudOptions = null) =>
        DualMode.Sync(AddCatalogConstraintCore(catalogName, schemaName, tableName, name, expression, cloudOptions, async: false, default));

    /// <inheritdoc cref="AddCatalogConstraint(string, string, string, string, string, CloudOptions?)"/>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="name">The constraint's name.</param>
    /// <param name="expression">A Boolean Spark SQL expression over the table's columns.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task AddCatalogConstraintAsync(string catalogName, string schemaName, string tableName, string name, string expression,
        CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        AddCatalogConstraintCore(catalogName, schemaName, tableName, name, expression, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask AddCatalogConstraintCore(string catalogName, string schemaName, string tableName, string name, string expression,
        CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(name);
        ArgumentNullException.ThrowIfNull(expression);
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.CatalogAddConstraintAsync(Handle, catalogName, schemaName, tableName, name, expression, keys, values, async,
            cancellationToken).ConfigureAwait(false);
    }
    /// <summary>Drops a CHECK constraint of a catalog table; see <see cref="Delta.DropConstraint"/>.</summary>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="name">The constraint's name.</param>
    /// <param name="ifExists">Skip a constraint the table does not have instead of failing.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    public void DropCatalogConstraint(string catalogName, string schemaName, string tableName, string name, bool ifExists = false,
        CloudOptions? cloudOptions = null) =>
        DualMode.Sync(DropCatalogConstraintCore(catalogName, schemaName, tableName, name, ifExists, cloudOptions, async: false, default));

    /// <inheritdoc cref="DropCatalogConstraint(string, string, string, string, bool, CloudOptions?)"/>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="name">The constraint's name.</param>
    /// <param name="ifExists">Skip a constraint the table does not have instead of failing.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task DropCatalogConstraintAsync(string catalogName, string schemaName, string tableName, string name, bool ifExists = false,
        CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        DropCatalogConstraintCore(catalogName, schemaName, tableName, name, ifExists, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask DropCatalogConstraintCore(string catalogName, string schemaName, string tableName, string name, bool ifExists,
        CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(name);
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.CatalogDropConstraintAsync(Handle, catalogName, schemaName, tableName, name, ifExists, keys, values, async,
            cancellationToken).ConfigureAwait(false);
    }
    /// <summary>Sets the default of a column of a catalog table; see <see cref="Delta.SetColumnDefault"/>.</summary>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="column">A top-level column.</param>
    /// <param name="expression">A constant Spark SQL expression.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    public void SetCatalogColumnDefault(string catalogName, string schemaName, string tableName, string column, string expression,
        CloudOptions? cloudOptions = null) =>
        DualMode.Sync(SetCatalogColumnDefaultCore(catalogName, schemaName, tableName, column, expression, cloudOptions, async: false, default));

    /// <inheritdoc cref="SetCatalogColumnDefault(string, string, string, string, string, CloudOptions?)"/>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="column">A top-level column.</param>
    /// <param name="expression">A constant Spark SQL expression.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task SetCatalogColumnDefaultAsync(string catalogName, string schemaName, string tableName, string column, string expression,
        CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        SetCatalogColumnDefaultCore(catalogName, schemaName, tableName, column, expression, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask SetCatalogColumnDefaultCore(string catalogName, string schemaName, string tableName, string column, string expression,
        CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(expression);
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.CatalogSetColumnDefaultAsync(Handle, catalogName, schemaName, tableName, column, expression, keys, values, async,
            cancellationToken).ConfigureAwait(false);
    }
    /// <summary>Drops the default of a column of a catalog table; see <see cref="Delta.DropColumnDefault"/>.</summary>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="column">A top-level column.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    public void DropCatalogColumnDefault(string catalogName, string schemaName, string tableName, string column, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(DropCatalogColumnDefaultCore(catalogName, schemaName, tableName, column, cloudOptions, async: false, default));

    /// <inheritdoc cref="DropCatalogColumnDefault(string, string, string, string, CloudOptions?)"/>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="column">A top-level column.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task DropCatalogColumnDefaultAsync(string catalogName, string schemaName, string tableName, string column,
        CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        DropCatalogColumnDefaultCore(catalogName, schemaName, tableName, column, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask DropCatalogColumnDefaultCore(string catalogName, string schemaName, string tableName, string column,
        CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.CatalogDropColumnDefaultAsync(Handle, catalogName, schemaName, tableName, column, keys, values, async,
            cancellationToken).ConfigureAwait(false);
    }
    /// <summary>Adds columns to a catalog table; see <see cref="Delta.AddColumns"/>.</summary>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="columns">The columns to add.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    public void AddCatalogColumns(string catalogName, string schemaName, string tableName, IEnumerable<DeltaNewColumn> columns,
        CloudOptions? cloudOptions = null) =>
        DualMode.Sync(AddCatalogColumnsCore(catalogName, schemaName, tableName, columns, cloudOptions, async: false, default));

    /// <inheritdoc cref="AddCatalogColumns(string, string, string, IEnumerable{DeltaNewColumn}, CloudOptions?)"/>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="columns">The columns to add.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task AddCatalogColumnsAsync(string catalogName, string schemaName, string tableName, IEnumerable<DeltaNewColumn> columns,
        CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        AddCatalogColumnsCore(catalogName, schemaName, tableName, columns, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask AddCatalogColumnsCore(string catalogName, string schemaName, string tableName, IEnumerable<DeltaNewColumn> columns,
        CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(columns);
        DeltaNewColumn[] added = [.. columns];
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.CatalogAddColumnsAsync(
            Handle, catalogName, schemaName, tableName, [.. added.Select(c => c.Column)], [.. added.Select(c => c.Type.Handle)],
            [.. added.Select(c => c.Comment)], [.. added.Select(c => c.After)], [.. added.Select(c => c.First)], keys, values, async,
                cancellationToken).ConfigureAwait(false);
    }
    /// <summary>Removes table properties of a catalog table; see <see cref="Delta.UnsetTableProperties"/>.</summary>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="keys">The properties.</param>
    /// <param name="ifExists">Skip properties the table does not have instead of failing.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    public void UnsetCatalogTableProperties(string catalogName, string schemaName, string tableName, IEnumerable<string> keys, bool ifExists = false,
        CloudOptions? cloudOptions = null) =>
        DualMode.Sync(UnsetCatalogTablePropertiesCore(catalogName, schemaName, tableName, keys, ifExists, cloudOptions, async: false, default));

    /// <inheritdoc cref="UnsetCatalogTableProperties(string, string, string, IEnumerable{string}, bool, CloudOptions?)"/>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="keys">The properties.</param>
    /// <param name="ifExists">Skip properties the table does not have instead of failing.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task UnsetCatalogTablePropertiesAsync(string catalogName, string schemaName, string tableName, IEnumerable<string> keys,
        bool ifExists = false, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        UnsetCatalogTablePropertiesCore(catalogName, schemaName, tableName, keys, ifExists, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask UnsetCatalogTablePropertiesCore(string catalogName, string schemaName, string tableName, IEnumerable<string> keys,
        bool ifExists, CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(keys);
        var (_, _, _, _, _, _, cloudKeys, cloudValues) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.CatalogUnsetTablePropertiesAsync(Handle, catalogName, schemaName, tableName, [.. keys], ifExists, cloudKeys, cloudValues,
            async, cancellationToken).ConfigureAwait(false);
    }
    /// <summary>What Spark's <c>DESCRIBE DETAIL</c> tells about a catalog table; see <see cref="Delta.Detail"/>.</summary>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    public DeltaTableDetail CatalogTableDetail(string catalogName, string schemaName, string tableName, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(CatalogTableDetailCore(catalogName, schemaName, tableName, cloudOptions, async: false, default));

    /// <inheritdoc cref="CatalogTableDetail(string, string, string, CloudOptions?)"/>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task<DeltaTableDetail> CatalogTableDetailAsync(string catalogName, string schemaName, string tableName, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        CatalogTableDetailCore(catalogName, schemaName, tableName, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask<DeltaTableDetail> CatalogTableDetailCore(string catalogName, string schemaName, string tableName,
        CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        return DeltaTableDetail.Of(await PolarsWrapper.CatalogTableDetailAsync(Handle, catalogName, schemaName, tableName, keys, values, async,
            cancellationToken).ConfigureAwait(false));
    }
    /// <summary>Moves a column of a catalog table; see <see cref="Delta.MoveColumn"/>.</summary>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="column">The column, dotted for a nested field.</param>
    /// <param name="after">The column of the same struct to place it after (its name only); null to place it first.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    public void MoveCatalogColumn(string catalogName, string schemaName, string tableName, string column, string? after = null,
        CloudOptions? cloudOptions = null) =>
        DualMode.Sync(MoveCatalogColumnCore(catalogName, schemaName, tableName, column, after, cloudOptions, async: false, default));

    /// <inheritdoc cref="MoveCatalogColumn(string, string, string, string, string?, CloudOptions?)"/>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="column">The column, dotted for a nested field.</param>
    /// <param name="after">The column of the same struct to place it after (its name only); null to place it first.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task MoveCatalogColumnAsync(string catalogName, string schemaName, string tableName, string column, string? after = null,
        CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        MoveCatalogColumnCore(catalogName, schemaName, tableName, column, after, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask MoveCatalogColumnCore(string catalogName, string schemaName, string tableName, string column, string? after,
        CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.CatalogMoveColumnAsync(Handle, catalogName, schemaName, tableName, column, after, keys, values, async,
            cancellationToken).ConfigureAwait(false);
    }
    /// <summary>
    /// Creates a table in Unity Catalog. A managed table is created as Delta Spark creates one through the catalog's
    /// Delta API: the catalog stages it, version 0 is written at the location the catalog gives, then the catalog
    /// registers it. Such a table is catalog-managed (<c>catalogManaged</c>): it is read and written through the
    /// catalog (<see cref="ScanCatalogTable"/>, <see cref="SinkCatalogTable"/>, …), never by its path. It gets the
    /// protocol and properties the catalog requires and, unless <paramref name="properties"/> sets them otherwise,
    /// those it suggests (Unity Catalog suggests column mapping, row tracking and random file prefixes), as Spark.
    /// An external table is only registered at <paramref name="storageLocation"/>: create its Delta table there first
    /// (<see cref="Delta.CreateTable"/>).
    /// </summary>
    /// <param name="catalogName">The name of the catalog where the table will be created.</param>
    /// <param name="schemaName">The name of the schema (database) within the catalog.</param>
    /// <param name="tableName">The name of the table to be created.</param>
    /// <param name="IntoSchema">The columns of the table.</param>
    /// <param name="tableType">
    /// <see cref="CatalogTableType.Managed"/>: the catalog chooses the location and manages the table.
    /// <see cref="CatalogTableType.External"/>: the data stays at <paramref name="storageLocation"/>.
    /// </param>
    /// <param name="storageLocation">The location of an external table (e.g., s3://my-bucket/path/); null for a managed table.</param>
    /// <param name="partitionBy">Partition columns of a managed table; none when null.</param>
    /// <param name="clusterBy">Liquid clustering columns of a managed table (see <see cref="Delta.CreateTable"/>).</param>
    /// <param name="properties">Table properties of a managed table. A property the catalog requires cannot be set to
    /// another value.</param>
    /// <param name="identityColumns">Identity columns of a managed table.</param>
    /// <param name="generatedColumns">Generated columns of a managed table (see <see cref="Delta.CreateTable"/>).</param>
    /// <param name="columnDefaults">Column defaults of a managed table (see <see cref="Delta.CreateTable"/>).</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <remarks>Fails when the table exists, or when a declaration is not valid.</remarks>
    public void CreateCatalogTable(string catalogName, string schemaName, string tableName, IntoSchema IntoSchema,
        CatalogTableType tableType = CatalogTableType.Managed, string? storageLocation = null, string[]? partitionBy = null,
        IEnumerable<string>? clusterBy = null, Dictionary<string, string>? properties = null,
        IEnumerable<DeltaIdentityColumn>? identityColumns = null, IEnumerable<DeltaGeneratedColumn>? generatedColumns = null,
        IEnumerable<DeltaColumnDefault>? columnDefaults = null, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(CreateCatalogTableCore(catalogName, schemaName, tableName, IntoSchema, tableType, storageLocation, partitionBy, clusterBy,
            properties, identityColumns, generatedColumns, columnDefaults, cloudOptions, async: false, default));

    /// <inheritdoc cref="CreateCatalogTable(string, string, string, IntoSchema, CatalogTableType, string?, string[], IEnumerable{string}, Dictionary{string, string}, IEnumerable{DeltaIdentityColumn}, IEnumerable{DeltaGeneratedColumn}, IEnumerable{DeltaColumnDefault}, CloudOptions?)"/>
    /// <param name="catalogName">The name of the catalog where the table will be created.</param>
    /// <param name="schemaName">The name of the schema (database) within the catalog.</param>
    /// <param name="tableName">The name of the table to be created.</param>
    /// <param name="IntoSchema">The columns of the table.</param>
    /// <param name="tableType">
    /// <see cref="CatalogTableType.Managed"/>: the catalog chooses the location and manages the table.
    /// <see cref="CatalogTableType.External"/>: the data stays at <paramref name="storageLocation"/>.
    /// </param>
    /// <param name="storageLocation">The location of an external table (e.g., s3://my-bucket/path/); null for a managed table.</param>
    /// <param name="partitionBy">Partition columns of a managed table; none when null.</param>
    /// <param name="clusterBy">Liquid clustering columns of a managed table (see <see cref="Delta.CreateTable"/>).</param>
    /// <param name="properties">Table properties of a managed table. A property the catalog requires cannot be set to
    /// another value.</param>
    /// <param name="identityColumns">Identity columns of a managed table.</param>
    /// <param name="generatedColumns">Generated columns of a managed table (see <see cref="Delta.CreateTable"/>).</param>
    /// <param name="columnDefaults">Column defaults of a managed table (see <see cref="Delta.CreateTable"/>).</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task CreateCatalogTableAsync(string catalogName, string schemaName, string tableName, IntoSchema IntoSchema,
        CatalogTableType tableType = CatalogTableType.Managed, string? storageLocation = null, string[]? partitionBy = null,
        IEnumerable<string>? clusterBy = null, Dictionary<string, string>? properties = null,
        IEnumerable<DeltaIdentityColumn>? identityColumns = null, IEnumerable<DeltaGeneratedColumn>? generatedColumns = null,
        IEnumerable<DeltaColumnDefault>? columnDefaults = null, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        CreateCatalogTableCore(catalogName, schemaName, tableName, IntoSchema, tableType, storageLocation, partitionBy, clusterBy, properties,
            identityColumns, generatedColumns, columnDefaults, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask CreateCatalogTableCore(string catalogName, string schemaName, string tableName, IntoSchema IntoSchema,
        CatalogTableType tableType, string? storageLocation, string[]? partitionBy, IEnumerable<string>? clusterBy, Dictionary<string,
        string>? properties, IEnumerable<DeltaIdentityColumn>? identityColumns, IEnumerable<DeltaGeneratedColumn>? generatedColumns,
        IEnumerable<DeltaColumnDefault>? columnDefaults, CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        DeltaIdentityColumn[] identity = identityColumns?.ToArray() ?? [];
        DeltaGeneratedColumn[] generated = generatedColumns?.ToArray() ?? [];
        DeltaColumnDefault[] defaults = columnDefaults?.ToArray() ?? [];
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        // The schema is borrowed: only one made from a dictionary, names etc. is disposed afterwards.
        try
        {
            await PolarsWrapper.CreateCatalogTableAsync(
                Handle,
                catalogName,
                schemaName,
                tableName,
                IntoSchema.Consume().Handle,
                tableType.ToNative(),
                storageLocation,
                partitionBy,
                clusterBy?.ToArray(),
                properties?.Keys.ToArray(),
                properties?.Values.ToArray(),
                [.. identity.Select(c => c.Column)],
                [.. identity.Select(c => c.Start)],
                [.. identity.Select(c => c.Step)],
                [.. identity.Select(c => c.GeneratedAlways)],
                keys,
                values,
                [.. generated.Select(c => c.Column)],
                [.. generated.Select(c => c.Expression)],
                [.. defaults.Select(c => c.Column)],
                [.. defaults.Select(c => c.Expression)], async, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            IntoSchema.DisposeTempSchema();
        }
    }

    /// <summary>
    /// Replaces a managed table's definition, as Delta Spark's <c>REPLACE TABLE</c> through Unity Catalog (with
    /// <paramref name="orCreate"/>, <c>CREATE OR REPLACE TABLE</c>): one commit, ratified by the catalog, with the new
    /// schema, partitioning, clustering, properties and declarations (as <see cref="CreateCatalogTable"/> takes them),
    /// removing every row. As in Spark, the table keeps its id, its history (time travel reads the old definition),
    /// its protocol and every <c>delta.*</c> property, the given ones over them (other properties are dropped); under
    /// column mapping, a column whose name and type stay keeps its column id. The catalog gets the new columns.
    /// </summary>
    /// <param name="catalogName">The name of the catalog.</param>
    /// <param name="schemaName">The name of the schema.</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="schema">The columns of the table.</param>
    /// <param name="partitionBy">Partition columns; none when null.</param>
    /// <param name="clusterBy">Liquid clustering columns (see <see cref="Delta.CreateTable"/>).</param>
    /// <param name="properties">Table properties. A property the catalog requires cannot be set to another value.</param>
    /// <param name="identityColumns">Identity columns.</param>
    /// <param name="generatedColumns">Generated columns (see <see cref="Delta.CreateTable"/>).</param>
    /// <param name="columnDefaults">Column defaults (see <see cref="Delta.CreateTable"/>).</param>
    /// <param name="orCreate">Create the table (managed) when the catalog has none; otherwise that is refused.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <remarks>Only a managed, catalog-managed table can be replaced, as in Spark: an external one is refused. Also
    /// refused: a CHECK constraint the table keeps that the new schema cannot hold (drop it first with
    /// <see cref="DropCatalogConstraint"/>), and, on a table with the change data feed on, column mapping and rows, a
    /// new schema that drops or renames a column.</remarks>
    public void ReplaceCatalogTable(string catalogName, string schemaName, string tableName, IntoSchema schema, string[]? partitionBy = null,
        IEnumerable<string>? clusterBy = null, Dictionary<string, string>? properties = null,
        IEnumerable<DeltaIdentityColumn>? identityColumns = null, IEnumerable<DeltaGeneratedColumn>? generatedColumns = null,
        IEnumerable<DeltaColumnDefault>? columnDefaults = null, bool orCreate = false, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(ReplaceCatalogTableCore(catalogName, schemaName, tableName, schema, partitionBy, clusterBy, properties, identityColumns,
            generatedColumns, columnDefaults, orCreate, cloudOptions, async: false, default));

    /// <inheritdoc cref="ReplaceCatalogTable(string, string, string, IntoSchema, string[], IEnumerable{string}, Dictionary{string, string}, IEnumerable{DeltaIdentityColumn}, IEnumerable{DeltaGeneratedColumn}, IEnumerable{DeltaColumnDefault}, bool, CloudOptions?)"/>
    /// <param name="catalogName">The name of the catalog.</param>
    /// <param name="schemaName">The name of the schema.</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="schema">The columns of the table.</param>
    /// <param name="partitionBy">Partition columns; none when null.</param>
    /// <param name="clusterBy">Liquid clustering columns (see <see cref="Delta.CreateTable"/>).</param>
    /// <param name="properties">Table properties. A property the catalog requires cannot be set to another value.</param>
    /// <param name="identityColumns">Identity columns.</param>
    /// <param name="generatedColumns">Generated columns (see <see cref="Delta.CreateTable"/>).</param>
    /// <param name="columnDefaults">Column defaults (see <see cref="Delta.CreateTable"/>).</param>
    /// <param name="orCreate">Create the table (managed) when the catalog has none; otherwise that is refused.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task ReplaceCatalogTableAsync(string catalogName, string schemaName, string tableName, IntoSchema schema, string[]? partitionBy = null,
        IEnumerable<string>? clusterBy = null, Dictionary<string, string>? properties = null,
        IEnumerable<DeltaIdentityColumn>? identityColumns = null, IEnumerable<DeltaGeneratedColumn>? generatedColumns = null,
        IEnumerable<DeltaColumnDefault>? columnDefaults = null, bool orCreate = false, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        ReplaceCatalogTableCore(catalogName, schemaName, tableName, schema, partitionBy, clusterBy, properties, identityColumns, generatedColumns,
            columnDefaults, orCreate, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask ReplaceCatalogTableCore(string catalogName, string schemaName, string tableName, IntoSchema schema,
        string[]? partitionBy, IEnumerable<string>? clusterBy, Dictionary<string, string>? properties,
        IEnumerable<DeltaIdentityColumn>? identityColumns, IEnumerable<DeltaGeneratedColumn>? generatedColumns,
        IEnumerable<DeltaColumnDefault>? columnDefaults, bool orCreate, CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(schema);
        DeltaIdentityColumn[] identity = identityColumns?.ToArray() ?? [];
        DeltaGeneratedColumn[] generated = generatedColumns?.ToArray() ?? [];
        DeltaColumnDefault[] defaults = columnDefaults?.ToArray() ?? [];
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        // The schema is borrowed: only one made from a dictionary, names etc. is disposed afterwards.
        try
        {
            await PolarsWrapper.ReplaceCatalogTableAsync(
                Handle,
                catalogName,
                schemaName,
                tableName,
                schema.Consume().Handle,
                partitionBy,
                clusterBy?.ToArray(),
                properties?.Keys.ToArray(),
                properties?.Values.ToArray(),
                [.. identity.Select(c => c.Column)],
                [.. identity.Select(c => c.Start)],
                [.. identity.Select(c => c.Step)],
                [.. identity.Select(c => c.GeneratedAlways)],
                [.. generated.Select(c => c.Column)],
                [.. generated.Select(c => c.Expression)],
                [.. defaults.Select(c => c.Column)],
                [.. defaults.Select(c => c.Expression)],
                orCreate,
                keys,
                values, async, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            schema.DisposeTempSchema();
        }
    }

    /// <summary>
    /// Deletes (drops) a table from the Unity Catalog.
    /// For Managed tables, this typically removes both the metadata and the underlying physical data.
    /// For External tables, only the metadata registration is removed, leaving the physical data intact in your cloud storage.
    /// </summary>
    /// <param name="catalogName">The name of the catalog containing the table.</param>
    /// <param name="schemaName">The name of the schema (database) containing the table.</param>
    /// <param name="tableName">The name of the table to be deleted.</param>
    public void DeleteCatalogTable(string catalogName, string schemaName, string tableName) =>
        DualMode.Sync(DeleteCatalogTableCore(catalogName, schemaName, tableName, async: false, default));

    /// <inheritdoc cref="DeleteCatalogTable(string, string, string)"/>
    /// <param name="catalogName">The name of the catalog containing the table.</param>
    /// <param name="schemaName">The name of the schema (database) containing the table.</param>
    /// <param name="tableName">The name of the table to be deleted.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task DeleteCatalogTableAsync(string catalogName, string schemaName, string tableName, CancellationToken cancellationToken = default) =>
        DeleteCatalogTableCore(catalogName, schemaName, tableName, async: true, cancellationToken).AsTask();

    internal async ValueTask DeleteCatalogTableCore(string catalogName, string schemaName, string tableName, bool async,
        CancellationToken cancellationToken) =>
        await PolarsWrapper.DeleteCatalogTableAsync(
            Handle,
            catalogName,
            schemaName,
            tableName, async, cancellationToken).ConfigureAwait(false);
    /// <summary>
    /// Updates the columns of the rows of a Unity Catalog table that match a predicate, as SQL
    /// <c>UPDATE table SET col = expr WHERE predicate</c>; see <see cref="Delta.Update"/>. Catalog-managed tables are
    /// committed through the catalog.
    /// </summary>
    /// <param name="catalogName">The name of the catalog containing the table.</param>
    /// <param name="schemaName">The name of the schema (database) containing the table.</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="predicate">Filter expression to identify rows to update; null updates every row.</param>
    /// <param name="set">Column names mapped to the expressions of their new values.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <example>
    /// <code>
    /// uc.UpdateCatalogRecords("main", "sales", "orders", Col("Id") == 3, new Dictionary&lt;string, Expr&gt; { ["Price"] = Col("Price") * 2 });
    /// </code>
    /// </example>
    public void UpdateCatalogRecords(string catalogName, string schemaName, string tableName, Expr? predicate, IReadOnlyDictionary<string, Expr> set,
        CloudOptions? cloudOptions = null) =>
        DualMode.Sync(UpdateCatalogRecordsCore(catalogName, schemaName, tableName, predicate, set, cloudOptions, async: false, default));

    /// <inheritdoc cref="UpdateCatalogRecords(string, string, string, Expr?, IReadOnlyDictionary{string, Expr}, CloudOptions?)"/>
    /// <param name="catalogName">The name of the catalog containing the table.</param>
    /// <param name="schemaName">The name of the schema (database) containing the table.</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="predicate">Filter expression to identify rows to update; null updates every row.</param>
    /// <param name="set">Column names mapped to the expressions of their new values.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task UpdateCatalogRecordsAsync(string catalogName, string schemaName, string tableName, Expr? predicate, IReadOnlyDictionary<string,
        Expr> set, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        UpdateCatalogRecordsCore(catalogName, schemaName, tableName, predicate, set, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask UpdateCatalogRecordsCore(string catalogName, string schemaName, string tableName, Expr? predicate,
        IReadOnlyDictionary<string, Expr> set, CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(set);
        if (set.Count == 0) throw new ArgumentException("An update sets at least one column.", nameof(set));
        var (provider, retries, retryTimeoutMs, retryInitBackoffMs, retryMaxBackoffMs, cacheTtl, keys, values) =
            CloudOptions.ParseCloudOptions(cloudOptions);
        // The native call consumes the handles it is given.
        await PolarsWrapper.UpdateCatalogRecordsAsync(
            Handle, catalogName, schemaName, tableName,
            predicate?.CloneHandle(),
            [.. set.Keys],
            [.. set.Values.Select(v => v.CloneHandle())],
            provider.ToNative(), retries, retryTimeoutMs, retryInitBackoffMs, retryMaxBackoffMs, cacheTtl, keys, values, async,
                cancellationToken).ConfigureAwait(false);
    }
    /// <summary>
    /// Deletes records from a Unity Catalog table that match the specified predicate.
    /// This operation is ACID-compliant and leverages the underlying Delta Lake protocol.
    /// If Deletion Vectors (DVs) are enabled on the table, it performs a metadata-only delete;
    /// otherwise, it performs a physical rewrite of the affected data files.
    /// </summary>
    /// <param name="catalogName">The name of the catalog containing the table.</param>
    /// <param name="schemaName">The name of the schema (database) containing the table.</param>
    /// <param name="tableName">The name of the table from which records will be removed.</param>
    /// <param name="predicate">A boolean <see cref="Expr"/> defining the condition for rows to be deleted.</param>
    /// <param name="cloudOptions">Cloud-specific configurations including storage credentials and retry policies for concurrent conflicts.</param>
    public void DeleteCatalogRecords(string catalogName, string schemaName, string tableName, Expr predicate, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(DeleteCatalogRecordsCore(catalogName, schemaName, tableName, predicate, cloudOptions, async: false, default));

    /// <inheritdoc cref="DeleteCatalogRecords(string, string, string, Expr, CloudOptions?)"/>
    /// <param name="catalogName">The name of the catalog containing the table.</param>
    /// <param name="schemaName">The name of the schema (database) containing the table.</param>
    /// <param name="tableName">The name of the table from which records will be removed.</param>
    /// <param name="predicate">A boolean <see cref="Expr"/> defining the condition for rows to be deleted.</param>
    /// <param name="cloudOptions">Cloud-specific configurations including storage credentials and retry policies for concurrent conflicts.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task DeleteCatalogRecordsAsync(string catalogName, string schemaName, string tableName, Expr predicate, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        DeleteCatalogRecordsCore(catalogName, schemaName, tableName, predicate, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask DeleteCatalogRecordsCore(string catalogName, string schemaName, string tableName, Expr predicate,
        CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        var (provider, retries, retryTimeoutMs, retryInitBackoffMs, retryMaxBackoffMs, cacheTtl, keys,
            values) = CloudOptions.ParseCloudOptions(cloudOptions);

        using var clonedPredicate = predicate.CloneHandle();

        await PolarsWrapper.DeleteCatalogRecordsAsync(
            Handle,
            catalogName,
            schemaName,
            tableName,
            clonedPredicate,
            provider.ToNative(),
            retries,
            retryTimeoutMs,
            retryInitBackoffMs,
            retryMaxBackoffMs,
            cacheTtl,
            keys,
            values, async, cancellationToken
        ).ConfigureAwait(false);
    }
    /// <summary>
    /// Initializes a MERGE (Upsert) operation against a Unity Catalog table using a <see cref="LazyFrame"/> as the data source.
    /// This method provides an ACID-compliant way to perform atomic updates, inserts, or deletes by joining the source data with the target table.
    /// </summary>
    /// <remarks>
    /// This is a builder pattern. No data is modified until <c>.Execute()</c> is called on the resulting <see cref="DeltaMergeBuilder"/>.
    /// The operation performs a join between the source and target based on the <paramref name="mergeKeys"/>.
    /// </remarks>
    /// <param name="catalogName">The Unity Catalog name (e.g., "main").</param>
    /// <param name="schemaName">The schema/database name within the catalog.</param>
    /// <param name="tableName">The target Delta table name registered in the catalog.</param>
    /// <param name="sourceData">A <see cref="LazyFrame"/> containing the data to be merged into the target table.</param>
    /// <param name="mergeKeys">An array of column names used as join keys to match source rows with target rows.</param>
    /// <param name="canEvolve">Whether the merge evolves the table's schema as Spark's <c>MERGE WITH SCHEMA EVOLUTION</c>: the source's columns a clause takes (every one for a clause of whole rows, an update or insert without assignments; else those a matched update's or an insert's assignments name) are added where the table lacks them, their struct fields merged, and assigned structs may lack fields (written null). Default is false: source columns the table lacks are passed over.</param>
    /// <param name="cloudOptions">Cloud-specific configurations (S3/Azure/GCS) including dynamic credentials resolved via Unity Catalog.</param>
    /// <returns>A <see cref="DeltaMergeBuilder"/> used to configure "WhenMatched" and "WhenNotMatched" clauses.</returns>
    public DeltaMergeBuilder MergeCatalogRecords(
        string catalogName,
        string schemaName,
        string tableName,
        LazyFrame sourceData,
        string[] mergeKeys,
        bool canEvolve = false,
        CloudOptions? cloudOptions = null)
    {
        return new DeltaMergeBuilder(
            sourceData,
            this,
            catalogName,
            schemaName,
            tableName,
            mergeKeys,
            canEvolve,
            cloudOptions
        );
    }
    /// <summary>
    /// Initializes a MERGE (Upsert) operation against a Unity Catalog table using an in-memory <see cref="DataFrame"/>.
    /// The <paramref name="sourceData"/> is automatically converted to a <see cref="LazyFrame"/> to leverage Polars' query optimization.
    /// </summary>
    /// <remarks>
    /// This is a builder pattern. No data is modified until <c>.Execute()</c> is called on the resulting <see cref="DeltaMergeBuilder"/>.
    /// </remarks>
    /// <param name="catalogName">The Unity Catalog name (e.g., "main").</param>
    /// <param name="schemaName">The schema/database name within the catalog.</param>
    /// <param name="tableName">The target Delta table name registered in the catalog.</param>
    /// <param name="sourceData">A <see cref="DataFrame"/> containing the data to be merged.</param>
    /// <param name="mergeKeys">An array of column names used as join keys to match source rows with target rows.</param>
    /// <param name="canEvolve">Whether the merge evolves the table's schema as Spark's <c>MERGE WITH SCHEMA EVOLUTION</c>: the source's columns a clause takes (every one for a clause of whole rows, an update or insert without assignments; else those a matched update's or an insert's assignments name) are added where the table lacks them, their struct fields merged, and assigned structs may lack fields (written null). Default is false: source columns the table lacks are passed over.</param>
    /// <param name="cloudOptions">Cloud-specific configurations and credentials.</param>
    /// <returns>A <see cref="DeltaMergeBuilder"/> used to configure "WhenMatched" and "WhenNotMatched" clauses.</returns>
    public DeltaMergeBuilder MergeCatalogRecords(
        string catalogName,
        string schemaName,
        string tableName,
        DataFrame sourceData,
        string[] mergeKeys,
        bool canEvolve = false,
        CloudOptions? cloudOptions = null)
    {
        return new DeltaMergeBuilder(
            sourceData.Lazy(),
            this,
            catalogName,
            schemaName,
            tableName,
            mergeKeys,
            canEvolve,
            cloudOptions
        );
    }
    /// <summary>
    /// Optimizes the storage layout of a Unity Catalog Delta table by compacting small files and optionally applying Z-Order clustering.
    /// This operation significantly improves read performance by reducing file-open overhead and enabling efficient data skipping.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Compaction:</b> Groups small Parquet files into larger ones based on the <paramref name="targetSizeMb"/>.
    /// </para>
    /// <para>
    /// <b>Z-Ordering:</b> If <paramref name="zOrderColumns"/> are provided, the data is rearranged into multidimensional clusters.
    /// This co-locates related information, allowing the engine to skip entire files during queries that filter on these columns.
    /// </para>
    /// <para>
    /// <b>Deletion Vector (DV) Materialization:</b> If the table uses DVs, this operation physically removes any soft-deleted rows
    /// tracked by the vectors. The newly written files will be "clean," and their associated deletion vectors will be removed.
    /// </para>
    /// </remarks>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table to optimize.</param>
    /// <param name="targetSizeMb">The target size for the compacted Parquet files in Megabytes. Default is 128 MB.</param>
    /// <param name="partitionFilters">
    /// Optional filters to limit the optimization to specific partitions (e.g., <c>{"date": "2024-01-01"}</c>).
    /// If null, the entire table is processed.
    /// </param>
    /// <param name="zOrderColumns">An optional collection of column names to use for Z-Order clustering.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, including storage credentials and retry logic for concurrent commits.</param>
    /// <param name="full">On a table with liquid clustering, also recluster the data clustered by earlier clustering columns (see <see cref="Delta.Optimize"/>).</param>
    /// <returns>The total number of files that were successfully compacted/optimized during the operation.</returns>
    /// <exception cref="ArgumentException">Thrown when <paramref name="targetSizeMb"/> is less than or equal to 0.</exception>
    public long OptimizeCatalogTable(string catalogName, string schemaName, string tableName, long targetSizeMb = 128, Dictionary<string,
        string>? partitionFilters = null, IEnumerable<string>? zOrderColumns = null, CloudOptions? cloudOptions = null, bool full = false) =>
        DualMode.Sync(OptimizeCatalogTableCore(catalogName, schemaName, tableName, targetSizeMb, partitionFilters, zOrderColumns, cloudOptions, full,
            async: false, default));

    /// <inheritdoc cref="OptimizeCatalogTable(string, string, string, long, Dictionary{string, string}, IEnumerable{string}, CloudOptions?, bool)"/>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table to optimize.</param>
    /// <param name="targetSizeMb">The target size for the compacted Parquet files in Megabytes. Default is 128 MB.</param>
    /// <param name="partitionFilters">
    /// Optional filters to limit the optimization to specific partitions (e.g., <c>{"date": "2024-01-01"}</c>).
    /// If null, the entire table is processed.
    /// </param>
    /// <param name="zOrderColumns">An optional collection of column names to use for Z-Order clustering.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, including storage credentials and retry logic for concurrent commits.</param>
    /// <param name="full">On a table with liquid clustering, also recluster the data clustered by earlier clustering columns (see <see cref="Delta.Optimize"/>).</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task<long> OptimizeCatalogTableAsync(string catalogName, string schemaName, string tableName, long targetSizeMb = 128, Dictionary<string,
        string>? partitionFilters = null, IEnumerable<string>? zOrderColumns = null, CloudOptions? cloudOptions = null, bool full = false,
        CancellationToken cancellationToken = default) =>
        OptimizeCatalogTableCore(catalogName, schemaName, tableName, targetSizeMb, partitionFilters, zOrderColumns, cloudOptions, full, async: true,
            cancellationToken).AsTask();

    internal async ValueTask<long> OptimizeCatalogTableCore(string catalogName, string schemaName, string tableName, long targetSizeMb,
        Dictionary<string, string>? partitionFilters, IEnumerable<string>? zOrderColumns, CloudOptions? cloudOptions, bool full, bool async,
        CancellationToken cancellationToken)
    {
        if (targetSizeMb <= 0)
            throw new ArgumentException("Target size must be greater than 0 MB.", nameof(targetSizeMb));

        // Serialize partition filters to JSON string for the Rust backend
        string? filterJson = null;
        if (partitionFilters?.Count > 0)
        {
            filterJson = JsonDictionaryWriter.SerializeDictionary(partitionFilters);
        }

        // Convert Z-Order columns to array (Rust FFI expects string[] or null)
        string[]? zOrderColsArr = zOrderColumns?.ToArray();
        if (zOrderColsArr?.Length == 0)
        {
            zOrderColsArr = null;
        }

        var (provider, retries, timeout, initBackoff, maxBackoff, cacheTtl, keys, values) =
            CloudOptions.ParseCloudOptions(cloudOptions);

        ulong result = await PolarsWrapper.CatalogOptimizeAsync(
            Handle,
            catalogName,
            schemaName,
            tableName,
            targetSizeMb,
            filterJson,
            zOrderColsArr,
            provider.ToNative(),
            retries,
            timeout,
            initBackoff,
            maxBackoff,
            cacheTtl,
            keys,
            values,
            full, async, cancellationToken
        ).ConfigureAwait(false);

        return (long)result;
    }
    /// <summary>
    /// Physically deletes data files that are no longer referenced by the Delta table and are older than the specified retention threshold.
    /// This operation helps reduce storage costs and ensures compliance by removing historical data that is no longer needed.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Warning:</b> This is a destructive operation. Once files are vacuumed, you can no longer "Time Travel" to versions
    /// that relied on those files.
    /// </para>
    /// <para>
    /// <b>Retention Period:</b> By default, Delta Lake prevents deleting files younger than 168 hours (7 days) to protect
    /// active readers and concurrent transactions.
    /// </para>
    /// </remarks>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table to vacuum.</param>
    /// <param name="retentionHours">
    /// The number of hours to retain historical files. Files modified within this window will not be deleted.
    /// If null, the table's default retention setting is used.
    /// </param>
    /// <param name="enforceRetention">
    /// If true, the operation will fail if <paramref name="retentionHours"/> is less than the table's minimum retention
    /// (usually 168h). Set to false only for emergency cleanup, at the risk of corrupting active readers.
    /// </param>
    /// <param name="dryRun">If true, the method returns the number of files that *would* be deleted without actually removing them.</param>
    /// <param name="vacuumModeFull">
    /// True (the default, as in Spark): lists the whole table and removes every file past the retention it no longer
    /// references. False (Spark's <c>VACUUM LITE</c>): only the files the log removed, read from the commits since the
    /// last vacuum; refused when the log no longer holds them (run a full vacuum once).
    /// </param>
    /// <param name="cloudOptions">Cloud-specific configurations and credentials resolved via Unity Catalog.</param>
    /// <returns>The total number of physical files deleted from storage (or identified for deletion if <paramref name="dryRun"/> is true).</returns>
    /// <exception cref="ArgumentException">Thrown when <paramref name="retentionHours"/> is a negative value.</exception>
    public long DeltaVacuum(string catalogName, string schemaName, string tableName, int? retentionHours = null, bool enforceRetention = true,
        bool dryRun = false, bool vacuumModeFull = true, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(DeltaVacuumCore(catalogName, schemaName, tableName, retentionHours, enforceRetention, dryRun, vacuumModeFull, cloudOptions,
            async: false, default));

    /// <inheritdoc cref="DeltaVacuum(string, string, string, int?, bool, bool, bool, CloudOptions?)"/>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table to vacuum.</param>
    /// <param name="retentionHours">
    /// The number of hours to retain historical files. Files modified within this window will not be deleted.
    /// If null, the table's default retention setting is used.
    /// </param>
    /// <param name="enforceRetention">
    /// If true, the operation will fail if <paramref name="retentionHours"/> is less than the table's minimum retention
    /// (usually 168h). Set to false only for emergency cleanup, at the risk of corrupting active readers.
    /// </param>
    /// <param name="dryRun">If true, the method returns the number of files that *would* be deleted without actually removing them.</param>
    /// <param name="vacuumModeFull">
    /// True (the default, as in Spark): lists the whole table and removes every file past the retention it no longer
    /// references. False (Spark's <c>VACUUM LITE</c>): only the files the log removed, read from the commits since the
    /// last vacuum; refused when the log no longer holds them (run a full vacuum once).
    /// </param>
    /// <param name="cloudOptions">Cloud-specific configurations and credentials resolved via Unity Catalog.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task<long> DeltaVacuumAsync(string catalogName, string schemaName, string tableName, int? retentionHours = null,
        bool enforceRetention = true, bool dryRun = false, bool vacuumModeFull = true, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        DeltaVacuumCore(catalogName, schemaName, tableName, retentionHours, enforceRetention, dryRun, vacuumModeFull, cloudOptions, async: true,
            cancellationToken).AsTask();

    internal async ValueTask<long> DeltaVacuumCore(string catalogName, string schemaName, string tableName, int? retentionHours,
        bool enforceRetention, bool dryRun, bool vacuumModeFull, CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        int retentionArg = retentionHours ?? -1;
        if (retentionHours < 0)
            throw new ArgumentException("Retention hours cannot be negative.", nameof(retentionHours));
        return await PolarsWrapper.CatalogVacuumAsync(
            Handle,
            catalogName,
            schemaName,
            tableName,
            retentionArg,
            enforceRetention,
            dryRun,
            vacuumModeFull,
            keys,
            values, async, cancellationToken
        ).ConfigureAwait(false);
    }
    /// <summary>
    /// Restores a Unity Catalog Delta table to a previous state based on a version number or a timestamp.
    /// This operation is atomic and ACID-compliant.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>How it works:</b> Instead of physically deleting newer data, Restore creates a new commit in the transaction log
    /// that reverts the table's metadata and file references to the target state.
    /// </para>
    /// <para>
    /// <b>Safety:</b> This operation will fail if any required data files have been physically removed (e.g., by a <c>Vacuum</c> operation)
    /// unless <paramref name="ignoreMissingFiles"/> is set to true.
    /// </para>
    /// </remarks>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table to restore.</param>
    /// <param name="version">
    /// The specific Delta table version to restore to.
    /// Mutually exclusive with <paramref name="asOf"/>.
    /// </param>
    /// <param name="asOf">
    /// Restore the table to the latest version committed at or before this time.
    /// Mutually exclusive with <paramref name="version"/>.
    /// </param>
    /// <param name="ignoreMissingFiles">
    /// If true, allows the restore to proceed even if some underlying data files are missing from storage.
    /// Use with caution as this may result in a partial restoration.
    /// </param>
    /// <param name="protocolDowngradeAllowed">
    /// If true, allows the table to be restored to a version that requires a lower protocol reader/writer version
    /// than the current one.
    /// </param>
    /// <param name="cloudOptions">Cloud-specific configurations and credentials resolved via Unity Catalog.</param>
    /// <returns>The new version number of the table after the restore operation is committed (the current one when
    /// the table is already as the target).</returns>
    /// <exception cref="ArgumentException">
    /// Thrown when both <paramref name="version"/> and <paramref name="asOf"/> are provided,
    /// or when neither is provided.
    /// </exception>
    public long DeltaRestore(string catalogName, string schemaName, string tableName, long? version = null, DateTimeOffset? asOf = null,
        bool ignoreMissingFiles = false, bool protocolDowngradeAllowed = false, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(DeltaRestoreCore(catalogName, schemaName, tableName, version, asOf, ignoreMissingFiles, protocolDowngradeAllowed, cloudOptions,
            async: false, default));

    /// <inheritdoc cref="DeltaRestore(string, string, string, long?, DateTimeOffset?, bool, bool, CloudOptions?)"/>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table to restore.</param>
    /// <param name="version">
    /// The specific Delta table version to restore to.
    /// Mutually exclusive with <paramref name="asOf"/>.
    /// </param>
    /// <param name="asOf">
    /// Restore the table to the latest version committed at or before this time.
    /// Mutually exclusive with <paramref name="version"/>.
    /// </param>
    /// <param name="ignoreMissingFiles">
    /// If true, allows the restore to proceed even if some underlying data files are missing from storage.
    /// Use with caution as this may result in a partial restoration.
    /// </param>
    /// <param name="protocolDowngradeAllowed">
    /// If true, allows the table to be restored to a version that requires a lower protocol reader/writer version
    /// than the current one.
    /// </param>
    /// <param name="cloudOptions">Cloud-specific configurations and credentials resolved via Unity Catalog.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task<long> DeltaRestoreAsync(string catalogName, string schemaName, string tableName, long? version = null, DateTimeOffset? asOf = null,
        bool ignoreMissingFiles = false, bool protocolDowngradeAllowed = false, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        DeltaRestoreCore(catalogName, schemaName, tableName, version, asOf, ignoreMissingFiles, protocolDowngradeAllowed, cloudOptions, async: true,
            cancellationToken).AsTask();

    internal async ValueTask<long> DeltaRestoreCore(string catalogName, string schemaName, string tableName, long? version, DateTimeOffset? asOf,
        bool ignoreMissingFiles, bool protocolDowngradeAllowed, CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        if (version.HasValue == asOf.HasValue)
            throw new ArgumentException("Give a version or a time to restore to (one of them).");
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        return await PolarsWrapper.CatalogRestoreAsync(Handle, catalogName, schemaName, tableName, version, asOf, ignoreMissingFiles,
            protocolDowngradeAllowed, keys, values, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Retrieves the commit history (audit trail) for a Unity Catalog Delta table as a <see cref="DataFrame"/>.
    /// This includes metadata about who performed what operation, when it occurred, and what parameters were used.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Data Processing:</b> The raw JSON history from the Delta log is automatically processed:
    /// <list type="bullet">
    /// <item><description>Timestamps are cast to UTC <see cref="DataType.Datetime"/>.</description></item>
    /// <item><description>Complex fields like <c>operationMetrics</c> and <c>operationParameters</c> are unnested into flat columns.</description></item>
    /// <item><description>Columns are reordered to place essential information (version, timestamp, operation) at the beginning.</description></item>
    /// </list>
    /// </para>
    /// <para>
    /// <b>Note on Versioning:</b> For standard DML operations, the version column might be null in the raw log;
    /// rows are sorted by version or timestamp in descending order (latest first) by default.
    /// </para>
    /// </remarks>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table to audit.</param>
    /// <param name="limit">The maximum number of history commits to retrieve. If 0, retrieves all available history.</param>
    /// <param name="cloudOptions">Cloud-specific configurations and credentials resolved via Unity Catalog.</param>
    /// <returns>A <see cref="DataFrame"/> containing the flattened and formatted history of the table.</returns>
    public DataFrame DeltaHistory(string catalogName, string schemaName, string tableName, int limit = 0, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(DeltaHistoryCore(catalogName, schemaName, tableName, limit, cloudOptions, async: false, default));

    /// <inheritdoc cref="DeltaHistory(string, string, string, int, CloudOptions?)"/>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table to audit.</param>
    /// <param name="limit">The maximum number of history commits to retrieve. If 0, retrieves all available history.</param>
    /// <param name="cloudOptions">Cloud-specific configurations and credentials resolved via Unity Catalog.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task<DataFrame> DeltaHistoryAsync(string catalogName, string schemaName, string tableName, int limit = 0,
        CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        DeltaHistoryCore(catalogName, schemaName, tableName, limit, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask<DataFrame> DeltaHistoryCore(string catalogName, string schemaName, string tableName, int limit,
        CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        string json = await PolarsWrapper.CatalogHistoryAsync(
            Handle,
            catalogName,
            schemaName,
            tableName, limit, keys, values, async, cancellationToken).ConfigureAwait(false);
        byte[] buffer = Encoding.UTF8.GetBytes(json);

        var df = DataFrame.ReadJson(buffer, inferSchemaLen: 2000, jsonFormat: JsonFormat.Json);

        // =========================================================
        // Post-Processing
        // =========================================================

        // i64 -> Datetime
        if (df.ColumnNames.Contains("timestamp"))
        {
            df = df.WithColumns(
                Polars.Col("timestamp")
                    .Cast(DataType.Datetime(TimeUnit.Milliseconds, "UCT"))
                    .Alias("timestamp")
            );
        }
        if (df.ColumnNames.Contains("operationMetrics"))
        {
            df = df.Unnest("operationMetrics");
        }

        // operationParameters (Struct -> Columns)
        if (df.ColumnNames.Contains("operationParameters"))
        {
            df = df.Unnest("operationParameters");
        }

        if (df.ColumnNames.Contains("version"))
        {
            df = df.Sort("version", descending: true);
        }
        else
        {
            df = df.Sort("timestamp", descending: true);
        }

        string[] priorityCols = ["version", "timestamp", "operation", "mode", "predicate", "userName"];
        var existingCols = df.ColumnNames;
        var selection = priorityCols.Where(c => existingCols.Contains(c)).ToList();

        selection.AddRange(existingCols.Except(priorityCols));

        return df.Select(selection);
    }

    /// <summary>Drops a table feature of a catalog table; see <see cref="Delta.DropFeature"/>.</summary>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="featureName">The feature, any case.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <param name="truncateHistory">Delete the history instead of protecting it (Spark's <c>TRUNCATE HISTORY</c>).</param>
    public void DropFeature(string catalogName, string schemaName, string tableName, string featureName, CloudOptions? cloudOptions = null,
        bool truncateHistory = false) =>
        DualMode.Sync(DropFeatureCore(catalogName, schemaName, tableName, featureName, cloudOptions, truncateHistory, async: false, default));

    /// <inheritdoc cref="DropFeature(string, string, string, string, CloudOptions?, bool)"/>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="featureName">The feature, any case.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <param name="truncateHistory">Delete the history instead of protecting it (Spark's <c>TRUNCATE HISTORY</c>).</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task DropFeatureAsync(string catalogName, string schemaName, string tableName, string featureName, CloudOptions? cloudOptions = null,
        bool truncateHistory = false, CancellationToken cancellationToken = default) =>
        DropFeatureCore(catalogName, schemaName, tableName, featureName, cloudOptions, truncateHistory, async: true, cancellationToken).AsTask();

    internal async ValueTask DropFeatureCore(string catalogName, string schemaName, string tableName, string featureName, CloudOptions? cloudOptions,
        bool truncateHistory, bool async, CancellationToken cancellationToken)
    {
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.CatalogDropFeatureAsync(Handle, catalogName, schemaName, tableName, featureName, keys, values, truncateHistory, async,
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Purges deleted rows and dropped columns from a catalog table's files; see <see cref="Delta.Purge"/>.</summary>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <param name="partitionFilters">Only these partitions; see <see cref="Delta.Purge"/>.</param>
    /// <returns>The number of files rewritten; 0 when no file needed it.</returns>
    public long PurgeCatalogTable(string catalogName, string schemaName, string tableName, CloudOptions? cloudOptions = null,
        IReadOnlyDictionary<string, string?>? partitionFilters = null) =>
        DualMode.Sync(PurgeCatalogTableCore(catalogName, schemaName, tableName, cloudOptions, partitionFilters, async: false, default));

    /// <inheritdoc cref="PurgeCatalogTable(string, string, string, CloudOptions?, IReadOnlyDictionary{string, string?})"/>
    /// <param name="catalogName">The name of the catalog (e.g., "main").</param>
    /// <param name="schemaName">The name of the schema/database (e.g., "default").</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <param name="partitionFilters">Only these partitions; see <see cref="Delta.Purge"/>.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task<long> PurgeCatalogTableAsync(string catalogName, string schemaName, string tableName, CloudOptions? cloudOptions = null,
        IReadOnlyDictionary<string, string?>? partitionFilters = null, CancellationToken cancellationToken = default) =>
        PurgeCatalogTableCore(catalogName, schemaName, tableName, cloudOptions, partitionFilters, async: true, cancellationToken).AsTask();

    internal async ValueTask<long> PurgeCatalogTableCore(string catalogName, string schemaName, string tableName, CloudOptions? cloudOptions,
        IReadOnlyDictionary<string, string?>? partitionFilters, bool async, CancellationToken cancellationToken)
    {
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        return (long)await PolarsWrapper.CatalogPurgeAsync(Handle, catalogName, schemaName, tableName, keys, values,
            partitionFilters?.Keys.ToArray(), partitionFilters?.Values.ToArray(), async, cancellationToken).ConfigureAwait(false);
    }
    /// <summary>
    /// Adds a feature to the Unity Catalog Delta table.
    /// </summary>
    /// <param name="catalogName">The catalog name.</param>
    /// <param name="schemaName">The schema name.</param>
    /// <param name="tableName">The table name.</param>
    /// <param name="featureName">The feature name (e.g. "deletionVectors").</param>
    /// <param name="allowProtocolIncrease">
    /// If true, allows the operation to upgrade the table's Protocol Version if the feature requires it.
    /// </param>
    /// <param name="cloudOptions">Optional cloud storage options and retry policies.</param>
    public void AddFeature(string catalogName, string schemaName, string tableName, string featureName, bool allowProtocolIncrease = true,
        CloudOptions? cloudOptions = null) =>
        DualMode.Sync(AddFeatureCore(catalogName, schemaName, tableName, featureName, allowProtocolIncrease, cloudOptions, async: false, default));

    /// <inheritdoc cref="AddFeature(string, string, string, string, bool, CloudOptions?)"/>
    /// <param name="catalogName">The catalog name.</param>
    /// <param name="schemaName">The schema name.</param>
    /// <param name="tableName">The table name.</param>
    /// <param name="featureName">The feature name (e.g. "deletionVectors").</param>
    /// <param name="allowProtocolIncrease">
    /// If true, allows the operation to upgrade the table's Protocol Version if the feature requires it.
    /// </param>
    /// <param name="cloudOptions">Optional cloud storage options and retry policies.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task AddFeatureAsync(string catalogName, string schemaName, string tableName, string featureName, bool allowProtocolIncrease = true,
        CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        AddFeatureCore(catalogName, schemaName, tableName, featureName, allowProtocolIncrease, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask AddFeatureCore(string catalogName, string schemaName, string tableName, string featureName, bool allowProtocolIncrease,
        CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);

        await PolarsWrapper.CatalogAddFeatureAsync(
            Handle,
            catalogName,
            schemaName,
            tableName,
            featureName,
            allowProtocolIncrease,
            keys,
            values, async, cancellationToken
        ).ConfigureAwait(false);
    }

    /// <summary>
    /// Reads the Change Data Feed (CDC) stream for a Unity Catalog Delta table between the specified versions.
    /// The table must have 'delta.enableChangeDataFeed' set to 'true'.
    /// </summary>
    /// <param name="catalogName">The name of the catalog.</param>
    /// <param name="schemaName">The name of the schema/database.</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="startVersion">The starting version (inclusive).</param>
    /// <param name="endVersion">The ending version (inclusive).</param>
    /// <param name="cloudOptions">Optional cloud storage credentials and retry policies.</param>
    /// <param name="allowSchemaChanges">Read a range across a change Spark refuses to read across (a column renamed, dropped or changed in type), with the schema the changes are read with; by default such a range is refused, as in Spark, since the feed does not record the change (read the parts before and after it separately).</param>
    /// <returns>A LazyFrame containing the change data stream.</returns>
    public LazyFrame ReadChangeDataFeed(string catalogName, string schemaName, string tableName, long startVersion, long endVersion,
        CloudOptions? cloudOptions = null, bool allowSchemaChanges = false) =>
        DualMode.Sync(ReadChangeDataFeedCore(catalogName, schemaName, tableName, startVersion, endVersion, cloudOptions, allowSchemaChanges,
            async: false, default));

    /// <inheritdoc cref="ReadChangeDataFeed(string, string, string, long, long, CloudOptions?, bool)"/>
    /// <param name="catalogName">The name of the catalog.</param>
    /// <param name="schemaName">The name of the schema/database.</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="startVersion">The starting version (inclusive).</param>
    /// <param name="endVersion">The ending version (inclusive).</param>
    /// <param name="cloudOptions">Optional cloud storage credentials and retry policies.</param>
    /// <param name="allowSchemaChanges">Read a range across a change Spark refuses to read across (a column renamed, dropped or changed in type), with the schema the changes are read with; by default such a range is refused, as in Spark, since the feed does not record the change (read the parts before and after it separately).</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task<LazyFrame> ReadChangeDataFeedAsync(string catalogName, string schemaName, string tableName, long startVersion, long endVersion,
        CloudOptions? cloudOptions = null, bool allowSchemaChanges = false, CancellationToken cancellationToken = default) =>
        ReadChangeDataFeedCore(catalogName, schemaName, tableName, startVersion, endVersion, cloudOptions, allowSchemaChanges, async: true,
            cancellationToken).AsTask();

    internal async ValueTask<LazyFrame> ReadChangeDataFeedCore(string catalogName, string schemaName, string tableName, long startVersion,
        long endVersion, CloudOptions? cloudOptions, bool allowSchemaChanges, bool async, CancellationToken cancellationToken)
    {
        if (startVersion > endVersion)
        {
            throw new ArgumentException("startVersion cannot be greater than endVersion.");
        }

        var (provider, retries, timeout, initBackoff, maxBackoff, cacheTtl, keys, values) =
            CloudOptions.ParseCloudOptions(cloudOptions);

        var handle = await PolarsWrapper.CatalogReadCdcAsync(
            Handle,
            catalogName,
            schemaName,
            tableName,
            (ulong)startVersion,
            (ulong)endVersion,
            provider.ToNative(),
            retries,
            timeout,
            initBackoff,
            maxBackoff,
            cacheTtl,
            keys,
            values,
            allowSchemaChanges, async, cancellationToken
        ).ConfigureAwait(false);

        return new LazyFrame(handle);
    }

    /// <summary>
    /// Reads the Change Data Feed (CDC) stream for a Unity Catalog Delta table between the specified datetimes.
    /// The table must have 'delta.enableChangeDataFeed' set to 'true'.
    /// </summary>
    /// <param name="catalogName">The name of the catalog.</param>
    /// <param name="schemaName">The name of the schema/database.</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="startTimestamp">The starting time (inclusive), in any offset.</param>
    /// <param name="endTimestamp">Optional. The ending time (inclusive). Defaults to now if null.</param>
    /// <param name="cloudOptions">Optional cloud storage credentials and retry policies.</param>
    /// <param name="allowSchemaChanges">Read a range across a change Spark refuses to read across (a column renamed, dropped or changed in type), with the schema the changes are read with; by default such a range is refused, as in Spark, since the feed does not record the change (read the parts before and after it separately).</param>
    /// <returns>A LazyFrame containing the change data stream filtered by the exact milliseconds.</returns>
    public LazyFrame ReadChangeDataFeed(string catalogName, string schemaName, string tableName, DateTimeOffset startTimestamp,
        DateTimeOffset? endTimestamp = null, CloudOptions? cloudOptions = null, bool allowSchemaChanges = false) =>
        DualMode.Sync(ReadChangeDataFeedCore(catalogName, schemaName, tableName, startTimestamp, endTimestamp, cloudOptions, allowSchemaChanges,
            async: false, default));

    /// <inheritdoc cref="ReadChangeDataFeed(string, string, string, DateTimeOffset, DateTimeOffset?, CloudOptions?, bool)"/>
    /// <param name="catalogName">The name of the catalog.</param>
    /// <param name="schemaName">The name of the schema/database.</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="startTimestamp">The starting time (inclusive), in any offset.</param>
    /// <param name="endTimestamp">Optional. The ending time (inclusive). Defaults to now if null.</param>
    /// <param name="cloudOptions">Optional cloud storage credentials and retry policies.</param>
    /// <param name="allowSchemaChanges">Read a range across a change Spark refuses to read across (a column renamed, dropped or changed in type), with the schema the changes are read with; by default such a range is refused, as in Spark, since the feed does not record the change (read the parts before and after it separately).</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task<LazyFrame> ReadChangeDataFeedAsync(string catalogName, string schemaName, string tableName, DateTimeOffset startTimestamp,
        DateTimeOffset? endTimestamp = null, CloudOptions? cloudOptions = null, bool allowSchemaChanges = false,
        CancellationToken cancellationToken = default) =>
        ReadChangeDataFeedCore(catalogName, schemaName, tableName, startTimestamp, endTimestamp, cloudOptions, allowSchemaChanges, async: true,
            cancellationToken).AsTask();

    internal async ValueTask<LazyFrame> ReadChangeDataFeedCore(string catalogName, string schemaName, string tableName,
        DateTimeOffset startTimestamp, DateTimeOffset? endTimestamp, CloudOptions? cloudOptions, bool allowSchemaChanges, bool async,
        CancellationToken cancellationToken)
    {
        DateTimeOffset actualEnd = endTimestamp ?? DateTimeOffset.UtcNow;

        if (startTimestamp > actualEnd)
        {
            throw new ArgumentException("startTimestamp cannot be greater than endTimestamp.");
        }

        long startMs = startTimestamp.ToUnixTimeMilliseconds();
        long endMs = actualEnd.ToUnixTimeMilliseconds();

        var (provider, retries, timeout, initBackoff, maxBackoff, cacheTtl, keys, values) =
            CloudOptions.ParseCloudOptions(cloudOptions);

        var handle = await PolarsWrapper.CatalogReadCdcByTimeAsync(
            Handle,
            catalogName,
            schemaName,
            tableName,
            startMs,
            endMs,
            provider.ToNative(),
            retries,
            timeout,
            initBackoff,
            maxBackoff,
            cacheTtl,
            keys,
            values,
            allowSchemaChanges, async, cancellationToken
        ).ConfigureAwait(false);

        return new LazyFrame(handle);
    }
    /// <summary>
    /// Dispose handle
    /// </summary>
    /// <param name="disposing"></param>
    protected virtual void Dispose(bool disposing)
    {
        if (!_isDisposed)
        {
            if (disposing)
            {
                Handle?.Dispose();
            }

            _isDisposed = true;
        }
    }

    /// <summary>
    /// A Delta table of the catalog, its rows as <typeparamref name="TRow"/>s, for typed operations
    /// (<see cref="DeltaTable{TRow}.Merge"/>); catalog-managed tables commit through the catalog. Nothing is read until one runs.
    /// </summary>
    public DeltaTable<TRow> Table<TRow>(string catalogName, string schemaName, string tableName, CloudOptions? cloudOptions = null)
    {
        ArgumentNullException.ThrowIfNull(catalogName);
        ArgumentNullException.ThrowIfNull(schemaName);
        ArgumentNullException.ThrowIfNull(tableName);
        return new(new TypedTableTarget(() => ScanCatalogTable(catalogName, schemaName, tableName, cloudOptions: cloudOptions),
            global::Polars.NET.Core.Delta.DeltaKernelMerge.SourceSuffix,
            (source, keys, clauses, async, cancellationToken) =>
            {
                var (provider, retries, timeout, initBackoff, maxBackoff, cacheTtl, cloudKeys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
                return PolarsWrapper.CatalogMergeOrderedAsync(Handle, catalogName, schemaName, tableName, source.CloneHandle(), keys, clauses, false,
                    provider.ToNative(), retries, timeout, initBackoff, maxBackoff, cacheTtl, cloudKeys, values, async, cancellationToken);
            }));
    }

    /// <summary>
    /// Dispose handle
    /// </summary>
    public void Dispose()
    {
        Dispose(disposing: true);
        GC.SuppressFinalize(this);
    }
}

public readonly partial struct Polars
{
    /// <summary>
    /// Init Unity Catalog connection
    /// </summary>
    /// <param name="workspaceUrl">Databricks workspaceUrl(Example: https://adb-123.azuredatabricks.net)</param>
    /// <param name="bearerToken">Personal Access Token (PAT) or OAuth Token</param>
    public static UnityCatalog UnityCatalog(string workspaceUrl, string bearerToken)
        => new(workspaceUrl, bearerToken);
}

/// <summary>
/// Extension methods for <see cref="UnityCatalog"/>
/// </summary>
public static class UnityCatalogExtensions
{
    /// <summary>
    /// Sinks the <see cref="LazyFrame"/> to a Unity Catalog table.
    /// </summary>
    /// <inheritdoc cref="UnityCatalog.SinkCatalogTable(string, string, string, LazyFrame, IntoSelector?, DeltaSaveMode, bool, bool, bool, int, long, ParquetCompression, int, bool, uint, uint, int, bool, SyncOnClose, bool, CloudOptions?, IEnumerable{string}?)"/>
    public static void SinkCatalogTable(this LazyFrame lf, UnityCatalog catalog, string catalogName, string schemaName, string tableName,
        IntoSelector? partitionBy = null, DeltaSaveMode mode = DeltaSaveMode.Append, bool canEvolve = false, bool includeKeys = true,
        bool keysPreGrouped = false, int maxRowsPerFile = 0, long approxBytesPerFile = 0, ParquetCompression compression = ParquetCompression.Snappy,
        int compressionLevel = -1, bool statistics = true, uint rowGroupSize = 0, uint dataPageSize = 0, int compatLevel = -1,
        bool maintainOrder = true, SyncOnClose syncOnClose = SyncOnClose.None, bool mkdir = false, CloudOptions? cloudOptions = null,
        IEnumerable<string>? clusterBy = null) =>
        DualMode.Sync(SinkCatalogTableCore(lf, catalog, catalogName, schemaName, tableName, partitionBy, mode, canEvolve, includeKeys,
            keysPreGrouped, maxRowsPerFile, approxBytesPerFile, compression, compressionLevel, statistics, rowGroupSize, dataPageSize, compatLevel,
            maintainOrder, syncOnClose, mkdir, cloudOptions, clusterBy, async: false, default));

    /// <inheritdoc cref="SinkCatalogTable(LazyFrame, UnityCatalog, string, string, string, IntoSelector?, DeltaSaveMode, bool, bool, bool, int, long, ParquetCompression, int, bool, uint, uint, int, bool, SyncOnClose, bool, CloudOptions?, IEnumerable{string})"/>
    public static Task SinkCatalogTableAsync(this LazyFrame lf, UnityCatalog catalog, string catalogName, string schemaName, string tableName,
        IntoSelector? partitionBy = null, DeltaSaveMode mode = DeltaSaveMode.Append, bool canEvolve = false, bool includeKeys = true,
        bool keysPreGrouped = false, int maxRowsPerFile = 0, long approxBytesPerFile = 0, ParquetCompression compression = ParquetCompression.Snappy,
        int compressionLevel = -1, bool statistics = true, uint rowGroupSize = 0, uint dataPageSize = 0, int compatLevel = -1,
        bool maintainOrder = true, SyncOnClose syncOnClose = SyncOnClose.None, bool mkdir = false, CloudOptions? cloudOptions = null,
        IEnumerable<string>? clusterBy = null, CancellationToken cancellationToken = default) =>
        SinkCatalogTableCore(lf, catalog, catalogName, schemaName, tableName, partitionBy, mode, canEvolve, includeKeys, keysPreGrouped,
            maxRowsPerFile, approxBytesPerFile, compression, compressionLevel, statistics, rowGroupSize, dataPageSize, compatLevel, maintainOrder,
            syncOnClose, mkdir, cloudOptions, clusterBy, async: true, cancellationToken).AsTask();

    internal static async ValueTask SinkCatalogTableCore(this LazyFrame lf, UnityCatalog catalog, string catalogName, string schemaName,
        string tableName, IntoSelector? partitionBy, DeltaSaveMode mode, bool canEvolve, bool includeKeys, bool keysPreGrouped, int maxRowsPerFile,
        long approxBytesPerFile, ParquetCompression compression, int compressionLevel, bool statistics, uint rowGroupSize, uint dataPageSize,
        int compatLevel, bool maintainOrder, SyncOnClose syncOnClose, bool mkdir, CloudOptions? cloudOptions, IEnumerable<string>? clusterBy,
        bool async, CancellationToken cancellationToken)
    {
        await catalog.SinkCatalogTableCore(
            catalogName, schemaName, tableName, lf,
            partitionBy, mode, canEvolve, includeKeys, keysPreGrouped,
            maxRowsPerFile, approxBytesPerFile, compression, compressionLevel,
            statistics, rowGroupSize, dataPageSize, compatLevel,
            maintainOrder, syncOnClose, mkdir, cloudOptions, clusterBy, async, cancellationToken
        ).ConfigureAwait(false);
    }

    /// <summary>
    /// Writes the <see cref="DataFrame"/> into a Unity Catalog table by converting it to a <see cref="LazyFrame"/>.
    /// </summary>
    /// <inheritdoc cref="UnityCatalog.SinkCatalogTable(string, string, string, LazyFrame, IntoSelector?, DeltaSaveMode, bool, bool, bool, int, long, ParquetCompression, int, bool, uint, uint, int, bool, SyncOnClose, bool, CloudOptions?, IEnumerable{string}?)"/>
    public static void WriteCatalogTable(this DataFrame df, UnityCatalog catalog, string catalogName, string schemaName, string tableName,
        IntoSelector? partitionBy = null, DeltaSaveMode mode = DeltaSaveMode.Append, bool canEvolve = false, bool includeKeys = true,
        bool keysPreGrouped = false, int maxRowsPerFile = 0, long approxBytesPerFile = 0, ParquetCompression compression = ParquetCompression.Snappy,
        int compressionLevel = -1, bool statistics = true, uint rowGroupSize = 0, uint dataPageSize = 0, int compatLevel = -1,
        bool maintainOrder = true, SyncOnClose syncOnClose = SyncOnClose.None, bool mkdir = false, CloudOptions? cloudOptions = null,
        IEnumerable<string>? clusterBy = null) =>
        DualMode.Sync(WriteCatalogTableCore(df, catalog, catalogName, schemaName, tableName, partitionBy, mode, canEvolve, includeKeys,
            keysPreGrouped, maxRowsPerFile, approxBytesPerFile, compression, compressionLevel, statistics, rowGroupSize, dataPageSize, compatLevel,
            maintainOrder, syncOnClose, mkdir, cloudOptions, clusterBy, async: false, default));

    /// <inheritdoc cref="WriteCatalogTable(DataFrame, UnityCatalog, string, string, string, IntoSelector?, DeltaSaveMode, bool, bool, bool, int, long, ParquetCompression, int, bool, uint, uint, int, bool, SyncOnClose, bool, CloudOptions?, IEnumerable{string})"/>
    public static Task WriteCatalogTableAsync(this DataFrame df, UnityCatalog catalog, string catalogName, string schemaName, string tableName,
        IntoSelector? partitionBy = null, DeltaSaveMode mode = DeltaSaveMode.Append, bool canEvolve = false, bool includeKeys = true,
        bool keysPreGrouped = false, int maxRowsPerFile = 0, long approxBytesPerFile = 0, ParquetCompression compression = ParquetCompression.Snappy,
        int compressionLevel = -1, bool statistics = true, uint rowGroupSize = 0, uint dataPageSize = 0, int compatLevel = -1,
        bool maintainOrder = true, SyncOnClose syncOnClose = SyncOnClose.None, bool mkdir = false, CloudOptions? cloudOptions = null,
        IEnumerable<string>? clusterBy = null, CancellationToken cancellationToken = default) =>
        WriteCatalogTableCore(df, catalog, catalogName, schemaName, tableName, partitionBy, mode, canEvolve, includeKeys, keysPreGrouped,
            maxRowsPerFile, approxBytesPerFile, compression, compressionLevel, statistics, rowGroupSize, dataPageSize, compatLevel, maintainOrder,
            syncOnClose, mkdir, cloudOptions, clusterBy, async: true, cancellationToken).AsTask();

    internal static async ValueTask WriteCatalogTableCore(this DataFrame df, UnityCatalog catalog, string catalogName, string schemaName,
        string tableName, IntoSelector? partitionBy, DeltaSaveMode mode, bool canEvolve, bool includeKeys, bool keysPreGrouped, int maxRowsPerFile,
        long approxBytesPerFile, ParquetCompression compression, int compressionLevel, bool statistics, uint rowGroupSize, uint dataPageSize,
        int compatLevel, bool maintainOrder, SyncOnClose syncOnClose, bool mkdir, CloudOptions? cloudOptions, IEnumerable<string>? clusterBy,
        bool async, CancellationToken cancellationToken)
    {
        await catalog.SinkCatalogTableCore(
            catalogName, schemaName, tableName, df.Lazy(),
            partitionBy, mode, canEvolve, includeKeys, keysPreGrouped,
            maxRowsPerFile, approxBytesPerFile, compression, compressionLevel,
            statistics, rowGroupSize, dataPageSize, compatLevel,
            maintainOrder, syncOnClose, mkdir, cloudOptions, clusterBy, async, cancellationToken
        ).ConfigureAwait(false);
    }
    /// <summary>
    /// Starts building a Merge (Upsert) operation using this <see cref="LazyFrame"/> as the source.
    /// </summary>
    /// <inheritdoc cref="UnityCatalog.MergeCatalogRecords(string, string, string, LazyFrame, string[], bool, CloudOptions?)"/>
    public static DeltaMergeBuilder MergeCatalogRecords(
        this LazyFrame sourceData,
        UnityCatalog catalog,
        string catalogName,
        string schemaName,
        string tableName,
        string[] mergeKeys,
        bool canEvolve = false,
        CloudOptions? cloudOptions = null)
    => catalog.MergeCatalogRecords(
        catalogName,
        schemaName,
        tableName,
        sourceData,
        mergeKeys,
        canEvolve,
        cloudOptions
    );
    /// <summary>
    /// Starts building a Merge (Upsert) operation using this <see cref="DataFrame"/> as the source.
    /// </summary>
    /// <inheritdoc cref="UnityCatalog.MergeCatalogRecords(string, string, string, DataFrame, string[], bool, CloudOptions?)"/>
    public static DeltaMergeBuilder MergeCatalogRecords(
        this DataFrame sourceData,
        UnityCatalog catalog,
        string catalogName,
        string schemaName,
        string tableName,
        string[] mergeKeys,
        bool canEvolve = false,
        CloudOptions? cloudOptions = null)
    => catalog.MergeCatalogRecords(
        catalogName,
        schemaName,
        tableName,
        sourceData,
        mergeKeys,
        canEvolve,
        cloudOptions
    );

    /// <summary>
    /// Updates the rows of a Unity Catalog table that match a row of this frame on the merge keys, with that row's
    /// values (SQL <c>MERGE ... WHEN MATCHED UPDATE</c>); see <see cref="LazyFrame.UpdateDelta(string, string[], Expr?, CloudOptions?)"/>.
    /// Unmatched rows of this frame are ignored: nothing is inserted.
    /// </summary>
    /// <param name="sourceData">The rows with the new values.</param>
    /// <param name="catalog">The catalog connection.</param>
    /// <param name="catalogName">The name of the catalog containing the table.</param>
    /// <param name="schemaName">The name of the schema (database) containing the table.</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="mergeKeys">The columns that identify a row, present in both this frame and the table.</param>
    /// <param name="condition">Optional: only matched rows satisfying it are updated.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    public static void UpdateCatalogRecords(
        this LazyFrame sourceData, UnityCatalog catalog, string catalogName, string schemaName, string tableName,
        string[] mergeKeys, Expr? condition = null, CloudOptions? cloudOptions = null) =>
        catalog.MergeCatalogRecords(catalogName, schemaName, tableName, sourceData, mergeKeys, false, cloudOptions)
            .WhenMatchedUpdateOfSourceColumns(condition).Execute();

    /// <summary>
    /// <see cref="UpdateCatalogRecords(LazyFrame, UnityCatalog, string, string, string, string[], Expr?, CloudOptions?)"/>
    /// where a condition over both sides holds: <c>m =&gt; m.Source("Version") &gt; m.Target("Version")</c>.
    /// </summary>
    /// <param name="sourceData">The rows with the new values.</param>
    /// <param name="catalog">The catalog connection.</param>
    /// <param name="catalogName">The name of the catalog containing the table.</param>
    /// <param name="schemaName">The name of the schema (database) containing the table.</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="mergeKeys">The columns that identify a row, present in both this frame and the table.</param>
    /// <param name="condition">Builds the condition; <c>m.Source(name)</c> is this frame's column, <c>m.Target(name)</c> the table's.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    public static void UpdateCatalogRecords(
        this LazyFrame sourceData, UnityCatalog catalog, string catalogName, string schemaName, string tableName,
        string[] mergeKeys, Func<MergeContext, Expr> condition, CloudOptions? cloudOptions = null)
    {
        ArgumentNullException.ThrowIfNull(condition);
        catalog.MergeCatalogRecords(catalogName, schemaName, tableName, sourceData, mergeKeys, false, cloudOptions)
            .WhenMatchedUpdateOfSourceColumns(condition).Execute();
    }

    /// <inheritdoc cref="UpdateCatalogRecords(LazyFrame, UnityCatalog, string, string, string, string[], Expr?, CloudOptions?)"/>
    public static void UpdateCatalogRecords(
        this DataFrame sourceData, UnityCatalog catalog, string catalogName, string schemaName, string tableName,
        string[] mergeKeys, Expr? condition = null, CloudOptions? cloudOptions = null) =>
        sourceData.Lazy().UpdateCatalogRecords(catalog, catalogName, schemaName, tableName, mergeKeys, condition, cloudOptions);

    /// <inheritdoc cref="UpdateCatalogRecords(LazyFrame, UnityCatalog, string, string, string, string[], Func{MergeContext, Expr}, CloudOptions?)"/>
    public static void UpdateCatalogRecords(
        this DataFrame sourceData, UnityCatalog catalog, string catalogName, string schemaName, string tableName,
        string[] mergeKeys, Func<MergeContext, Expr> condition, CloudOptions? cloudOptions = null) =>
        sourceData.Lazy().UpdateCatalogRecords(catalog, catalogName, schemaName, tableName, mergeKeys, condition, cloudOptions);

    /// <inheritdoc cref="UpdateCatalogRecords(LazyFrame, UnityCatalog, string, string, string, string[], Expr?, CloudOptions?)"/>
    /// <param name="sourceData">The rows with the new values.</param>
    /// <param name="catalog">The catalog connection.</param>
    /// <param name="catalogName">The name of the catalog containing the table.</param>
    /// <param name="schemaName">The name of the schema (database) containing the table.</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="mergeKeys">The columns that identify a row, present in both this frame and the table.</param>
    /// <param name="condition">Optional: only matched rows satisfying it are updated.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <param name="cancellationToken">Cancels the merge until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public static Task UpdateCatalogRecordsAsync(
        this LazyFrame sourceData, UnityCatalog catalog, string catalogName, string schemaName, string tableName,
        string[] mergeKeys, Expr? condition = null, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        catalog.MergeCatalogRecords(catalogName, schemaName, tableName, sourceData, mergeKeys, false, cloudOptions)
            .WhenMatchedUpdateOfSourceColumns(condition).ExecuteAsync(cancellationToken);

    /// <inheritdoc cref="UpdateCatalogRecords(LazyFrame, UnityCatalog, string, string, string, string[], Func{MergeContext, Expr}, CloudOptions?)"/>
    /// <param name="sourceData">The rows with the new values.</param>
    /// <param name="catalog">The catalog connection.</param>
    /// <param name="catalogName">The name of the catalog containing the table.</param>
    /// <param name="schemaName">The name of the schema (database) containing the table.</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="mergeKeys">The columns that identify a row, present in both this frame and the table.</param>
    /// <param name="condition">Builds the condition; <c>m.Source(name)</c> is this frame's column, <c>m.Target(name)</c> the table's.</param>
    /// <param name="cloudOptions">Cloud-specific configurations, laid under the credentials the catalog vends.</param>
    /// <param name="cancellationToken">Cancels the merge until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public static Task UpdateCatalogRecordsAsync(
        this LazyFrame sourceData, UnityCatalog catalog, string catalogName, string schemaName, string tableName,
        string[] mergeKeys, Func<MergeContext, Expr> condition, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(condition);
        return catalog.MergeCatalogRecords(catalogName, schemaName, tableName, sourceData, mergeKeys, false, cloudOptions)
            .WhenMatchedUpdateOfSourceColumns(condition).ExecuteAsync(cancellationToken);
    }

    /// <inheritdoc cref="UpdateCatalogRecordsAsync(LazyFrame, UnityCatalog, string, string, string, string[], Expr?, CloudOptions?, CancellationToken)"/>
    public static Task UpdateCatalogRecordsAsync(
        this DataFrame sourceData, UnityCatalog catalog, string catalogName, string schemaName, string tableName,
        string[] mergeKeys, Expr? condition = null, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        sourceData.Lazy().UpdateCatalogRecordsAsync(catalog, catalogName, schemaName, tableName, mergeKeys, condition, cloudOptions, cancellationToken);

    /// <inheritdoc cref="UpdateCatalogRecordsAsync(LazyFrame, UnityCatalog, string, string, string, string[], Func{MergeContext, Expr}, CloudOptions?, CancellationToken)"/>
    public static Task UpdateCatalogRecordsAsync(
        this DataFrame sourceData, UnityCatalog catalog, string catalogName, string schemaName, string tableName,
        string[] mergeKeys, Func<MergeContext, Expr> condition, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        sourceData.Lazy().UpdateCatalogRecordsAsync(catalog, catalogName, schemaName, tableName, mergeKeys, condition, cloudOptions, cancellationToken);
}
