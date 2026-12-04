using Kaminari.Seseragi.Lakehouse.Catalog;
using Kaminari.Seseragi.Lakehouse.Catalog.Unity;
using Kaminari.Seseragi.Lakehouse.Delta.Uniform;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Exceptions;
using Kaminari.Sazanami.Concurrency;

namespace Polars.NET.Core.Wrappers;

// Unity Catalog operations. The catalog itself is spoken to by the managed Seseragi client: each operation
// asks it for the table location and temporary credentials, then runs the path-based Delta operation with them.
public readonly partial struct PolarsWrapper
{
    public static CatalogHandle InitUnityCatalog(string workspaceUrl, string bearerToken)
    {
        return new CatalogHandle(new UnityCatalogClient(workspaceUrl, bearerToken));
    }

    /// <summary>
    /// Asks the catalog where the table lives and for temporary credentials, and lays those credentials over the
    /// caller's cloud options: the table (null when <paramref name="allowMissing"/> and the catalog has no such table)
    /// and those options. Credentials that expire are renewed: the options also name the table's renewable source
    /// (<see cref="HostCredentials"/>), which asks the catalog again before they expire. A catalog-managed table is read
    /// and committed through the catalog once the caller enters its scope (<see cref="CatalogTable.Entered"/>: an
    /// asynchronous method's own scope ends when it returns); an operation the catalog does not allow on such a table
    /// (<paramref name="refusedWhenManaged"/>) is refused before anything else happens.
    /// </summary>
    private static async ValueTask<(CatalogTable? Table, string[]? Keys, string[]? Values)> ResolveCatalogTableAsync(
        CatalogHandle handle, string catalogName, string schemaName, string tableName, bool needsWrite, string[]? cloudKeys, string[]? cloudValues,
        string? refusedWhenManaged, bool allowMissing, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(handle);

        TableAccess access;
        try
        {
            TableAccess? found = allowMissing
                ? await handle.Client.TryResolveTableAccessCore(catalogName, schemaName, tableName, needsWrite, async,
                    cancellationToken).ConfigureAwait(false)
                : await handle.Client.ResolveTableAccessCore(catalogName, schemaName, tableName, needsWrite, async,
                    cancellationToken).ConfigureAwait(false);
            if (found is null) return (null, cloudKeys, cloudValues);
            access = found;
        }
        catch (CatalogException e)
        {
            throw e.Explained($"Failed to resolve catalog table {catalogName}.{schemaName}.{tableName}: {e.Message}");
        }

        int baseLen = Math.Min(cloudKeys?.Length ?? 0, cloudValues?.Length ?? 0);
        var baseOptions = new KeyValuePair<string, string>[baseLen];
        for (int i = 0; i < baseLen; i++)
        {
            baseOptions[i] = new(cloudKeys![i], cloudValues![i]);
        }

        Dictionary<string, string> merged = access.MergeStorageOptions(baseOptions);
        if (access.Credentials.ExpiresAt is not null)
            merged[HostCredentials.Key] = handle.RenewableCredentials(access.Table.TableId, needsWrite, access.Credentials)
                .ToString(System.Globalization.CultureInfo.InvariantCulture);
        string[] keys = [.. merged.Keys], values = [.. merged.Values];

        if (!IsCatalogManaged(access.Table)) return (new CatalogTable(access, null), keys, values);
        if (refusedWhenManaged is not null)
            throw new Kaminari.Seseragi.Lakehouse.Delta.DeltaException(
                $"{refusedWhenManaged} is not supported on the catalog-managed table {catalogName}.{schemaName}.{tableName} (Delta Spark refuses it too).");
        return (new CatalogTable(access, new UnityCatalogCommitter(handle.Client, catalogName, schemaName, tableName)), keys, values);

        static bool IsCatalogManaged(TableInfo table) =>
            table.Properties.TryGetValue("delta.feature.catalogManaged", out string? state)
            && state is "supported" or "enabled";
    }

    /// <summary>
    /// A catalog table resolved for one operation: where it is, and for a catalog-managed table its catalog, in scope
    /// (<see cref="CatalogScope"/>) from <see cref="Entered"/> until disposed.
    /// </summary>
    private sealed class CatalogTable(TableAccess access, Kaminari.Seseragi.Lakehouse.Delta.ICatalogCommitter? catalog) : IDisposable
    {
        private IDisposable? _scope;

        public TableInfo Table => access.Table;
        public string Location => access.Location;
        public bool IsCatalogManaged => catalog is not null;

        /// <summary>
        /// Puts a catalog-managed table's catalog in scope for the calling method (and what it awaits or starts) until
        /// disposed. Called by the method that runs the operation: a scope entered inside an asynchronous method ends
        /// when it returns.
        /// </summary>
        public CatalogTable Entered()
        {
            if (catalog is not null) _scope ??= CatalogScope.Enter(access.Location, catalog);
            return this;
        }

        public void Dispose() => _scope?.Dispose();
    }

    public static LazyFrameHandle ScanCatalogTable
    (
        CatalogHandle handle,
        string catalogName,
        string schemaName,
        string tableName,
        long? version,
        DateTimeOffset? asOf,
        ulong? nRows,
        PlParallelStrategy parallel,
        bool lowMemory,
        bool useStatistics,
        bool rechunk,
        bool cache,
        string? rowIndexName,
        uint rowIndexOffset,
        string? includePathColumn,
        SchemaHandle? schema,
        PlCloudProvider cloudProvider,
        nuint cloudRetries,
        ulong cloudRetryTimeoutMs,
        ulong cloudRetryInitBackoffMs,
        ulong cloudRetryMaxBackoffMs,
        ulong cloudCacheTtl,
        string[]? cloudKeys,
        string[]? cloudValues,
        string? rowIdColumn = null,
        string? rowCommitVersionColumn = null,
        bool variantAsJson = false,
        Kaminari.Samidare.IR.ScalarExpr? rowFilter = null,
        Action<int>? scannedFiles = null) =>
        DualMode.Sync(ScanCatalogTableAsync(handle, catalogName, schemaName, tableName, version, asOf, nRows, parallel, lowMemory, useStatistics, rechunk,
            cache, rowIndexName, rowIndexOffset, includePathColumn, schema, cloudProvider, cloudRetries, cloudRetryTimeoutMs,
                cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues, rowIdColumn, rowCommitVersionColumn, variantAsJson,
            rowFilter, scannedFiles, async: false, default));

    /// <inheritdoc cref="ScanCatalogTable"/>
    /// <remarks>The catalog's answers and the table's log are read asynchronously when <paramref name="async"/>; the frame's runs are not concerned.</remarks>
    public static async ValueTask<LazyFrameHandle> ScanCatalogTableAsync(
        CatalogHandle handle, string catalogName, string schemaName, string tableName, long? version, DateTimeOffset? asOf, ulong? nRows,
        PlParallelStrategy parallel, bool lowMemory, bool useStatistics, bool rechunk, bool cache, string? rowIndexName, uint rowIndexOffset,
        string? includePathColumn, SchemaHandle? schema, PlCloudProvider cloudProvider, nuint cloudRetries, ulong cloudRetryTimeoutMs,
            ulong cloudRetryInitBackoffMs, ulong cloudRetryMaxBackoffMs,
        ulong cloudCacheTtl, string[]? cloudKeys, string[]? cloudValues, string? rowIdColumn, string? rowCommitVersionColumn,
        bool variantAsJson, Kaminari.Samidare.IR.ScalarExpr? rowFilter, Action<int>? scannedFiles, bool async, CancellationToken cancellationToken)
    {
        // The caller's keys: resolving the table replaces them with the catalog's credentials.
        string[]? givenKeys = cloudKeys, givenValues = cloudValues;
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, false, cloudKeys,
            cloudValues, null, allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();

        string? format = access.Table.DataSourceFormat;
        if (format is null)
            throw new CatalogException("Data source format is missing from Unity Catalog response");
        if (!string.Equals(format, UnityDataSourceFormats.Delta, StringComparison.OrdinalIgnoreCase))
            throw new CatalogException($"Unsupported data source format: {format}");

        LazyFrameHandle lf = await ScanDeltaAsync(
            access.Location,
            version,
            asOf,
            nRows,
            parallel,
            lowMemory,
            useStatistics,
            rechunk,
            cache,
            rowIndexName,
            rowIndexOffset,
            includePathColumn,
            schema,
            cloudProvider,
            cloudRetries,
            cloudRetryTimeoutMs,
            cloudRetryInitBackoffMs,
            cloudRetryMaxBackoffMs,
            cloudCacheTtl,
            cloudKeys,
            cloudValues,
            rowIdColumn,
            rowCommitVersionColumn,
            variantAsJson,
            rowFilter,
            scannedFiles,
            async, cancellationToken).ConfigureAwait(false);
        // Scanned again through the catalog (its credentials, its scope for a catalog-managed table) at the same version.
        if (lf.DeltaOrigin is { } origin)
        {
            SchemaHandle? ownSchema = schema is null ? null : SchemaClone(schema); // the caller's is released after this call
            lf.DeltaOrigin = new Delta.DeltaScanOrigin(origin.Version, (filter, scanned) => ScanCatalogTable(handle, catalogName, schemaName,
                tableName, origin.Version, null, nRows, parallel, lowMemory, useStatistics, rechunk, cache, rowIndexName,
                rowIndexOffset, includePathColumn, ownSchema, cloudProvider,
                cloudRetries, cloudRetryTimeoutMs, cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, givenKeys, givenValues,
                rowIdColumn, rowCommitVersionColumn, variantAsJson, filter, scanned));
        }
        return lf;
    }

    public static void SinkCatalogTable
    (
        CatalogHandle handle,
        string catalogName,
        string schemaName,
        string tableName,
        LazyFrameHandle lf,
        // --- Delta Options ---
        PlDeltaSaveMode mode,
        bool canEvolve,
        // --- Partition Params ---
        SelectorHandle? partitionBy,
        bool includeKeys,
        bool keysPreGrouped,
        nuint maxRowsPerFile,
        ulong approxBytesPerFile,

        // --- Parquet Options ---
        PlParquetCompression compression,
        int compressionLevel,
        bool statistics,
        nuint rowGroupSize,
        nuint dataPageSize,
        int compatLevel,

        // --- Unified Options ---
        bool maintainOrder,
        PlSyncOnClose syncOnClose,
        bool mkdir,

        // --- Cloud Params ---
        PlCloudProvider cloudProvider,
        nuint cloudRetries,
        ulong cloudRetryTimeoutMs,
        ulong cloudRetryInitBackoffMs,
        ulong cloudRetryMaxBackoffMs,
        ulong cloudCacheTtl,
        string[]? cloudKeys,
        string[]? cloudValues,
        string[]? clusterBy = null) =>
        DualMode.Sync(SinkCatalogTableAsync(handle, catalogName, schemaName, tableName, lf, mode, canEvolve, partitionBy, includeKeys, keysPreGrouped,
            maxRowsPerFile, approxBytesPerFile, compression, compressionLevel, statistics, rowGroupSize, dataPageSize, compatLevel, maintainOrder,
            syncOnClose, mkdir, cloudProvider, cloudRetries, cloudRetryTimeoutMs, cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl,
                cloudKeys, cloudValues, clusterBy, async: false, default));

    /// <inheritdoc cref="SinkCatalogTable"/>
    /// <remarks>
    /// Asynchronously (<paramref name="async"/>): catalog calls, the log read and the commit awaited, the engine's
    /// streaming of the files on a thread of its own; cancelled until the commit is sent (a new table's registration,
    /// once its version 0 is written, is not cancelled).
    /// </remarks>
    public static async ValueTask SinkCatalogTableAsync(
        CatalogHandle handle, string catalogName, string schemaName, string tableName, LazyFrameHandle lf, PlDeltaSaveMode mode, bool canEvolve,
        SelectorHandle? partitionBy, bool includeKeys, bool keysPreGrouped, nuint maxRowsPerFile, ulong approxBytesPerFile,
        PlParquetCompression compression, int compressionLevel, bool statistics, nuint rowGroupSize, nuint dataPageSize, int compatLevel,
        bool maintainOrder, PlSyncOnClose syncOnClose, bool mkdir, PlCloudProvider cloudProvider, nuint cloudRetries, ulong cloudRetryTimeoutMs,
            ulong cloudRetryInitBackoffMs, ulong cloudRetryMaxBackoffMs,
        ulong cloudCacheTtl, string[]? cloudKeys, string[]? cloudValues, string[]? clusterBy, bool async,
        CancellationToken cancellationToken)
    {
        string[]? callerKeys = cloudKeys, callerValues = cloudValues;
        (CatalogTable? access, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, true, cloudKeys,
            cloudValues, null, allowMissing: true, async, cancellationToken).ConfigureAwait(false);
        if (access is null)
        {
            // No such table: a managed table is created with the rows as its version 0, as Spark's CREATE TABLE AS
            // SELECT creates one through the catalog.
            StagedTable staged;
            try
            {
                staged = await StageManagedTableAsync(handle, catalogName, schemaName, tableName, null, callerKeys, callerValues, async,
                    cancellationToken).ConfigureAwait(false);
            }
            catch (CatalogException e)
            {
                throw e.Explained($"The catalog table {catalogName}.{schemaName}.{tableName} does not exist, and it could not be created: {e.Message}");
            }
            if (Kaminari.Seseragi.Lakehouse.Delta.IcebergCompat.UniformIceberg(staged.Configuration))
                throw new Kaminari.Seseragi.Lakehouse.Delta.DeltaException(
                    $"The catalog table {catalogName}.{schemaName}.{tableName} would get UniForm Iceberg, which a table gets created without rows " +
                    "(as Delta Spark's converter takes it): create it (CreateTable), then write to it.");
            await Sink(staged.Staging.Location, staged.Cloud.Keys, staged.Cloud.Values, staged.Configuration, staged.Features).ConfigureAwait(false);
            await RegisterManagedTableAsync(handle, catalogName, schemaName, tableName, staged, async).ConfigureAwait(false);
            return;
        }
        using (access.Entered()) await Sink(access.Location, cloudKeys, cloudValues, null, null).ConfigureAwait(false);

        ValueTask Sink(string location, string[]? keys, string[]? values, IReadOnlyDictionary<string, string>? configuration,
            IReadOnlyList<string>? catalogFeatures) =>
            SinkDeltaAsync(
                lf,
                location,
                mode,
                canEvolve,
                partitionBy,
                includeKeys,
                keysPreGrouped,
                maxRowsPerFile,
                approxBytesPerFile,
                compression,
                compressionLevel,
                statistics,
                rowGroupSize,
                dataPageSize,
                compatLevel,
                maintainOrder,
                syncOnClose,
                mkdir,
                cloudProvider,
                cloudRetries,
                cloudRetryTimeoutMs,
                cloudRetryInitBackoffMs,
                cloudRetryMaxBackoffMs,
                cloudCacheTtl,
                keys,
                values,
                clusterBy,
                configuration,
                catalogFeatures,
                async,
                cancellationToken);
    }

    /// <summary>Updates columns of the rows of a catalog table matching a predicate (all rows without one).</summary>
    public static void UpdateCatalogRecords(CatalogHandle handle, string catalogName, string schemaName, string tableName, ExprHandle? predicate,
        string[] columns, ExprHandle[] values, PlCloudProvider cloudProvider, nuint cloudRetries, ulong cloudRetryTimeoutMs,
            ulong cloudRetryInitBackoffMs, ulong cloudRetryMaxBackoffMs, ulong cloudCacheTtl, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(UpdateCatalogRecordsAsync(handle, catalogName, schemaName, tableName, predicate, columns, values, cloudProvider, cloudRetries,
            cloudRetryTimeoutMs, cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="UpdateCatalogRecords"/>
    public static async ValueTask UpdateCatalogRecordsAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        ExprHandle? predicate, string[] columns, ExprHandle[] values, PlCloudProvider cloudProvider, nuint cloudRetries, ulong cloudRetryTimeoutMs,
            ulong cloudRetryInitBackoffMs, ulong cloudRetryMaxBackoffMs, ulong cloudCacheTtl, string[]? cloudKeys, string[]? cloudValues, bool async,
                CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, true,
            cloudKeys, cloudValues,
            null, allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        await DeltaUpdateAsync(access.Location, predicate, columns, values, cloudProvider, cloudRetries, cloudRetryTimeoutMs,
            cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues, async, cancellationToken).ConfigureAwait(false);
    }

    public static void DeleteCatalogRecords(CatalogHandle handle, string catalogName, string schemaName, string tableName, ExprHandle predicate,
        PlCloudProvider cloudProvider, nuint cloudRetries, ulong cloudRetryTimeoutMs, ulong cloudRetryInitBackoffMs, ulong cloudRetryMaxBackoffMs,
            ulong cloudCacheTtl, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(DeleteCatalogRecordsAsync(handle, catalogName, schemaName, tableName, predicate, cloudProvider, cloudRetries,
            cloudRetryTimeoutMs, cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="DeleteCatalogRecords"/>
    public static async ValueTask DeleteCatalogRecordsAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        ExprHandle predicate, PlCloudProvider cloudProvider, nuint cloudRetries, ulong cloudRetryTimeoutMs, ulong cloudRetryInitBackoffMs,
            ulong cloudRetryMaxBackoffMs, ulong cloudCacheTtl, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, true,
            cloudKeys, cloudValues,
            null, allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        await DeltaDeleteAsync(access.Location, predicate, cloudProvider, cloudRetries, cloudRetryTimeoutMs, cloudRetryInitBackoffMs,
            cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues, async, cancellationToken).ConfigureAwait(false);
    }

    internal static void CatalogMergeOrdered(CatalogHandle handle, string catalogName, string schemaName, string tableName, LazyFrameHandle sourceLf,
        string[] mergeKeys, IReadOnlyList<Merging.MergeClause> clauses, bool can_evolve, PlCloudProvider cloudProvider, nuint cloudRetries,
            ulong cloudRetryTimeoutMs, ulong cloudRetryInitBackoffMs, ulong cloudRetryMaxBackoffMs, ulong cloudCacheTtl, string[]? cloudKeys,
                string[]? cloudValues) =>
        DualMode.Sync(CatalogMergeOrderedAsync(handle, catalogName, schemaName, tableName, sourceLf, mergeKeys, clauses, can_evolve, cloudProvider,
            cloudRetries, cloudRetryTimeoutMs, cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues, async: false,
                default));

    /// <inheritdoc cref="CatalogMergeOrdered"/>
    internal static async ValueTask CatalogMergeOrderedAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        LazyFrameHandle sourceLf, string[] mergeKeys, IReadOnlyList<Merging.MergeClause> clauses, bool can_evolve, PlCloudProvider cloudProvider,
            nuint cloudRetries, ulong cloudRetryTimeoutMs, ulong cloudRetryInitBackoffMs, ulong cloudRetryMaxBackoffMs, ulong cloudCacheTtl,
                string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, true,
            cloudKeys, cloudValues,
            null, allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        await DeltaMergeOrderedAsync(sourceLf, access.Location, mergeKeys, clauses, can_evolve, cloudProvider, cloudRetries, cloudRetryTimeoutMs,
            cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues, async, cancellationToken).ConfigureAwait(false);
    }

    public static ulong CatalogOptimize(CatalogHandle handle, string catalogName, string schemaName, string tableName, long targetSizeMb,
        string? filterJson, string[]? zOrderCols, PlCloudProvider cloudProvider, UIntPtr cloudRetries, ulong cloudRetryTimeoutMs,
            ulong cloudRetryInitBackoffMs, ulong cloudRetryMaxBackoffMs, ulong cloudCacheTtl, string[]? cloudKeys, string[]? cloudValues,
                bool full = false) =>
        DualMode.Sync(CatalogOptimizeAsync(handle, catalogName, schemaName, tableName, targetSizeMb, filterJson, zOrderCols, cloudProvider,
            cloudRetries, cloudRetryTimeoutMs, cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues, full,
                async: false, default));

    /// <inheritdoc cref="CatalogOptimize"/>
    public static async ValueTask<ulong> CatalogOptimizeAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        long targetSizeMb, string? filterJson, string[]? zOrderCols, PlCloudProvider cloudProvider, UIntPtr cloudRetries, ulong cloudRetryTimeoutMs,
            ulong cloudRetryInitBackoffMs, ulong cloudRetryMaxBackoffMs, ulong cloudCacheTtl, string[]? cloudKeys, string[]? cloudValues, bool full,
                bool async, CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, true,
            cloudKeys, cloudValues,
            "OPTIMIZE", allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        return await OptimizeAsync(access.Location, targetSizeMb, filterJson, zOrderCols, cloudProvider, cloudRetries, cloudRetryTimeoutMs,
            cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues, full, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Changes a catalog table's liquid clustering columns (empty: none).</summary>
    public static void CatalogClusterBy(CatalogHandle handle, string catalogName, string schemaName, string tableName, string[] columns,
        string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(CatalogClusterByAsync(handle, catalogName, schemaName, tableName, columns, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="CatalogClusterBy"/>
    public static async ValueTask CatalogClusterByAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        string[] columns, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, true,
            cloudKeys, cloudValues,
            null, allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        await DeltaClusterByAsync(access.Location, columns, cloudKeys, cloudValues, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Renames a column of a catalog table (column mapping needed).</summary>
    public static void CatalogRenameColumn(CatalogHandle handle, string catalogName, string schemaName, string tableName, string column,
        string newName, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(CatalogRenameColumnAsync(handle, catalogName, schemaName, tableName, column, newName, cloudKeys, cloudValues, async: false,
            default));

    /// <inheritdoc cref="CatalogRenameColumn"/>
    public static async ValueTask CatalogRenameColumnAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        string column, string newName, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, true,
            cloudKeys, cloudValues,
            "ALTER TABLE RENAME COLUMN", allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        await DeltaRenameColumnAsync(access.Location, column, newName, cloudKeys, cloudValues, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Drops columns of a catalog table in one commit (column mapping needed).</summary>
    public static void CatalogDropColumns(CatalogHandle handle, string catalogName, string schemaName, string tableName, string[] columns,
        bool ifExists, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(CatalogDropColumnsAsync(handle, catalogName, schemaName, tableName, columns, ifExists, cloudKeys, cloudValues, async: false,
            default));

    /// <inheritdoc cref="CatalogDropColumns"/>
    public static async ValueTask CatalogDropColumnsAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        string[] columns, bool ifExists, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, true,
            cloudKeys, cloudValues,
            null, allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        await DeltaDropColumnsAsync(access.Location, columns, ifExists, cloudKeys, cloudValues, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Widens the type of a column of a catalog table (type widening needed).</summary>
    public static void CatalogChangeColumnType(CatalogHandle handle, string catalogName, string schemaName, string tableName, string column,
        DataTypeHandle type, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(CatalogChangeColumnTypeAsync(handle, catalogName, schemaName, tableName, column, type, cloudKeys, cloudValues, async: false,
            default));

    /// <inheritdoc cref="CatalogChangeColumnType"/>
    public static async ValueTask CatalogChangeColumnTypeAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        string column, DataTypeHandle type, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, true,
            cloudKeys, cloudValues,
            null, allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        await DeltaChangeColumnTypeAsync(access.Location, column, type, cloudKeys, cloudValues, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Lets a column of a catalog table hold nulls.</summary>
    public static void CatalogDropColumnNotNull(CatalogHandle handle, string catalogName, string schemaName, string tableName, string column,
        string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(CatalogDropColumnNotNullAsync(handle, catalogName, schemaName, tableName, column, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="CatalogDropColumnNotNull"/>
    public static async ValueTask CatalogDropColumnNotNullAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        string column, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, true,
            cloudKeys, cloudValues,
            null, allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        await DeltaDropColumnNotNullAsync(access.Location, column, cloudKeys, cloudValues, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Sets the comment of a column of a catalog table.</summary>
    public static void CatalogSetColumnComment(CatalogHandle handle, string catalogName, string schemaName, string tableName, string column,
        string comment, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(CatalogSetColumnCommentAsync(handle, catalogName, schemaName, tableName, column, comment, cloudKeys, cloudValues, async: false,
            default));

    /// <inheritdoc cref="CatalogSetColumnComment"/>
    public static async ValueTask CatalogSetColumnCommentAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        string column, string comment, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, true,
            cloudKeys, cloudValues,
            null, allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        await DeltaSetColumnCommentAsync(access.Location, column, comment, cloudKeys, cloudValues, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Adds a CHECK constraint to a catalog table.</summary>
    public static void CatalogAddConstraint(CatalogHandle handle, string catalogName, string schemaName, string tableName, string name,
        string expression, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(CatalogAddConstraintAsync(handle, catalogName, schemaName, tableName, name, expression, cloudKeys, cloudValues, async: false,
            default));

    /// <inheritdoc cref="CatalogAddConstraint"/>
    public static async ValueTask CatalogAddConstraintAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        string name, string expression, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, true,
            cloudKeys, cloudValues,
            null, allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        await DeltaAddConstraintAsync(access.Location, name, expression, cloudKeys, cloudValues, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Drops a CHECK constraint of a catalog table.</summary>
    public static void CatalogDropConstraint(CatalogHandle handle, string catalogName, string schemaName, string tableName, string name,
        bool ifExists, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(CatalogDropConstraintAsync(handle, catalogName, schemaName, tableName, name, ifExists, cloudKeys, cloudValues, async: false,
            default));

    /// <inheritdoc cref="CatalogDropConstraint"/>
    public static async ValueTask CatalogDropConstraintAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        string name, bool ifExists, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, true,
            cloudKeys, cloudValues,
            null, allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        await DeltaDropConstraintAsync(access.Location, name, ifExists, cloudKeys, cloudValues, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Sets the default of a column of a catalog table.</summary>
    public static void CatalogSetColumnDefault(CatalogHandle handle, string catalogName, string schemaName, string tableName, string column,
        string expression, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(CatalogSetColumnDefaultAsync(handle, catalogName, schemaName, tableName, column, expression, cloudKeys, cloudValues,
            async: false, default));

    /// <inheritdoc cref="CatalogSetColumnDefault"/>
    public static async ValueTask CatalogSetColumnDefaultAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        string column, string expression, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, true,
            cloudKeys, cloudValues,
            null, allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        await DeltaSetColumnDefaultAsync(access.Location, column, expression, cloudKeys, cloudValues, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Drops the default of a column of a catalog table.</summary>
    public static void CatalogDropColumnDefault(CatalogHandle handle, string catalogName, string schemaName, string tableName, string column,
        string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(CatalogDropColumnDefaultAsync(handle, catalogName, schemaName, tableName, column, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="CatalogDropColumnDefault"/>
    public static async ValueTask CatalogDropColumnDefaultAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        string column, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, true,
            cloudKeys, cloudValues,
            null, allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        await DeltaDropColumnDefaultAsync(access.Location, column, cloudKeys, cloudValues, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Adds columns to a catalog table.</summary>
    public static void CatalogAddColumns(CatalogHandle handle, string catalogName, string schemaName, string tableName, string[] columns,
        DataTypeHandle[] types, string?[] comments, string?[] afters, bool[] firsts, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(CatalogAddColumnsAsync(handle, catalogName, schemaName, tableName, columns, types, comments, afters, firsts, cloudKeys,
            cloudValues, async: false, default));

    /// <inheritdoc cref="CatalogAddColumns"/>
    public static async ValueTask CatalogAddColumnsAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        string[] columns, DataTypeHandle[] types, string?[] comments, string?[] afters, bool[] firsts, string[]? cloudKeys, string[]? cloudValues,
            bool async, CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, true,
            cloudKeys, cloudValues,
            null, allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        await DeltaAddColumnsAsync(access.Location, columns, types, comments, afters, firsts, cloudKeys, cloudValues, async,
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Removes table properties of a catalog table.</summary>
    public static void CatalogUnsetTableProperties(CatalogHandle handle, string catalogName, string schemaName, string tableName, string[] keys,
        bool ifExists, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(CatalogUnsetTablePropertiesAsync(handle, catalogName, schemaName, tableName, keys, ifExists, cloudKeys, cloudValues,
            async: false, default));

    /// <inheritdoc cref="CatalogUnsetTableProperties"/>
    public static async ValueTask CatalogUnsetTablePropertiesAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        string[] keys, bool ifExists, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, true,
            cloudKeys, cloudValues,
            null, allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        await DeltaUnsetTablePropertiesAsync(access.Location, keys, ifExists, cloudKeys, cloudValues, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>What DESCRIBE DETAIL tells about a catalog table.</summary>
    public static Kaminari.Seseragi.Lakehouse.Delta.TableDetail CatalogTableDetail(CatalogHandle handle, string catalogName, string schemaName,
        string tableName, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(CatalogTableDetailAsync(handle, catalogName, schemaName, tableName, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="CatalogTableDetail"/>
    public static async ValueTask<Kaminari.Seseragi.Lakehouse.Delta.TableDetail> CatalogTableDetailAsync(CatalogHandle handle, string catalogName,
        string schemaName, string tableName, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, false,
            cloudKeys, cloudValues,
            null, allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        return await DeltaDetailAsync(access.Location, cloudKeys, cloudValues, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Moves a column of a catalog table.</summary>
    public static void CatalogMoveColumn(CatalogHandle handle, string catalogName, string schemaName, string tableName, string column, string? after,
        string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(CatalogMoveColumnAsync(handle, catalogName, schemaName, tableName, column, after, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="CatalogMoveColumn"/>
    public static async ValueTask CatalogMoveColumnAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        string column, string? after, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, true,
            cloudKeys, cloudValues,
            null, allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        await DeltaMoveColumnAsync(access.Location, column, after, cloudKeys, cloudValues, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Creates a catalog table. A managed table is created as Delta Spark creates one through Unity Catalog's Delta
    /// API: staged by the catalog, version 0 written at the staged location (catalog-managed, with the protocol and
    /// properties the catalog requires and the ones it suggests), then registered. An external table is registered at
    /// <paramref name="storageLocation"/> only (create its Delta table there by path).
    /// </summary>
    public static void CreateCatalogTable
    (
        CatalogHandle handle,
        string catalogName,
        string schemaName,
        string tableName,
        SchemaHandle schema,
        PlCatalogTableType tableType,
        string? storageLocation,
        string[]? partitionBy = null,
        string[]? clusterBy = null,
        string[]? propertyKeys = null,
        string[]? propertyValues = null,
        string[]? identityColumns = null,
        long[]? identityStarts = null,
        long[]? identitySteps = null,
        bool[]? identityGeneratedAlways = null,
        string[]? cloudKeys = null,
        string[]? cloudValues = null,
        string[]? generatedColumns = null,
        string[]? generationExpressions = null,
        string[]? defaultColumns = null,
        string[]? defaultExpressions = null
    ) =>
        DualMode.Sync(CreateCatalogTableAsync(handle, catalogName, schemaName, tableName, schema, tableType, storageLocation, partitionBy, clusterBy,
            propertyKeys, propertyValues, identityColumns, identityStarts, identitySteps, identityGeneratedAlways, cloudKeys, cloudValues,
                generatedColumns,
            generationExpressions, defaultColumns, defaultExpressions, async: false, default));

    /// <inheritdoc cref="CreateCatalogTable"/>
    public static async ValueTask CreateCatalogTableAsync(
        CatalogHandle handle, string catalogName, string schemaName, string tableName, SchemaHandle schema, PlCatalogTableType tableType,
        string? storageLocation, string[]? partitionBy, string[]? clusterBy, string[]? propertyKeys, string[]? propertyValues, string[]? identityColumns,
        long[]? identityStarts, long[]? identitySteps, bool[]? identityGeneratedAlways, string[]? cloudKeys, string[]? cloudValues,
        string[]? generatedColumns, string[]? generationExpressions, string[]? defaultColumns, string[]? defaultExpressions, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(handle);
        if (schema is null || schema.IsInvalid) throw new PolarsException("Schema pointer is null");

        if (tableType == PlCatalogTableType.Managed)
        {
            Dictionary<string, string>? properties = Properties(propertyKeys, propertyValues);
            List<Delta.KernelIdentityColumn> identity = IdentityColumns(identityColumns, identityStarts, identitySteps, identityGeneratedAlways);
            Kaminari.Seseragi.Lakehouse.Delta.Schema.StructType tableSchema;
            using (DataFrameHandle empty = DataFrameFromSchema(schema, 0)) tableSchema = Delta.DeltaKernelWrite.SchemaOf(empty);
            await CreateManagedTableAsync(
                handle, catalogName, schemaName, tableName, tableSchema,
                partitionBy is { Length: > 0 } ? partitionBy : null, clusterBy is { Length: > 0 } ? clusterBy : null,
                properties, identity, GeneratedColumns(generatedColumns, generationExpressions), ColumnDefaults(defaultColumns, defaultExpressions),
                cloudKeys, cloudValues, orReplace: false, async, cancellationToken).ConfigureAwait(false);
            return;
        }
        if (tableType != PlCatalogTableType.External) throw new PolarsException("Invalid table_type");
        if (partitionBy is { Length: > 0 } || clusterBy is { Length: > 0 } || propertyKeys is { Length: > 0 } || identityColumns is { Length: > 0 }
            || generatedColumns is { Length: > 0 } || defaultColumns is { Length: > 0 })
            throw new ArgumentException(
                "Partitioning, clustering, properties, identity and generated columns and column defaults are declared when a managed table is created; " +
                "for an external table, create the Delta table at its location (Delta.CreateTable), then register it.");

        ulong len = GetSchemaLen(schema);
        var columns = new List<ColumnInfo>((int)len);
        for (ulong i = 0; i < len; i++)
        {
            GetSchemaFieldAt(schema, i, out string name, out DataTypeHandle typeHandle);
            using (typeHandle)
            {
                columns.Add(ColumnInfo.Create(name, ToUnityType(typeHandle), position: (int)i));
            }
        }

        try
        {
            await handle.Client.CreateTableCore(catalogName, schemaName, tableName, UnityTableTypes.External, UnityDataSourceFormats.Delta, columns,
                storageLocation, null, null, async, cancellationToken).ConfigureAwait(false);
        }
        catch (CatalogException e)
        {
            throw e.Explained($"Failed to create table: {e.Message}");
        }
    }

    /// <summary>
    /// Creates a managed, catalog-managed table as Delta Spark does with Unity Catalog's Delta API: the name checked,
    /// the table staged, version 0 written at the staged location with the catalog's credentials (the catalog's
    /// required protocol and properties, its suggested ones the caller does not override), then the table registered
    /// with what version 0 holds.
    /// </summary>
    private static async ValueTask CreateManagedTableAsync(
        CatalogHandle handle, string catalogName, string schemaName, string tableName, Kaminari.Seseragi.Lakehouse.Delta.Schema.StructType schema,
        string[]? partitionBy, string[]? clusterBy, Dictionary<string, string>? properties, List<Delta.KernelIdentityColumn> identity,
        List<Kaminari.Seseragi.Lakehouse.Delta.DeltaGeneratedColumn> generated, List<Kaminari.Seseragi.Lakehouse.Delta.DeltaColumnDefault> defaults,
        string[]? cloudKeys, string[]? cloudValues, bool orReplace, bool async, CancellationToken cancellationToken)
    {
        try
        {
            if (await handle.Client.DeltaTableExistsCore(catalogName, schemaName, tableName, async, cancellationToken).ConfigureAwait(false))
                throw new CatalogException($"The catalog table {catalogName}.{schemaName}.{tableName} already exists.");
        }
        catch (CatalogException e)
        {
            throw e.Explained($"Failed to create the catalog table {catalogName}.{schemaName}.{tableName}: {e.Message}");
        }
        StagedTable staged = await StageManagedTableAsync(handle, catalogName, schemaName, tableName, properties, cloudKeys, cloudValues, async,
            cancellationToken).ConfigureAwait(false);
        await Delta.DeltaKernelCreate.CreateCatalogManagedAsync(
            staged.Staging.Location, schema, partitionBy, staged.Configuration, identity, staged.Cloud, clusterBy, staged.Features, generated,
                defaults, orReplace,
            async, cancellationToken).ConfigureAwait(false);
        await RegisterManagedTableAsync(handle, catalogName, schemaName, tableName, staged, async).ConfigureAwait(false);
    }

    /// <summary>
    /// Replaces a catalog table's definition, as Delta Spark's <c>REPLACE TABLE</c> through Unity Catalog (with
    /// <paramref name="orCreate"/>, <c>CREATE OR REPLACE TABLE</c>): one commit, ratified by the catalog, with the new
    /// schema, partitioning, clustering, properties and declarations, removing every row. The table keeps its id,
    /// every <c>delta.*</c> property (the given ones win) and its history; the catalog gets the new columns. Only a
    /// managed, catalog-managed table can be replaced, as in Spark; a missing one is created with
    /// <paramref name="orCreate"/>.
    /// </summary>
    public static void ReplaceCatalogTable(
        CatalogHandle handle,
        string catalogName,
        string schemaName,
        string tableName,
        SchemaHandle schema,
        string[]? partitionBy = null,
        string[]? clusterBy = null,
        string[]? propertyKeys = null,
        string[]? propertyValues = null,
        string[]? identityColumns = null,
        long[]? identityStarts = null,
        long[]? identitySteps = null,
        bool[]? identityGeneratedAlways = null,
        string[]? generatedColumns = null,
        string[]? generationExpressions = null,
        string[]? defaultColumns = null,
        string[]? defaultExpressions = null,
        bool orCreate = false,
        string[]? cloudKeys = null,
        string[]? cloudValues = null) =>
        DualMode.Sync(ReplaceCatalogTableAsync(handle, catalogName, schemaName, tableName, schema, partitionBy, clusterBy, propertyKeys, propertyValues,
            identityColumns, identityStarts, identitySteps, identityGeneratedAlways, generatedColumns, generationExpressions, defaultColumns,
            defaultExpressions, orCreate, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="ReplaceCatalogTable"/>
    public static async ValueTask ReplaceCatalogTableAsync(
        CatalogHandle handle, string catalogName, string schemaName, string tableName, SchemaHandle schema, string[]? partitionBy, string[]? clusterBy,
        string[]? propertyKeys, string[]? propertyValues, string[]? identityColumns, long[]? identityStarts, long[]? identitySteps,
        bool[]? identityGeneratedAlways, string[]? generatedColumns, string[]? generationExpressions, string[]? defaultColumns,
        string[]? defaultExpressions, bool orCreate, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(handle);
        if (schema is null || schema.IsInvalid) throw new PolarsException("Schema pointer is null");
        Dictionary<string, string>? properties = Properties(propertyKeys, propertyValues);
        List<Delta.KernelIdentityColumn> identity = IdentityColumns(identityColumns, identityStarts, identitySteps, identityGeneratedAlways);
        var generated = GeneratedColumns(generatedColumns, generationExpressions);
        var defaults = ColumnDefaults(defaultColumns, defaultExpressions);
        Kaminari.Seseragi.Lakehouse.Delta.Schema.StructType tableSchema;
        using (DataFrameHandle empty = DataFrameFromSchema(schema, 0)) tableSchema = Delta.DeltaKernelWrite.SchemaOf(empty);
        string[]? partitions = partitionBy is { Length: > 0 } ? partitionBy : null;
        string[]? clustering = clusterBy is { Length: > 0 } ? clusterBy : null;
        string name = $"{catalogName}.{schemaName}.{tableName}";

        string[]? callerKeys = cloudKeys, callerValues = cloudValues;
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, true, cloudKeys,
            cloudValues, null, allowMissing: true, async, cancellationToken).ConfigureAwait(false);
        using (CatalogTable? access = resolved?.Entered())
        {
            if (access is not null)
            {
                if (!access.IsCatalogManaged)
                    throw new Kaminari.Seseragi.Lakehouse.Delta.DeltaException(
                        $"Only a managed, catalog-managed table can be replaced; {name} is not one (Delta Spark refuses it too). " +
                        "Delete it from the catalog and create it again.");
                await Delta.DeltaKernelCreate.ReplaceAsync(
                    access.Location, tableSchema, partitions, properties, identity, Delta.CloudArgs.ForLocation(access.Location, cloudKeys, cloudValues),
                    clustering, generated, defaults, orCreate, async, cancellationToken).ConfigureAwait(false);
                return;
            }
        }
        if (!orCreate) throw new CatalogException($"The catalog table {name} does not exist; use orCreate to create it.");
        await CreateManagedTableAsync(handle, catalogName, schemaName, tableName, tableSchema, partitions, clustering, properties, identity, generated,
            defaults, callerKeys, callerValues, orReplace: true, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>A managed table the catalog staged: what its version 0 gets, and how to reach its location.</summary>
    internal sealed record StagedTable(UnityStagingTable Staging, Dictionary<string, string> Configuration, IReadOnlyList<string> Features,
        Delta.CloudArgs Cloud);

    /// <summary>
    /// Stages a managed table: the catalog's location and credentials (laid over the caller's cloud options, for
    /// writing version 0, renewed through the catalog when they expire), the properties version 0 gets (the catalog's merged with <paramref name="properties"/>) and
    /// the features the catalog asks for.
    /// </summary>
    internal static StagedTable StageManagedTable(
        CatalogHandle handle, string catalogName, string schemaName, string tableName, Dictionary<string, string>? properties,
        string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(StageManagedTableAsync(handle, catalogName, schemaName, tableName, properties, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="StageManagedTable"/>
    internal static async ValueTask<StagedTable> StageManagedTableAsync(
        CatalogHandle handle, string catalogName, string schemaName, string tableName, Dictionary<string, string>? properties,
        string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken)
    {
        UnityStagingTable staging;
        Dictionary<string, string> configuration;
        IReadOnlyList<string> features;
        try
        {
            staging = await handle.Client.CreateStagingTableCore(catalogName, schemaName, tableName, async, cancellationToken).ConfigureAwait(false);
            configuration = staging.TableProperties(properties);
            features = staging.Features();
        }
        catch (CatalogException e)
        {
            throw e.Explained($"Failed to create the catalog table {catalogName}.{schemaName}.{tableName}: {e.Message}");
        }
        var options = new Dictionary<string, string>(StringComparer.Ordinal);
        for (int i = 0; i < Math.Min(cloudKeys?.Length ?? 0, cloudValues?.Length ?? 0); i++) options[cloudKeys![i]] = cloudValues![i];
        foreach (var (key, value) in staging.Credentials.ToStorageOptions()) options[key] = value;
        // Credentials that expire are renewed while version 0 is written (a CREATE TABLE AS SELECT may outlast them).
        if (staging.Credentials.ExpiresAt is not null)
            options[HostCredentials.Key] = handle.RenewableStagingCredentials(staging.TableId, staging.Location, staging.Credentials)
                .ToString(System.Globalization.CultureInfo.InvariantCulture);
        var cloud = new Delta.CloudArgs(Keys: [.. options.Keys], Values: [.. options.Values]).WithProviderFrom(staging.Location);
        return new StagedTable(staging, configuration, features, cloud);
    }

    /// <summary>
    /// Registers a staged table with what its version 0 (written at the staged location) holds, and for a table with
    /// UniForm Iceberg the Iceberg metadata converted from it (as Delta Spark registers one); not cancelled (version 0
    /// is written: the table is the catalog's once registered).
    /// </summary>
    private static async ValueTask RegisterManagedTableAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        StagedTable staged, bool async)
    {
        string location = staged.Staging.Location;
        Delta.DeltaKernelCreate.CreatedTable created = await Delta.DeltaKernelCreate.Version0Async(location, staged.Cloud, async, CancellationToken.None)
            .ConfigureAwait(false);
        Kaminari.Seseragi.Lakehouse.Engine.IWritableFileSystem store = Delta.TableStorage.Open(location, staged.Cloud).Store;
        UniformConversion.Result? uniform = await UniformConversion.ConvertVersion0Async(store, location, async, CancellationToken.None).ConfigureAwait(false);
        try
        {
            using var request = UnityManagedTables.CreateRequest(
                tableName, location, created.Metadata, created.Protocol, created.Domains, created.Timestamp, uniform?.Metadata);
            await handle.Client.CreateDeltaTableCore(catalogName, schemaName, request.WrittenMemory, async, CancellationToken.None).ConfigureAwait(false);
        }
        catch (CatalogException e)
        {
            // Refused: the Iceberg metadata is nobody's. (Without an answer the catalog may hold it: it stays.)
            if (uniform is not null && e.StatusCode is not null) await UniformConversion.DeleteAsync(store, uniform, async).ConfigureAwait(false);
            string name = $"{catalogName}.{schemaName}.{tableName}";
            throw e.Explained(e.StatusCode is null
                ? $"Version 0 of {name} was written at {location}, but whether the catalog registered the table is not known (no answer): {e.Message}"
                : $"Version 0 of {name} was written at {location}, but the catalog did not register the table: {e.Message}");
        }
    }

    private static Dictionary<string, string>? Properties(string[]? keys, string[]? values)
    {
        if (keys is not { Length: > 0 }) return null;
        if (values is null || values.Length != keys.Length) throw new ArgumentException("Every property needs a value.", nameof(values));
        var properties = new Dictionary<string, string>(StringComparer.Ordinal);
        for (int i = 0; i < keys.Length; i++) properties[keys[i]] = values[i];
        return properties;
    }

    private static List<Delta.KernelIdentityColumn> IdentityColumns(string[]? columns, long[]? starts, long[]? steps, bool[]? generatedAlways)
    {
        List<Delta.KernelIdentityColumn> identity = [];
        for (int i = 0; i < (columns?.Length ?? 0); i++)
            identity.Add(new Delta.KernelIdentityColumn(columns![i], starts?[i] ?? 1, steps?[i] ?? 1, generatedAlways?[i] ?? true));
        return identity;
    }

    /// <summary>
    /// Maps a column type to its Unity Catalog type.
    /// </summary>
    private static UnityDataType ToUnityType(DataTypeHandle dtype)
    {
        PlDataType kind = GetDataTypeKind(dtype);
        switch (kind)
        {
            case PlDataType.Boolean: return UnityDataType.Boolean;
            case PlDataType.Int8: return UnityDataType.Byte;
            case PlDataType.Int16: return UnityDataType.Short;
            case PlDataType.Int32: return UnityDataType.Int;
            case PlDataType.Int64: return UnityDataType.Long;
            case PlDataType.Float32: return UnityDataType.Float;
            case PlDataType.Float64: return UnityDataType.Double;
            case PlDataType.Date: return UnityDataType.Date;
            case PlDataType.String: return UnityDataType.String;
            case PlDataType.Binary: return UnityDataType.Binary;
            case PlDataType.Null: return UnityDataType.Null;

            case PlDataType.Datetime:
                if (GetTimeUnit(dtype) == PlTimeUnit.Microseconds)
                {
                    return string.IsNullOrEmpty(GetTimeZone(dtype)) ? UnityDataType.TimestampNtz : UnityDataType.Timestamp;
                }
                break;

            case PlDataType.Decimal:
                GetDecimalInfo(dtype, out int precision, out int scale);
                return UnityDataType.Decimal(precision, scale);

            case PlDataType.List:
            {
                using DataTypeHandle inner = GetInnerType(dtype);
                return UnityDataType.Array(ToUnityType(inner));
            }

            case PlDataType.Map:
            {
                using DataTypeHandle keyType = GetMapKeyType(dtype);
                using DataTypeHandle valueType = GetMapValueType(dtype);
                return UnityDataType.Map(ToUnityType(keyType), ToUnityType(valueType));
            }

            case PlDataType.Struct:
            {
                ulong len = GetStructLen(dtype);
                var fields = new UnityField[len];
                for (ulong i = 0; i < len; i++)
                {
                    GetStructField(dtype, i, out string name, out DataTypeHandle fieldType);
                    using (fieldType)
                    {
                        fields[i] = new UnityField(name, ToUnityType(fieldType));
                    }
                }
                return UnityDataType.Struct(fields);
            }
        }

        throw new CatalogException($"Unsupported type for a Unity Catalog column: {GetDataTypeString(dtype)}");
    }

    public static void DeleteCatalogTable
    (
        CatalogHandle handle,
        string catalogName,
        string schemaName,
        string tableName
    ) => DualMode.Sync(DeleteCatalogTableAsync(handle, catalogName, schemaName, tableName, async: false, default));

    /// <inheritdoc cref="DeleteCatalogTable"/>
    public static async ValueTask DeleteCatalogTableAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(handle);
        try
        {
            await handle.Client.DeleteTableCore(catalogName, schemaName, tableName, async, cancellationToken).ConfigureAwait(false);
        }
        catch (CatalogException e)
        {
            throw e.Explained($"Failed to delete table: {e.Message}");
        }
    }

    public static long CatalogVacuum(CatalogHandle handle, string catalogName, string schemaName, string tableName, int retentionHours,
        bool enforceRetention, bool dryRun, bool vacuumModeFull, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(CatalogVacuumAsync(handle, catalogName, schemaName, tableName, retentionHours, enforceRetention, dryRun, vacuumModeFull,
            cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="CatalogVacuum"/>
    public static async ValueTask<long> CatalogVacuumAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        int retentionHours, bool enforceRetention, bool dryRun, bool vacuumModeFull, string[]? cloudKeys, string[]? cloudValues, bool async,
            CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, true,
            cloudKeys, cloudValues,
            "VACUUM", allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        return await VacuumAsync(access.Location, retentionHours, enforceRetention, dryRun, vacuumModeFull, cloudKeys, cloudValues, async,
            cancellationToken).ConfigureAwait(false);
    }

    public static long CatalogRestore(CatalogHandle handle, string catalogName, string schemaName, string tableName, long? version,
        DateTimeOffset? asOf, bool ignoreMissingFiles, bool protocolDowngradeAllowed, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(CatalogRestoreAsync(handle, catalogName, schemaName, tableName, version, asOf, ignoreMissingFiles, protocolDowngradeAllowed,
            cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="CatalogRestore"/>
    public static async ValueTask<long> CatalogRestoreAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        long? version, DateTimeOffset? asOf, bool ignoreMissingFiles, bool protocolDowngradeAllowed, string[]? cloudKeys, string[]? cloudValues,
            bool async, CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, true,
            cloudKeys, cloudValues,
            null, allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        return await RestoreAsync(access.Location, version, asOf, ignoreMissingFiles, protocolDowngradeAllowed, cloudKeys, cloudValues, async,
            cancellationToken).ConfigureAwait(false);
    }

    public static string CatalogHistory(CatalogHandle handle, string catalogName, string schemaName, string tableName, int limit,
        string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(CatalogHistoryAsync(handle, catalogName, schemaName, tableName, limit, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="CatalogHistory"/>
    public static async ValueTask<string> CatalogHistoryAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        int limit, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, false,
            cloudKeys, cloudValues,
            null, allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        return await HistoryAsync(access.Location, limit, cloudKeys, cloudValues, async, cancellationToken).ConfigureAwait(false);
    }

    public static void CatalogAddFeature(CatalogHandle handle, string catalogName, string schemaName, string tableName, string featureName,
        bool allowProtocolIncrease, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(CatalogAddFeatureAsync(handle, catalogName, schemaName, tableName, featureName, allowProtocolIncrease, cloudKeys, cloudValues,
            async: false, default));

    /// <inheritdoc cref="CatalogAddFeature"/>
    public static async ValueTask CatalogAddFeatureAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        string featureName, bool allowProtocolIncrease, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, true,
            cloudKeys, cloudValues,
            null, allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        await AddFeatureAsync(access.Location, featureName, allowProtocolIncrease, cloudKeys, cloudValues, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Drops a table feature of a catalog table.</summary>
    public static void CatalogDropFeature(CatalogHandle handle, string catalogName, string schemaName, string tableName, string featureName,
        string[]? cloudKeys, string[]? cloudValues, bool truncateHistory = false) =>
        DualMode.Sync(CatalogDropFeatureAsync(handle, catalogName, schemaName, tableName, featureName, cloudKeys, cloudValues, truncateHistory,
            async: false, default));

    /// <inheritdoc cref="CatalogDropFeature"/>
    public static async ValueTask CatalogDropFeatureAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        string featureName, string[]? cloudKeys, string[]? cloudValues, bool truncateHistory, bool async, CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, true,
            cloudKeys, cloudValues,
            "DROP FEATURE", allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        await DropFeatureAsync(access.Location, featureName, cloudKeys, cloudValues, truncateHistory, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Purges a catalog table (Spark's REORG … APPLY (PURGE)); returns the number of files rewritten.</summary>
    public static ulong CatalogPurge(CatalogHandle handle, string catalogName, string schemaName, string tableName, string[]? cloudKeys,
        string[]? cloudValues, string[]? filterColumns = null, string?[]? filterValues = null) =>
        DualMode.Sync(CatalogPurgeAsync(handle, catalogName, schemaName, tableName, cloudKeys, cloudValues, filterColumns, filterValues,
            async: false, default));

    /// <inheritdoc cref="CatalogPurge"/>
    public static async ValueTask<ulong> CatalogPurgeAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        string[]? cloudKeys, string[]? cloudValues, string[]? filterColumns, string?[]? filterValues, bool async, CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, true,
            cloudKeys, cloudValues,
            "REORG", allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        return await DeltaPurgeAsync(access.Location, cloudKeys, cloudValues, filterColumns, filterValues, async, cancellationToken).ConfigureAwait(false);
    }

    public static LazyFrameHandle CatalogReadCdc(CatalogHandle handle, string catalogName, string schemaName, string tableName, ulong startVersion,
        ulong endVersion, PlCloudProvider cloudProvider, nuint cloudRetries, ulong cloudRetryTimeoutMs, ulong cloudRetryInitBackoffMs,
            ulong cloudRetryMaxBackoffMs, ulong cloudCacheTtl, string[]? cloudKeys, string[]? cloudValues, bool allowSchemaChanges = false) =>
        DualMode.Sync(CatalogReadCdcAsync(handle, catalogName, schemaName, tableName, startVersion, endVersion, cloudProvider, cloudRetries,
            cloudRetryTimeoutMs, cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues, allowSchemaChanges,
                async: false, default));

    /// <inheritdoc cref="CatalogReadCdc"/>
    public static async ValueTask<LazyFrameHandle> CatalogReadCdcAsync(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        ulong startVersion, ulong endVersion, PlCloudProvider cloudProvider, nuint cloudRetries, ulong cloudRetryTimeoutMs,
            ulong cloudRetryInitBackoffMs, ulong cloudRetryMaxBackoffMs, ulong cloudCacheTtl, string[]? cloudKeys, string[]? cloudValues,
                bool allowSchemaChanges, bool async, CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, false,
            cloudKeys, cloudValues,
            null, allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        return await DeltaReadCdcAsync(access.Location, checked((long)startVersion), checked((long)endVersion), cloudProvider, cloudRetries,
            cloudRetryTimeoutMs, cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues, allowSchemaChanges, async,
                cancellationToken).ConfigureAwait(false);
    }

    public static LazyFrameHandle CatalogReadCdcByTime(CatalogHandle handle, string catalogName, string schemaName, string tableName,
        long startTimestampMs, long endTimestampMs, PlCloudProvider cloudProvider, nuint cloudRetries, ulong cloudRetryTimeoutMs,
            ulong cloudRetryInitBackoffMs, ulong cloudRetryMaxBackoffMs, ulong cloudCacheTtl, string[]? cloudKeys, string[]? cloudValues,
                bool allowSchemaChanges = false) =>
        DualMode.Sync(CatalogReadCdcByTimeAsync(handle, catalogName, schemaName, tableName, startTimestampMs, endTimestampMs, cloudProvider,
            cloudRetries, cloudRetryTimeoutMs, cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues,
                allowSchemaChanges, async: false, default));

    /// <inheritdoc cref="CatalogReadCdcByTime"/>
    public static async ValueTask<LazyFrameHandle> CatalogReadCdcByTimeAsync(CatalogHandle handle, string catalogName, string schemaName,
        string tableName, long startTimestampMs, long endTimestampMs, PlCloudProvider cloudProvider, nuint cloudRetries, ulong cloudRetryTimeoutMs,
            ulong cloudRetryInitBackoffMs, ulong cloudRetryMaxBackoffMs, ulong cloudCacheTtl, string[]? cloudKeys, string[]? cloudValues,
                bool allowSchemaChanges, bool async, CancellationToken cancellationToken)
    {
        (CatalogTable? resolved, cloudKeys, cloudValues) = await ResolveCatalogTableAsync(handle, catalogName, schemaName, tableName, false,
            cloudKeys, cloudValues,
            null, allowMissing: false, async, cancellationToken).ConfigureAwait(false);
        using CatalogTable access = resolved!.Entered();
        return await DeltaReadCdcByTimeAsync(access.Location, startTimestampMs, endTimestampMs, cloudProvider, cloudRetries, cloudRetryTimeoutMs,
            cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues, allowSchemaChanges, async,
                cancellationToken).ConfigureAwait(false);
    }
}
