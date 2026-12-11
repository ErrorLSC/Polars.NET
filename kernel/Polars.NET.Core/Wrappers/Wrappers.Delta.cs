using System.Runtime.InteropServices;
using Polars.NET.Core.Native;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Exceptions;
using Kaminari.Sazanami.Concurrency;

namespace Polars.NET.Core.Wrappers;

public readonly partial struct PolarsWrapper
{
    public static long Vacuum(
        string path,
        int retentionHours,
        bool enforceRetention,
        bool dryRun,
        bool vacuumModeFull,
        // Delta Cloud Options
        string[]? cloudKeys,
        string[]? cloudValues
    ) =>
        DualMode.Sync(VacuumAsync(path, retentionHours, enforceRetention, dryRun, vacuumModeFull, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="Vacuum"/>
    public static async ValueTask<long> VacuumAsync(
        string path, int retentionHours, bool enforceRetention, bool dryRun, bool vacuumModeFull, string[]? cloudKeys, string[]? cloudValues,
        bool async, CancellationToken cancellationToken)
    {
        // retentionHours < 0: the table's retention.
        var result = await Delta.DeltaKernelVacuum.VacuumAsync(path, retentionHours < 0 ? null : retentionHours, enforceRetention, dryRun,
            vacuumModeFull, Delta.CloudArgs.ForLocation(path, cloudKeys, cloudValues), async, cancellationToken).ConfigureAwait(false);
        return result.Files.Count;
    }
    /// <summary>Restores a table to a version or to the version current at a time (exactly one given); returns the version committed (the current one when nothing changes).</summary>
    public static long Restore(
        string path,
        long? version,
        DateTimeOffset? asOf,
        bool ignoreMissingFiles,
        bool protocolDowngradeAllowed,
        // Delta Cloud Options
        string[]? cloudKeys,
        string[]? cloudValues
    ) =>
        DualMode.Sync(RestoreAsync(path, version, asOf, ignoreMissingFiles, protocolDowngradeAllowed, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="Restore"/>
    public static async ValueTask<long> RestoreAsync(
        string path, long? version, DateTimeOffset? asOf, bool ignoreMissingFiles, bool protocolDowngradeAllowed, string[]? cloudKeys, string[]? cloudValues,
        bool async, CancellationToken cancellationToken)
    {
        var cloud = Delta.CloudArgs.ForLocation(path, cloudKeys, cloudValues);
        var result = await Delta.DeltaKernelHistory.RestoreAsync(path, version, asOf, ignoreMissingFiles, protocolDowngradeAllowed, cloud,
            async, cancellationToken).ConfigureAwait(false);
        // Nothing to restore (the table is already as the target): the current version.
        return result.Version ?? (await Delta.DeltaKernelHistory.ReadAsync(path, 1, cloud, async, cancellationToken).ConfigureAwait(false))[0].Version;
    }
    public static string History(
        string path,
        int limit,
        string[]? cloudKeys,
        string[]? cloudValues
    ) => DualMode.Sync(HistoryAsync(path, limit, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="History"/>
    public static async ValueTask<string> HistoryAsync(string path, int limit, string[]? cloudKeys, string[]? cloudValues, bool async,
        CancellationToken cancellationToken)
    {
        // limit <= 0: all commits.
        var entries = await Delta.DeltaKernelHistory.ReadAsync(path, limit < 0 ? 0 : limit, Delta.CloudArgs.ForLocation(path, cloudKeys, cloudValues),
            async, cancellationToken).ConfigureAwait(false);
        return Delta.DeltaKernelHistory.ToJson(entries, renameCollisions: true); // flattened into one row per commit
    }
    public static ulong Optimize(
        string path,
        long targetSizeMb,
        string? filterJson,
        string[]? zOrderCols,
        // Cloud Options
        PlCloudProvider cloudProvider,
        UIntPtr cloudRetries,
        ulong cloudRetryTimeoutMs,
        ulong cloudRetryInitBackoffMs,
        ulong cloudRetryMaxBackoffMs,
        ulong cloudCacheTtl,
        string[]? cloudKeys,
        string[]? cloudValues,
        bool full = false
    ) =>
        DualMode.Sync(OptimizeAsync(path, targetSizeMb, filterJson, zOrderCols, cloudProvider, cloudRetries, cloudRetryTimeoutMs, cloudRetryInitBackoffMs,
            cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues, full, async: false, default));

    /// <inheritdoc cref="Optimize"/>
    public static async ValueTask<ulong> OptimizeAsync(
        string path, long targetSizeMb, string? filterJson, string[]? zOrderCols, PlCloudProvider cloudProvider, UIntPtr cloudRetries,
        ulong cloudRetryTimeoutMs, ulong cloudRetryInitBackoffMs, ulong cloudRetryMaxBackoffMs, ulong cloudCacheTtl, string[]? cloudKeys,
        string[]? cloudValues, bool full, bool async, CancellationToken cancellationToken)
    {
        Dictionary<string, string?>? filters = null;
        if (!string.IsNullOrEmpty(filterJson))
        {
            using var doc = System.Text.Json.JsonDocument.Parse(filterJson);
            filters = new Dictionary<string, string?>(StringComparer.Ordinal);
            foreach (var property in doc.RootElement.EnumerateObject())
                filters[property.Name] = property.Value.ValueKind == System.Text.Json.JsonValueKind.Null ? null : property.Value.ToString();
        }
        var result = await Delta.DeltaKernelOptimize.OptimizeAsync(path, checked(targetSizeMb * 1024 * 1024), filters,
            zOrderCols is { Length: > 0 } ? zOrderCols : null, new Delta.CloudArgs(cloudProvider, cloudRetries, cloudRetryTimeoutMs, cloudRetryInitBackoffMs,
            cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues).WithProviderFrom(path), full, null, async, cancellationToken).ConfigureAwait(false);
        // The number of data files the optimize wrote.
        return (ulong)result.AddedFiles;
    }
    public static void AddFeature(
        string path,
        string featureName,
        bool allowProtocolIncrease,
        // Cloud Options
        string[]? cloudKeys,
        string[]? cloudValues
    ) => DualMode.Sync(AddFeatureAsync(path, featureName, allowProtocolIncrease, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="AddFeature"/>
    public static async ValueTask AddFeatureAsync(string path, string featureName, bool allowProtocolIncrease, string[]? cloudKeys, string[]? cloudValues,
        bool async, CancellationToken cancellationToken) =>
        await Delta.DeltaKernelAlter.AddFeatureAsync(path, featureName, allowProtocolIncrease, Delta.CloudArgs.ForLocation(path, cloudKeys, cloudValues),
            async, cancellationToken).ConfigureAwait(false);
    /// <summary>Drops a table feature (Spark's ALTER TABLE … DROP FEATURE [TRUNCATE HISTORY]).</summary>
    public static void DropFeature(string path, string featureName, string[]? cloudKeys, string[]? cloudValues, bool truncateHistory = false) =>
        DualMode.Sync(DropFeatureAsync(path, featureName, cloudKeys, cloudValues, truncateHistory, async: false, default));

    /// <inheritdoc cref="DropFeature"/>
    public static async ValueTask DropFeatureAsync(string path, string featureName, string[]? cloudKeys, string[]? cloudValues, bool truncateHistory,
        bool async, CancellationToken cancellationToken) =>
        await Delta.DeltaKernelAlter.DropFeatureAsync(path, featureName, Delta.CloudArgs.ForLocation(path, cloudKeys, cloudValues), truncateHistory,
            async, cancellationToken).ConfigureAwait(false);
    /// <summary>
    /// Rewrites the files with deletion vectors and the files holding dropped columns (Spark's REORG … APPLY (PURGE));
    /// returns the number of files rewritten.
    /// </summary>
    public static ulong DeltaPurge(
        string path, string[]? cloudKeys, string[]? cloudValues, string[]? filterColumns = null, string?[]? filterValues = null) =>
        DualMode.Sync(DeltaPurgeAsync(path, cloudKeys, cloudValues, filterColumns, filterValues, async: false, default));

    /// <inheritdoc cref="DeltaPurge"/>
    public static async ValueTask<ulong> DeltaPurgeAsync(
        string path, string[]? cloudKeys, string[]? cloudValues, string[]? filterColumns, string?[]? filterValues, bool async, CancellationToken cancellationToken) =>
        (ulong)((await Delta.DeltaKernelOptimize.PurgeAsync(path, Delta.CloudArgs.ForLocation(path, cloudKeys, cloudValues), Filters(filterColumns, filterValues),
            async, cancellationToken).ConfigureAwait(false))?.RemovedFiles ?? 0);

    /// <summary>
    /// Upgrades a table to an IcebergCompat version (Spark's REORG … APPLY (UPGRADE UNIFORM(ICEBERG_COMPAT_VERSION = n)));
    /// returns the number of files rewritten.
    /// </summary>
    public static ulong DeltaUpgradeUniform(string path, int icebergCompatVersion, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(DeltaUpgradeUniformAsync(path, icebergCompatVersion, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="DeltaUpgradeUniform"/>
    public static async ValueTask<ulong> DeltaUpgradeUniformAsync(
        string path, int icebergCompatVersion, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken) =>
        (ulong)await Delta.DeltaKernelAlter.UpgradeUniformAsync(path, icebergCompatVersion, Delta.CloudArgs.ForLocation(path, cloudKeys, cloudValues),
            async, cancellationToken).ConfigureAwait(false);

    /// <summary>Partition filters as columns and values side by side (a null value: the column is null); null when none.</summary>
    internal static Dictionary<string, string?>? Filters(string[]? columns, string?[]? values)
    {
        if (columns is not { Length: > 0 }) return null;
        if (values is null || values.Length != columns.Length) throw new ArgumentException("Each partition filter column needs one value.", nameof(values));
        Dictionary<string, string?> filters = new(StringComparer.Ordinal);
        for (int i = 0; i < columns.Length; i++) filters[columns[i]] = values[i];
        return filters;
    }
    /// <summary>Changes a table's liquid clustering columns (empty: none).</summary>
    public static void DeltaClusterBy(string path, string[] columns, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(DeltaClusterByAsync(path, columns, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="DeltaClusterBy"/>
    public static async ValueTask DeltaClusterByAsync(string path, string[] columns, string[]? cloudKeys, string[]? cloudValues, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(columns);
        await Delta.DeltaKernelAlter.ClusterByAsync(path, columns, Delta.CloudArgs.ForLocation(path, cloudKeys, cloudValues), async, cancellationToken).ConfigureAwait(false);
    }
    /// <summary>Renames a column of a table (column mapping needed).</summary>
    public static void DeltaRenameColumn(string path, string column, string newName, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(DeltaRenameColumnAsync(path, column, newName, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="DeltaRenameColumn"/>
    public static async ValueTask DeltaRenameColumnAsync(string path, string column, string newName, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken) =>
        await Delta.DeltaKernelAlter.RenameColumnAsync(path, column, newName, Delta.CloudArgs.ForLocation(path, cloudKeys, cloudValues), async, cancellationToken).ConfigureAwait(false);
    /// <summary>Drops columns of a table in one commit (column mapping needed).</summary>
    public static void DeltaDropColumns(string path, string[] columns, bool ifExists, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(DeltaDropColumnsAsync(path, columns, ifExists, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="DeltaDropColumns"/>
    public static async ValueTask DeltaDropColumnsAsync(string path, string[] columns, bool ifExists, string[]? cloudKeys, string[]? cloudValues, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(columns);
        await Delta.DeltaKernelAlter.DropColumnsAsync(path, columns, ifExists, Delta.CloudArgs.ForLocation(path, cloudKeys, cloudValues), async, cancellationToken).ConfigureAwait(false);
    }
    /// <summary>Widens the type of a column of a table (type widening needed).</summary>
    public static void DeltaChangeColumnType(string path, string column, DataTypeHandle type, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(DeltaChangeColumnTypeAsync(path, column, type, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="DeltaChangeColumnType"/>
    public static async ValueTask DeltaChangeColumnTypeAsync(string path, string column, DataTypeHandle type, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken) =>
        await Delta.DeltaKernelAlter.ChangeColumnTypeAsync(path, column, type, Delta.CloudArgs.ForLocation(path, cloudKeys, cloudValues), async, cancellationToken).ConfigureAwait(false);
    /// <summary>Lets a column hold nulls (ALTER COLUMN … DROP NOT NULL).</summary>
    public static void DeltaDropColumnNotNull(string path, string column, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(DeltaDropColumnNotNullAsync(path, column, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="DeltaDropColumnNotNull"/>
    public static async ValueTask DeltaDropColumnNotNullAsync(string path, string column, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken) =>
        await Delta.DeltaKernelAlter.DropNotNullAsync(path, column, Delta.CloudArgs.ForLocation(path, cloudKeys, cloudValues), async, cancellationToken).ConfigureAwait(false);
    /// <summary>Sets a column's comment (ALTER COLUMN … COMMENT).</summary>
    public static void DeltaSetColumnComment(string path, string column, string comment, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(DeltaSetColumnCommentAsync(path, column, comment, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="DeltaSetColumnComment"/>
    public static async ValueTask DeltaSetColumnCommentAsync(string path, string column, string comment, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken) =>
        await Delta.DeltaKernelAlter.SetCommentAsync(path, column, comment, Delta.CloudArgs.ForLocation(path, cloudKeys, cloudValues), async, cancellationToken).ConfigureAwait(false);
    /// <summary>Adds a CHECK constraint (ALTER TABLE … ADD CONSTRAINT), checked against the table's rows.</summary>
    public static void DeltaAddConstraint(string path, string name, string expression, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(DeltaAddConstraintAsync(path, name, expression, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="DeltaAddConstraint"/>
    public static async ValueTask DeltaAddConstraintAsync(string path, string name, string expression, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken) =>
        await Delta.DeltaKernelAlter.AddConstraintAsync(path, name, expression, Delta.CloudArgs.ForLocation(path, cloudKeys, cloudValues), async, cancellationToken).ConfigureAwait(false);
    /// <summary>Drops a CHECK constraint (ALTER TABLE … DROP CONSTRAINT [IF EXISTS]).</summary>
    public static void DeltaDropConstraint(string path, string name, bool ifExists, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(DeltaDropConstraintAsync(path, name, ifExists, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="DeltaDropConstraint"/>
    public static async ValueTask DeltaDropConstraintAsync(string path, string name, bool ifExists, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken) =>
        await Delta.DeltaKernelAlter.DropConstraintAsync(path, name, ifExists, Delta.CloudArgs.ForLocation(path, cloudKeys, cloudValues), async, cancellationToken).ConfigureAwait(false);
    /// <summary>Sets a column's default (ALTER COLUMN … SET DEFAULT).</summary>
    public static void DeltaSetColumnDefault(string path, string column, string expression, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(DeltaSetColumnDefaultAsync(path, column, expression, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="DeltaSetColumnDefault"/>
    public static async ValueTask DeltaSetColumnDefaultAsync(string path, string column, string expression, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken) =>
        await Delta.DeltaKernelAlter.SetColumnDefaultAsync(path, column, expression, Delta.CloudArgs.ForLocation(path, cloudKeys, cloudValues), async, cancellationToken).ConfigureAwait(false);
    /// <summary>Drops a column's default (ALTER COLUMN … DROP DEFAULT).</summary>
    public static void DeltaDropColumnDefault(string path, string column, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(DeltaDropColumnDefaultAsync(path, column, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="DeltaDropColumnDefault"/>
    public static async ValueTask DeltaDropColumnDefaultAsync(string path, string column, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken) =>
        await Delta.DeltaKernelAlter.DropColumnDefaultAsync(path, column, Delta.CloudArgs.ForLocation(path, cloudKeys, cloudValues), async, cancellationToken).ConfigureAwait(false);
    /// <summary>
    /// The session time zone of the Delta kernel: the zone the SQL expressions of check constraints, generated
    /// columns and column defaults read instants in, and timestamp partition values and statistics written without a
    /// zone are read in (an IANA name; UTC by default). Process-wide.
    /// </summary>
    public static string DeltaSessionTimeZone
    {
        get => Kaminari.Seseragi.Lakehouse.Delta.DeltaSession.TimeZone;
        set => Kaminari.Seseragi.Lakehouse.Delta.DeltaSession.TimeZone = value;
    }
    /// <summary>Generated columns from parallel arrays of columns and expressions.</summary>
    internal static List<Kaminari.Seseragi.Lakehouse.Delta.DeltaGeneratedColumn> GeneratedColumns(string[]? columns, string[]? expressions)
    {
        if ((columns?.Length ?? 0) != (expressions?.Length ?? 0)) throw new ArgumentException("Each generated column needs one expression.", nameof(expressions));
        return [.. (columns ?? []).Select((c, i) => new Kaminari.Seseragi.Lakehouse.Delta.DeltaGeneratedColumn(c, expressions![i]))];
    }
    /// <summary>Column defaults from parallel arrays of columns and expressions.</summary>
    internal static List<Kaminari.Seseragi.Lakehouse.Delta.DeltaColumnDefault> ColumnDefaults(string[]? columns, string[]? expressions)
    {
        if ((columns?.Length ?? 0) != (expressions?.Length ?? 0)) throw new ArgumentException("Each column default needs one expression.", nameof(expressions));
        return [.. (columns ?? []).Select((c, i) => new Kaminari.Seseragi.Lakehouse.Delta.DeltaColumnDefault(c, expressions![i]))];
    }
    /// <summary>Adds columns (ALTER TABLE … ADD COLUMNS): the arrays run in parallel; the types are borrowed.</summary>
    public static void DeltaAddColumns(
        string path, string[] columns, DataTypeHandle[] types, string?[] comments, string?[] afters, bool[] firsts,
        string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(DeltaAddColumnsAsync(path, columns, types, comments, afters, firsts, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="DeltaAddColumns"/>
    public static async ValueTask DeltaAddColumnsAsync(
        string path, string[] columns, DataTypeHandle[] types, string?[] comments, string?[] afters, bool[] firsts,
        string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(columns);
        if (types.Length != columns.Length || comments.Length != columns.Length || afters.Length != columns.Length || firsts.Length != columns.Length)
            throw new ArgumentException("Each column needs a type, a comment, a position.", nameof(types));
        Delta.KernelNewColumn[] added = [.. columns.Select((c, i) => new Delta.KernelNewColumn(c, types[i], comments[i], afters[i], firsts[i]))];
        await Delta.DeltaKernelAlter.AddColumnsAsync(path, added, Delta.CloudArgs.ForLocation(path, cloudKeys, cloudValues), async, cancellationToken).ConfigureAwait(false);
    }
    /// <summary>Removes table properties (ALTER TABLE … UNSET TBLPROPERTIES [IF EXISTS]).</summary>
    public static void DeltaUnsetTableProperties(string path, string[] keys, bool ifExists, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(DeltaUnsetTablePropertiesAsync(path, keys, ifExists, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="DeltaUnsetTableProperties"/>
    public static async ValueTask DeltaUnsetTablePropertiesAsync(string path, string[] keys, bool ifExists, string[]? cloudKeys, string[]? cloudValues,
        bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(keys);
        await Delta.DeltaKernelAlter.UnsetPropertiesAsync(path, keys, ifExists, Delta.CloudArgs.ForLocation(path, cloudKeys, cloudValues), async, cancellationToken).ConfigureAwait(false);
    }
    /// <summary>What DESCRIBE DETAIL tells about a table.</summary>
    public static Kaminari.Seseragi.Lakehouse.Delta.TableDetail DeltaDetail(string path, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(DeltaDetailAsync(path, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="DeltaDetail"/>
    public static ValueTask<Kaminari.Seseragi.Lakehouse.Delta.TableDetail> DeltaDetailAsync(string path, string[]? cloudKeys, string[]? cloudValues, bool async,
        CancellationToken cancellationToken) =>
        Delta.DeltaKernelAlter.DetailAsync(path, Delta.CloudArgs.ForLocation(path, cloudKeys, cloudValues), async, cancellationToken);
    /// <summary>Shallow-clones a table (CREATE TABLE … SHALLOW CLONE) at the latest version, a version, or the version current at a time.</summary>
    public static void DeltaClone(
        string sourcePath, string targetPath, long? version, DateTimeOffset? asOf, string[]? propertyKeys, string[]? propertyValues,
        string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(DeltaCloneAsync(sourcePath, targetPath, version, asOf, propertyKeys, propertyValues, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="DeltaClone"/>
    public static async ValueTask DeltaCloneAsync(
        string sourcePath, string targetPath, long? version, DateTimeOffset? asOf, string[]? propertyKeys, string[]? propertyValues,
        string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken) =>
        await Delta.DeltaKernelClone.CloneAsync(sourcePath, targetPath, version, asOf, Properties(propertyKeys, propertyValues),
            Delta.CloudArgs.ForLocation(sourcePath, cloudKeys, cloudValues), async, cancellationToken).ConfigureAwait(false);
    /// <summary>Converts a directory of Parquet files into a Delta table (CONVERT TO DELTA); the partition schema is borrowed.</summary>
    public static void DeltaConvertToDelta(string path, SchemaHandle? partitionSchema, bool collectStatistics, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(DeltaConvertToDeltaAsync(path, partitionSchema, collectStatistics, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="DeltaConvertToDelta"/>
    public static async ValueTask DeltaConvertToDeltaAsync(string path, SchemaHandle? partitionSchema, bool collectStatistics, string[]? cloudKeys,
        string[]? cloudValues, bool async, CancellationToken cancellationToken)
    {
        Kaminari.Seseragi.Lakehouse.Delta.Schema.StructType? partitions = null;
        if (partitionSchema is not null)
        {
            using DataFrameHandle empty = DataFrameFromSchema(partitionSchema, 0);
            partitions = Delta.DeltaKernelWrite.SchemaOf(empty);
        }
        await Delta.DeltaKernelConvert.ConvertAsync(path, partitions, collectStatistics, Delta.CloudArgs.ForLocation(path, cloudKeys, cloudValues), async, cancellationToken).ConfigureAwait(false);
    }
    /// <summary>Moves a column (ALTER COLUMN … FIRST / AFTER; after null: first).</summary>
    public static void DeltaMoveColumn(string path, string column, string? after, string[]? cloudKeys, string[]? cloudValues) =>
        DualMode.Sync(DeltaMoveColumnAsync(path, column, after, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="DeltaMoveColumn"/>
    public static async ValueTask DeltaMoveColumnAsync(string path, string column, string? after, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken) =>
        await Delta.DeltaKernelAlter.MoveColumnAsync(path, column, after, Delta.CloudArgs.ForLocation(path, cloudKeys, cloudValues), async, cancellationToken).ConfigureAwait(false);
    public static void SetTableProperties(
        string path,
        string[] propKeys,
        string[] propValues,
        bool raiseIfNotExists,
        // Cloud Options
        string[]? cloudKeys,
        string[]? cloudValues
    ) => DualMode.Sync(SetTablePropertiesAsync(path, propKeys, propValues, raiseIfNotExists, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="SetTableProperties"/>
    public static async ValueTask SetTablePropertiesAsync(string path, string[] propKeys, string[] propValues, bool raiseIfNotExists, string[]? cloudKeys,
        string[]? cloudValues, bool async, CancellationToken cancellationToken)
    {
        if (propKeys.Length != propValues.Length) throw new ArgumentException("Every property needs a value.", nameof(propValues));
        var properties = new Dictionary<string, string>(StringComparer.Ordinal);
        for (int i = 0; i < propKeys.Length; i++) properties[propKeys[i]] = propValues[i];
        await Delta.DeltaKernelAlter.SetTablePropertiesAsync(path, properties, raiseIfNotExists, Delta.CloudArgs.ForLocation(path, cloudKeys, cloudValues),
            async, cancellationToken).ConfigureAwait(false);
    }
    // ---------------------------------------------------------
    // DeltaLake
    // ---------------------------------------------------------
    public static LazyFrameHandle ScanDelta(
        string path,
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
        DualMode.Sync(ScanDeltaAsync(path, version, asOf, nRows, parallel, lowMemory, useStatistics, rechunk, cache, rowIndexName, rowIndexOffset,
            includePathColumn, schema, cloudProvider, cloudRetries, cloudRetryTimeoutMs, cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues, rowIdColumn, rowCommitVersionColumn, variantAsJson, rowFilter, scannedFiles, async: false, default));

    /// <inheritdoc cref="ScanDelta"/>
    /// <remarks>The table's log is read asynchronously when <paramref name="async"/>; the frame's runs are not concerned.</remarks>
    public static async ValueTask<LazyFrameHandle> ScanDeltaAsync(
        string path, long? version, DateTimeOffset? asOf, ulong? nRows, PlParallelStrategy parallel, bool lowMemory, bool useStatistics, bool rechunk,
        bool cache, string? rowIndexName, uint rowIndexOffset, string? includePathColumn, SchemaHandle? schema, PlCloudProvider cloudProvider, nuint cloudRetries, ulong cloudRetryTimeoutMs, ulong cloudRetryInitBackoffMs, ulong cloudRetryMaxBackoffMs,
        ulong cloudCacheTtl, string[]? cloudKeys, string[]? cloudValues,
        string? rowIdColumn, string? rowCommitVersionColumn, bool variantAsJson, Kaminari.Samidare.IR.ScalarExpr? rowFilter, Action<int>? scannedFiles,
        bool async, CancellationToken cancellationToken)
    {
        var cloud = new Delta.CloudArgs(cloudProvider, cloudRetries, cloudRetryTimeoutMs, cloudRetryInitBackoffMs,
            cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues).WithProviderFrom(path);
        var options = new Delta.KernelScanOptions(nRows, rowIndexName, rowIndexOffset, includePathColumn, parallel, lowMemory,
            useStatistics, rechunk, cache, schema, rowIdColumn, rowCommitVersionColumn, variantAsJson);
        (LazyFrameHandle lf, long read, bool castsTypes) = await Delta.DeltaKernelScan.ScanPathAsync(path, version, asOf, null, cloud, scannedFiles, options,
            rowFilter, async, cancellationToken).ConfigureAwait(false);
        // A query over this frame (LINQ) may scan it again at the same version, leaving out the files its filter rules
        // out: not when a given schema changes a column's type (the filter then reads values other than the
        // statistics describe).
        if (Delta.DeltaScanOrigin.AllowsSkipping(nRows, rowIndexName) && !castsTypes)
        {
            // The given schema is the caller's, released after this call: the origin keeps its own copy (the
            // collector releases it with the origin).
            SchemaHandle? ownSchema = schema is null ? null : SchemaClone(schema);
            lf.DeltaOrigin = new Delta.DeltaScanOrigin(read, (filter, scanned) => ScanDelta(path, read, null, nRows, parallel, lowMemory,
                useStatistics, rechunk, cache, rowIndexName, rowIndexOffset, includePathColumn, ownSchema,
                cloudProvider, cloudRetries, cloudRetryTimeoutMs, cloudRetryInitBackoffMs,
                cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues, rowIdColumn, rowCommitVersionColumn, variantAsJson,
                filter, scanned));
        }
        return lf;
    }
    public static void SinkDelta(
        LazyFrameHandle lf,
        string path,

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
        string[]? clusterBy = null,
        IReadOnlyDictionary<string, string>? configuration = null,
        IReadOnlyList<string>? catalogFeatures = null
    ) =>
        DualMode.Sync(SinkDeltaAsync(lf, path, mode, canEvolve, partitionBy, includeKeys, keysPreGrouped, maxRowsPerFile, approxBytesPerFile, compression,
            compressionLevel, statistics, rowGroupSize, dataPageSize, compatLevel, maintainOrder, syncOnClose, mkdir, cloudProvider, cloudRetries, cloudRetryTimeoutMs, cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues, clusterBy,
            configuration, catalogFeatures, async: false, default));

    /// <inheritdoc cref="SinkDelta"/>
    /// <remarks>
    /// Asynchronously (<paramref name="async"/>): the log read and the commit awaited, the engine's streaming of the files
    /// on a thread of its own; cancelled until the commit is sent (the files written are then deleted).
    /// </remarks>
    public static async ValueTask SinkDeltaAsync(
        LazyFrameHandle lf, string path, PlDeltaSaveMode mode, bool canEvolve, SelectorHandle? partitionBy, bool includeKeys, bool keysPreGrouped,
        nuint maxRowsPerFile, ulong approxBytesPerFile, PlParquetCompression compression, int compressionLevel, bool statistics, nuint rowGroupSize,
        nuint dataPageSize, int compatLevel, bool maintainOrder, PlSyncOnClose syncOnClose, bool mkdir, PlCloudProvider cloudProvider, nuint cloudRetries, ulong cloudRetryTimeoutMs, ulong cloudRetryInitBackoffMs, ulong cloudRetryMaxBackoffMs,
        ulong cloudCacheTtl, string[]? cloudKeys, string[]? cloudValues, string[]? clusterBy,
        IReadOnlyDictionary<string, string>? configuration, IReadOnlyList<string>? catalogFeatures, bool async, CancellationToken cancellationToken)
    {
        // The managed Delta kernel writes: the engine streams the files, partition columns are never written into
        // them (Delta keeps them in the log), statistics are always written (data skipping reads them), directories
        // are always created, and the Arrow compatibility level does not apply to Parquet data files.
        _ = includeKeys; _ = statistics; _ = compatLevel; _ = mkdir;
        var cloud = new Delta.CloudArgs(cloudProvider, cloudRetries, cloudRetryTimeoutMs, cloudRetryInitBackoffMs,
            cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues).WithProviderFrom(path);
        string[]? partitions = null;
        if (partitionBy is not null)
        {
            // The selector's columns, in its order, from the frame's schema.
            using LazyFrameHandle probe = LazySelect(LazyClone(lf), [SelectorToExpr(partitionBy)]);
            partitions = [.. Helpers.PolarsSchemaExtractor.GetFields(probe).Select(f => { f.Type.Dispose(); return f.Name; })];
            if (partitions.Length == 0) partitions = null;
        }
        var kernelMode = mode switch
        {
            PlDeltaSaveMode.Append => Delta.KernelWriteMode.Append,
            PlDeltaSaveMode.Overwrite => Delta.KernelWriteMode.Overwrite,
            PlDeltaSaveMode.ErrorIfExists => Delta.KernelWriteMode.ErrorIfExists,
            PlDeltaSaveMode.Ignore => Delta.KernelWriteMode.Ignore,
            _ => throw new ArgumentOutOfRangeException(nameof(mode)),
        };
        var options = new Delta.KernelWriteOptions(
            MaxRowsPerFile: maxRowsPerFile,
            ApproxBytesPerFile: approxBytesPerFile == 0 ? null : approxBytesPerFile, // 0: the table's target size
            Compression: compression,
            CompressionLevel: compressionLevel,
            RowGroupSize: (int)Math.Min(rowGroupSize, int.MaxValue),
            DataPageSize: (int)Math.Min(dataPageSize, int.MaxValue),
            KeysPreGrouped: keysPreGrouped,
            MaintainOrder: maintainOrder,
            SyncOnClose: syncOnClose);
        await Delta.DeltaKernelWrite.WriteAsync(path, lf, kernelMode, partitions, cloud, configuration, canEvolve, options,
            clusterBy is { Length: > 0 } ? clusterBy : null, catalogFeatures, async, cancellationToken).ConfigureAwait(false);
    }
    /// <summary>
    /// Creates an empty Delta table (version 0) with the schema (borrowed), partition columns, table properties,
    /// identity columns, generated columns and column defaults given: the arrays of each kind run in parallel.
    /// </summary>
    public static void DeltaCreateTable(
        string path,
        SchemaHandle schema,
        string[]? partitionBy,
        string[]? propertyKeys,
        string[]? propertyValues,
        string[]? identityColumns,
        long[]? identityStarts,
        long[]? identitySteps,
        bool[]? identityGeneratedAlways,
        PlCloudProvider cloudProvider,
        nuint cloudRetries,
        ulong cloudRetryTimeoutMs,
        ulong cloudRetryInitBackoffMs,
        ulong cloudRetryMaxBackoffMs,
        ulong cloudCacheTtl,
        string[]? cloudKeys,
        string[]? cloudValues,
        string[]? clusterBy = null,
        string[]? generatedColumns = null,
        string[]? generationExpressions = null,
        string[]? defaultColumns = null,
        string[]? defaultExpressions = null,
        bool replace = false,
        bool orCreate = false) =>
        DualMode.Sync(DeltaCreateTableAsync(path, schema, partitionBy, propertyKeys, propertyValues, identityColumns, identityStarts, identitySteps,
            identityGeneratedAlways, cloudProvider, cloudRetries, cloudRetryTimeoutMs, cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues, clusterBy, generatedColumns, generationExpressions, defaultColumns, defaultExpressions, replace,
            orCreate, async: false, default));

    /// <inheritdoc cref="DeltaCreateTable"/>
    public static async ValueTask DeltaCreateTableAsync(
        string path, SchemaHandle schema, string[]? partitionBy, string[]? propertyKeys, string[]? propertyValues, string[]? identityColumns,
        long[]? identityStarts, long[]? identitySteps, bool[]? identityGeneratedAlways, PlCloudProvider cloudProvider, nuint cloudRetries, ulong cloudRetryTimeoutMs, ulong cloudRetryInitBackoffMs, ulong cloudRetryMaxBackoffMs,
        ulong cloudCacheTtl, string[]? cloudKeys, string[]? cloudValues, string[]? clusterBy,
        string[]? generatedColumns, string[]? generationExpressions, string[]? defaultColumns, string[]? defaultExpressions, bool replace, bool orCreate,
        bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(schema);
        Dictionary<string, string>? properties = null;
        if (propertyKeys is { Length: > 0 })
        {
            if (propertyValues is null || propertyValues.Length != propertyKeys.Length)
                throw new ArgumentException("Every property needs a value.", nameof(propertyValues));
            properties = new Dictionary<string, string>(StringComparer.Ordinal);
            for (int i = 0; i < propertyKeys.Length; i++) properties[propertyKeys[i]] = propertyValues[i];
        }
        List<Delta.KernelIdentityColumn> identity = [];
        for (int i = 0; i < (identityColumns?.Length ?? 0); i++)
        {
            identity.Add(new Delta.KernelIdentityColumn(
                identityColumns![i], identityStarts?[i] ?? 1, identitySteps?[i] ?? 1, identityGeneratedAlways?[i] ?? true));
        }
        using DataFrameHandle empty = DataFrameFromSchema(schema, 0);
        var tableSchema = Delta.DeltaKernelWrite.SchemaOf(empty);
        var cloud = new Delta.CloudArgs(cloudProvider, cloudRetries, cloudRetryTimeoutMs, cloudRetryInitBackoffMs,
            cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues).WithProviderFrom(path);
        if (replace)
            await Delta.DeltaKernelCreate.ReplaceAsync(path, tableSchema, partitionBy is { Length: > 0 } ? partitionBy : null, properties, identity, cloud,
                clusterBy is { Length: > 0 } ? clusterBy : null,
                GeneratedColumns(generatedColumns, generationExpressions), ColumnDefaults(defaultColumns, defaultExpressions), orCreate, async, cancellationToken).ConfigureAwait(false);
        else
            await Delta.DeltaKernelCreate.CreateAsync(path, tableSchema, partitionBy is { Length: > 0 } ? partitionBy : null, properties, identity, cloud,
                clusterBy is { Length: > 0 } ? clusterBy : null,
                GeneratedColumns(generatedColumns, generationExpressions), ColumnDefaults(defaultColumns, defaultExpressions), async, cancellationToken).ConfigureAwait(false);
    }
    public static void DeltaDelete(
        string path,
        ExprHandle predicate,
        // Cloud Options
        PlCloudProvider cloudProvider,
        nuint cloudRetries,
        ulong cloudRetryTimeoutMs,
        ulong cloudRetryInitBackoffMs,
        ulong cloudRetryMaxBackoffMs,
        ulong cloudCacheTtl,
        string[]? cloudKeys,
        string[]? cloudValues
    ) => DualMode.Sync(DeltaDeleteAsync(path, predicate, cloudProvider, cloudRetries, cloudRetryTimeoutMs, cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="DeltaDelete"/>
    public static async ValueTask DeltaDeleteAsync(string path, ExprHandle predicate, PlCloudProvider cloudProvider, nuint cloudRetries, ulong cloudRetryTimeoutMs, ulong cloudRetryInitBackoffMs, ulong cloudRetryMaxBackoffMs,
        ulong cloudCacheTtl, string[]? cloudKeys, string[]? cloudValues, bool async,
        CancellationToken cancellationToken) =>
        await Delta.DeltaKernelDelete.DeleteAsync(path, predicate, null, new Delta.CloudArgs(cloudProvider, cloudRetries, cloudRetryTimeoutMs,
            cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues).WithProviderFrom(path), async, cancellationToken).ConfigureAwait(false);
    public static void DeltaUpdate(
        string path,
        ExprHandle? predicate,
        string[] columns,
        ExprHandle[] values,
        // Cloud Options
        PlCloudProvider cloudProvider,
        nuint cloudRetries,
        ulong cloudRetryTimeoutMs,
        ulong cloudRetryInitBackoffMs,
        ulong cloudRetryMaxBackoffMs,
        ulong cloudCacheTtl,
        string[]? cloudKeys,
        string[]? cloudValues
    ) => DualMode.Sync(DeltaUpdateAsync(path, predicate, columns, values, cloudProvider, cloudRetries, cloudRetryTimeoutMs, cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="DeltaUpdate"/>
    public static async ValueTask DeltaUpdateAsync(string path, ExprHandle? predicate, string[] columns, ExprHandle[] values, PlCloudProvider cloudProvider, nuint cloudRetries, ulong cloudRetryTimeoutMs, ulong cloudRetryInitBackoffMs, ulong cloudRetryMaxBackoffMs,
        ulong cloudCacheTtl, string[]? cloudKeys, string[]? cloudValues,
        bool async, CancellationToken cancellationToken)
    {
        if (columns.Length != values.Length)
            throw new ArgumentException("Each updated column needs one value.", nameof(values));
        var assignments = new List<(string Column, ExprHandle Value)>(columns.Length);
        for (int i = 0; i < columns.Length; i++) assignments.Add((columns[i], values[i]));
        await Delta.DeltaKernelUpdate.UpdateAsync(path, predicate, assignments, null, new Delta.CloudArgs(cloudProvider, cloudRetries, cloudRetryTimeoutMs,
            cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues).WithProviderFrom(path), async, cancellationToken).ConfigureAwait(false);
    }
    /// <summary>Merges into the Delta table at <paramref name="path"/> with <paramref name="clauses"/> in order (consumed, as the source).</summary>
    internal static void DeltaMergeOrdered(
        LazyFrameHandle sourceLf,
        string path,
        string[] mergeKeys,
        IReadOnlyList<Merging.MergeClause> clauses,
        bool can_evolve,
        // Cloud Options
        PlCloudProvider cloudProvider,
        nuint cloudRetries,
        ulong cloudRetryTimeoutMs,
        ulong cloudRetryInitBackoffMs,
        ulong cloudRetryMaxBackoffMs,
        ulong cloudCacheTtl,
        string[]? cloudKeys,
        string[]? cloudValues
    ) => DualMode.Sync(DeltaMergeOrderedAsync(sourceLf, path, mergeKeys, clauses, can_evolve, cloudProvider, cloudRetries, cloudRetryTimeoutMs, cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues, async: false, default));

    /// <inheritdoc cref="DeltaMergeOrdered"/>
    internal static async ValueTask DeltaMergeOrderedAsync(LazyFrameHandle sourceLf, string path, string[] mergeKeys, IReadOnlyList<Merging.MergeClause> clauses,
        bool canEvolve, PlCloudProvider cloudProvider, nuint cloudRetries, ulong cloudRetryTimeoutMs, ulong cloudRetryInitBackoffMs, ulong cloudRetryMaxBackoffMs,
        ulong cloudCacheTtl, string[]? cloudKeys, string[]? cloudValues, bool async, CancellationToken cancellationToken)
    {
        if (mergeKeys == null || mergeKeys.Length == 0)
        {
            throw new ArgumentException("Merge keys cannot be null or empty.", nameof(mergeKeys));
        }
        await Delta.DeltaKernelMerge.MergeAsync(path, sourceLf, mergeKeys, clauses, canEvolve, new Delta.CloudArgs(cloudProvider, cloudRetries,
            cloudRetryTimeoutMs, cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues).WithProviderFrom(path), async, cancellationToken).ConfigureAwait(false);
    }
    public static LazyFrameHandle DeltaReadCdc(
        string path,
        long startVersion,
        long endVersion,
        // Cloud Options
        PlCloudProvider cloudProvider,
        nuint cloudRetries,
        ulong cloudRetryTimeoutMs,
        ulong cloudRetryInitBackoffMs,
        ulong cloudRetryMaxBackoffMs,
        ulong cloudCacheTtl,
        string[]? cloudKeys,
        string[]? cloudValues,
        bool allowSchemaChanges = false
    ) => DualMode.Sync(DeltaReadCdcAsync(path, startVersion, endVersion, cloudProvider, cloudRetries, cloudRetryTimeoutMs, cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues, allowSchemaChanges, async: false, default));

    /// <inheritdoc cref="DeltaReadCdc"/>
    public static ValueTask<LazyFrameHandle> DeltaReadCdcAsync(string path, long startVersion, long endVersion, PlCloudProvider cloudProvider, nuint cloudRetries, ulong cloudRetryTimeoutMs, ulong cloudRetryInitBackoffMs, ulong cloudRetryMaxBackoffMs,
        ulong cloudCacheTtl, string[]? cloudKeys, string[]? cloudValues,
        bool allowSchemaChanges, bool async, CancellationToken cancellationToken) =>
        Delta.DeltaKernelScan.ReadChangeFeedAsync(path, startVersion, endVersion, true, new Delta.CloudArgs(cloudProvider, cloudRetries, cloudRetryTimeoutMs,
            cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues).WithProviderFrom(path), allowSchemaChanges, async, cancellationToken);
    public static LazyFrameHandle DeltaReadCdcByTime(
        string path,
        long startTimestampMs,
        long endTimestampMs,
        PlCloudProvider cloudProvider,
        nuint cloudRetries,
        ulong cloudRetryTimeoutMs,
        ulong cloudRetryInitBackoffMs,
        ulong cloudRetryMaxBackoffMs,
        ulong cloudCacheTtl,
        string[]? cloudKeys,
        string[]? cloudValues,
        bool allowSchemaChanges = false
    ) => DualMode.Sync(DeltaReadCdcByTimeAsync(path, startTimestampMs, endTimestampMs, cloudProvider, cloudRetries, cloudRetryTimeoutMs, cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues, allowSchemaChanges, async: false, default));

    /// <inheritdoc cref="DeltaReadCdcByTime"/>
    public static ValueTask<LazyFrameHandle> DeltaReadCdcByTimeAsync(string path, long startTimestampMs, long endTimestampMs, PlCloudProvider cloudProvider, nuint cloudRetries, ulong cloudRetryTimeoutMs, ulong cloudRetryInitBackoffMs, ulong cloudRetryMaxBackoffMs,
        ulong cloudCacheTtl, string[]? cloudKeys, string[]? cloudValues,
        bool allowSchemaChanges, bool async, CancellationToken cancellationToken) =>
        Delta.DeltaKernelScan.ReadChangeFeedAsync(path, DateTimeOffset.FromUnixTimeMilliseconds(startTimestampMs),
            DateTimeOffset.FromUnixTimeMilliseconds(endTimestampMs), true, new Delta.CloudArgs(cloudProvider, cloudRetries, cloudRetryTimeoutMs,
            cloudRetryInitBackoffMs, cloudRetryMaxBackoffMs, cloudCacheTtl, cloudKeys, cloudValues).WithProviderFrom(path), allowSchemaChanges, async,
            cancellationToken);
}