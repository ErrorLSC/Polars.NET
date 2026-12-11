using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Parquet;
using Polars.NET.Core.Exceptions;
using Kaminari.Sazanami.Concurrency;
using Polars.NET.Core.Helpers;

namespace Polars.NET.Core.Delta;

/// <summary>
/// Table properties, table features and columns of a Delta table through the managed kernel (see
/// <see cref="AlterTable"/>). The public Delta API calls it.
/// </summary>
internal static partial class DeltaKernelAlter
{
    /// <summary>Sets table properties; returns the version committed, or null when nothing changes.</summary>
    /// <param name="tablePath">The table location: a local directory or a cloud URL.</param>
    /// <param name="properties">The properties to set.</param>
    /// <param name="raiseIfNotExists">Refuse a <c>delta.</c> property Delta does not define.</param>
    /// <param name="cloud">Cloud settings for a cloud URL.</param>
    public static long? SetTableProperties(
        string tablePath, IReadOnlyDictionary<string, string> properties, bool raiseIfNotExists = false, CloudArgs? cloud = null) =>
        DualMode.Sync(SetTablePropertiesAsync(tablePath, properties, raiseIfNotExists, cloud, async: false, default));

    /// <inheritdoc cref="SetTableProperties"/>
    public static async ValueTask<long?> SetTablePropertiesAsync(string tablePath, IReadOnlyDictionary<string, string> properties, bool raiseIfNotExists, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(properties);
        if (properties.Count == 0) throw new ArgumentException("No property to set.", nameof(properties));
        return await RunAsync(tablePath, cloud, (table, a, ct) => AlterTable.SetPropertiesAsync(table.FileSystem, table.Snapshot, properties, raiseIfNotExists, null, a, ct), async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Upgrades a table to an IcebergCompat version, as Spark's <c>REORG TABLE … APPLY (UPGRADE UNIFORM(
    /// ICEBERG_COMPAT_VERSION = n))</c>: the properties first (<see cref="AlterTable.UpgradeUniformProperties"/>), then
    /// the files without the version's tag rewritten (a REORG commit: their live rows, the partition columns and field
    /// ids as the version writes them), then UniForm Iceberg turned on. Returns the number of files rewritten.
    /// </summary>
    /// <param name="tablePath">The table location: a local directory or a cloud URL.</param>
    /// <param name="version">The version: 2 (Delta upgrades to 2 only).</param>
    /// <param name="cloud">Cloud settings for a cloud URL.</param>
    public static long UpgradeUniform(string tablePath, int version, CloudArgs? cloud = null) =>
        DualMode.Sync(UpgradeUniformAsync(tablePath, version, cloud, async: false, default));

    /// <inheritdoc cref="UpgradeUniform"/>
    public static async ValueTask<long> UpgradeUniformAsync(string tablePath, int version, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        await RunAsync(tablePath, cloud, (table, a, ct) => AlterTable.UpgradeUniformPropertiesAsync(table.FileSystem, table.Snapshot, version, null, a, ct),
            async, cancellationToken).ConfigureAwait(false);
        string tag = version.ToString(System.Globalization.CultureInfo.InvariantCulture);
        DeltaOptimizeResult? rewritten = await DeltaKernelOptimize.ReorgAsync(
            tablePath, cloud, table => [.. table.Snapshot.Files.Where(f => f.Tags?.GetValueOrDefault(IcebergCompat.VersionTag) != tag)],
            128L * 1024 * 1024, "[]", async, cancellationToken).ConfigureAwait(false);
        await RunAsync(tablePath, cloud, (table, a, ct) => IcebergCompat.UniformIceberg(table.Snapshot.Metadata.Configuration)
            ? ValueTask.FromResult<long?>(null)
            : AlterTable.SetPropertiesAsync(table.FileSystem, table.Snapshot, new Dictionary<string, string> { [IcebergCompat.EnabledFormatsKey] = "iceberg" },
                refuseUnknown: true, null, a, ct), async, cancellationToken).ConfigureAwait(false);
        return rewritten?.RemovedFiles ?? 0;
    }

    /// <summary>
    /// Adds a table feature (deletion vectors, the change data feed and append-only are turned on too); returns the
    /// version committed, or null when the table has it already.
    /// </summary>
    /// <param name="tablePath">The table location: a local directory or a cloud URL.</param>
    /// <param name="feature">The feature name.</param>
    /// <param name="allowProtocolIncrease">Allow raising the table's reader or writer version.</param>
    /// <param name="cloud">Cloud settings for a cloud URL.</param>
    public static long? AddFeature(string tablePath, string feature, bool allowProtocolIncrease = true, CloudArgs? cloud = null) =>
        DualMode.Sync(AddFeatureAsync(tablePath, feature, allowProtocolIncrease, cloud, async: false, default));

    /// <inheritdoc cref="AddFeature"/>
    public static async ValueTask<long?> AddFeatureAsync(string tablePath, string feature, bool allowProtocolIncrease, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(feature);
        return await RunAsync(tablePath, cloud, (table, a, ct) => AlterTable.AddFeaturesAsync(table.FileSystem, table.Snapshot, [feature], allowProtocolIncrease, null, a, ct), async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Changes the clustering columns (liquid clustering; empty for none); returns the version committed, or null
    /// when the table was not clustered and none are given.
    /// </summary>
    /// <param name="tablePath">The table location: a local directory or a cloud URL.</param>
    /// <param name="columns">The clustering columns, dotted for nested fields; at most four.</param>
    /// <param name="cloud">Cloud settings for a cloud URL.</param>
    public static long? ClusterBy(string tablePath, IReadOnlyList<string> columns, CloudArgs? cloud = null) =>
        DualMode.Sync(ClusterByAsync(tablePath, columns, cloud, async: false, default));

    /// <inheritdoc cref="ClusterBy"/>
    public static async ValueTask<long?> ClusterByAsync(string tablePath, IReadOnlyList<string> columns, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(columns);
        return await RunAsync(tablePath, cloud, (table, a, ct) => AlterTable.ClusterByAsync(table.FileSystem, table.Snapshot, columns, null, a, ct), async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Renames a column (dotted for a nested field); returns the version committed. Needs column mapping.</summary>
    /// <param name="tablePath">The table location: a local directory or a cloud URL.</param>
    /// <param name="column">The column, dotted for a nested field (<c>element</c>, <c>key</c>, <c>value</c> inside arrays and maps).</param>
    /// <param name="newName">The new name of the column (of its last part when nested).</param>
    /// <param name="cloud">Cloud settings for a cloud URL.</param>
    public static long RenameColumn(string tablePath, string column, string newName, CloudArgs? cloud = null) =>
        DualMode.Sync(RenameColumnAsync(tablePath, column, newName, cloud, async: false, default));

    /// <inheritdoc cref="RenameColumn"/>
    public static async ValueTask<long> RenameColumnAsync(string tablePath, string column, string newName, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(column);
        ArgumentException.ThrowIfNullOrEmpty(newName);
        return (await RunAsync(tablePath, cloud, async (table, a, ct) => await AlterTable.RenameColumnAsync(table.FileSystem, table.Snapshot, column, newName, null, a, ct,
            path => DeltaConstraintCheck.RefuseDependents(table.Snapshot, path)).ConfigureAwait(false), async, cancellationToken).ConfigureAwait(false))!.Value;
    }

    /// <summary>
    /// Drops columns in one commit; returns the version committed, or null when <paramref name="ifExists"/> and none
    /// exists. Needs column mapping.
    /// </summary>
    /// <param name="tablePath">The table location: a local directory or a cloud URL.</param>
    /// <param name="columns">The columns, dotted for nested fields.</param>
    /// <param name="ifExists">Skip columns the table does not have.</param>
    /// <param name="cloud">Cloud settings for a cloud URL.</param>
    public static long? DropColumns(string tablePath, IReadOnlyList<string> columns, bool ifExists = false, CloudArgs? cloud = null) =>
        DualMode.Sync(DropColumnsAsync(tablePath, columns, ifExists, cloud, async: false, default));

    /// <inheritdoc cref="DropColumns"/>
    public static async ValueTask<long?> DropColumnsAsync(string tablePath, IReadOnlyList<string> columns, bool ifExists, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(columns);
        return await RunAsync(tablePath, cloud, (table, a, ct) => AlterTable.DropColumnsAsync(table.FileSystem, table.Snapshot, columns, ifExists, null, a, ct,
            path => DeltaConstraintCheck.RefuseDependents(table.Snapshot, path)), async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Widens a column's type to the Delta type that holds <paramref name="type"/> (the type a write of such data
    /// gives the column); returns the version committed, or null when the column has it already. Needs type widening.
    /// </summary>
    /// <param name="tablePath">The table location: a local directory or a cloud URL.</param>
    /// <param name="column">The column, dotted for a nested field (<c>element</c>, <c>key</c>, <c>value</c> inside arrays and maps).</param>
    /// <param name="type">The engine type.</param>
    /// <param name="cloud">Cloud settings for a cloud URL.</param>
    public static long? ChangeColumnType(string tablePath, string column, DataTypeHandle type, CloudArgs? cloud = null) =>
        DualMode.Sync(ChangeColumnTypeAsync(tablePath, column, type, cloud, async: false, default));

    /// <inheritdoc cref="ChangeColumnType"/>
    public static async ValueTask<long?> ChangeColumnTypeAsync(string tablePath, string column, DataTypeHandle type, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(column);
        ArgumentNullException.ThrowIfNull(type);
        Kaminari.Seseragi.Lakehouse.Delta.Schema.DeltaType deltaType = DeltaKernelWrite.DeltaTypeOf(type, column);
        return await RunAsync(tablePath, cloud, (table, a, ct) => AlterTable.ChangeColumnTypeAsync(table.FileSystem, table.Snapshot, column, deltaType, null, a, ct,
            path => DeltaConstraintCheck.RefuseDependents(table.Snapshot, path)), async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Lets a column hold nulls (Spark's <c>ALTER COLUMN … DROP NOT NULL</c>); returns the version committed.</summary>
    /// <param name="tablePath">The table location: a local directory or a cloud URL.</param>
    /// <param name="column">The column, dotted for nested fields (<c>element</c> / <c>value</c> for an array's or map's).</param>
    /// <param name="cloud">Cloud settings for a cloud URL.</param>
    public static long DropNotNull(string tablePath, string column, CloudArgs? cloud = null) =>
        DualMode.Sync(DropNotNullAsync(tablePath, column, cloud, async: false, default));

    /// <inheritdoc cref="DropNotNull"/>
    public static async ValueTask<long> DropNotNullAsync(string tablePath, string column, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(column);
        return (await RunAsync(tablePath, cloud, async (table, a, ct) => await AlterTable.DropNotNullAsync(table.FileSystem, table.Snapshot, column, null, a, ct).ConfigureAwait(false), async, cancellationToken).ConfigureAwait(false))!.Value;
    }

    /// <summary>Sets a column's comment (Spark's <c>ALTER COLUMN … COMMENT</c>); returns the version committed.</summary>
    /// <param name="tablePath">The table location: a local directory or a cloud URL.</param>
    /// <param name="column">The column, dotted for nested fields.</param>
    /// <param name="comment">The comment; empty is kept as empty.</param>
    /// <param name="cloud">Cloud settings for a cloud URL.</param>
    public static long SetComment(string tablePath, string column, string comment, CloudArgs? cloud = null) =>
        DualMode.Sync(SetCommentAsync(tablePath, column, comment, cloud, async: false, default));

    /// <inheritdoc cref="SetComment"/>
    public static async ValueTask<long> SetCommentAsync(string tablePath, string column, string comment, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(column);
        ArgumentNullException.ThrowIfNull(comment);
        return (await RunAsync(tablePath, cloud, async (table, a, ct) => await AlterTable.SetCommentAsync(table.FileSystem, table.Snapshot, column, comment, null, a, ct).ConfigureAwait(false), async, cancellationToken).ConfigureAwait(false))!.Value;
    }

    /// <summary>Moves a column (Spark's <c>ALTER COLUMN … FIRST / AFTER</c>); returns the version committed.</summary>
    /// <param name="tablePath">The table location: a local directory or a cloud URL.</param>
    /// <param name="column">The column, dotted for nested fields.</param>
    /// <param name="after">The field of the same struct to place it after (its name only); null for the first place.</param>
    /// <param name="cloud">Cloud settings for a cloud URL.</param>
    public static long MoveColumn(string tablePath, string column, string? after, CloudArgs? cloud = null) =>
        DualMode.Sync(MoveColumnAsync(tablePath, column, after, cloud, async: false, default));

    /// <inheritdoc cref="MoveColumn"/>
    public static async ValueTask<long> MoveColumnAsync(string tablePath, string column, string? after, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(column);
        return (await RunAsync(tablePath, cloud, async (table, a, ct) => await AlterTable.MoveColumnAsync(table.FileSystem, table.Snapshot, column, after, null, a, ct).ConfigureAwait(false), async, cancellationToken).ConfigureAwait(false))!.Value;
    }

    /// <summary>
    /// Drops a table feature, as Spark's <c>ALTER TABLE … DROP FEATURE</c> (see <see cref="Kaminari.Seseragi.Lakehouse.Delta.DropFeature"/>);
    /// returns the version of the commit that dropped it.
    /// </summary>
    /// <param name="tablePath">The table location: a local directory or a cloud URL.</param>
    /// <param name="feature">The feature name, any case.</param>
    /// <param name="cloud">Cloud settings for a cloud URL.</param>
    /// <param name="truncateHistory">Spark's <c>TRUNCATE HISTORY</c>: delete the history instead of protecting it.</param>
    public static long DropFeature(string tablePath, string feature, CloudArgs? cloud = null, bool truncateHistory = false) =>
        DualMode.Sync(DropFeatureAsync(tablePath, feature, cloud, truncateHistory, async: false, default));

    /// <inheritdoc cref="DropFeature"/>
    public static async ValueTask<long> DropFeatureAsync(string tablePath, string feature, CloudArgs? cloud, bool truncateHistory, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(feature);
        // The drop itself writes log files only; each data rewrite opens the table on its own, so its rollback
        // covers its own commit and never the drop's other commits.
        DmlTable table = await DmlTable.OpenAsync(tablePath, cloud, async, cancellationToken).ConfigureAwait(false);
        try
        {
            return await Kaminari.Seseragi.Lakehouse.Delta.DropFeature.RunAsync(
                table.FileSystem, (a, ct) => Snapshot.LoadAsync(table.FileSystem, null, a, ct), feature, new EngineRewriter(tablePath, cloud),
                null, truncateHistory, (version, a, ct) => Snapshot.LoadAsync(table.FileSystem, version, a, ct),
                (version, a, _) => DeltaKernelWrite.TryCheckpointAsync(table.FileSystem, tablePath, version, a), async, cancellationToken)
                .ConfigureAwait(false);
        }
        finally
        {
            await table.CloseAsync(async).ConfigureAwait(false);
        }
    }

    /// <summary>The data rewrites of a drop, through the engine; each one opens the table at its latest version.</summary>
    private sealed class EngineRewriter(string tablePath, CloudArgs? cloud) : IFeatureRewriter
    {
        public async ValueTask<long?> PurgeDeletionVectorsAsync(bool async, CancellationToken cancellationToken) =>
            (await DeltaKernelOptimize.ReorgAsync(tablePath, cloud, DeltaKernelOptimize.PurgeFiles, 128L * 1024 * 1024, "[]", async, cancellationToken)
                .ConfigureAwait(false))?.Version;

        public async ValueTask<long?> RewriteWidenedFilesAsync(bool async, CancellationToken cancellationToken) =>
            (await DeltaKernelOptimize.ReorgAsync(tablePath, cloud, Widened, 128L * 1024 * 1024, "[]", async, cancellationToken).ConfigureAwait(false))?.Version;

        /// <summary>
        /// Spark's REMOVE COLUMN MAPPING: every file rewritten under the logical column names (one by one, deleted
        /// rows left out, row ids kept), committed with the table's metadata without column mapping, as data that
        /// did not change.
        /// </summary>
        public ValueTask<long?> RemoveColumnMappingAsync(bool async, CancellationToken cancellationToken) =>
            ConflictRetry.RunAsync(RemoveColumnMappingOnceAsync, async, cancellationToken);

        private async ValueTask<long?> RemoveColumnMappingOnceAsync(bool async, CancellationToken cancellationToken)
        {
            DmlTable dml = await DmlTable.OpenAsync(tablePath, cloud, async, cancellationToken).ConfigureAwait(false);
            try
            {
                Transaction? transaction = await EngineWork.RunAsync(Rewrite, async, cancellationToken).ConfigureAwait(false);
                if (transaction is null) return null;
                long version = await transaction.CommitAsync(null, async, cancellationToken).ConfigureAwait(false);
                await DeltaKernelWrite.TryCheckpointAsync(dml.FileSystem, tablePath, version, async).ConfigureAwait(false);
                return version;
            }
            finally
            {
                await dml.CloseAsync(async).ConfigureAwait(false);
            }

            Transaction? Rewrite(CancellationToken token)
            {
                Snapshot snapshot = dml.Snapshot;
                if (snapshot.ColumnMappingMode == ColumnMappingMode.None) return null;
                var (metadata, clustering) = Kaminari.Seseragi.Lakehouse.Delta.DropFeature.WithoutColumnMapping(snapshot);
                StructType schema = StructType.Parse(metadata.SchemaString);

                var plan = new DmlPlan(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
                foreach (AddAction file in snapshot.Files)
                {
                    // Placed and given statistics as the new metadata says: without column mapping, files go back to
                    // partition directories unless the table randomizes file prefixes (as Spark).
                    foreach (AddAction add in DeltaKernelWrite.WriteFiles(
                        dml, dml.ScanFile(file), schema, plan.Now, checkNotNull: false, properties: metadata.Configuration, cancellationToken: token))
                        plan.Adds.Add(DeltaKernelOptimize.Rearranged(add));
                    plan.Remove(file, dataChange: false);
                }

                Transaction transaction = Transaction.Start(dml.FileSystem, snapshot, "REMOVE COLUMN MAPPING")
                    .ReadFiles(snapshot.Files)
                    .SetMetadata(metadata)
                    .WithMetric("numOutputBytes", plan.Adds.Sum(a => a.Size));
                if (clustering is not null) transaction.Add(clustering);
                foreach (RemoveAction remove in plan.Removes) transaction.Add(remove);
                foreach (AddAction add in plan.Adds) transaction.Add(add);
                return transaction;
            }
        }

        /// <summary>The files holding a column in a type older than the table's, found by their footers.</summary>
        private static List<AddAction> Widened(DmlTable table)
        {
            Snapshot snapshot = table.Snapshot;
            IReadOnlyList<AddAction> files = snapshot.Files;
            (long Size, ParquetMetadata Footer)[] footers = ParquetFooters.Read(table.FileSystem, [.. files.Select(f => f.DecodedPath)]);
            return [.. files.Where((_, i) => FileTypes.HasOlderTypes(snapshot.Schema, snapshot.PartitionColumns, footers[i].Footer))];
        }
    }

    /// <summary>Opens the table, makes the change (null: none committed), then a checkpoint when due; the table closed after.</summary>
    private static async ValueTask<long?> RunAsync(
        string tablePath, CloudArgs? cloud, Func<DmlTable, bool, CancellationToken, ValueTask<long?>> alter, bool async, CancellationToken cancellationToken)
    {
        DmlTable table = await DmlTable.OpenAsync(tablePath, cloud, async, cancellationToken).ConfigureAwait(false);
        try
        {
            long? version = await alter(table, async, cancellationToken).ConfigureAwait(false);
            if (version is long committed) await DeltaKernelWrite.TryCheckpointAsync(table.FileSystem, tablePath, committed, async).ConfigureAwait(false);
            return version;
        }
        finally
        {
            await table.CloseAsync(async).ConfigureAwait(false);
        }
    }
}
