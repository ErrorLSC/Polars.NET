using System.Buffers;
using System.Collections.Frozen;
using System.Globalization;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Log;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>
/// The data rewrites some features need before they can be dropped (deletion vectors purged, files rewritten in
/// their table types or under logical names). The engine layer implements them; each works on the table as it is
/// when called and returns the version it committed, or null when nothing needed rewriting.
/// </summary>
public interface IFeatureRewriter
{
    /// <summary>
    /// Spark's <c>REORG … APPLY (PURGE)</c>: rewrites every file with a deletion vector without it, and every file
    /// that still holds the data of dropped columns without them.
    /// </summary>
    ValueTask<long?> PurgeDeletionVectorsAsync(bool async, CancellationToken cancellationToken);

    /// <summary>Rewrites every file holding a column in a type older than the table's (type widening) in the table's types.</summary>
    ValueTask<long?> RewriteWidenedFilesAsync(bool async, CancellationToken cancellationToken);

    /// <summary>Rewrites every file under logical column names and commits the table without column mapping.</summary>
    ValueTask<long?> RemoveColumnMappingAsync(bool async, CancellationToken cancellationToken);
}

/// <summary>
/// Drops a table feature, as delta-spark 4.4's <c>ALTER TABLE … DROP FEATURE</c>: the feature's traces are removed
/// first (properties turned off, data rewritten), each step its own commit and each skipped when already done, so an
/// interrupted drop is finished by running it again. A writer feature then leaves the protocol in one commit. A
/// reader feature is dropped under checkpoint protection: three empty commits with a checkpoint each, then the commit
/// that drops it, adds the <c>checkpointProtection</c> writer feature and records its own version as
/// <c>delta.requireCheckpointProtectionBeforeVersion</c>, checkpointed too. Readers that lack the dropped feature then
/// never need the commits before it.
/// <para>
/// With <c>TRUNCATE HISTORY</c> (reader features and <c>checkpointProtection</c> only) the history is deleted
/// instead: a reader feature leaves the protocol once no remaining version of the log uses it, after a cleanup with
/// the shorter <c>delta.dropFeatureTruncateHistory.retentionDuration</c> (24 hours); checkpoint protection goes once
/// the history before its version is gone. When traces had to be removed, or the history is still too young, the
/// drop fails after its first steps and is run again once the retention has passed.
/// </para>
/// </summary>
public static class DropFeature
{
    /// <summary>The operation name of the commit that drops the feature, as Spark records it.</summary>
    public const string Operation = "DROP FEATURE";

    /// <summary>The operation name of the commits before the protected checkpoints, as Spark records it.</summary>
    public const string EmptyCommitOperation = "Empty Commit";

    /// <summary>How many checkpointed empty commits come before the drop of a reader feature (Spark's barrier).</summary>
    public const int BarrierCheckpoints = 3;

    private const string UnbackfillOperation = "ROW TRACKING UNBACKFILL";

    /// <summary>
    /// The features Spark can drop (its <c>RemovableFeature</c>s this kernel knows); every other one is refused, as Spark
    /// refuses it. (catalogManaged is removable in Spark, whose drop of it always fails: refused here.)
    /// </summary>
    private static readonly FrozenSet<string> Removable = ((string[])
    [
        TableFeatures.DeletionVectors, TableFeatures.TypeWidening, TableFeatures.TypeWideningPreview, TableFeatures.ColumnMapping,
        TableFeatures.V2Checkpoint, TableFeatures.VacuumProtocolCheck, TableFeatures.InCommitTimestamp, RowTracking.Feature,
        TableFeatures.DomainMetadata, TableFeatures.CheckConstraints, TableFeatures.CheckpointProtection,
    ]).ToFrozenSet(StringComparer.Ordinal);

    /// <summary>
    /// Drops the feature; returns the version of the commit that dropped it.
    /// </summary>
    /// <param name="fileSystem">The table storage.</param>
    /// <param name="latest">Loads the latest state of the table (after cleanup the log may start at a checkpoint).</param>
    /// <param name="featureName">The feature, any case.</param>
    /// <param name="rewriter">The data rewrites; needed for deletion vectors, type widening and column mapping.</param>
    /// <param name="now">The writer's clock; the current time when null.</param>
    /// <param name="truncateHistory">Spark's <c>TRUNCATE HISTORY</c>: delete the history instead of protecting it.</param>
    /// <param name="snapshotAt">Loads the table at a version (to check the oldest remaining one); <see cref="Snapshot.Load(IFileSystem, long?)"/> by default.</param>
    /// <param name="afterCommit">Called with each version the drop committed that has no checkpoint (the engine
    /// checkpoints it when the interval is due, as Spark's post-commit hook does); after each step, failed ones too.</param>
    /// <exception cref="DeltaException">The feature is not in the protocol, cannot be dropped, or something depends on
    /// it; with <paramref name="truncateHistory"/>, also when the history cannot be truncated yet.</exception>
    public static long Run(
        IWritableFileSystem fileSystem, Func<Snapshot> latest, string featureName, IFeatureRewriter? rewriter = null, DateTimeOffset? now = null,
        bool truncateHistory = false, Func<long, Snapshot>? snapshotAt = null, Action<long>? afterCommit = null)
    {
        ArgumentNullException.ThrowIfNull(latest);
        return DualMode.Sync(RunAsync(
            fileSystem, (_, _) => ValueTask.FromResult(latest()), featureName, rewriter, now, truncateHistory,
            snapshotAt is null ? null : (v, _, _) => ValueTask.FromResult(snapshotAt(v)),
            afterCommit is null ? null : (v, _, _) =>
            {
                afterCommit(v);
                return ValueTask.CompletedTask;
            },
            async: false, default));
    }

    /// <inheritdoc cref="Run"/>
    /// <param name="fileSystem">The table storage.</param>
    /// <param name="latest">Loads the latest state of the table, in the mode it is given.</param>
    /// <param name="featureName">The feature, any case.</param>
    /// <param name="rewriter">The data rewrites; needed for deletion vectors, type widening and column mapping.</param>
    /// <param name="now">The writer's clock; the current time when null.</param>
    /// <param name="truncateHistory">Spark's <c>TRUNCATE HISTORY</c>: delete the history instead of protecting it.</param>
    /// <param name="snapshotAt">Loads the table at a version; <see cref="Snapshot.LoadAsync(IFileSystem, long?, bool, CancellationToken)"/> by default.</param>
    /// <param name="afterCommit">Called with each version the drop committed that has no checkpoint.</param>
    /// <param name="async">Whether to run asynchronously (false: on the calling thread, complete when it returns).</param>
    /// <param name="cancellationToken">Cancels the drop between its steps (each step a commit of its own).</param>
    public static async ValueTask<long> RunAsync(
        IWritableFileSystem fileSystem, Func<bool, CancellationToken, ValueTask<Snapshot>> latest, string featureName, IFeatureRewriter? rewriter,
        DateTimeOffset? now, bool truncateHistory, Func<long, bool, CancellationToken, ValueTask<Snapshot>>? snapshotAt,
        Func<long, bool, CancellationToken, ValueTask>? afterCommit, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        ArgumentNullException.ThrowIfNull(latest);
        ArgumentException.ThrowIfNullOrEmpty(featureName);

        Snapshot table = await latest(async, cancellationToken).ConfigureAwait(false);
        string feature = Validate(table, featureName, rewriter, truncateHistory);
        return await new Drop(fileSystem, latest, feature, rewriter, snapshotAt ?? ((v, a, ct) => Snapshot.LoadAsync(fileSystem, v, a, ct)), afterCommit, table.Version, now, async, cancellationToken)
            .RunAsync(truncateHistory).ConfigureAwait(false);
    }

    /// <summary>One drop: the table's storage and how its latest state is loaded, which every step of it needs.</summary>
    private sealed class Drop(
        IWritableFileSystem fileSystem, Func<bool, CancellationToken, ValueTask<Snapshot>> latest, string feature, IFeatureRewriter? rewriter,
        Func<long, bool, CancellationToken, ValueTask<Snapshot>> snapshotAt, Func<long, bool, CancellationToken, ValueTask>? afterCommit, long settled,
        DateTimeOffset? now, bool async, CancellationToken cancellationToken)
    {
        private long _settled = settled;

        public async ValueTask<long> RunAsync(bool truncateHistory)
        {
            try
            {
                return await (!truncateHistory ? DropProtectingHistoryAsync()
                    : feature == TableFeatures.CheckpointProtection ? DropCheckpointProtectionAsync()
                    : DropTruncatingHistoryAsync()).ConfigureAwait(false);
            }
            finally
            {
                // What was committed is settled whatever stopped the drop: not cancelled.
                await SettleAsync(CancellationToken.None).ConfigureAwait(false);
            }
        }

        private ValueTask<Snapshot> LatestAsync() => latest(async, cancellationToken);

        private async ValueTask CheckpointAsync() =>
            await Checkpoints.WriteAsync(fileSystem, await LatestAsync().ConfigureAwait(false), now, async, cancellationToken).ConfigureAwait(false);

        // The versions committed since the last call that have no checkpoint go to afterCommit.
        private async ValueTask SettleAsync(CancellationToken ct)
        {
            if (afterCommit is null) return;
            long version = (await latest(async, ct).ConfigureAwait(false)).Version;
            if (version <= _settled) return;
            HashSet<long> checkpointed = [.. (await LogSegment.ListLogAsync(fileSystem, null, async, ct).ConfigureAwait(false))
                .Where(f => f.IsCheckpoint && f.Version > _settled).Select(f => f.Version)];
            for (long v = _settled + 1; v <= version; v++)
                if (!checkpointed.Contains(v)) await afterCommit(v, async, ct).ConfigureAwait(false);
            _settled = version;
        }

        /// <summary>Commits the drop as the version after <paramref name="table"/>'s; null where another commit took it.</summary>
        private async ValueTask<long?> TryCommitAsync(Snapshot table, bool truncateHistory, bool protect)
        {
            Transaction drop = Transaction.Start(fileSystem, table, Operation)
                .WithParameter("featureName", feature)
                .WithParameter("truncateHistory", truncateHistory)
                .SetProtocol(TableFeatures.WithoutFeature(table.Protocol, feature, protect))
                .SetMetadata(DroppedMetadata(table.Metadata, feature, protect ? table.Version + 1 : null));
            if (feature == RowTracking.Feature && table.DomainMetadata.TryGetValue(RowTracking.Domain, out DomainMetadataAction? ids) && !ids.Removed)
                drop.Add(new DomainMetadataAction { Domain = ids.Domain, Configuration = ids.Configuration, Removed = true });
            try
            {
                return await drop.CommitAsync(now, 0, async, cancellationToken).ConfigureAwait(false);
            }
            catch (DeltaCommitConflictException)
            {
                return null;
            }
        }

        private DeltaException KeptCommitting() => new($"The table feature '{feature}' could not be dropped: other writers kept committing.");

        /// <summary>The drop without history truncation: a reader feature under checkpoint protection.</summary>
        private async ValueTask<long> DropProtectingHistoryAsync()
        {
            Snapshot table;
            bool protect = TableFeatures.IsReaderWriterFeature(feature);

            // Traces can come back while the drop runs (a writer that read the table before a property was turned off):
            // the drop commit is then refused and the traces removed again.
            for (int attempt = 0; attempt < 5; attempt++)
            {
                await RemoveTracesAsync().ConfigureAwait(false);
                await SettleAsync(cancellationToken).ConfigureAwait(false);
                if (protect)
                {
                    for (int i = 0; i < BarrierCheckpoints; i++) await EmptyCommitWithCheckpointAsync().ConfigureAwait(false); // a barrier: must exist, so failures are not swallowed
                }

                // The drop commits at exactly the version after the state it checked: its protection boundary is its own
                // version, and nothing may slip in between the check and the commit.
                for (int retry = 0; retry < 10; retry++)
                {
                    table = await LatestAsync().ConfigureAwait(false);
                    if (Traces(table, feature) is not null) break; // back to removing them
                    if (await TryCommitAsync(table, truncateHistory: false, protect).ConfigureAwait(false) is not long version) continue; // check again on the new state
                    if (protect) await CheckpointAsync().ConfigureAwait(false);
                    return version;
                }
            }
            throw new DeltaException($"The table feature '{feature}' could not be dropped: other writers kept bringing back its traces.");
        }

        /// <summary>
        /// Spark's drop of a reader feature with history truncation: traces removed; an empty commit with a checkpoint
        /// (every run, so the history can later be cut at a version without the feature); if traces had to be removed,
        /// a failure asking to wait for the retention. Otherwise the log is cleaned up with the truncation retention and,
        /// when no remaining version uses the feature, it leaves the protocol (no checkpoint protection added).
        /// </summary>
        private async ValueTask<long> DropTruncatingHistoryAsync()
        {
            bool removed = Traces(await LatestAsync().ConfigureAwait(false), feature) is not null;
            await RemoveTracesAsync().ConfigureAwait(false);
            await SettleAsync(cancellationToken).ConfigureAwait(false);
            await EmptyCommitWithCheckpointAsync().ConfigureAwait(false);
            Snapshot table = await LatestAsync().ConfigureAwait(false);
            if (removed)
                throw new DeltaException(
                    $"Dropping {feature} was partially successful. The feature is now no longer used in the current version of the table. However, " +
                    "the feature is still present in historical versions of the table, and cannot be dropped from the table protocol until these " +
                    $"have expired. Wait for the TRUNCATE HISTORY retention period ({LogCleanup.TruncateHistoryRetentionKey} = " +
                    $"{Retention(table.Metadata)}) to pass and run the drop with truncateHistory again.");

            for (int retry = 0; retry < 10; retry++)
            {
                if (Traces(table, feature) is not null)
                    throw new DeltaException("Cannot drop the feature because a concurrent transaction modified the table. Please try the operation again.");
                await LogCleanup.TruncateAsync(fileSystem, table, now, async, cancellationToken).ConfigureAwait(false);
                if (await HistoryUsesAsync(table.Version).ConfigureAwait(false))
                    throw new DeltaException(
                        $"Cannot drop {feature} because the Delta log contains historical versions that use the feature. Wait for the TRUNCATE " +
                        $"HISTORY retention period ({LogCleanup.TruncateHistoryRetentionKey} = {Retention(table.Metadata)}) to pass since the " +
                        "feature was last active, and run the drop with truncateHistory again.");
                if (await TryCommitAsync(table, truncateHistory: true, protect: false).ConfigureAwait(false) is long version) return version;
                table = await LatestAsync().ConfigureAwait(false); // check the new state again
            }
            throw KeptCommitting();
        }

        /// <summary>
        /// Spark's drop of <c>checkpointProtection</c> (only with history truncation): unless the history before the
        /// protected version is already gone, an empty commit with a checkpoint and a cleanup with the truncation
        /// retention, failing when that does not reach the protected version; then the property is unset (committed even
        /// when absent, as Spark does) and the feature leaves the protocol.
        /// </summary>
        private async ValueTask<long> DropCheckpointProtectionAsync()
        {
            Snapshot table = await LatestAsync().ConfigureAwait(false);
            if (!await HistoryBeforeBoundaryTruncatedAsync(table).ConfigureAwait(false))
            {
                await EmptyCommitWithCheckpointAsync().ConfigureAwait(false);
                await LogCleanup.TruncateAsync(fileSystem, await LatestAsync().ConfigureAwait(false), now, async, cancellationToken).ConfigureAwait(false);
                if (!await HistoryBeforeBoundaryTruncatedAsync(table).ConfigureAwait(false))
                    throw new DeltaException(
                        "The operation did not succeed because there are still traces of dropped features in the table history. " +
                        "CheckpointProtection cannot be dropped until these historical versions have expired: wait for the TRUNCATE HISTORY " +
                        $"retention period ({LogCleanup.TruncateHistoryRetentionKey} = {Retention(table.Metadata)}) to pass and run the drop again.");
            }
            await UnsetAsync(await LatestAsync().ConfigureAwait(false), TableFeatures.RequireCheckpointProtectionBeforeVersionKey).ConfigureAwait(false);
            await SettleAsync(cancellationToken).ConfigureAwait(false);

            for (int retry = 0; retry < 10; retry++)
            {
                table = await LatestAsync().ConfigureAwait(false);
                if (table.Metadata.Configuration.ContainsKey(TableFeatures.RequireCheckpointProtectionBeforeVersionKey))
                    throw new DeltaException("Cannot drop the feature because a concurrent transaction modified the table. Please try the operation again.");
                if (await TryCommitAsync(table, truncateHistory: true, protect: false).ConfigureAwait(false) is long version) return version;
            }
            throw KeptCommitting();
        }

        private async ValueTask EmptyCommitWithCheckpointAsync()
        {
            await Transaction.Start(fileSystem, await LatestAsync().ConfigureAwait(false), EmptyCommitOperation).CommitAsync(now, async, cancellationToken).ConfigureAwait(false);
            await CheckpointAsync().ConfigureAwait(false);
        }

        /// <summary>
        /// Whether the history before the version checkpoint protection protects is gone (Spark's
        /// <c>historyPriorToCheckpointProtectionVersionIsTruncated</c>): the earliest checkpoint the table can be read
        /// from is at or after it, and no commit before it is left. True when nothing is protected.
        /// </summary>
        private async ValueTask<bool> HistoryBeforeBoundaryTruncatedAsync(Snapshot table)
        {
            long boundary = TableFeatures.CheckpointProtectionBoundary(table.Protocol, table.Metadata) ?? 0;
            if (boundary <= 0) return true;
            List<LogFile> files = await LogSegment.ListLogAsync(fileSystem, null, async, cancellationToken).ConfigureAwait(false);
            return EarliestReliableCheckpoint(files) is long earliest && earliest >= boundary
                && !files.Any(f => f.Kind == LogFileKind.Commit && f.Version < boundary);
        }

        /// <summary>
        /// Whether any remaining version uses the feature (Spark's <c>historyContainsFeature</c>): the table at the
        /// earliest version it can be read at (its files, not its tombstones) and every commit left up to
        /// <paramref name="toVersion"/>.
        /// </summary>
        private async ValueTask<bool> HistoryUsesAsync(long toVersion)
        {
            List<LogFile> files = await LogSegment.ListLogAsync(fileSystem, null, async, cancellationToken).ConfigureAwait(false);
            long earliest = EarliestReliableCheckpoint(files) ?? 0;
            Snapshot first = await snapshotAt(earliest, async, cancellationToken).ConfigureAwait(false);
            if (Uses(feature, first.Metadata) || first.Files.Any(f => Uses(feature, f))) return true;
            if (feature == TableFeatures.V2Checkpoint && files.Any(f => f.Kind == LogFileKind.V2Checkpoint && f.Version == earliest)) return true;
            foreach (LogFile commit in files.Where(f => f.Kind == LogFileKind.Commit && f.Version <= toVersion))
            {
                if (await ActionParser.ParseFileAsync(fileSystem, commit.Entry.Path, async, cancellationToken).ConfigureAwait(false) is { } actions && actions.Any(a => Uses(feature, a))) return true;
            }
            return false;
        }

        private async ValueTask RemoveTracesAsync()
        {
            Snapshot table = await LatestAsync().ConfigureAwait(false);
            switch (feature)
            {
                case TableFeatures.V2Checkpoint when Traces(table, feature) is not null:
                    await AlterTable.SetPropertiesAsync(fileSystem, table, new Dictionary<string, string> { [Checkpoints.PolicyKey] = "classic" }, true, now, async, cancellationToken).ConfigureAwait(false);
                    break;

                case TableFeatures.InCommitTimestamp when Traces(table, feature) is not null:
                {
                    // Spark: UNSET the enablement properties, leaving the flag false.
                    string[] keys = [CommitTimeline.EnablementTimestampKey, CommitTimeline.EnablementVersionKey, CommitTimeline.InCommitTimestampsKey];
                    string[] present = [.. keys.Where(table.Metadata.Configuration.ContainsKey)];
                    Dictionary<string, string> configuration = new(table.Metadata.Configuration);
                    foreach (string key in keys) configuration.Remove(key);
                    configuration[CommitTimeline.InCommitTimestampsKey] = "false";
                    await Transaction.Start(fileSystem, table, AlterTable.UnsetPropertiesOperation)
                        .WithParameter("properties", JsonText.StringArray(present))
                        .WithParameter("ifExists", true)
                        .SetMetadata(WithConfiguration(table.Metadata, configuration))
                        .CommitAsync(now, async, cancellationToken).ConfigureAwait(false);
                    break;
                }

                case RowTracking.Feature:
                {
                    if (IsTracked(table.Metadata.Configuration))
                    {
                        await AlterTable.SetPropertiesAsync(fileSystem, table,
                            new Dictionary<string, string> { [RowTracking.EnableKey] = "false", [RowTracking.SuspendedKey] = "true" }, true, now, async, cancellationToken).ConfigureAwait(false);
                        table = await LatestAsync().ConfigureAwait(false);
                    }
                    // Files keep their data; the row ids leave the log (Spark's unbackfill), the commit assigning none.
                    AddAction[] tracked = [.. table.Files.Where(HasRowIds)];
                    if (tracked.Length > 0)
                    {
                        Transaction unbackfill = Transaction.Start(fileSystem, table, UnbackfillOperation).WithParameter("batchId", "0").ReadFiles(tracked);
                        foreach (AddAction file in tracked) unbackfill.Add(WithoutRowIds(file));
                        await unbackfill.CommitAsync(now, async, cancellationToken).ConfigureAwait(false);
                    }
                    break;
                }

                case TableFeatures.DeletionVectors:
                {
                    if (TableFeatures.IsTrue(table.Metadata.Configuration, TableFeatures.EnableDeletionVectorsKey)) await UnsetAsync(table, TableFeatures.EnableDeletionVectorsKey).ConfigureAwait(false);
                    await rewriter!.PurgeDeletionVectorsAsync(async, cancellationToken).ConfigureAwait(false);
                    await TombstonesAsync(await LatestAsync().ConfigureAwait(false)).ConfigureAwait(false);
                    break;
                }

                case TableFeatures.TypeWidening or TableFeatures.TypeWideningPreview:
                {
                    if (table.Metadata.Configuration.ContainsKey(Schema.SchemaEvolution.EnableTypeWideningKey))
                        await UnsetAsync(table, Schema.SchemaEvolution.EnableTypeWideningKey).ConfigureAwait(false);
                    await rewriter!.RewriteWidenedFilesAsync(async, cancellationToken).ConfigureAwait(false);
                    await RemoveTypeChangesAsync(await LatestAsync().ConfigureAwait(false)).ConfigureAwait(false);
                    break;
                }

                case TableFeatures.ColumnMapping when Traces(table, feature) is not null:
                    await rewriter!.RemoveColumnMappingAsync(async, cancellationToken).ConfigureAwait(false);
                    break;
            }
        }

        /// <summary>Spark's UNSET TBLPROPERTIES of one property.</summary>
        private async ValueTask UnsetAsync(Snapshot table, string key)
        {
            Dictionary<string, string> configuration = new(table.Metadata.Configuration);
            configuration.Remove(key);
            await Transaction.Start(fileSystem, table, AlterTable.UnsetPropertiesOperation)
                .WithParameter("properties", JsonText.StringArray([key]))
                .WithParameter("ifExists", true)
                .SetMetadata(WithConfiguration(table.Metadata, configuration))
                .CommitAsync(now, async, cancellationToken).ConfigureAwait(false);
        }

        /// <summary>
        /// Spark's "Deletion Vector Tombstones": a remove for every deletion vector file only removed files still refer
        /// to, so that a vacuum by a client without deletion vectors (which does not see them through the removes)
        /// keeps them for the time travel the retention allows. Committed even when there are none, as Spark does.
        /// </summary>
        private async ValueTask TombstonesAsync(Snapshot table)
        {
            long at = (now ?? DateTimeOffset.UtcNow).ToUnixTimeMilliseconds();
            HashSet<string> live = [.. table.Files.Select(f => f.DeletionVector).OfType<DeletionVectorDescriptor>().Select(dv => dv.UniqueId)];
            HashSet<string> already = new(table.Tombstones.Select(r => r.Path), StringComparer.Ordinal);
            Transaction tombstones = Transaction.Start(fileSystem, table, "Deletion Vector Tombstones");
            foreach (DeletionVectorDescriptor dv in table.Tombstones.Select(r => r.DeletionVector).OfType<DeletionVectorDescriptor>()
                .Where(dv => !live.Contains(dv.UniqueId)).DistinctBy(dv => dv.UniqueId))
            {
                // Vectors in the table's own files (storage type u); inline ones have no file, absolute ones lie elsewhere.
                if (dv.StorageType != "u" || !already.Add(dv.FilePath())) continue;
                string path = dv.FilePath();
                tombstones.Add(new RemoveAction { Path = path, DeletionTimestamp = at, DataChange = false });
            }
            await tombstones.CommitAsync(now, async, cancellationToken).ConfigureAwait(false);
        }

        /// <summary>
        /// Spark's DROP FEATURE commit that only removes the <c>delta.typeChanges</c> metadata, recording the fields that
        /// had it as Spark's <c>UpdateColumnMetadata</c> does: dotted path, type name, metadata before the change.
        /// </summary>
        private async ValueTask RemoveTypeChangesAsync(Snapshot table)
        {
            string key = Schema.SchemaEvolution.TypeChangesKey;
            if (!HasTypeChanges(table.Metadata)) return;
            (string[] Path, Schema.StructField Field)[] changed = [.. table.Schema.AllFields().Where(f => f.Field.Metadata.ContainsKey(key))];
            var schema = (Schema.StructType)table.Schema.WithFields(Without);
            await Transaction.Start(fileSystem, table, Operation)
                .WithParameter("columns", "[" + string.Join(",", changed.Select(c => Schema.StructType.FieldJson(c.Field, Schema.ColumnNames.Display(c.Path), typeName: true))) + "]")
                .SetMetadata(WithSchema(table.Metadata, schema))
                .CommitAsync(now, async, cancellationToken).ConfigureAwait(false);

            Schema.StructField Without(Schema.StructField field) =>
                field.With(type: field.Type.WithFields(Without), metadata: field.Metadata.Where(kv => kv.Key != key).ToDictionary());
        }
    }

    private static string Retention(MetadataAction metadata) =>
        metadata.Configuration.TryGetValue(LogCleanup.TruncateHistoryRetentionKey, out string? text) ? text : "interval 24 hours";

    /// <summary>
    /// The earliest complete checkpoint with every later commit (Spark's <c>findEarliestReliableCheckpoint</c>):
    /// the oldest version the table can still be read at; null when there is none.
    /// </summary>
    private static long? EarliestReliableCheckpoint(List<LogFile> files)
    {
        HashSet<long> commits = [.. files.Where(f => f.Kind == LogFileKind.Commit).Select(f => f.Version)];
        long last = commits.Count == 0 ? -1 : commits.Max();
        foreach (IGrouping<long, LogFile> checkpoint in files
            .Where(f => f.IsCheckpoint)
            .GroupBy(f => f.Version).OrderBy(g => g.Key))
        {
            if (LogSegment.ChooseComplete([.. checkpoint]) is null) continue;
            bool contiguous = true;
            for (long v = checkpoint.Key + 1; v <= last && contiguous; v++) contiguous = commits.Contains(v);
            if (contiguous) return checkpoint.Key;
        }
        return null;
    }

    /// <summary>Whether an action of the log uses the feature (Spark's <c>actionUsesFeature</c>).</summary>
    private static bool Uses(string feature, DeltaAction action) => (feature, action) switch
    {
        (TableFeatures.DeletionVectors, MetadataAction m) => TableFeatures.IsTrue(m.Configuration, TableFeatures.EnableDeletionVectorsKey),
        (TableFeatures.DeletionVectors, AddAction a) => a.DeletionVector is not null,
        (TableFeatures.DeletionVectors, RemoveAction r) => r.DeletionVector is not null,
        (TableFeatures.ColumnMapping, MetadataAction m) =>
            m.Configuration.TryGetValue(TableFeatures.ColumnMappingModeKey, out string? mode) && !string.Equals(mode, "none", StringComparison.OrdinalIgnoreCase),
        (TableFeatures.TypeWidening or TableFeatures.TypeWideningPreview, MetadataAction m) =>
            HasTypeChanges(m),
        (TableFeatures.V2Checkpoint, MetadataAction m) => Is(m.Configuration, Checkpoints.PolicyKey, "v2"),
        (TableFeatures.V2Checkpoint, CheckpointMetadataAction or SidecarAction) => true,
        _ => false,
    };

    // ------------------------------------------------------------------ checks

    /// <summary>The feature's protocol name, after the checks Spark makes before it changes anything.</summary>
    private static string Validate(Snapshot table, string featureName, IFeatureRewriter? rewriter, bool truncateHistory)
    {
        string? inProtocol = TableFeatures.WriterFeaturesOf(table.Protocol).Concat(TableFeatures.ReaderFeaturesOf(table.Protocol))
            .FirstOrDefault(f => string.Equals(f, featureName, StringComparison.OrdinalIgnoreCase));
        if (inProtocol is null)
        {
            throw TableFeatures.SupportedFeatureNamed(featureName) is { } known
                ? new DeltaException($"Cannot drop {known} from this table because it is not currently present in the table's protocol.")
                : new DeltaException($"Cannot drop {featureName} because it is not a table feature this kernel knows.");
        }
        string feature = inProtocol;

        if (!Removable.Contains(feature))
            throw new DeltaException($"Cannot drop {feature} because dropping this feature is not supported.");
        if (truncateHistory && !TableFeatures.IsReaderWriterFeature(feature) && feature != TableFeatures.CheckpointProtection)
            throw new DeltaException($"Cannot drop {feature} with TRUNCATE HISTORY: the particular feature does not require history truncation.");
        if (feature == TableFeatures.CheckpointProtection && !truncateHistory)
            throw new DeltaException(
                "Could not drop the Checkpoint Protection feature. This feature can only be dropped by truncating history (TRUNCATE HISTORY): run the drop again with truncateHistory.");
        if (!TableFeatures.SupportedWriterFeatures.Contains(feature))
            throw new DeltaException($"Cannot drop {feature}: this kernel does not support the feature.");

        string[] dependents = [.. TableFeatures.WriterFeaturesOf(table.Protocol).Where(f => DependsOn(f, feature))];
        if (dependents.Length > 0)
            throw new DeltaException($"Cannot drop table feature `{feature}` because some other features ({string.Join(", ", dependents)}) in this table depend on `{feature}`.");

        return feature switch
        {
            TableFeatures.CheckConstraints when table.Metadata.Configuration.Keys
                    .Where(k => k.StartsWith(Constraints.ConfigurationPrefix, StringComparison.OrdinalIgnoreCase)).ToArray() is { Length: > 0 } keys
                => throw new DeltaException(
                    $"Cannot drop the CHECK constraints table feature: the table has check constraints ({string.Join(", ", keys.Select(k => k[Constraints.ConfigurationPrefix.Length..]))}); drop them first."),
            TableFeatures.DomainMetadata when table.DomainMetadata.Values.Any(d => !d.Removed) => throw new DeltaException(
                                $"Cannot drop domainMetadata: the table has domains ({string.Join(", ", table.DomainMetadata.Values.Where(d => !d.Removed).Select(d => d.Domain))})."),
            TableFeatures.ColumnMapping when InvalidNames(table.Schema).FirstOrDefault() is string name => throw new DeltaException(
                                $"Found invalid character(s) among ' ,;{{}}()\\n\\t=' in the column names of your schema ('{name}'): without column mapping " +
                                "the data files hold the columns under these names. Rename the columns first."),
            TableFeatures.DeletionVectors or TableFeatures.TypeWidening or TableFeatures.TypeWideningPreview or TableFeatures.ColumnMapping
                            when rewriter is null => throw new DeltaException($"Dropping {feature} rewrites data files, which needs the engine."),
            _ => feature,
        };
    }

    /// <summary>The characters Parquet column names cannot hold without column mapping (Spark's check).</summary>
    private static readonly SearchValues<char> InvalidNameCharacters = SearchValues.Create(" ,;{}()\n\t=");

    /// <summary>The field names, at any depth, that cannot name a column in a data file without column mapping.</summary>
    private static IEnumerable<string> InvalidNames(Schema.StructType schema) =>
        schema.AllFields().Select(static f => f.Field.Name).Where(static name => name.AsSpan().ContainsAny(InvalidNameCharacters));

    /// <summary>
    /// The table without column mapping, as Spark's REMOVE COLUMN MAPPING commits it: the schema without column ids
    /// and physical names, the configuration without the mapping mode and the highest column id. With the data
    /// files rewritten under the logical names, it is what that commit sets. The clustering columns, which the
    /// clustering domain names by physical names, come back under their logical names; null when the table is not
    /// clustered. (Spark leaves the domain as it was, naming columns the table no longer has, after which its own
    /// OPTIMIZE and DESCRIBE DETAIL fail on the table.)
    /// </summary>
    /// <param name="table">The table under column mapping.</param>
    public static (MetadataAction Metadata, DomainMetadataAction? Clustering) WithoutColumnMapping(Snapshot table)
    {
        ArgumentNullException.ThrowIfNull(table);
        Dictionary<string, string> configuration = new(table.Metadata.Configuration);
        configuration.Remove(TableFeatures.ColumnMappingModeKey);
        configuration.Remove(Schema.SchemaEvolution.MaxColumnIdKey);
        MetadataAction metadata = WithSchema(WithConfiguration(table.Metadata, configuration), Schema.SchemaEvolution.WithoutColumnMapping(table.Schema));
        DomainMetadataAction? clustering = Clustering.PhysicalColumns(table.DomainMetadata) is { Count: > 0 } columns
            ? Clustering.DomainFor(Clustering.Fields(table.Schema, columns).Select(string[] (path) => [.. path.Select(f => f.Name)]))
            : null;
        return (metadata, clustering);
    }

    /// <summary>Whether <paramref name="feature"/> needs <paramref name="dependency"/> in the protocol.</summary>
    private static bool DependsOn(string feature, string dependency) => (feature, dependency) switch
    {
        (RowTracking.Feature or Clustering.Feature, TableFeatures.DomainMetadata) => true,
        _ => false,
    };

    /// <summary>What still ties the table to the feature; null when nothing does.</summary>
    private static string? Traces(Snapshot table, string feature)
    {
        IReadOnlyDictionary<string, string> configuration = table.Metadata.Configuration;
        return feature switch
        {
            TableFeatures.V2Checkpoint when Is(configuration, Checkpoints.PolicyKey, "v2") => "the v2 checkpoint policy",
            TableFeatures.InCommitTimestamp when TableFeatures.IsTrue(configuration, CommitTimeline.InCommitTimestampsKey)
                || configuration.ContainsKey(CommitTimeline.EnablementVersionKey) || configuration.ContainsKey(CommitTimeline.EnablementTimestampKey) =>
                "in-commit timestamps turned on",
            RowTracking.Feature when IsTracked(configuration) =>
                "row tracking turned on",
            RowTracking.Feature when table.Files.Any(HasRowIds) => "files with row ids",
            TableFeatures.DeletionVectors when TableFeatures.IsTrue(configuration, TableFeatures.EnableDeletionVectorsKey) => "deletion vectors turned on",
            TableFeatures.DeletionVectors when table.Files.Any(f => f.DeletionVector is not null) => "files with deletion vectors",
            TableFeatures.TypeWidening or TableFeatures.TypeWideningPreview when configuration.ContainsKey(Schema.SchemaEvolution.EnableTypeWideningKey) =>
                "type widening turned on",
            TableFeatures.TypeWidening or TableFeatures.TypeWideningPreview when HasTypeChanges(table.Metadata) =>
                "type changes in the schema",
            TableFeatures.ColumnMapping when table.ColumnMappingMode != ColumnMappingMode.None => "column mapping",
            _ => null,
        };
    }

    /// <summary>Whether row tracking is not turned off: the property is not false, or ids are still given to new files.</summary>
    private static bool IsTracked(IReadOnlyDictionary<string, string> configuration) =>
        !Is(configuration, RowTracking.EnableKey, "false") || !TableFeatures.IsTrue(configuration, RowTracking.SuspendedKey);

    private static bool HasRowIds(AddAction file) => file.BaseRowId is not null || file.DefaultRowCommitVersion is not null;

    private static AddAction WithoutRowIds(AddAction f) => f.With(dataChange: false, baseRowId: null, defaultRowCommitVersion: null);

    // ------------------------------------------------------------------ the drop commit's metadata

    /// <summary>
    /// The metadata of the drop commit: the feature's remaining properties gone (row tracking's), and under checkpoint
    /// protection the boundary set to this commit's version.
    /// </summary>
    private static MetadataAction DroppedMetadata(MetadataAction metadata, string feature, long? boundary)
    {
        Dictionary<string, string> configuration = new(metadata.Configuration);
        if (feature == RowTracking.Feature)
        {
            string[] keys = [RowTracking.EnableKey, RowTracking.SuspendedKey, RowTracking.MaterializedRowIdKey, RowTracking.MaterializedRowCommitVersionKey];
            foreach (string key in keys) configuration.Remove(key);
        }
        if (boundary is long version)
            configuration[TableFeatures.RequireCheckpointProtectionBeforeVersionKey] = version.ToString(CultureInfo.InvariantCulture);
        return WithConfiguration(metadata, configuration);
    }

    private static MetadataAction WithConfiguration(MetadataAction m, IReadOnlyDictionary<string, string> configuration) => m.With(configuration: configuration);

    private static MetadataAction WithSchema(MetadataAction m, Schema.StructType schema) => m.With(schema.ToJson());

    /// <summary>Whether a schema records a type change anywhere (its JSON names the key).</summary>
    private static bool HasTypeChanges(MetadataAction metadata) =>
        metadata.SchemaString.Contains($"\"{Schema.SchemaEvolution.TypeChangesKey}\"", StringComparison.Ordinal);

    private static bool Is(IReadOnlyDictionary<string, string> configuration, string key, string value) =>
        configuration.TryGetValue(key, out string? v) && string.Equals(v, value, StringComparison.OrdinalIgnoreCase);

}
