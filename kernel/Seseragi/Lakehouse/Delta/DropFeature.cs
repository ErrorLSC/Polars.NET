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

    private const string UnsetOperation = "UNSET TBLPROPERTIES";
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
        long settled = table.Version;
        try
        {
            if (truncateHistory)
            {
                return feature == TableFeatures.CheckpointProtection
                    ? await DropCheckpointProtectionAsync(fileSystem, latest, SettleAsync, now, async, cancellationToken).ConfigureAwait(false)
                    : await DropTruncatingHistoryAsync(fileSystem, latest, feature, rewriter,
                        snapshotAt ?? ((v, a, ct) => Snapshot.LoadAsync(fileSystem, v, a, ct)), SettleAsync, now, async, cancellationToken).ConfigureAwait(false);
            }
            return await DropProtectingHistoryAsync(fileSystem, latest, feature, rewriter, SettleAsync, now, async, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            // What was committed is settled whatever stopped the drop: not cancelled.
            await SettleAsync(CancellationToken.None).ConfigureAwait(false);
        }

        // The versions committed since the last call that have no checkpoint go to afterCommit.
        async ValueTask SettleAsync(CancellationToken ct)
        {
            if (afterCommit is null) return;
            long version = (await latest(async, ct).ConfigureAwait(false)).Version;
            if (version <= settled) return;
            HashSet<long> checkpointed = [.. (await LogSegment.ListLogAsync(fileSystem, null, async, ct).ConfigureAwait(false))
                .Where(f => f.Kind is LogFileKind.ClassicCheckpoint or LogFileKind.MultiPartCheckpoint or LogFileKind.V2Checkpoint && f.Version > settled)
                .Select(f => f.Version)];
            for (long v = settled + 1; v <= version; v++)
                if (!checkpointed.Contains(v)) await afterCommit(v, async, ct).ConfigureAwait(false);
            settled = version;
        }
    }

    /// <summary>The drop without history truncation: a reader feature under checkpoint protection.</summary>
    private static async ValueTask<long> DropProtectingHistoryAsync(
        IWritableFileSystem fileSystem, Func<bool, CancellationToken, ValueTask<Snapshot>> latest, string feature, IFeatureRewriter? rewriter, Func<CancellationToken, ValueTask> settle, DateTimeOffset? now,
        bool async, CancellationToken cancellationToken)
    {
        Snapshot table;
        bool protect = TableFeatures.IsReaderWriterFeature(feature);

        // Traces can come back while the drop runs (a writer that read the table before a property was turned off):
        // the drop commit is then refused and the traces removed again.
        for (int attempt = 0; attempt < 5; attempt++)
        {
            await RemoveTracesAsync(fileSystem, latest, feature, rewriter, now, async, cancellationToken).ConfigureAwait(false);
            await settle(cancellationToken).ConfigureAwait(false);
            if (protect)
            {
                for (int i = 0; i < BarrierCheckpoints; i++)
                {
                    await Transaction.Start(fileSystem, await latest(async, cancellationToken).ConfigureAwait(false), EmptyCommitOperation).CommitAsync(now, async, cancellationToken).ConfigureAwait(false);
                    await Checkpoints.WriteAsync(fileSystem, await latest(async, cancellationToken).ConfigureAwait(false), now, async, cancellationToken).ConfigureAwait(false); // a barrier: must exist, so failures are not swallowed
                }
            }

            // The drop commits at exactly the version after the state it checked: its protection boundary is its own
            // version, and nothing may slip in between the check and the commit.
            for (int retry = 0; retry < 10; retry++)
            {
                table = await latest(async, cancellationToken).ConfigureAwait(false);
                if (Traces(table, feature) is not null) break; // back to removing them
                Transaction drop = Transaction.Start(fileSystem, table, Operation)
                    .WithParameter("featureName", feature)
                    .WithParameter("truncateHistory", false)
                    .SetProtocol(TableFeatures.WithoutFeature(table.Protocol, feature, protect))
                    .SetMetadata(DroppedMetadata(table.Metadata, feature, protect ? table.Version + 1 : null));
                if (feature == RowTracking.Feature && table.DomainMetadata.TryGetValue(RowTracking.Domain, out DomainMetadataAction? ids) && !ids.Removed)
                    drop.Add(new DomainMetadataAction { Domain = ids.Domain, Configuration = ids.Configuration, Removed = true });
                long version;
                try
                {
                    version = await drop.CommitAsync(now, 0, async, cancellationToken).ConfigureAwait(false);
                }
                catch (DeltaCommitConflictException)
                {
                    continue; // another commit took the version: check again on the new state
                }
                if (protect) await Checkpoints.WriteAsync(fileSystem, await latest(async, cancellationToken).ConfigureAwait(false), now, async, cancellationToken).ConfigureAwait(false);
                return version;
            }
        }
        throw new DeltaException($"The table feature '{feature}' could not be dropped: other writers kept bringing back its traces.");
    }

    // ------------------------------------------------------------------ TRUNCATE HISTORY

    /// <summary>
    /// Spark's drop of a reader feature with history truncation: traces removed; an empty commit with a checkpoint
    /// (every run, so the history can later be cut at a version without the feature); if traces had to be removed,
    /// a failure asking to wait for the retention. Otherwise the log is cleaned up with the truncation retention and,
    /// when no remaining version uses the feature, it leaves the protocol (no checkpoint protection added).
    /// </summary>
    private static async ValueTask<long> DropTruncatingHistoryAsync(
        IWritableFileSystem fileSystem, Func<bool, CancellationToken, ValueTask<Snapshot>> latest, string feature, IFeatureRewriter? rewriter,
        Func<long, bool, CancellationToken, ValueTask<Snapshot>> snapshotAt, Func<CancellationToken, ValueTask> settle, DateTimeOffset? now, bool async, CancellationToken cancellationToken)
    {
        bool removed = Traces(await latest(async, cancellationToken).ConfigureAwait(false), feature) is not null;
        await RemoveTracesAsync(fileSystem, latest, feature, rewriter, now, async, cancellationToken).ConfigureAwait(false);
        await settle(cancellationToken).ConfigureAwait(false);
        await EmptyCommitWithCheckpointAsync(fileSystem, latest, now, async, cancellationToken).ConfigureAwait(false);
        Snapshot table = await latest(async, cancellationToken).ConfigureAwait(false);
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
            if (await HistoryUsesAsync(fileSystem, feature, table.Version, snapshotAt, async, cancellationToken).ConfigureAwait(false))
                throw new DeltaException(
                    $"Cannot drop {feature} because the Delta log contains historical versions that use the feature. Wait for the TRUNCATE " +
                    $"HISTORY retention period ({LogCleanup.TruncateHistoryRetentionKey} = {Retention(table.Metadata)}) to pass since the " +
                    "feature was last active, and run the drop with truncateHistory again.");
            try
            {
                return await Transaction.Start(fileSystem, table, Operation)
                    .WithParameter("featureName", feature)
                    .WithParameter("truncateHistory", true)
                    .SetProtocol(TableFeatures.WithoutFeature(table.Protocol, feature, false))
                    .SetMetadata(DroppedMetadata(table.Metadata, feature, null))
                    .CommitAsync(now, 0, async, cancellationToken).ConfigureAwait(false);
            }
            catch (DeltaCommitConflictException)
            {
                table = await latest(async, cancellationToken).ConfigureAwait(false); // check the new state again
            }
        }
        throw new DeltaException($"The table feature '{feature}' could not be dropped: other writers kept committing.");
    }

    /// <summary>
    /// Spark's drop of <c>checkpointProtection</c> (only with history truncation): unless the history before the
    /// protected version is already gone, an empty commit with a checkpoint and a cleanup with the truncation
    /// retention, failing when that does not reach the protected version; then the property is unset (committed even
    /// when absent, as Spark does) and the feature leaves the protocol.
    /// </summary>
    private static async ValueTask<long> DropCheckpointProtectionAsync(
        IWritableFileSystem fileSystem, Func<bool, CancellationToken, ValueTask<Snapshot>> latest, Func<CancellationToken, ValueTask> settle, DateTimeOffset? now, bool async, CancellationToken cancellationToken)
    {
        Snapshot table = await latest(async, cancellationToken).ConfigureAwait(false);
        if (!await HistoryBeforeBoundaryTruncatedAsync(fileSystem, table, async, cancellationToken).ConfigureAwait(false))
        {
            await EmptyCommitWithCheckpointAsync(fileSystem, latest, now, async, cancellationToken).ConfigureAwait(false);
            await LogCleanup.TruncateAsync(fileSystem, await latest(async, cancellationToken).ConfigureAwait(false), now, async, cancellationToken).ConfigureAwait(false);
            if (!await HistoryBeforeBoundaryTruncatedAsync(fileSystem, table, async, cancellationToken).ConfigureAwait(false))
                throw new DeltaException(
                    "The operation did not succeed because there are still traces of dropped features in the table history. " +
                    "CheckpointProtection cannot be dropped until these historical versions have expired: wait for the TRUNCATE HISTORY " +
                    $"retention period ({LogCleanup.TruncateHistoryRetentionKey} = {Retention(table.Metadata)}) to pass and run the drop again.");
        }
        await UnsetAsync(fileSystem, await latest(async, cancellationToken).ConfigureAwait(false), TableFeatures.RequireCheckpointProtectionBeforeVersionKey, now, async, cancellationToken).ConfigureAwait(false);
        await settle(cancellationToken).ConfigureAwait(false);

        for (int retry = 0; retry < 10; retry++)
        {
            table = await latest(async, cancellationToken).ConfigureAwait(false);
            if (table.Metadata.Configuration.ContainsKey(TableFeatures.RequireCheckpointProtectionBeforeVersionKey))
                throw new DeltaException("Cannot drop the feature because a concurrent transaction modified the table. Please try the operation again.");
            try
            {
                return await Transaction.Start(fileSystem, table, Operation)
                    .WithParameter("featureName", TableFeatures.CheckpointProtection)
                    .WithParameter("truncateHistory", true)
                    .SetProtocol(TableFeatures.WithoutFeature(table.Protocol, TableFeatures.CheckpointProtection, false))
                    .SetMetadata(DroppedMetadata(table.Metadata, TableFeatures.CheckpointProtection, null))
                    .CommitAsync(now, 0, async, cancellationToken).ConfigureAwait(false);
            }
            catch (DeltaCommitConflictException)
            {
            }
        }
        throw new DeltaException("The table feature 'checkpointProtection' could not be dropped: other writers kept committing.");
    }

    private static async ValueTask EmptyCommitWithCheckpointAsync(IWritableFileSystem fileSystem, Func<bool, CancellationToken, ValueTask<Snapshot>> latest, DateTimeOffset? now, bool async, CancellationToken cancellationToken)
    {
        await Transaction.Start(fileSystem, await latest(async, cancellationToken).ConfigureAwait(false), EmptyCommitOperation).CommitAsync(now, async, cancellationToken).ConfigureAwait(false);
        await Checkpoints.WriteAsync(fileSystem, await latest(async, cancellationToken).ConfigureAwait(false), now, async, cancellationToken).ConfigureAwait(false);
    }

    private static string Retention(MetadataAction metadata) =>
        metadata.Configuration.TryGetValue(LogCleanup.TruncateHistoryRetentionKey, out string? text) ? text : "interval 24 hours";

    /// <summary>
    /// Whether the history before the version checkpoint protection protects is gone (Spark's
    /// <c>historyPriorToCheckpointProtectionVersionIsTruncated</c>): the earliest checkpoint the table can be read
    /// from is at or after it, and no commit before it is left. True when nothing is protected.
    /// </summary>
    private static async ValueTask<bool> HistoryBeforeBoundaryTruncatedAsync(IFileSystem fileSystem, Snapshot table, bool async, CancellationToken cancellationToken)
    {
        long boundary = TableFeatures.CheckpointProtectionBoundary(table.Protocol, table.Metadata) ?? 0;
        if (boundary <= 0) return true;
        List<LogFile> files = await LogSegment.ListLogAsync(fileSystem, null, async, cancellationToken).ConfigureAwait(false);
        return EarliestReliableCheckpoint(files) is long earliest && earliest >= boundary
            && !files.Any(f => f.Kind == LogFileKind.Commit && f.Version < boundary);
    }

    /// <summary>
    /// The earliest complete checkpoint with every later commit (Spark's <c>findEarliestReliableCheckpoint</c>):
    /// the oldest version the table can still be read at; null when there is none.
    /// </summary>
    private static long? EarliestReliableCheckpoint(List<LogFile> files)
    {
        HashSet<long> commits = [.. files.Where(f => f.Kind == LogFileKind.Commit).Select(f => f.Version)];
        long last = commits.Count == 0 ? -1 : commits.Max();
        foreach (IGrouping<long, LogFile> checkpoint in files
            .Where(f => f.Kind is LogFileKind.ClassicCheckpoint or LogFileKind.MultiPartCheckpoint or LogFileKind.V2Checkpoint)
            .GroupBy(f => f.Version).OrderBy(g => g.Key))
        {
            if (LogSegment.ChooseComplete([.. checkpoint]) is null) continue;
            bool contiguous = true;
            for (long v = checkpoint.Key + 1; v <= last && contiguous; v++) contiguous = commits.Contains(v);
            if (contiguous) return checkpoint.Key;
        }
        return null;
    }

    /// <summary>
    /// Whether any remaining version uses the feature (Spark's <c>historyContainsFeature</c>): the table at the
    /// earliest version it can be read at (its files, not its tombstones) and every commit left up to
    /// <paramref name="toVersion"/>.
    /// </summary>
    private static async ValueTask<bool> HistoryUsesAsync(
        IFileSystem fileSystem, string feature, long toVersion, Func<long, bool, CancellationToken, ValueTask<Snapshot>> snapshotAt, bool async, CancellationToken cancellationToken)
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

    /// <summary>Whether an action of the log uses the feature (Spark's <c>actionUsesFeature</c>).</summary>
    private static bool Uses(string feature, DeltaAction action) => (feature, action) switch
    {
        (TableFeatures.DeletionVectors, MetadataAction m) => IsTrue(m.Configuration, TableFeatures.EnableDeletionVectorsKey),
        (TableFeatures.DeletionVectors, AddAction a) => a.DeletionVector is not null,
        (TableFeatures.DeletionVectors, RemoveAction r) => r.DeletionVector is not null,
        (TableFeatures.ColumnMapping, MetadataAction m) =>
            m.Configuration.TryGetValue(TableFeatures.ColumnMappingModeKey, out string? mode) && !string.Equals(mode, "none", StringComparison.OrdinalIgnoreCase),
        (TableFeatures.TypeWidening or TableFeatures.TypeWideningPreview, MetadataAction m) =>
            m.SchemaString.Contains($"\"{Schema.SchemaEvolution.TypeChangesKey}\"", StringComparison.Ordinal),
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
    private static IEnumerable<string> InvalidNames(Schema.DeltaType type) => type switch
    {
        Schema.StructType s => s.Fields.SelectMany(f => f.Name.AsSpan().ContainsAny(InvalidNameCharacters) ? [f.Name, .. InvalidNames(f.Type)] : InvalidNames(f.Type)),
        Schema.ArrayType a => InvalidNames(a.ElementType),
        Schema.MapType m => InvalidNames(m.KeyType).Concat(InvalidNames(m.ValueType)),
        _ => [],
    };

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
            TableFeatures.InCommitTimestamp when IsTrue(configuration, CommitTimeline.InCommitTimestampsKey)
                || configuration.ContainsKey(CommitTimeline.EnablementVersionKey) || configuration.ContainsKey(CommitTimeline.EnablementTimestampKey) =>
                "in-commit timestamps turned on",
            RowTracking.Feature when !Is(configuration, RowTracking.EnableKey, "false") || !IsTrue(configuration, RowTracking.SuspendedKey) =>
                "row tracking turned on",
            RowTracking.Feature when table.Files.Any(f => f.BaseRowId is not null || f.DefaultRowCommitVersion is not null) => "files with row ids",
            TableFeatures.DeletionVectors when IsTrue(configuration, TableFeatures.EnableDeletionVectorsKey) => "deletion vectors turned on",
            TableFeatures.DeletionVectors when table.Files.Any(f => f.DeletionVector is not null) => "files with deletion vectors",
            TableFeatures.TypeWidening or TableFeatures.TypeWideningPreview when configuration.ContainsKey(Schema.SchemaEvolution.EnableTypeWideningKey) =>
                "type widening turned on",
            TableFeatures.TypeWidening or TableFeatures.TypeWideningPreview when table.Metadata.SchemaString.Contains($"\"{Schema.SchemaEvolution.TypeChangesKey}\"", StringComparison.Ordinal) =>
                "type changes in the schema",
            TableFeatures.ColumnMapping when table.ColumnMappingMode != ColumnMappingMode.None => "column mapping",
            _ => null,
        };
    }

    // ------------------------------------------------------------------ removing traces

    private static async ValueTask RemoveTracesAsync(
        IWritableFileSystem fileSystem, Func<bool, CancellationToken, ValueTask<Snapshot>> latest, string feature, IFeatureRewriter? rewriter, DateTimeOffset? now, bool async, CancellationToken cancellationToken)
    {
        Snapshot table = await latest(async, cancellationToken).ConfigureAwait(false);
        switch (feature)
        {
            case TableFeatures.V2Checkpoint when Is(table.Metadata.Configuration, Checkpoints.PolicyKey, "v2"):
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
                await Transaction.Start(fileSystem, table, UnsetOperation)
                    .WithParameter("properties", JsonText.StringArray(present))
                    .WithParameter("ifExists", true)
                    .SetMetadata(WithConfiguration(table.Metadata, configuration))
                    .CommitAsync(now, async, cancellationToken).ConfigureAwait(false);
                break;
            }

            case RowTracking.Feature:
            {
                if (!Is(table.Metadata.Configuration, RowTracking.EnableKey, "false") || !IsTrue(table.Metadata.Configuration, RowTracking.SuspendedKey))
                {
                    await AlterTable.SetPropertiesAsync(fileSystem, table,
                        new Dictionary<string, string> { [RowTracking.EnableKey] = "false", [RowTracking.SuspendedKey] = "true" }, true, now, async, cancellationToken).ConfigureAwait(false);
                    table = await latest(async, cancellationToken).ConfigureAwait(false);
                }
                // Files keep their data; the row ids leave the log (Spark's unbackfill), the commit assigning none.
                AddAction[] tracked = [.. table.Files.Where(f => f.BaseRowId is not null || f.DefaultRowCommitVersion is not null)];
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
                if (IsTrue(table.Metadata.Configuration, TableFeatures.EnableDeletionVectorsKey)) await UnsetAsync(fileSystem, table, TableFeatures.EnableDeletionVectorsKey, now, async, cancellationToken).ConfigureAwait(false);
                await rewriter!.PurgeDeletionVectorsAsync(async, cancellationToken).ConfigureAwait(false);
                await TombstonesAsync(fileSystem, await latest(async, cancellationToken).ConfigureAwait(false), now, async, cancellationToken).ConfigureAwait(false);
                break;
            }

            case TableFeatures.TypeWidening or TableFeatures.TypeWideningPreview:
            {
                if (table.Metadata.Configuration.ContainsKey(Schema.SchemaEvolution.EnableTypeWideningKey))
                    await UnsetAsync(fileSystem, table, Schema.SchemaEvolution.EnableTypeWideningKey, now, async, cancellationToken).ConfigureAwait(false);
                await rewriter!.RewriteWidenedFilesAsync(async, cancellationToken).ConfigureAwait(false);
                await RemoveTypeChangesAsync(fileSystem, await latest(async, cancellationToken).ConfigureAwait(false), now, async, cancellationToken).ConfigureAwait(false);
                break;
            }

            case TableFeatures.ColumnMapping when table.ColumnMappingMode != ColumnMappingMode.None:
                await rewriter!.RemoveColumnMappingAsync(async, cancellationToken).ConfigureAwait(false);
                break;
        }
    }

    /// <summary>Spark's UNSET TBLPROPERTIES of one property.</summary>
    private static async ValueTask UnsetAsync(IWritableFileSystem fileSystem, Snapshot table, string key, DateTimeOffset? now, bool async, CancellationToken cancellationToken)
    {
        Dictionary<string, string> configuration = new(table.Metadata.Configuration);
        configuration.Remove(key);
        await Transaction.Start(fileSystem, table, UnsetOperation)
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
    private static async ValueTask TombstonesAsync(IWritableFileSystem fileSystem, Snapshot table, DateTimeOffset? now, bool async, CancellationToken cancellationToken)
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
    private static async ValueTask RemoveTypeChangesAsync(IWritableFileSystem fileSystem, Snapshot table, DateTimeOffset? now, bool async, CancellationToken cancellationToken)
    {
        string key = Schema.SchemaEvolution.TypeChangesKey;
        if (!table.Metadata.SchemaString.Contains($"\"{key}\"", StringComparison.Ordinal)) return;
        List<(string[] Path, Schema.StructField Field)> changed = [];
        var schema = (Schema.StructType)Strip(table.Schema, key, [], changed);
        await Transaction.Start(fileSystem, table, Operation)
            .WithParameter("columns", "[" + string.Join(",", changed.Select(c => Schema.StructType.FieldJson(c.Field, Schema.ColumnNames.Display(c.Path), typeName: true))) + "]")
            .SetMetadata(WithSchema(table.Metadata, schema))
            .CommitAsync(now, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// The type without the metadata key on any field, at any depth; the fields that had it are collected (as they
    /// were) with their paths (<c>element</c>, <c>key</c>, <c>value</c> inside arrays and maps).
    /// </summary>
    private static Schema.DeltaType Strip(Schema.DeltaType type, string key, string[] path, List<(string[] Path, Schema.StructField Field)> changed) => type switch
    {
        Schema.StructType s => new Schema.StructType([.. s.Fields.Select(f =>
        {
            string[] at = [.. path, f.Name];
            if (f.Metadata.ContainsKey(key)) changed.Add((at, f));
            return new Schema.StructField
            {
                Name = f.Name, Type = Strip(f.Type, key, at, changed), Nullable = f.Nullable,
                Metadata = f.Metadata.Where(kv => kv.Key != key).ToDictionary(),
                JsonMetadataKeys = new HashSet<string>(f.JsonMetadataKeys.Where(k => k != key)),
            };
        })]),
        Schema.ArrayType a => new Schema.ArrayType(Strip(a.ElementType, key, [.. path, "element"], changed), a.ContainsNull),
        Schema.MapType m => new Schema.MapType(
            Strip(m.KeyType, key, [.. path, "key"], changed), Strip(m.ValueType, key, [.. path, "value"], changed), m.ValueContainsNull),
        _ => type,
    };

    private static AddAction WithoutRowIds(AddAction f) => new()
    {
        Path = f.Path, PartitionValues = f.PartitionValues, Size = f.Size, ModificationTime = f.ModificationTime, DataChange = false,
        Stats = f.Stats, Tags = f.Tags, DeletionVector = f.DeletionVector, ClusteringProvider = f.ClusteringProvider,
    };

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

    private static MetadataAction WithConfiguration(MetadataAction m, IReadOnlyDictionary<string, string> configuration) => new()
    {
        Id = m.Id, Name = m.Name, Description = m.Description, FormatProvider = m.FormatProvider, FormatOptions = m.FormatOptions,
        SchemaString = m.SchemaString, PartitionColumns = m.PartitionColumns, Configuration = configuration, CreatedTime = m.CreatedTime,
    };

    private static MetadataAction WithSchema(MetadataAction m, Schema.StructType schema) => new()
    {
        Id = m.Id, Name = m.Name, Description = m.Description, FormatProvider = m.FormatProvider, FormatOptions = m.FormatOptions,
        SchemaString = schema.ToJson(), PartitionColumns = m.PartitionColumns, Configuration = m.Configuration, CreatedTime = m.CreatedTime,
    };

    private static bool Is(IReadOnlyDictionary<string, string> configuration, string key, string value) =>
        configuration.TryGetValue(key, out string? v) && string.Equals(v, value, StringComparison.OrdinalIgnoreCase);

    private static bool IsTrue(IReadOnlyDictionary<string, string> configuration, string key) => Is(configuration, key, "true");
}
