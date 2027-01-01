using Kaminari.Seseragi.Lakehouse.Storage;
using Kaminari.Sazanami.Concurrency;
using Polars.NET.Core.IO;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Helpers;
using Polars.NET.Core.Wrappers;
using Polars.NET.Core.Storage;

namespace Polars.NET.Core.Iceberg;

/// <summary>
/// Table maintenance of Iceberg tables, as Iceberg's Java library does it: expiring old snapshots
/// (<see cref="ExpireSnapshots"/>) and removing orphan files (<see cref="OrphanFiles"/>), on tables of every format
/// version (1 to 3: neither writes data); compacting data files (<see cref="RewriteDataFiles(string, ExprHandle?, IReadOnlyList{string}?, CloudArgs?)"/>)
/// and rewriting manifests (<see cref="RewriteManifests(string, CloudArgs?)"/>), on version 2 and 3 tables (row lineage kept).
/// </summary>
internal static class IcebergMaintenance
{
    /// <summary>
    /// Expires the snapshots of the table at a path that no branch or tag keeps (see <see cref="ExpireSnapshots"/>) and
    /// deletes the files only they reached.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="olderThan">The age past which snapshots expire; null for the table's (five days by default).</param>
    /// <param name="retainLast">The fewest snapshots each branch keeps; null for the table's (one by default).</param>
    /// <param name="cloud">Cloud settings for a cloud URL; null for a local table.</param>
    /// <exception cref="IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="IcebergException">The table's <c>gc.enabled</c> is not true, the commit failed, or files of the expired
    /// snapshots could not be deleted.</exception>
    public static void ExpireSnapshots(string location, TimeSpan? olderThan, int? retainLast, CloudArgs? cloud) =>
        DualMode.Sync(ExpireSnapshotsAsync(location, olderThan, retainLast, cloud, async: false, default));

    /// <inheritdoc cref="ExpireSnapshots(string, TimeSpan?, int?, CloudArgs?)"/>
    /// <param name="async">Whether to run asynchronously.</param>
    /// <param name="cancellationToken">Cancels the expiry until its commit is sent; the files are then deleted whatever it says.</param>
    public static async ValueTask ExpireSnapshotsAsync(string location, TimeSpan? olderThan, int? retainLast, CloudArgs? cloud, bool async,
        CancellationToken cancellationToken) =>
        await ExpiredAsync(location, olderThan, retainLast, cloud, async, cancellationToken).ConfigureAwait(false);

    /// <inheritdoc cref="ExpireSnapshotsAsync"/>
    /// <returns>What was removed (for tests).</returns>
    internal static async ValueTask<ExpiredSnapshots> ExpiredAsync(string location, TimeSpan? olderThan, int? retainLast, CloudArgs? cloud, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(location);
        using IcebergTableFiles t = await IcebergKernelWrite.OpenAsync(location, cloud, async, cancellationToken).ConfigureAwait(false);
        using PathTable table = await LoadAsync(t, location, async, cancellationToken).ConfigureAwait(false);
        using var target = new PathTarget(t.Store, table, t.Root) { AnyFormatVersion = true };
        return await ExpireAsync(t, target, olderThan, retainLast, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// The orphan files of the table at a path (see <see cref="OrphanFiles"/>): files under its location that no metadata
    /// reaches, older than <paramref name="olderThan"/>, by their full locations.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="olderThan">The age a file must pass (24 hours at least); null for three days.</param>
    /// <param name="cloud">Cloud settings for a cloud URL; null for a local table.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="olderThan"/> is less than 24 hours.</exception>
    /// <exception cref="IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="IcebergException">The table's <c>gc.enabled</c> is not true, or its files are not where its metadata says.</exception>
    public static List<string> FindOrphanFiles(string location, TimeSpan? olderThan, CloudArgs? cloud) =>
        DualMode.Sync(FindOrphanFilesAsync(location, olderThan, cloud, async: false, default));

    /// <inheritdoc cref="FindOrphanFiles(string, TimeSpan?, CloudArgs?)"/>
    /// <param name="async">Whether to run asynchronously.</param>
    /// <param name="cancellationToken">Cancels the search.</param>
    public static ValueTask<List<string>> FindOrphanFilesAsync(string location, TimeSpan? olderThan, CloudArgs? cloud, bool async, CancellationToken cancellationToken) =>
        OrphansAsync(location, olderThan, cloud, remove: false, async, cancellationToken);

    /// <summary>Removes the orphan files of the table at a path (those <see cref="FindOrphanFiles"/> finds).</summary>
    /// <inheritdoc cref="FindOrphanFiles(string, TimeSpan?, CloudArgs?)"/>
    /// <exception cref="IcebergException">The table's <c>gc.enabled</c> is not true, its files are not where its metadata
    /// says, or orphan files could not be deleted.</exception>
    public static void RemoveOrphanFiles(string location, TimeSpan? olderThan, CloudArgs? cloud) =>
        DualMode.Sync(RemoveOrphanFilesAsync(location, olderThan, cloud, async: false, default));

    /// <inheritdoc cref="RemoveOrphanFiles(string, TimeSpan?, CloudArgs?)"/>
    /// <param name="async">Whether to run asynchronously.</param>
    /// <param name="cancellationToken">Cancels the removal (the files deleted so far stay deleted: each was an orphan).</param>
    public static ValueTask<List<string>> RemoveOrphanFilesAsync(string location, TimeSpan? olderThan, CloudArgs? cloud, bool async, CancellationToken cancellationToken) =>
        OrphansAsync(location, olderThan, cloud, remove: true, async, cancellationToken);

    private static ValueTask<List<string>> OrphansAsync(string location, TimeSpan? olderThan, CloudArgs? cloud, bool remove, bool async,
        CancellationToken cancellationToken) =>
        OrphansOfAgeAsync(location, OrphanFiles.Checked(olderThan), cloud, remove, async, cancellationToken);

    /// <summary>
    /// Finds (and with <paramref name="remove"/> deletes) the orphan files of the table at a path older than
    /// <paramref name="age"/>, any age (the public calls refuse less than 24 hours; tests on stores whose files cannot be
    /// made old use it).
    /// </summary>
    internal static async ValueTask<List<string>> OrphansOfAgeAsync(string location, TimeSpan age, CloudArgs? cloud, bool remove, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(location);
        using IcebergTableFiles t = await IcebergKernelWrite.OpenAsync(location, cloud, async, cancellationToken).ConfigureAwait(false);
        using PathTable table = await LoadAsync(t, location, async, cancellationToken).ConfigureAwait(false);
        return await OrphansAsync(t, table.Metadata, $"at {location}", table.Location!, age, remove, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Compacts the data files of the table at a path (see <see cref="RewriteDataFilesAsync(IcebergTableFiles, ICommitTarget, ExprHandle?, IReadOnlyList{string}?, bool, CancellationToken)"/>).
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="where">The rows whose files may be rewritten, over the table's columns (consumed); null for every file.</param>
    /// <param name="zOrderBy">The columns to Z-order the rows of every file <paramref name="where"/> chooses by; null to compact.</param>
    /// <param name="cloud">Cloud settings for a cloud URL; null for a local table.</param>
    /// <exception cref="IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="IcebergException">The table is not one this writer writes, <paramref name="where"/> cannot choose
    /// files by their metadata, a column cannot be Z-ordered by, or the commit failed.</exception>
    public static void RewriteDataFiles(string location, ExprHandle? where, IReadOnlyList<string>? zOrderBy, CloudArgs? cloud) =>
        DualMode.Sync(RewriteDataFilesAsync(location, where, zOrderBy, cloud, async: false, default));

    /// <inheritdoc cref="RewriteDataFiles(string, ExprHandle?, IReadOnlyList{string}?, CloudArgs?)"/>
    /// <param name="async">Whether to run asynchronously (the engine's part on a thread of its own: <see cref="EngineWork"/>).</param>
    /// <param name="cancellationToken">Cancels the rewrite until its commit is sent (the files written are then deleted).</param>
    public static async ValueTask RewriteDataFilesAsync(string location, ExprHandle? where, IReadOnlyList<string>? zOrderBy, CloudArgs? cloud, bool async,
        CancellationToken cancellationToken) =>
        await RewrittenAsync(location, where, zOrderBy, cloud, async, cancellationToken).ConfigureAwait(false);

    /// <inheritdoc cref="RewriteDataFilesAsync(string, ExprHandle?, IReadOnlyList{string}?, CloudArgs?, bool, CancellationToken)"/>
    /// <returns>The snapshot committed, or null (for tests).</returns>
    internal static async ValueTask<Snapshot?> RewrittenAsync(string location, ExprHandle? where, IReadOnlyList<string>? zOrderBy, CloudArgs? cloud, bool async,
        CancellationToken cancellationToken)
    {
        try
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(location);
            using IcebergTableFiles t = await IcebergKernelWrite.OpenAsync(location, cloud, async, cancellationToken).ConfigureAwait(false);
            using PathTable table = await PathTables.LoadAsync(t.Store, t.Root, anyFormatVersion: false, async, cancellationToken).ConfigureAwait(false)
                                    ?? throw new IcebergTableNotFoundException($"No Iceberg table is at {location}.");
            using var target = new PathTarget(t.Store, table, t.Root);
            return await RewriteDataFilesAsync(t, target, where, zOrderBy, async, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            where?.Dispose();
        }
    }

    /// <summary>
    /// Compacts the data files of the table <paramref name="target"/> holds, as Iceberg's Java library's
    /// <c>rewrite_data_files</c> procedure does by default (<see cref="Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance.RewriteDataFiles"/>):
    /// the groups of small (or large, or much deleted) files, those <paramref name="where"/> may match when given, read
    /// with their deletes applied and written again as files of about the table's target size, committed as one
    /// <c>replace</c> snapshot, with the delete files that apply to nothing then. Nothing to rewrite commits nothing. A
    /// commit another writer's conflicts with (a file rewritten gone, a position delete added to one) is made again on the
    /// table as it is then, up to <c>commit.retry.num-retries</c> times.
    /// </summary>
    /// <param name="where">The rows whose files may be rewritten (not consumed); null for every file.</param>
    /// <param name="zOrderBy">
    /// The columns to Z-order by (<see cref="ZOrdering"/>); null to compact. Z-ordering rewrites every file
    /// <paramref name="where"/> chooses (Spark's <c>rewrite-all</c>), by partition, each group's rows sorted along the curve
    /// into files of contiguous ranges that record no sort order (id 0, as Spark's). In a sorted table, a later compaction
    /// without it sorts them by the table's order again.
    /// </param>
    /// <returns>The snapshot committed; null when nothing was rewritten.</returns>
    internal static async ValueTask<Snapshot?> RewriteDataFilesAsync(IcebergTableFiles t, ICommitTarget target, ExprHandle? where, IReadOnlyList<string>? zOrderBy, bool async,
        CancellationToken cancellationToken)
    {
        for (int attempt = 1; ; attempt++)
        {
            TableMetadata m = target.Metadata;
            if (m.FormatVersion is not (2 or 3))
                throw new IcebergException($"The table {target.Name} is of format version {m.FormatVersion}; rewriting data files writes version 2 and 3 tables only.");
            List<ContentFile> written = [];
            try
            {
                SnapshotChange? change = await EngineWork.RunAsync(Plan, async, cancellationToken).ConfigureAwait(false);
                if (change is null) return null;
                TableLocations locations = TableLocations.Of(m);
                return await SnapshotProducer.CommitAsync(target, (await t.FilesAsync(locations, async, cancellationToken).ConfigureAwait(false)), locations, change, async, cancellationToken).ConfigureAwait(false);
            }
            catch (IcebergCommitConflictException) when (attempt <= RetryPolicy.Of(m.Properties).Retries)
            {
                // Made again on the table as the other writer left it: these files are not the table's.
                await IcebergKernelWrite.DeleteDataFilesAsync(t, m, written, async).ConfigureAwait(false);
                await target.RefreshAsync(async, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception e) when (e is not IcebergCommitStateUnknownException)
            {
                await IcebergKernelWrite.DeleteDataFilesAsync(t, m, written, async).ConfigureAwait(false);
                throw;
            }

            // The engine's part: the groups planned, their rows written again; null when nothing is rewritten.
            SnapshotChange? Plan(CancellationToken token)
            {
                if (m.CurrentSnapshot is not { } start) return null;
                var scans = new PlannedScans(t, m, start);
                IReadOnlyList<ScanTask> all = scans.Plan(PolarsWrapper.Lit(true), null).Tasks, chosen = all;
                if (where is not null)
                {
                    (chosen, ScalarExpr? pushed) = scans.Plan(PolarsWrapper.CloneExpr(where), null);
                    if (pushed is null)
                        throw new IcebergException($"The predicate a rewrite of the table {target.Name} was given cannot choose its data files by their partition "
                                                   + "values and metrics: give one over the table's columns that a scan can filter files by (comparisons, IN, "
                                                   + "IS NULL, AND, OR).");
                }
                IReadOnlyList<ZOrderColumn>? zOrder = zOrderBy is null ? null : ZOrdering.Columns(m, zOrderBy, $"The table {target.Name} was not compacted: ");
                List<RewriteGroup> groups = Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance.RewriteDataFiles.Plan(m, chosen,
                    (long)Math.Min(IcebergWriteSettings.TargetFileSize(m.Properties), long.MaxValue), everyFile: zOrder is not null);
                if (groups.Count == 0) return null;
                // Row lineage (v3): every row keeps its id and sequence number, written out (Spark's rewrite_data_files).
                bool lineage = IcebergRowLineage.Kept(m);
                // Small groups written several at once (RewriteGroups.Window), their files taken in the groups' order; when
                // one fails, the files of those written meanwhile are the rewrite's too (deleted with the rest).
                foreach (List<ContentFile> files in OrderedParallel.Map(groups, group =>
                         {
                             token.ThrowIfCancellationRequested();
                             return IcebergKernelWrite.WriteDataFiles(t, m, scans.Rows(group.Paths, lineage: lineage), null, token, (ulong)group.FileSize, lineage, zOrder);
                         }, RewriteGroups.Window(groups.Select(static g => g.InputBytes)), written.AddRange))
                    written.AddRange(files);
                return Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance.RewriteDataFiles.Change(start, all, groups, written);
            }
        }
    }

    /// <summary>Rewrites the manifests of the table at a path (see <see cref="Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance.RewriteManifests"/>).</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="cloud">Cloud settings for a cloud URL; null for a local table.</param>
    /// <exception cref="IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="IcebergException">The table is not one this writer writes, or the commit failed.</exception>
    public static void RewriteManifests(string location, CloudArgs? cloud) =>
        DualMode.Sync(RewriteManifestsAsync(location, cloud, async: false, default));

    /// <inheritdoc cref="RewriteManifests(string, CloudArgs?)"/>
    /// <param name="async">Whether to run asynchronously.</param>
    /// <param name="cancellationToken">Cancels the rewrite until its commit is sent (the manifests written are then deleted).</param>
    public static async ValueTask RewriteManifestsAsync(string location, CloudArgs? cloud, bool async, CancellationToken cancellationToken) =>
        await ManifestsRewrittenAsync(location, cloud, async, cancellationToken).ConfigureAwait(false);

    /// <inheritdoc cref="RewriteManifestsAsync(string, CloudArgs?, bool, CancellationToken)"/>
    /// <returns>The snapshot committed, or null (for tests).</returns>
    internal static async ValueTask<Snapshot?> ManifestsRewrittenAsync(string location, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(location);
        using IcebergTableFiles t = await IcebergKernelWrite.OpenAsync(location, cloud, async, cancellationToken).ConfigureAwait(false);
        using PathTable table = await PathTables.LoadAsync(t.Store, t.Root, anyFormatVersion: false, async, cancellationToken).ConfigureAwait(false)
                                ?? throw new IcebergTableNotFoundException($"No Iceberg table is at {location}.");
        using var target = new PathTarget(t.Store, table, t.Root);
        return await RewriteManifestsAsync(t, target, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Rewrites the manifests of the table <paramref name="target"/> holds, its files reached through <paramref name="t"/>.</summary>
    internal static ValueTask<Snapshot?> RewriteManifestsAsync(IcebergTableFiles t, ICommitTarget target, bool async, CancellationToken cancellationToken) =>
        Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance.RewriteManifests.RunAsync(target, t.Files(TableLocations.Of(target.Metadata)), async, cancellationToken);

    /// <summary>
    /// Applies a snapshot of the table at a path to its <c>main</c> branch (see <see cref="Kaminari.Seseragi.Lakehouse.Iceberg.Writing.CherryPick"/>):
    /// the snapshot <paramref name="snapshotId"/> names, or the one staged under <paramref name="wapId"/> (write-audit-publish).
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="snapshotId">The snapshot; null to name it by <paramref name="wapId"/>.</param>
    /// <param name="wapId">The write-audit-publish id of a staged snapshot; null with <paramref name="snapshotId"/>.</param>
    /// <param name="cloud">Cloud settings for a cloud URL; null for a local table.</param>
    /// <param name="async">Whether to run asynchronously.</param>
    /// <param name="cancellationToken">Cancels until the commit is sent (the manifests written are then deleted).</param>
    /// <exception cref="IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="IcebergException">The snapshot is not one that goes onto <c>main</c>, or the commit failed.</exception>
    public static async ValueTask CherryPickAsync(string location, long? snapshotId, string? wapId, CloudArgs? cloud, bool async,
        CancellationToken cancellationToken) =>
        await CherryPickedAsync(location, snapshotId, wapId, cloud, async, cancellationToken).ConfigureAwait(false);

    /// <inheritdoc cref="CherryPickAsync(string, long?, string?, CloudArgs?, bool, CancellationToken)"/>
    /// <returns><c>main</c>'s snapshot after the commit (for tests).</returns>
    internal static async ValueTask<Snapshot> CherryPickedAsync(string location, long? snapshotId, string? wapId, CloudArgs? cloud, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(location);
        if (wapId is not null) ArgumentException.ThrowIfNullOrWhiteSpace(wapId, nameof(wapId));
        using IcebergTableFiles t = await IcebergKernelWrite.OpenAsync(location, cloud, async, cancellationToken).ConfigureAwait(false);
        using PathTable table = await PathTables.LoadAsync(t.Store, t.Root, anyFormatVersion: true, async, cancellationToken).ConfigureAwait(false)
                                ?? throw new IcebergTableNotFoundException($"No Iceberg table is at {location}.");
        using var target = new PathTarget(t.Store, table, t.Root) { AnyFormatVersion = true };
        return await CherryPickAsync(t, target, snapshotId, wapId, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Applies a snapshot of the table <paramref name="target"/> holds to its <c>main</c> branch, its files reached through <paramref name="t"/>.</summary>
    internal static ValueTask<Snapshot> CherryPickAsync(IcebergTableFiles t, ICommitTarget target, long? snapshotId, string? wapId, bool async,
        CancellationToken cancellationToken) =>
        Kaminari.Seseragi.Lakehouse.Iceberg.Writing.CherryPick.RunAsync(target, t.Files(TableLocations.Of(target.Metadata)), snapshotId, wapId, async, cancellationToken);

    /// <summary>Expires the snapshots of the table <paramref name="target"/> holds, its files reached through <paramref name="t"/>.</summary>
    internal static ValueTask<ExpiredSnapshots> ExpireAsync(IcebergTableFiles t, ICommitTarget target, TimeSpan? olderThan, int? retainLast, bool async,
        CancellationToken cancellationToken) =>
        Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance.ExpireSnapshots.RunAsync(target, t.Store, Placing(t, target), DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            olderThan, retainLast, async, cancellationToken);

    /// <summary>Finds (and with <paramref name="remove"/> deletes) the orphan files of a table whose files are reached through <paramref name="t"/>.</summary>
    internal static async ValueTask<List<string>> OrphansAsync(IcebergTableFiles t, TableMetadata m, string table, string metadataFile, TimeSpan age, bool remove,
        bool async, CancellationToken cancellationToken)
    {
        long cutoff = DateTimeOffset.UtcNow.Subtract(age).ToUnixTimeMilliseconds();
        IWritableFileSystem listing = PathTables.SameLocation(m.Location, t.Root) ? t.Store : (await TableStorage.OpenAsync(StorageLocations.Combine("", m.Location), t.Cloud, async, cancellationToken).ConfigureAwait(false)).Store;
        try
        {
            List<string> orphans = await OrphanFiles.FindAsync(m, table, metadataFile, listing, t.Store, cutoff, async, cancellationToken).ConfigureAwait(false);
            if (remove)
            {
                TableLocations locations = TableLocations.Of(m);
                await Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance.ExpireSnapshots.DeleteAsync(orphans, f => t.Placing(f, locations), table,
                    $"Orphan files of the table {table} were removed", async, cancellationToken).ConfigureAwait(false);
            }
            return orphans;
        }
        finally
        {
            if (!ReferenceEquals(listing, t.Store)) (listing as IDisposable)?.Dispose();
        }
    }

    /// <summary>Where the files of the table <paramref name="target"/> holds are deleted (by its metadata as the expiry finds it).</summary>
    private static Func<string, (IWritableFileSystem FileSystem, string Path)?> Placing(IcebergTableFiles t, ICommitTarget target) =>
        file => t.Placing(file, TableLocations.Of(target.Metadata));

    /// <summary>The table at a path, loaded whatever its format version.</summary>
    /// <exception cref="IcebergTableNotFoundException">No Iceberg table is there.</exception>
    private static async ValueTask<PathTable> LoadAsync(IcebergTableFiles t, string location, bool async, CancellationToken cancellationToken) =>
        await PathTables.LoadAsync(t.Store, t.Root, anyFormatVersion: true, async, cancellationToken).ConfigureAwait(false)
        ?? throw new IcebergTableNotFoundException($"No Iceberg table is at {location}.");
}
