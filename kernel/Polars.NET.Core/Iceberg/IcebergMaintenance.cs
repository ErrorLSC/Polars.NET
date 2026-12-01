using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Delta;

namespace Polars.NET.Core.Iceberg;

/// <summary>
/// Table maintenance of Iceberg tables: expiring old snapshots (<see cref="ExpireSnapshots"/>) and removing orphan files
/// (<see cref="OrphanFiles"/>), as Iceberg's Java library does them. Tables of every format version (1 to 3): neither
/// writes data.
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
    /// <exception cref="IcebergException">The table's <c>gc.enabled</c> is false, the commit failed, or files of the expired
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
        using IcebergTableFiles t = IcebergKernelWrite.Open(location, cloud);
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
    /// <exception cref="IcebergException">The table's <c>gc.enabled</c> is false, or its files are not where its metadata says.</exception>
    public static List<string> FindOrphanFiles(string location, TimeSpan? olderThan, CloudArgs? cloud) =>
        DualMode.Sync(FindOrphanFilesAsync(location, olderThan, cloud, async: false, default));

    /// <inheritdoc cref="FindOrphanFiles(string, TimeSpan?, CloudArgs?)"/>
    /// <param name="async">Whether to run asynchronously.</param>
    /// <param name="cancellationToken">Cancels the search.</param>
    public static ValueTask<List<string>> FindOrphanFilesAsync(string location, TimeSpan? olderThan, CloudArgs? cloud, bool async, CancellationToken cancellationToken) =>
        OrphansAsync(location, olderThan, cloud, remove: false, async, cancellationToken);

    /// <summary>Removes the orphan files of the table at a path (those <see cref="FindOrphanFiles"/> finds).</summary>
    /// <inheritdoc cref="FindOrphanFiles(string, TimeSpan?, CloudArgs?)"/>
    /// <exception cref="IcebergException">The table's <c>gc.enabled</c> is false, its files are not where its metadata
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
        using IcebergTableFiles t = IcebergKernelWrite.Open(location, cloud);
        using PathTable table = await LoadAsync(t, location, async, cancellationToken).ConfigureAwait(false);
        return await OrphansAsync(t, table.Metadata, $"at {location}", table.Location!, age, remove, async, cancellationToken).ConfigureAwait(false);
    }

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
        IWritableFileSystem listing = PathTables.SameLocation(m.Location, t.Root) ? t.Store : TableStorage.Open(DeltaKernelScan.Combine("", m.Location), t.Cloud).Store;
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
