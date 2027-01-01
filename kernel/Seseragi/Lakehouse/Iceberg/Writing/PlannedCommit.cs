using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>
/// Commits of changes whose files are made from rows the table holds (row-level changes, compactions): planned on the
/// table as it is, and planned again when what another writer committed meanwhile conflicts with them.
/// </summary>
internal static class PlannedCommit
{
    /// <summary>
    /// Plans a change and commits it. A conflict (<see cref="IcebergCommitConflictException"/>) deletes the files of the
    /// plan, reads the table again and plans anew, up to <c>commit.retry.num-retries</c> times; any other failure deletes
    /// them too, unless whether the commit took is not known.
    /// </summary>
    /// <param name="target">The table.</param>
    /// <param name="files">The storage of the table's files, rooted where the locations place them (opened in the mode given).</param>
    /// <param name="plan">
    /// The change, for the table as the metadata given describes it; null: nothing is to change. Each file it writes is
    /// added to the list given as soon as it is there (one it removes again itself is not).
    /// </param>
    /// <param name="async">Whether to run asynchronously.</param>
    /// <param name="cancellationToken">Cancels until the commit is sent.</param>
    /// <returns>The snapshot committed; null when the plan changes nothing.</returns>
    /// <remarks>
    /// The commit has retries of its own (<see cref="SnapshotProducer"/>): a commit lost waits and is made again, which is
    /// where a conflict is found. So there is a wait before each conflict, and none here.
    /// </remarks>
    public static async ValueTask<Snapshot?> RunAsync(ICommitTarget target, Func<TableLocations, bool, CancellationToken, ValueTask<IWritableFileSystem>> files,
        Func<TableMetadata, List<ContentFile>, ValueTask<SnapshotChange?>> plan, bool async, CancellationToken cancellationToken)
    {
        for (int attempt = 1; ; attempt++)
        {
            TableMetadata m = target.Metadata;
            List<ContentFile> written = [];
            try
            {
                if (await plan(m, written).ConfigureAwait(false) is not { } change) return null;
                TableLocations locations = TableLocations.Of(m);
                IWritableFileSystem store = await files(locations, async, cancellationToken).ConfigureAwait(false);
                return await SnapshotProducer.CommitAsync(target, store, locations, change, async, cancellationToken).ConfigureAwait(false);
            }
            catch (IcebergCommitConflictException) when (attempt <= RetryPolicy.Of(m.Properties).Retries)
            {
                // Made again on the table as the other writer left it: these files are not the table's.
                await DeleteAsync(m, files, written, async).ConfigureAwait(false);
                await target.RefreshAsync(async, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception e) when (e is not IcebergCommitStateUnknownException)
            {
                await DeleteAsync(m, files, written, async).ConfigureAwait(false);
                throw;
            }
        }
    }

    /// <summary>
    /// Deletes data and delete files that did not become the table's, each path once (the deletion vectors of one Puffin
    /// file share it). Not cancelled: they go whatever stopped the write.
    /// </summary>
    public static async ValueTask DeleteAsync(TableMetadata m, Func<TableLocations, bool, CancellationToken, ValueTask<IWritableFileSystem>> files,
        IReadOnlyCollection<ContentFile> written, bool async)
    {
        if (written.Count == 0) return;
        TableLocations locations = TableLocations.Of(m);
        IWritableFileSystem store = await files(locations, async, CancellationToken.None).ConfigureAwait(false);
        foreach (string file in written.Select(static f => f.FilePath).Distinct(StringComparer.Ordinal))
            await store.DeleteAsync(locations.Relative(file), async, CancellationToken.None).ConfigureAwait(false);
    }
}
