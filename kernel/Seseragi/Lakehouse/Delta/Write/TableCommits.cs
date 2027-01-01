using Kaminari.Seseragi.Lakehouse.Engine;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>What every write does around its actions: the table loaded, the commit, and a checkpoint when one is due.</summary>
internal static class TableCommits
{
    /// <summary>Commits, then writes a checkpoint when one is due (<see cref="TryCheckpointAsync"/>); returns the version.</summary>
    public static async ValueTask<long> CommitAsync(
        Transaction transaction, IWritableFileSystem fileSystem, string tablePath, bool async, CancellationToken cancellationToken)
    {
        long version = await transaction.CommitAsync(null, async, cancellationToken).ConfigureAwait(false);
        await TryCheckpointAsync(fileSystem, tablePath, version, async).ConfigureAwait(false);
        return version;
    }

    /// <summary>
    /// Writes a checkpoint when one is due at <paramref name="version"/>. A checkpoint only speeds up reading: when it
    /// cannot be written the commit stands, and a later commit writes the next one.
    /// </summary>
    /// <remarks>After the commit: not cancelled (the commit stands either way, and a checkpoint begun is finished).</remarks>
    public static async ValueTask TryCheckpointAsync(IWritableFileSystem fileSystem, string tablePath, long version, bool async)
    {
        CancellationToken none = CancellationToken.None;
        try
        {
            Snapshot snapshot = await Snapshot.LoadAsync(fileSystem, version, async, none).ConfigureAwait(false);
            if (!Checkpoints.IsDue(snapshot)) return;
            await Checkpoints.WriteAsync(fileSystem, snapshot, null, async, none).ConfigureAwait(false);
            // With a new checkpoint, older log files may have become unnecessary.
            await LogCleanup.RunAsync(fileSystem, snapshot, null, async, none).ConfigureAwait(false);
        }
        // (Whatever it was: the commit stands, and a failure told now would say it does not.)
        catch (Exception e)
        {
            System.Diagnostics.Trace.TraceWarning($"No checkpoint was written at version {version} of {tablePath}: {e.Message}");
        }
    }

    public static async ValueTask<Snapshot?> TryLoadAsync(IFileSystem fileSystem, bool async,
        CancellationToken cancellationToken)
    {
        try
        {
            return await Snapshot.LoadAsync(fileSystem, null, async, cancellationToken).ConfigureAwait(false);
        }
        catch (DeltaTableNotFoundException)
        {
            return null;
        }
    }
}
