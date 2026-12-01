using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Evolution;

/// <summary>
/// Commits <see cref="TableEdit"/>s to a table as one change (<see cref="TableEditor"/>): nothing else in the commit, no
/// data written. A commit another writer beat is made again on the table as it is then (the edits applied and checked
/// anew), up to <c>commit.retry.num-retries</c> times.
/// </summary>
internal static class AlterTable
{
    /// <summary>Applies <paramref name="edits"/> to the table <paramref name="target"/> holds and commits them.</summary>
    /// <param name="target">The table.</param>
    /// <param name="edits">The edits, in order (each sees what the ones before it made).</param>
    /// <param name="async">Whether to run asynchronously.</param>
    /// <param name="cancellationToken">Cancels until the commit is sent.</param>
    /// <returns>The change committed; null when the edits change nothing (nothing is committed).</returns>
    /// <exception cref="IcebergException">An edit is not one the table takes, the table is not of format version 2, or other
    /// writers committed first every time.</exception>
    public static async ValueTask<TableChange?> RunAsync(ICommitTarget target, IReadOnlyList<TableEdit> edits, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(edits);
        RetryPolicy retry = RetryPolicy.Of(target.Metadata.Properties);
        for (int attempt = 1; ; attempt++)
        {
            TableMetadata m = target.Metadata;
            if (m.FormatVersion != MetadataJson.FormatVersion)
                throw new IcebergException($"The table {target.Name} is of format version {m.FormatVersion}; its schema, partitioning and properties are "
                                           + "changed here on version 2 tables only.");
            if (TableEditor.Apply(m, edits, target.Name) is not { } change) return null;
            cancellationToken.ThrowIfCancellationRequested();
            if (await target.TryCommitAsync(change, async).ConfigureAwait(false)) return change;
            if (attempt > retry.Retries)
                throw new IcebergException($"The change to the table {target.Name} failed {attempt} times: other writers committed first each time.");
            await DualMode.Delay(retry.Wait(attempt), async, cancellationToken).ConfigureAwait(false);
            await target.RefreshAsync(async, cancellationToken).ConfigureAwait(false);
        }
    }
}
