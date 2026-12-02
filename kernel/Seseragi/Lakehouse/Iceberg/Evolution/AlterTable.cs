using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Evolution;

/// <summary>
/// Commits <see cref="TableEdit"/>s to a table as one change (<see cref="TableEditor"/>): nothing else in the commit, no
/// data written (but the empty snapshot of a branch made on a table without a current snapshot, as Java's library makes
/// one). A commit another writer beat is made again on the table as it is then (the edits applied and checked anew), up
/// to <c>commit.retry.num-retries</c> times.
/// </summary>
internal static class AlterTable
{
    /// <summary>Applies <paramref name="edits"/> to the table <paramref name="target"/> holds and commits them.</summary>
    /// <param name="target">The table.</param>
    /// <param name="edits">The edits, in order (each sees what the ones before it made).</param>
    /// <param name="files">The storage of the table's files rooted where the locations place them, for the manifest list of
    /// an empty snapshot; null when the edits make none.</param>
    /// <param name="async">Whether to run asynchronously.</param>
    /// <param name="cancellationToken">Cancels until the commit is sent.</param>
    /// <returns>The change committed; null when the edits change nothing (nothing is committed).</returns>
    /// <exception cref="IcebergException">An edit is not one the table takes, the table is not of format version 2 or 3, or other
    /// writers committed first every time.</exception>
    public static async ValueTask<TableChange?> RunAsync(ICommitTarget target, IReadOnlyList<TableEdit> edits, Func<TableLocations, IWritableFileSystem>? files,
        bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(edits);
        RetryPolicy retry = RetryPolicy.Of(target.Metadata.Properties);
        for (int attempt = 1; ; attempt++)
        {
            TableMetadata m = target.Metadata;
            if (m.FormatVersion is not (2 or 3))
                throw new IcebergException($"The table {target.Name} is of format version {m.FormatVersion}; its schema, partitioning, properties and refs are "
                                           + "changed here on version 2 and 3 tables (Spark's ALTER TABLE ... SET TBLPROPERTIES ('format-version'='2') upgrades it).");
            (Snapshot snapshot, IWritableFileSystem store, string list)? empty = null;
            try
            {
                if (TableEditor.NeedsEmptySnapshot(m, edits))
                    empty = await EmptySnapshotAsync(Upgraded(m, edits), files ?? throw new InvalidOperationException("A branch made on a table without a snapshot needs the table's storage."),
                        async, cancellationToken).ConfigureAwait(false);
                TableChange? change = TableEditor.Apply(m, edits, target.Name, empty?.snapshot);
                if (change?.Added is null && empty is { } unused)
                {
                    await unused.store.DeleteAsync(unused.list, async, CancellationToken.None).ConfigureAwait(false);
                    empty = null;
                }
                if (change is null) return null;
                cancellationToken.ThrowIfCancellationRequested();
                if (await target.TryCommitAsync(change, async).ConfigureAwait(false)) return change;
            }
            catch (Exception e) when (e is not IcebergCommitStateUnknownException && empty is not null)
            {
                await empty.Value.store.DeleteAsync(empty.Value.list, async, CancellationToken.None).ConfigureAwait(false);
                throw;
            }
            // Another writer committed first: this attempt's empty snapshot is not the table's.
            if (empty is { } lost) await lost.store.DeleteAsync(lost.list, async, CancellationToken.None).ConfigureAwait(false);
            if (attempt > retry.Retries)
                throw new IcebergException($"The change to the table {target.Name} failed {attempt} times: other writers committed first each time.");
            await DualMode.Delay(retry.Wait(attempt), async, cancellationToken).ConfigureAwait(false);
            await target.RefreshAsync(async, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>The table as an upgrade among <paramref name="edits"/> leaves its format version (row lineage from 0 on in v3).</summary>
    private static TableMetadata Upgraded(TableMetadata m, IReadOnlyList<TableEdit> edits) =>
        edits.OfType<TableEdit.UpgradeFormatVersion>().Select(static u => u.FormatVersion).DefaultIfEmpty(0).Max() is var v && v > m.FormatVersion
            ? m with { FormatVersion = v, NextRowId = v >= 3 ? m.NextRowId ?? 0 : null }
            : m;

    /// <summary>
    /// An empty snapshot of <paramref name="m"/> (no parent, no manifest: Java's fast append of nothing), its manifest list written.
    /// </summary>
    private static async ValueTask<(Snapshot, IWritableFileSystem, string)> EmptySnapshotAsync(TableMetadata m, Func<TableLocations, IWritableFileSystem> files,
        bool async, CancellationToken cancellationToken)
    {
        TableLocations locations = TableLocations.Of(m);
        IWritableFileSystem store = files(locations);
        long id = SnapshotProducer.NewSnapshotId(m), sequence = m.LastSequenceNumber + 1;
        string list = locations.MetadataFile($"snap-{id}-1-{Guid.NewGuid()}.avro");
        long? firstRowId = RowIds.First(m);
        await ManifestWriter.WriteListAsync(store, locations.Relative(list), id, null, sequence, [], m.FormatVersion, firstRowId, async, cancellationToken).ConfigureAwait(false);
        long timestamp = Math.Max(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), m.LastUpdatedMs);
        var snapshot = new Snapshot(id, null, sequence, timestamp, list, null, SnapshotSummary.Of(null, new SnapshotChange(), [], [], 0, 0, 0),
            m.CurrentSchemaId, firstRowId, firstRowId is null ? null : 0);
        return (snapshot, store, locations.Relative(list));
    }
}
