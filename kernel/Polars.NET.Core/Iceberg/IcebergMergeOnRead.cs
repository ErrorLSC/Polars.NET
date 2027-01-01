using Apache.Arrow;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Wrappers;
using Kaminari.Sazanami.Concurrency;
using Polars.NET.Core.Helpers;

namespace Polars.NET.Core.Iceberg;

/// <summary>
/// Deletes merge-on-read (<c>write.delete.mode</c> <c>merge-on-read</c>), as Spark (with Iceberg 1.12) makes them: the
/// rows deleted are written to position delete files (format version 2) or deletion vectors (3), the data files stay.
/// </summary>
internal static class IcebergMergeOnRead
{
    /// <summary>
    /// Deletes the rows <paramref name="predicate"/> matches (not consumed; null: kept): when every data file it may
    /// match it matches in every row by the metadata alone (partition values, metrics), those files are removed
    /// (<see cref="DeleteFiles"/>); otherwise every row it matches, in every file, is written to position delete files
    /// (<see cref="RowDelta"/>): one per data file (<c>write.delete.granularity</c> <c>file</c>, the default), holding
    /// again the rows of the delete files of that data file alone, which are removed; or one per partition
    /// (<c>partition</c>). One <c>delete</c> snapshot. A commit another writer's conflicts with (a data file deleted
    /// from removed meanwhile; with serializable isolation, a data file added that may hold a matching row) is made again
    /// on the table as it is then, up to <c>commit.retry.num-retries</c> times; delete files another writer added
    /// meanwhile do not conflict.
    /// </summary>
    /// <returns>The snapshot committed; null when nothing matched (nothing is committed).</returns>
    public static Snapshot? Delete(IcebergTableFiles t, ICommitTarget target, ExprHandle predicate) =>
        DualMode.Sync(DeleteAsync(t, target, predicate, async: false, default));

    /// <inheritdoc cref="Delete"/>
    /// <remarks>The engine's part (rows found, delete files written) runs as <see cref="EngineWork"/>; the commit is awaited.</remarks>
    /// <param name="branch">The branch whose rows are deleted.</param>
    /// <param name="wapId">The write-audit-publish id the snapshot is staged under (no ref moved to it; Iceberg.PublishChanges publishes it); null: committed to the branch.</param>
    public static async ValueTask<Snapshot?> DeleteAsync(IcebergTableFiles t, ICommitTarget target, ExprHandle predicate, bool async,
        CancellationToken cancellationToken, string branch = "main", string? wapId = null)
    {
        return await PlannedCommit.RunAsync(target, t.FilesAsync, async (m, written) =>
        {
            if (SnapshotProducer.Head(m, branch, target.Name) is not { } snapshot) return null;
            TableLocations locations = TableLocations.Of(m);
            IWritableFileSystem store = await t.FilesAsync(locations, async, cancellationToken).ConfigureAwait(false);
            return await EngineWork.RunAsync(token => Plan(m, snapshot, locations, store, written, token), async, cancellationToken).ConfigureAwait(false);
        }, async, cancellationToken).ConfigureAwait(false);

        // The engine's part: the rows found and the delete files written; null when no row matches.
        SnapshotChange? Plan(TableMetadata m, Snapshot snapshot, TableLocations locations, IWritableFileSystem store, List<ContentFile> written, CancellationToken token)
        {
            var scans = new PlannedScans(t, m, snapshot, branch);
            IcebergRowLevel.Candidates candidates = IcebergRowLevel.Find(scans, predicate);
            if (candidates.Files.Count == 0) return null;
            RowLevelChange change = new(m, RowLevelCommand.Delete, snapshot.SnapshotId, candidates.Pushed) { Branch = branch, WapId = wapId };
            // Every row of every candidate matches by the metadata: the data files go, with the delete files of the partitions
            // the predicate takes whole (others stay, as Java leaves them).
            if (candidates.Mixed.Count == 0)
                return change.Remove(candidates.Files.Keys.ToHashSet(StringComparer.Ordinal), RowFilter.Of(m, candidates.KeptPushed)).ChangeFor(m);
            using DeletedRowsByFile positions = Positions(scans, candidates.Files.Keys.ToHashSet(StringComparer.Ordinal), predicate);
            if (positions.Count == 0) return null;
            token.ThrowIfCancellationRequested();
            DeletedRowFiles deletes = WriteDeleteFiles(t, m, locations, store, candidates.Files, positions);
            written.AddRange(deletes.Files);
            return change.Delta([], deletes).ChangeFor(m);
        }
    }

    /// <summary>
    /// The positions of the rows <paramref name="predicate"/> (not consumed) matches in <paramref name="files"/> (rows
    /// deleted already not among them), by data file path as the manifests name it: read by the engine over the
    /// table's scan with each row's file and position.
    /// </summary>
    internal static DeletedRowsByFile Positions(PlannedScans scans, IReadOnlySet<string> files, ExprHandle predicate)
    {
        LazyFrameHandle matched = PolarsWrapper.LazyFilter(scans.Rows(files, paths: true, positions: true), PolarsWrapper.CloneExpr(predicate));
        return PositionsOf(matched);
    }

    /// <summary>
    /// The positions of <paramref name="rows"/> (consumed; with <see cref="PlannedScans.FileColumn"/> and
    /// <see cref="PlannedScans.PositionColumn"/>), by data file path as the manifests name it.
    /// </summary>
    internal static DeletedRowsByFile PositionsOf(LazyFrameHandle rows)
    {
        LazyFrameHandle selected = PolarsWrapper.LazySelect(rows, [PolarsWrapper.Col(PlannedScans.FileColumn), PolarsWrapper.Col(PlannedScans.PositionColumn)]);
        using DataFrameHandle df = PolarsWrapper.LazyCollect(selected, PlEngine.Auto);
        using IArrowArray paths = EngineExprs.ArrowColumn(df, PlannedScans.FileColumn);
        using var positions = (Int64Array)EngineExprs.ArrowColumn(df, PlannedScans.PositionColumn);
        DeletedRowsByFile byFile = [];
        try
        {
            byFile.Add(paths, positions.Values);
            return byFile;
        }
        catch
        {
            byFile.Dispose();
            throw;
        }
    }

    /// <summary>The delete files of <paramref name="positions"/>, written on this thread (<see cref="DeletedRowFiles.WriteAsync"/>).</summary>
    internal static DeletedRowFiles WriteDeleteFiles(IcebergTableFiles t, TableMetadata m, TableLocations locations, IWritableFileSystem store,
        Dictionary<string, ScanTask> candidates, DeletedRowsByFile positions) =>
        DualMode.Sync(DeletedRowFiles.WriteAsync(m, store, locations, (file, async, cancellationToken) => t.ReadingAsync(file, locations, async, cancellationToken),
            t.Location, candidates, positions, async: false, default));
}
