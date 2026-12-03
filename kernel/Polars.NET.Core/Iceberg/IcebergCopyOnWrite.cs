using System.Text;
using Apache.Arrow;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Wrappers;
using Kaminari.Sazanami.Concurrency;
using Polars.NET.Core.Helpers;

namespace Polars.NET.Core.Iceberg;

/// <summary>
/// Row-level changes copy-on-write: a data file whose every row a predicate matches is removed, one that holds some is
/// written again without them, in one snapshot with any rows added. A commit that another writer's conflicts with is
/// made again on the table as it is then.
/// </summary>
internal static class IcebergCopyOnWrite
{
    /// <summary>
    /// The data files of a snapshot holding rows a predicate matches: those it matches in every row (read only when the
    /// metadata cannot tell) and those it matches in some; and the engine's filters of the predicate (what a file
    /// another writer adds is checked against) and of its negation (the partitions it takes whole).
    /// </summary>
    internal sealed record Found(List<ContentFile> Whole, List<ContentFile> Partial, ScalarExpr? Pushed, ScalarExpr? KeptPushed)
    {
        public static Found None => new([], [], null, null);
    }

    /// <summary>
    /// Finds the files of the scans' snapshot that <paramref name="predicate"/> (not consumed) matches rows of: the
    /// candidates (<see cref="IcebergRowLevel.Find"/>, nothing read); only those that may hold both rows it matches
    /// and rows it does not are read, their rows counted.
    /// </summary>
    public static Found Find(PlannedScans scans, ExprHandle predicate)
    {
        IcebergRowLevel.Candidates candidates = IcebergRowLevel.Find(scans, predicate);
        if (candidates.Files.Count == 0) return new Found([], [], candidates.Pushed, null);
        List<ContentFile> whole = [.. candidates.Files.Values.Where(c => !candidates.Mixed.Contains(c.File.FilePath)).Select(static c => c.File)], partial = [];
        if (candidates.Mixed.Count == 0) return new Found(whole, partial, candidates.Pushed, candidates.KeptPushed);

        // The rows of the files that may hold both, counted file by file: live rows (deletes applied) and those matched.
        LazyFrameHandle scan = scans.Rows(candidates.Mixed, paths: true);
        using DataTypeHandle int64 = PolarsWrapper.NewPrimitiveType((int)PlDataType.Int64);
        LazyFrameHandle counted = PolarsWrapper.LazyGroupByAgg(scan, [PolarsWrapper.Col(PlannedScans.FileColumn)],
        [
            PolarsWrapper.Alias(PolarsWrapper.ExprCast(PolarsWrapper.Len(), PolarsWrapper.DataTypeExprFromDataType(int64), strict: true, wrapNumerical: false), "live"),
            PolarsWrapper.Alias(PolarsWrapper.Sum(PolarsWrapper.ExprCast(PolarsWrapper.FillNull(PolarsWrapper.CloneExpr(predicate), PolarsWrapper.Lit(false)),
                PolarsWrapper.DataTypeExprFromDataType(int64), strict: true, wrapNumerical: false)), "matched"),
        ], null, maintainOrder: false);
        using DataFrameHandle df = PolarsWrapper.LazyCollect(counted, PlEngine.Auto);
        string[] paths = Strings(df, PlannedScans.FileColumn);
        long[] live = DmlTable.Int64Column(df, "live"), matched = DmlTable.Int64Column(df, "matched");
        for (int i = 0; i < paths.Length; i++)
        {
            if (matched[i] == 0) continue;
            (matched[i] == live[i] ? whole : partial).Add(candidates.Files[paths[i]].File);
        }
        return new Found(whole, partial, candidates.Pushed, candidates.KeptPushed);
    }

    private static string[] Strings(DataFrameHandle df, string name)
    {
        using SeriesHandle column = PolarsWrapper.DataFrameGetColumn(df, name);
        using SeriesHandle chunked = PolarsWrapper.SeriesRechunk(column);
        using IArrowArray array = PolarsWrapper.SeriesToArrow(chunked);
        return [.. Enumerable.Range(0, array.Length).Select(i => Encoding.UTF8.GetString(ArrowBytes.Of(array, i)))];
    }

    /// <summary>
    /// Replaces the rows <paramref name="predicate"/> matches (not consumed) with <paramref name="added"/> (data files
    /// written already, none for a delete) in one snapshot: the files it matches in every row removed, those it
    /// matches in some written again without them. A delete that writes no file again is a delete by the metadata
    /// (<see cref="DeleteFiles"/>); others, and every overwrite (<paramref name="overwrite"/>), replace files
    /// (<see cref="OverwriteFiles"/>; an overwrite with the delete files of the partitions it takes whole). A conflicting commit (a file removed meanwhile; with serializable isolation,
    /// <c>write.delete.isolation-level</c>'s default, a file added that may hold a matching row) makes the change again
    /// on the table as it is then, up to <c>commit.retry.num-retries</c> times.
    /// </summary>
    /// <returns>The snapshot committed; null when nothing matched and nothing was added (nothing is committed).</returns>
    /// <remarks>The files of <paramref name="added"/> stay the caller's to remove when this throws.</remarks>
    public static Snapshot? ReplaceRows(IcebergTableFiles t, ICommitTarget target, ExprHandle predicate, IReadOnlyList<ContentFile> added, bool overwrite) =>
        DualMode.Sync(ReplaceRowsAsync(t, target, predicate, added, overwrite, async: false, default));

    /// <inheritdoc cref="ReplaceRows"/>
    /// <remarks>The engine's part (files found, rows kept written again) runs as <see cref="EngineWork"/>; the commit is awaited.</remarks>
    /// <param name="schemaChange">A schema change to commit with the snapshot (the files of <paramref name="added"/> were written by
    /// the schema it makes current); null: none.</param>
    /// <param name="branch">The branch whose rows are replaced (its snapshot read, the snapshot committed to it).</param>
    /// <param name="wapId">The write-audit-publish id the snapshot is staged under (no ref moved to it; Iceberg.PublishChanges publishes it); null: committed to the branch.</param>
    public static async ValueTask<Snapshot?> ReplaceRowsAsync(IcebergTableFiles t, ICommitTarget target, ExprHandle predicate,
        IReadOnlyList<ContentFile> added, bool overwrite, bool async, CancellationToken cancellationToken, TableChange? schemaChange = null, string branch = "main", string? wapId = null)
    {
        for (int attempt = 1; ; attempt++)
        {
            TableMetadata m = target.Metadata;
            List<ContentFile> rewritten = [];
            try
            {
                SnapshotOperation? operation = await EngineWork.RunAsync(Plan, async, cancellationToken).ConfigureAwait(false);
                if (operation is null) return null;
                TableLocations locations = TableLocations.Of(m);
                return await operation.CommitAsync(target, t.Files(locations), locations, async, cancellationToken).ConfigureAwait(false);
            }
            catch (IcebergCommitConflictException) when (attempt <= RetryPolicy.Of(m.Properties).Retries)
            {
                // Made again on the table as the other writer left it: these rewrites are not the table's.
                await IcebergKernelWrite.DeleteDataFilesAsync(t, m, rewritten, async).ConfigureAwait(false);
                await target.RefreshAsync(async, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception e) when (e is not IcebergCommitStateUnknownException)
            {
                await IcebergKernelWrite.DeleteDataFilesAsync(t, m, rewritten, async).ConfigureAwait(false);
                throw;
            }

            // The engine's part: the files found, those holding rows kept written again; null when nothing changes.
            SnapshotOperation? Plan(CancellationToken token)
            {
                PlannedScans? scans = Kaminari.Seseragi.Lakehouse.Iceberg.Writing.SnapshotProducer.Head(m, branch, target.Name) is { } snapshot ? new PlannedScans(t, m, snapshot, branch) : null;
                Found found = scans is null ? Found.None : Find(scans, predicate);
                if (found.Whole.Count + found.Partial.Count == 0 && added.Count == 0 && schemaChange is null) return null;
                token.ThrowIfCancellationRequested();
                if (found.Partial.Count > 0)
                    rewritten = IcebergKernelWrite.WriteDataFiles(t, m, KeptRows(scans!, found.Partial, predicate), null, token, lineage: IcebergRowLineage.Kept(m));
                HashSet<string> removed = [.. found.Whole.Concat(found.Partial).Select(f => f.FilePath)];
                IsolationLevel isolation = Isolation.Of(m.Properties, "delete");
                return overwrite || rewritten.Count > 0 || added.Count > 0
                    ? new OverwriteFiles
                    {
                        Added = [.. added, .. rewritten], Removed = removed, BaseSnapshotId = scans?.Snapshot?.SnapshotId, ConflictDetectionFilter = found.Pushed,
                        Isolation = isolation, SchemaChange = schemaChange, Branch = branch, WapId = wapId,
                        // An overwrite by a predicate takes the delete files of the partitions it takes whole, as Java's by a row
                        // filter; a delete that writes files again keeps them (Java's copy-on-write delete names its files).
                        RowFilter = overwrite ? RowFilter.Of(m, found.KeptPushed) : null,
                    }
                    : new DeleteFiles
                    {
                        Removed = removed, RowFilter = RowFilter.Of(m, found.KeptPushed), BaseSnapshotId = scans?.Snapshot?.SnapshotId,
                        ConflictDetectionFilter = found.Pushed, Isolation = isolation, Branch = branch, WapId = wapId,
                    };
            }
        }
    }

    /// <summary>
    /// The rows of <paramref name="files"/> (deletes applied) that the predicate does not match, with their row lineage
    /// (carried as they are) when the table keeps it; <paramref name="predicate"/> not consumed.
    /// </summary>
    private static LazyFrameHandle KeptRows(PlannedScans scans, IEnumerable<ContentFile> files, ExprHandle predicate) =>
        PolarsWrapper.LazyFilter(scans.Rows(files.Select(f => f.FilePath).ToHashSet(StringComparer.Ordinal), lineage: IcebergRowLineage.Kept(scans.Metadata)),
            IcebergRowLevel.Kept(predicate));
}
