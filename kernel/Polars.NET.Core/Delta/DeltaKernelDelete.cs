using Kaminari.Sazanami.Bitmaps;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Skipping;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.Wrappers;
using Kaminari.Sazanami.Concurrency;
using Polars.NET.Core.Helpers;

namespace Polars.NET.Core.Delta;

/// <summary>What a delete did.</summary>
/// <param name="Version">The version committed; null when no row matched and nothing was committed.</param>
/// <param name="DeletedRows">Rows deleted.</param>
/// <param name="RemovedFiles">Data files removed, including those replaced by a rewrite or given a new deletion vector.</param>
/// <param name="AddedFiles">Data files added: rewrites and files re-added with a deletion vector.</param>
/// <param name="DeletionVectorsAdded">Files whose deleted rows were recorded in a deletion vector.</param>
/// <param name="RewrittenFiles">Files rewritten without the deleted rows.</param>
/// <param name="ChangeFiles">Change data files written for the change data feed.</param>
internal sealed record DeltaDeleteResult(
    long? Version, long DeletedRows, int RemovedFiles, int AddedFiles, int DeletionVectorsAdded, int RewrittenFiles, int ChangeFiles);

/// <summary>
/// Deletes rows from a Delta table through the managed kernel. The engine finds the matching rows file by file; per
/// file the kernel removes it (every live row matched), marks the rows in a deletion vector (the table has them
/// enabled), or has the engine rewrite it without them. On a table with the change data feed, the deleted rows are
/// also written as change data. The public Delta API calls it.
/// </summary>
internal static class DeltaKernelDelete
{
    /// <summary>Deletes the rows matching <paramref name="predicate"/>; with no predicate, every row.</summary>
    /// <param name="tablePath">The table location: a local directory or a cloud URL.</param>
    /// <param name="predicate">The rows to delete, over the table's logical columns; consumed. A row for which it is
    /// null is kept. Null deletes every row.</param>
    /// <param name="fileFilter">Optional: a predicate that every deleted row satisfies, used to leave out files that
    /// hold none (and to narrow what counts as a conflicting concurrent write). It does not choose rows.</param>
    /// <param name="cloud">Cloud settings for a cloud URL.</param>
    public static DeltaDeleteResult Delete(string tablePath, ExprHandle? predicate, Predicate? fileFilter = null, CloudArgs? cloud = null) =>
        DualMode.Sync(DeleteAsync(tablePath, predicate, fileFilter, cloud, async: false, default));

    /// <inheritdoc cref="Delete"/>
    /// <param name="async">Whether to run asynchronously (the engine's part on a thread of its own: <see cref="EngineWork"/>).</param>
    /// <param name="cancellationToken">Cancels the delete until its commit is sent (the files written are then deleted).</param>
    public static async ValueTask<DeltaDeleteResult> DeleteAsync(
        string tablePath, ExprHandle? predicate, Predicate? fileFilter, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        // Retried as a whole on a commit conflict, each attempt with its own copy of the predicate.
        try
        {
            return await ConflictRetry.RunAsync(
                (a, ct) => DeleteOnceAsync(tablePath, predicate is null ? null : PolarsWrapper.CloneExpr(predicate), fileFilter, cloud, a, ct),
                async, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            predicate?.Dispose();
        }
    }

    private static async ValueTask<DeltaDeleteResult> DeleteOnceAsync(
        string tablePath, ExprHandle? predicate, Predicate? fileFilter, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        DmlTable? opened = null;
        try
        {
            if (predicate is null && fileFilter is not null)
                throw new ArgumentException("A file filter narrows a predicate; without a predicate every row is deleted.", nameof(fileFilter));

            DmlTable table = opened = await DmlTable.OpenAsync(tablePath, cloud, async, cancellationToken).ConfigureAwait(false);
            (Transaction transaction, DmlPlan plan, long deleted)? planned = await EngineWork.RunAsync(Prepare, async, cancellationToken).ConfigureAwait(false);
            if (planned is not var (transaction, plan, deleted)) return new DeltaDeleteResult(null, 0, 0, 0, 0, 0, 0);

            long version = await transaction.CommitAsync(null, async, cancellationToken).ConfigureAwait(false);
            await DeltaKernelWrite.TryCheckpointAsync(table.FileSystem, tablePath, version, cloud, async).ConfigureAwait(false);
            return new DeltaDeleteResult(
                version, deleted, plan.Removes.Count, plan.Adds.Count, plan.VectorsAdded, plan.Rewritten, plan.ChangeFiles.Count);

            // The engine's part: the matching rows found and the files planned (rewrites written); null when no row matches.
            (Transaction, DmlPlan, long)? Prepare(CancellationToken token)
            {
                Snapshot snapshot = table.Snapshot;
                IReadOnlyList<AddAction> candidates = fileFilter is null ? snapshot.Files : snapshot.FilesMatching(fileFilter);

                var transaction = Transaction.Start(table.FileSystem, snapshot, "DELETE");
                transaction.ReadPredicate(fileFilter).ReadFiles(candidates);
                string predicateText = predicate is null ? "true" : PolarsWrapper.ExprToString(predicate);
                transaction.WithParameter("predicate", JsonText.StringArray([predicateText]));

                var plan = new DmlPlan(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
                long deleted = 0;
                if (predicate is null)
                {
                    // Every row: remove every file. The change data feed derives the deleted rows from the removes.
                    foreach (AddAction file in candidates)
                    {
                        plan.Remove(file);
                        deleted += table.LiveRows(file);
                    }
                }
                else
                {
                    using RowsByFile hits = table.MatchingRows(candidates, predicate);
                    predicate = null; // consumed
                    deleted = hits.TotalRows;
                    PlanFiles(table, candidates, hits, plan, token);
                }

                if (plan.IsEmpty) return null;

                plan.AddTo(transaction);
                transaction.WithMetric("numDeletedRows", deleted);
                return (transaction, plan, deleted);
            }
        }
        finally
        {
            predicate?.Dispose();
            if (opened is not null) await opened.CloseAsync(async).ConfigureAwait(false);
        }
    }

    private static void PlanFiles(DmlTable table, IReadOnlyList<AddAction> candidates, RowsByFile hits, DmlPlan plan, CancellationToken cancellationToken)
    {
        Snapshot snapshot = table.Snapshot;
        bool useVectors = table.DeletionVectorsEnabled;
        var marked = new List<(AddAction File, RoaringBitmap64 Rows)>();
        var keptFrames = new List<LazyFrameHandle>();    // live rows of rewritten files
        var deletedFrames = new List<LazyFrameHandle>();
        try
        {
            foreach (var (index, rows) in hits.OrderBy(h => h.Key))
            {
                AddAction file = candidates[index];
                if (table.ChangeFeedEnabled) deletedFrames.Add(table.ScanFile(file, onlyRows: rows));

                long live = table.LiveRows(file);
                if (rows.Cardinality >= live)
                {
                    plan.Remove(file);
                }
                else if (useVectors)
                {
                    marked.Add((file, rows));
                }
                else
                {
                    keptFrames.Add(table.ScanFile(file, dropRows: rows));
                    plan.CopiedRows += live - rows.Cardinality;
                    plan.Remove(file);
                    plan.Rewritten++;
                }
            }

            plan.MarkDeleted(table, marked);

            // The rows the rewritten files keep, streamed into new files (rows unchanged: no NOT NULL check).
            LazyFrameHandle? kept = DmlTable.Concat(keptFrames);
            if (kept is not null)
                // The rows a DELETE keeps are not checked against the constraints (as Spark).
                plan.Adds.AddRange(DeltaKernelWrite.WriteFiles(table, kept, snapshot.Schema, plan.Now, checkNotNull: false, checkConstraints: false,
                    cancellationToken: cancellationToken));

            // On a table with the change data feed, every deleted row is written as change data.
            LazyFrameHandle? all = DmlTable.Concat(deletedFrames);
            if (all is not null)
                plan.ChangeFiles.AddRange(DeltaKernelWrite.WriteChangeFiles(table, DmlTable.WithChangeType(all, "delete"), snapshot.Schema, cancellationToken));
        }
        finally
        {
            foreach (LazyFrameHandle frame in keptFrames.Concat(deletedFrames)) frame.Dispose();
        }
    }
}
