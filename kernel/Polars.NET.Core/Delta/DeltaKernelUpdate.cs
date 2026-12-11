using Kaminari.Sazanami.Bitmaps;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Skipping;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.Wrappers;
using Kaminari.Sazanami.Concurrency;
using Polars.NET.Core.Helpers;

namespace Polars.NET.Core.Delta;

/// <summary>What an update did.</summary>
/// <param name="Version">The version committed; null when no row matched and nothing was committed.</param>
/// <param name="UpdatedRows">Rows updated.</param>
/// <param name="CopiedRows">Rows written again unchanged, because their file was rewritten.</param>
/// <param name="RemovedFiles">Data files removed, including those given a new deletion vector.</param>
/// <param name="AddedFiles">Data files added: updated rows, rewrites, and files re-added with a deletion vector.</param>
/// <param name="DeletionVectorsAdded">Files whose old rows were marked in a deletion vector.</param>
/// <param name="RewrittenFiles">Files rewritten whole with the updated rows in place.</param>
/// <param name="ChangeFiles">Change data files written for the change data feed.</param>
internal sealed record DeltaUpdateResult(
    long? Version, long UpdatedRows, long CopiedRows, int RemovedFiles, int AddedFiles, int DeletionVectorsAdded, int RewrittenFiles,
    int ChangeFiles);

/// <summary>
/// Updates rows of a Delta table through the managed kernel. The engine finds the matching rows file by file. With
/// deletion vectors on, the old rows are marked deleted and the updated rows written to new files; otherwise each
/// file with a match is rewritten with the updated rows in place. On a table with the change data feed, the rows
/// before and after are written as change data (update_preimage, update_postimage). The public Delta API calls it.
/// </summary>
internal static class DeltaKernelUpdate
{
    /// <summary>Sets columns of the rows matching <paramref name="predicate"/>; with no predicate, of every row.</summary>
    /// <param name="tablePath">The table location: a local directory or a cloud URL.</param>
    /// <param name="predicate">The rows to update, over the table's logical columns; consumed. A row for which it is
    /// null is not updated.</param>
    /// <param name="assignments">Column name and new value, over the row before the update; consumed. Each value is
    /// cast to the column's type; a value that does not fit fails the update.</param>
    /// <param name="fileFilter">Optional: a predicate every updated row satisfies, to leave out files without one.</param>
    /// <param name="cloud">Cloud settings for a cloud URL.</param>
    public static DeltaUpdateResult Update(
        string tablePath, ExprHandle? predicate, IReadOnlyList<(string Column, ExprHandle Value)> assignments,
        Predicate? fileFilter = null, CloudArgs? cloud = null) =>
        DualMode.Sync(UpdateAsync(tablePath, predicate, assignments, fileFilter, cloud, async: false, default));

    /// <inheritdoc cref="Update"/>
    /// <param name="async">Whether to run asynchronously (the engine's part on a thread of its own: <see cref="EngineWork"/>).</param>
    /// <param name="cancellationToken">Cancels the update until its commit is sent (the files written are then deleted).</param>
    public static async ValueTask<DeltaUpdateResult> UpdateAsync(
        string tablePath, ExprHandle? predicate, IReadOnlyList<(string Column, ExprHandle Value)> assignments,
        Predicate? fileFilter, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        // Retried as a whole on a commit conflict, each attempt with its own copies of the expressions.
        try
        {
            return await ConflictRetry.RunAsync((a, ct) => UpdateOnceAsync(
                tablePath, predicate is null ? null : PolarsWrapper.CloneExpr(predicate),
                [.. assignments.Select(a => (a.Column, PolarsWrapper.CloneExpr(a.Value)))], fileFilter, cloud, a, ct), async, cancellationToken)
                .ConfigureAwait(false);
        }
        finally
        {
            predicate?.Dispose();
            foreach (var (_, value) in assignments) value.Dispose();
        }
    }

    private static async ValueTask<DeltaUpdateResult> UpdateOnceAsync(
        string tablePath, ExprHandle? predicate, IReadOnlyList<(string Column, ExprHandle Value)> assignments,
        Predicate? fileFilter, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        DmlTable? opened = null;
        try
        {
            if (assignments.Count == 0) throw new ArgumentException("An update sets at least one column.", nameof(assignments));
            if (predicate is null && fileFilter is not null)
                throw new ArgumentException("A file filter narrows a predicate; without a predicate every row is updated.", nameof(fileFilter));
            var duplicate = assignments.GroupBy(a => a.Column, StringComparer.Ordinal).FirstOrDefault(g => g.Count() > 1);
            if (duplicate is not null) throw new DeltaException($"An update sets the column '{duplicate.Key}' twice: set it once.");

            DmlTable table = opened = await DmlTable.OpenAsync(tablePath, cloud, async, cancellationToken).ConfigureAwait(false);
            Snapshot snapshot = table.Snapshot;
            var identity = IdentityColumns.Of(snapshot.Schema).Select(c => c.Name).ToHashSet(StringComparer.Ordinal);
            foreach (var (column, _) in assignments)
            {
                if (snapshot.Schema.Field(column) is null)
                    throw new DeltaException($"The table has no column '{column}' to set (its columns: {string.Join(", ", snapshot.Schema.Fields.Select(f => f.Name))}).");
                if (identity.Contains(column)) throw DeltaKernelIdentity.UpdateNotSupported(column);
            }

            IReadOnlyList<AddAction> candidates = fileFilter is null ? snapshot.Files : snapshot.FilesMatching(fileFilter);
            var transaction = Transaction.Start(table.FileSystem, snapshot, "UPDATE");
            transaction.ReadPredicate(fileFilter).ReadFiles(candidates);
            string predicateText = predicate is null ? "true" : PolarsWrapper.ExprToString(predicate);
            transaction.WithParameter("predicate", JsonText.StringArray([predicateText]));

            // Every live row matches without a predicate.
            ExprHandle matchAll = predicate ?? PolarsWrapper.Lit(true);
            predicate = null;
            (DmlPlan plan, long updated)? planned;
            try
            {
                planned = await EngineWork.RunAsync(Prepare, async, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                matchAll.Dispose(); // consumed by the work; released here when it was cancelled before it began
            }
            if (planned is not var (plan, updated)) return new DeltaUpdateResult(null, 0, 0, 0, 0, 0, 0, 0);

            long version = await transaction.CommitAsync(null, async, cancellationToken).ConfigureAwait(false);
            await DeltaKernelWrite.TryCheckpointAsync(table.FileSystem, tablePath, version, async).ConfigureAwait(false);
            return new DeltaUpdateResult(
                version, updated, plan.CopiedRows, plan.Removes.Count, plan.Adds.Count, plan.VectorsAdded, plan.Rewritten, plan.ChangeFiles.Count);

            // The engine's part: the matching rows found and the new files written; null when no row matches.
            (DmlPlan, long)? Prepare(CancellationToken token)
            {
                using RowsByFile hits = table.MatchingRows(candidates, matchAll);
                long updated = hits.TotalRows;
                if (updated == 0) return null;
                var plan = new DmlPlan(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
                Apply(table, candidates, hits, assignments, plan, token);
                plan.AddTo(transaction);
                transaction.WithMetric("numUpdatedRows", updated);
                return (plan, updated);
            }
        }
        finally
        {
            predicate?.Dispose();
            foreach (var (_, value) in assignments) value.Dispose();
            if (opened is not null) await opened.CloseAsync(async).ConfigureAwait(false);
        }
    }

    private static void Apply(
        DmlTable table, IReadOnlyList<AddAction> candidates, RowsByFile hits,
        IReadOnlyList<(string Column, ExprHandle Value)> assignments, DmlPlan plan, CancellationToken cancellationToken)
    {
        Snapshot snapshot = table.Snapshot;
        bool useVectors = table.DeletionVectorsEnabled;
        List<(AddAction File, RoaringBitmap64 Rows)> marked = [];
        List<LazyFrameHandle> written = [];   // rows of new data files
        List<LazyFrameHandle> preimages = [];
        List<LazyFrameHandle> postimages = [];
        try
        {
            foreach (var (index, rows) in hits.OrderBy(h => h.Key))
            {
                AddAction file = candidates[index];
                if (table.ChangeFeedEnabled)
                {
                    preimages.Add(table.ScanFile(file, onlyRows: rows));
                    postimages.Add(Assign(table, table.ScanFile(file, onlyRows: rows), assignments, onlyListed: null));
                }

                if (useVectors && rows.Cardinality < table.LiveRows(file))
                {
                    // The old rows are deleted; the updated ones go to a new file.
                    marked.Add((file, rows));
                    written.Add(Assign(table, table.ScanFile(file, onlyRows: rows), assignments, onlyListed: null));
                }
                else
                {
                    // The whole file again, the matching rows updated in place.
                    long live = table.LiveRows(file);
                    plan.CopiedRows += live - rows.Cardinality;
                    LazyFrameHandle all = table.ScanFile(file, withRowIndex: true);
                    written.Add(Assign(table, all, assignments, onlyListed: rows));
                    plan.Remove(file);
                    plan.Rewritten++;
                }
            }

            plan.MarkDeleted(table, marked);

            LazyFrameHandle? newRows = DmlTable.Concat(written);
            if (newRows is not null)
                plan.Adds.AddRange(DeltaKernelWrite.WriteFiles(table, newRows, snapshot.Schema, plan.Now, checkNotNull: true, cancellationToken: cancellationToken));

            if (preimages.Count > 0)
            {
                var changes = new List<LazyFrameHandle>
                {
                    DmlTable.WithChangeType(DmlTable.Concat(preimages)!, "update_preimage"),
                    DmlTable.WithChangeType(DmlTable.Concat(postimages)!, "update_postimage"),
                };
                plan.ChangeFiles.AddRange(DeltaKernelWrite.WriteChangeFiles(table, DmlTable.Concat(changes)!, snapshot.Schema, cancellationToken));
            }
        }
        finally
        {
            foreach (LazyFrameHandle frame in written.Concat(preimages).Concat(postimages)) frame.Dispose();
        }
    }

    /// <summary>
    /// The table's columns of <paramref name="rows"/>, the assigned ones set to their new values (cast to the
    /// column type). With <paramref name="onlyListed"/>, only the rows at those positions are changed; the frame
    /// must then carry the row index column. Under row tracking the rows keep their ids, and changed rows lose
    /// their commit version (the commit's applies).
    /// </summary>
    private static LazyFrameHandle Assign(
        DmlTable table, LazyFrameHandle rows, IReadOnlyList<(string Column, ExprHandle Value)> assignments, RoaringBitmap64? onlyListed)
    {
        StructType schema = table.Snapshot.Schema;
        // Generated columns the update does not set are computed again on the changed rows, from their new values
        // (Spark's); the row index is kept until then.
        var generated = DeltaGeneratedColumns.Of(schema);
        HashSet<string> assigned = [.. assignments.Select(a => a.Column)];
        bool regenerate = generated.Names.Any(n => !assigned.Contains(n));
        string[] extra = regenerate && onlyListed is not null ? [.. table.RowIdColumns, DeltaKernelScan.RowIndexColumn] : table.RowIdColumns;
        var exprs = new ExprHandle[schema.Fields.Count + extra.Length];
        for (int k = 0; k < extra.Length; k++)
        {
            exprs[schema.Fields.Count + k] = extra[k] != DeltaKernelScan.RowCommitVersionColumn
                ? PolarsWrapper.Col(extra[k])
                : onlyListed is null
                    ? PolarsWrapper.Alias(EngineExprs.NullInt64(), extra[k])
                    : PolarsWrapper.Alias(PolarsWrapper.IfElse(DmlTable.RowIsListed(onlyListed), EngineExprs.NullInt64(), PolarsWrapper.Col(extra[k])), extra[k]);
        }
        for (int i = 0; i < schema.Fields.Count; i++)
        {
            StructField field = schema.Fields[i];
            int a = Index(assignments, field.Name);
            if (a < 0)
            {
                exprs[i] = PolarsWrapper.Col(field.Name);
                continue;
            }
            using DataTypeHandle type = DeltaKernelScan.EngineType(field.Type);
            ExprHandle value = PolarsWrapper.ExprCast(
                PolarsWrapper.CloneExpr(assignments[a].Value), PolarsWrapper.DataTypeExprFromDataType(type), strict: true, wrapNumerical: false);
            if (onlyListed is not null)
                value = PolarsWrapper.IfElse(DmlTable.RowIsListed(onlyListed), value, PolarsWrapper.Col(field.Name));
            exprs[i] = PolarsWrapper.Alias(value, field.Name);
        }
        LazyFrameHandle updated = PolarsWrapper.LazySelect(rows, exprs);
        if (!regenerate) return updated;
        updated = generated.Recompute(updated, assigned, () => onlyListed is null ? PolarsWrapper.Lit(true) : DmlTable.RowIsListed(onlyListed));
        return onlyListed is null
            ? updated
            : PolarsWrapper.LazySelect(updated, [.. schema.Fields.Select(f => PolarsWrapper.Col(f.Name)), .. table.RowIdColumns.Select(PolarsWrapper.Col)]);

        static int Index(IReadOnlyList<(string Column, ExprHandle Value)> list, string name)
        {
            for (int i = 0; i < list.Count; i++)
            {
                if (list[i].Column == name) return i;
            }
            return -1;
        }
    }
}
