using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Merging;
using Polars.NET.Core.Wrappers;
using Kaminari.Sazanami.Concurrency;
using Polars.NET.Core.Helpers;

namespace Polars.NET.Core.Iceberg;

/// <summary>
/// Updates of Iceberg tables (SQL <c>UPDATE table SET col = value WHERE predicate</c>), as the table's
/// <c>write.update.mode</c> says and Spark (with Iceberg 1.12) makes them: copy-on-write (the default), every data file
/// holding a row the predicate matches written again with those rows updated (<see cref="OverwriteFiles"/>); or
/// merge-on-read, the updated rows written to new data files (in the partitions their new values fall into) and the
/// old ones to position delete files (<see cref="RowDelta"/>). One <c>overwrite</c> snapshot; nothing is committed when
/// no row matches. A commit another writer's conflicts with is made again on the table as it is then.
/// </summary>
internal static class IcebergUpdate
{
    /// <summary>
    /// Sets the columns of <paramref name="set"/> (values over the row before the update, cast to the column's type: a
    /// value that does not fit fails) in the rows <paramref name="predicate"/> matches (a row it is null for is kept).
    /// Neither is consumed.
    /// </summary>
    /// <returns>The snapshot committed; null when no row matched.</returns>
    /// <exception cref="IcebergException">A column set is not the table's, or set twice.</exception>
    public static Snapshot? Update(IcebergTableFiles t, ICommitTarget target, ExprHandle predicate, IReadOnlyList<MergeAssignment> set) =>
        DualMode.Sync(UpdateAsync(t, target, predicate, set, async: false, default));

    /// <inheritdoc cref="Update"/>
    /// <remarks>The engine's part (rows found, files written) runs as <see cref="EngineWork"/>; the commit is awaited.</remarks>
    /// <param name="branch">The branch whose rows are updated.</param>
    /// <param name="wapId">The write-audit-publish id the snapshot is staged under (no ref moved to it; Iceberg.PublishChanges publishes it); null: committed to the branch.</param>
    public static async ValueTask<Snapshot?> UpdateAsync(IcebergTableFiles t, ICommitTarget target, ExprHandle predicate, IReadOnlyList<MergeAssignment> set,
        bool async, CancellationToken cancellationToken, string branch = "main", string? wapId = null)
    {
        for (int attempt = 1; ; attempt++)
        {
            TableMetadata m = target.Metadata;
            if (Kaminari.Seseragi.Lakehouse.Iceberg.Writing.SnapshotProducer.Head(m, branch, target.Name) is not { } snapshot) return null;
            Check(m.CurrentSchema, set, t.Location);
            TableLocations locations = TableLocations.Of(m);
            IWritableFileSystem store = await t.FilesAsync(locations, async, cancellationToken).ConfigureAwait(false);
            IsolationLevel isolation = Isolation.Of(m.Properties, "update");
            List<ContentFile> written = [];
            Dictionary<string, DeletedRows> positions = [];
            try
            {
                SnapshotOperation? operation = await EngineWork.RunAsync(Plan, async, cancellationToken).ConfigureAwait(false);
                if (operation is null) return null;
                return await operation.CommitAsync(target, store, locations, async, cancellationToken).ConfigureAwait(false);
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
            finally
            {
                foreach (DeletedRows rows in positions.Values) rows.Dispose();
            }

            // The engine's part: the rows found and the files written (each noted in written as soon as it is); null
            // when no row matches.
            SnapshotOperation? Plan(CancellationToken token)
            {
                var scans = new PlannedScans(t, m, snapshot, branch);
                if (!IcebergRowLevel.MergeOnRead(m, t.Location, "update"))
                {
                    // Every file holding a matching row, written again: its rows, those matching updated.
                    IcebergCopyOnWrite.Found found = IcebergCopyOnWrite.Find(scans, predicate);
                    HashSet<string> files = [.. found.Whole.Concat(found.Partial).Select(f => f.FilePath)];
                    if (files.Count == 0) return null;
                    token.ThrowIfCancellationRequested();
                    // Rows updated keep their ids (their sequence numbers the commit's), the others their lineage as it is.
                    LazyFrameHandle rows = PolarsWrapper.LazySelect(scans.Rows(files, lineage: IcebergRowLineage.Kept(m)),
                        [.. Updated(m.CurrentSchema, set, Matches(predicate)), .. IcebergRowLineage.Carried(m, Matches(predicate))]);
                    written = IcebergKernelWrite.WriteDataFiles(t, m, rows, null, token, lineage: IcebergRowLineage.Kept(m));
                    return new OverwriteFiles
                    {
                        Added = written, Removed = files, BaseSnapshotId = snapshot.SnapshotId, ConflictDetectionFilter = found.Pushed, Isolation = isolation,
                        Branch = branch, WapId = wapId,
                    };
                }

                // The matching rows: their positions deleted, their updated values written as new rows.
                IcebergRowLevel.Candidates candidates = IcebergRowLevel.Find(scans, predicate);
                if (candidates.Files.Count == 0) return null;
                HashSet<string> candidateFiles = candidates.Files.Keys.ToHashSet(StringComparer.Ordinal);
                positions = IcebergMergeOnRead.Positions(scans, candidateFiles, predicate);
                if (positions.Count == 0) return null;
                token.ThrowIfCancellationRequested();
                // A column of the rows goes along: a selection of literals alone (every column set to one) would make one row.
                // Each updated row keeps its id (its sequence number the commit's).
                bool lineage = IcebergRowLineage.Kept(m);
                LazyFrameHandle updatedRows = PolarsWrapper.LazySelect(PolarsWrapper.LazySelect(
                        PolarsWrapper.LazyFilter(scans.Rows(candidateFiles, paths: true, lineage: lineage), PolarsWrapper.CloneExpr(predicate)),
                        [.. Updated(m.CurrentSchema, set, null), .. IcebergRowLineage.Updated(m), PolarsWrapper.Col(PlannedScans.FileColumn)]),
                    [.. m.CurrentSchema.Fields.Select(f => PolarsWrapper.Col(f.Name)), .. IcebergRowLineage.Names(m)]);
                List<ContentFile> updated = IcebergKernelWrite.WriteDataFiles(t, m, updatedRows, null, token, lineage: lineage);
                written = [.. updated];
                token.ThrowIfCancellationRequested();
                HashSet<string> merged = new(StringComparer.Ordinal);
                List<ContentFile> deletes = IcebergMergeOnRead.WriteDeleteFiles(t, m, locations, store, candidates.Files, positions, merged);
                written.AddRange(deletes);
                return new RowDelta
                {
                    AddedRows = updated, AddedDeletes = deletes, RemovedDeletes = merged,
                    ReferencedDataFiles = positions.Keys.ToHashSet(StringComparer.Ordinal), Command = RowLevelCommand.Update,
                    BaseSnapshotId = snapshot.SnapshotId, ConflictDetectionFilter = candidates.Pushed, Isolation = isolation, Branch = branch, WapId = wapId,
                };
            }
        }
    }

    /// <summary>Whether a row matches: the predicate, null as false; <paramref name="predicate"/> not consumed.</summary>
    private static ExprHandle Matches(ExprHandle predicate) => PolarsWrapper.FillNull(PolarsWrapper.CloneExpr(predicate), PolarsWrapper.Lit(false));

    /// <summary>
    /// The table's columns, in its order, those of <paramref name="set"/> taking their values (cast to the column's
    /// type) where <paramref name="matches"/> holds (consumed; null: in every row), the others as they are.
    /// </summary>
    internal static ExprHandle[] Updated(IcebergSchema schema, IReadOnlyList<MergeAssignment> set, ExprHandle? matches)
    {
        Dictionary<string, ExprHandle> values = set.ToDictionary(static a => a.Column, static a => a.Value, StringComparer.Ordinal);
        var columns = new ExprHandle[schema.Fields.Count];
        try
        {
            for (int i = 0; i < columns.Length; i++)
            {
                IcebergField field = schema.Fields[i];
                if (!values.TryGetValue(field.Name, out ExprHandle? given))
                {
                    columns[i] = PolarsWrapper.Col(field.Name);
                    continue;
                }
                ExprHandle value = IcebergWriteColumns.CastTo(PolarsWrapper.CloneExpr(given), field.Type, field.Name);
                if (matches is not null) value = PolarsWrapper.IfElse(PolarsWrapper.CloneExpr(matches), value, PolarsWrapper.Col(field.Name));
                columns[i] = PolarsWrapper.Alias(value, field.Name);
            }
            return columns;
        }
        finally
        {
            matches?.Dispose();
        }
    }

    /// <summary>Refuses a column set that is not a column of the table, or one set twice.</summary>
    internal static void Check(IcebergSchema schema, IReadOnlyList<MergeAssignment> set, string location)
    {
        if (set.Count == 0) throw new ArgumentException("An update sets at least one column.", nameof(set));
        foreach (MergeAssignment a in set)
        {
            if (schema.Fields.All(f => f.Name != a.Column))
                throw new IcebergException($"The table at {location} has no column '{a.Column}' to set (its columns: {string.Join(", ", schema.Fields.Select(f => f.Name))}).");
        }
        if (set.GroupBy(static a => a.Column, StringComparer.Ordinal).FirstOrDefault(static g => g.Count() > 1) is { } twice)
            throw new IcebergException($"The column '{twice.Key}' is set twice.");
    }
}
