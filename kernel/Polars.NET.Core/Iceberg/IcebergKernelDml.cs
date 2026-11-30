using System.Text;
using Apache.Arrow;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Wrappers;

namespace Polars.NET.Core.Iceberg;

/// <summary>
/// Row-level changes to Iceberg tables at a path, copy-on-write: the data files holding rows a predicate matches are
/// found by the engine over the table's managed scan (its partition values and metrics leaving files out); a file
/// whose every row matches is removed, one that holds some is written again without them, in one snapshot with any
/// rows added. A commit that another writer's conflicts with is made again on the table as it is then.
/// </summary>
internal static class IcebergKernelDml
{
    /// <summary>The column a scan of the files names each row's data file in (apart from the table's columns).</summary>
    private const string FileColumn = "__iceberg_dml_file";

    /// <summary>
    /// The data files of <paramref name="snapshot"/> holding rows <paramref name="predicate"/> matches: those it matches
    /// in every row (read only when the metadata cannot tell) and those it matches in some; and the engine's filter
    /// as the scan got it (what a file another writer adds is checked against).
    /// </summary>
    internal sealed record Found(List<ContentFile> Whole, List<ContentFile> Partial, ScalarExpr? Pushed);

    /// <summary>
    /// The table's storage (rooted at its location), that location as the metadata names it, the settings to read and
    /// write its files with, and the location as the caller named it (for messages); a store rooted elsewhere, for
    /// files the table's properties place outside its location, is opened when first asked for and disposed with it.
    /// </summary>
    internal sealed class Table(IWritableFileSystem store, string root, CloudArgs cloud, string location) : IDisposable
    {
        private readonly Dictionary<string, IWritableFileSystem> _others = new(StringComparer.Ordinal);

        public IWritableFileSystem Store => store;

        public string Root => root;

        public CloudArgs Cloud => cloud;

        public string Location => location;

        /// <summary>The storage the table's new files are written through: rooted at <see cref="TableLocations.Root"/>.</summary>
        public IWritableFileSystem Files(TableLocations locations)
        {
            if (PathCommits.SameLocation(locations.Root, root)) return store;
            if (!_others.TryGetValue(locations.Root, out IWritableFileSystem? other))
                _others[locations.Root] = other = TableStorage.Open(DeltaKernelScan.Combine("", locations.Root), cloud).Store;
            return other;
        }

        public void Dispose()
        {
            foreach (IWritableFileSystem other in _others.Values) (other as IDisposable)?.Dispose();
            (store as IDisposable)?.Dispose();
        }
    }

    /// <summary>
    /// Finds the files of <paramref name="snapshot"/> that <paramref name="predicate"/> (not consumed) matches rows
    /// of. The files that may hold a matching row are told by a scan the engine plans with the predicate (nothing
    /// read); of them, those that may hold a row it does not match (false or null) by a scan planned with its negation
    /// (nothing read): the others match in every row. Only those that may hold both are read, their rows counted.
    /// </summary>
    public static Found Find(Table t, TableMetadata m, Snapshot? snapshot, ExprHandle predicate)
    {
        if (snapshot is null) return new Found([], [], null);
        Dictionary<string, ContentFile> candidates = new(StringComparer.Ordinal);
        ScalarExpr? pushed = null;
        Plan(PolarsWrapper.CloneExpr(predicate), null, (tasks, filter) =>
        {
            foreach (ScanTask task in tasks) candidates.TryAdd(task.File.FilePath, task.File);
            pushed ??= filter;
        });
        if (candidates.Count == 0) return new Found([], [], pushed);

        // The candidates that may hold a row the predicate does not keep for deletion (false, or null: kept).
        HashSet<string> mixed = new(StringComparer.Ordinal);
        Plan(Kept(predicate), candidates.Keys.ToHashSet(StringComparer.Ordinal), (tasks, _) =>
        {
            foreach (ScanTask task in tasks) mixed.Add(task.File.FilePath);
        });
        List<ContentFile> whole = [.. candidates.Values.Where(f => !mixed.Contains(f.FilePath))], partial = [];
        if (mixed.Count == 0) return new Found(whole, partial, pushed);

        // The rows of the files that may hold both, counted file by file: live rows (deletes applied) and those matched.
        LazyFrameHandle scan = Scan(t, m, snapshot, new IcebergKernelScan.ScanHooks(OnlyFiles: mixed), FileColumn);
        using DataTypeHandle int64 = PolarsWrapper.NewPrimitiveType((int)PlDataType.Int64);
        LazyFrameHandle counted = PolarsWrapper.LazyGroupByAgg(scan, [PolarsWrapper.Col(FileColumn)],
        [
            PolarsWrapper.Alias(PolarsWrapper.ExprCast(PolarsWrapper.Len(), PolarsWrapper.DataTypeExprFromDataType(int64), strict: true, wrapNumerical: false), "live"),
            PolarsWrapper.Alias(PolarsWrapper.Sum(PolarsWrapper.ExprCast(PolarsWrapper.FillNull(PolarsWrapper.CloneExpr(predicate), PolarsWrapper.Lit(false)),
                PolarsWrapper.DataTypeExprFromDataType(int64), strict: true, wrapNumerical: false)), "matched"),
        ], null, maintainOrder: false);
        using DataFrameHandle df = PolarsWrapper.LazyCollect(counted, PlEngine.Auto);
        string[] paths = Strings(df, FileColumn);
        long[] live = DmlTable.Int64Column(df, "live"), matched = DmlTable.Int64Column(df, "matched");
        for (int i = 0; i < paths.Length; i++)
        {
            if (matched[i] == 0) continue;
            (matched[i] == live[i] ? whole : partial).Add(candidates[paths[i]]);
        }
        return new Found(whole, partial, pushed);

        // A scan of the snapshot filtered by the predicate, planned (nothing read): what each run would read told to see.
        void Plan(ExprHandle filter, IReadOnlySet<string>? only, Action<IReadOnlyList<ScanTask>, ScalarExpr?> see)
        {
            LazyFrameHandle planned = PolarsWrapper.LazyFilter(Scan(t, m, snapshot, new IcebergKernelScan.ScanHooks(only, see, PlanOnly: true), null), filter);
            using DataFrameHandle none = PolarsWrapper.LazyCollect(planned, PlEngine.Auto);
        }
    }

    /// <summary>The rows a row-level change keeps of a file: those the predicate does not match (false or null); <paramref name="predicate"/> not consumed.</summary>
    internal static ExprHandle Kept(ExprHandle predicate) =>
        PolarsWrapper.Or(PolarsWrapper.Not(PolarsWrapper.CloneExpr(predicate)), PolarsWrapper.IsNull(PolarsWrapper.CloneExpr(predicate)));

    /// <summary>The rows of <paramref name="files"/> (of the snapshot, deletes applied) that the predicate does not match; <paramref name="predicate"/> not consumed.</summary>
    internal static LazyFrameHandle KeptRows(Table t, TableMetadata m, Snapshot snapshot, IEnumerable<ContentFile> files, ExprHandle predicate) =>
        PolarsWrapper.LazyFilter(Scan(t, m, snapshot, new IcebergKernelScan.ScanHooks(OnlyFiles: files.Select(f => f.FilePath).ToHashSet(StringComparer.Ordinal)), null),
            Kept(predicate));

    /// <summary>A scan of the table at <paramref name="snapshot"/> (its storage the caller's).</summary>
    private static LazyFrameHandle Scan(Table t, TableMetadata m, Snapshot snapshot, IcebergKernelScan.ScanHooks hooks, string? pathColumn) =>
        IcebergKernelScan.Scan(t.Store, null, snapshot.SnapshotId, null, null, pathColumn, path => DeltaKernelScan.Combine(t.Root, path), t.Cloud,
            t.Location, loaded: m, hooks: hooks);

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
    /// matches in some written again without them. A conflicting commit (a file removed meanwhile; with serializable
    /// isolation, <c>write.delete.isolation-level</c>'s default, a file added that may hold a matching row) makes the
    /// change again on the table as it is then, up to <c>commit.retry.num-retries</c> times.
    /// </summary>
    /// <returns>The snapshot committed; null when nothing matched and nothing was added (nothing is committed).</returns>
    /// <remarks>The files of <paramref name="added"/> stay the caller's to remove when this throws.</remarks>
    public static Snapshot? ReplaceRows(Table t, ICommitTarget target, ExprHandle predicate, IReadOnlyList<ContentFile> added, string? operation)
    {
        for (int attempt = 1; ; attempt++)
        {
            TableMetadata m = target.Metadata;
            Snapshot? snapshot = m.CurrentSnapshot;
            Found found = Find(t, m, snapshot, predicate);
            if (found.Whole.Count + found.Partial.Count == 0 && added.Count == 0) return null;
            List<ContentFile> rewritten = found.Partial.Count == 0
                ? []
                : IcebergKernelWrite.WriteDataFiles(t, m, KeptRows(t, m, snapshot!, found.Partial, predicate), null);
            HashSet<string> removed = [.. found.Whole.Concat(found.Partial).Select(f => f.FilePath)];
            bool serializable = !m.Properties.TryGetValue("write.delete.isolation-level", out string? level)
                                || !string.Equals(level.Trim(), "snapshot", StringComparison.OrdinalIgnoreCase);
            DataFileSkipping? skipping = found.Pushed is { } filter ? DataFileSkipping.Create(m, m.CurrentSchema, filter) : null;
            var change = new SnapshotChange
            {
                Operation = operation,
                Added = [.. added, .. rewritten],
                Removes = removed.Count == 0 ? null : f => removed.Contains(f.FilePath),
                Required = removed,
                BaseSnapshotId = snapshot?.SnapshotId,
                ConflictsWith = serializable ? (skipping is null ? static _ => true : skipping.MightMatch) : null,
            };
            try
            {
                TableLocations locations = TableLocations.Of(m);
                return PathCommits.Commit(target, t.Files(locations), locations, change);
            }
            catch (IcebergCommitConflictException) when (attempt <= RetryPolicy.Of(m.Properties).Retries)
            {
                // Made again on the table as the other writer left it: these rewrites are not the table's.
                IcebergKernelWrite.DeleteDataFiles(t, m, rewritten);
                target.Refresh();
            }
            catch (Exception e) when (e is not IcebergCommitStateUnknownException)
            {
                IcebergKernelWrite.DeleteDataFiles(t, m, rewritten);
                throw;
            }
        }
    }
}
