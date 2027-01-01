using Kaminari.Seseragi.Lakehouse.Storage;
using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Wrappers;
using Kaminari.Sazanami.Concurrency;
using Polars.NET.Core.Storage;

namespace Polars.NET.Core.Iceberg;

/// <summary>
/// Row-level changes to Iceberg tables (deletes, overwrites by a predicate): the data files holding rows a predicate
/// matches are found by the engine over the table's managed scan (its partition values and metrics leaving files out,
/// <see cref="PlannedScans"/>); a delete is made as the table's <c>write.delete.mode</c> says, copy-on-write
/// (<see cref="IcebergCopyOnWrite"/>) or merge-on-read (<see cref="IcebergMergeOnRead"/>).
/// </summary>
internal static class IcebergRowLevel
{
    /// <summary>
    /// The data files a predicate may match rows of (by path, with their deletes), those of them that may also hold a row
    /// it does not match (<see cref="Mixed"/>: the others it matches in every row), and the engine's filters of the
    /// predicate and of its negation as it pushed them into the scans (what files are checked against).
    /// </summary>
    internal sealed record Candidates(Dictionary<string, ScanTask> Files, HashSet<string> Mixed, ScalarExpr? Pushed, ScalarExpr? KeptPushed);

    /// <summary>
    /// Deletes the rows <paramref name="predicate"/> matches (not consumed) as the table's <c>write.delete.mode</c>
    /// says: copy-on-write (<see cref="IcebergCopyOnWrite.ReplaceRowsAsync"/>, the default) or merge-on-read
    /// (<see cref="IcebergMergeOnRead.DeleteAsync"/>).
    /// </summary>
    /// <returns>The snapshot committed; null when nothing matched (nothing is committed).</returns>
    public static Snapshot? Delete(IcebergTableFiles t, ICommitTarget target, ExprHandle predicate) =>
        DualMode.Sync(DeleteAsync(t, target, predicate, async: false, default));

    /// <inheritdoc cref="Delete"/>
    /// <param name="branch">The branch whose rows are deleted (its snapshot read, the snapshot committed to it).</param>
    /// <param name="wapId">The write-audit-publish id the snapshot is staged under (no ref moved to it; Iceberg.PublishChanges publishes it); null: committed to the branch.</param>
    public static ValueTask<Snapshot?> DeleteAsync(IcebergTableFiles t, ICommitTarget target, ExprHandle predicate, bool async,
        CancellationToken cancellationToken, string branch = "main", string? wapId = null) =>
        MergeOnRead(target.Metadata, t.Location, "delete")
            ? IcebergMergeOnRead.DeleteAsync(t, target, predicate, async, cancellationToken, branch, wapId)
            : IcebergCopyOnWrite.ReplaceRowsAsync(t, target, predicate, [], overwrite: false, async, cancellationToken, branch: branch, wapId: wapId);

    /// <summary>
    /// Whether the table's row-level <paramref name="operation"/>s (<c>delete</c>, <c>update</c>, <c>merge</c>) are
    /// merge-on-read (<c>write.OPERATION.mode</c>; copy-on-write by default).
    /// </summary>
    /// <exception cref="IcebergException">The property names neither mode.</exception>
    internal static bool MergeOnRead(TableMetadata m, string location, string operation)
    {
        string property = $"write.{operation}.mode";
        if (!m.Properties.TryGetValue(property, out string? mode)) return false;
        return mode.Trim().ToLowerInvariant() switch
        {
            "copy-on-write" => false,
            "merge-on-read" => true,
            _ => throw new IcebergException($"The table at {location} has {property} '{mode}', which is no mode: set it to copy-on-write or merge-on-read."),
        };
    }

    /// <summary>
    /// The candidates of <paramref name="predicate"/> (not consumed) in the scans' snapshot: the files a scan the engine
    /// plans with it would read; of them, those a scan planned with its negation (<see cref="Kept"/>) would read too.
    /// Nothing is read.
    /// </summary>
    public static Candidates Find(PlannedScans scans, ExprHandle predicate)
    {
        Dictionary<string, ScanTask> files = new(StringComparer.Ordinal);
        HashSet<string> mixed = new(StringComparer.Ordinal);
        (IReadOnlyList<ScanTask> tasks, ScalarExpr? pushed) = scans.Plan(PolarsWrapper.CloneExpr(predicate), null);
        foreach (ScanTask task in tasks) files.TryAdd(task.File.FilePath, task);
        if (files.Count == 0) return new Candidates(files, mixed, pushed, null);
        (IReadOnlyList<ScanTask> keeping, ScalarExpr? keptPushed) = scans.Plan(Kept(predicate), files.Keys.ToHashSet(StringComparer.Ordinal));
        foreach (ScanTask task in keeping) mixed.Add(task.File.FilePath);
        return new Candidates(files, mixed, pushed, keptPushed);
    }

    /// <summary>The rows a row-level change keeps of a file: those the predicate does not match (false or null); <paramref name="predicate"/> not consumed.</summary>
    internal static ExprHandle Kept(ExprHandle predicate) =>
        PolarsWrapper.Or(PolarsWrapper.Not(PolarsWrapper.CloneExpr(predicate)), PolarsWrapper.IsNull(PolarsWrapper.CloneExpr(predicate)));
}

/// <summary>
/// The scans of one snapshot of a table that row-level changes plan and read through the engine (the table's storage
/// the caller's). The engine plans a filtered scan as it plans any query: the filter it can push down reaches the scan,
/// which leaves out the data files (by partition values and metrics) that cannot hold a row it keeps. Planned without
/// reading (<see cref="Plan"/>), that tells which files a predicate may match rows of, and the filter the engine pushed
/// (a filter every row the predicate keeps passes; files other writers add are checked against it). Read
/// (<see cref="Rows"/>), it gives the rows of chosen files with their deletes applied, each with its data file's path
/// and its position in that file when asked.
/// </summary>
/// <param name="branch">The branch whose snapshot <paramref name="snapshot"/> is: a branch other than <c>main</c> is read by the
/// table's current schema, as Spark reads a branch (and as the current snapshot is read).</param>
internal sealed class PlannedScans(IcebergTableFiles t, TableMetadata m, Snapshot? snapshot, string branch = "main")
{
    /// <summary>The column holding each row's data file path as the manifests name it (apart from the table's columns).</summary>
    public const string FileColumn = "__iceberg_dml_file";

    /// <summary>The column holding each row's position in its data file (rows deleted before it counted).</summary>
    public const string PositionColumn = "__iceberg_dml_pos";

    private readonly object _lock = new();
    private TableScan? _plan;

    public TableMetadata Metadata => m;

    /// <summary>The snapshot scanned; null for a table without one (its scans read no row).</summary>
    public Snapshot? Snapshot => snapshot;

    /// <summary>
    /// Plans the scan filtered by <paramref name="filter"/> (consumed), of the data files of <paramref name="only"/>
    /// (paths; null: all), and reads nothing: the data files a run would read, and the engine's filter as the scan got it
    /// (null when it pushed none).
    /// </summary>
    public (IReadOnlyList<ScanTask> Tasks, ScalarExpr? Pushed) Plan(ExprHandle filter, IReadOnlySet<string>? only)
    {
        List<ScanTask> tasks = [];
        ScalarExpr? pushed = null;
        var hooks = new IcebergKernelScan.ScanHooks(only, (planned, pushedFilter) =>
        {
            tasks.AddRange(planned);
            pushed ??= pushedFilter;
        }, PlanOnly: true);
        LazyFrameHandle planned = PolarsWrapper.LazyFilter(Scan(hooks, null), filter);
        using DataFrameHandle none = PolarsWrapper.LazyCollect(planned, PlEngine.Auto);
        return (tasks, pushed);
    }

    /// <summary>
    /// The rows of the data files of <paramref name="files"/> (paths; their deletes applied): the table's columns, then
    /// with <paramref name="lineage"/> the row lineage columns, then with <paramref name="paths"/> <see cref="FileColumn"/>,
    /// then with <paramref name="positions"/> <see cref="PositionColumn"/>.
    /// </summary>
    public LazyFrameHandle Rows(IReadOnlySet<string> files, bool paths = false, bool positions = false, bool lineage = false)
    {
        LazyFrameHandle rows = Scan(new IcebergKernelScan.ScanHooks(OnlyFiles: files, RowIndexColumn: positions ? PositionColumn : null, RowLineage: lineage), paths ? FileColumn : null);
        // Variants and geospatial values as their storage, as the values a change sets are (rows kept and rows changed
        // meet in one frame; the writer tags them as the table's types again).
        IcebergField[] tagged = [.. m.CurrentSchema.Fields.Where(static f => IcebergWriteColumns.Tagged(f.Type))];
        return tagged.Length == 0 ? rows
            : PolarsWrapper.LazyWithColumns(rows, [.. tagged.Select(f => PolarsWrapper.Alias(IcebergWriteColumns.CastTo(PolarsWrapper.Col(f.Name), f.Type, f.Name), f.Name))]);
    }

    // The current snapshot and a branch's are read by the current schema (a snapshot asked for by id would be read by its
    // own: the columns as they were before a schema change made after it), as a change to the table reads it.
    // Every scan reads the snapshot as planned once: its manifests are read by the first scan that needs them, then kept
    // (a compaction scans each of its groups of files, a row-level change the files it changes).
    private LazyFrameHandle Scan(IcebergKernelScan.ScanHooks hooks, string? pathColumn)
    {
        long? snapshotId = branch != "main" || snapshot is null || snapshot.SnapshotId == m.CurrentSnapshotId ? null : snapshot.SnapshotId;
        string? reference = branch == "main" ? null : branch;
        TableScan plan;
        lock (_lock) plan = _plan ??= TableScan.Plan(t.Store, m, new SnapshotSelector(snapshotId, reference), t.Planner);
        return IcebergKernelScan.Scan(t.Store, null, snapshotId, reference, null, pathColumn,
            path => StorageLocations.Combine(t.Root, path), t.Cloud, t.Location, loaded: m, hooks: hooks with { Plan = plan }, planner: t.Planner);
    }
}
