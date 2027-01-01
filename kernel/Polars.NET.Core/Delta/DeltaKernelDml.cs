using Apache.Arrow;
using Kaminari.Sazanami.Bitmaps;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Engine;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.Wrappers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Network;
using Polars.NET.Core.Helpers;
using Polars.NET.Core.Storage;

namespace Polars.NET.Core.Delta;

/// <summary>
/// What the operations that commit through Core share (delete, update, merge, optimize, ALTER, restore, vacuum): the
/// table they work on, finding the rows a predicate matches file by file, and collecting the actions they commit.
/// </summary>
internal sealed class DmlTable
{
    /// <summary>The column holding each scanned row's candidate index (<see cref="ScanCandidates"/>).</summary>
    public const string FileColumn = "__seseragi_file";

    private DmlTable(TrackingFileSystem fileSystem, string root, CloudArgs? cloud, Snapshot snapshot)
    {
        FileSystem = fileSystem;
        Root = root;
        Cloud = cloud;
        Snapshot = snapshot;
    }

    /// <summary>The table's storage; files the operation writes are tracked for rollback.</summary>
    public TrackingFileSystem FileSystem { get; }
    /// <summary>The location data file paths are relative to.</summary>
    public string Root { get; }
    /// <summary>Cloud settings as given; null for a local table.</summary>
    public CloudArgs? Cloud { get; }
    /// <summary>Cloud settings for the engine's scans.</summary>
    public CloudArgs EngineCloud => Cloud ?? CloudArgs.Local;
    public Snapshot Snapshot { get; }
    public string[] PartitionColumns => [.. Snapshot.PartitionColumns];

    /// <summary>Opens the table at its latest version.</summary>
    /// <exception cref="DeltaTableNotFoundException">There is no table at the path.</exception>
    public static async ValueTask<DmlTable> OpenAsync(string tablePath, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        var (store, root) = await TableStorage.OpenAsync(tablePath, cloud, async, cancellationToken).ConfigureAwait(false);
        // Files the operation writes are deleted again if it fails before its commit lands (see TrackingFileSystem).
        var fileSystem = new TrackingFileSystem(store);
        try
        {
            Snapshot snapshot = await TableCommits.TryLoadAsync(fileSystem, async, cancellationToken).ConfigureAwait(false)
                ?? throw new DeltaTableNotFoundException($"No Delta table at {tablePath}.");
            // Every operation through here writes: refused before it reads or writes any data file, as Spark checks a
            // write when it starts (one with nothing to do would otherwise never reach the commit's check).
            TableFeatures.EnsureWritable(snapshot.Protocol, snapshot.Metadata);
            return new DmlTable(fileSystem, root, cloud, snapshot);
        }
        catch
        {
            fileSystem.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Ends the operation: files it wrote are deleted when its commit certainly did not land (it failed, or never
    /// committed); after a commit, or when its fate is unknown, they stay. Then releases the storage.
    /// </summary>
    /// <remarks>Whatever stopped the operation (a cancellation too), its files are deleted to the end: not cancelled.</remarks>
    public async ValueTask CloseAsync(bool async)
    {
        try
        {
            await FileSystem.RollbackAsync(async, CancellationToken.None).ConfigureAwait(false);
        }
        finally
        {
            FileSystem.Dispose();
        }
    }

    /// <summary>Whether new deleted rows are marked in deletion vectors: the feature is supported and turned on.</summary>
    public bool DeletionVectorsEnabled => DmlPlan.MarksRows(Snapshot);

    /// <summary>Whether changed rows are also written as change data.</summary>
    public bool ChangeFeedEnabled => DmlPlan.FeedsChanges(Snapshot);

    /// <summary>
    /// The table's materialized row id and row commit version column names when row tracking is on (rewritten
    /// rows must then keep their ids); null otherwise.
    /// </summary>
    public (string RowId, string CommitVersion)? MaterializedRowColumns =>
        RowTracking.IsEnabled(Snapshot.Protocol, Snapshot.Metadata) ? RowTracking.MaterializedColumns(Snapshot.Metadata) : null;

    /// <summary>
    /// The columns rows of this table carry through an operation besides the table's own: the row id and commit
    /// version under row tracking, none otherwise.
    /// </summary>
    public string[] RowIdColumns => MaterializedRowColumns is null ? [] : [DeltaKernelScan.RowIdColumn, DeltaKernelScan.RowCommitVersionColumn];

    /// <summary>
    /// Scans one data file as table rows; see <see cref="DeltaKernelScan.ScanFile"/>. Under row tracking the rows
    /// carry their ids and commit versions (<see cref="RowIdColumns"/>).
    /// </summary>
    public LazyFrameHandle ScanFile(AddAction file, RoaringBitmap64? dropRows = null, RoaringBitmap64? onlyRows = null, bool withRowIndex = false) =>
        DeltaKernelScan.ScanFile(FileSystem, Root, Snapshot, file, EngineCloud, dropRows, onlyRows, withRowIndex, rowTracking: MaterializedRowColumns,
            context: _scanContext ??= DeltaKernelScan.FileScanContext.Of(Snapshot, Root));

    private DeltaKernelScan.FileScanContext? _scanContext;

    /// <summary>Rows that are changed: under row tracking their commit version is cleared (the commit's version applies).</summary>
    public LazyFrameHandle Changed(LazyFrameHandle rows) => MaterializedRowColumns is null
        ? rows
        : PolarsWrapper.LazyWithColumns(rows, [PolarsWrapper.Alias(EngineExprs.NullInt64(), DeltaKernelScan.RowCommitVersionColumn)]);

    /// <summary>
    /// The live rows of each candidate file that match the predicate, as ascending row positions in the file, keyed
    /// by the candidate's index; files without a match are absent. One engine query over all candidates. A row for
    /// which the predicate is null does not match. Consumes <paramref name="predicate"/>; the caller disposes the result.
    /// </summary>
    public RowsByFile MatchingRows(IReadOnlyList<AddAction> candidates, ExprHandle predicate)
    {
        if (candidates.Count == 0)
        {
            predicate.Dispose();
            return [];
        }
        LazyFrameHandle matched = PolarsWrapper.LazySelect(
            PolarsWrapper.LazyFilter(ScanCandidates(candidates, maintainOrder: false)!, predicate),
            [PolarsWrapper.Col(FileColumn), PolarsWrapper.Col(DeltaKernelScan.RowIndexColumn)]);
        using DataFrameHandle df = PolarsWrapper.LazyCollect(matched, PlEngine.Auto);
        return DmlRows.Of(df);
    }

    /// <summary>
    /// The candidates' live rows with their row index (<see cref="DeltaKernelScan.RowIndexColumn"/>) and candidate
    /// index (<see cref="FileColumn"/>), as one frame; null for none.
    /// </summary>
    public LazyFrameHandle? ScanCandidates(IReadOnlyList<AddAction> candidates, bool maintainOrder)
    {
        List<LazyFrameHandle> frames = [];
        try
        {
            for (int i = 0; i < candidates.Count; i++)
                frames.Add(PolarsWrapper.LazyWithColumns(ScanFile(candidates[i], withRowIndex: true), [PolarsWrapper.Alias(PolarsWrapper.Lit(i), FileColumn)]));
            return EngineExprs.Concat(frames, maintainOrder);
        }
        finally
        {
            foreach (LazyFrameHandle frame in frames) frame.Dispose(); // those Concat did not take
        }
    }

    /// <summary>The rows of a file that are not deleted: from its statistics when recorded, else counted.</summary>
    public long LiveRows(AddAction file)
    {
        if (file.ParsedStats?.NumRecords is long records)
            return records - (file.DeletionVector?.Cardinality ?? 0);
        return EngineExprs.Count(ScanFile(file));
    }

    /// <summary>A boolean expression: whether the row (by <see cref="DeltaKernelScan.RowIndexColumn"/>) is one of <paramref name="rows"/>.</summary>
    public static ExprHandle RowIsListed(RoaringBitmap64 rows) => DeltaKernelScan.RowIsListed(rows);

    /// <summary>Adds the change type column.</summary>
    public static LazyFrameHandle WithChangeType(LazyFrameHandle lf, string changeType) =>
        PolarsWrapper.LazyWithColumns(lf, [PolarsWrapper.Alias(PolarsWrapper.Lit(changeType), DeltaKernelScan.ChangeTypeColumn)]);
}

/// <summary>The engine's part of a <see cref="DmlPlan"/>: the rows that files written again keep.</summary>
internal static class DmlRows
{
    /// <summary>
    /// The rows of a frame's (<see cref="DmlTable.FileColumn"/>, <see cref="DeltaKernelScan.RowIndexColumn"/>) pairs, grouped
    /// by file (a row that comes more than once counted once).
    /// </summary>
    public static RowsByFile Of(DataFrameHandle df)
    {
        if (PolarsWrapper.DataFrameHeight(df) == 0) return [];
        using var files = (Int32Array)EngineExprs.ArrowColumn(df, DmlTable.FileColumn);
        using var rows = (Int64Array)EngineExprs.ArrowColumn(df, DeltaKernelScan.RowIndexColumn);
        using RowsByFile.Builder found = new();
        found.Add(files.Values, rows.Values); // read in place, while the arrays live
        return found.Build();
    }

    /// <summary>
    /// Takes the touched rows out of each file (in candidate order): the file is removed when they are all its live
    /// rows, else they are marked in a deletion vector when the table has them on, else the file is rewritten: removed,
    /// and the rows it keeps returned (scanned, for the caller to write; owned by the caller).
    /// </summary>
    public static List<LazyFrameHandle> DropRows(this DmlPlan plan, DmlTable table, IReadOnlyList<AddAction> candidates, RowsByFile touched)
    {
        List<(AddAction File, RoaringBitmap64 Rows)> marked = [];
        List<LazyFrameHandle> kept = [];
        try
        {
            foreach (var (index, rows) in touched.OrderBy(h => h.Key))
            {
                AddAction file = candidates[index];
                long live = table.LiveRows(file);
                if (rows.Cardinality >= live)
                {
                    plan.Remove(file);
                }
                else if (table.DeletionVectorsEnabled)
                {
                    marked.Add((file, rows));
                }
                else
                {
                    kept.Add(table.ScanFile(file, dropRows: rows));
                    plan.CopiedRows += live - rows.Cardinality;
                    plan.Remove(file);
                    plan.Rewritten++;
                }
            }
            plan.MarkDeleted(table.FileSystem, table.Snapshot, marked);
            return kept;
        }
        catch
        {
            foreach (LazyFrameHandle frame in kept) frame.Dispose();
            throw;
        }
    }
}
