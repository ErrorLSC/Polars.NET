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

namespace Polars.NET.Core.Delta;

/// <summary>
/// Runs a whole operation again when its commit conflicts with another writer's: each attempt reads the table anew
/// and plans from it (its files of a failed attempt were already deleted). Up to <c>POLARS_DELTA_MAX_RETRIES</c>
/// attempts (5 by default), waiting a random 50-100 ms before the first retry, twice that before each next one (at most
/// 3.2-6.4 s).
/// </summary>
internal static class ConflictRetry
{
    internal static int MaxAttempts =>
        int.TryParse(Environment.GetEnvironmentVariable("POLARS_DELTA_MAX_RETRIES"), out int n) && n > 0 ? n : 5;

    internal static T Run<T>(Func<T> attempt) =>
        DualMode.Sync(RunAsync((_, _) => ValueTask.FromResult(attempt()), async: false, default));

    /// <inheritdoc cref="Run"/>
    /// <remarks>The waits between attempts are timers, or (<paramref name="async"/> false) block the calling thread.</remarks>
    internal static async ValueTask<T> RunAsync<T>(Func<bool, CancellationToken, ValueTask<T>> attempt, bool async, CancellationToken cancellationToken)
    {
        int max = MaxAttempts;
        for (int i = 1; ; i++)
        {
            try
            {
                return await attempt(async, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception e) when (i < max && IsConflict(e))
            {
                TimeSpan wait = Backoff.Doubling(i, TimeSpan.FromMilliseconds(100), TimeSpan.FromMilliseconds(6400));
                await DualMode.Delay(wait, async, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private static bool IsConflict(Exception e) =>
        e is DeltaCommitConflictException || e.InnerException is DeltaCommitConflictException;
}

/// <summary>
/// What the operations that commit through Core share (delete, update, merge, optimize, ALTER, restore, vacuum): the
/// table they work on, finding the rows a predicate matches file by file, and collecting the actions they commit.
/// </summary>
internal sealed class DmlTable : IDisposable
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
    public static DmlTable Open(string tablePath, CloudArgs? cloud) => DualMode.Sync(OpenAsync(tablePath, cloud, async: false, default));

    /// <inheritdoc cref="Open"/>
    public static async ValueTask<DmlTable> OpenAsync(string tablePath, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        var (store, root) = TableStorage.Open(tablePath, cloud);
        // Files the operation writes are deleted again if it fails before its commit lands (see TrackingFileSystem).
        var fileSystem = new TrackingFileSystem(store);
        try
        {
            Snapshot snapshot = await DeltaKernelWrite.TryLoadAsync(fileSystem, async, cancellationToken).ConfigureAwait(false)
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
    public void Dispose() => DualMode.Sync(CloseAsync(async: false));

    /// <inheritdoc cref="Dispose"/>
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
    public bool DeletionVectorsEnabled =>
        Snapshot.Protocol.MinWriterVersion >= 7
        && (Snapshot.Protocol.WriterFeatures ?? []).Contains(TableFeatures.DeletionVectors)
        && IsTrue(TableFeatures.EnableDeletionVectorsKey);

    /// <summary>Whether changed rows are also written as change data.</summary>
    public bool ChangeFeedEnabled => IsTrue(ChangeFeed.EnableKey);

    private bool IsTrue(string key) =>
        Snapshot.Metadata.Configuration.TryGetValue(key, out string? value) && string.Equals(value, "true", StringComparison.OrdinalIgnoreCase);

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
        return RowsByFile.Of(df);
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
            return Concat(frames, maintainOrder);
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

    /// <summary>Concatenates frames (taking them), in order unless <paramref name="maintainOrder"/> is false; null for none.</summary>
    public static LazyFrameHandle? Concat(List<LazyFrameHandle> frames, bool maintainOrder = true)
    {
        if (frames.Count == 0) return null;
        LazyFrameHandle all = frames.Count == 1
            ? frames[0]
            : PolarsWrapper.LazyConcat([.. frames], PlConcatType.Vertical, rechunk: false, parallel: true, toSupertypes: false, maintainOrder: maintainOrder);
        frames.Clear();
        return all;
    }

    /// <summary>Adds the change type column.</summary>
    public static LazyFrameHandle WithChangeType(LazyFrameHandle lf, string changeType) =>
        PolarsWrapper.LazyWithColumns(lf, [PolarsWrapper.Alias(PolarsWrapper.Lit(changeType), DeltaKernelScan.ChangeTypeColumn)]);

    internal static long[] Int64Column(DataFrameHandle df, string name)
    {
        using SeriesHandle column = PolarsWrapper.DataFrameGetColumn(df, name);
        using SeriesHandle chunked = PolarsWrapper.SeriesRechunk(column);
        var array = (Int64Array)PolarsWrapper.SeriesToArrow(chunked);
        using (array) return array.Values.ToArray();
    }
}

/// <summary>
/// The rows of each candidate file an operation touches, keyed by the candidate's index, as native bitmaps; disposing
/// it disposes them.
/// </summary>
internal sealed class RowsByFile : Dictionary<int, RoaringBitmap64>, IDisposable
{
    /// <summary>The rows touched in all files.</summary>
    public long TotalRows => Values.Sum(r => r.Cardinality);

    /// <summary>
    /// The rows of a frame's (<see cref="DmlTable.FileColumn"/>, <see cref="DeltaKernelScan.RowIndexColumn"/>) pairs, grouped
    /// by file (a row that comes more than once counted once).
    /// </summary>
    public static RowsByFile Of(DataFrameHandle df)
    {
        var result = new RowsByFile();
        if (PolarsWrapper.DataFrameHeight(df) == 0) return result;
        try
        {
            using SeriesHandle fileColumn = PolarsWrapper.DataFrameGetColumn(df, DmlTable.FileColumn);
            using SeriesHandle rowColumn = PolarsWrapper.DataFrameGetColumn(df, DeltaKernelScan.RowIndexColumn);
            using SeriesHandle fileChunk = PolarsWrapper.SeriesRechunk(fileColumn), rowChunk = PolarsWrapper.SeriesRechunk(rowColumn);
            using var files = (Int32Array)PolarsWrapper.SeriesToArrow(fileChunk);
            using var rows = (Int64Array)PolarsWrapper.SeriesToArrow(rowChunk);
            result.Collect(files.Values, rows.Values); // read in place, while the arrays live
            return result;
        }
        catch
        {
            result.Dispose();
            throw;
        }
    }

    /// <summary>Adds the rows of (file, row) pairs, grouped by file (a row that came more than once counted once).</summary>
    private void Collect(ReadOnlySpan<int> files, ReadOnlySpan<long> rows)
    {
        Dictionary<int, RoaringBitmap64.Builder> builders = [];
        try
        {
            for (int k = 0; k < files.Length; k++)
            {
                if (!builders.TryGetValue(files[k], out RoaringBitmap64.Builder? builder)) builders[files[k]] = builder = new();
                builder.Add(rows[k]);
            }
            foreach (var (file, builder) in builders) Add(file, builder.Build());
        }
        finally
        {
            foreach (RoaringBitmap64.Builder builder in builders.Values) builder.Dispose();
        }
    }

    public void Dispose()
    {
        foreach (RoaringBitmap64 rows in Values) rows.Dispose();
        Clear();
    }
}

/// <summary>The actions a row-level operation commits, collected file by file.</summary>
internal sealed class DmlPlan(long now)
{
    public long Now => now;
    public List<RemoveAction> Removes { get; } = [];
    public List<AddAction> Adds { get; } = [];
    public List<CdcAction> ChangeFiles { get; } = [];
    public long CopiedRows { get; set; }
    public int VectorsAdded { get; set; }
    public int Rewritten { get; set; }

    public bool IsEmpty => Removes.Count == 0 && Adds.Count == 0;

    /// <summary>
    /// Takes the touched rows out of each file (in candidate order): the file is removed when they are all its live
    /// rows, else they are marked in a deletion vector when the table has them on, else the file is rewritten: removed,
    /// and the rows it keeps returned (scanned, for the caller to write; owned by the caller).
    /// </summary>
    public List<LazyFrameHandle> DropRows(DmlTable table, IReadOnlyList<AddAction> candidates, RowsByFile touched)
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
                    Remove(file);
                }
                else if (table.DeletionVectorsEnabled)
                {
                    marked.Add((file, rows));
                }
                else
                {
                    kept.Add(table.ScanFile(file, dropRows: rows));
                    CopiedRows += live - rows.Cardinality;
                    Remove(file);
                    Rewritten++;
                }
            }
            MarkDeleted(table, marked);
            return kept;
        }
        catch
        {
            foreach (LazyFrameHandle frame in kept) frame.Dispose();
            throw;
        }
    }

    /// <summary>Removes a data file (as it is now, deletion vector included).</summary>
    /// <param name="file">The file.</param>
    /// <param name="dataChange">False when the rows stay in the table, rewritten elsewhere (optimize).</param>
    public void Remove(AddAction file, bool dataChange = true) => Removes.Add(file.ToRemove(now, dataChange));

    /// <summary>
    /// Marks rows of files deleted with deletion vectors, merged with the vectors they have: writes one vector file,
    /// then removes each file and adds it back with its new vector.
    /// </summary>
    public void MarkDeleted(DmlTable table, List<(AddAction File, RoaringBitmap64 Rows)> files)
    {
        if (files.Count == 0) return;
        List<DeletionVector> vectors = [];
        IReadOnlyList<DeletionVectorDescriptor> descriptors;
        try
        {
            foreach (var (file, rows) in files)
            {
                if (file.DeletionVector is null)
                {
                    vectors.Add(new DeletionVector(rows.Clone()));
                    continue;
                }
                using DeletionVector old = DeletionVector.Read(table.FileSystem, file.DeletionVector);
                vectors.Add(new DeletionVector(old.Rows.Union(rows)));
            }
            descriptors = DeletionVector.WriteFile(
                table.FileSystem, vectors, FilePrefixes.ForDeletionVectors(table.Snapshot.Metadata.Configuration));
        }
        finally
        {
            foreach (DeletionVector vector in vectors) vector.Dispose();
        }
        for (int i = 0; i < files.Count; i++)
        {
            AddAction file = files[i].File;
            Remove(file);
            Adds.Add(new AddAction
            {
                Path = file.Path,
                PartitionValues = file.PartitionValues,
                Size = file.Size,
                ModificationTime = file.ModificationTime,
                DataChange = true,
                Stats = FileStats.WithLooseBounds(file.Stats),
                Tags = file.Tags,
                DeletionVector = descriptors[i],
                BaseRowId = file.BaseRowId,
                DefaultRowCommitVersion = file.DefaultRowCommitVersion,
                ClusteringProvider = file.ClusteringProvider,
            });
            VectorsAdded++;
        }
    }

    /// <summary>Adds the plan's actions to the transaction, with the metrics every row-level operation records.</summary>
    public void AddTo(Transaction transaction)
    {
        foreach (RemoveAction remove in Removes) transaction.Add(remove);
        foreach (AddAction add in Adds) transaction.Add(add);
        foreach (CdcAction cdc in ChangeFiles) transaction.Add(cdc);
        transaction.WithMetric("numRemovedFiles", Removes.Count)
                   .WithMetric("numAddedFiles", Adds.Count)
                   .WithMetric("numDeletionVectorsAdded", VectorsAdded)
                   .WithMetric("numDeletionVectorsRemoved", Removes.Count(r => r.DeletionVector is not null))
                   .WithMetric("numAddedChangeFiles", ChangeFiles.Count)
                   .WithMetric("numCopiedRows", CopiedRows);
    }
}
