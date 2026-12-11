using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Parquet;
using Apache.Arrow;
using Kaminari.Sazanami.Ordering;
using Polars.NET.Core.Arrow;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.Wrappers;
using Kaminari.Sazanami.Concurrency;
using Polars.NET.Core.IO;
using Polars.NET.Core.Helpers;

namespace Polars.NET.Core.Delta;

/// <summary>What an optimize did.</summary>
/// <param name="Version">The version committed; null when nothing needed rewriting.</param>
/// <param name="RemovedFiles">Data files replaced.</param>
/// <param name="AddedFiles">Data files written.</param>
/// <param name="RemovedBytes">Size of the files replaced.</param>
/// <param name="AddedBytes">Size of the files written.</param>
/// <param name="DeletionVectorsRemoved">Replaced files that had a deletion vector (their deleted rows are gone for good).</param>
internal sealed record DeltaOptimizeResult(
    long? Version, int RemovedFiles, int AddedFiles, long RemovedBytes, long AddedBytes, int DeletionVectorsRemoved);

/// <summary>The cube sizes of clustering, Spark's <c>optimize.clustering.mergeStrategy.minCubeSize.*</c>.</summary>
/// <param name="Min">A cube this large no longer takes new data in (<c>threshold</c>, 100 GiB).</param>
/// <param name="Target">Files go into one cube until the next would take it past this size (<c>targetCubeSize</c>,
/// 150 GiB; at least <paramref name="Min"/>); the rest start a new cube.</param>
internal sealed record CubeSizes(long Min, long Target)
{
    public static readonly CubeSizes Default = new(100L << 30, 150L << 30);
}

/// <summary>
/// Rewrites the data files of a Delta table through the managed kernel without changing its rows: compaction of
/// small files and of files with deletion vectors (whose deleted rows are dropped), or Z-ordering. Every change is
/// committed at once, as data that did not change (<c>dataChange</c> false), so readers of the change data feed and
/// streams see nothing. The public Delta API calls it.
/// </summary>
internal static class DeltaKernelOptimize
{
    /// <param name="tablePath">The table location: a local directory or a cloud URL.</param>
    /// <param name="targetFileSize">The size, in bytes, files are compacted toward.</param>
    /// <param name="partitionFilters">Only partitions whose partition columns have these values (text, as in the log).</param>
    /// <param name="zOrderColumns">Z-order the rows of each partition by these columns: every file of the partition is rewritten.</param>
    /// <param name="cloud">Cloud settings for a cloud URL.</param>
    /// <param name="full">On a clustered table, also recluster the data clustered by earlier clustering columns (OPTIMIZE
    /// FULL); otherwise only new data is clustered.</param>
    /// <param name="cubeSizes">The cube sizes of clustering; null for Spark's defaults (tests make them small).</param>
    public static DeltaOptimizeResult Optimize(
        string tablePath, long targetFileSize = 128L * 1024 * 1024, IReadOnlyDictionary<string, string?>? partitionFilters = null,
        string[]? zOrderColumns = null, CloudArgs? cloud = null, bool full = false, CubeSizes? cubeSizes = null) =>
        DualMode.Sync(OptimizeAsync(tablePath, targetFileSize, partitionFilters, zOrderColumns, cloud, full, cubeSizes, async: false, default));

    /// <inheritdoc cref="Optimize"/>
    /// <param name="async">Whether to run asynchronously (the engine's part on a thread of its own: <see cref="EngineWork"/>).</param>
    /// <param name="cancellationToken">Cancels the optimize until its commit is sent (the files written are then deleted).</param>
    public static ValueTask<DeltaOptimizeResult> OptimizeAsync(
        string tablePath, long targetFileSize, IReadOnlyDictionary<string, string?>? partitionFilters, string[]? zOrderColumns, CloudArgs? cloud,
        bool full, CubeSizes? cubeSizes, bool async, CancellationToken cancellationToken)
    {
        if (targetFileSize <= 0) throw new ArgumentOutOfRangeException(nameof(targetFileSize), "The target file size must be positive.");
        if (zOrderColumns is { Length: 0 }) zOrderColumns = null;
        CubeSizes cubes = cubeSizes ?? CubeSizes.Default;
        // Retried as a whole on a commit conflict (the files to compact are chosen anew).
        return ConflictRetry.RunAsync(
            (a, ct) => RunAsync(tablePath, cloud, table => PlanOptimize(table, targetFileSize, partitionFilters, zOrderColumns, full, cubes, ct), a, ct),
            async, cancellationToken);
    }

    /// <summary>A commit planned: the transaction, the files it removes and adds, and how many files were considered.</summary>
    private sealed record Pending(Transaction Transaction, DmlPlan Plan, int ConsideredFiles);

    /// <summary>
    /// Opens the table, runs the engine's part (<paramref name="prepare"/>: null when there is nothing to do) and commits
    /// what it planned; the table closed whatever happens (its files deleted again unless committed).
    /// </summary>
    private static async ValueTask<DeltaOptimizeResult> RunAsync(
        string tablePath, CloudArgs? cloud, Func<DmlTable, Pending?> prepare, bool async, CancellationToken cancellationToken)
    {
        DmlTable table = await DmlTable.OpenAsync(tablePath, cloud, async, cancellationToken).ConfigureAwait(false);
        try
        {
            Pending? pending = await EngineWork.RunAsync(_ => prepare(table), async, cancellationToken).ConfigureAwait(false);
            return pending is null
                ? new DeltaOptimizeResult(null, 0, 0, 0, 0, 0)
                : await CommitAsync(table, tablePath, pending, async, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            await table.CloseAsync(async).ConfigureAwait(false);
        }
    }

    private static Pending? PlanOptimize(
        DmlTable table, long targetFileSize, IReadOnlyDictionary<string, string?>? partitionFilters, string[]? zOrderColumns, bool full,
        CubeSizes cubeSizes, CancellationToken cancellationToken)
    {
        Snapshot snapshot = table.Snapshot;
        if (Clustering.PhysicalColumns(snapshot.DomainMetadata) is { Count: > 0 } clustering)
        {
            if (zOrderColumns is not null)
                throw new DeltaException(
                    $"OPTIMIZE for a Delta table with clustering cannot specify ZORDER BY. Please remove ZORDER BY ({string.Join(", ", zOrderColumns)}).");
            if (partitionFilters is { Count: > 0 })
                throw new DeltaException(
                    "OPTIMIZE command for Delta table with clustering doesn't support partition predicates. Please remove the predicates: "
                    + string.Join(", ", partitionFilters.Select(static f => f.Value is null ? $"isnull({f.Key})" : $"({f.Key} = {f.Value})")) + ".");
            return Cluster(table, Clustering.Fields(snapshot.Schema, clustering), targetFileSize, full, cubeSizes, cancellationToken);
        }
        if (full) throw new DeltaException("OPTIMIZE FULL is only supported for clustered tables.");
        List<(string Column, string? Value)> filters = PartitionFilters(snapshot, partitionFilters);
        string[]? zOrderBy = ZOrderColumns(snapshot, zOrderColumns);

        // Files of the chosen partitions, by partition.
        List<List<AddAction>> partitions = [.. ByPartition(snapshot, snapshot.Files.Where(file => InPartitions(snapshot, file, filters)))];

        List<List<AddAction>> bins = zOrderBy is null
            ? [.. partitions.SelectMany(files => CompactionBins(files, targetFileSize))]
            : partitions; // Z-ordering rewrites every file of a chosen partition
        if (bins.Count == 0) return null;

        var plan = new DmlPlan(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        RewriteBins(table, bins, zOrderBy, targetFileSize, plan, cancellationToken);

        var transaction = Transaction.Start(table.FileSystem, snapshot, "OPTIMIZE");
        // Rewriting reads the files: a concurrent change to one of them is a conflict; new files are not.
        transaction.ReadFiles(bins.SelectMany(b => b));
        transaction.WithParameter("predicate", WherePredicate(partitionFilters))
            .WithParameter("zOrderBy", JsonText.StringArray(zOrderColumns ?? []))
            .WithParameter("clusterBy", "[]")
            .WithParameter("auto", false);
        return new Pending(transaction, plan, partitions.Sum(p => p.Count));
    }

    /// <summary>Commits an optimize's plan with Spark's metrics, then a checkpoint when due.</summary>
    private static async ValueTask<DeltaOptimizeResult> CommitAsync(
        DmlTable table, string tablePath, Pending pending, bool async, CancellationToken cancellationToken)
    {
        (Transaction transaction, DmlPlan plan, int consideredFiles) = pending;
        foreach (RemoveAction remove in plan.Removes) transaction.Add(remove);
        foreach (AddAction add in plan.Adds) transaction.Add(add);
        long removedBytes = plan.Removes.Sum(r => r.Size ?? 0), addedBytes = plan.Adds.Sum(a => a.Size);
        int vectorsRemoved = plan.Removes.Count(r => r.DeletionVector is not null);
        transaction.WithMetric("numRemovedFiles", plan.Removes.Count)
                   .WithMetric("numAddedFiles", plan.Adds.Count)
                   .WithMetric("numRemovedBytes", removedBytes)
                   .WithMetric("numAddedBytes", addedBytes)
                   .WithMetric("numDeletionVectorsRemoved", vectorsRemoved)
                   .WithMetric("totalConsideredFiles", consideredFiles);
        // The size distribution of the files written, as Spark reports it.
        long[] sizes = [.. plan.Adds.Select(f => f.Size).Order()];
        if (sizes.Length > 0)
        {
            long Percentile(double q) => sizes[Math.Min(sizes.Length - 1, (int)(q * sizes.Length))];
            transaction.WithMetric("minFileSize", sizes[0]).WithMetric("maxFileSize", sizes[^1])
                       .WithMetric("p25FileSize", Percentile(0.25)).WithMetric("p50FileSize", Percentile(0.5))
                       .WithMetric("p75FileSize", Percentile(0.75));
        }

        long version = await transaction.CommitAsync(null, async, cancellationToken).ConfigureAwait(false);
        await DeltaKernelWrite.TryCheckpointAsync(table.FileSystem, tablePath, version, async).ConfigureAwait(false);
        return new DeltaOptimizeResult(version, plan.Removes.Count, plan.Adds.Count, removedBytes, addedBytes, vectorsRemoved);
    }

    /// <summary>The Z-order columns by the table's names (given in any case, as Spark resolves them); checked.</summary>
    private static string[]? ZOrderColumns(Snapshot snapshot, string[]? zOrderColumns) => zOrderColumns is null ? null : [.. zOrderColumns.Select(column =>
    {
        StructField field = snapshot.Schema.Fields.FirstOrDefault(f => string.Equals(f.Name, column, StringComparison.OrdinalIgnoreCase))
            ?? throw new DeltaException(
                $"The table has no column '{column}' to Z-order by (its columns: {string.Join(", ", snapshot.Schema.Fields.Select(f => f.Name))}).");
        if (snapshot.PartitionColumns.Contains(field.Name))
            throw new DeltaException($"'{column}' is a partition column: every row of a partition has the same value, so Z-ordering by it does nothing.");
        if (field.Type is not (PrimitiveType or DecimalType) || field.Type is PrimitiveType { Name: PrimitiveType.Binary or PrimitiveType.Variant })
            throw new DeltaException($"The column '{column}' of type {field.Type} cannot be Z-ordered by.");
        return field.Name;
    })];

    /// <summary>
    /// Bins of one partition's files to compact into one file each: files below half the target size, or with a
    /// deletion vector, packed in size order up to 1.2 times the target. A bin worth no rewrite (a single file
    /// without a deletion vector) is dropped.
    /// </summary>
    private static IEnumerable<List<AddAction>> CompactionBins(List<AddAction> files, long target) =>
        Pack(files.Where(f => f.Size < target / 2 || f.DeletionVector is not null), target)
            .Where(bin => bin.Count > 1 || bin.Any(f => f.DeletionVector is not null));

    /// <summary>Files of one partition packed in size order into bins of up to 1.2 times the target size.</summary>
    private static IEnumerable<List<AddAction>> Pack(IEnumerable<AddAction> files, long target)
    {
        long max = target + target / 5;
        List<AddAction> bin = [];
        long size = 0;
        foreach (AddAction file in files.OrderBy(f => f.Size))
        {
            if (bin.Count > 0 && size + file.Size > max)
            {
                yield return bin;
                bin = [];
                size = 0;
            }
            bin.Add(file);
            size += file.Size;
        }
        if (bin.Count > 0) yield return bin;
    }

    /// <summary>The files of the table grouped by partition (all of them in one group for an unpartitioned table).</summary>
    private static IEnumerable<List<AddAction>> ByPartition(Snapshot snapshot, IEnumerable<AddAction> files) =>
        files.GroupBy(f =>
            {
                Dictionary<string, string?> values = snapshot.PartitionValuesOf(f);
                return string.Join("\u0001", snapshot.PartitionColumns.Select(c => values.GetValueOrDefault(c) is string v ? "V" + v : "N"));
            }, StringComparer.Ordinal)
            .Select(List<AddAction> (g) => [.. g]);

    // ------------------------------------------------------------------ reorg

    /// <summary>
    /// Rewrites the chosen files of a table as Spark's <c>REORG TABLE … APPLY (PURGE)</c> does, which is also how
    /// dropping deletion vectors and type widening rewrites them: their live rows, in the table's types, packed per
    /// partition into files of about the target size, committed as data that did not change. Rows keep their row
    /// ids. Retried as a whole on a commit conflict (the files are chosen anew); returns what was committed, or
    /// null when no file is chosen.
    /// </summary>
    /// <param name="tablePath">The table location: a local directory or a cloud URL.</param>
    /// <param name="cloud">Cloud settings for a cloud URL.</param>
    /// <param name="choose">The files to rewrite, from the table as it is now.</param>
    /// <param name="targetFileSize">The size, in bytes, files are packed toward.</param>
    /// <param name="predicate">The commit's <c>predicate</c> parameter, as Spark records the REORG's WHERE.</param>
    internal static DeltaOptimizeResult? Reorg(
        string tablePath, CloudArgs? cloud, Func<DmlTable, IReadOnlyList<AddAction>> choose, long targetFileSize = 128L * 1024 * 1024,
        string predicate = "[]") =>
        DualMode.Sync(ReorgAsync(tablePath, cloud, choose, targetFileSize, predicate, async: false, default));

    /// <inheritdoc cref="Reorg"/>
    internal static async ValueTask<DeltaOptimizeResult?> ReorgAsync(
        string tablePath, CloudArgs? cloud, Func<DmlTable, IReadOnlyList<AddAction>> choose, long targetFileSize, string predicate, bool async,
        CancellationToken cancellationToken)
    {
        // Its own table and rollback: the files it writes are deleted again only if its own commit fails.
        DeltaOptimizeResult result = await ConflictRetry.RunAsync(
            (a, ct) => RunAsync(tablePath, cloud, table => PlanReorg(table, choose, targetFileSize, predicate, ct), a, ct),
            async, cancellationToken).ConfigureAwait(false);
        return result.Version is null ? null : result;
    }

    private static Pending? PlanReorg(
        DmlTable table, Func<DmlTable, IReadOnlyList<AddAction>> choose, long targetFileSize, string predicate, CancellationToken cancellationToken)
    {
        Snapshot snapshot = table.Snapshot;
        IReadOnlyList<AddAction> files = choose(table);
        if (files.Count == 0) return null;

        var plan = new DmlPlan(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        if (Clustering.PhysicalColumns(snapshot.DomainMetadata) is { Count: > 0 } clustering)
        {
            // On a clustered table Spark rewrites through clustering: the files become new cubes of the
            // current clustering columns.
            List<StructField[]> columns = Clustering.Fields(snapshot.Schema, clustering);
            string cubeColumns = JsonText.StringArray([.. columns.Select(Clustering.LogicalName)]);
            foreach (List<AddAction> cube in CubeBins([.. files], CubeSizes.Default))
                ClusterCube(table, cube, columns, targetFileSize, cubeColumns, plan, cancellationToken);
            foreach (AddAction file in files) plan.Remove(file, dataChange: false);
        }
        else
        {
            RewriteBins(table, [.. ByPartition(snapshot, files).SelectMany(p => Pack(p, targetFileSize))], null, targetFileSize, plan, cancellationToken);
        }

        var transaction = Transaction.Start(table.FileSystem, snapshot, "REORG");
        transaction.ReadFiles(files);
        transaction.WithParameter("predicate", predicate).WithParameter("applyPurge", true);
        return new Pending(transaction, plan, files.Count);
    }

    /// <summary>
    /// Spark's <c>REORG TABLE … APPLY (PURGE)</c>: rewrites the files with deletion vectors and the files that still
    /// hold the data of dropped columns, so that neither the deleted rows nor the dropped columns are left in the
    /// table's current files (a vacuum then removes the old ones). Returns what was committed, or null when no file
    /// needs it.
    /// </summary>
    /// <param name="tablePath">The table location: a local directory or a cloud URL.</param>
    /// <param name="cloud">Cloud settings for a cloud URL.</param>
    /// <param name="partitionFilters">Only partitions whose partition columns have these values (text as in the log;
    /// null: the column is null), as Spark's <c>REORG TABLE … WHERE</c>; null or empty: the whole table.</param>
    internal static DeltaOptimizeResult? Purge(string tablePath, CloudArgs? cloud, IReadOnlyDictionary<string, string?>? partitionFilters = null) =>
        DualMode.Sync(PurgeAsync(tablePath, cloud, partitionFilters, async: false, default));

    /// <inheritdoc cref="Purge"/>
    internal static ValueTask<DeltaOptimizeResult?> PurgeAsync(
        string tablePath, CloudArgs? cloud, IReadOnlyDictionary<string, string?>? partitionFilters, bool async, CancellationToken cancellationToken)
    {
        if (partitionFilters is not { Count: > 0 }) return ReorgAsync(tablePath, cloud, PurgeFiles, 128L * 1024 * 1024, "[]", async, cancellationToken);
        return ReorgAsync(tablePath, cloud, table =>
        {
            List<(string Column, string? Value)> filters = PartitionFilters(table.Snapshot, partitionFilters);
            return [.. PurgeFiles(table).Where(file => InPartitions(table.Snapshot, file, filters))];
        }, 128L * 1024 * 1024, WherePredicate(partitionFilters), async, cancellationToken);
    }

    /// <summary>
    /// The partition filters of an OPTIMIZE or REORG … WHERE, by the table's partition column names (any case, as
    /// Spark resolves them); empty when none. Refuses other columns as Spark does.
    /// </summary>
    private static List<(string Column, string? Value)> PartitionFilters(Snapshot snapshot, IReadOnlyDictionary<string, string?>? filters) =>
        [.. (filters ?? new Dictionary<string, string?>()).Select(f => (
            snapshot.PartitionColumns.FirstOrDefault(c => string.Equals(c, f.Key, StringComparison.OrdinalIgnoreCase))
                ?? throw new DeltaException(
                    $"Predicate references non-partition column '{f.Key}'. Only the partition columns may be referenced: [{string.Join(", ", snapshot.PartitionColumns)}]"),
            f.Value))];

    /// <summary>Whether the file is in a partition the filters choose (text as in the log; null: the column is null).</summary>
    private static bool InPartitions(Snapshot snapshot, AddAction file, List<(string Column, string? Value)> filters)
    {
        if (filters.Count == 0) return true;
        Dictionary<string, string?> values = snapshot.PartitionValuesOf(file);
        return filters.All(f => values.GetValueOrDefault(f.Column) == f.Value);
    }

    /// <summary>
    /// The WHERE of an OPTIMIZE or REORG as Spark records it in <c>predicate</c>: the unresolved expression's text,
    /// <c>('p = v)</c> or <c>isnull('p)</c>, joined left to right by <c>AND</c>; <c>[]</c> without one.
    /// </summary>
    internal static string WherePredicate(IReadOnlyDictionary<string, string?>? filters) => filters is not { Count: > 0 }
        ? "[]"
        : JsonText.StringArray([filters
            .Select(f => f.Value is null ? $"isnull('{f.Key})" : $"('{f.Key} = {f.Value})")
            .Aggregate((left, right) => $"({left} AND {right})")]);

    /// <summary>
    /// The files a purge rewrites, as Spark's <c>DeltaPurgeOperation</c>: those whose footer holds a column the
    /// table no longer has, then those with a deletion vector that deletes rows (or whose row count is unknown).
    /// </summary>
    internal static List<AddAction> PurgeFiles(DmlTable table)
    {
        Snapshot snapshot = table.Snapshot;
        IReadOnlyList<AddAction> files = snapshot.Files;
        string[] hidden = RowTracking.MaterializedColumns(snapshot.Metadata) is var (rowId, commitVersion) ? [rowId, commitVersion] : [];
        (long Size, ParquetMetadata Footer)[] footers = ParquetFooters.Read(table.FileSystem, [.. files.Select(f => f.DecodedPath)]);
        List<AddAction> extra = [.. files.Where((_, i) => FileTypes.HasExtraColumns(snapshot.Schema, hidden, footers[i].Footer))];
        IEnumerable<AddAction> deleted = files.Where(f =>
            f.DeletionVector is { } vector && (f.ParsedStats?.NumRecords is null || vector.Cardinality > 0));
        return [.. extra.Concat(deleted).Distinct()];
    }

    /// <summary>
    /// Replaces the files of each bin (all of one partition) with files holding their live rows: small bins written
    /// several at once (<see cref="RewriteGroups.Window"/>), their files planned in the bins' order (the files of bins written meanwhile when one fails are deleted
    /// with the table's other uncommitted files).
    /// </summary>
    private static void RewriteBins(DmlTable table, List<List<AddAction>> bins, string[]? zOrderColumns, long target, DmlPlan plan, CancellationToken cancellationToken)
    {
        foreach ((List<AddAction> bin, List<AddAction> added) in OrderedParallel.Map(bins, bin =>
                 {
                     cancellationToken.ThrowIfCancellationRequested();
                     return (bin, Rewrite(table, bin, zOrderColumns, target, plan.Now, cancellationToken));
                 }, RewriteGroups.Window(bins.Select(static b => b.Sum(static f => f.Size)))))
        {
            foreach (AddAction add in added) plan.Adds.Add(Rearranged(add));
            foreach (AddAction file in bin) plan.Remove(file, dataChange: false);
        }
    }

    /// <summary>The files holding the live rows of a bin (all of one partition), written to replace it.</summary>
    private static List<AddAction> Rewrite(DmlTable table, List<AddAction> bin, string[]? zOrderColumns, long target, long now, CancellationToken cancellationToken)
    {
        StructType schema = table.Snapshot.Schema;
        LazyFrameHandle Rows() => DmlTable.Concat([.. bin.Select(f => table.ScanFile(f))])!;

        // A compacted bin is streamed into one file: bins are packed by size on disk, and splitting by the sink's
        // in-memory estimate would leave small files that the next optimize compacts again. Z-ordered rows are cut
        // in order, by rows, into Spark's number of files: max(1, ⌊bytes on disk / target⌋).
        LazyFrameHandle rows;
        ulong maxRows = 0;
        if (zOrderColumns is null) rows = Rows();
        else
        {
            long height = bin.Sum(table.LiveRows);
            long files = Math.Max(1, bin.Sum(f => f.Size) / target);
            maxRows = (ulong)Math.Max(1, (height + files - 1) / files);
            rows = ZOrdered(Rows, zOrderColumns, height);
        }
        return DeltaKernelWrite.WriteFiles(table, rows, schema, now, checkNotNull: false, maxRows, approxBytesPerFile: 0, cancellationToken: cancellationToken);
    }

    /// <summary>The same file, marked as rows rearranged rather than changed (clustered files with their cube).</summary>
    internal static AddAction Rearranged(AddAction add, IReadOnlyDictionary<string, string?>? tags = null, string? clusteringProvider = null) => new()
    {
        Path = add.Path,
        PartitionValues = add.PartitionValues,
        Size = add.Size,
        ModificationTime = add.ModificationTime,
        DataChange = false,
        Stats = add.Stats,
        // The file's own tags (the IcebergCompat version) stay beside the clustering ones.
        Tags = tags is null ? add.Tags : add.Tags is null ? tags : new Dictionary<string, string?>(add.Tags.Concat(tags), StringComparer.Ordinal),
        ClusteringProvider = clusteringProvider ?? add.ClusteringProvider,
    };

    // ------------------------------------------------------------------ liquid clustering

    /// <summary>The range ids a clustering column is cut into (Spark's <c>mdc.rangeId.max</c>).</summary>
    private const int RangeIds = 1000;

    /// <summary>The rows sampled for the range boundaries.</summary>
    private const int SampleRows = 100_000;

    private const string BucketColumn = "__seseragi_cluster_bucket";
    private const string SampleIndexColumn = "__seseragi_sample_index";

    /// <summary>
    /// Clusters the table's data by its clustering columns, as Spark's OPTIMIZE on a table with liquid clustering:
    /// new (unclustered) files, merged with the cubes clustered by the same columns that are still small, or with
    /// <paramref name="full"/> also the data clustered by other columns. Nothing new and at most one small cube:
    /// no commit. In Spark's order (new files, then by cube id) the files are packed into cubes of about
    /// <see cref="CubeSizes.Target"/>, each clustered on its own; one commit for all.
    /// </summary>
    private static Pending? Cluster(
        DmlTable table, List<StructField[]> columns, long target, bool full, CubeSizes cubeSizes, CancellationToken cancellationToken)
    {
        Snapshot snapshot = table.Snapshot;
        string[] names = [.. columns.Select(Clustering.LogicalName)];
        string cubeColumns = JsonText.StringArray(names);

        static string? CubeId(AddAction f) => f.Tags?.GetValueOrDefault(Clustering.CubeIdTag);
        bool Current(AddAction f) =>
            f.ClusteringProvider == Clustering.Provider && f.Tags is { } t && t.GetValueOrDefault(Clustering.CubeColumnsTag) == cubeColumns;
        List<AddAction> fresh = [.. snapshot.Files.Where(f => f.ClusteringProvider != Clustering.Provider)];
        // Cubes of the current columns that are still small take the new data in (Spark's merge strategy).
        List<AddAction> smallCubes = [.. snapshot.Files.Where(Current)
            .GroupBy(CubeId)
            .Where(cube => cube.Sum(f => f.Size) < cubeSizes.Min)
            .OrderBy(cube => cube.Key, StringComparer.Ordinal)
            .SelectMany(cube => cube)];
        List<AddAction> stale = full
            ? [.. snapshot.Files.Where(f => f.ClusteringProvider == Clustering.Provider && !Current(f)).OrderBy(CubeId, StringComparer.Ordinal)]
            : [];
        // A single cube alone is left as it is (Spark's filterOutSingleZCubes); two small ones are merged.
        if (fresh.Count == 0 && stale.Count == 0 && smallCubes.Select(CubeId).Distinct().Count() <= 1)
            return null;
        List<AddAction> files = [.. fresh, .. smallCubes, .. stale];

        var plan = new DmlPlan(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        foreach (List<AddAction> cube in CubeBins(files, cubeSizes)) ClusterCube(table, cube, columns, target, cubeColumns, plan, cancellationToken);
        foreach (AddAction file in files) plan.Remove(file, dataChange: false);

        var transaction = Transaction.Start(table.FileSystem, snapshot, "OPTIMIZE");
        transaction.ReadFiles(files);
        // As Spark records an OPTIMIZE of a clustered table.
        transaction.WithParameter("clusterBy", cubeColumns)
                   .WithParameter("predicate", "[]")
                   .WithParameter("auto", false)
                   .WithParameter("isFull", full)
                   .WithParameter("zOrderBy", "[]");
        return new Pending(transaction, plan, files.Count);
    }

    /// <summary>
    /// Spark's cube bins: in order, a file that would take the cube past its target starts the next one. The target is
    /// at least the small-cube size (Spark takes the larger of the two).
    /// </summary>
    private static List<List<AddAction>> CubeBins(List<AddAction> files, CubeSizes cubeSizes)
    {
        long cubeTarget = Math.Max(cubeSizes.Target, cubeSizes.Min);
        List<List<AddAction>> cubes = [];
        long cubeBytes = 0;
        foreach (AddAction file in files)
        {
            if (cubes.Count == 0 || cubeBytes + file.Size > cubeTarget)
            {
                cubes.Add([]);
                cubeBytes = 0;
            }
            cubes[^1].Add(file);
            cubeBytes += file.Size;
        }
        return cubes;
    }

    /// <summary>
    /// Writes the rows of <paramref name="files"/> as one new cube into <paramref name="plan"/>. The rows are cut
    /// into ranges of a Hilbert curve over each column's range ids (boundaries from a sample) and every range is
    /// written to one file (cut only past twice its share of rows); rows are not sorted within a file (Spark's
    /// default). One pass over the data besides the sample; nothing is collected but the sample.
    /// </summary>
    private static void ClusterCube(
        DmlTable table, List<AddAction> files, List<StructField[]> columns, long target, string cubeColumns, DmlPlan plan, CancellationToken cancellationToken)
    {
        long totalRows = files.Sum(table.LiveRows);
        long totalBytes = files.Sum(f => f.Size);
        int buckets = (int)Math.Clamp(totalBytes / target, 1, 1 << 20); // Spark's max(1, ⌊bytes / target⌋)

        // The sample: every n-th row's clustering columns.
        ExprHandle[] Keys() => [.. columns.Select((path, i) => PolarsWrapper.Alias(PathExpr(path), $"c{i}"))];
        LazyFrameHandle Rows() => DmlTable.Concat([.. files.Select(f => table.ScanFile(f))])!;
        RangeBoundaries[] boundaries;
        ulong[] bucketBoundaries;
        using (RecordBatch batch = Sample(Rows, Keys(), totalRows))
        {
            IArrowArray[] sample = [.. Enumerable.Range(0, columns.Count).Select(batch.Column)];
            boundaries = [.. sample.Select(c => RangeBoundaries.FromSample(c, RangeIds))];
            bucketBoundaries = ClusteringKeys.BucketBoundaries(sample, boundaries, buckets, Random.Shared);
        }

        // The data: every row's bucket, from its key; the sink writes each bucket to its own file.
        ExprHandle[] keys = Keys();
        using DataTypeHandle uint32 = PolarsWrapper.NewPrimitiveType((int)PlDataType.UInt32);
        ExprHandle bucket = PolarsWrapper.Alias(PolarsWrapper.MapMany(keys[0], keys[1..], Buckets, uint32), BucketColumn);
        LazyFrameHandle bucketed = PolarsWrapper.LazyWithColumns(Rows(), [bucket]);

        // Files of about the target size: a bucket holds about that much, give or take what the sample missed, and is one
        // file (as Spark's); only a bucket past twice its share (equal keys) is cut by rows, so that none leaves a sliver.
        ulong maxRows = 2 * (ulong)Math.Max(1, (totalRows + buckets - 1) / buckets);
        var tags = new Dictionary<string, string?>(StringComparer.Ordinal)
        {
            [Clustering.CubeIdTag] = Guid.NewGuid().ToString(),
            [Clustering.CubeColumnsTag] = cubeColumns,
        };
        foreach (AddAction add in DeltaKernelWrite.WriteFiles(
                     table, bucketed, table.Snapshot.Schema, plan.Now, checkNotNull: false, maxRows, approxBytesPerFile: 0, bucketColumn: BucketColumn,
                     cancellationToken: cancellationToken))
            plan.Adds.Add(Rearranged(add, tags, Clustering.Provider));

        // The engine's arrays are released as soon as the buckets are made (else they wait for the collector).
        IArrowArray Buckets(IReadOnlyList<IArrowArray> arrays)
        {
            try
            {
                return ClusteringKeys.Buckets(arrays, boundaries, bucketBoundaries, Random.Shared);
            }
            finally
            {
                foreach (IArrowArray array in arrays) array.Dispose();
            }
        }
    }

    /// <summary>
    /// Every n-th row of <paramref name="keys"/> over <paramref name="rows"/> (<paramref name="count"/> rows, of which
    /// about <see cref="SampleRows"/> are taken), as one batch for the caller to dispose.
    /// </summary>
    private static RecordBatch Sample(Func<LazyFrameHandle> rows, ExprHandle[] keys, long count)
    {
        long step = Math.Max(1, count / SampleRows);
        using LazyFrameHandle indexed = PolarsWrapper.LazyFrameWithRowIndex(rows(), SampleIndexColumn, 0);
        LazyFrameHandle sampled = PolarsWrapper.LazyFilter(PolarsWrapper.LazyClone(indexed),
            PolarsWrapper.Eq(PolarsWrapper.Rem(PolarsWrapper.Col(SampleIndexColumn), PolarsWrapper.Lit(step)), PolarsWrapper.Lit(0L)));
        using DataFrameHandle sample = PolarsWrapper.LazyCollect(PolarsWrapper.LazySelect(sampled, keys), PlEngine.Streaming);
        return ArrowFfiBridge.ExportDataFrame(sample);
    }

    /// <summary>The expression of a clustering column (a nested field by its path).</summary>
    private static ExprHandle PathExpr(StructField[] path)
    {
        ExprHandle expr = PolarsWrapper.Col(path[0].Name);
        foreach (StructField field in path[1..]) expr = PolarsWrapper.StructFieldByName(expr, [field.Name]);
        return expr;
    }

    /// <summary>
    /// The rows (of <paramref name="height"/> live rows; taken from <paramref name="rows"/> twice: a sample, then the data)
    /// sorted along a Z-order curve over the columns. As Spark's OPTIMIZE ZORDER BY keys them: each value's range id
    /// among at most <see cref="RangeIds"/> ranges cut from a sample, the ids interleaved, column 0 first; then, unlike
    /// Spark, the ids are scaled to one width (<see cref="ClusteringKeys.Scaled"/>) so that a column of few values
    /// clusters too, and the rows are sorted (Spark's <c>mdc.sortWithinFiles</c>) so that row groups and pages skip as
    /// well as files. The engine sorts by the key, made batch by batch, spilling when it must: nothing but the sample
    /// is collected.
    /// </summary>
    private static LazyFrameHandle ZOrdered(Func<LazyFrameHandle> rows, string[] columns, long height)
    {
        RangeBoundaries[] boundaries;
        using (RecordBatch sample = Sample(rows, [.. columns.Select((c, i) => PolarsWrapper.Alias(PolarsWrapper.Col(c), $"c{i}"))], height))
            boundaries = [.. Enumerable.Range(0, columns.Length).Select(i => RangeBoundaries.FromSample(sample.Column(i), RangeIds))];
        using DataTypeHandle binary = PolarsWrapper.NewPrimitiveType((int)PlDataType.Binary);
        ExprHandle key = PolarsWrapper.MapMany(PolarsWrapper.Col(columns[0]), [.. columns.Skip(1).Select(PolarsWrapper.Col)], Keys, binary);
        return PolarsWrapper.LazyFrameSort(rows(), [key], [false], [false], maintainOrder: false);

        // The engine's arrays are released as soon as the keys are made (else they wait for the collector).
        IArrowArray Keys(IReadOnlyList<IArrowArray> values)
        {
            try
            {
                return ClusteringKeys.ZOrderKeys(values, boundaries);
            }
            finally
            {
                foreach (IArrowArray v in values) v.Dispose();
            }
        }
    }
}
