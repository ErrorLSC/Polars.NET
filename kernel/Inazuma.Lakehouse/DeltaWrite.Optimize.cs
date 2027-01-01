using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Bitmaps;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Curves;
using Kaminari.Sazanami.Ordering;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Scan;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Engine;
using Microsoft.FSharp.Collections;

namespace Kaminari.Inazuma.Lakehouse;

// Small files put together, and those with deleted rows written without them, or rows laid along a curve, all of a partition or the new ones of a clustered table: no row of the table is another, and who adds rows meanwhile is not in the way.
internal sealed partial class DeltaWrite
{
    /// <summary>
    /// Compacts files, or lays the rows of all of them out by some columns, and commits that, if there are any worth it; gives how many were replaced, or null where the condition is not of
    /// whole partitions. Of a clustered table the files are clustered that are not yet, together with cubes that are small.
    /// </summary>
    /// <param name="scan">The table as it is, with the places of rows.</param>
    /// <param name="rows">The rows of the partitions that are meant, as a DELETE would take them; null: the whole table.</param>
    /// <param name="condition">The condition by which they are, as it is written.</param>
    /// <param name="zOrderBy">
    /// The columns, as the table writes them, by whose values rows are to lie close to one another: along a Z-order curve, each column counting as much as the next one, so that a filter on any of
    /// them reads few files. Every file is then written again. None: files are put together alone. A clustered table has columns of its own, and takes neither these nor a condition.
    /// </param>
    /// <param name="full">Whether what a clustered table was clustered by before, by other columns, is clustered anew too.</param>
    /// <param name="compile">Makes a query of a plan.</param>
    /// <param name="async">Whether files and the log are waited for without a thread.</param>
    /// <param name="cancellationToken">Ends it, until its commit is sent.</param>
    /// <exception cref="NotSupportedException">The table numbers its rows.</exception>
    /// <exception cref="DeltaCommitConflictException">Another writer changed one of the files.</exception>
    public async ValueTask<long?> OptimizeAsync(DeltaScan scan, PlannedTable? rows, string condition, string[] zOrderBy, bool full, Func<PlannedTable, CompiledQuery> compile, bool async, CancellationToken cancellationToken)
    {
        Snapshot table = scan.Snapshot;
        TableFeatures.EnsureWritable(table.Protocol, table.Metadata);
        if (RowTracking.IsEnabled(table.Protocol, table.Metadata))
            throw new NotSupportedException($"The Delta table at '{directory}' tracks its rows ({RowTracking.EnableKey}), whose ids a row written again would have to keep: it is not optimized by SQL yet.");
        long target = (long)Math.Min(DataFiles.TargetFileSize(_properties), long.MaxValue);
        Dictionary<AddAction, int> numbers = new(ReferenceEqualityComparer.Instance);
        for (int f = 0; f < table.Files.Count; f++) numbers.Add(table.Files[f], f);

        if (Clustering.PhysicalColumns(table.DomainMetadata) is { Count: > 0 } clustered)
        {
            List<StructField[]> columns = Clustering.Fields(_schema, clustered);
            string names = Cubes.NamesOf(columns);
            if (Cubes.Chosen(table, names, full, CubeSizes.Default) is not { } all) return 0;
            return await ReplaceAsync(Cubes.Bins(all, CubeSizes.Default), all.Count, async (files, cube, now) =>
            {
                Dictionary<string, string?> tags = Cubes.NewTags(names);
                return [.. Added(await ClusteredAsync(files, scan, cube, Numbers(cube), columns, target, compile, async, cancellationToken).ConfigureAwait(false), now).Select(f => Compaction.Rearranged(f, tags, Clustering.Provider))];
            }, files => Cubes.Begin(files, table, all, names, full), async, cancellationToken).ConfigureAwait(false);
        }

        if (await WholeFilesAsync(scan, rows, compile, async, cancellationToken).ConfigureAwait(false) is not { } chosen) return null;
        IEnumerable<List<AddAction>> partitions = Compaction.ByPartition(table, chosen.Select(f => table.Files[f]));
        List<AddAction>[] bins = [.. zOrderBy.Length > 0 ? partitions : partitions.SelectMany(files => Compaction.Bins(files, target))];
        if (bins.Length == 0) return 0;
        return await ReplaceAsync(bins, chosen.Count,
            async (files, bin, now) => [.. Added(await TogetherAsync(files, scan, bin, Numbers(bin), zOrderBy, target, compile, async, cancellationToken).ConfigureAwait(false), now).Select(static f => Compaction.Rearranged(f))],
            files => Compaction.Begin(files, table, bins.SelectMany(static b => b), JsonText.StringArray(rows is null ? [] : [condition]), zOrderBy), async, cancellationToken).ConfigureAwait(false);

        int[] Numbers(List<AddAction> files) => [.. files.Select(f => numbers[f])];

        List<AddAction> Added(List<WrittenFile> written, long now) => DataFiles.Added(written, _schema, _partitions, now, _properties, checkNotNull: false);
    }

    // Puts files with the same rows in the place of others, one bin after another, and commits that; gives how many were replaced.
    private async ValueTask<long> ReplaceAsync(
        IReadOnlyList<List<AddAction>> bins, int considered, Func<TrackingFileSystem, List<AddAction>, long, ValueTask<List<AddAction>>> write, Func<TrackingFileSystem, Transaction> begin, bool async, CancellationToken cancellationToken)
    {
        using TrackingFileSystem files = new(new LocalFileSystem(directory));
        try
        {
            DmlPlan plan = new(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
            foreach (List<AddAction> bin in bins)
            {
                plan.Adds.AddRange(await write(files, bin, plan.Now).ConfigureAwait(false));
                foreach (AddAction file in bin) plan.Remove(file, dataChange: false);
            }
            Transaction transaction = begin(files);
            Compaction.AddTo(transaction, plan, considered);
            await TableCommits.CommitAsync(transaction, files, directory, async, cancellationToken).ConfigureAwait(false);
            return plan.Removes.Count;
        }
        finally
        {
            await files.RollbackAsync(async, CancellationToken.None).ConfigureAwait(false);
        }
    }

    // The rows left in some files of one partition, as one file, or in the order of a curve as so many as they fill; none where all are deleted.
    private async ValueTask<List<WrittenFile>> TogetherAsync(TrackingFileSystem files, DeltaScan scan, List<AddAction> bin, int[] numbers, string[] zOrderBy, long target, Func<PlannedTable, CompiledQuery> compile, bool async, CancellationToken cancellationToken)
    {
        using RowsByFile none = None(numbers);
        DeltaScan part = scan.Part(none, others: true);
        if (zOrderBy.Length == 0) return await WrittenAsync(files, part, 0, inBuckets: false, null, compile, async, cancellationToken).ConfigureAwait(false);
        long rows = await LiveRowsAsync(scan, numbers, async, cancellationToken).ConfigureAwait(false);
        if (rows == 0) return [];
        ScalarExpr[] columns = [.. zOrderBy.Select(ScalarExpr.NewColumn)];
        RangeBoundaries[] ranges;
        using (RecordBatch sample = await SampleAsync(part, columns, rows, compile, async, cancellationToken).ConfigureAwait(false)) ranges = RangesOf(sample);
        // (The order along the curve: each value counts by which of the ranges it is in that the sample cuts its column into.)
        int width = SpaceFillingCurve.ZOrderWidth(ranges.Length, ClusteringKeys.BitsFor(ranges.Max(static r => r.RangeCount)));
        SortOrder order = new(OfRows("zorder", columns, new FixedSizeBinaryType(width), typeof(byte[]), values => ClusteringKeys.ZOrderKeys(values, ranges)), descending: false, nullsLast: false);
        return await WrittenAsync(files, part, Compaction.RowsPerFile(bin, rows, target), inBuckets: false, (plan, _) => LogicalPlan.NewSort(plan, ListModule.OfSeq([order])), compile, async, cancellationToken).ConfigureAwait(false);
    }

    // The rows left in some files of a clustered table as one cube: cut into stretches of a Hilbert curve over the clustering columns, each a file, whose rows are in no order (as Spark's).
    private async ValueTask<List<WrittenFile>> ClusteredAsync(TrackingFileSystem files, DeltaScan scan, List<AddAction> cube, int[] numbers, List<StructField[]> clustered, long target, Func<PlannedTable, CompiledQuery> compile, bool async, CancellationToken cancellationToken)
    {
        using RowsByFile none = None(numbers);
        DeltaScan part = scan.Part(none, others: true);
        int buckets = Cubes.Buckets(cube, target);
        // (What fills one file lies close together as it is.)
        if (buckets == 1) return await WrittenAsync(files, part, 0, inBuckets: false, null, compile, async, cancellationToken).ConfigureAwait(false);
        long rows = await LiveRowsAsync(scan, numbers, async, cancellationToken).ConfigureAwait(false);
        if (rows == 0) return [];
        ScalarExpr[] columns = [.. clustered.Select(ValueOf)];
        RangeBoundaries[] ranges;
        ulong[] ends;
        using (RecordBatch sample = await SampleAsync(part, columns, rows, compile, async, cancellationToken).ConfigureAwait(false))
        {
            ranges = RangesOf(sample);
            ends = ClusteringKeys.BucketBoundaries([.. sample.Arrays], ranges, buckets, Random.Shared);
        }
        ScalarExpr bucket = OfRows("bucket", columns, UInt32Type.Default, typeof(uint), values => ClusteringKeys.Buckets(values, ranges, ends, Random.Shared));
        return await WrittenAsync(files, part, Cubes.MostRows(rows, buckets), inBuckets: true,
            (plan, schema) => LogicalPlan.NewProject(plan, ListModule.OfSeq([.. schema.ColumnNames.Select(static c => Tuple.Create(c, ScalarExpr.NewColumn(c))), Tuple.Create(DeltaFiles.Bucket, bucket)])), compile, async, cancellationToken).ConfigureAwait(false);

        static ScalarExpr ValueOf(StructField[] path) => path.Skip(1).Aggregate(ScalarExpr.NewColumn(path[0].Name), static (parent, field) => ScalarExpr.NewFunction(
            ScalarFunction.StructFieldByName, ListModule.OfSeq([parent, ScalarExpr.NewLiteral(LiteralValue.NewString(field.Name))]), TableExpressions.LogicalTypeOf(field.Type)));
    }

    // Rows of the table in new files of so many at most (0: one file), laid out by a plan where there is one.
    private async ValueTask<List<WrittenFile>> WrittenAsync(TrackingFileSystem files, DeltaScan part, long mostRows, bool inBuckets, Func<LogicalPlan, LogicalSchema, LogicalPlan>? laid, Func<PlannedTable, CompiledQuery> compile, bool async, CancellationToken cancellationToken)
    {
        using DeltaFiles written = new(files, _schema, _partitions, _properties, isChangeData: false, mostRows, inBuckets, areMoved: true);
        try
        {
            // (Of rows that are only moved Spark asks what the constraints say, not that NOT NULL columns have no null.)
            await CopyAsync(part, written, null, isChecked: true, compile, async, cancellationToken, laid, areMoved: true).ConfigureAwait(false);
            return await written.FinishAsync(async).ConfigureAwait(false);
        }
        catch
        {
            await written.GiveUpAsync(async).ConfigureAwait(false);
            throw;
        }
    }

    // No rows of some files, whose others are all there are.
    private static RowsByFile None(int[] numbers)
    {
        RowsByFile none = [];
        foreach (int file in numbers) none.Add(file, RoaringBitmap64.Empty());
        return none;
    }

    private static async ValueTask<long> LiveRowsAsync(DeltaScan scan, int[] numbers, bool async, CancellationToken cancellationToken)
    {
        long rows = 0;
        foreach (int file in numbers) rows += await scan.LiveRowsAsync(file, async, cancellationToken).ConfigureAwait(false);
        return rows;
    }

    private static RangeBoundaries[] RangesOf(RecordBatch sample) => [.. sample.Arrays.Select(static c => RangeBoundaries.FromSample(c, Compaction.RangeIds))];

    // What a function of whole columns gives for each row.
    private static ScalarExpr OfRows(string name, ScalarExpr[] columns, IArrowType type, Type value, Func<IReadOnlyList<IArrowArray>, IArrowArray> function) =>
        ScalarExpr.NewUdf(name, ListModule.OfSeq(columns), LogicalType.NewArrow(type), UdfInvoker.NewMultiBatch(function, value));

    // The values some columns have in every so many-th of the rows, of which there are about as many as are given.
    private async ValueTask<RecordBatch> SampleAsync(DeltaScan part, ScalarExpr[] columns, long rows, Func<PlannedTable, CompiledQuery> compile, bool async, CancellationToken cancellationToken)
    {
        long step = Math.Max(1, rows / Compaction.SampleRows);
        List<RecordBatch> taken = [];
        try
        {
            using IBatchStream stream = compile(Over(part, (plan, _) => LogicalPlan.NewProject(plan, ListModule.OfSeq(columns.Select(static (c, i) => Tuple.Create($"{i}", c)))))).Execute();
            long next = 0; // the next row taken, counted from the start of the batch
            while (await stream.ReadAsync(async, cancellationToken).ConfigureAwait(false) is { } batch)
            {
                using (batch)
                {
                    using NativeArray<int> places = new((int)(batch.Length / step) + 1);
                    int count = 0;
                    for (; next < batch.Length; next += step) places[count++] = (int)next;
                    next -= batch.Length;
                    // (A sample that shared the texts would hold the whole column.)
                    if (count > 0) taken.Add(ArrowTake.Take(batch, places.AsSpan(0, count), shareViewData: false));
                }
            }
            return ArrowConcat.Concatenate(taken, Environment.ProcessorCount);
        }
        finally
        {
            foreach (RecordBatch batch in taken) batch.Dispose();
        }
    }
}
