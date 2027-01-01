using Apache.Arrow;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Bitmaps;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Curves;
using Kaminari.Sazanami.Ordering;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Scan;
using Kaminari.Seseragi.Lakehouse.Engine;
using Microsoft.FSharp.Collections;

namespace Kaminari.Inazuma.Lakehouse;

// Small files put together, and those with deleted rows written without them, or all rows of a partition laid along a curve: no row of the table is another, and who adds rows meanwhile is not in the way.
internal sealed partial class DeltaWrite
{
    /// <summary>Compacts files, or lays the rows of all of them out by some columns, and commits that, if there are any worth it; gives how many were replaced, or null where the condition is not of whole partitions.</summary>
    /// <param name="scan">The table as it is, with the places of rows.</param>
    /// <param name="rows">The rows of the partitions that are meant, as a DELETE would take them; null: the whole table.</param>
    /// <param name="condition">The condition by which they are, as it is written.</param>
    /// <param name="zOrderBy">
    /// The columns, as the table writes them, by whose values rows are to lie close to one another: along a Z-order curve, each column counting as much as the next one, so that a filter on any of
    /// them reads few files. Every file is then written again. None: files are put together alone.
    /// </param>
    /// <param name="compile">Makes a query of a plan.</param>
    /// <param name="async">Whether files and the log are waited for without a thread.</param>
    /// <param name="cancellationToken">Ends it, until its commit is sent.</param>
    /// <exception cref="NotSupportedException">The table is clustered, or numbers its rows.</exception>
    /// <exception cref="DeltaCommitConflictException">Another writer changed one of the files.</exception>
    public async ValueTask<long?> OptimizeAsync(DeltaScan scan, PlannedTable? rows, string condition, string[] zOrderBy, Func<PlannedTable, CompiledQuery> compile, bool async, CancellationToken cancellationToken)
    {
        Snapshot table = scan.Snapshot;
        TableFeatures.EnsureWritable(table.Protocol, table.Metadata);
        if (RowTracking.IsEnabled(table.Protocol, table.Metadata))
            throw new NotSupportedException($"The Delta table at '{directory}' tracks its rows ({RowTracking.EnableKey}), whose ids a row written again would have to keep: it is not optimized by SQL yet.");
        if (Clustering.PhysicalColumns(table.DomainMetadata) is { Count: > 0 })
            throw new NotSupportedException($"The Delta table at '{directory}' is clustered (CLUSTER BY), and its files are laid out by those columns: it is not optimized by SQL yet.");
        if (await WholeFilesAsync(scan, rows, compile, async, cancellationToken).ConfigureAwait(false) is not { } chosen) return null;

        Dictionary<AddAction, int> numbers = new(ReferenceEqualityComparer.Instance);
        foreach (int f in chosen) numbers.Add(table.Files[f], f);
        long target = (long)Math.Min(DataFiles.TargetFileSize(_properties), long.MaxValue);
        IEnumerable<List<AddAction>> partitions = Compaction.ByPartition(table, numbers.Keys);
        List<AddAction>[] bins = [.. zOrderBy.Length > 0 ? partitions : partitions.SelectMany(files => Compaction.Bins(files, target))];
        if (bins.Length == 0) return 0;

        using TrackingFileSystem files = new(new LocalFileSystem(directory));
        try
        {
            DmlPlan plan = new(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
            foreach (List<AddAction> bin in bins)
            {
                foreach (AddAction add in DataFiles.Added(await TogetherAsync(files, scan, bin, [.. bin.Select(f => numbers[f])], zOrderBy, target, compile, async, cancellationToken).ConfigureAwait(false), _schema, _partitions, plan.Now, _properties, checkNotNull: false))
                    plan.Adds.Add(Compaction.Rearranged(add));
                foreach (AddAction file in bin) plan.Remove(file, dataChange: false);
            }
            Transaction transaction = Compaction.Begin(files, table, bins.SelectMany(static b => b), JsonText.StringArray(rows is null ? [] : [condition]), zOrderBy);
            Compaction.AddTo(transaction, plan, chosen.Count);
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
        using RowsByFile none = [];
        foreach (int file in numbers) none.Add(file, RoaringBitmap64.Empty());
        DeltaScan part = scan.Part(none, others: true);
        long mostRows = 0;
        SortOrder? order = null;
        if (zOrderBy.Length > 0)
        {
            long rows = 0;
            foreach (int file in numbers) rows += await scan.LiveRowsAsync(file, async, cancellationToken).ConfigureAwait(false);
            if (rows == 0) return [];
            mostRows = Compaction.RowsPerFile(bin, rows, target);
            order = await AlongCurveAsync(part, zOrderBy, rows, async, cancellationToken).ConfigureAwait(false);
        }
        using DeltaFiles written = new(files, _schema, _partitions, _properties, isChangeData: false, mostRows);
        try
        {
            await CopyAsync(part, written, null, isChecked: false, compile, async, cancellationToken, order).ConfigureAwait(false);
            return await written.FinishAsync(async).ConfigureAwait(false);
        }
        catch
        {
            await written.GiveUpAsync(async).ConfigureAwait(false);
            throw;
        }
    }

    // The order of rows along a Z-order curve over some columns: each value counts by which of the ranges it is in that a sample of the rows cuts its column into.
    private async ValueTask<SortOrder> AlongCurveAsync(DeltaScan part, string[] columns, long rows, bool async, CancellationToken cancellationToken)
    {
        RangeBoundaries[] ranges;
        using (RecordBatch sample = await SampleAsync(SourceOf(part), columns, Math.Max(1, rows / Compaction.SampleRows), async, cancellationToken).ConfigureAwait(false))
            ranges = [.. sample.Arrays.Select(static c => RangeBoundaries.FromSample(c, Compaction.RangeIds))];
        int width = SpaceFillingCurve.ZOrderWidth(ranges.Length, ClusteringKeys.BitsFor(ranges.Max(static r => r.RangeCount)));
        Func<IReadOnlyList<IArrowArray>, IArrowArray> keys = values => ClusteringKeys.ZOrderKeys(values, ranges);
        return new(ScalarExpr.NewUdf("zorder", ListModule.OfSeq(columns.Select(ScalarExpr.NewColumn)), LogicalType.NewArrow(new Apache.Arrow.Types.FixedSizeBinaryType(width)),
            UdfInvoker.NewMultiBatch(keys, typeof(byte[]))), descending: false, nullsLast: false);
    }

    // The values some columns have in every so many-th row.
    private static async ValueTask<RecordBatch> SampleAsync(DeltaBatchSource source, string[] columns, long step, bool async, CancellationToken cancellationToken)
    {
        string[] names = [.. source.Schema.Fields.Select(static f => f.Name)];
        List<RecordBatch> taken = [];
        try
        {
            using IBatchStream stream = ((IBatchSource)source).Open(new SourceRead([.. columns.Select(c => names.IndexOf(c))], Threads: Environment.ProcessorCount));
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
