using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.Spilling;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Grouping;

namespace Kaminari.Inazuma.Execution;

// Groups with more distinct values than there is memory for: the rows are written once more, by the values, and some of these counted at a time.
internal sealed unsafe partial class AggregateTable
{
    /// <summary>
    /// The groups that <paramref name="parts"/> have from <c>First</c> to before <c>End</c>, and those of the rows of <paramref name="batches"/>, whose distinct values have no room: these are counted by shares of
    /// the values, one after another, and not kept.
    /// </summary>
    /// <param name="sink">What the groups are made of.</param>
    /// <param name="parts">The parts in memory, which stay the caller's; their values are put in another order.</param>
    /// <param name="runs">The file of the rows.</param>
    /// <param name="batches">The rows, some of some batches.</param>
    /// <param name="memory">Says how much is worked on at a time.</param>
    /// <param name="more">How many times the memory of its rows a table of a share takes.</param>
    /// <param name="threads">The threads at work.</param>
    public static AggregateTable ByValues(AggregateSink sink, IReadOnlyList<(AggregateTable Table, int First, int End)> parts, PartitionedRuns runs, (SpilledBatch Batch, int Start, int Length)[] batches, QueryMemory memory, double more, int threads)
    {
        AggregateTable main = new(sink) { _part = TablePart.Others };
        try
        {
            foreach (var (part, first, end) in parts) main.Merge(part, first, end);
            var own = new AggregateTable?[Math.Min(threads, batches.Length)];
            int next = -1;
            try
            {
                WorkGroup.For(0, own.Length, threads, t =>
                {
                    AggregateTable some = own[t] = new(sink) { _part = TablePart.Others };
                    using BlockScratch scratch = new();
                    using ArrowBlocks blocks = new();
                    for (int b = Interlocked.Increment(ref next); b < batches.Length; b = Interlocked.Increment(ref next))
                    {
                        using RecordBatch rows = runs.Read(batches[b].Batch);
                        blocks.Open(rows, views: true);
                        PartitionedRows.AppendWritten(sink, blocks, batches[b].Start, batches[b].Length, some, scratch);
                        blocks.Close();
                    }
                });
                foreach (AggregateTable? some in own) main.Merge(some!);
            }
            finally
            {
                foreach (AggregateTable? some in own) some?.Dispose();
            }
            for (int d = 0; d < main._distincts.Count; d++) CountByValues(main, d, parts, runs, batches, memory, more, threads);
            return main;
        }
        catch
        {
            main.Dispose();
            throw;
        }
    }

    // Counts the values of one input.
    private static void CountByValues(AggregateTable main, int number, IReadOnlyList<(AggregateTable Table, int First, int End)> parts, PartitionedRuns runs, (SpilledBatch Batch, int Start, int Length)[] batches,
        QueryMemory memory, double more, int threads)
    {
        AggregateSink sink = main._sink;
        AggregateSink one = new(sink.Keys, [.. sink.Aggregates.Where((a, i) => a.Distinct && sink.Reads(i) && main._states[i] == number).Take(1)], inOrder: false) { Packing = sink.Packing };
        int input = main._distincts[number].Input;
        int[] at = [.. one.Inputs.Select(r => sink.Inputs.IndexOf(r))];
        Schema schema = new([.. at.Select(runs.Schema.GetFieldByIndex)], null);
        IArrowType[] types = [one.Aggregates[0].InputType];
        using PartitionedRuns byValue = new(schema, memory);
        long lot = memory.Lot(more);
        for (int first = 0, end; first < batches.Length; first = end)
        {
            long bytes = 0;
            for (end = first; end < batches.Length && (end == first || bytes + batches[end].Batch.Bytes <= lot); end++) bytes += batches[end].Batch.Bytes;
            var pieces = new PartitionedBatch?[end - first];
            int from = first;
            try
            {
                WorkGroup.For(0, pieces.Length, threads, p =>
                {
                    var (batch, start, length) = batches[from + p];
                    using RecordBatch rows = runs.Read(batch), some = ArrowBatches.SliceShared(schema, [.. at.Select(rows.Column)], start, length);
                    pieces[p] = new(some, [System.Array.IndexOf(at, input)], types);
                });
                byValue.Write([.. pieces.OfType<PartitionedBatch>()], threads);
            }
            finally
            {
                foreach (PartitionedBatch? piece in pieces) piece?.Dispose();
            }
        }
        // As many shares as make each a thread's part of the memory: a power of two, of which the partitions are a multiple.
        long all = byValue.Bytes.ToArray().Sum() + parts.Sum(p => (long)p.Table._distincts[number].PairsOf(p.First, p.End) * IPartialGathering.BytesOfARow / 2);
        int shares = (int)Math.Min(KeyGroups.Partitions, System.Numerics.BitOperations.RoundUpToPowerOf2((uint)Math.Clamp(all / memory.Lot(more, threads) + 1, 1, KeyGroups.Partitions))), width = KeyGroups.Partitions / shares;
        WorkGroup.For(0, parts.Count, threads, p => parts[p].Table._distincts[number].ShareOut(parts[p].First, parts[p].End, shares));
        Lock counting = new();
        WorkGroup.For(0, shares, threads, share =>
        {
            using AggregateTable table = new(one) { _part = TablePart.Distincts };
            Distincts values = table._distincts[0];
            using NativeArray<int> map = new();
            values.Share = share;
            foreach (var (part, first, end) in parts)
            {
                if (first == end) continue;
                map.Reserve(end - first);
                Span<int> groups = map.AsSpan(0, end - first);
                if (table._groups is null) groups.Clear();
                else
                {
                    table._groups.Merge(part._groups!, first, groups);
                    table.Grow(table._groups.Count);
                }
                values.Merge(part._distincts[number], groups, first);
            }
            values.Share = null;
            using BlockScratch scratch = new();
            using ArrowBlocks blocks = new();
            foreach (var (batch, start, length) in byValue.Of(share * width, (share + 1) * width))
            {
                using RecordBatch rows = byValue.Read(batch);
                blocks.Open(rows, views: true);
                PartitionedRows.AppendWritten(one, blocks, start, length, table, scratch);
                blocks.Close();
            }
            if (table._count == 0) return;
            map.Reserve(table._count);
            Span<int> own = map.AsSpan(0, table._count);
            lock (counting)
            {
                if (main._groups is null) own.Clear();
                else main._groups.Merge(table._groups!, 0, own);
                main._distincts[number].AddCounts(values, own);
            }
        });
    }
}
