using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Spilling;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Grouping;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// A grouping of more groups than there is memory for: tables made while there was room, and rows not grouped, in a file in the order of the partitions of their keys. The groups of some partitions at a
/// time are made of what both have of them.
/// </summary>
/// <param name="sink">What the groups are made of.</param>
/// <param name="runs">The rows in the file, its own.</param>
/// <param name="parts">What is in memory, partitioned all, its own.</param>
/// <param name="memory">Says how much is worked on at a time.</param>
/// <param name="threads">The threads at work at once.</param>
/// <param name="times">How many times what a table of the groups takes is made of them at once: with coarser levels.</param>
internal sealed class GroupedSpill(AggregateSink sink, PartitionedRuns runs, IReadOnlyList<IPartialGathering> parts, QueryMemory memory, int threads, double times = 1) : SpilledGroups
{
    /// <summary>How many times the memory of rows a table of them takes, at most about, with the rows as they are read.</summary>
    private const double More = 3;

    private readonly List<(int Low, int High, long Bytes)> _ranges = runs.Ranges(memory.Lot(More * times, threads), parts.Sum(static p => p.Held) * IPartialGathering.BytesOfARow / KeyGroups.Partitions);

    public override long Count { get; } = runs.Rows + parts.Sum(static p => p is AggregateTable table ? table.Groups : p.Rows * (long)PartitionedRows.RowsPerGroup);

    private const int PartsAtOnce = 4;

    /// <summary>
    /// The groups by some of the keys alone, <paramref name="by"/> (<paramref name="level"/> is what they are made of): the rows written once more, by the partitions of those, and beside them the tables, merged
    /// each by itself. This one stays as it is.
    /// </summary>
    public GroupedSpill ByFewer(AggregateSink level, int[] by, StopFlag stop)
    {
        IArrowType[] types = [.. level.Keys.Select(static k => k.Type)];
        int[] keysAt = [.. level.Keys.Select(k => level.Inputs.IndexOf(k.Register))];
        List<IPartialGathering> own = [];
        List<PartitionedBatch> pieces = [];
        PartitionedRuns fewer = new(runs.Schema, memory);
        try
        {
            // Some parts at a time, each thread's into a table: what groups they have in common is held once from then on.
            for (int first = 0; first < parts.Count; first += PartsAtOnce * threads)
            {
                int from = first, count = Math.Min(PartsAtOnce * threads, parts.Count - first);
                var tables = new AggregateTable?[Math.Min(threads, count)];
                try
                {
                    WorkGroup.For(0, tables.Length, threads, t =>
                    {
                        AggregateTable table = tables[t] = new(level);
                        for (int p = from + t; p < from + count && !stop.IsSet; p += tables.Length)
                        {
                            if (parts[p] is AggregateTable finer) table.MergeFiner(finer, by, 0, finer.Groups);
                            else table.TakePart(parts[p], 0, KeyGroups.Partitions); // (rows not grouped yet, in the columns of either sink)
                        }
                        table.Partition();
                    });
                }
                finally
                {
                    own.AddRange(tables.OfType<AggregateTable>());
                }
                if (own.Count > 1) own = [.. AggregateTable.Merged(level, own, threads, stop, partitioned: true) ?? throw new OperationCanceledException()];
            }
            (SpilledBatch Batch, int, int)[] batches = [.. runs.Of(0, KeyGroups.Partitions)];
            long lot = memory.Lot(More);
            for (int first = 0, end; first < batches.Length; first = end)
            {
                if (stop.IsSet) throw new OperationCanceledException();
                long bytes = 0;
                for (end = first; end < batches.Length && (end == first || bytes + batches[end].Batch.Bytes <= lot); end++) bytes += batches[end].Batch.Bytes;
                var some = new PartitionedBatch?[end - first];
                int from = first;
                try
                {
                    WorkGroup.For(0, some.Length, threads, b =>
                    {
                        using RecordBatch rows = runs.Read(batches[from + b].Batch);
                        some[b] = new(rows, keysAt, types);
                    });
                    fewer.Write([.. some.OfType<PartitionedBatch>()], threads);
                }
                finally
                {
                    foreach (PartitionedBatch? piece in some) piece?.Dispose();
                }
            }
            return new(level, fewer, own, memory, threads);
        }
        catch
        {
            foreach (IPartialGathering table in own) table.Dispose();
            fewer.Dispose();
            throw;
        }
    }

    /// <summary>The ranges of partitions its groups are made in.</summary>
    public int Ranges => _ranges.Count;

    /// <summary>The ranges at work or waiting to be read: fewer where one is larger than a thread's part.</summary>
    public int Window => (int)Math.Clamp(memory.Lot(More * times) / Math.Max(1, _ranges.Max(static r => r.Bytes)), 1, threads);

    public override IStageEntry Start(EngineOptions options) => new Reading(this);

    protected override IRowBlocks InOrder(EngineOptions options, StopFlag stop)
    {
        int columns = sink.Keys.Length + sink.Aggregates.Length;
        KeptColumn[] all = [.. sink.Keys.Select(static (k, c) => new KeptColumn(c, ValueTypes.AsViews(k.Type))), .. sink.Aggregates.Select((a, i) => new KeptColumn(sink.Keys.Length + i, ValueTypes.AsViews(a.Type)))];
        // A place: the number of a run of rows, then that of the row in it.
        SortSink sort = new(all, [(new(columns, Int64Type.Default), default), (new(columns + 1, Int64Type.Default), default)], read: sink.ReadColumns);
        Schema schema = KeptColumns.SchemaOf(sort.Kept);
        return Sorted(sort, Ranges, Placed, null, Window, options, stop);

        IEnumerable<RecordBatch> Placed(int range)
        {
            using AggregateTable table = Made(range);
            return table.Groups == 0 ? [] : [table.Placed(schema, sort.Inputs)];
        }
    }

    /// <summary>The groups of a range of partitions; from any thread.</summary>
    public AggregateTable Made(int range)
    {
        using var limited = NativeMemoryLedger.Limit(memory.End);
        var (low, high, bytes) = _ranges[range];
        (SpilledBatch Batch, int Start, int Length)[] batches = [.. runs.Of(low, high)];
        AggregateTable table = new(sink);
        try
        {
            bool isLarge = threads > 1 && bytes >= LargerBy * memory.Lot(More * times, threads);
            if (isLarge && times == 1 && AggregateTable.Shares(sink)) // (no coarser groups are made of these)
            {
                // (A table of all their values takes many times what the rows do in the file: without room for it they are counted by shares.)
                if (bytes > 16 * memory.Lot(More * 32) || bytes * More * 2 > memory.Room / 2)
                {
                    PartitionedRows[] held = [.. parts.OfType<PartitionedRows>()];
                    var ofRows = new AggregateTable?[held.Length];
                    try
                    {
                        WorkGroup.For(0, held.Length, threads, p => held[p].AppendTo(ofRows[p] = new(sink), low, high));
                        table.Dispose();
                        return table = AggregateTable.ByValues(sink, [.. parts.OfType<AggregateTable>().Select(t => t.Range(low, high)), .. ofRows.Select(static t => (t!, 0, t!.Groups))], runs, batches, memory, More, threads);
                    }
                    finally
                    {
                        foreach (AggregateTable? some in ofRows) some?.Dispose();
                    }
                }
                // A table for each part held, and for so many batches of the file.
                int pieces = parts.Count + (batches.Length + BatchesAtOnce - 1) / BatchesAtOnce;
                var tables = new AggregateTable?[pieces];
                try
                {
                    WorkGroup.For(0, pieces, threads, p =>
                    {
                        AggregateTable some = tables[p] = new(sink);
                        if (p < parts.Count) some.TakePart(parts[p], low, high);
                        else Append(batches.AsSpan(((p - parts.Count) * BatchesAtOnce)..Math.Min(batches.Length, (p - parts.Count + 1) * BatchesAtOnce)), some);
                    });
                    List<AggregateTable> shared = [.. AggregateTable.Shared(sink, [.. tables.Select(static t => (t!, 0, t!.Groups))], threads)];
                    table.Dispose();
                    table = shared[0];
                    shared.RemoveAt(0);
                    table.TakeCounts(shared);
                    return table;
                }
                finally
                {
                    foreach (AggregateTable? some in tables) some?.Dispose();
                }
            }
            foreach (IPartialGathering part in parts) table.TakePart(part, low, high);
            // More than a thread's part of the rows is of few groups, as a rule, or of one: several threads put them together then, each apart.
            if (!isLarge) Append(batches, table);
            else
            {
                int next = -1;
                var own = new AggregateTable?[Math.Min(threads, batches.Length)];
                try
                {
                    WorkGroup.For(0, own.Length, threads, t =>
                    {
                        AggregateTable some = own[t] = new(sink);
                        for (int b = Interlocked.Increment(ref next); b < batches.Length; b = Interlocked.Increment(ref next)) Append([batches[b]], some);
                    });
                    foreach (AggregateTable? some in own)
                    {
                        table.Merge(some!);
                        some!.Dispose();
                    }
                }
                finally
                {
                    foreach (AggregateTable? some in own) some?.Dispose();
                }
            }
            return table;
        }
        catch
        {
            table.Dispose();
            throw;
        }
    }

    // The rows of some batches, or parts of them, into a table.
    private void Append(ReadOnlySpan<(SpilledBatch Batch, int Start, int Length)> batches, AggregateTable table)
    {
        using BlockScratch scratch = new();
        using ArrowBlocks blocks = new();
        foreach (var (batch, start, length) in batches)
        {
            using RecordBatch rows = runs.Read(batch);
            blocks.Open(rows, views: true);
            PartitionedRows.AppendWritten(sink, blocks, start, length, table, scratch);
            blocks.Close();
        }
    }

    /// <summary>How many times a thread's part of the rows a range has at least that several threads work on.</summary>
    private const int LargerBy = 4;

    /// <summary>The batches of the file that become a table where the distinct values of a range are shared out.</summary>
    private const int BatchesAtOnce = 8;

    private SharedRows? Lot(int range)
    {
        AggregateTable table = Made(range);
        try
        {
            if (table.Groups == 0)
            {
                table.Dispose();
                return null;
            }
            table.Settle(threads: 1);
            return new(table, table.Groups);
        }
        catch
        {
            table.Dispose();
            throw;
        }
    }

    public override void Dispose()
    {
        foreach (IPartialGathering part in parts) part.Dispose();
        runs.Dispose();
    }

    private sealed class Reading(GroupedSpill rows) : IStageEntry
    {
        private readonly OrderedQueue<SharedRows?> _ahead = new(rows.Window, rows.Threads, help: false, opened: false, dropped: static lot => lot?.Release());
        private int _next;

        public async ValueTask<SharedRows?> NextAsync(bool async, CancellationToken cancellationToken)
        {
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                while (_next < rows._ranges.Count && _ahead.HasRoom)
                {
                    int range = _next++;
                    _ahead.Fork(() => rows.Lot(range));
                }
                if (_ahead.Count == 0) return null;
                if (await _ahead.TakeAsync(async).ConfigureAwait(false) is { } lot) return lot;
            }
        }

        public void Dispose() => _ahead.Dispose();
    }

    private int Threads => threads;
}
