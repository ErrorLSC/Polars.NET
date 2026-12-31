using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Spilling;
using Kaminari.Sazanami.Blocks;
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
internal sealed class GroupedSpill(AggregateSink sink, PartitionedRuns runs, IReadOnlyList<IPartialGathering> parts, QueryMemory memory, int threads) : SpilledRows
{
    /// <summary>How many times the memory of rows a table of them takes, at most about, with the rows as they are read.</summary>
    private const double More = 3;

    private readonly List<(int Low, int High, long Bytes)> _ranges = runs.Ranges(memory.Lot(More, threads), parts.Sum(static p => p.Held) * IPartialGathering.BytesOfARow / KeyGroups.Partitions);

    public override long Count { get; } = runs.Rows + parts.Sum(static p => p is AggregateTable table ? table.Groups : p.Rows * (long)PartitionedRows.RowsPerGroup);

    // The ranges at work or waiting to be read: fewer where one is larger than a thread's part.
    private int Window => (int)Math.Clamp(memory.Lot(More) / Math.Max(1, _ranges.Max(static r => r.Bytes)), 1, threads);

    public override IStageEntry Start(EngineOptions options) => new Reading(this);

    /// <summary>The groups in the order their first rows came: sorted by the places of those, which takes a file of its own where they have no room either.</summary>
    public IRowBlocks InOrder(EngineOptions options, StopFlag stop)
    {
        int columns = sink.Keys.Length + sink.Aggregates.Length;
        KeptColumn[] all = [.. sink.Keys.Select(static (k, c) => new KeptColumn(c, ValueTypes.AsViews(k.Type))), .. sink.Aggregates.Select((a, i) => new KeptColumn(sink.Keys.Length + i, ValueTypes.AsViews(a.Type)))];
        // A place: the number of a run of rows, then that of the row in it.
        SortSink sort = new(all, [(new(columns, Int64Type.Default), default), (new(columns + 1, Int64Type.Default), default)], read: sink.ReadColumns);
        Schema schema = KeptColumns.SchemaOf(sort.Kept);
        using IGathering sorted = sort.Start(options);
        using OrderedQueue<RecordBatch?> ahead = new(Window, threads, help: true, opened: true, dropped: static rows => rows?.Dispose());
        for (int next = 0; next < _ranges.Count || ahead.Count > 0;)
        {
            if (stop.IsSet) throw new OperationCanceledException();
            if (next < _ranges.Count && ahead.HasRoom)
            {
                int range = next++;
                ahead.Fork(() => Placed(range));
            }
            else if (DualMode.Sync(ahead.TakeAsync(async: false)) is { } rows) ((IOrderedSink)sorted).Append(rows);
        }
        return sorted.Finish(threads, stop)!;

        RecordBatch? Placed(int range)
        {
            using AggregateTable table = Made(range);
            return table.Groups == 0 ? null : table.Placed(schema, sort.Inputs);
        }
    }

    // The groups of a range of partitions; from any thread.
    private AggregateTable Made(int range)
    {
        var (low, high, _) = _ranges[range];
        AggregateTable table = new(sink);
        try
        {
            foreach (IPartialGathering part in parts) table.TakePart(part, low, high);
            using BlockScratch scratch = new();
            using ArrowBlocks blocks = new();
            foreach (var (batch, start, length) in runs.Of(low, high))
            {
                using RecordBatch rows = runs.Read(batch);
                blocks.Open(rows, views: true);
                PartitionedRows.AppendWritten(sink, blocks, start, length, table, scratch);
                blocks.Close();
            }
            return table;
        }
        catch
        {
            table.Dispose();
            throw;
        }
    }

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
