using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Grouping;
using Kaminari.Sazanami.Ordering;
using static Kaminari.Inazuma.Execution.GroupingSetsSink;

namespace Kaminari.Inazuma.Execution;

/// <summary>A sink that groups its rows, in one way or in several side by side, and can go on without room for more groups: rows are then set aside as they are, written, and grouped some partitions at a time.</summary>
internal interface IGroupingSink
{
    /// <summary>What each of the ways makes of the rows.</summary>
    AggregateSink[] Ways { get; }

    /// <summary>How many times what a table of a way's groups takes is made of them at once.</summary>
    double Times => 1;

    /// <summary>A gathering that groups nothing.</summary>
    IPartialGathering RowsAlone();

    /// <summary>A gathering that has a way's groups alone, <paramref name="table"/>, which is its own from now on.</summary>
    IPartialGathering Alone(int way, AggregateTable table);

    /// <summary>What <paramref name="part"/>, a gathering of the sink, has of a way; null: nothing.</summary>
    IPartialGathering? Of(IPartialGathering part, int way);

    /// <summary>Takes from <paramref name="part"/> what it has of a way, the caller's from now on. Whether anything is left.</summary>
    bool Take(IPartialGathering part, int way);

    /// <summary>All groups, of what each way has in a file and in memory: the result's from now on.</summary>
    SpilledGroups Spilled(PartitionedRuns[] runs, IReadOnlyList<IPartialGathering> parts, QueryMemory memory, int threads);
}

/// <summary>Groups made of rows in a file as they are read.</summary>
internal abstract class SpilledGroups : SpilledRows
{
    /// <summary>What the stage gives of them, which are the result's from now on: they themselves, or the same <paramref name="inOrder"/>.</summary>
    public virtual IRowBlocks Given(bool inOrder, EngineOptions options, StopFlag stop)
    {
        if (!inOrder) return this;
        using (this) return InOrder(options, stop);
    }

    /// <summary>The same in the order of their first rows: sorted by the places of those, which takes a file of its own where they have no room either.</summary>
    protected abstract IRowBlocks InOrder(EngineOptions options, StopFlag stop);

    /// <summary>What <paramref name="make"/> makes of each range, sorted: made by several threads, <paramref name="window"/> of them at once at most.</summary>
    protected static IRowBlocks Sorted(SortSink sort, int ranges, Func<int, IEnumerable<RecordBatch>> make, Func<IEnumerable<RecordBatch>>? last, int window, EngineOptions options, StopFlag stop)
    {
        using IGathering sorted = sort.Start(options);
        using OrderedQueue<List<RecordBatch>> ahead = new(window, options.Workers, help: true, opened: true, dropped: static rows => rows.ForEach(static r => r.Dispose()));
        for (int next = 0; next < ranges || ahead.Count > 0;)
        {
            if (stop.IsSet) throw new OperationCanceledException();
            if (next < ranges && ahead.HasRoom)
            {
                int range = next++;
                ahead.Fork(() => [.. make(range)]);
            }
            else foreach (RecordBatch rows in DualMode.Sync(ahead.TakeAsync(async: false))) ((IOrderedSink)sorted).Append(rows);
        }
        foreach (RecordBatch rows in last?.Invoke() ?? []) ((IOrderedSink)sorted).Append(rows);
        return sorted.Finish(options.Workers, stop)!;
    }
}

/// <summary>
/// The levels of a grouping by several sets of keys whose groups have no room: those of a grouping that <see cref="GroupedSpill"/> makes some partitions at a time, and of each the coarser ones. Levels whose
/// keys tell the partitions have no group in two of them: they are given as they are made. The groups of the others are put together until all rows were read: they are few, as a rule (<see cref="KeyLead"/>);
/// where they are not, the rows are written once more by the keys of theirs.
/// </summary>
/// <param name="sink">What the groups are made of.</param>
/// <param name="ways">The groups of each of its groupings, its own.</param>
/// <param name="memory">Says how many groups are few.</param>
internal sealed class LevelsSpill(GroupingSetsSink sink, GroupedSpill[] ways, QueryMemory memory) : SpilledGroups
{
    /// <summary>A level to make: its keys, those among the ones of its grouping, what it is made of, and whether it is told by the partitions.</summary>
    private sealed record Wanted(int[] Keys, UInt128 Mask, AggregateSink Sink, bool InPartitions);

    /// <summary>Groups in a file by some keys, and the levels made of them, the finest first.</summary>
    private sealed record Way(GroupedSpill Groups, int[] Keys, Wanted[] Levels);

    // Each level goes with the first grouping that has all its keys.
    private readonly List<Way> _ways = WaysOf(sink, ways);

    private static List<Way> WaysOf(GroupingSetsSink sink, GroupedSpill[] ways)
    {
        HashSet<UInt128> known = [];
        return [.. sink.Groupings.Zip(ways, (grouping, groups) =>
        {
            var (keys, own) = grouping;
            UInt128 mask = MaskOf(keys), least = own.Lead?.Columns is { } lead ? MaskOf(lead.Select(k => keys[k])) : mask;
            return new Way(groups, keys, [.. sink.Levels.Select(static l => l.Keys).DistinctBy(MaskOf).Where(l => (MaskOf(l) & ~mask) == 0).OrderByDescending(static l => l.Length).Where(l => known.Add(MaskOf(l)))
                .Select(l => MaskOf(l) is var some && some == mask ? new Wanted(keys, some, own, true) : new(l, some, own.OfLevel([.. l.Select(k => keys.IndexOf(k))]), (some & least) == least))]);
        })];
    }

    public override IRowBlocks Given(bool inOrder, EngineOptions options, StopFlag stop)
    {
        try
        {
            foreach (Way way in _ways.ToArray())
            {
                if (way.Levels.All(static l => l.InPartitions || l.Keys.Length == 0)) continue;
                // Of a level the partitions do not tell, any of them may have all groups, or each has others: those of one say how many there may be.
                List<(Wanted Level, AggregateTable Table)> made = Made(way, 0);
                Wanted[] many = [.. made.Where(m => !m.Level.InPartitions && m.Level.Keys.Length > 0 && m.Table.Held * IPartialGathering.BytesOfARow * way.Groups.Ranges > memory.Lot(1)).Select(static m => m.Level)];
                foreach (var (_, table) in made) table.Dispose();
                foreach (Wanted level in many) _ways.Add(new(way.Groups.ByFewer(level.Sink, [.. level.Keys.Select(k => way.Keys.IndexOf(k))], stop), level.Keys, [level with { InPartitions = true }]));
                _ways[_ways.IndexOf(way)] = way with { Levels = [.. way.Levels.Except(many)] };
            }
            return base.Given(inOrder, options, stop);
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    public override long Count { get; } = ways.Sum(static w => w.Count) * sink.Levels.Length;

    public override IStageEntry Start(EngineOptions options) => new Reading(this, options.Workers);

    /// <summary>The levels of a range of partitions of a grouping, a table each: whole ones, and what there is here of the others.</summary>
    private static List<(Wanted Level, AggregateTable Table)> Made(Way way, int range)
    {
        List<(Wanted Level, AggregateTable Table)> made = [];
        AggregateTable? finest = way.Groups.Made(range);
        try
        {
            foreach (Wanted level in way.Levels)
            {
                if (level.Mask == MaskOf(way.Keys))
                {
                    made.Add((level, finest!));
                    finest = null;
                    continue;
                }
                // Of the one with the fewest groups among those that have its keys. (The finest is a level itself: a grouping is one of a level's keys.)
                var (keys, finer) = made.Where(m => (m.Level.Mask & level.Mask) == level.Mask).Select(static m => (m.Level.Keys, m.Table)).MinBy(static m => m.Table.Groups);
                AggregateTable table = new(level.Sink);
                made.Add((level, table));
                table.MergeFiner(finer, [.. level.Keys.Select(k => keys.IndexOf(k))], 0, finer.Groups);
            }
            return made;
        }
        catch
        {
            finest?.Dispose();
            foreach (var (_, table) in made) table.Dispose();
            throw;
        }
    }

    /// <summary>The groups so far of the levels that every range has some of.</summary>
    private sealed class Whole : IDisposable
    {
        private readonly Dictionary<UInt128, (Wanted Level, AggregateTable Table)> _tables = [];
        private readonly Lock _lock = new();

        /// <summary>Takes in those of <paramref name="made"/> that go here, from any thread; the others are given back.</summary>
        public List<(Wanted Level, AggregateTable Table)> Take(List<(Wanted Level, AggregateTable Table)> made)
        {
            List<(Wanted, AggregateTable)> left = [];
            foreach (var (level, table) in made)
            {
                if (level.InPartitions) left.Add((level, table));
                else
                {
                    using (table)
                    lock (_lock)
                    {
                        if (!_tables.TryGetValue(level.Mask, out var known)) _tables.Add(level.Mask, known = (level, new(level.Sink)));
                        known.Table.Merge(table);
                    }
                }
            }
            return left;
        }

        /// <summary>All of them, the caller's from now on.</summary>
        public List<(Wanted Level, AggregateTable Table)> Take()
        {
            List<(Wanted, AggregateTable)> all = [.. _tables.Values];
            _tables.Clear();
            return all;
        }

        public void Dispose()
        {
            foreach (var (_, table) in _tables.Values) table.Dispose();
        }
    }

    // The ranges of all ways, one behind another.
    private (Way Way, int Range)[] Ranges => field ??= [.. _ways.SelectMany(static w => Enumerable.Range(0, w.Groups.Ranges).Select(r => (w, r)))];

    private const int Step = 2048;

    private int Window => _ways.Min(static w => w.Groups.Window);

    private SharedRows? Lot(List<(Wanted Level, AggregateTable Table)> made, int threads)
    {
        try
        {
            foreach (var (_, table) in made) table.Settle(threads);
            LevelRows rows = new(sink, made.ToDictionary(static m => m.Level.Mask, static m => (AggregateTable[])[m.Table]));
            if (rows.Rows > 0) return new(rows, rows.Rows);
            rows.Dispose();
            return null;
        }
        catch
        {
            foreach (var (_, table) in made) table.Dispose();
            throw;
        }
    }

    protected override IRowBlocks InOrder(EngineOptions options, StopFlag stop)
    {
        // A group goes by the number of its level, then by its first row's place: the number of a run of rows, and that of the row in it.
        KeptColumn[] all = [.. sink.Columns.Select(static (type, c) => new KeptColumn(c, ValueTypes.AsViews(type)))];
        SortSink sort = new(all, [.. Enumerable.Range(all.Length, 3).Select(static c => (new KeptColumn(c, Int64Type.Default), default(SortKey)))], read: sink.ReadColumns);
        Schema schema = KeptColumns.SchemaOf(sort.Kept);
        using Whole whole = new();
        return Sorted(sort, Ranges.Length, range => Placed(whole.Take(Made(Ranges[range].Way, Ranges[range].Range))), () => Placed(whole.Take()), Window, options, stop);

        List<RecordBatch> Placed(List<(Wanted Level, AggregateTable Table)> made)
        {
            Dictionary<AggregateTable, GroupPlaces> places = [];
            LevelRows? rows = null;
            using BlockAppender appender = new(schema);
            using BlockScratch scratch = new();
            try
            {
                foreach (var (_, table) in made) places.Add(table, table.TakePlaces());
                rows = new(sink, made.ToDictionary(static m => m.Level.Mask, static m => (AggregateTable[])[m.Table]));
                foreach (var (table, level, first) in rows.Pieces)
                {
                    for (int start = 0; start < table.Groups; start += Step)
                    {
                        scratch.Reset();
                        int length = Math.Min(Step, table.Groups - start);
                        Span<ColumnBlock> blocks = scratch.Rent<ColumnBlock>(sort.Inputs.Length);
                        for (int c = 0; c < blocks.Length; c++)
                        {
                            blocks[c] = (sort.Inputs[c] - all.Length) switch
                            {
                                < 0 => rows.Block(sort.Inputs[c], first + start, length, scratch),
                                0 => Number(level, length, scratch),
                                1 => places[table].Runs(start, length),
                                _ => places[table].Rows(start, length),
                            };
                        }
                        appender.Append(blocks, length, scratch, share: false);
                    }
                }
                return appender.Rows == 0 ? [] : [appender.Take()];
            }
            finally
            {
                foreach (GroupPlaces of in places.Values) of.Dispose();
                rows?.Dispose();
                foreach (var (_, table) in made) table.Dispose();
            }
        }

        static unsafe ColumnBlock Number(int level, int length, BlockScratch scratch)
        {
            long* numbers = scratch.RentPointer<long>(length);
            new Span<long>(numbers, length).Fill(level);
            return ColumnBlock.Flat(StorageType.Int64, numbers, null, length);
        }

    }

    public override void Dispose()
    {
        foreach (Way way in _ways) way.Groups.Dispose();
    }

    private sealed class Reading(LevelsSpill rows, int threads) : IStageEntry
    {
        private readonly OrderedQueue<SharedRows?> _ahead = new(rows.Window, threads, help: false, opened: false, dropped: static lot => lot?.Release());
        private readonly Whole _whole = new();
        private int _next;
        private bool _ended;

        public async ValueTask<SharedRows?> NextAsync(bool async, CancellationToken cancellationToken)
        {
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                while (_next < rows.Ranges.Length && _ahead.HasRoom)
                {
                    var (way, range) = rows.Ranges[_next++];
                    _ahead.Fork(() => rows.Lot(_whole.Take(Made(way, range)), threads: 1));
                }
                if (_ahead.Count == 0)
                {
                    if (_ended) return null;
                    _ended = true;
                    return rows.Lot(_whole.Take(), threads);
                }
                if (await _ahead.TakeAsync(async).ConfigureAwait(false) is { } lot) return lot;
            }
        }

        public void Dispose()
        {
            _ahead.Dispose();
            _whole.Dispose();
        }
    }
}
