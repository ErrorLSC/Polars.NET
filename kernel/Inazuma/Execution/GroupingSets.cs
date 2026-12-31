using System.Collections.Concurrent;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Grouping;
using static Kaminari.Inazuma.Execution.GroupingSetsSink;

namespace Kaminari.Inazuma.Execution;

/// <summary>A level of a grouping by several sets of keys: those it groups by, by number, and the values of the columns that are its own.</summary>
internal sealed record GroupingLevel(int[] Keys, Literal[] Values);

/// <summary>
/// The rows in groups by several sets of keys, <paramref name="levels"/>: the columns of the next stage are all the keys (null
/// for those a level does not group by), the aggregates, then the levels' own values; one level's groups come behind another's.
/// The rows are grouped by each set that is no part of another, and the levels between are made of those groups.
/// </summary>
internal sealed class GroupingSetsSink(GroupKey[] keys, Aggregate[] aggregates, bool inOrder, GroupingLevel[] levels, IReadOnlySet<int>? read = null, bool ofRun = false) : WaysSink
{
    /// <summary>The most keys there can be: a bit for each.</summary>
    public const int MostKeys = 128;

    /// <summary>The set of some keys.</summary>
    public static UInt128 MaskOf(IEnumerable<int> keys) => keys.Aggregate(UInt128.Zero, static (mask, k) => mask | UInt128.One << k);

    public int Keys => keys.Length;

    public int Aggregates => aggregates.Length;

    public GroupingLevel[] Levels => levels;

    /// <summary>The keys of each set the rows are grouped by, and the grouping.</summary>
    public (int[] Keys, AggregateSink Sink)[] Groupings { get; } =
    [
        .. levels.Select(static l => l.Keys).DistinctBy(MaskOf).Where(k => !levels.Any(l => MaskOf(l.Keys) is var other && other != MaskOf(k) && (other & MaskOf(k)) == MaskOf(k)))
            .Select(of => (of, new AggregateSink([.. of.Select(k => keys[k])], aggregates, inOrder, read?.Where(c => c >= keys.Length).Select(c => c - keys.Length + of.Length).ToHashSet()) { Lead = ofRun ? new() : null })),
    ];

    public override StageSink Pruned(IReadOnlySet<int> read) => new GroupingSetsSink(keys, aggregates, inOrder, levels, read);

    public override StageSink ForRun() => new GroupingSetsSink(keys, aggregates, inOrder, levels, read, ofRun: true);

    /// <summary>The rows a block has at least for the lead of the keys to be told by it.</summary>
    private const int LeadRows = 256;

    /// <summary>
    /// Chooses by the first rows, where no one did yet, the keys that tell the partitions of each grouping: those of the coarsest level whose groups are many and none of them
    /// large. That level, and all between it and the grouping, are then made in each partition by itself (<see cref="GroupingLevels"/>). <paramref name="columns"/> are the grouping's inputs.
    /// </summary>
    protected override void Lead(int grouping, ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch)
    {
        var (of, sink) = Groupings[grouping];
        if (sink.Lead is not { IsDecided: false } lead) return;
        ColumnBlock[] own = [.. columns];
        lead.Decide(() =>
        {
            if (length < LeadRows) return null;
            UInt128 all = MaskOf(of);
            foreach (int[] level in levels.Select(static l => l.Keys).Where(k => k.Length > 0 && k.Length < of.Length && (MaskOf(k) & ~all) == 0).DistinctBy(MaskOf).OrderBy(static k => k.Length))
            {
                int[] at = [.. level.Select(k => of.IndexOf(k))];
                using KeyGroups groups = new(at.Length);
                Span<int> group = scratch.Rent<int>(length), rows = scratch.Rent<int>(length);
                groups.Assign([.. at.Select(k => own[sink.Inputs.IndexOf(sink.Keys[k].Register)])], [.. at.Select(k => sink.Keys[k].Type)], group, scratch);
                if (groups.Count < length / 8) continue; // (a table in the order of a key that a few rows have shows a fraction of its rows as groups)
                rows.Clear();
                int most = 0;
                foreach (int g in group) most = Math.Max(most, ++rows[g]);
                if (most <= length / 32) return at;
            }
            return null;
        });
    }

    /// <summary>The types of its columns: the keys', the aggregates', and those of the levels' own.</summary>
    public IArrowType[] Columns => [.. keys.Select(static k => k.Type), .. aggregates.Select(static a => a.Type), .. levels[0].Values.Select(static v => v.Type)];

    /// <summary>The columns someone reads; null: all.</summary>
    public IReadOnlySet<int>? ReadColumns => read;

    public override AggregateSink[] Ways => field ??= [.. Groupings.Select(static g => g.Sink)];

    protected override IGathering Of(AggregateTable[][] tables) => new GroupingLevels(this, tables);

    protected override SpilledGroups Of(GroupedSpill[] ways, QueryMemory memory) => new LevelsSpill(this, ways, memory);

    // (The levels made of the groups of one, beside them: each may have as many.)
    public override double Times => Math.Max(1, (double)levels.Length / Groupings.Length);
}

/// <summary>
/// The levels of a grouping by several sets, made once all rows are in <paramref name="tables"/>, those of each of its groupings.
/// A level's groups are those of a finer level (the one with the fewest) put together: their states are merged, never what is
/// made of them, so that every aggregate can be, a mean and a distinct count too. The tables become the result's.
/// </summary>
internal sealed class GroupingLevels(GroupingSetsSink sink, AggregateTable[][] tables) : IGathering
{
    /// <summary>The groups by the keys of <paramref name="Mask"/>, in tables that have none in common.</summary>
    private sealed record Level(AggregateSink Sink, int[] Keys, UInt128 Mask, AggregateTable[] Tables)
    {
        public long Groups { get; } = Tables.Sum(static t => (long)t.Groups);
    }

    public IRowBlocks? Finish(int threads, StopFlag stop)
    {
        Dictionary<UInt128, AggregateTable[]> finished = [];
        List<Level> made = [.. sink.Groupings.Zip(tables, static (g, own) => new Level(g.Sink, g.Keys, MaskOf(g.Keys), own))];
        bool done = false;
        try
        {
            for (int g = 0; g < tables.Length; g++)
            {
                if (!InPartitions(g, made, threads, stop)) return null;
            }
            // Those of as many keys side by side: none is made from another.
            foreach (var alike in sink.Levels.Select(static l => l.Keys).DistinctBy(MaskOf).Where(k => !made.Exists(m => m.Mask == MaskOf(k))).GroupBy(static k => k.Length).OrderByDescending(static g => g.Key).ToList())
            {
                int[][] wanted = [.. alike];
                var levels = new Level?[wanted.Length];
                try
                {
                    WorkGroup.For(0, wanted.Length, threads, l =>
                    {
                        UInt128 mask = MaskOf(wanted[l]);
                        levels[l] = Made(made.Where(f => (f.Mask & mask) == mask).MinBy(static f => f.Groups)!, wanted[l], mask, threads, stop);
                    });
                }
                finally
                {
                    made.AddRange(levels.OfType<Level>());
                }
                if (stop.IsSet || levels.Contains(null)) return null;
            }
            foreach (Level level in made)
            {
                if (stop.IsSet) return null;
                AggregateTable[] groups = level.Tables;
                // In order they are one table; in any, they may stay where they are.
                if (level.Sink.InOrder && groups.Length > 1)
                {
                    groups = [AggregateTable.Concatenated(level.Sink, groups, threads)];
                    finished.Add(level.Mask, groups);
                    foreach (AggregateTable table in level.Tables) table.Dispose();
                }
                else finished.Add(level.Mask, groups);
                WorkGroup.For(0, groups.Length, threads, t => groups[t].Settle(threads));
            }
            LevelRows rows = new(sink, finished);
            done = true;
            return rows;
        }
        finally
        {
            // Those the rows came in are this one's until it is done.
            if (!done)
            {
                foreach (AggregateTable table in made.Skip(tables.Length).SelectMany(static l => l.Tables).Concat(finished.Values.SelectMany(static t => t))) table.Dispose();
            }
        }
    }

    // The levels of a grouping whose keys tell the partitions of its tables, others with them: no two tables have a group of theirs in common. Each table's are made of it, one after another,
    // by one thread, and no groups are merged again. False once no one wants them.
    private bool InPartitions(int grouping, List<Level> made, int threads, StopFlag stop)
    {
        Level finest = made[grouping];
        if (finest.Sink.Lead?.Columns is not { } lead || finest.Tables.Length < 2) return true;
        UInt128 least = MaskOf(lead.Select(k => finest.Keys[k]));
        int[][] wanted = [.. sink.Levels.Select(static l => l.Keys).DistinctBy(MaskOf).Where(k => MaskOf(k) is var mask && (mask & least) == least && (mask & ~finest.Mask) == 0 && !made.Exists(m => m.Mask == mask))
            .OrderByDescending(static k => k.Length)];
        AggregateSink[] sinks = [.. wanted.Select(keys => finest.Sink.OfLevel([.. keys.Select(k => finest.Keys.IndexOf(k))]))];
        var tables = new AggregateTable?[wanted.Length, finest.Tables.Length];
        try
        {
            WorkGroup.For(0, finest.Tables.Length, threads, t =>
            {
                List<(int[] Keys, UInt128 Mask, AggregateTable Table)> own = [(finest.Keys, finest.Mask, finest.Tables[t])];
                for (int l = 0; l < wanted.Length && !stop.IsSet; l++)
                {
                    UInt128 mask = MaskOf(wanted[l]);
                    var (keys, _, finer) = own.Where(f => (f.Mask & mask) == mask).MinBy(static f => f.Table.Groups);
                    AggregateTable table = tables[l, t] = new(sinks[l]);
                    table.MergeFiner(finer, [.. wanted[l].Select(k => keys.IndexOf(k))], 0, finer.Groups);
                    own.Add((wanted[l], mask, table));
                }
            });
        }
        finally
        {
            for (int l = 0; l < wanted.Length; l++)
                made.Add(new(sinks[l], wanted[l], MaskOf(wanted[l]), [.. Enumerable.Range(0, finest.Tables.Length).Select(t => tables[l, t]).OfType<AggregateTable>()]));
        }
        return !stop.IsSet;
    }

    // The groups of a finer level put together by some of its keys; null once no one wants them.
    private static Level? Made(Level finer, int[] keys, UInt128 mask, int threads, StopFlag stop)
    {
        int[] columns = [.. keys.Select(k => finer.Keys.IndexOf(k))];
        AggregateSink own = finer.Sink.OfLevel(columns);
        List<(AggregateTable Table, int First, int Count)> pieces = [];
        foreach (AggregateTable table in finer.Tables)
        {
            int most = table.Splits ? AtOnce : int.MaxValue;
            for (int first = 0; first < table.Groups; first += Math.Min(most, table.Groups - first)) pieces.Add((table, first, Math.Min(most, table.Groups - first)));
        }
        if (finer.Groups <= AggregateTable.GroupsAtOnce) threads = 1;
        ConcurrentBag<AggregateTable> parts = [], full = []; // the threads' last ones; and those put aside before, partitioned
        AggregateTable[]? whole = null;
        try
        {
            WorkGroup.For(0, pieces.Count, threads, () => new Lane(own), (p, lane) =>
            {
                if (stop.IsSet) return;
                var (table, first, count) = pieces[p];
                lane.Table.MergeFiner(table, columns, first, count);
                // Several threads' tables are merged by partitions, each before it outgrows the cache; to one thread that would be work done twice.
                if (threads == 1 || lane.Table.Groups <= AggregateTable.GroupsAtOnce) return;
                lane.Table.Partition();
                full.Add(lane.Table);
                lane.Table = new(own);
            }, lane => parts.Add(lane.Table));
            if (stop.IsSet) return null;
            if (parts.IsEmpty) parts.Add(new(own)); // there was no group
            if (full.IsEmpty && parts.Sum(static p => (long)p.Groups) <= AggregateTable.GroupsAtOnce || parts.Count == 1 && full.IsEmpty)
            {
                AggregateTable[] few = [.. parts];
                foreach (AggregateTable part in few.AsSpan(1)) few[0].Merge(part);
                return new(own, keys, mask, whole = [few[0]]);
            }
            AggregateTable[] rest = [.. parts];
            WorkGroup.For(0, rest.Length, threads, p => rest[p].Partition());
            whole = AggregateTable.Merged(own, [.. full, .. rest], threads, stop, partitioned: false);
            return whole is null ? null : new(own, keys, mask, whole);
        }
        finally
        {
            foreach (AggregateTable part in parts.Concat(full))
            {
                if (whole?.Contains(part) != true) part.Dispose();
            }
        }
    }

    /// <summary>The groups of a finer level that a thread takes at a time.</summary>
    private const int AtOnce = AggregateTable.GroupsAtOnce / 2;

    /// <summary>What one thread puts groups together in.</summary>
    private sealed class Lane(AggregateSink sink)
    {
        public AggregateTable Table { get; set; } = new(sink);
    }

    public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true) => throw new NotSupportedException();

    public void Dispose()
    {
        foreach (AggregateTable table in tables.SelectMany(static t => t)) table.Dispose();
    }

}

/// <summary>The groups of each level, or of some, as rows, one level behind another: null for the keys it does not group by, and its own values.</summary>
internal sealed class LevelRows : IRowBlocks
{
    private readonly GroupingSetsSink _sink;
    private readonly List<(AggregateTable Table, int Level)> _pieces = [];
    private readonly int[] _starts; // the number of each one's first row
    private readonly int[][] _keys; // by level: where each key is among its own (-1: it is none of them)
    private readonly ColumnBlock[][] _values;
    private readonly BlockScratch _lasting = new();
    private readonly HashSet<AggregateTable> _tables;

    public LevelRows(GroupingSetsSink sink, Dictionary<UInt128, AggregateTable[]> groups)
    {
        _sink = sink;
        GroupingLevel[] levels = sink.Levels;
        // The groups by some keys are there once, in the order of keys of the first level that has them.
        Dictionary<UInt128, int[]> order = levels.DistinctBy(static l => MaskOf(l.Keys)).ToDictionary(static l => MaskOf(l.Keys), static l => l.Keys);
        _keys = [.. levels.Select(l => (int[])[.. Enumerable.Range(0, sink.Keys).Select(k => order[MaskOf(l.Keys)].IndexOf(k))])];
        long rows = 0;
        List<int> starts = [];
        foreach (var (l, level) in levels.Index())
        {
            foreach (AggregateTable table in groups.GetValueOrDefault(MaskOf(level.Keys), []))
            {
                if (table.Groups == 0) continue;
                if (rows <= int.MaxValue)
                {
                    starts.Add((int)rows);
                    _pieces.Add((table, l));
                }
                rows += table.Groups;
            }
        }
        if (rows > int.MaxValue) throw new NotSupportedException($"{rows} groups in {levels.Length} levels are more than a query holds.");
        Rows = (int)rows;
        _starts = [.. starts];
        _tables = [.. groups.Values.SelectMany(static t => t)];
        _values = [.. levels.Select(l => (ColumnBlock[])[.. l.Values.Select(v => v.Load(_lasting))])];
    }

    public int Rows { get; }

    /// <summary>The tables of the rows, each as often as a level has it: with the level, and the number of its first row.</summary>
    public IEnumerable<(AggregateTable Table, int Level, int First)> Pieces => _pieces.Select((p, i) => (p.Table, p.Level, _starts[i]));

    public int EndOfPiece(int start) => KeptPieces.PieceOf(_starts, start) + 1 is var next && next < _starts.Length ? _starts[next] : Rows;

    public ColumnBlock Block(int column, int start, int length, BlockScratch scratch)
    {
        int piece = KeptPieces.PieceOf(_starts, start), first = _starts[piece], keys = _sink.Keys;
        var (table, level) = _pieces[piece];
        if (column < keys) return _keys[level][column] is >= 0 and var own ? table.Block(own, start - first, length, scratch) : ColumnBlock.Nulls(length);
        column -= keys;
        if (column < _sink.Aggregates) return table.Block(_sink.Levels[level].Keys.Length + column, start - first, length, scratch);
        return _values[level][column - _sink.Aggregates] with { Length = length };
    }

    public long Items(int column, int start, int length)
    {
        int piece = KeptPieces.PieceOf(_starts, start), keys = _sink.Keys;
        var (table, level) = _pieces[piece];
        return column >= keys && column < keys + _sink.Aggregates ? table.Items(_sink.Levels[level].Keys.Length + column - keys, start - _starts[piece], length) : 0;
    }

    public void Dispose()
    {
        foreach (AggregateTable table in _tables) table.Dispose();
        _lasting.Dispose();
    }
}
