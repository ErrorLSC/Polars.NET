using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Expressions;

namespace Kaminari.Inazuma.Execution;

/// <summary>Aggregates of all rows as one group, some of which count distinct values: for each input of those the rows are grouped by it, and the groups are counted; the others are worked out beside them.</summary>
internal sealed class DistinctsSink : WaysSink
{
    private readonly AggregateSink _whole;
    private readonly int[] _wayOf; // by aggregate: the way whose groups are its value; -1: it is one of the last way's

    /// <summary>Whether an aggregate is the number of distinct values of all rows, not of those of a condition.</summary>
    public static bool Counts(Aggregate aggregate) => aggregate is { Distinct: true, Keep: < 0, Cell: null, Steps: [] };

    public DistinctsSink(AggregateSink whole)
    {
        _whole = whole;
        Aggregate[] counted = [.. whole.Aggregates.Where((a, i) => Counts(a) && whole.Reads(i)).DistinctBy(static a => a.Input)];
        _wayOf = [.. whole.Aggregates.Select((a, i) => Counts(a) && whole.Reads(i) ? System.Array.FindIndex(counted, c => c.Input == a.Input) : -1)];
        AggregateSink rest = new([], whole.Aggregates, inOrder: false, Enumerable.Range(0, _wayOf.Length).Where(i => _wayOf[i] < 0 && whole.Reads(i)).ToHashSet());
        Ways = [.. counted.Select(static a => new AggregateSink([new(a.Input, a.InputType, StorageTypes.InBlocks(a.InputType))], [], inOrder: false)), rest];
    }

    public override AggregateSink[] Ways { get; }

    public override int[] Inputs => _whole.Inputs;

    public override StageSink Pruned(IReadOnlySet<int> read) => new DistinctsSink((AggregateSink)_whole.Pruned(read));

    protected override IGathering Of(AggregateTable[][] tables) => new Counted(this, tables);

    protected override SpilledGroups Of(GroupedSpill[] ways, QueryMemory memory) => new CountedSpill(this, ways);

    /// <summary>The groups of each way, all of them in memory.</summary>
    private sealed class Counted(DistinctsSink sink, AggregateTable[][] tables) : IGathering
    {
        public IRowBlocks Finish(int threads, StopFlag stop)
        {
            long[] counts = [.. tables[..^1].Select(static way => way.Sum(static t => (long)t.Groups))];
            foreach (AggregateTable table in tables[..^1].SelectMany(static t => t)) table.Dispose();
            AggregateTable rest = tables[^1][0];
            rest.Settle(threads);
            return new Row(sink, counts, rest);
        }

        public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true) => throw new NotSupportedException();

        public void Dispose()
        {
            foreach (AggregateTable table in tables.SelectMany(static t => t)) table.Dispose();
        }
    }

    /// <summary>The same where they have no room: they are counted some partitions at a time.</summary>
    private sealed class CountedSpill(DistinctsSink sink, GroupedSpill[] ways) : SpilledGroups
    {
        public override long Count => 1;

        public override IRowBlocks Given(bool inOrder, EngineOptions options, StopFlag stop)
        {
            using (this)
            {
                long[] counts = new long[ways.Length - 1];
                for (int w = 0; w < counts.Length; w++)
                {
                    GroupedSpill way = ways[w];
                    long groups = 0;
                    WorkGroup.For(0, way.Ranges, way.Window, range =>
                    {
                        if (stop.IsSet) return;
                        using AggregateTable table = way.Made(range);
                        Interlocked.Add(ref groups, table.Groups);
                    });
                    if (stop.IsSet) throw new OperationCanceledException();
                    counts[w] = groups;
                }
                AggregateTable rest = ways[^1].Made(0);
                rest.Settle(options.Workers);
                return new Row(sink, counts, rest);
            }
        }

        protected override IRowBlocks InOrder(EngineOptions options, StopFlag stop) => throw new NotSupportedException();

        public override IStageEntry Start(EngineOptions options) => throw new NotSupportedException();

        public override void Dispose()
        {
            foreach (GroupedSpill way in ways) way.Dispose();
        }
    }

    /// <summary>The one row there is: the numbers of groups, and the other aggregates of <paramref name="rest"/>, its own.</summary>
    private sealed class Row(DistinctsSink sink, long[] counts, AggregateTable rest) : IRowBlocks
    {
        public int Rows => 1;

        public unsafe ColumnBlock Block(int column, int start, int length, BlockScratch scratch)
        {
            if (sink._wayOf[column] is not (>= 0 and var way)) return rest.Block(column, start, length, scratch);
            uint* count = scratch.RentPointer<uint>(1);
            *count = AggregateTable.CountOf(counts[way], sink._whole.Aggregates[column].Shown);
            return ColumnBlock.Flat(StorageType.UInt32, count, null, length);
        }

        public long Items(int column, int start, int length) => sink._wayOf[column] >= 0 ? 0 : rest.Items(column, start, length);

        public void Dispose() => rest.Dispose();
    }
}
