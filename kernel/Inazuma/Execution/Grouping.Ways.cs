using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Inazuma.Execution;

/// <summary>The rows grouped in several ways side by side, by one pass over them, and what is made of the groups of all.</summary>
internal abstract class WaysSink : StageSink, IGroupingSink
{
    /// <summary>What each way groups the rows by, and makes of them.</summary>
    public abstract AggregateSink[] Ways { get; }

    public override int[] Inputs => field ??= [.. Ways.SelectMany(static w => w.Inputs).Distinct()];

    public override IGathering Start() => new Gathering(this, [.. Ways.Select(static w => (IPartialGathering)w.Start())]);

    public override bool Merges => true;

    /// <summary>Looks at the first rows a way is given, before it takes them.</summary>
    protected virtual void Lead(int way, ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch)
    {
    }

    /// <summary>What is made of the groups of each way, in tables that have none in common: the result's from now on.</summary>
    protected abstract IGathering Of(AggregateTable[][] tables);

    /// <summary>The same of groups that have no room.</summary>
    protected abstract SpilledGroups Of(GroupedSpill[] ways, QueryMemory memory);

    /// <summary>How many times what a table of a way's groups takes is made of them at once.</summary>
    public virtual double Times => 1;

    IPartialGathering IGroupingSink.RowsAlone() => new Gathering(this, [.. Ways.Select(static w => w.Keys.Length > 0 ? new PartitionedRows(w) : (IPartialGathering)w.Start())]);

    IPartialGathering IGroupingSink.Alone(int way, AggregateTable table) => new Gathering(this, [.. Ways.Select((_, w) => w == way ? table : null)]);

    IPartialGathering? IGroupingSink.Of(IPartialGathering part, int way) => ((Gathering)part).Part(way);

    bool IGroupingSink.Take(IPartialGathering part, int way) => ((Gathering)part).Drop(way);

    SpilledGroups IGroupingSink.Spilled(PartitionedRuns[] runs, IReadOnlyList<IPartialGathering> parts, QueryMemory memory, int threads) =>
        Of([.. Ways.Select((w, way) => new GroupedSpill(w, runs[way], [.. parts.Select(p => ((Gathering)p).Part(way)).OfType<IPartialGathering>()], memory, threads, Times))], memory);

    /// <summary>The gatherings of the groupings, side by side (null: this one has none of its rows).</summary>
    private sealed class Gathering(WaysSink sink, IPartialGathering?[] parts) : IPartialGathering
    {
        // Where the inputs of each grouping are among those of all.
        private readonly int[][] _inputs = [.. sink.Ways.Select(w => (int[])[.. w.Inputs.Select(i => sink.Inputs.IndexOf(i))])];

        private IEnumerable<IPartialGathering> All => parts.OfType<IPartialGathering>();

        public int Rows
        {
            get
            {
                long rows = 0;
                foreach (IPartialGathering? part in parts) rows += part?.Rows ?? 0;
                return (int)Math.Min(int.MaxValue, rows);
            }
        }

        public long Held
        {
            get
            {
                long held = 0;
                foreach (IPartialGathering? part in parts) held += part?.Held ?? 0;
                return held;
            }
        }

        public void Begin(long number, IPartialGathering? after = null)
        {
            for (int p = 0; p < parts.Length; p++) parts[p]!.Begin(number, ((Gathering?)after)?.Part(p));
        }

        public IPartialGathering? Part(int grouping) => parts[grouping];

        /// <summary>Lets go of what it has of a grouping, which someone else has now. Whether it has anything of another one.</summary>
        public bool Drop(int grouping)
        {
            parts[grouping] = null;
            return All.Any();
        }

        public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true)
        {
            for (int p = 0; p < parts.Length; p++)
            {
                Span<ColumnBlock> own = scratch.Rent<ColumnBlock>(_inputs[p].Length);
                for (int c = 0; c < own.Length; c++) own[c] = columns[_inputs[p][c]];
                sink.Lead(p, own, length, scratch);
                parts[p]!.Append(own, length, scratch, share);
            }
        }

        public bool Partitions
        {
            get
            {
                foreach (IPartialGathering? part in parts)
                {
                    if (part is { Partitions: true }) return true;
                }
                return false;
            }
        }

        public void Partition()
        {
            foreach (IPartialGathering part in All.Where(static p => p.Partitions)) part.Partition();
        }

        public bool Shrinks => All.All(static p => p.Shrinks);

        public double ShareLeft(IReadOnlyList<IPartialGathering> gatherings, StopFlag stop)
        {
            double left = 0, held = 0;
            for (int g = 0; g < parts.Length; g++)
            {
                if (sink.Ways[g].Keys.Length == 0) continue; // one group
                IPartialGathering[] own = [.. gatherings.Select(p => ((Gathering)p).Part(g)).OfType<IPartialGathering>()];
                double all = own.Sum(static p => (double)p.Held);
                left += all == 0 ? 0 : all * AggregateTable.ShareLeft(sink.Ways[g], own, stop);
                held += all;
            }
            return left / Math.Max(1, held);
        }

        public IPartialGathering Next() => new Gathering(sink, [.. All.Select(static p => p.Next())]);

        public void Merge(IPartialGathering other)
        {
            for (int p = 0; p < parts.Length; p++) parts[p]!.Merge(((Gathering)other).Part(p)!);
        }

        public IGathering? Combine(IReadOnlyList<IPartialGathering> gatherings, int threads, StopFlag stop) =>
            Merged(gatherings, threads, stop) is { } tables ? sink.Of(tables) : null;

        // Each table a gathering of its own, of one grouping's rows.
        public IReadOnlyList<IPartialGathering>? Condense(IReadOnlyList<IPartialGathering> gatherings, int threads, StopFlag stop)
        {
            List<Gathering> condensed = [];
            bool done = false;
            try
            {
                for (int g = 0; g < parts.Length; g++)
                {
                    int way = g;
                    if (AggregateTable.Merged(sink.Ways[g], [.. gatherings.Select(p => ((Gathering)p).Part(way)).OfType<IPartialGathering>()], threads, stop, partitioned: true) is not { } tables) return null;
                    condensed.AddRange(tables.Select(table => new Gathering(sink, [.. Enumerable.Range(0, parts.Length).Select(p => p == way ? table : null)])));
                    foreach (IPartialGathering gathering in gatherings) ((Gathering)gathering).Drop(g);
                }
                done = true;
                return condensed;
            }
            catch (MemoryLimitException) when (condensed.Count > 0)
            {
                done = true; // the groupings after it stay as they are
                return [.. condensed, .. gatherings];
            }
            finally
            {
                if (!done) condensed.ForEach(static c => c.Dispose());
            }
        }

        // The tables of each grouping, with none of its groups in common.
        private AggregateTable[][]? Merged(IReadOnlyList<IPartialGathering> gatherings, int threads, StopFlag stop)
        {
            var merged = new AggregateTable[parts.Length][];
            bool done = false;
            try
            {
                for (int g = 0; g < merged.Length; g++)
                {
                    if (AggregateTable.Merged(sink.Ways[g], [.. gatherings.Select(p => ((Gathering)p).Part(g)).OfType<IPartialGathering>()], threads, stop, partitioned: false) is not { } tables) return null;
                    merged[g] = tables;
                    // Disposed by now: where the next grouping fails, others may still meet these gatherings.
                    foreach (IPartialGathering gathering in gatherings) ((Gathering)gathering).Drop(g);
                }
                done = true;
                return merged;
            }
            finally
            {
                if (!done)
                {
                    foreach (AggregateTable table in merged.Where(static t => t is not null).SelectMany(static t => t)) table.Dispose();
                }
            }
        }

        public IRowBlocks? Finish(int threads, StopFlag stop) => sink.Of([.. parts.Select(static p => (AggregateTable[])[(AggregateTable)p!])]).Finish(threads, stop);

        public void Dispose()
        {
            foreach (IPartialGathering part in All) part.Dispose();
        }
    }
}
