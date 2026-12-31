using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Inazuma.Execution;

// Windows over more rows than there is room for: written by the partitions of the keys that all of a round's windows are partitioned by, worked out some partitions at a time, and put back in the order
// they came by their numbers.
internal sealed partial class WindowSink
{
    /// <summary>How many times the memory of the rows the functions of some partitions take beside them: a copy, the orders, their values.</summary>
    private const double More = 2.5;

    /// <summary>
    /// The functions worked out over the rows partitioned one way: by keys that the partitions of all their windows have. (Rows of one partition of any of those are then in one of theirs.)
    /// </summary>
    private sealed record Round(KeptColumn[] By, List<int> Functions);

    private bool _whole;

    /// <summary>The rounds of those that are read; null: some window is over all rows, which cannot be taken apart.</summary>
    private Round[]? Rounds()
    {
        List<Round> rounds = [];
        for (int f = 0; f < functions.Length; f++)
        {
            if (!IsRead(read, columns.Length + f)) continue;
            KeptColumn[] by = orders[functions[f].Order].PartitionBy;
            if (by.Length == 0) return null;
            int known = rounds.FindIndex(r => r.By.Any(k => by.Any(b => b.Register == k.Register)));
            if (known < 0) rounds.Add(new([.. by.DistinctBy(static k => k.Register)], [f]));
            else
            {
                rounds[known].Functions.Add(f);
                rounds[known] = rounds[known] with { By = [.. rounds[known].By.Where(k => by.Any(b => b.Register == k.Register))] };
            }
        }
        return rounds.Count == 0 ? null : [.. rounds];
    }

    public override IGathering Start(EngineOptions options) => !_whole && options.Memory is not null && Rounds() is { } rounds ? new SpillingGathering(this, rounds, options) : Start();

    private sealed class SpillingGathering(WindowSink sink, Round[] rounds, EngineOptions options)
        : PartitioningGathering(sink._inputs, KeptColumns.Places(rounds[0].By, sink.Inputs), [.. rounds[0].By.Select(static k => k.Type)], numberedFrom: 0, options.Memory, More, options.Workers)
    {
        public override IRowBlocks? Finish(int threads, StopFlag stop)
        {
            if (Runs is null) return sink.Finished(this, Rows, threads, stop);
            using IGathering sorted = Sorting().Start(options);
            IRowBlocks written = Written(null);
            try
            {
                // Behind the inputs the numbers of the rows, then the values of the rounds done.
                int number = sink.Inputs.Max() + 1;
                KeptColumn[] rows = [.. sink._inputs, new(number, Int64Type.Default)];
                for (int r = 0; r < rounds.Length; r++)
                {
                    KeptColumn[] made = [.. rounds[r].Functions.Select(f => new KeptColumn(Register(f), TypeOf(f)))];
                    bool last = r == rounds.Length - 1;
                    KeptColumn[] next = [.. rows, .. made];
                    using IGathering? partitioned = last ? null : new ProbeSink(next, KeptColumns.Places(rounds[r + 1].By, KeptColumns.Registers(next)), [.. rounds[r + 1].By.Select(static k => k.Type)], numbered: false).Start(options);
                    IOrderedSink to = (IOrderedSink)(partitioned ?? sorted);
                    WindowSink some = new(rows, sink.Orders, [.. rounds[r].Functions.Select(f => sink.Functions[f])]) { _whole = true };
                    Schema schema = KeptColumns.SchemaOf(next);
                    PartitionedRuns runs = ((SpilledSide)written).Runs;
                    foreach (var (low, high, _) in runs.Ranges(options.Memory!.Lot(1 + More), beside: 0))
                    {
                        if (stop.IsSet) return null;
                        if (!runs.Of(low, high).Any()) continue;
                        using ResultStream stream = new(Of(runs, low, high, rows, some, number, inOrder: r == 0), schema, options);
                        while (stream.ReadNextRecordBatch() is { } batch) to.Append(batch);
                    }
                    rows = next;
                    if (last) break;
                    written.Dispose();
                    written = partitioned!.Finish(threads, stop)!;
                }
                return sorted.Finish(threads, stop);
            }
            finally
            {
                written.Dispose();
                Dispose();
            }

            int Register(int function) => sink.Inputs.Max() + 2 + function;

            IArrowType TypeOf(int function) => ValueTypes.AsViews(sink.Functions[function].Of.Type);

            // The rows of all rounds by their numbers: the sink's columns, then its functions'.
            SortSink Sorting()
            {
                KeptColumn[] all = [.. sink.All, .. sink.Functions.Select((_, f) => new KeptColumn(Register(f), TypeOf(f)))];
                // As the last round gives them: the inputs, the numbers, and the functions round by round.
                KeptColumn number = new(sink.Inputs.Max() + 1, Int64Type.Default);
                KeptColumn[] given = [.. sink._inputs, number, .. rounds.SelectMany(static r => r.Functions).Select(f => new KeptColumn(Register(f), TypeOf(f)))];
                return SortSink.Of(all, given, number, sink.Read);
            }
        }

        // The stages that work out a round's functions for the rows of some partitions. Tied rows are to come as they came first: a later round has them in some other order.
        private static Stage[] Of(PartitionedRuns runs, int low, int high, KeptColumn[] rows, WindowSink sink, int number, bool inOrder)
        {
            SourceColumn[] columns = SpilledJoin.ColumnsOf(rows);
            int[] all = [.. columns.Select(static c => c.Register)];
            Pipeline reading = SpilledJoin.Reading(new PartitionedEntry(runs, [.. runs.Of(low, high)]), columns, all);
            Stage Reads(int stage, StageSink? of, int width)
            {
                SourceColumn[] some = [.. Enumerable.Range(0, width).Select(c => new SourceColumn(c, $"{c}", c < rows.Length ? rows[c].Type : ValueTypes.AsViews(sink.Functions[c - rows.Length].Of.Type), c < rows.Length ? rows[c].Register : -1))];
                int free = all.Max() + 1;
                some = [.. some.Select(c => c.Register >= 0 ? c : c with { Register = free++ })];
                return new([SpilledJoin.Reading(null, some, of?.Inputs ?? [.. some.Select(static c => c.Register)]) with { Reads = stage }], of);
            }
            int width = rows.Length + sink.Functions.Length;
            if (inOrder) return [new([reading with { Output = sink.Inputs }], sink), Reads(0, null, width)];
            SortSink sort = new(rows, [(rows.First(k => k.Register == number), default)]);
            return [new([reading with { Output = sort.Inputs }], sort), Reads(0, sink, rows.Length), Reads(1, null, width)];
        }
    }

    private KeptColumn[] All => columns;
}
