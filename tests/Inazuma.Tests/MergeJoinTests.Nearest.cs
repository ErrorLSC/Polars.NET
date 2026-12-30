using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Ordering;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Inazuma.Tests;

// As-of joins of two tables that come in the order of the on key: merged, against the same joins hashed.
public partial class MergeJoinTests
{
    private static LogicalPlan AsOf(LogicalPlan left, LogicalPlan right, AsofKind kind, string on, string[] by, bool allowEq = true, bool ordered = true, AsofStrategy? strategy = null, AsofTolerance? tolerance = null, string? rightOn = null) =>
        LogicalPlan.NewJoinAsOf(left, right, new(kind, Col(on), Col(rightOn ?? on), ListModule.OfSeq(by.Select(Col)), ListModule.OfSeq(by.Select(Col)), strategy ?? AsofStrategy.Backward,
            tolerance is null ? null : FSharpOption<AsofTolerance>.Some(tolerance), allowEq, false, ordered, FSharpOption<string>.Some("_r")));

    private static readonly AsofKind[] s_nearestKinds = [AsofKind.Inner, AsofKind.Left, AsofKind.Semi, AsofKind.Anti];

    /// <summary>
    /// Random tables in the order of a random on key, or of some by keys of every type and then that: the merged join gives the hashed one's rows in their order, whatever the threads,
    /// blocks and morsels (stretches of few rows, cut in the middle of equal values), and with hardly a byte to hold the last rows of the keys in.
    /// </summary>
    [Fact]
    public void MergedAsOfJoins_GiveWhatHashedOnesGive()
    {
        string[] ons = ["I", "L", "S", "U", "F", "D", "Day", "At", "M"], bys = ["T", "I", "B", "S", "V", "Day", "D", "M"];
        long rows = 0, forward = 0;
        MergingWatch watch = new();
        for (int round = 0; round < 600; round++)
        {
            Random random = new(67000000 + round);
            string on = ons[random.Next(ons.Length)];
            string[] by = [.. bys.Except([on]).OrderBy(_ => random.Next()).Take(random.Next(3))];
            // Some of the by keys lead the order, or all, or none.
            (string, SortKey)[] order = [.. by.OrderBy(_ => random.Next()).Take(random.Next(3)).Select(k => (k, new SortKey(random.Next(2) == 0, random.Next(2) == 0))), (on, new SortKey(false, random.Next(2) == 0))];
            int[] sizes = [0, 1, 2, 64, 65, 300, 700];
            var (left, leftBatches) = Table(random, sizes[random.Next(sizes.Length)], random.Next(3) * 0.2, order, DeclaredOrder.Check);
            var (right, rightBatches) = Table(random, sizes[random.Next(sizes.Length)], random.Next(3) * 0.2, order, DeclaredOrder.Check);
            try
            {
                AsofKind kind = s_nearestKinds[round % 4];
                LogicalPlan l = Scan(0), r = Scan(1);
                if (random.Next(3) == 0) l = LogicalPlan.NewFilter(l, ScalarExpr.NewBinary(BinaryOp.NotEq, Col("S"), ScalarExpr.NewLiteral(LiteralValue.NewInt16(1))));
                if (random.Next(3) == 0) r = LogicalPlan.NewFilter(r, ScalarExpr.NewBinary(BinaryOp.Lt, Col("S"), ScalarExpr.NewLiteral(LiteralValue.NewInt16(3))));
                LogicalPlan plan = AsOf(l, r, kind, on, by, allowEq: random.Next(3) > 0, ordered: random.Next(3) > 0, strategy: round % 8 >= 4 && by.All(k => order.Any(o => o.Item1 == k)) ? AsofStrategy.Forward : null);
                if (((LogicalPlan.JoinAsOf)plan).spec.Strategy.IsForward) forward++;
                switch (random.Next(5))
                {
                    case 0:
                        plan = LogicalPlan.NewProject(plan, ListModule.OfArray([Tuple.Create("n", ScalarExpr.NewAggregation(AggKind.Len, FSharpOption<ScalarExpr>.None, false))]));
                        break;
                    case 1:
                        plan = LogicalPlan.NewLimit(plan, random.Next(3), (uint)random.Next(1, 500));
                        break;
                    case 2:
                        string of = kind.IsInner || kind.IsLeft ? "_r" : "";
                        plan = LogicalPlan.NewProject(plan, ListModule.OfSeq(((string[])["T" + of, "L" + of, "V"]).Select(static c => Tuple.Create(c, Col(c)))));
                        break;
                }
                int block = 64 << random.Next(2);
                EngineOptions options = new(BlockRows: block, Threads: random.Next(4) switch { 0 => 1, 1 => 2, _ => 5 }, MorselRows: block << random.Next(2), BatchRows: random.Next(2) == 0 ? 7 : 65536, PassRows: random.Next(2) == 0 ? 1 : 8192,
                    MergeAhead: random.Next(4) switch { 0 => 1, 1 => 3, _ => 0 }, AheadBytes: random.Next(3) switch { 0 => 1, 1 => 20_000, _ => 64 << 20 }) { Merging = watch };
                List<string> hashed = Rows(plan, [left, right], options with { Merge = false, Group = false }, 0, []), merged = Rows(plan, [left, right], options, 1, [0, 1]);
                Assert.True(hashed.SequenceEqual(merged), $"round {round}: {kind} on {on} by {string.Join(", ", by)} in the order of {string.Join(", ", order.Select(static o => o.Item1))}, {hashed.Count} rows hashed, {merged.Count} merged; first difference at row {hashed.Zip(merged).TakeWhile(static p => p.First == p.Second).Count()}");
                Assert.Equal(0, watch.Bytes!.Held);
                rows += merged.Count;
            }
            catch (Exception e) when (e is not Xunit.Sdk.XunitException)
            {
                throw new InvalidOperationException($"round {round}: {e}", e);
            }
            finally
            {
                foreach (RecordBatch batch in leftBatches) batch.Dispose();
                foreach (RecordBatch batch in rightBatches) batch.Dispose();
            }
        }
        Assert.True(rows > 20_000, $"only {rows} rows were compared");
        Assert.True(forward > 100, $"only {forward} joins with the next row");
        Assert.True(watch.Items > 1000, $"only {watch.Items} stretches");
        Assert.True(watch.Together > 10, $"the last rows were copied together {watch.Together} times");
    }

    /// <summary>Keys seen long ago, among many that come all the time: the last row of each is found, though hardly a batch may be held for them.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(5)]
    public void TheLastRowOfAKey_IsFoundHoweverLongAgo(int threads)
    {
        using Made made = new();
        // Of key i one row at the very time i, and then every row of the keys -1 to -7; the left side asks for all of them at the end.
        MemoryBatchSource right = made.Of([.. Enumerable.Range(0, 20_000).Select(static i => R(i, i, $"the text of row {i}", s: (short)(i % 50 == 0 ? i / 50 : -1 - i % 7)))], 100, s_byI),
            left = made.Of([.. Enumerable.Range(0, 400).Select(static i => R(20_000, i, s: (short)i))], 64, s_byI);
        MergingWatch watch = new();
        LogicalPlan plan = Project(AsOf(Scan(0), Scan(1), AsofKind.Left, "I", ["S"]), ("S", Col("S")), ("T_r", Col("T_r")));
        List<string> rows = Rows(plan, [left, right], new(BlockRows: 64, Threads: threads, MorselRows: 64, BatchRows: 100, PassRows: 1, AheadBytes: 100_000) { Merging = watch }, 1);
        Assert.Equal(Enumerable.Range(0, 400).Select(static i => $"{i}|the text of row {i * 50}"), rows);
        Assert.InRange(watch.Together, 2, 100);
        Assert.Equal(0, watch.Bytes!.Held);
    }

    /// <summary>Where every key comes all the time the batches of its rows before are let go of: nothing is ever copied together.</summary>
    [Fact]
    public void BatchesWithoutALastRow_AreLetGoOf()
    {
        using Made made = new();
        MemoryBatchSource rows = made.Of([.. Enumerable.Range(0, 20_000).Select(static i => R(i, i, $"the text of row {i}", s: (short)(i % 7)))], 100, s_byI);
        MergingWatch watch = new();
        LogicalPlan plan = Project(AsOf(Scan(0), Scan(1), AsofKind.Left, "I", ["S"]), ("T_r", Col("T_r")));
        // In batches of a few rows, and in one that holds more than may be held, which many stretches read.
        foreach (int batchRows in (int[])[100, 65536])
        {
            Assert.Equal(20_000, Rows(plan, [rows, rows], new(BlockRows: 64, Threads: 1, MorselRows: 64, BatchRows: batchRows, PassRows: 1, AheadBytes: 200_000) { Merging = watch }, 1).Count);
            Assert.Equal(0, watch.Together);
        }
    }

    /// <summary>What is not merged: a side that comes in no such order, or descending; the next row or the nearest; a distance; the right rows that are no one's match.</summary>
    [Fact]
    public void AsOfJoins_AreMergedWhereBothSidesAscend()
    {
        using Made made = new();
        Row[] rows = [.. Enumerable.Range(0, 200).Select(static i => R(i, i, s: (short)(i % 3)))];
        MemoryBatchSource ordered = made.Of(rows, 64, s_byI), silent = made.Of(rows, 64, []), falling = made.Of([.. rows.Reverse()], 64, [("I", new SortKey(true, true))]);
        LogicalPlan left = Scan(0), right = Scan(1);
        foreach (AsofKind kind in (AsofKind[])[.. s_nearestKinds, AsofKind.Right, AsofKind.Full]) Merged(kind.IsRight || kind.IsFull ? 0 : 1, AsOf(left, right, kind, "I", ["S"]), ordered);
        Merged(0, AsOf(left, right, AsofKind.Left, "I", ["S"]), silent);
        Merged(0, AsOf(left, right, AsofKind.Left, "I", ["S"]), falling);
        Merged(0, AsOf(left, right, AsofKind.Left, "L", ["S"]), ordered);
        Merged(0, AsOf(left, right, AsofKind.Left, "I", ["S"], strategy: AsofStrategy.Forward), ordered);
        Merged(0, AsOf(left, right, AsofKind.Left, "I", ["S"], strategy: AsofStrategy.Nearest), ordered);
        Merged(0, AsOf(left, right, AsofKind.Left, "I", ["S"], tolerance: AsofTolerance.NewInteger(3)), ordered);
        // In the order of by keys first, all of them or some; not of a column that is none, nor where one side comes by the on key alone.
        Row[] byKey = [.. rows.OrderByDescending(static r => r.S)];
        (string, SortKey)[] keyed = [("S", new SortKey(true, false)), ("I", new SortKey(false, false))];
        MemoryBatchSource keysFirst = made.Of(byKey, 64, keyed);
        Merged(1, AsOf(left, right, AsofKind.Left, "I", ["S"]), keysFirst);
        Merged(1, AsOf(left, right, AsofKind.Left, "I", ["T", "S"]), keysFirst);
        // The next row: where the rows of each key stand together, or there are no keys.
        Merged(1, AsOf(left, right, AsofKind.Left, "I", ["S"], strategy: AsofStrategy.Forward), keysFirst);
        Merged(1, AsOf(left, right, AsofKind.Left, "I", [], strategy: AsofStrategy.Forward, allowEq: false), ordered);
        Merged(0, AsOf(left, right, AsofKind.Left, "I", ["T", "S"], strategy: AsofStrategy.Forward), keysFirst);
        Merged(0, AsOf(left, right, AsofKind.Left, "I", ["T"]), keysFirst);
        Merged(0, AsOf(left, right, AsofKind.Left, "I", []), keysFirst);
        Assert.Equal(Rows(AsOf(left, right, AsofKind.Left, "I", ["S"]), [ordered, keysFirst], new(Merge: false, Group: false), 0), Rows(AsOf(left, right, AsofKind.Left, "I", ["S"]), [ordered, keysFirst], new(), 0));
        // Sorted by the plan itself no source is leaned on; and what is above it is told of the order.
        LogicalPlan sorted = LogicalPlan.NewSort(right, ListModule.OfArray([new SortOrder(Col("I"), false, true)]));
        Rows(AsOf(left, sorted, AsofKind.Left, "I", ["S"]), [ordered, silent], new(), 1, [0]);
        Merged(2, Join(AsOf(left, right, AsofKind.Left, "I", ["S"], ordered: false), Scan(1), ["I"], JoinKind.Inner, suffix: "_other"), ordered);

        void Merged(int merged, LogicalPlan plan, MemoryBatchSource source) =>
            Assert.Equal(Rows(plan, [source, source], new(Merge: false, Group: false), 0), Rows(plan, [source, source], new(), merged));
    }

    /// <summary>Very many keys behind the time, as the right source tells of them, are hashed; not where they lead the order, nor where nothing is known of them.</summary>
    [Fact]
    public void AsOfJoinsOfVeryManyKeys_AreHashed()
    {
        using Made made = new();
        Row[] rows = [.. Enumerable.Range(0, 200).Select(static i => R(i, i, s: (short)(i % 3)))];
        MemoryBatchSource byTime = made.Of(rows, 64, s_byI), byKey = made.Of([.. rows.OrderBy(static r => r.S)], 64, [("S", new SortKey(false, false)), ("I", new SortKey(false, false))]);
        LogicalPlan plan = AsOf(Scan(0), Scan(1), AsofKind.Left, "I", ["S"]);
        foreach (var (source, keys, merged) in ((MemoryBatchSource, double?, int)[])[(byTime, 1e6, 0), (byTime, 1000, 1), (byTime, null, 1), (byKey, 1e6, 1)])
            Assert.Equal(Rows(plan, [source, source], new(Merge: false, Group: false), 0), Rows(plan, [source, new Telling(source, keys)], new(), merged));
    }

    /// <summary>A source that says how many rows it has (very many), and how many different values each of its columns; null: not that.</summary>
    private sealed class Telling(MemoryBatchSource source, double? distinct) : IBatchSource, ISourceStatistics, IColumnStatisticsSource, ISourceOrdering
    {
        public string Name => source.Name;

        public LogicalSchema Schema => source.Schema;

        public FSharpList<ColumnOrder> RowOrder => ((ISourceOrdering)source).RowOrder;

        public FSharpOption<long>? EstimatedRows => FSharpOption<long>.Some(1L << 40);

        public FSharpOption<ColumnStatistics>? TryGetColumnStatistics(string column) => distinct is { } count
            ? FSharpOption<ColumnStatistics>.Some(new(FSharpOption<double>.Some(0), FSharpOption<double>.Some(count), null, null, FSharpList<Tuple<LiteralValue, double>>.Empty, null, StatisticsOrigin.Sampled))
            : null;

        public FSharpOption<Tuple<LiteralValue, LiteralValue>>? TryGetColumnRange(string column) => null;

        public IBatchStream Open(IReadOnlyList<int> columns) => ((IBatchSource)source).Open(columns);

        public IBatchStream Open(SourceRead read) => ((IBatchSource)source).Open(read);
    }

    /// <summary>An order said and checked that is wrong fails by name; one trusted gives rows all the same, and ends. A failing right side fails the join; a join left early lets go of all it held.</summary>
    [Fact]
    public void AMergedAsOfJoin_FailsAndStopsAsOthersDo()
    {
        using Made made = new();
        Row[] rows = [.. Enumerable.Range(0, 3000).Select(static i => R(i == 2000 ? 5 : i, i, s: (short)(i % 3)))];
        LogicalPlan plan = AsOf(Scan(0), Scan(1), AsofKind.Left, "I", ["S"]);
        MemoryBatchSource right = made.Of([.. Enumerable.Range(0, 3000).Select(static i => R(i, i, s: (short)(i % 3)))], 64, s_byI);
        foreach (int threads in (int[])[1, 5])
        {
            MergingWatch watch = new();
            EngineOptions options = new(BlockRows: 64, Threads: threads, MorselRows: 64) { Merging = watch };
            MemoryBatchSource wrong = made.Of(rows, 64, s_byI, DeclaredOrder.Check), trusted = made.Of(rows, 64, s_byI, DeclaredOrder.Trust);
            Assert.Contains("sorts before the row above it", Assert.ThrowsAny<InvalidDataException>(() => Rows(plan, [wrong, right], options, 1)).Message);
            Assert.ThrowsAny<InvalidDataException>(() => Rows(plan, [right, wrong], options, 1));
            Assert.Equal(3000, Rows(plan, [trusted, right], options, 1).Count);
            Assert.Equal(3000, Rows(plan, [right, trusted], options, 1).Count);
            using (IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(right), SourceBinding.NewTable(right)], options with { BatchRows = 10 }).Execute()) stream.ReadNextRecordBatch()!.Dispose();
            Assert.Equal(0, watch.Bytes!.Held);
        }
    }
}
