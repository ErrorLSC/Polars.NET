using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.IR.Passes;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Ordering;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;
using static Inazuma.Tests.MergeJoinTests;

namespace Inazuma.Tests;

/// <summary>Groupings of tables that say the order of their rows, done as the rows come (<see cref="EngineOptions.Group"/>), against the same groupings hashed.</summary>
public sealed class GroupedRowsTests
{
    private static ScalarExpr Len => PlanTests.Agg(AggKind.Len, null);

    /// <summary>The rows of a plan as text, with as many groupings done as their rows come and joins merged as said. Floating values to nine digits: a sum added up in another order differs in the last ones.</summary>
    internal static List<string> Rows(LogicalPlan plan, IBatchSource[] sources, EngineOptions options, int grouped, int[]? leansOn = null, int merged = 0)
    {
        CompiledQuery query = CompiledQuery.Create(plan, [.. sources.Select(SourceBinding.NewTable)], options);
        Assert.Equal((grouped, merged), (query.Grouped, query.Merged));
        if (leansOn is not null) Assert.Equal(leansOn, query.LeansOn);
        using IBatchStream stream = query.Execute();
        return [.. Tables.Rows(stream, IrOps.InferSchema(plan)).Select(static row => string.Join("|", row.Select(static v => v switch
        {
            null => "~",
            double d => d == 0 ? "0" : d.ToString("G9"),
            float f => f == 0 ? "0" : f.ToString("G6"),
            DateTime t => t.Ticks.ToString(),
            _ => v.ToString(),
        })))];
    }

    /// <summary>The rows of the plan with its groupings done as the rows come, which are those of the plan hashed (in their order, where it has one).</summary>
    private static List<string> Same(LogicalPlan plan, IBatchSource[] sources, EngineOptions options, int grouped, bool ordered, int[]? leansOn = null, int merged = 0)
    {
        List<string> hashed = Rows(plan, sources, options with { Group = false, Merge = false }, 0, []), got = Rows(plan, sources, options with { Group = true }, grouped, leansOn, merged);
        List<string> rows = [.. got];
        if (!ordered)
        {
            hashed.Sort(StringComparer.Ordinal);
            got.Sort(StringComparer.Ordinal);
        }
        Assert.True(hashed.SequenceEqual(got), $"{hashed.Count} rows hashed, {got.Count} as the rows come; first difference at row {hashed.Zip(got).TakeWhile(static p => p.First == p.Second).Count()}: "
            + $"{hashed.Zip(got).FirstOrDefault(static p => p.First != p.Second)}\n{IrOps.Format(plan)}");
        return rows;
    }

    private static readonly string[][] s_orders = [["I"], ["L"], ["S"], ["T"], ["D"], ["F"], ["Day"], ["M"], ["B", "L"], ["I", "T"], ["S", "I", "U"], ["V", "At"]];

    // Every kind of aggregate there is, over values whose result does not depend on the order they are taken in (but for the last digits of sums).
    private static readonly (string Name, ScalarExpr Value)[] s_aggregates =
    [
        ("n", PlanTests.Agg(AggKind.Len, null)), ("c", PlanTests.Agg(AggKind.Count, Col("V"))), ("d", PlanTests.Agg(AggKind.Count, Col("S"), distinct: true)), ("dt", PlanTests.Agg(AggKind.Count, Col("T"), distinct: true)),
        ("s", PlanTests.Agg(AggKind.Sum, Col("S"))), ("u", PlanTests.Agg(AggKind.Sum, Col("U"))), ("m", PlanTests.Agg(AggKind.Sum, Col("M"))), ("sd", PlanTests.Agg(AggKind.Sum, Col("D"))), ("sn", PlanTests.Agg(AggKind.SumOrNull, Col("S"))),
        ("mean", PlanTests.Agg(AggKind.Mean, Col("S"))), ("var", PlanTests.Agg(AggKind.NewVar(1), Col("S"))), ("std", PlanTests.Agg(AggKind.NewStd(0), Col("U"))),
        ("least", PlanTests.Agg(AggKind.Min, Col("T"))), ("most", PlanTests.Agg(AggKind.Max, Col("V"))), ("first day", PlanTests.Agg(AggKind.Min, Col("Day"))), ("top", PlanTests.Agg(AggKind.Max, Col("L"))), ("low", PlanTests.Agg(AggKind.Min, Col("M"))),
        ("first", PlanTests.Agg(AggKind.First, Col("T"))), ("last", PlanTests.Agg(AggKind.Last, Col("V"))), ("ff", PlanTests.Agg(AggKind.First, Col("F"))), ("fl", PlanTests.Agg(AggKind.FirstNonNull, Col("L"))), ("ll", PlanTests.Agg(AggKind.LastNonNull, Col("T"))),
        ("lb", PlanTests.Agg(AggKind.Last, Col("B"))), ("b", PlanTests.Agg(AggKind.Sum, Col("B"))),
        ("mid", PlanTests.Agg(AggKind.Median, Col("S"))), ("part", PlanTests.Agg(AggKind.NewQuantile(0.3, QuantileMethod.Equiprobable), Col("L"))), ("third", PlanTests.Agg(AggKind.NewQuantile(0.75, QuantileMethod.Equiprobable), Col("M"))),
    ];

    /// <summary>
    /// Random tables in random orders, in batches of a few rows, grouped by the columns that lead their order (in any order of those,
    /// under other names, one twice at times), with aggregates of every kind: the groups made as the rows come are the hashed
    /// grouping's, in its order where the plan keeps one, however few groups are handed on at a time (so that most groups end where
    /// one lot does, and many go on over the end of a batch), whether blocks are cut where their groups start (every block, those of
    /// some rows a group, or hardly any), whatever the threads and however many items of rows they group ahead of the reader (with one
    /// thread too, which then groups them all itself); and they are made so. Some tables are long enough for groups that no item
    /// holds: both ways are gone, the items' and the reading thread's alone.
    /// </summary>
    [Fact]
    public void GroupsMadeAsTheRowsCome_AreWhatTheHashedGroupingGives()
    {
        var (from, to) = Environment.GetEnvironmentVariable("INAZUMA_GROUP_ROUNDS")?.Split('-') is [var a, var b] ? (int.Parse(a), int.Parse(b)) : (0, 200);
        long groups = 0;
        GroupingWatch watch = new();
        for (int round = from; round < to; round++)
        {
            Random random = new(55000000 + round);
            string[] order = s_orders[random.Next(s_orders.Length)];
            int[] sizes = [0, 1, 2, 64, 65, 200, 300, 1500];
            using Made made = new();
            MemoryBatchSource source = made.Random(random.Next(), sizes[random.Next(sizes.Length)], random.Next(3) * 0.2, [.. order.Select(k => (k, new SortKey(random.Next(3) == 0, random.Next(2) == 0)))]);
            try
            {
                // The leading columns of the order, in any order of them.
                string[] by = [.. order.Take(random.Next(1, order.Length + 1)).OrderBy(_ => random.Next())];
                List<(string, ScalarExpr)> keys = [.. by.Select(k => (random.Next(3) == 0 ? "g" + k : k, Col(k)))];
                if (random.Next(5) == 0) keys.Add(("again", Col(by[0])));
                (string, ScalarExpr)[] results = [.. s_aggregates.Where(_ => random.Next(4) == 0)];
                LogicalPlan input = Scan(0);
                if (random.Next(3) == 0) input = LogicalPlan.NewFilter(input, ScalarExpr.NewBinary(BinaryOp.NotEq, Col("S"), ScalarExpr.NewLiteral(LiteralValue.NewInt16(1))));
                // At times the rows of a join that keeps their order: those with a key the table has (no null one).
                bool joined = random.Next(4) == 0;
                if (joined) input = Join(input, Scan(0), [order[0]], JoinKind.Semi);
                bool ordered = random.Next(2) == 0;
                ScalarExpr? having = random.Next(4) == 0 ? ScalarExpr.NewBinary(BinaryOp.Gt, Len, ScalarExpr.NewLiteral(LiteralValue.NewInt32(1))) : null;
                LogicalPlan plan = PlanTests.GroupBy(input, [.. keys], results, having, ordered);
                switch (random.Next(5))
                {
                    case 0 when ordered:
                        plan = LogicalPlan.NewLimit(plan, random.Next(3), (uint)random.Next(1, 40));
                        break;
                    case 1:
                        plan = PlanTests.Project(plan, [.. results.Take(1).Select(static r => (r.Item1, Col(r.Item1))), (keys[0].Item1, Col(keys[0].Item1))]);
                        break;
                    case 2:
                        // What numbers the groups observes their order.
                        ordered = true;
                        plan = LogicalPlan.NewWithRowIndex(PlanTests.GroupBy(input, [.. keys], results, having, true), "row", FSharpOption<uint>.None);
                        break;
                }
                // (The optimizer lets a join beneath a grouping that keeps no order keep none either.)
                if (!joined && random.Next(3) == 0) plan = LogicalOptimizer.optimizeComplete(false, false, [SourceBinding.NewTable(source)], plan);
                int block = 64 << random.Next(3);
                EngineOptions options = new(BlockRows: block, Threads: random.Next(4) switch { 0 => 1, 1 => 2, _ => 5 }, MorselRows: block << random.Next(3), BatchRows: random.Next(3) switch { 0 => 1, 1 => 7, _ => 65536 },
                    GroupRows: random.Next(3) switch { 0 => 1, 1 => 2, _ => 64 }, RunRows: random.Next(3) switch { 0 => 1, 1 => 8, _ => 128 }, GroupAhead: random.Next(4) switch { 0 => 1, 1 => 3, _ => 0 },
                    // Hardly a byte to hold ahead (an item is then begun when the one before it is read), some, or more than there is.
                    AheadBytes: random.Next(3) switch { 0 => 1, 1 => 2000, _ => 64 << 20 }, Merge: false) { Watch = watch };
                groups += Same(plan, [source], options, 1, ordered, [0]).Count;
            }
            catch (Exception e) when (e is not Xunit.Sdk.XunitException)
            {
                throw new InvalidOperationException($"round {round}: {e.Message}", e);
            }
            catch (Xunit.Sdk.XunitException e)
            {
                throw new Xunit.Sdk.XunitException($"round {round}: {e.Message}");
            }
        }
        if (to - from < 200) return;
        Assert.True(groups > 1500, $"only {groups} groups were compared");
        Assert.True(watch.Items >= (to - from) / 2 && watch.Alone >= (to - from) / 50, $"only {watch.Items} items of rows were grouped, and {watch.Alone} groups were too long for one");
    }

    /// <summary>
    /// Which groupings are done as their rows come: those by columns that lead the order the rows are known to come in, all of them and
    /// nothing else, where it is asked for; the others are hashed, as all are without the asking.
    /// </summary>
    [Theory]
    // As the rows come.
    [InlineData("the key of the order", 1)]
    [InlineData("the leading key of two", 1)]
    [InlineData("both keys, the second first", 1)]
    [InlineData("a key under another name", 1)]
    [InlineData("a key twice", 1)]
    [InlineData("rows filtered first", 1)]
    [InlineData("no aggregate", 1)]
    [InlineData("groups kept by a count", 1)]
    [InlineData("the groups of a subplan read once", 1)]
    // Hashed.
    [InlineData("left to the engine", 1)]
    [InlineData("refused", 0)]
    [InlineData("the second key alone", 0)]
    [InlineData("a key the order does not have", 0)]
    [InlineData("a key computed", 0)]
    [InlineData("no key", 0)]
    [InlineData("levels of keys", 0)]
    [InlineData("a table ignored", 0)]
    [InlineData("a table that says no order", 0)]
    [InlineData("the groups of a subplan read twice", 0)]
    [InlineData("rows of a subplan read twice", 0)]
    [InlineData("a key's name on two columns", 0)]
    [InlineData("a key of rows beside it", 0)]
    public void AGroupingIsDoneAsItsRowsCome_WhereItsKeysLeadTheirOrder(string what, int grouped)
    {
        using Made made = new();
        (string, SortKey)[] byIThenT = [("I", new SortKey()), ("T", new SortKey(true, true))];
        MemoryBatchSource rows = made.Random(1, 250, 0.2, byIThenT), byI = made.Random(1, 250, 0.2, s_byI), ignored = made.Random(1, 250, 0.2, byIThenT, DeclaredOrder.Ignore);
        Random random = new(8);
        MemoryBatchSource unordered = made.Of([.. Enumerable.Range(0, 150).Select(_ => Tables.Random(random, 0.2))], 11);
        (string, ScalarExpr)[] sums = [("n", Len), ("s", PlanTests.Agg(AggKind.Sum, Col("S"))), ("last", PlanTests.Agg(AggKind.Last, Col("V")))];
        LogicalPlan ByI(LogicalPlan input) => PlanTests.GroupBy(input, [("I", Col("I"))], sums, inOrder: false);
        LogicalPlan shared = LogicalPlan.NewShared(1, ByI(Scan(0))), sharedRows = LogicalPlan.NewShared(2, Scan(0));
        (LogicalPlan Plan, IBatchSource Source, bool? Group) made_ = what switch
        {
            "the key of the order" => (ByI(Scan(0)), byI, true),
            "the leading key of two" => (ByI(Scan(0)), rows, true),
            "both keys, the second first" => (PlanTests.GroupBy(Scan(0), [("T", Col("T")), ("I", Col("I"))], sums, inOrder: false), rows, true),
            "a key under another name" => (PlanTests.GroupBy(Scan(0), [("k", Col("I"))], sums, inOrder: false), rows, true),
            "a key twice" => (PlanTests.GroupBy(Scan(0), [("I", Col("I")), ("k", Col("I"))], sums, inOrder: false), rows, true),
            "rows filtered first" => (ByI(LogicalPlan.NewFilter(Scan(0), ScalarExpr.NewBinary(BinaryOp.NotEq, Col("S"), ScalarExpr.NewLiteral(LiteralValue.NewInt16(1))))), rows, true),
            "no aggregate" => (PlanTests.GroupBy(Scan(0), [("I", Col("I"))], [], inOrder: false), rows, true),
            "groups kept by a count" => (PlanTests.GroupBy(Scan(0), [("I", Col("I"))], sums, ScalarExpr.NewBinary(BinaryOp.Gt, Len, ScalarExpr.NewLiteral(LiteralValue.NewInt32(2))), false), rows, true),
            "the groups of a subplan read once" => (LogicalPlan.NewShared(1, ByI(Scan(0))), rows, true),
            "left to the engine" => (ByI(Scan(0)), rows, null),
            "refused" => (ByI(Scan(0)), rows, false),
            "the second key alone" => (PlanTests.GroupBy(Scan(0), [("T", Col("T"))], sums, inOrder: false), rows, true),
            "a key the order does not have" => (PlanTests.GroupBy(Scan(0), [("I", Col("I")), ("S", Col("S"))], sums, inOrder: false), rows, true),
            "a key computed" => (PlanTests.GroupBy(Scan(0), [("I", ScalarExpr.NewBinary(BinaryOp.Add, Col("I"), Col("I")))], sums, inOrder: false), rows, true),
            "no key" => (PlanTests.Project(Scan(0), ("n", Len), ("s", PlanTests.Agg(AggKind.Sum, Col("S")))), rows, true),
            "levels of keys" => (PlanTests.GroupingSets(Scan(0), [("I", Col("I")), ("T", Col("T"))], [("n", Len)], [PlanTests.Level(0, 0, 1), PlanTests.Level(1, 0)], inOrder: false), rows, true),
            "a table ignored" => (ByI(Scan(0)), ignored, true),
            "a table that says no order" => (ByI(Scan(0)), unordered, true),
            "the groups of a subplan read twice" => (LogicalPlan.NewUnion(shared, shared, true), rows, true),
            "rows of a subplan read twice" => (LogicalPlan.NewUnion(ByI(sharedRows), ByI(sharedRows), true), rows, true),
            "a key's name on two columns" => (ByI(LogicalPlan.NewRename(Scan(0), ListModule.OfArray(["L"]), ListModule.OfArray(["I"]))), rows, true),
            // A key that reads the rows beside its own is no column of the order (and its rows go through a stage of windows first, which holds them).
            "a key of rows beside it" => (PlanTests.GroupBy(Scan(0), [("I", Col("I")), ("most", WindowTests.Over(PlanTests.Agg(AggKind.Max, Col("S")), [Col("I")]))], sums, inOrder: false), rows, true),
            _ => throw new ArgumentException(what),
        };
        foreach (int threads in (int[])[1, 5])
        {
            EngineOptions options = s_small with { Threads = threads, GroupRows = 8 };
            List<string> hashed = Rows(made_.Plan, [made_.Source], options, 0, []), got = Rows(made_.Plan, [made_.Source], options with { Group = made_.Group }, grouped, grouped == 0 ? [] : [0]);
            hashed.Sort(StringComparer.Ordinal);
            got.Sort(StringComparer.Ordinal);
            Assert.Equal(hashed, got);
            Assert.NotEmpty(got);
        }
    }

    /// <summary>
    /// What is above and beneath such a grouping: its groups come in the order of the rows, whether the plan asks for it or not, so
    /// a join above it merges by its keys, a grouping of a merged join's rows by the join's key is done as they come, and a sort of
    /// its groups by their keys is left out (no stage sorts); the rows are the hashed plan's.
    /// </summary>
    [Theory]
    [InlineData("a merged join's rows grouped by its key", 1, 1, false)]
    [InlineData("a merged join's rows grouped by the right key", 1, 1, false)]
    [InlineData("groups merged with a table", 1, 1, false)]
    [InlineData("groups of groups", 2, 0, false)]
    [InlineData("groups sorted by their key", 1, 0, true)]
    [InlineData("groups sorted the other way", 1, 0, true)]
    [InlineData("the first groups of those sorted by their key", 1, 0, true)]
    [InlineData("the first groups behind a filter, sorted by their sum", 1, 0, true)]
    [InlineData("a table sorted by the order it says", 0, 0, true)]
    public void AGroupingAsItsRowsCome_GivesItsGroupsInTheirOrder(string what, int grouped, int merged, bool ordered)
    {
        using Made made = new();
        MemoryBatchSource left = made.Random(1, 300, 0.2, s_byI), right = made.Random(2, 200, 0.2, s_byI);
        (string, ScalarExpr)[] sums = [("n", Len), ("s", PlanTests.Agg(AggKind.Sum, Col("S"))), ("top", PlanTests.Agg(AggKind.Max, Col("T")))];
        LogicalPlan ByI(LogicalPlan input, string key = "I") => PlanTests.GroupBy(input, [(key, Col(key))], sums, inOrder: false);
        LogicalPlan joined = Join(Scan(0), Scan(1), ["I"], JoinKind.Inner, ordered: false);
        LogicalPlan BySum(LogicalPlan groups) => PlanTests.Sort(groups, (Col("s"), false, true), (Col("I"), false, true));
        long LeastSum() => long.Parse(Rows(BySum(ByI(Scan(0))), [left, right], s_small, 0)[0].Split('|')[2]);
        // How many stages sort: none where the rows come in the order asked for.
        (LogicalPlan Plan, int[] LeansOn, int Sorts) made_ = what switch
        {
            "a merged join's rows grouped by its key" => (ByI(joined), [0, 1], 0),
            "a merged join's rows grouped by the right key" => (ByI(joined, "I_r"), [0, 1], 0),
            "groups merged with a table" => (Join(ByI(Scan(0)), Scan(1), ["I"], JoinKind.Left, ordered: false), [0, 1], 0),
            "groups of groups" => (PlanTests.GroupBy(ByI(Scan(0)), [("I", Col("I"))], [("groups", Len), ("rows", PlanTests.Agg(AggKind.Sum, Col("n")))], inOrder: false), [0], 0),
            "groups sorted by their key" => (PlanTests.Sort(ByI(Scan(0)), (Col("I"), false, true)), [0], 0),
            // Not the order they come in: they are sorted.
            "groups sorted the other way" => (PlanTests.Sort(ByI(Scan(0)), (Col("I"), true, true)), [0], 1),
            "the first groups of those sorted by their key" => (LogicalPlan.NewLimit(PlanTests.Sort(ByI(Scan(0)), (Col("I"), false, true)), 2, 5), [0], 0),
            // Sorted by their sums, all but those of the least sum, and sorted so again: the second sort is left out, and the limit above it
            // is no limit of the first one, whose first rows the filter between them takes away.
            "the first groups behind a filter, sorted by their sum" => (LogicalPlan.NewLimit(PlanTests.Sort(LogicalPlan.NewFilter(BySum(ByI(Scan(0))), ScalarExpr.NewBinary(BinaryOp.Gt, Col("s"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(LeastSum())))), (Col("s"), false, true), (Col("I"), false, true)), 1, 4), [0], 1),
            "a table sorted by the order it says" => (PlanTests.Sort(Scan(0), (Col("I"), false, true)), [0], 0),
            _ => throw new ArgumentException(what),
        };
        IBatchSource[] sources = [left, right];
        foreach (int threads in (int[])[1, 5])
        {
            EngineOptions options = s_small with { Threads = threads, GroupRows = 8, Merge = merged > 0 };
            Assert.NotEmpty(Same(made_.Plan, sources, options, grouped, ordered, made_.LeansOn, merged));
        }
        var (stages, _) = Kaminari.Inazuma.Binding.PlanBinder.Bind(made_.Plan, [.. sources.Select(SourceBinding.NewTable)], null, null, merge: merged > 0, group: true, out _, out _, out _, out _);
        Assert.Equal(made_.Sorts, stages.Count(static s => s.Sink is SortSink));
        if (what == "a table sorted by the order it says")
        {
            // Left out as well where joins alone are to be merged, the table leaned on.
            var (merging, _) = Kaminari.Inazuma.Binding.PlanBinder.Bind(made_.Plan, [.. sources.Select(SourceBinding.NewTable)], null, null, merge: true, group: false, out int[] leaned, out _, out _, out _);
            Assert.DoesNotContain(merging, static s => s.Sink is SortSink);
            Assert.Equal([0], leaned);
        }
        // Without the asking every sort is one.
        if (what.Contains("sorted"))
            Assert.Contains(Kaminari.Inazuma.Binding.PlanBinder.Bind(made_.Plan, [.. sources.Select(SourceBinding.NewTable)]).Stages, static s => s.Sink is SortSink);
    }

    /// <summary>
    /// A group that is longer than all else: of 5,000 rows 3,000 have one key, in batches of a few rows, with one group handed on at a
    /// time. It comes once, with all its rows, its first and last values those of its first and last rows, its distinct values counted once.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(5)]
    public void AGroupOverManyBatches_IsOneGroup(int threads)
    {
        using Made made = new();
        Row[] rows = [.. Enumerable.Range(0, 5000).Select(static i => R(i < 1000 ? i / 4 : i < 4000 ? 250 : i / 4, i, $"t{i}", $"v{i % 7}", (short)(i % 5)))];
        MemoryBatchSource source = made.Of(rows, 3, s_byI);
        LogicalPlan plan = PlanTests.GroupBy(Scan(0), [("I", Col("I"))],
            [("n", Len), ("first", PlanTests.Agg(AggKind.First, Col("T"))), ("last", PlanTests.Agg(AggKind.Last, Col("T"))), ("d", PlanTests.Agg(AggKind.Count, Col("V"), distinct: true)), ("s", PlanTests.Agg(AggKind.Sum, Col("L"))), ("most", PlanTests.Agg(AggKind.Max, Col("V")))], inOrder: false);
        List<string> got = Same(plan, [source], new(BlockRows: 64, MorselRows: 64, BatchRows: 50, Threads: threads, GroupRows: 1), 1, ordered: false, [0]);
        Assert.Equal(250 + 1 + 250, got.Count);
        Assert.Contains($"250|3000|t1000|t3999|7|{Enumerable.Range(1000, 3000).Sum(static i => (long)i)}|v6", got);
    }

    /// <summary>
    /// A table that says an order its rows do not come in: where it has that checked, the query fails, naming the row (by the table's own
    /// check; by the grouping's, which names the key, its direction and its nulls' end, where the table leaves the check to whoever
    /// leans on its order); where it is trusted, the query ends, and a group whose rows do not stand together comes more than once.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(5)]
    public void ATableOutOfTheOrderItSays_FailsTheGroupingOrGivesAGroupTwice(int threads)
    {
        using Made made = new();
        EngineOptions options = s_small with { Threads = threads, Group = true, GroupRows = 4 };
        LogicalPlan plan = PlanTests.GroupBy(Scan(0), [("I", Col("I"))], [("n", Len)], inOrder: false);
        InvalidDataException wrong = Assert.Throws<InvalidDataException>(() => Rows(plan, [made.Of(Pairs(400, false), 7, s_byI, name: "lying")], options, 1, [0]));
        Assert.StartsWith("Row 101 of 'lying' sorts before the row above it by 'I': 50 after 150", wrong.Message);
        Assert.Contains("groups are made as its rows come", wrong.Message);

        // A table that checks nothing itself, and asks whoever leans on its order to: the grouping does.
        FSharpList<ColumnOrder> byI = ListModule.OfArray([new ColumnOrder("I", false, FSharpValueOption<bool>.Some(true))]);
        MergeJoinTests.Saying asking = new(made.Of(Pairs(400, false), 7, name: "asking"), byI, checks: true);
        wrong = Assert.Throws<InvalidDataException>(() => Rows(plan, [asking], options, 1, [0]));
        Assert.Equal(
            "Row 101 of the rows a grouping reads sorts before the row above it by 'I' (key 1 of the order): 50 after 150, while the rows were taken to come sorted by it ascending, nulls last, "
            + "as the table 'asking' says, and the groups are made as the rows come in that order. Give or open the table 'asking' with DeclaredOrder.Ignore to have the grouping done without it.",
            wrong.Message);

        // The second key of two, descending and nulls first where the first is neither: that one is in order, and "c" comes after "b" among the rows of one key.
        FSharpList<ColumnOrder> down = ListModule.OfArray([new ColumnOrder("I", false, FSharpValueOption<bool>.Some(true)), new ColumnOrder("T", true, FSharpValueOption<bool>.Some(false))]);
        MergeJoinTests.Saying pairs = new(made.Of([R(2, t: "a"), R(3, t: null), R(3, t: "b"), R(3, t: "c"), R(null, t: "z")], 2, name: "pairs"), down, checks: true);
        wrong = Assert.Throws<InvalidDataException>(() => Rows(PlanTests.GroupBy(Scan(0), [("T", Col("T")), ("I", Col("I"))], [("n", Len)], inOrder: false), [pairs], options, 1, [0]));
        Assert.Equal(
            "Row 3 of the rows a grouping reads sorts before the row above it by 'T' (key 2 of the order): \"c\" after \"b\", while the rows were taken to come sorted by it descending, nulls first, "
            + "as the table 'pairs' says, and the groups are made as the rows come in that order. Give or open the table 'pairs' with DeclaredOrder.Ignore to have the grouping done without it.",
            wrong.Message);

        // Trusted: 200 keys and a null, two of them torn in two by the rows that changed places.
        List<string> trusted = Rows(plan, [new MergeJoinTests.Saying(asking, byI, checks: false)], options, 1, [0]);
        Assert.Equal(201 + 2, trusted.Count);
        Assert.Equal(401, trusted.Sum(static row => int.Parse(row.Split('|')[1])));

        // However many groups a lot holds, and all in one: a key is looked for nowhere, its rows are a group where they stand together.
        foreach (int runRows in (int[])[1, 128])
        {
            trusted = Rows(plan, [new MergeJoinTests.Saying(asking, byI, checks: false)], options with { GroupRows = 65536, RunRows = runRows }, 1, [0]);
            Assert.Equal(201 + 2, trusted.Count);
            Assert.Equal(2, trusted.Count(static row => row.StartsWith("50|")));
            Assert.Equal(401, trusted.Sum(static row => int.Parse(row.Split('|')[1])));
        }
    }

    /// <summary>
    /// Groups of one row and of hundreds, in batches that are slices of longer ones, cut inside groups and exactly where one starts (a
    /// group that begins with a batch, one that goes on over the ends of several): each group is one, with every kind of aggregate, the
    /// first and last rows among them, whether every block is cut where its groups start, only those of long groups, or none, in one
    /// lot of groups or many, on one thread or several.
    /// </summary>
    [Theory]
    [InlineData(1, 65536, 1)]
    [InlineData(128, 65536, 5)]
    [InlineData(1, 3, 5)]
    [InlineData(128, 3, 1)]
    [InlineData(8, 64, 2)]
    [InlineData(100_000, 65536, 1)]
    public void GroupsThatStartWithABatchOrGoOnOverItsEnd_AreEachOne(int runRows, int groupRows, int threads)
    {
        int[] lengths = [1, 1, 3, 700, 1, 64, 64, 2, 130, 5, 1, 1, 300, 64, 7, 128, 129, 127];
        Random random = new(20261225);
        List<Row[]> segments = [];
        List<Row> rows = [];
        const int Groups = 54;
        for (int g = 0; g < Groups; g++)
        {
            // A batch ends before some groups: they start with the next one.
            if (g % 5 == 3 && rows.Count > 0)
            {
                segments.Add([.. rows]);
                rows.Clear();
            }
            int? key = g == Groups - 1 ? null : g;
            for (int i = 0; i < lengths[g % lengths.Length]; i++) rows.Add(Tables.Random(random, 0.2) with { I = key });
        }
        segments.Add([.. rows]);
        List<RecordBatch> batches = [.. segments.SelectMany(segment => Tables.Batches(random, segment))];
        try
        {
            Assert.Contains(batches, static b => b.Column(0).Data.Offset > 0);
            MemoryBatchSource source = new("rows", batches[0].Schema, batches, s_byI, DeclaredOrder.Check);
            LogicalPlan plan = PlanTests.GroupBy(Scan(0), [("I", Col("I"))], s_aggregates, inOrder: true);
            List<string> got = Same(plan, [source], s_small with { Threads = threads, GroupRows = groupRows, RunRows = runRows }, 1, ordered: true, [0]);
            Assert.Equal(Groups, got.Count);
            Assert.Equal(Enumerable.Range(0, Groups).Select(g => $"{(g == Groups - 1 ? "~" : g.ToString())}|{lengths[g % lengths.Length]}|"), got.Select(static row => row[..(row.IndexOf('|', row.IndexOf('|') + 1) + 1)]));
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }

    /// <summary>
    /// Keys of the kinds the rows of the other tests do not have, grouped as they come: 16-bit floats (whose rows are compared one pair
    /// at a time: their groups are found by hashing), doubles, binaries of a fixed size, of the width of a number and of another, and
    /// booleans alone. A zero is one key with or without its sign and every NaN is one, read back as the hashed grouping reads them:
    /// without the sign, without the payload; a binary of eight bytes comes back as bytes.
    /// </summary>
    [Theory]
    [InlineData("half", 5)]
    [InlineData("double", 5)]
    [InlineData("fixed 8", 5)]
    [InlineData("fixed 5", 5)]
    [InlineData("boolean", 3)]
    public void KeysOfEveryKind_AreReadBackAsTheHashedGroupingReadsThem(string kind, int groups)
    {
        var pool = Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance;
        IArrowArray Fixed(int width, params string?[] values)
        {
            ArrowBuffer.Builder<byte> bytes = new();
            ArrowBuffer.BitmapBuilder valid = new();
            foreach (string? value in values)
            {
                bytes.AppendRange(System.Text.Encoding.ASCII.GetBytes((value ?? "").PadRight(width, '.')));
                valid.Append(value is not null);
            }
            return new Apache.Arrow.Arrays.FixedSizeBinaryArray(new ArrayData(new Apache.Arrow.Types.FixedSizeBinaryType(width), values.Length, values.Count(static v => v is null), 0, [valid.Build(pool), bytes.Build(pool)]));
        }
        // Each in ascending order, nulls last: the order the table says.
        IArrowArray keys = kind switch
        {
            "half" => new HalfFloatArray.Builder().AppendRange([(Half)(-1), (Half)(-0.0), (Half)0, (Half)0, (Half)1, (Half)1, Half.NaN, BitConverter.UInt16BitsToHalf(0x7E01)]).AppendNull().AppendNull().Build(pool),
            "double" => new DoubleArray.Builder().AppendRange([-1, -0.0, 0, 0, 1, 1, double.NaN, BitConverter.UInt64BitsToDouble(0x7FF8_0000_0000_0001)]).AppendNull().AppendNull().Build(pool),
            "fixed 8" => Fixed(8, "aaaaaaaa", "aaaaaaaa", "aaaaaaab", "b", "b", "b", "c", null, null, null),
            "fixed 5" => Fixed(5, "aaaaa", "aaaaa", "aaaab", "b", "b", "b", "c", null, null, null),
            _ => new BooleanArray.Builder().AppendRange([false, false, false, true, true, true, true]).AppendNull().AppendNull().AppendNull().Build(pool),
        };
        Schema schema = new([new Field("k", keys.Data.DataType, true), new Field("v", Apache.Arrow.Types.Int64Type.Default, true)], null);
        using RecordBatch all = new(schema, [keys, new Int64Array.Builder().AppendRange(Enumerable.Range(0, keys.Length).Select(static i => 1L << i)).Build(pool)], keys.Length);
        // In batches of three rows: slices, and a group over the end of one.
        List<RecordBatch> batches = [.. Enumerable.Range(0, (all.Length + 2) / 3).Select(b => new RecordBatch(schema,
            Enumerable.Range(0, 2).Select(c => ArrowArrayFactory.Slice(all.Column(c), 3 * b, Math.Min(3, all.Length - 3 * b))), Math.Min(3, all.Length - 3 * b)))];
        MemoryBatchSource source = new("rows", schema, batches, [("k", new SortKey())], DeclaredOrder.Check);
        LogicalPlan plan = PlanTests.GroupBy(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), source.Schema), [("k", Col("k"))], [("n", Len), ("s", PlanTests.Agg(AggKind.Sum, Col("v")))], inOrder: true);
        foreach (int runRows in (int[])[1, 128])
        {
            List<string> hashed = Read(new(BlockRows: 64, Threads: 1, Group: false), 0), got = Read(new(BlockRows: 64, Threads: 1, Group: true, GroupRows: 2, RunRows: runRows), 1);
            Assert.Equal(hashed, got);
            // The same of items of a batch or two, grouped by any thread: a table of each, of whichever kind.
            GroupingWatch watch = new();
            Assert.Equal(hashed, Read(new(BlockRows: 64, Threads: 5, BatchRows: 2, Group: true, GroupRows: 2, RunRows: runRows) { Watch = watch }, 1));
            Assert.True(watch.Items >= 3, $"{watch.Items} items");
            Assert.Equal(groups, got.Count);
            // Every row is in one group, and the rows of a group stand together: its sum is of neighbouring powers of two.
            Assert.Equal((1L << all.Length) - 1, got.Sum(static row => long.Parse(row.Split('|')[2])));
            Assert.All(got, static row => Assert.True(long.Parse(row.Split('|')[2]) is var sum && (sum / (sum & -sum) & (sum / (sum & -sum) + 1)) == 0, row));
        }

        List<string> Read(EngineOptions options, int grouped)
        {
            CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], options);
            Assert.Equal(grouped, query.Grouped);
            using IBatchStream stream = query.Execute();
            List<string> rows = [];
            while (stream.ReadNextRecordBatch() is { } batch)
            {
                using (batch)
                {
                    for (int i = 0; i < batch.Length; i++) rows.Add(string.Join("|", Enumerable.Range(0, batch.ColumnCount).Select(c => batch.Column(c) switch
                    {
                        var a when a.IsNull(i) => "~",
                        HalfFloatArray a => BitConverter.HalfToUInt16Bits(a.GetValue(i)!.Value).ToString("X4"),
                        DoubleArray a => BitConverter.DoubleToUInt64Bits(a.GetValue(i)!.Value).ToString("X16"),
                        BooleanArray a => a.GetValue(i).ToString(),
                        Apache.Arrow.Arrays.FixedSizeBinaryArray a => System.Text.Encoding.ASCII.GetString(a.GetBytes(i)),
                        BinaryViewArray a => System.Text.Encoding.ASCII.GetString(a.GetBytes(i)),
                        BinaryArray a => System.Text.Encoding.ASCII.GetString(a.GetBytes(i)),
                        Int64Array a => a.GetValue(i).ToString(),
                        UInt32Array a => a.GetValue(i).ToString(),
                        var a => throw new NotSupportedException(a.Data.DataType.Name),
                    })));
                }
            }
            return rows;
        }
    }

    /// <summary>
    /// Which way a table finds its groups goes by the kind of its keys: doubles are compared many rows at a time, and a group starts
    /// wherever the key changes; 16-bit floats would take a call for each pair of rows, and their groups are found by hashing. A table
    /// trusted to come in an order it does not come in shows which: a key whose rows stand apart is two groups one way, one the other
    /// (within one lot of groups).
    /// </summary>
    [Theory]
    [InlineData(false, 3)]
    [InlineData(true, 2)]
    public void TheKindOfAKey_SaysWhetherItsGroupsAreFoundWhereTheyStart(bool halves, int groups)
    {
        var pool = Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance;
        using IArrowArray keys = halves ? new HalfFloatArray.Builder().AppendRange([(Half)1, (Half)2, (Half)2, (Half)1]).Build(pool) : new DoubleArray.Builder().AppendRange([1, 2, 2, 1]).Build(pool);
        using IArrowArray values = new Int64Array.Builder().AppendRange([1, 2, 4, 8]).Build(pool);
        Schema schema = new([new Field("k", keys.Data.DataType, true), new Field("v", Int64Type.Default, true)], null);
        MemoryBatchSource source = new("rows", schema, [new RecordBatch(schema, [keys, values], 4)], [("k", new SortKey())], DeclaredOrder.Trust);
        LogicalPlan plan = PlanTests.GroupBy(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), source.Schema), [("k", Col("k"))], [("s", PlanTests.Agg(AggKind.Sum, Col("v")))], inOrder: false);
        foreach (int runRows in (int[])[1, 128])
        {
            CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], new(BlockRows: 64, Threads: 1, Group: true, RunRows: runRows));
            Assert.Equal(1, query.Grouped);
            using IBatchStream stream = query.Execute();
            List<long> sums = [];
            while (stream.ReadNextRecordBatch() is { } batch)
            {
                using (batch) sums.AddRange(((Int64Array)batch.Column(1)).Select(static s => s!.Value));
            }
            Assert.Equal(halves ? [9, 6] : [1, 6, 8], sums);
            Assert.Equal(groups, sums.Count);
        }
    }

    /// <summary>
    /// What a table takes of rows whose groups its caller knows the starts of (<see cref="AggregateTable.AppendRuns"/>): the rows above
    /// the first start go on with the last group, each start begins a new one whatever its key, one row of a block or all of them; the
    /// keys and aggregates are read back group by group. The first rows of a table begin a group, starts ascend within the block, and
    /// such a table and one that finds its groups by their keys are two kinds: neither takes rows the other's way, nor the other's groups.
    /// </summary>
    [Fact]
    public unsafe void RowsWhoseGroupsAreKnownByTheirStarts_GoToThoseGroups()
    {
        IArrowType int64 = Apache.Arrow.Types.Int64Type.Default;
        AggregateSink sink = new([new GroupKey(0, int64, StorageType.Int64)],
        [
            new Aggregate(AggKind.Len, -1, int64, 0, Apache.Arrow.Types.UInt32Type.Default, Len), new Aggregate(AggKind.Sum, 1, int64, 0, int64, Col("v")), new Aggregate(AggKind.Max, 1, int64, 0, int64, Col("v")),
            new Aggregate(AggKind.First, 1, int64, 0, int64, Col("v")), new Aggregate(AggKind.Last, 1, int64, 0, int64, Col("v")),
        ], inOrder: false);
        using BlockScratch scratch = new();
        using Kaminari.Sazanami.Buffers.NativeArray<long> keys = new(8), values = new(8);
        ColumnBlock[] Block(long[] k, long[] v)
        {
            k.CopyTo(keys.Span);
            v.CopyTo(values.Span);
            return [ColumnBlock.Flat(StorageType.Int64, keys.Pointer, null, k.Length), ColumnBlock.Flat(StorageType.Int64, values.Pointer, null, v.Length)];
        }
        long[] Column(AggregateTable table, int column)
        {
            ColumnBlock block = table.Block(column, 0, table.Groups, scratch);
            return block.Storage == StorageType.UInt32 ? [.. new ReadOnlySpan<uint>(block.Values, table.Groups).ToArray().Select(static x => (long)x)] : new ReadOnlySpan<long>(block.Values, table.Groups).ToArray();
        }

        using AggregateTable table = new(sink);
        table.Begin(0);
        // No group yet for rows to go on with.
        Assert.Throws<ArgumentException>(() => table.AppendRuns(Block([7, 7], [1, 2]), 2, [], scratch));
        Assert.Throws<ArgumentException>(() => table.AppendRuns(Block([7, 7], [1, 2]), 2, [1], scratch));
        Assert.Equal(0, table.Groups);
        // Starts that do not ascend, or lie outside the block: no group is made of them.
        table.AppendRuns(Block([7, 7, 7, 8, 8], [1, 2, 3, 40, 5]), 5, [0, 3], scratch);
        foreach (int[] starts in (int[][])[[2, 2], [3, 1], [1, 5], [-1, 2], [5]])
        {
            Assert.Throws<ArgumentException>(() => table.AppendRuns(Block([8, 8, 9, 9, 9], [1, 1, 1, 1, 1]), 5, starts, scratch));
            Assert.Equal(2, table.Groups);
        }
        // Rows of the last group alone; a block that is one new group; the last group, then two new ones, the key of one met before; every row a group.
        table.AppendRuns(Block([8, 8], [6, 7]), 2, [], scratch);
        table.AppendRuns(Block([9, 9, 9], [100, 300, 200]), 3, [0], scratch);
        table.AppendRuns(Block([9, 7, 7, 3], [1, 10, 20, 30]), 4, [1, 3], scratch);
        table.AppendRuns(Block([4, 5, 6], [1, 2, 3]), 3, [0, 1, 2], scratch);
        table.Settle(threads: 1);
        Assert.Equal([7, 8, 9, 7, 3, 4, 5, 6], Column(table, 0));
        Assert.Equal([3, 4, 4, 2, 1, 1, 1, 1], Column(table, 1));
        Assert.Equal([6, 58, 601, 30, 30, 1, 2, 3], Column(table, 2));
        Assert.Equal([3, 40, 300, 20, 30, 1, 2, 3], Column(table, 3));
        Assert.Equal([1, 40, 100, 10, 30, 1, 2, 3], Column(table, 4));
        Assert.Equal([3, 7, 1, 20, 30, 1, 2, 3], Column(table, 5));

        // Two kinds of table.
        using AggregateTable listed = new(sink), hashed = new(sink), other = new(sink);
        foreach (AggregateTable each in (AggregateTable[])[listed, hashed, other]) each.Begin(0);
        listed.AppendRuns(Block([1, 2], [1, 2]), 2, [0, 1], scratch);
        hashed.Append(Block([1, 2], [1, 2]), 2, scratch);
        other.Append(Block([2, 3], [1, 2]), 2, scratch);
        Assert.Throws<InvalidOperationException>(() => listed.Append(Block([1, 2], [1, 2]), 2, scratch));
        Assert.Throws<InvalidOperationException>(() => hashed.AppendRuns(Block([3], [1]), 1, [0], scratch));
        Assert.Throws<InvalidOperationException>(() => hashed.Merge(listed, new int[2]));
        Assert.Throws<InvalidOperationException>(() => listed.Merge(other, new int[2]));
        Assert.Throws<InvalidOperationException>(listed.Partition);
        Assert.Equal((2, 2), (listed.Groups, hashed.Groups));
        // Without keys there is one group, and nothing to start.
        using AggregateTable keyless = new(new AggregateSink([], sink.Aggregates, inOrder: false));
        Assert.Throws<InvalidOperationException>(() => keyless.AppendRuns(Block([1], [1])[1..], 1, [], scratch));
    }

    /// <summary>
    /// A rename that leaves two columns with one name says no order by it: the rows come in the order of the one renamed, and the
    /// name is read as the other. A sort by the name sorts, and a grouping by it is hashed, whatever is asked for.
    /// </summary>
    [Fact]
    public void ARenameThatLeavesTwoColumnsOneName_SaysNoOrderByIt()
    {
        using Made made = new();
        // In the order of L; I is another matter.
        MemoryBatchSource source = made.Of([.. Enumerable.Range(0, 300).Select(static i => R((i * 7 + 3) % 11, i / 3, $"t{i % 4}", s: (short)(i % 5)))], 13, [("L", new SortKey())]);
        LogicalPlan renamed = LogicalPlan.NewRename(Scan(0), ListModule.OfArray(["L"]), ListModule.OfArray(["I"]));
        LogicalPlan sorted = PlanTests.Sort(PlanTests.Project(renamed, ("I", Col("I")), ("T", Col("T")), ("S", Col("S"))), (Col("I"), false, true), (Col("T"), false, true), (Col("S"), false, true));
        LogicalPlan groups = PlanTests.GroupBy(PlanTests.Project(renamed, ("k", Col("I")), ("v", Col("S"))), [("k", Col("k"))], [("n", Len), ("s", PlanTests.Agg(AggKind.Sum, Col("v")))], inOrder: false);
        foreach (int threads in (int[])[1, 5])
        {
            EngineOptions options = s_small with { Threads = threads, GroupRows = 4, Merge = true };
            Assert.Equal(300, Same(sorted, [source], options, 0, ordered: true, []).Count);
            Assert.Equal(11, Same(groups, [source], options, 0, ordered: false, []).Count);
        }
        var (stages, _) = Kaminari.Inazuma.Binding.PlanBinder.Bind(sorted, [SourceBinding.NewTable(source)], null, null, merge: true, group: true, out _, out _, out _, out _);
        Assert.Contains(stages, static s => s.Sink is SortSink);
    }

    /// <summary>
    /// One grouping read at two places of a plan, bare at one and as a subplan several nodes read at the other, is done one way at
    /// both: hashed, its groups kept whole, in no order a sort above the subplan could be left out for.
    /// </summary>
    [Fact]
    public void AGroupingReadBareAndAsASubplanOfSeveral_IsHashedAtBoth()
    {
        using Made made = new();
        MemoryBatchSource source = made.Random(3, 300, 0.2, s_byI);
        LogicalPlan groups = PlanTests.GroupBy(Scan(0), [("I", Col("I"))], [("n", Len)], inOrder: false);
        LogicalPlan shared = LogicalPlan.NewShared(1, groups);
        LogicalPlan least = LogicalPlan.NewLimit(PlanTests.Sort(shared, (Col("I"), false, true)), 0, 5);
        LogicalPlan plan = Join(Join(groups, least, ["I"], JoinKind.Left, ordered: false), shared, ["I"], JoinKind.Left, ordered: false, suffix: "_c");
        foreach (int threads in (int[])[1, 5])
        {
            List<string> rows = Same(plan, [source], s_small with { Threads = threads, GroupRows = 2 }, 0, ordered: false, []);
            // The five least keys are those of the limit, whichever way the groups came.
            Assert.Equal(5, rows.Count(static row => row.Split('|')[2] != "~"));
        }
        var (stages, _) = Kaminari.Inazuma.Binding.PlanBinder.Bind(plan, [SourceBinding.NewTable(source)], null, null, merge: false, group: true, out _, out _, out _, out _);
        Assert.Contains(stages, static s => s.Sink is SortSink);
    }

    /// <summary>
    /// A sort left out no longer puts its rows in order: a grouping or a merged join above it leans on the table the order rests on,
    /// and checks the rows it reads where that table asks for it, as it does without the sort.
    /// </summary>
    [Fact]
    public void AGroupingOrAMergeAboveASortLeftOut_ChecksTheRowsItReads()
    {
        using Made made = new();
        MemoryBatchSource left = made.Random(1, 200, 0.2, s_byI), right = made.Random(2, 150, 0.2, s_byI);
        LogicalPlan sorted = PlanTests.Sort(Scan(0), (Col("I"), false, true));
        LogicalPlan Groups(LogicalPlan input) => PlanTests.GroupBy(input, [("I", Col("I"))], [("n", Len)], inOrder: false);
        SourceBinding[] sources = [SourceBinding.NewTable(left), SourceBinding.NewTable(right)];
        foreach (LogicalPlan input in (LogicalPlan[])[sorted, Scan(0)])
        {
            var (grouping, _) = Kaminari.Inazuma.Binding.PlanBinder.Bind(Groups(input), sources, null, null, merge: false, group: true, out int[] leaned, out _, out int grouped, out _);
            Assert.Equal((1, "rows"), (grouped, grouping.SelectMany(static s => s.Pipelines).Select(static p => p.Entry).OfType<GroupedInput>().Single().Checks));
            Assert.Equal([0], leaned);
            var (merging, _) = Kaminari.Inazuma.Binding.PlanBinder.Bind(Join(input, Scan(1), ["I"], JoinKind.Inner), sources, null, null, merge: true, group: false, out leaned, out int merged, out _, out _);
            MergeJoin join = merging.SelectMany(static s => s.Pipelines).Select(static p => p.Entry).OfType<MergeJoin>().Single();
            Assert.Equal((1, "rows", "rows"), (merged, join.ChecksLeft, join.ChecksRight));
            Assert.Equal([0, 1], leaned);
        }
        // A table that leaves the check to whoever leans on it, its rows out of order: the grouping above the sort left out is the one to tell.
        FSharpList<ColumnOrder> byI = ListModule.OfArray([new ColumnOrder("I", false, FSharpValueOption<bool>.Some(true))]);
        MergeJoinTests.Saying asking = new(made.Of(Pairs(400, false), 7, name: "asking"), byI, checks: true);
        InvalidDataException wrong = Assert.Throws<InvalidDataException>(() => Rows(Groups(sorted), [asking], s_small with { Group = true, GroupRows = 4 }, 1, [0]));
        Assert.StartsWith("Row 101 of the rows a grouping reads sorts before the row above it by 'I' (key 1 of the order): 50 after 150", wrong.Message);
        wrong = Assert.Throws<InvalidDataException>(() => MergeJoinTests.Rows(Join(sorted, Scan(1), ["I"], JoinKind.Inner), [asking, right], s_small with { Merge = true }, 1, [0, 1]));
        Assert.Contains("of the left side of a join sorts before the row above it by 'I'", wrong.Message);
    }

    /// <summary>A table that says its rows come in the order of a column that holds nothing: no order to make groups by, they are hashed.</summary>
    [Fact]
    public void AnOrderByAColumnOfNoType_IsNoneToGroupBy()
    {
        Schema schema = new([new Field("N", Apache.Arrow.Types.NullType.Default, true), new Field("V", Apache.Arrow.Types.Int64Type.Default, true)], null);
        using RecordBatch batch = new(schema, [new NullArray(5), new Int64Array.Builder().AppendRange([1, 2, 3, 4, 5]).Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance)], 5);
        MemoryBatchSource rows = new("nothing", schema, [batch]);
        MergeJoinTests.Saying saying = new(rows, ListModule.OfArray([new ColumnOrder("N", false, FSharpValueOption<bool>.Some(true))]), checks: true);
        LogicalPlan plan = PlanTests.GroupBy(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), rows.Schema), [("N", Col("N"))], [("n", Len), ("s", PlanTests.Agg(AggKind.Sum, Col("V")))], inOrder: false);
        Assert.Equal(["~|5|15"], Rows(plan, [saying], s_small with { Group = true }, 0, []));
    }
}

/// <summary>
/// A grouping done as its rows come, as it runs: what it holds, and what is left of it when its reader stops or cancels. Told by
/// what the whole process holds: no other test runs beside these.
/// </summary>
[Collection(nameof(MemoryTests))]
public sealed class GroupedRowsRunTests
{
    private static readonly EngineOptions s_grouping = new(BlockRows: 512, MorselRows: 4096, BatchRows: 4096, GroupRows: 4096);

    /// <summary>The groups of the table by its key (a count, a sum, the greatest value of each), counted and added up.</summary>
    private static LogicalPlan Summed(GeneratedRows rows) => PlanTests.Project(
        PlanTests.GroupBy(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), rows.Schema), [("k", Col("k"))], [("n", PlanTests.Agg(AggKind.Len, null)), ("s", PlanTests.Agg(AggKind.Sum, Col("v"))), ("m", PlanTests.Agg(AggKind.Max, Col("v")))], inOrder: false),
        ("groups", PlanTests.Agg(AggKind.Len, null)), ("n", PlanTests.Agg(AggKind.Sum, Col("n"))), ("s", PlanTests.Agg(AggKind.Sum, Col("s"))), ("m", PlanTests.Agg(AggKind.Sum, Col("m"))));

    // What such a grouping may hold. A lot of groups and what it grows by (a block's more), with what a table of that many keeps for
    // each: for the morsels in flight and the one being made. With threads, the items ahead, one being cut and one read: each the
    // rows of whole batches up to two morsels' rows and of one batch more (a batch of the input is a morsel of the source's, or what
    // was put together of smaller pieces: half a batch more than a batch at most, and a block), as so many groups, and those batches.
    private static long Bound(int threads)
    {
        long lots = (2L * threads + 2) * (s_grouping.GroupRows + s_grouping.BlockRows) * 256;
        long batch = Math.Max(s_grouping.MorselRows, 3L * s_grouping.BatchRows / 2) + s_grouping.BlockRows, item = Math.Max(2L * s_grouping.MorselRows, batch) + batch;
        return lots + (threads == 1 ? 4L * GeneratedRows.BatchRows * 2 * sizeof(long) : (threads + 2) * item * (256 + 2 * sizeof(long)));
    }

    private static (long Held, List<object?[]> Rows) Run(GeneratedRows rows, EngineOptions options, int grouped)
    {
        CompiledQuery query = CompiledQuery.Create(Summed(rows), [SourceBinding.NewTable(rows)], options);
        Assert.Equal(grouped, query.Grouped);
        Kaminari.Sazanami.Buffers.NativeMemoryLedger.ResetPeak();
        long before = Kaminari.Sazanami.Buffers.NativeMemoryLedger.Bytes;
        List<object?[]> result;
        using (IBatchStream stream = query.Execute()) result = Tables.Rows(stream);
        return (Kaminari.Sazanami.Buffers.NativeMemoryLedger.Peak - before, result);
    }

    /// <summary>
    /// A grouping of a table that comes in the order of its key, done as the rows come, holds neither the rows nor the groups: 8
    /// million rows of as many groups, 128 MB made and read, with no more held than some lots of groups and a few batches, and with
    /// threads the items they group ahead of the reader: a bound that follows no table's rows, and that the rows read are several
    /// times; the same grouping hashed holds every group. On one thread and four, the keys checked or not.
    /// </summary>
    [Theory]
    [InlineData(8, 4, false)]
    [InlineData(2, 1, true)]
    public void AGroupingAsItsRowsCome_HoldsNeitherRowsNorGroups(int millions, int threads, bool checks)
    {
        long count = millions * 1_000_000L;
        GeneratedRows rows = new("rows", count, perKey: 1, checks: checks);
        long bound = Bound(threads);
        var (held, result) = Run(rows, s_grouping with { Threads = threads, Group = true }, 1);
        Assert.Equal($"{count}|{count}|{count * (count - 1) / 2}|{count * (count - 1) / 2}", string.Join("|", result.Single()));
        Assert.InRange(held, 1, bound);
        Assert.True(rows.Made >= 3 * bound, $"{rows.Made} bytes were read, against {bound} to be held at most");
        if (millions < 8) return;
        // Hashed, a quarter of the rows hold more than all of them do here: every group is kept, with its key and its states.
        GeneratedRows fewer = new("rows", count / 4, perKey: 1);
        var (hashed, _) = Run(fewer, s_grouping with { Threads = threads, Group = false }, 0);
        Assert.True(hashed >= 40 * fewer.Rows && hashed >= 4 * bound, $"the hashed grouping held {hashed} bytes of {fewer.Rows} groups, this one may hold {bound}");
    }

    /// <summary>
    /// Whatever such a grouping holds when its reader stops after a few batches, or cancels (the table being filled, the lots handed
    /// on and not read, the input's batches), nothing stays allocated; a cancelled read fails as cancelled, and so does every later one.
    /// </summary>
    [Theory]
    [InlineData(1, false)]
    [InlineData(5, false)]
    [InlineData(5, true)]
    public void AGroupingAsItsRowsComeLeftEarlyOrCancelled_LeavesNothing(int threads, bool async)
    {
        long before = Kaminari.Sazanami.Arrow.Interop.NativeMemoryOwner.Live, bytes = Kaminari.Sazanami.Buffers.NativeMemoryLedger.Bytes;
        using (MergeJoinTests.Made made = new())
        {
            MemoryBatchSource source = made.Of([.. Enumerable.Range(0, 20_000).Select(static i => R(i / 2, i, $"a text of the row {i}, too long for a view", $"v{i % 3}", (short)(i % 100)))], 512, s_byI);
            LogicalPlan plan = PlanTests.GroupBy(LogicalPlan.NewFilter(Scan(0), ScalarExpr.NewUnary(UnaryOp.IsNotNull, Col("L"))), [("I", Col("I"))],
                [("n", PlanTests.Agg(AggKind.Len, null)), ("first", PlanTests.Agg(AggKind.First, Col("T"))), ("most", PlanTests.Agg(AggKind.Max, Col("T"))), ("d", PlanTests.Agg(AggKind.Count, Col("V"), distinct: true))], inOrder: false);
            EngineOptions options = new(BlockRows: 256, MorselRows: 1024, BatchRows: 300, Threads: threads, Group: true, GroupRows: 500);
            for (int taken = 0; taken < 5; taken++)
            {
                CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], options);
                Assert.Equal(1, query.Grouped);
                using IBatchStream stream = query.Execute();
                for (int t = 0; t < taken; t++) Read(stream, async)!.Dispose();
            }
            using CancellationTokenSource cancelled = new();
            using (IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], options).Execute())
            {
                Read(stream, async, cancelled.Token)!.Dispose();
                cancelled.Cancel();
                Assert.ThrowsAny<OperationCanceledException>(() =>
                {
                    while (Read(stream, async, cancelled.Token) is { } batch) batch.Dispose();
                });
                Assert.ThrowsAny<OperationCanceledException>(() => Read(stream, !async));
            }
        }
        Assert.Equal(before, Kaminari.Sazanami.Arrow.Interop.NativeMemoryOwner.Live);
        // (The tables of groups are no arrays of a batch: the ledger of all native memory tells of them.)
        Assert.Equal(bytes, Kaminari.Sazanami.Buffers.NativeMemoryLedger.Bytes);

        static RecordBatch? Read(IBatchStream stream, bool async, CancellationToken cancellationToken = default) =>
            async ? stream.ReadNextRecordBatchAsync(cancellationToken).AsTask().GetAwaiter().GetResult() : stream.ReadNextRecordBatch(cancellationToken);
    }

    /// <summary>
    /// Such a grouping that fails after it gave groups (a table whose rows break the order it has checked, told by the table or by the grouping as
    /// it reads; a value of a later group that the reader's own cast does not hold) leaves nothing allocated: not the groups being made, nor the lots handed on.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(5)]
    public void AGroupingAsItsRowsComeThatFails_LeavesNothing(int threads)
    {
        long before = Kaminari.Sazanami.Arrow.Interop.NativeMemoryOwner.Live, bytes = Kaminari.Sazanami.Buffers.NativeMemoryLedger.Bytes;
        using (MergeJoinTests.Made made = new())
        {
            EngineOptions options = new(BlockRows: 64, MorselRows: 64, BatchRows: 7, Threads: threads, Group: true, GroupRows: 4);
            (string, ScalarExpr)[] sums = [("n", PlanTests.Agg(AggKind.Len, null)), ("s", PlanTests.Agg(AggKind.Sum, Col("L"))), ("first", PlanTests.Agg(AggKind.First, Col("T"))), ("d", PlanTests.Agg(AggKind.Count, Col("T"), distinct: true))];
            LogicalPlan groups = PlanTests.GroupBy(Scan(0), [("I", Col("I"))], sums, inOrder: false);
            Assert.Throws<InvalidDataException>(() => GroupedRowsTests.Rows(groups, [made.Of(Pairs(400, false), 7, s_byI, name: "lying")], options, 1, [0]));
            // The same told by the grouping's own check, as it reads the batch: groups of the batches before it are in the making.
            MergeJoinTests.Saying asking = new(made.Of(Pairs(400, false), 7, name: "asking"), Microsoft.FSharp.Collections.ListModule.OfArray([new ColumnOrder("I", false, Microsoft.FSharp.Core.FSharpValueOption<bool>.Some(true))]), checks: true);
            Assert.Throws<InvalidDataException>(() => GroupedRowsTests.Rows(groups, [asking], options, 1, [0]));
            // The sums of the groups from the 32nd on are more than a byte holds: the groups before them were given.
            LogicalPlan narrow = PlanTests.Project(groups, ("I", Col("I")), ("s", ScalarExpr.NewCast(Col("s"), LogicalTypes.Int8, true)));
            Exception failed = Assert.ThrowsAny<Exception>(() => GroupedRowsTests.Rows(narrow, [made.Of(Pairs(400, true), 7, s_byI)], options, 1, [0]));
            Assert.False(failed is Xunit.Sdk.XunitException or UnsupportedPlanException, failed.ToString());
        }
        Assert.Equal(before, Kaminari.Sazanami.Arrow.Interop.NativeMemoryOwner.Live);
        // (The tables of groups are no arrays of a batch: the ledger of all native memory tells of them.)
        Assert.Equal(bytes, Kaminari.Sazanami.Buffers.NativeMemoryLedger.Bytes);
    }

    /// <summary>
    /// What is left when the threads group items of rows and the query stops in the middle of them: cancelled while an item is being
    /// begun (the items begun after it do nothing, those at work stop at their next block, and the read fails as cancelled, as every
    /// later one); an item that fails (the read fails with its failure, and every later one); a reader that needs a few groups only
    /// (few items are ever cut). Nothing stays allocated: not the batches the items hold, nor their tables, nor the lots made and never read.
    /// </summary>
    [Theory]
    [InlineData(5, 0, false)]
    [InlineData(5, 0, true)]
    [InlineData(1, 4, false)]
    [InlineData(2, 8, true)]
    public void ItemsOfAGroupingStoppedOnTheWay_LeaveNothing(int threads, int ahead, bool async)
    {
        long before = Kaminari.Sazanami.Arrow.Interop.NativeMemoryOwner.Live, bytes = Kaminari.Sazanami.Buffers.NativeMemoryLedger.Bytes;
        using (MergeJoinTests.Made made = new())
        {
            MemoryBatchSource source = made.Of([.. Enumerable.Range(0, 30_000).Select(static i => R(i / 2, i, $"a text of the row {i}, too long for a view", $"v{i % 3}", (short)(i % 100)))], 512, s_byI);
            LogicalPlan plan = PlanTests.GroupBy(Scan(0), [("I", Col("I"))],
                [("n", PlanTests.Agg(AggKind.Len, null)), ("first", PlanTests.Agg(AggKind.First, Col("T"))), ("most", PlanTests.Agg(AggKind.Max, Col("T"))), ("d", PlanTests.Agg(AggKind.Count, Col("V"), distinct: true))], inOrder: true);
            EngineOptions options = new(BlockRows: 64, MorselRows: 256, BatchRows: 512, Threads: threads, Group: true, GroupRows: 100, GroupAhead: ahead);

            // Cancelled by the sixth item as it is begun, on whichever thread that is.
            using CancellationTokenSource cancelled = new();
            int begun = 0;
            GroupingWatch stopping = new() { Item = () => { if (Interlocked.Increment(ref begun) == 6) cancelled.Cancel(); } };
            using (IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], options with { Watch = stopping }).Execute())
            {
                Assert.ThrowsAny<OperationCanceledException>(() =>
                {
                    while (Read(stream, async, cancelled.Token) is { } batch) batch.Dispose();
                });
                Assert.ThrowsAny<OperationCanceledException>(() => Read(stream, !async));
            }
            Assert.InRange(stopping.Items, 6, 6 + 2 * Math.Max(ahead, threads));

            // The ninth item fails as it is begun: the groups of the items before it may have been given, never those after it.
            int failing = 0;
            GroupingWatch failed = new() { Item = () => { if (Interlocked.Increment(ref failing) == 9) throw new InvalidOperationException("the ninth item"); } };
            using (IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], options with { Watch = failed }).Execute())
            {
                long groups = 0;
                InvalidOperationException thrown = Assert.Throws<InvalidOperationException>(() =>
                {
                    while (Read(stream, async) is { } batch)
                    {
                        using (batch) groups += batch.Length;
                    }
                });
                Assert.Equal("the ninth item", thrown.Message);
                // (An item is a batch of 512 rows, or the rest of one with the next one's first rows: 256 groups each.)
                Assert.InRange(groups, 0, 8 * 257);
                Assert.Equal("the ninth item", Assert.Throws<InvalidOperationException>(() => Read(stream, !async)).Message);
            }

            // The first groups alone: the items are cut as their groups are asked for, a few ahead.
            GroupingWatch few = new();
            using (IBatchStream stream = CompiledQuery.Create(LogicalPlan.NewLimit(plan, 0, 300), [SourceBinding.NewTable(source)], options with { Watch = few }).Execute())
            {
                long groups = 0;
                while (Read(stream, async) is { } batch)
                {
                    using (batch) groups += batch.Length;
                }
                Assert.Equal(300, groups);
            }
            Assert.InRange(few.Items, 2, 4 + 2 * Math.Max(ahead, threads));
        }
        Assert.Equal(before, Kaminari.Sazanami.Arrow.Interop.NativeMemoryOwner.Live);
        Assert.Equal(bytes, Kaminari.Sazanami.Buffers.NativeMemoryLedger.Bytes);

        static RecordBatch? Read(IBatchStream stream, bool async, CancellationToken cancellationToken = default) =>
            async ? stream.ReadNextRecordBatchAsync(cancellationToken).AsTask().GetAwaiter().GetResult() : stream.ReadNextRecordBatch(cancellationToken);
    }

    /// <summary>
    /// A group of millions of rows between groups of one holds no more than they do: the reading thread groups it batch by batch, and no
    /// item ever holds more than a few batches, whatever the threads.
    /// </summary>
    [Theory]
    [InlineData(4)]
    [InlineData(1)]
    public void AGroupOfMillionsOfRows_HoldsNoMoreThanShortOnes(int threads)
    {
        const long Count = 8_000_000;
        GroupingWatch watch = new();
        GeneratedRows rows = new("rows", Count, perKey: 1, run: 4_000_000);
        var (held, result) = Run(rows, s_grouping with { Threads = threads, Group = true, Watch = watch }, 1);
        Assert.Equal($"{Count - 4_000_000 + 1}|{Count}|{Count * (Count - 1) / 2}", string.Join("|", result.Single()[..3]));
        Assert.InRange(held, 1, Bound(threads));
        Assert.True(rows.Made >= 3 * Bound(threads), $"{rows.Made} bytes were read, against {Bound(threads)} to be held at most");
        if (threads > 1) Assert.Equal(1, watch.Alone);
    }

    /// <summary>A lot of no groups is none.</summary>
    [Fact]
    public void GroupsHandedOnAtATime_AreAtLeastOne()
    {
        GeneratedRows rows = new("rows", 10, perKey: 1);
        Assert.Throws<ArgumentOutOfRangeException>(() => CompiledQuery.Create(Summed(rows), [SourceBinding.NewTable(rows)], new(GroupRows: 0)));
        Assert.Throws<ArgumentOutOfRangeException>(() => CompiledQuery.Create(Summed(rows), [SourceBinding.NewTable(rows)], new(RunRows: 0)));
    }
}
