using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Binding;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;
using Seseragi.Files.Tests;

namespace Inazuma.Tests;

// Plans that are no single chain: unions, subplans read more than once; and rows numbered, or kept once.
public sealed partial class PlanTests
{
    private static int s_shared;

    private static LogicalPlan Distinct(LogicalPlan plan, string[]? subset, DistinctKeep keep, bool inOrder) =>
        LogicalPlan.NewDistinct(plan, subset is null ? null : FSharpOption<FSharpList<string>>.Some(ListModule.OfArray(subset)), keep, inOrder);

    /// <summary>The rows with some left out, then again with others left out: of one subplan computed once, or written twice.</summary>
    private static (LogicalPlan, Model) United(Random random, LogicalPlan plan, Model model, RandomExpressions expressions, int depth)
    {
        // Written twice, a subplan whose rows have no order may come in two: for a multiset of rows that is the same.
        LogicalPlan source = random.Next(3) > 0 ? LogicalPlan.NewShared(Interlocked.Increment(ref s_shared), plan) : plan;
        var (left, right) = (Side(), Side());
        bool all = random.Next(3) > 0;
        // Columns are matched by their names, wherever they stand.
        string[] names = [.. model.Columns.Select(static c => c.Name)];
        LogicalPlan shuffled = random.Next(2) == 0 ? right.Plan : Project(right.Plan, [.. names.Shuffle().Select(static n => (n, Col(n)))]);
        List<object?[]> rows = [.. left.Rows, .. right.Rows];
        return (LogicalPlan.NewUnion(left.Plan, shuffled, all), model with { Rows = all ? rows : [.. rows.Distinct(new Keys())] });

        (LogicalPlan Plan, List<object?[]> Rows) Side()
        {
            switch (random.Next(model.InOrder ? 4 : 3))
            {
                case 0:
                    return (source, model.Rows);
                case 1 or 2:
                    ScalarExpr predicate = expressions.Of(LogicalTypes.Boolean, model.Columns, depth);
                    return (LogicalPlan.NewFilter(source, predicate), [.. model.Rows.Where(r => IrEvaluator.Eval(predicate, model.At(r)) is true)]);
                default:
                    int offset = random.Next(100), count = random.Next(4) * 50;
                    return (LogicalPlan.NewLimit(source, offset, (uint)count), [.. model.Rows.Skip(offset).Take(count)]);
            }
        }
    }

    private static (LogicalPlan, Model) Distinct(Random random, LogicalPlan plan, Model model)
    {
        bool inOrder = model.InOrder && random.Next(2) == 0;
        // Which row of those equal in some columns is kept depends on the rows' order.
        if (!model.InOrder || random.Next(3) == 0)
            return (Distinct(plan, null, random.Next(2) == 0 ? DistinctKeep.Any : DistinctKeep.First, inOrder), model with { Rows = [.. model.Rows.Distinct(new Keys())], InOrder = inOrder });
        int[] subset = [.. Enumerable.Range(0, model.Columns.Count).Shuffle().Take(random.Next(1, 4))];
        return (Distinct(plan, [.. subset.Select(c => model.Columns[c].Name)], DistinctKeep.First, inOrder),
            model with { Rows = [.. model.Rows.DistinctBy(r => (object?[])[.. subset.Select(c => r[c])], new Keys())], InOrder = inOrder });
    }

    private static (LogicalPlan, Model) Numbered(Random random, LogicalPlan plan, Model model)
    {
        string name = $"n{model.Columns.Count}";
        while (model.Columns.Any(c => c.Name == name)) name += "'";
        uint? first = random.Next(3) switch { 0 => null, 1 => 7u, _ => 4_000_000_000u };
        return (LogicalPlan.NewWithRowIndex(plan, name, first is { } f ? FSharpOption<uint>.Some(f) : null),
            new([(name, LogicalTypes.UInt32), .. model.Columns], [.. model.Rows.Select((r, i) => (object?[])[(first ?? 0) + (uint)i, .. r])]));
    }

    private static Stage[] StagesOf(LogicalPlan plan) => PlanBinder.Bind(plan, [SourceBinding.NewTable(NoRows)]).Stages;

    [Fact]
    public void ASubplanReadTwice_IsRunOnce_AndGivesWhatItsReadersNeed()
    {
        WithRows(new Random(1), Thousands[..500], source =>
        {
            Counting counting = new(source, times: 1);
            LogicalPlan shared = LogicalPlan.NewShared(1, LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Lt, Col("I"), Int(100))));
            LogicalPlan Part(int below) => Project(LogicalPlan.NewFilter(shared, Bin(BinaryOp.Lt, Col("I"), Int(below))), ("I", Col("I")));
            LogicalPlan plan = LogicalPlan.NewUnion(LogicalPlan.NewUnion(Part(3), Part(2), true), Part(1), true);
            foreach (EngineOptions options in (EngineOptions[])[SideBySide, new(Threads: 1)])
            {
                counting.Closed = 0;
                Assert.Equal([0, 1, 2, 0, 1, 0], Tables.Run(plan, counting, options).Select(static r => r[0]));
                Assert.Equal(1, counting.Closed);
                Assert.Equal([0], counting.Columns!); // of twelve
            }
            return 0;
        });
        // A grouping's own result is what is read again; one reader alone is no stage's end.
        LogicalPlan groups = LogicalPlan.NewShared(2, GroupBy(Scan(), [("k", Col("I"))], [("n", Agg(AggKind.Len, null))], inOrder: false));
        Assert.Equal(2, StagesOf(LogicalPlan.NewUnion(groups, groups, true)).Length);
        Assert.Single(StagesOf(LogicalPlan.NewShared(3, LogicalPlan.NewFilter(Scan(), Col("B")))));
    }

    [Fact]
    public void ALimitOfOneSideOfAUnion_EndsThatSideAlone()
    {
        Row[] rows = Thousands[..1000];
        WithRows(new Random(2), rows, source =>
        {
            LogicalPlan few = Project(LogicalPlan.NewLimit(Scan(), 1, 2), ("I", Col("I"))), last = Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.GtEq, Col("I"), Int(998))), ("I", Col("I")));
            Assert.Equal([1, 2, 998, 999], Tables.Run(LogicalPlan.NewUnion(few, last, true), source, SideBySide).Select(static r => r[0]));
            // One of both ends the stage: the right side is not opened.
            Counting counting = new(source, times: 1);
            Assert.Equal([1, 2, 0], Tables.Run(LogicalPlan.NewLimit(LogicalPlan.NewUnion(few, Project(Scan(), ("I", Col("I"))), true), 0, 3), counting, SideBySide).Select(static r => r[0]));
            Assert.Equal(2, counting.Closed);
            counting.Closed = 0;
            Assert.Equal([1, 2], Tables.Run(LogicalPlan.NewLimit(LogicalPlan.NewUnion(few, last, true), 0, 2), counting, SideBySide).Select(static r => r[0]));
            Assert.Equal(1, counting.Closed);
            return 0;
        });
    }

    [Fact]
    public void AUnionWidensNumbers_AndMatchesSingleColumnsByPlace()
    {
        Row[] rows = [OfNumber(5), OfNumber(-1)];
        WithRows(new Random(3), rows, source =>
        {
            LogicalPlan plan = LogicalPlan.NewUnion(Project(Scan(), ("a", Agg(AggKind.Len, null))), Project(Scan(), ("b", Col("I"))), true);
            Assert.Equal([2L, 5L, -1L], Tables.Run(plan, source).Select(static r => Convert.ToInt64(r[0])));
            return 0;
        });
    }

    /// <summary>The row kept of equal ones is the input's first, with its own bits, whichever thread saw it.</summary>
    [Fact]
    public void ADistinctKeepsRowsAsTheyAre()
    {
        Row[] rows = [.. Enumerable.Range(0, 3000).Select(static i => new Row(i, null, null, null, null, i % 3 == 0 ? -0.0 : i % 3 == 1 ? 0.0 : double.NaN, null, i % 2 == 0 ? "a text too long for a view" : "short", null, null, null, null))];
        for (int round = 0; round < 20; round++)
        {
            WithRows(new Random(round), rows, source =>
            {
                foreach (bool inOrder in (bool[])[true, false])
                {
                    List<object?[]> kept = [.. Tables.Run(Project(Distinct(Scan(), ["D", "V"], DistinctKeep.First, inOrder), ("I", Col("I")), ("D", Col("D"))), source, SideBySide).OrderBy(static r => r[0])];
                    Assert.Equal([0, 1, 2, 5], kept.Select(static r => r[0]));
                    Assert.Equal([true, false, true, true], kept.Select(static r => double.IsNegative((double)r[1]!)));
                }
                // Keys no one reads, and no column read at all.
                Assert.Equal([4u], Tables.Run(Project(Distinct(Scan(), ["D", "V"], DistinctKeep.Any, false), ("n", Agg(AggKind.Len, null))), source, SideBySide).Single().Select(static v => Convert.ToUInt32(v)));
                Assert.Equal(["a text too long for a view", "short"], Tables.Run(Distinct(Project(Scan(), ("V", Col("V"))), null, DistinctKeep.Any, false), source, SideBySide).Select(static r => r[0]).Order());
                return 0;
            });
        }
    }

    [Fact]
    public void RowNumbers_EndAtTheirType_AndCountOnlyTheRowsThatEnter()
    {
        WithRows(new Random(4), Thousands[..300], source =>
        {
            LogicalPlan numbered = LogicalPlan.NewWithRowIndex(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.GtEq, Col("I"), Int(290))), "n", null);
            Assert.Equal(Enumerable.Range(0, 10).Select(static i => (object)(uint)i), Tables.Run(Project(numbered, ("n", Col("n"))), source, SideBySide).Select(static r => r[0]!));
            LogicalPlan From(uint first) => Project(LogicalPlan.NewWithRowIndex(Scan(), "n", FSharpOption<uint>.Some(first)), ("n", Col("n")));
            Assert.Equal(uint.MaxValue, Tables.Run(From(uint.MaxValue - 299), source, SideBySide)[^1][0]);
            Assert.Contains("is outside the range of UInt32", Assert.Throws<OverflowException>(() => Tables.Run(From(uint.MaxValue - 298), source, SideBySide)).Message);
            return 0;
        });
        Assert.Contains("keeping none", Assert.Throws<UnsupportedPlanException>(() => StagesOf(Distinct(Scan(), null, DistinctKeep.None, true))).Message);
        Assert.Contains("the last", Assert.Throws<UnsupportedPlanException>(() => StagesOf(Distinct(Scan(), ["I"], DistinctKeep.Last, true))).Message);
    }

    /// <summary>A failure, or a consumer that leaves, while rows kept for others are there: all is let go (the leak check looks).</summary>
    [Fact]
    public void ARunThatEndsEarly_LetsGoOfTheRowsKept()
    {
        Row[] rows = [.. Enumerable.Range(0, 5000).Select(static i => new Row(i, i < 4000 ? 1 : int.MaxValue + (long)i, null, null, null, null, null, "a text too long for a view", null, null, null, null))];
        WithRows(new Random(5), rows, source =>
        {
            LogicalPlan shared = LogicalPlan.NewShared(1, LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.GtEq, Col("I"), Int(0))));
            LogicalPlan failing = Project(shared, ("x", ScalarExpr.NewCast(Col("L"), LogicalTypes.Int32, true)));
            LogicalPlan plan = LogicalPlan.NewUnion(Project(shared, ("x", ScalarExpr.NewCast(Col("I"), LogicalTypes.Int32, true))), failing, true);
            Assert.Throws<OverflowException>(() => Tables.Run(plan, source, SideBySide));
            using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], SideBySide with { BatchRows = 1 }).Execute();
            using RecordBatch first = stream.ReadNextRecordBatch()!;
            Assert.True(first.Length > 0);
            return 0;
        });
    }
}
