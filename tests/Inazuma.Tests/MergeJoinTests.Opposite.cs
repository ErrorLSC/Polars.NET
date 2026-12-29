using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Binding;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Ordering;
using Microsoft.FSharp.Collections;

namespace Inazuma.Tests;

// Sides in opposite orders of the keys: one is read from its end (TurnedInput), and the join merged.
public partial class MergeJoinTests
{
    private static SortKey Flip(SortKey key) => new(!key.Descending, !key.NullsFirst);

    /// <summary>Which sides of a plan's one merged join are read from their end; "hashed": it is none.</summary>
    private static string TurnedSides(LogicalPlan plan, params IBatchSource[] sources)
    {
        Stage[] stages = PlanBinder.Bind(plan, [.. sources.Select(SourceBinding.NewTable)], null, null, true, true, out _, out _, out _, out _, threads: true).Stages;
        MergeJoin[] merges = [.. stages.SelectMany(static s => s.Pipelines).Select(static p => p.Entry).OfType<MergeJoin>()];
        if (merges.Length == 0) return stages.SelectMany(static s => s.Pipelines).Any(static p => p.Entry is TurnedInput) ? "hashed, a side turned" : "hashed";
        return string.Join(", ", merges.SelectMany(static m => (string[])[.. Is(m.Left) ? (string[])["left"] : [], .. Is(m.Right) ? (string[])["right"] : []])) is { Length: > 0 } sides ? sides : "none";

        static bool Is(Stage[] side) => side.SelectMany(static s => s.Pipelines).Any(static p => p.Entry is TurnedInput);
    }

    /// <summary>
    /// Random tables, the right one in the left one's order with its first keys the other way round (all of them, or some with the next as they are), joined
    /// every way a merge can be: the rows are the hashed join's, in its order where the plan keeps one. Where it keeps none the smaller side
    /// is turned, and a sort or a second join above that would have use for the left side's order gives the rows it should.
    /// </summary>
    [Fact]
    public void SidesInOppositeOrders_AreMerged_AsHashedOnesGive()
    {
        int lefts = 0, rights = 0, rows = 0;
        for (int round = 0; round < 300; round++)
        {
            Random random = new(67000000 + round);
            string[] keys = s_keys[random.Next(s_keys.Length)];
            (string Column, SortKey Key)[] order = [.. keys.Select(k => (k, new SortKey(random.Next(3) == 0, random.Next(2) == 0)))];
            int flipped = random.Next(1, keys.Length + 1);
            int[] sizes = [0, 1, 2, 63, 64, 65, 200, 300];
            using Made made = new();
            MemoryBatchSource left = made.Random(random.Next(), sizes[random.Next(sizes.Length)], random.Next(3) * 0.2, order),
                right = made.Random(random.Next(), sizes[random.Next(sizes.Length)], random.Next(3) * 0.2, [.. order.Select((k, i) => i < flipped ? (k.Column, Flip(k.Key)) : k)]),
                third = made.Random(random.Next(), sizes[random.Next(sizes.Length)], 0.2, order);
            IBatchSource[] sources = [left, right, third];
            JoinKind kind = s_kinds[random.Next(s_kinds.Length)];
            bool ordered = random.Next(2) == 0, nullsEqual = random.Next(2) == 0, compared = ordered;
            LogicalPlan l = Scan(0), r = Scan(1);
            if (random.Next(3) == 0) l = LogicalPlan.NewFilter(l, ScalarExpr.NewBinary(BinaryOp.NotEq, Col("S"), ScalarExpr.NewLiteral(LiteralValue.NewInt16(1))));
            if (random.Next(3) == 0) r = LogicalPlan.NewFilter(r, ScalarExpr.NewBinary(BinaryOp.Lt, Col("S"), ScalarExpr.NewLiteral(LiteralValue.NewInt16(3))));
            LogicalPlan plan = Join(l, r, keys, kind, nullsEqual, ordered);
            string sides = TurnedSides(plan, sources);
            Assert.True(sides == "right" || sides == "left" && !ordered, $"round {round}: {sides}");
            if (sides == "left") lefts++;
            else rights++;
            switch (random.Next(5))
            {
                case 0 when ordered:
                    plan = LogicalPlan.NewLimit(plan, random.Next(3), (uint)random.Next(1, 500));
                    break;
                case 1:
                    // Rows of equal keys are not told apart then: their order is the sort's alone.
                    plan = Project(LogicalPlan.NewSort(plan, ListModule.OfSeq(order.Select(static k => new SortOrder(Col(k.Column), k.Key.Descending, !k.Key.NullsFirst)))), [.. keys.Select(static k => (k, Col(k)))]);
                    compared = true;
                    break;
                case 2:
                    plan = Join(plan, Scan(2), keys, JoinKind.Inner, nullsEqual, ordered, suffix: "_c");
                    break;
                case 3:
                    plan = PlanTests.GroupBy(plan, [.. keys.Select(static k => (k, Col(k)))], [("n", Len)]);
                    compared = false;
                    break;
            }
            int block = 64 << random.Next(3);
            EngineOptions options = new(BlockRows: block, Threads: random.Next(3) switch { 0 => 1, 1 => 2, _ => 5 }, MorselRows: block << random.Next(3), BatchRows: random.Next(2) == 0 ? 7 : 65536, PassRows: random.Next(2) == 0 ? 1 : 8192,
                AheadBytes: random.Next(3) switch { 0 => 1, 1 => 2000, _ => 64 << 20 }, RunPairs: random.Next(3) switch { 0 => 0, 1 => 20, _ => 300 });
            List<string> hashed = Read(options with { Merge = false, Group = false }), merged = Read(options);
            if (!compared)
            {
                hashed.Sort(StringComparer.Ordinal);
                merged.Sort(StringComparer.Ordinal);
            }
            Assert.True(hashed.SequenceEqual(merged), $"round {round}: {kind} on {string.Join(", ", keys)}, {sides} turned, {hashed.Count} rows hashed, {merged.Count} merged; first difference at row {hashed.Zip(merged).TakeWhile(static p => p.First == p.Second).Count()}\n{IrOps.Format(plan)}");
            rows += merged.Count;

            List<string> Read(EngineOptions with) => Rows(plan, sources, with, CompiledQuery.Create(plan, [.. sources.Select(SourceBinding.NewTable)], with).Merged);
        }
        Assert.True(lefts >= 30 && rights >= 100 && rows > 10_000, $"{lefts} left sides turned, {rights} right ones, {rows} rows");
    }

    /// <summary>Which side is turned, and that none is where the join is hashed all the same.</summary>
    [Fact]
    public void TheSmallerSideIsTurned_WhereItMayBe()
    {
        using Made made = new();
        SortKey up = new(), down = new(true, true);
        MemoryBatchSource few = made.Random(1, 40, 0.2, [("I", up)]), manyDown = made.Random(2, 200, 0.2, [("I", down)]), fewDown = made.Random(3, 40, 0.2, [("I", down)]), many = made.Random(4, 200, 0.2, [("I", up)]);
        LogicalPlan Of(bool ordered, LogicalPlan? left = null, LogicalPlan? right = null, JoinKind? kind = null) => Join(left ?? Scan(0), right ?? Scan(1), ["I"], kind ?? JoinKind.Inner, ordered: ordered);

        Assert.Equal("left", TurnedSides(Of(false), few, manyDown));
        Assert.Equal("right", TurnedSides(Of(true), few, manyDown)); // the left rows must stay in order
        Assert.Equal("right", TurnedSides(Of(false), many, fewDown));
        Assert.Equal("none", TurnedSides(Of(false), many, few));
        Assert.Equal("hashed", TurnedSides(Of(false, kind: JoinKind.Full), few, manyDown));
        // One that cannot be read from its end leaves it to the other, or both to the hashed join.
        LogicalPlan cut = LogicalPlan.NewLimit(Scan(1), 0, 30);
        Assert.Equal("left", TurnedSides(Of(false, right: cut), many, fewDown));
        Assert.Equal("hashed", TurnedSides(Of(true, right: cut), many, fewDown));
        Assert.Equal("right", TurnedSides(Of(false, left: LogicalPlan.NewLimit(Scan(0), 0, 30)), few, manyDown));
        Assert.Equal("hashed", TurnedSides(Of(false), new Saying(few, few.RowOrder, true), new Saying(manyDown, manyDown.RowOrder, true)));
        // Rows of a merge beneath come in an order that is known once it is bound.
        Assert.Equal("right", TurnedSides(Join(Join(Scan(0), Scan(1), ["I"], JoinKind.Inner, ordered: false), Scan(2), ["I"], JoinKind.Left, ordered: false, suffix: "_c"), few, many, manyDown));
        // The nulls at one end on both sides: turned, they are at the other. Without any it does not matter.
        MemoryBatchSource nullsThere = made.Random(5, 40, 0.2, [("I", new(true, false))]), noNulls = made.Random(5, 40, 0, [("I", new(true, false))]);
        Assert.Equal("hashed", TurnedSides(Of(false), many, nullsThere));
        Assert.Equal("right", TurnedSides(Of(false), many, noNulls));
        // The second key alone is opposite: no read from an end gives that.
        MemoryBatchSource both = made.Random(6, 200, 0.2, [("I", up), ("T", up)]), second = made.Random(7, 40, 0.2, [("I", up), ("T", down)]), first = made.Random(8, 40, 0.2, [("I", down), ("T", up)]);
        Assert.Equal("hashed", TurnedSides(Join(Scan(0), Scan(1), ["I", "T"], JoinKind.Inner, ordered: false), both, second));
        Assert.Equal("right", TurnedSides(Join(Scan(0), Scan(1), ["I", "T"], JoinKind.Inner, ordered: false), both, first));
        // Keys no integer type holds both of are compared as decimals, hashed: nothing is turned for that.
        MemoryBatchSource unsigned = made.Random(9, 40, 0.2, [("U", up)]), signed = made.Random(10, 200, 0.2, [("L", down)]);
        LogicalPlan By(LogicalType type) => JoinOn(Scan(0), Scan(1), [ScalarExpr.NewCast(Col("U"), type, false)], [Col("L")], JoinKind.Inner, ordered: false);
        Assert.Equal("left", TurnedSides(By(LogicalTypes.Int64), unsigned, signed));
        Assert.Equal("hashed", TurnedSides(By(LogicalTypes.UInt64), unsigned, signed));
    }

    /// <summary>A side read from its end has its order checked as it is read, and rows out of it fail the join.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void ASideTurned_ThatIsNotInItsOrder_FailsTheJoin(int threads)
    {
        using Made made = new();
        IBatchSource[] sources = [made.Of([.. Enumerable.Range(0, 100).Select(static i => R(i))], 7, s_byI),
            made.Of([.. Enumerable.Range(0, 50).Select(static i => R(i is 20 ? 49 - 21 : i is 21 ? 49 - 20 : 49 - i))], 7, [("I", new SortKey(true, true))])];
        LogicalPlan plan = Join(Scan(0), Scan(1), ["I"], JoinKind.Inner);
        Assert.Equal("right", TurnedSides(plan, sources));
        Exception refused = Assert.ThrowsAny<Exception>(() => Rows(plan, sources, s_small with { Threads = threads, Merge = true }, 1, [0, 1]));
        Assert.Contains("sorts before the row above it", refused.Message);
    }
}
