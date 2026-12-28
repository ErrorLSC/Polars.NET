using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.IR.Passes;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Inazuma.Tests;

/// <summary>Samidare's <c>GroupingRewrites</c>: keys that others decide, sums that share a column, distinct values counted by grouping. The rows of a plan rewritten are those of the plan.</summary>
public sealed class GroupingRewriteTests : IDisposable
{
    private readonly List<RecordBatch> _batches;
    private readonly MemoryBatchSource _table;

    public GroupingRewriteTests()
    {
        Random random = new(11);
        _batches = Tables.Batches(random, [.. Enumerable.Range(0, 4000).Select(_ => Tables.Random(random, 0.15))]);
        _table = new("rows", _batches[0].Schema, _batches);
    }

    public void Dispose()
    {
        foreach (RecordBatch batch in _batches) batch.Dispose();
    }

    private static ScalarExpr Col(string name) => ScalarExpr.NewColumn(name);

    private static ScalarExpr Lit(LiteralValue value) => ScalarExpr.NewLiteral(value);

    private static ScalarExpr Int(int value) => Lit(LiteralValue.NewInt32(value));

    private static ScalarExpr Bin(BinaryOp op, ScalarExpr l, ScalarExpr r) => ScalarExpr.NewBinary(op, l, r);

    private static ScalarExpr Agg(AggKind kind, ScalarExpr? of, bool distinct = false) => ScalarExpr.NewAggregation(kind, of is null ? null : FSharpOption<ScalarExpr>.Some(of), distinct);

    private static ScalarExpr Wide(ScalarExpr e, LogicalType? to = null) => ScalarExpr.NewCast(e, to ?? LogicalTypes.Int64, false);

    private static ScalarExpr As(string name, ScalarExpr e) => ScalarExpr.NewAlias(e, name);

    private static LogicalPlan Scan() => LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), Tables.Schema);

    private static LogicalPlan Group(LogicalPlan input, ScalarExpr[] keys, params (string, ScalarExpr)[] aggs) =>
        LogicalPlan.NewGroupBy(input, ListModule.OfArray(keys), ListModule.OfSeq(aggs.Select(static a => Tuple.Create(a.Item1, a.Item2))), null, true);

    private static LogicalPlan Project(LogicalPlan input, params (string, ScalarExpr)[] columns) => LogicalPlan.NewProject(input, ListModule.OfSeq(columns.Select(static a => Tuple.Create(a.Item1, a.Item2))));

    private static LogicalPlan Chosen(LogicalPlan plan, ScalarExpr having) => (LogicalPlan.GroupBy)plan is var g ? LogicalPlan.NewGroupBy(g.input, g.keys, g.aggs, FSharpOption<ScalarExpr>.Some(having), g.maintainOrder) : plan;

    /// <summary>The rows of both plans, in the same order; <paramref name="changes"/>: whether the rewrite does anything.</summary>
    private void Same(LogicalPlan plan, Func<LogicalPlan, LogicalPlan> rewrite, bool changes)
    {
        LogicalPlan rewritten = rewrite(plan);
        Assert.True(changes == !rewritten.Equals(plan), IrOps.Format(rewritten));
        Assert.Equal(IrOps.InferSchema(plan), IrOps.InferSchema(rewritten));
        foreach (int threads in (int[])[1, 4])
        {
            EngineOptions options = new(BlockRows: 128, MorselRows: 512, Threads: threads);
            List<object?[]> expected = Tables.Run(plan, _table, options), got = Tables.Run(rewritten, _table, options);
            Assert.Equal(expected.Count, got.Count);
            foreach (var (e, g) in expected.Zip(got)) Assert.Equal(e, g);
        }
    }

    [Fact]
    public void KeysThatOthersDecide_AreWorkedOutOfThem()
    {
        (string, ScalarExpr)[] aggs = [("n", Agg(AggKind.Len, null)), ("m", Agg(AggKind.Max, Col("L")))];
        ScalarExpr small = Wide(Col("S"), LogicalTypes.Int32), less = Bin(BinaryOp.Subtract, small, Int(1)), isNull = ScalarExpr.NewUnary(UnaryOp.IsNull, Col("T"));
        void Check(bool changes, params ScalarExpr[] keys) => Same(Group(Scan(), keys, aggs), GroupingRewrites.reduceKeys, changes);
        Check(true, As("a", less), Col("S"));
        Check(true, As("one", Int(1)), Col("T"), As("b", isNull), As("again", Col("T")));
        Check(true, Col("S"), Col("T"), As("both", Bin(BinaryOp.And, isNull, Bin(BinaryOp.Gt, small, Int(0)))));
        // A column that is no key itself, a key alone, constants alone.
        Check(false, As("a", less), Col("I"));
        Check(false, Col("S"));
        Check(false, As("one", Int(1)), As("two", Int(2)));
        // Zeros of both signs are one group, and not one value to every expression.
        Check(false, Col("D"), As("inverse", Bin(BinaryOp.Divide, Lit(LiteralValue.NewFloat64(1)), Col("D"))));
        // What the groups are chosen by is made of their rows.
        LogicalPlan.GroupBy grouped = (LogicalPlan.GroupBy)Group(Scan(), [Col("S"), As("a", less)], aggs);
        Same(Chosen(grouped, Bin(BinaryOp.Gt, Wide(Agg(AggKind.Len, null)), Lit(LiteralValue.NewInt64(320)))), GroupingRewrites.reduceKeys, true);
    }

    [Fact]
    public void SumsOfAColumnAndNumbers_ShareItsSum()
    {
        ScalarExpr Plus(string column, int number, AggKind? kind = null) => Agg(kind ?? AggKind.SumOrNull, Wide(Bin(BinaryOp.Add, Wide(Col(column), LogicalTypes.Int32), Int(number))));
        (string, ScalarExpr)[] sums = [("a", Agg(AggKind.SumOrNull, Wide(Col("S")))), ("b", Plus("S", 1)), ("c", Plus("S", -7, AggKind.Sum)), ("d", Agg(AggKind.Sum, Wide(Bin(BinaryOp.Subtract, Wide(Col("S"), LogicalTypes.Int32), Int(100000))))), ("n", Agg(AggKind.Len, null))];
        LogicalPlan none = LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Gt, Wide(Col("S"), LogicalTypes.Int32), Int(1000)));
        foreach (LogicalPlan input in (LogicalPlan[])[Scan(), none])
        {
            Same(Project(input, sums), GroupingRewrites.shareSums, true);
            Same(Group(input, [Col("I")], sums), GroupingRewrites.shareSums, true);
        }
        // One sum alone; sums that may leave their type, which wrap there.
        Same(Project(Scan(), ("b", Plus("S", 1))), GroupingRewrites.shareSums, false);
        Same(Project(Scan(), ("b", Agg(AggKind.Sum, Wide(Bin(BinaryOp.Add, Col("I"), Int(1))))), ("c", Agg(AggKind.Sum, Wide(Bin(BinaryOp.Add, Col("I"), Int(2)))))), GroupingRewrites.shareSums, false);
    }

    [Theory]
    [InlineData("L")]
    [InlineData("T")]
    [InlineData("D")]
    [InlineData("Day")]
    public void DistinctValues_AreCountedByGrouping(string column)
    {
        LogicalPlan Rewrite(LogicalPlan plan) => GroupingRewrites.distinctsByGrouping([SourceBinding.NewTable(_table)], plan);
        ScalarExpr distinct = Agg(AggKind.Count, Col(column), true);
        // As SQL counts them (without null), beside aggregates that are put together from those of the pairs.
        (string, ScalarExpr)[] aggs =
        [
            ("u", Bin(BinaryOp.Subtract, Wide(distinct), ScalarExpr.NewConditional(Bin(BinaryOp.Lt, Wide(Agg(AggKind.Count, Col(column))), Wide(Agg(AggKind.Len, null))), Lit(LiteralValue.NewInt64(1)), Lit(LiteralValue.NewInt64(0))))),
            ("plain", distinct), ("n", Agg(AggKind.Len, null)), ("c", Agg(AggKind.Count, Col("I"))), ("s", Agg(AggKind.SumOrNull, Wide(Col("S")))), ("z", Agg(AggKind.Sum, Col("M"))),
            ("mean", Agg(AggKind.Mean, Wide(Col("S"), LogicalTypes.Float64))), ("least", Agg(AggKind.Min, Col("V"))), ("most", Agg(AggKind.MaxNanLargest, Col("F"))),
        ];
        LogicalPlan none = LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Gt, Wide(Col("S"), LogicalTypes.Int32), Int(1000)));
        foreach (LogicalPlan input in (LogicalPlan[])[Scan(), none])
        {
            Same(Project(input, aggs), Rewrite, true);
            Same(Project(input, aggs[..2]), Rewrite, true);
            Same(Group(input, [Col("I"), As("b", Col("B"))], aggs), Rewrite, true);
            Same(Chosen(Group(input, [Col("I")], aggs[2..4]), Bin(BinaryOp.And, Bin(BinaryOp.Gt, Wide(distinct), Lit(LiteralValue.NewInt64(4))), Bin(BinaryOp.Gt, Wide(Agg(AggKind.Len, null)), Lit(LiteralValue.NewInt64(200))))), Rewrite, true);
            Same(Group(input, [As("t", Col("T"))], aggs[..5]), Rewrite, true); // few of them, as a sample says
            Same(Group(input, [As("t", ScalarExpr.NewConditional(Col("B"), Col("T"), Col("V")))], aggs), Rewrite, false); // texts nobody knows the number of
        }
        // Two columns' values, and an aggregate that is none of its parts'.
        Same(Project(Scan(), ("a", distinct), ("b", Agg(AggKind.Count, Col("U"), true))), Rewrite, false);
        Same(Project(Scan(), ("a", distinct), ("b", Agg(AggKind.Median, Col("L")))), Rewrite, false);
        Same(Project(Scan(), ("a", distinct), ("b", Agg(AggKind.Sum, Col("D")))), Rewrite, false); // (its value depends on the order it is added in)
    }
}
