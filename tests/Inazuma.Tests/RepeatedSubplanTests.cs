using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.IR.Passes;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;
using static Inazuma.Tests.PlanTests;

namespace Inazuma.Tests;

/// <summary>Samidare's <c>RepeatedSubplans</c>: subplans that are the same but for their columns' names are computed once, those that are not are left alone, and the rows stay what they were.</summary>
public sealed class RepeatedSubplanTests : IDisposable
{
    private readonly List<RecordBatch> _batches;
    private readonly MemoryBatchSource _table;

    public RepeatedSubplanTests()
    {
        Random random = new(12);
        _batches = Tables.Batches(random, [.. Enumerable.Range(0, 3000).Select(_ => Tables.Random(random, 0.15))]);
        _table = new("rows", _batches[0].Schema, _batches);
    }

    public void Dispose()
    {
        foreach (RecordBatch batch in _batches) batch.Dispose();
    }

    private static LogicalPlan Columns(LogicalPlan input, params (string, ScalarExpr)[] columns) => LogicalPlan.NewWithColumns(input, ListModule.OfSeq(columns.Select(static c => Tuple.Create(c.Item1, c.Item2))));

    private static LogicalPlan Join(LogicalPlan left, LogicalPlan right, string l, string r, JoinKind? how = null, string? suffix = null) =>
        LogicalPlan.NewJoin(left, right, ListModule.OfArray([Col(l)]), ListModule.OfArray([Col(r)]), how ?? JoinKind.Inner, suffix is null ? null : FSharpOption<string>.Some(suffix), JoinKeyCoalescing.Default, false, true);

    private static LogicalPlan Union(LogicalPlan left, LogicalPlan right) => LogicalPlan.NewUnion(left, right, true);

    /// <summary>The rows with an I above <paramref name="above"/>, two of their columns named by the place in the text.</summary>
    private static LogicalPlan Rows(string place, int above = 0) =>
        Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Gt, Col("I"), Int(above))), ("i" + place, Col("I")), ("l" + place, Col("L")), ("s" + place, Col("S")));

    /// <summary>Their groups by I.</summary>
    private static LogicalPlan Groups(string place, int above = 0) =>
        GroupBy(Rows(place, above), [("k" + place, Col("i" + place))], [("most" + place, Agg(AggKind.Max, Col("l" + place))), ("n" + place, Agg(AggKind.Len, null))], null, true);

    /// <summary>The plan has so many shared subplans once rewritten, each read by <paramref name="readers"/> in all, and gives the rows and columns it gave.</summary>
    private void Shares(int subplans, int readers, LogicalPlan plan)
    {
        LogicalPlan rewritten = RepeatedSubplans.apply(plan);
        List<int> ids = [];
        Collect(rewritten);
        Assert.True(ids.Distinct().Count() == subplans && ids.Count == readers, IrOps.Format(rewritten));
        if (subplans == 0) Assert.Same(plan, rewritten);
        Assert.Equal(IrOps.InferSchema(plan), IrOps.InferSchema(rewritten));
        foreach (int threads in (int[])[1, 4])
        {
            EngineOptions options = new(BlockRows: 128, MorselRows: 512, Threads: threads);
            List<object?[]> expected = Tables.Run(plan, _table, options), got = Tables.Run(rewritten, _table, options);
            Assert.NotEmpty(expected);
            Assert.Equal(expected, got);
        }

        void Collect(LogicalPlan node)
        {
            if (node is LogicalPlan.Shared shared)
            {
                ids.Add(shared.id);
                if (ids.Count(id => id == shared.id) > 1) return;
            }
            foreach (LogicalPlan input in LogicalPlanOps.getInputs(node)) Collect(input);
        }
    }

    [Fact]
    public void SubplansThatAreTheSame_AreComputedOnce_WhateverTheirColumnsAreCalled()
    {
        Shares(1, 2, Join(Groups("1"), Groups("2"), "k1", "k2"));
        Shares(1, 3, Join(Join(Groups("1"), Groups("2"), "k1", "k2"), Groups("3"), "k1", "k3"));
        // By names alone nothing tells them apart: what one calls x the other calls y, and the other way round.
        LogicalPlan Swapped(string x, string y) => GroupBy(Project(Scan(), (x, Col("I")), (y, Col("L"))), [("key", Col(x))], [("most", Agg(AggKind.Max, Col(y)))], null, true);
        Shares(1, 2, Union(Swapped("x", "y"), Swapped("y", "x")));
        // Above what is the same each goes on by itself.
        Shares(1, 2, Join(LogicalPlan.NewFilter(Groups("1"), Bin(BinaryOp.Gt, Col("k1"), Int(1))), LogicalPlan.NewFilter(Groups("2"), Bin(BinaryOp.Lt, Col("k2"), Int(9))), "k1", "k2", JoinKind.Full));
        // One within another: the larger is shared, and its own repeats in it.
        LogicalPlan Twice(string a, string b) => Join(Groups(a), Groups(b), "k" + a, "k" + b);
        Shares(2, 4, Join(Twice("1", "2"), Twice("3", "4"), "k1", "k3"));
        // A subplan that is shared already, and its repeat elsewhere: the numbers do not meet.
        LogicalPlan known = LogicalPlan.NewShared(0, Groups("1"));
        Shares(2, 4, Join(Join(known, known, "k1", "k1", JoinKind.Semi), Join(Groups("5", 3), Groups("6", 3), "k5", "k6"), "k1", "k5"));
    }

    /// <summary>Every kind of node that is looked through, alike in both copies.</summary>
    [Fact]
    public void EveryKindOfNode_IsCompared()
    {
        LogicalPlan Sorted(string p) => LogicalPlan.NewSort(Groups(p), ListModule.OfArray([new SortOrder(Col("k" + p), true, true)]));
        Func<string, LogicalPlan>[] kinds =
        [
            Sorted,
            p => LogicalPlan.NewLimit(Sorted(p), 2, 5),
            p => LogicalPlan.NewDistinct(Rows(p), FSharpOption<FSharpList<string>>.Some(ListModule.OfArray(["i" + p])), DistinctKeep.First, true),
            p => LogicalPlan.NewWithRowIndex(Groups(p), "at" + p, null),
            p => Columns(Groups(p), ("k" + p, Bin(BinaryOp.Add, Col("k" + p), Int(1))), ("z" + p, Col("n" + p))),
            p => Join(Groups(p), Project(Scan(), ("k" + p, Col("I")), ("d" + p, Col("D"))), "k" + p, "k" + p, null, "_right"),
            p => Union(Groups(p), Groups(p, 5)),
        ];
        foreach (Func<string, LogicalPlan> kind in kinds) Shares(1, 2, Union(Named(kind("1"), "1"), Named(kind("2"), "2")));

        // Its columns by place, so that a union can take both.
        static LogicalPlan Named(LogicalPlan plan, string place) => Project(plan, [.. SchemaInference.inferPlanSchema(plan).ColumnNames.Select((name, i) => ($"c{i}", Col(name)))]);
    }

    [Fact]
    public void SubplansThatAreNot_AreLeftAlone()
    {
        // Another number, another column under the same names, other columns side by side.
        Shares(0, 0, Join(Groups("1"), Groups("2", 1), "k1", "k2"));
        LogicalPlan Of(string x, string y) => GroupBy(Project(Scan(), (x, Col("I")), (y, Col("L"))), [("key", Wide("x"))], [("n", Agg(AggKind.Len, null))], null, true);
        Shares(0, 0, Union(Of("x", "y"), Of("y", "x")));
        // One replaces the column that the other adds to.
        LogicalPlan Added(string name) => Project(GroupBy(Columns(Project(Scan(), ("a", Col("I")), ("b", Col("S"))), (name, Int(7))), [("g", Col("b"))], [("m", Agg(AggKind.Max, Col("a")))], null, true), ("g", Col("g")), ("m", Col("m")));
        Shares(0, 0, Union(Added("a"), Added("c")));
        // Sides that have a name in common in one and none in the other.
        LogicalPlan Joined(string name) => Project(Join(Project(Scan(), ("i", Col("I")), ("v", Col("S"))), Project(LogicalPlan.NewLimit(Scan(), 0, 50), ("j", Col("I")), (name, Col("S"))), "i", "j", null, "_right"), ("v", Col("v")));
        Shares(0, 0, Union(Joined("v"), Joined("w")));
        // More rows, another order, a plain read of a table.
        LogicalPlan First(string p, int rows, bool down) => LogicalPlan.NewLimit(LogicalPlan.NewSort(Rows(p), ListModule.OfArray([new SortOrder(Col("l" + p), down, true)])), 0, (uint)rows);
        Shares(0, 0, Join(First("1", 40, false), First("2", 40, false), "i1", "i2"));
        LogicalPlan Grouped(string p, int rows, bool down) => GroupBy(First(p, rows, down), [("k" + p, Col("i" + p))], [("n" + p, Agg(AggKind.Len, null))], null, true);
        Shares(1, 2, Join(Grouped("1", 900, false), Grouped("2", 900, false), "k1", "k2"));
        Shares(0, 0, Join(Grouped("1", 900, false), Grouped("2", 901, false), "k1", "k2"));
        Shares(0, 0, Join(Grouped("1", 900, false), Grouped("2", 900, true), "k1", "k2"));

        // Rows in another order each time.
        LogicalPlan Shuffled(string p) => GroupBy(Project(Scan(), ("i" + p, ScalarExpr.NewFunction(ScalarFunction.ShuffleRows, ListModule.OfArray([Col("I")]), LogicalTypes.Int32))), [("k" + p, Col("i" + p))], [("n" + p, Agg(AggKind.Len, null))], null, true);
        LogicalPlan shuffled = Join(Shuffled("1"), Shuffled("2"), "k1", "k2");
        Assert.Same(shuffled, RepeatedSubplans.apply(shuffled));

        static ScalarExpr Wide(string name) => ScalarExpr.NewCast(Col(name), LogicalTypes.Int64, false);
    }

    /// <summary>Of the same rows all that is asked for is computed at once, whoever asks for which part of it.</summary>
    [Fact]
    public void AggregatesOfTheSameRows_AreComputedTogether()
    {
        LogicalPlan Asked(string place, params (string, ScalarExpr)[] aggs) => GroupBy(Rows(place), [("k" + place, Col("i" + place))], aggs, null, true);
        Shares(1, 2, Join(Asked("1", ("a", Agg(AggKind.Max, Col("l1")))), Asked("2", ("a", Agg(AggKind.Len, null)), ("b", Agg(AggKind.Max, Col("l2")))), "k1", "k2", null, "_right"));
        // Of all rows: one row of each, other rows apart.
        LogicalPlan Whole(string place, int above, ScalarExpr value) => Project(Rows(place, above), ("c", value));
        Shares(1, 3, Union(Union(Whole("1", 0, Agg(AggKind.Max, Col("l1"))), Whole("2", 0, Agg(AggKind.Min, Col("l2")))), Whole("3", 0, Agg(AggKind.Max, Col("l3")))));
        Shares(0, 0, Union(Whole("1", 0, Agg(AggKind.Max, Col("l1"))), Whole("2", 1, Agg(AggKind.Min, Col("l2")))));
        // (A value of each row beside an aggregate is a row for each.)
        LogicalPlan eachRow = Union(Whole("1", 0, Bin(BinaryOp.Add, Col("l1"), Agg(AggKind.Max, Col("l1")))), Whole("2", 0, Agg(AggKind.Min, Col("l2"))));
        Assert.Same(eachRow, RepeatedSubplans.apply(eachRow));
        // Other keys, and groups chosen by what they hold.
        Shares(0, 0, Join(Asked("1", ("a", Agg(AggKind.Len, null))), GroupBy(Rows("2"), [("k2", Col("s2"))], [("b", Agg(AggKind.Max, Col("l2")))], null, true), "k1", "k2"));
    }

    /// <summary>The SQL front end's plans: the ranks of TPC-DS Q44, upwards and downwards, over one grouping.</summary>
    [Fact]
    public void AQueryThatRanksTheSameGroupsTwice_GroupsThemOnce()
    {
        Kaminari.Samidare.Sql.SqlCatalog catalog = new();
        catalog.Register("rows", _table);
        const string Ranked = "SELECT k, rank() OVER (ORDER BY a {0}, k) AS r FROM (SELECT I AS k, avg(L) AS a FROM rows WHERE S > 0 GROUP BY I HAVING count(*) > 1)";
        string sql = $"SELECT x.r, x.k, y.k FROM ({string.Format(Ranked, "ASC")}) x, ({string.Format(Ranked, "DESC")}) y WHERE x.r = y.r ORDER BY x.r";
        var (plan, sources, inOrder) = SqlFrontend.Plan(catalog, new MemoryBatchSourceTests.Backend(), sql);
        string text = IrOps.Format(plan);
        Assert.Equal(2, text.Split("Shared: id").Length - 1);
        Assert.NotEmpty(Tables.Run(CompiledQuery.Create(plan, sources, new EngineOptions(Threads: 4), inOrder), plan));
    }
}
