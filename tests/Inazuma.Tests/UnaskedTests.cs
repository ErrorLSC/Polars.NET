using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Ordering;
using static Inazuma.Tests.MergeJoinTests;

namespace Inazuma.Tests;

/// <summary>
/// What the engine does of itself, its options saying nothing of joins and groupings (<see cref="EngineOptions.Merge"/> and
/// <see cref="EngineOptions.Group"/> null): every join that can be merged is, every grouping that can be done as its rows come is,
/// whatever the rows of the tables, and a sort of rows that then come in its order is left out. False refuses each.
/// </summary>
public sealed class UnaskedTests
{
    private static readonly EngineOptions s_unasked = new(BlockRows: 64, Threads: 5, MorselRows: 64, BatchRows: 100, GroupRows: 8);

    private static ScalarExpr Len => PlanTests.Agg(AggKind.Len, null);

    private static LogicalPlan ByI(LogicalPlan input) => PlanTests.GroupBy(input, [("I", Col("I"))], [("n", Len), ("s", PlanTests.Agg(AggKind.Sum, Col("S")))], inOrder: false);

    private static LogicalPlan SortedByI(LogicalPlan input) => PlanTests.Sort(input, (Col("I"), false, true));

    /// <summary>The rows of the plan, which are those of the same plan with every join and grouping hashed, whatever their order.</summary>
    private static List<string> Same(LogicalPlan plan, IBatchSource[] sources, EngineOptions options, int grouped, int merged, int[] leansOn)
    {
        List<string> hashed = GroupedRowsTests.Rows(plan, sources, options with { Merge = false, Group = false }, 0, [], 0), got = GroupedRowsTests.Rows(plan, sources, options, grouped, leansOn, merged);
        hashed.Sort(StringComparer.Ordinal);
        List<string> sorted = [.. got.Order(StringComparer.Ordinal)];
        Assert.Equal(hashed, sorted);
        return got;
    }

    /// <summary>
    /// A join of two tables in the order of its key is merged, a grouping by the key of its table's order is done as the rows come, and
    /// a sort by that order is left out, the table leaned on: each unless it is refused, and the sort unless both are. Asked for or
    /// left to the engine is one thing.
    /// </summary>
    [Theory]
    [InlineData(null, null)]
    [InlineData(null, true)]
    [InlineData(true, null)]
    [InlineData(true, true)]
    [InlineData(null, false)]
    [InlineData(false, null)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public void WhatCanBeMergedOrGroupedAsTheRowsCome_Is_UnlessRefused(bool? merge, bool? group)
    {
        using Made made = new();
        IBatchSource[] sources = [made.Random(1, 300, 0.2, s_byI), made.Random(2, 200, 0.2, s_byI)];
        EngineOptions options = s_unasked with { Merge = merge, Group = group };
        int merged = merge == false ? 0 : 1, grouped = group == false ? 0 : 1;
        foreach (JoinKind kind in (JoinKind[])[JoinKind.Inner, JoinKind.Left, JoinKind.Semi, JoinKind.Anti])
            Assert.NotEmpty(Same(Join(Scan(0), Scan(1), ["I"], kind), sources, options, 0, merged, merged == 0 ? [] : [0, 1]));
        Assert.NotEmpty(Same(ByI(Scan(0)), sources, options, grouped, 0, grouped == 0 ? [] : [0]));
        // A sort of the table by what it says: no stage where either is left on, and then the rows are the table's as they come.
        List<string> rows = Same(SortedByI(Scan(0)), sources, options, 0, 0, merged + grouped == 0 ? [] : [0]);
        Assert.Equal(GroupedRowsTests.Rows(Scan(0), sources, options, 0, [], 0), rows);
        // The groups of the joined rows, sorted: a hashed join whose left rows stay in order gives them group after group too.
        LogicalPlan all = SortedByI(ByI(Join(Scan(0), Scan(1), ["I"], JoinKind.Inner)));
        rows = Same(all, sources, options, grouped, merged, merged == 1 ? [0, 1] : grouped == 1 ? [0] : []);
        Assert.Equal(GroupedRowsTests.Rows(all, sources, options with { Merge = false, Group = false }, 0, [], 0), rows);
    }

    /// <summary>No options at all are those that say nothing.</summary>
    [Fact]
    public void WithoutOptions_JoinsMergeAndGroupsAreMadeAsTheRowsCome()
    {
        using Made made = new();
        IBatchSource[] sources = [made.Random(1, 300, 0.2, s_byI), made.Random(2, 200, 0.2, s_byI)];
        LogicalPlan plan = SortedByI(ByI(Join(Scan(0), Scan(1), ["I"], JoinKind.Inner)));
        foreach (EngineOptions? options in (EngineOptions?[])[null, EngineOptions.Default, new()])
        {
            CompiledQuery query = CompiledQuery.Create(plan, [.. sources.Select(SourceBinding.NewTable)], options);
            Assert.Equal((1, 1), (query.Merged, query.Grouped));
            Assert.Equal([0, 1], query.LeansOn);
        }
    }

    /// <summary>
    /// How many rows the tables have is nothing a join is merged by: a table of three rows under one of some hundred, one without rows,
    /// a chain of them, all merge, and give the hashed joins' rows.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(5)]
    public void TablesOfAnyNumberOfRows_AreMerged(int threads)
    {
        using Made made = new();
        MemoryBatchSource many = made.Of(Pairs(400, true), 7, s_byI, name: "many"), few = made.Of([R(3, 1), R(3, 2), R(150, 3)], 2, s_byI, name: "few"), none = made.Of([], 1, s_byI, name: "none");
        EngineOptions options = s_unasked with { Threads = threads };
        foreach (JoinKind kind in (JoinKind[])[JoinKind.Inner, JoinKind.Left, JoinKind.Semi, JoinKind.Anti])
        {
            foreach (var (left, right) in ((MemoryBatchSource, MemoryBatchSource)[])[(many, few), (few, many), (few, few), (many, none), (none, many), (none, none)])
                Same(Join(Scan(0), Scan(1), ["I"], kind), [left, right], options, 0, 1, [0, 1]);
        }
        Assert.Equal(6, Same(Join(Scan(0), Scan(1), ["I"], JoinKind.Inner), [many, few], options, 0, 1, [0, 1]).Count);
        Assert.Equal(401, Same(Join(Scan(0), Scan(1), ["I"], JoinKind.Anti), [many, none], options, 0, 1, [0, 1]).Count);
        // The small join beneath the large one states its order as any merged join does: the one above merges too, and the groups come of both.
        LogicalPlan chain = Join(Join(Scan(0), Scan(1), ["I"], JoinKind.Left), Scan(2), ["I"], JoinKind.Left, suffix: "_c");
        Assert.Equal(403, Same(chain, [many, few, none], options, 0, 2, [0, 1, 2]).Count);
        Assert.Equal(201, Same(ByI(chain), [many, few, none], options, 1, 2, [0, 1, 2]).Count);
    }

    /// <summary>
    /// The order a table says is believed as the table says it is to be, also where nobody asked for the join to be merged or the
    /// groups to be made as the rows come: rows out of the order it has checked fail the query, naming the row; trusted, they give a
    /// group twice; and a table whose order is to be ignored is hashed.
    /// </summary>
    [Fact]
    public void ATableOutOfTheOrderItSays_FailsOrIsBelieved_AlsoUnasked()
    {
        using Made made = new();
        MemoryBatchSource right = made.Of(Pairs(300, true), 5, s_byI, name: "right");
        IBatchSource Lying(DeclaredOrder declared) => made.Of(Pairs(400, false), 7, s_byI, declared, "lying");
        IBatchSource checking = Lying(DeclaredOrder.Check), trusted = Lying(DeclaredOrder.Trust), ignored = Lying(DeclaredOrder.Ignore);
        LogicalPlan join = Join(Scan(0), Scan(1), ["I"], JoinKind.Inner), groups = PlanTests.GroupBy(Scan(0), [("I", Col("I"))], [("n", Len)], inOrder: false), sorted = SortedByI(Scan(0));
        foreach (var (plan, grouped, merged, leansOn) in ((LogicalPlan, int, int, int[])[])[(join, 0, 1, [0, 1]), (groups, 1, 0, [0]), (sorted, 0, 0, [0])])
        {
            InvalidDataException wrong = Assert.Throws<InvalidDataException>(() => GroupedRowsTests.Rows(plan, [checking, right], s_unasked, grouped, leansOn, merged));
            Assert.StartsWith("Row 101 of 'lying' sorts before the row above it by 'I': 50 after 150, while the table was said to come sorted by 'I' ascending, nulls last, and the query leans on that", wrong.Message);
            // Refused, nothing leans on the table: the rows are right whatever their order.
            Assert.NotEmpty(GroupedRowsTests.Rows(plan, [checking, right], s_unasked with { Merge = false, Group = false }, 0, [], 0));
            // To be ignored, it says no order: hashed, sorted.
            List<string> right_ = GroupedRowsTests.Rows(plan, [ignored, right], s_unasked, 0, [], 0);
            Assert.Equal(GroupedRowsTests.Rows(plan, [ignored, right], s_unasked with { Merge = false, Group = false }, 0, [], 0).Order(StringComparer.Ordinal), right_.Order(StringComparer.Ordinal));
        }
        // Trusted: 200 keys and a null, two of them torn in two by the rows that changed places; hashed, each once.
        Assert.Equal(201 + 2, GroupedRowsTests.Rows(groups, [trusted], s_unasked, 1, [0]).Count);
        Assert.Equal(201, GroupedRowsTests.Rows(groups, [trusted], s_unasked with { Group = false }, 0, []).Count);
        // The sort left out gives the rows as they lie, the join whatever pairs it meets: both end.
        Assert.Equal(GroupedRowsTests.Rows(Scan(0), [trusted], s_unasked, 0, []), GroupedRowsTests.Rows(sorted, [trusted], s_unasked, 0, [0]));
        Assert.InRange(GroupedRowsTests.Rows(join, [trusted, right], s_unasked, 0, [0, 1], 1).Count, 1, 800);
    }

    /// <summary>
    /// Groups are given as they are done, so a total that fails in the last group fails the query after groups before it were read:
    /// with the failure a hashed grouping has for it.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(5)]
    public void ASumTooLargeInALateGroup_FailsAfterTheGroupsBeforeItWereGiven(int threads)
    {
        Int128 most = Int128.Parse("99999999999999999999999999999999999999");
        Schema schema = new([new Field("g", Int32Type.Default, false), new Field("v", new Decimal128Type(38, 0), true)], null);
        using NativeStructBuilder builder = (NativeStructBuilder)NativeColumnBuilder.Create(new StructType(schema.FieldsList));
        const int Groups = 3000;
        for (int row = 0; row < 2 * Groups + 2; row++)
        {
            ((NativeFixedWidthBuilder<int>)builder.Children[0]).Append(row / 2);
            ((NativeFixedWidthBuilder<Int128>)builder.Children[1]).Append(row < 2 * Groups ? row : most);
        }
        builder.EndStructs(2 * Groups + 2);
        using RecordBatch batch = builder.ExportBatch(schema);
        MemoryBatchSource source = new("decimals", schema, [batch], [("g", new SortKey())], DeclaredOrder.Check);
        LogicalPlan plan = PlanTests.GroupBy(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), source.Schema), [("g", Col("g"))], [("s", PlanTests.Agg(AggKind.Sum, Col("v")))], inOrder: false);
        (int Rows, string Failure) Read(EngineOptions options, int grouped)
        {
            CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], options);
            Assert.Equal(grouped, query.Grouped);
            using IBatchStream stream = query.Execute();
            int rows = 0;
            try
            {
                while (stream.ReadNextRecordBatch() is { } given)
                {
                    using (given) rows += given.Length;
                }
            }
            catch (OverflowException e)
            {
                return (rows, e.Message);
            }
            return (rows, "");
        }
        const string Message = "A total has more than the 38 digits a decimal holds: Sum(col(\"v\"))";
        EngineOptions options = new(BlockRows: 64, Threads: threads, MorselRows: 64, BatchRows: 64, GroupRows: 16);
        var (rows, failure) = Read(options, 1);
        Assert.Equal(Message, failure);
        Assert.InRange(rows, 1, Groups);
        Assert.Equal(Message, Read(options with { Group = false }, 0).Failure);
    }
}
