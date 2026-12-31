using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Samidare.IR;
using Microsoft.FSharp.Collections;
using Polars.TestSupport;
using static Inazuma.Tests.WindowTests;
using static Inazuma.Tests.NestedCarryTests;
using Table = Inazuma.Tests.NestedCarryTests.Table;
using static Inazuma.Tests.PlanTests;

namespace Inazuma.Tests;

// What is worked out for each item of a list: SEMANTICS.md, "Functions of a list's items".
public sealed class NestedItemsTests
{
    /// <summary>The item in the body of a function of a list's items.</summary>
    internal static ScalarExpr Item => Col("");

    /// <summary>The item of the list so many lists around.</summary>
    internal static ScalarExpr Around(int lists) => Col(ScalarExprOps.elementName(lists));

    internal static ScalarExpr OfItems(ScalarFunction function, ScalarExpr lists, ScalarExpr body) => Fn(function, lists, body);

    /// <summary>
    /// A value for each item, the items a condition holds for (not those it is null for), whether it holds for one or for all (a list without items: for all),
    /// of numbers, strings, booleans, structs and lists in lists, one inside another and behind a filter, every way: what LINQ to Objects makes of the same
    /// lists. Null for a null list, whatever items lie under it.
    /// </summary>
    [Fact]
    public void WhatIsMadeOfEachItem_IsWhatLinqMakesOfTheLists()
    {
        using Table table = new(new Random(91), 400, 0);
        static ScalarExpr Long(long value) => Lit(LiteralValue.NewInt64(value));
        ScalarExpr even = Bin(BinaryOp.Eq, Bin(BinaryOp.Modulo, Item, Long(2)), Long(0));
        ScalarExpr small = Bin(BinaryOp.Lt, Item, Int(3)), valued = ScalarExpr.NewUnary(UnaryOp.IsNotNull, Item);
        // (A body with a branch of its own, and one that reads no item.)
        ScalarExpr branch = ScalarExpr.NewConditional(small, Bin(BinaryOp.Multiply, Item, Int(10)), ScalarExpr.NewCoalesce(ListModule.OfArray([Item, Int(-1)])));
        static long? Even(object? v) => (long?)v;
        static bool IsSmall(object? v) => (int?)v < 3;
        (string Name, ScalarExpr Value, Func<object?[], object?> Expected)[] results =
        [
            ("doubled", OfItems(ScalarFunction.ListEval, Col("n0"), Bin(BinaryOp.Add, Item, Item)), static n => Of(n[0], static l => l.Select(static v => (object?)(Even(v) * 2)))),
            ("even", OfItems(ScalarFunction.ListFilter, Col("n0"), even), static n => Of(n[0], static l => l.Where(static v => Even(v) % 2 == 0))),
            ("any even", OfItems(ScalarFunction.ListAny, Col("n0"), even), static n => Said(n[0], static l => l.Any(static v => Even(v) % 2 == 0))),
            ("all even", OfItems(ScalarFunction.ListAll, Col("n0"), even), static n => Said(n[0], static l => l.All(static v => Even(v) % 2 == 0))),
            ("with a branch", OfItems(ScalarFunction.ListEval, Col("n9"), branch), static n => Of(n[9], static l => l.Select(static v => (object?)(IsSmall(v) ? (int)v! * 10 : (int?)v ?? -1)))),
            ("one each", OfItems(ScalarFunction.ListEval, Col("n9"), Int(1)), static n => Of(n[9], static l => l.Select(static _ => (object?)1))),
            ("itself", OfItems(ScalarFunction.ListEval, Col("n1"), Item), static n => n[1]),
            ("some of some", OfItems(ScalarFunction.ListEval, OfItems(ScalarFunction.ListFilter, Col("n9"), small), Bin(BinaryOp.Add, Item, Int(1))), static n => Of(n[9], static l => l.Where(IsSmall).Select(static v => (object?)((int)v! + 1)))),
            ("texts", OfItems(ScalarFunction.ListEval, Col("n1"), Bin(BinaryOp.StringConcat, Item, Lit(LiteralValue.NewString(", and a text of more than twelve bytes")))),
                static n => Of(n[1], static l => l.Select(static v => (object?)Encoding.UTF8.GetBytes((v is byte[] text ? Encoding.UTF8.GetString(text) : "") + ", and a text of more than twelve bytes")))), // (a null is an empty string to a concatenation)
            ("texts there are", OfItems(ScalarFunction.ListFilter, Col("n2"), valued), static n => Of(n[2], static l => l.Where(static v => v is not null))),
            ("true ones", OfItems(ScalarFunction.ListFilter, Col("n3"), Item), static n => Of(n[3], static l => l.Where(static v => v is true))),
            ("all true", OfItems(ScalarFunction.ListAll, Col("n3"), Item), static n => Said(n[3], static l => l.All(static v => v is true))),
            // Structs whole.
            ("structs there are", OfItems(ScalarFunction.ListFilter, Col("n6"), ScalarExpr.NewUnary(UnaryOp.IsNotNull, Item)), static n => Of(n[6], static l => l.Where(static v => v is not null))),
            // Lists in lists: the texts there are in each, and whether one of the lists has none.
            ("inner texts", OfItems(ScalarFunction.ListEval, Col("n7"), OfItems(ScalarFunction.ListFilter, Item, valued)), static n => Of(n[7], static l => l.Select(static v => Of(v, static inner => inner.Where(static t => t is not null))))),
            ("any with all", OfItems(ScalarFunction.ListAny, Col("n7"), OfItems(ScalarFunction.ListAll, Item, valued)), static n => Said(n[7], static l => l.Any(static v => v is object?[] inner && inner.All(static t => t is not null)))),
            // A field of each struct.
            ("fields", OfItems(ScalarFunction.ListEval, Col("n6"), Fn(ScalarFunction.StructFieldByIndex, Item, Int(0))), static n => Of(n[6], static l => l.Select(static v => (v as object?[])?[0]))),
            // Whole numbers joined: a null one is an empty string.
            ("joined", Fn(ScalarFunction.NewListJoin(false), Col("n9"), Lit(LiteralValue.NewString(", "))), static n => n[9] is object?[] l ? Encoding.UTF8.GetBytes(string.Join(", ", l)) : null),
            // The values of maps as other values: as texts, and as small numbers (which wrap, as such a cast does).
            ("values as texts", ScalarExpr.NewCast(Col("n4"), LogicalType.NewArrow(new MapType(StringType.Default, StringType.Default)), true),
                static n => Of(n[4], static m => m.Select(static e => (object?)(object?[])[((object?[])e!)[0], ((object?[])e)[1] is int v ? Encoding.UTF8.GetBytes(v.ToString(System.Globalization.CultureInfo.InvariantCulture)) : null]))),
            ("small values", ScalarExpr.NewCast(Col("n4"), LogicalType.NewArrow(new MapType(StringType.Default, UInt8Type.Default)), false),
                static n => Of(n[4], static m => m.Select(static e => (object?)(object?[])[((object?[])e!)[0], ((object?[])e)[1] is int v ? unchecked((byte)v) : null]))),
            // Values of the row beside the item (n[^3]: k, n[^2]: sel, n[^1]: id), a text, whole expressions of the row, and in a body inside the body; a list of the row's read there.
            ("beside sel", OfItems(ScalarFunction.ListEval, Col("n9"), Bin(BinaryOp.Add, Item, Bin(BinaryOp.Multiply, Col("sel"), Int(3)))), static n => Of(n[9], l => l.Select(v => (object?)((int?)v + (int)n[^2]! * 3)))),
            ("under k", OfItems(ScalarFunction.ListFilter, Col("n9"), Bin(BinaryOp.Lt, Item, Col("k"))), static n => Of(n[9], l => l.Where(v => (int?)v < (int?)n[^3]))),
            ("any over sel", OfItems(ScalarFunction.ListAny, Col("n9"), Bin(BinaryOp.Gt, Item, Col("sel"))), static n => Said(n[9], l => l.Any(v => (int?)v > (int)n[^2]!))),
            ("k alone", OfItems(ScalarFunction.ListEval, Col("n9"), Col("k")), static n => Of(n[9], l => l.Select(_ => n[^3]))),
            ("all where sel", OfItems(ScalarFunction.ListAll, Col("n9"), Bin(BinaryOp.Lt, Col("sel"), Int(50))), static n => Said(n[9], l => l.All(_ => (int)n[^2]! < 50))),
            ("texts with sel", OfItems(ScalarFunction.ListEval, Col("n1"), Bin(BinaryOp.StringConcat, Item, ScalarExpr.NewCast(Col("sel"), LogicalTypes.String, false))),
                static n => Of(n[1], l => l.Select(v => (object?)Encoding.UTF8.GetBytes((v is byte[] text ? Encoding.UTF8.GetString(text) : "") + n[^2])))),
            ("texts not of sel's length", OfItems(ScalarFunction.ListEval, Col("n7"), OfItems(ScalarFunction.ListFilter, Item, Bin(BinaryOp.NotEq, Item, ScalarExpr.NewCast(Col("sel"), LogicalTypes.String, false)))),
                static n => Of(n[7], l => l.Select(v => Of(v, inner => inner.Where(t => t is byte[] text && Encoding.UTF8.GetString(text) != $"{n[^2]}"))))),
            ("some of the row's list", OfItems(ScalarFunction.ListFilter, Col("n9"), Bin(BinaryOp.And, small, OfItems(ScalarFunction.ListAny, Col("n0"), Bin(BinaryOp.Eq, Bin(BinaryOp.Modulo, Item, Long(3)), Bin(BinaryOp.Modulo, Col("id"), Long(3)))))),
                static n => Of(n[9], l => l.Where(v => IsSmall(v) && n[0] is object?[] others && others.Any(o => Even(o) % 3 == (long)n[^1]! % 3)))),
            // (A cast that is checked is left in the body: the list itself goes there, for each item.)
            ("the row's list for each", OfItems(ScalarFunction.ListEval, Col("n9"), Bin(BinaryOp.Add, ScalarExpr.NewCast(Item, LogicalTypes.Int64, true), Fn(ScalarFunction.ListSum, OfItems(ScalarFunction.ListEval, Col("n9"), ScalarExpr.NewCast(Bin(BinaryOp.Add, Item, Col("sel")), LogicalTypes.Int64, true))))),
                static n => Of(n[9], l => l.Select(v => (object?)((int?)v + l.Sum(w => (long?)((int?)w + (int)n[^2]!) ?? 0))))),
            // The item of the list around, one and two lists out, beside the row's values.
            ("less than each", OfItems(ScalarFunction.ListEval, Col("n9"), Fn(ScalarFunction.ListLen, OfItems(ScalarFunction.ListFilter, Col("n9"), Bin(BinaryOp.Lt, Item, Around(1))))),
                static n => Of(n[9], l => l.Select(v => (object?)(uint)l.Count(w => (int?)w < (int?)v)))),
            ("texts of each list there are in it", OfItems(ScalarFunction.ListEval, Col("n7"), OfItems(ScalarFunction.ListFilter, Col("n1"), Fn(ScalarFunction.NewListContains(false), Around(1), Item))),
                static n => Of(n[7], l => l.Select(v => v is not object?[] inner ? n[1] is null ? null : (object?[])[] : Of(n[1], own => own.Where(t => t is byte[] one && inner.Any(i => i is byte[] two && one.AsSpan().SequenceEqual(two))))))),
            ("any of three", OfItems(ScalarFunction.ListAny, Col("n9"), OfItems(ScalarFunction.ListAny, Col("n9"), OfItems(ScalarFunction.ListAll, Col("n9"), Bin(BinaryOp.Lt, Bin(BinaryOp.Add, Around(2), Item), Bin(BinaryOp.Add, Around(1), Col("sel")))))),
                static n => Said(n[9], l => l.Any(a => l.Any(b => l.All(c => (int?)a + (int?)c < (int?)b + (int)n[^2]!))))),
            // How many: the sum of ones, as the front end counts.
            ("small ones", Fn(ScalarFunction.ListSum, OfItems(ScalarFunction.ListEval, Col("n9"), ScalarExpr.NewCast(ScalarExpr.NewCoalesce(ListModule.OfArray([small, Lit(LiteralValue.NewBool(false))])), LogicalTypes.Int32, false))),
                static n => n[9] is object?[] l ? l.Count(IsSmall) : null),
        ];
        var byId = table.Rows.ToDictionary(static r => r.Id);
        foreach (int below in (int[])[100, 40, 3])
        {
            LogicalPlan plan = Project(below == 100 ? table.Scan() : LogicalPlan.NewFilter(table.Scan(), Below(below)), [("id", Col("id")), .. results.Select(static r => (r.Name, r.Value))]);
            foreach (EngineOptions way in Ways)
            {
                using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(table.Source)], way).Execute();
                int rows = 0;
                while (stream.ReadNextRecordBatch() is { } batch)
                {
                    using (batch)
                    {
                        for (int i = 0; i < batch.Length; i++, rows++)
                        {
                            long id = ((Int64Array)batch.Column(0)).GetValue(i)!.Value;
                            var (_, k, sel) = byId[id];
                            object?[] nested = [.. table.Models[id], k, sel, id];
                            for (int r = 0; r < results.Length; r++)
                            {
                                object? wanted = results[r].Expected(nested), got = NestedArrays.Model(batch.Column(1 + r), i);
                                Assert.True(NestedArrays.Compare(wanted, got) == 0, $"{way}, below {below}, row {i}, {results[r].Name}: {Text(got)}, not {Text(wanted)} of {Text(nested[0])} {Text(nested[9])}");
                            }
                        }
                    }
                }
                Assert.Equal(table.Rows.Count(r => r.Sel < below), rows);
            }
        }

        static object? Of(object? list, Func<IEnumerable<object?>, IEnumerable<object?>> made) => list is object?[] items ? (object?[])[.. made(items)] : null;
        static object? Said(object? list, Func<IEnumerable<object?>, bool> asked) => list is object?[] items ? asked(items) : null;
        static string Text(object? value) => value switch { null => "null", object?[] items => $"[{string.Join(", ", items.Select(Text))}]", byte[] text => Encoding.UTF8.GetString(text), _ => value.ToString()! };
    }

    /// <summary>
    /// Lists of a fixed size under every function of lists: the values lists of any size give, of lists of any size; moved or chosen among they keep it,
    /// beside others they are lists of any. Equal to those by their items, in a join and in a union too.
    /// </summary>
    [Fact]
    public void ListsOfAFixedSize_AreReadAsLists_AndKeptAsTheyAre()
    {
        using Table table = new(new Random(98), 400, 0);
        IArrowType even = NestedArrays.Types[11], any = new ListType(Int16Type.Default);
        Assert.True(even is FixedSizeListType { ListSize: 2, ValueDataType: Int16Type });
        ScalarExpr n = Col("n11"), back = Fn(ScalarFunction.ListReverse, n), none = Lit(LiteralValue.NewEmptyList(LogicalTypes.Int16));
        (string Name, ScalarExpr Value, IArrowType Type, Func<object?[]?, int, object?> Expected)[] results =
        [
            ("itself", OfItems(ScalarFunction.ListEval, n, Item), any, static (l, _) => l),
            ("there are", OfItems(ScalarFunction.ListFilter, n, ScalarExpr.NewUnary(UnaryOp.IsNotNull, Item)), any, static (l, _) => l?.Where(static v => v is not null).ToArray()),
            ("reversed", back, any, static (l, _) => l?.Reverse().ToArray()),
            ("sorted", Fn(ScalarFunction.ListSort, n, Lit(LiteralValue.NewBool(false))), any, static (l, _) => l?.Order(Comparer<object?>.Create(NestedArrays.Compare)).ToArray()),
            ("first", Fn(ScalarFunction.ListHead, n, Int(1)), any, static (l, _) => l?.Take(1).ToArray()),
            ("both", Fn(ScalarFunction.ListConcat, n, n), any, static (l, _) => l is null ? null : (object?[])[.. l, .. l]),
            ("or none", ScalarExpr.NewCoalesce(ListModule.OfArray([n, none])), any, static (l, _) => l ?? []),
            ("cast", ScalarExpr.NewCast(n, LogicalType.NewArrow(any), true), any, static (l, _) => l),
            ("length", Fn(ScalarFunction.ListLen, n), UInt32Type.Default, static (l, _) => l is null ? null : 2u),
            ("second", Fn(ScalarFunction.ListGet, n, Int(1)), Int16Type.Default, static (l, _) => l?[1]),
            ("chosen", ScalarExpr.NewConditional(Below(50), n, ScalarExpr.NewCoalesce(ListModule.OfArray([n, n]))), even, static (l, _) => l),
            ("some", ScalarExpr.NewConditional(Below(50), n, Lit(LiteralValue.NewNull(LogicalType.NewArrow(even)))), even, static (l, sel) => sel < 50 ? l : null),
            ("chosen beside others", ScalarExpr.NewConditional(Below(50), n, back), any, static (l, sel) => sel < 50 ? l : l?.Reverse().ToArray()),
            ("in a list", Fn(ScalarFunction.ListOf, n, n), new ListType(even), static (l, _) => (object?[])[l, l]),
            ("equal", Bin(BinaryOp.Eq, n, back), BooleanType.Default, static (l, _) => l is null ? null : NestedArrays.Compare(l[0], l[1]) == 0),
            ("equal to longer ones", Bin(BinaryOp.Eq, n, Fn(ScalarFunction.ListConcat, n, n)), BooleanType.Default, static (l, _) => l is null ? null : false),
        ];
        foreach (EngineOptions way in Ways)
        {
            CompiledQuery query = CompiledQuery.Create(Project(LogicalPlan.NewFilter(table.Scan(), Below(80)), [("id", Col("id")), ("sel", Col("sel")), .. results.Select(static r => (r.Name, r.Value))]), [SourceBinding.NewTable(table.Source)], way);
            for (int r = 0; r < results.Length; r++) Assert.True(Kaminari.Sazanami.Arrow.TypeSystem.ArrowTypes.SameType(results[r].Type, query.Schema.FieldsList[2 + r].DataType), $"{results[r].Name}: {query.Schema.FieldsList[2 + r].DataType}");
            int rows = 0;
            using IBatchStream stream = query.Execute();
            while (stream.ReadNextRecordBatch() is { } batch)
            {
                using (batch)
                {
                    for (int i = 0; i < batch.Length; i++, rows++)
                    {
                        var list = (object?[]?)table.Models[((Int64Array)batch.Column(0)).GetValue(i)!.Value][11];
                        int sel = ((Int32Array)batch.Column(1)).GetValue(i)!.Value;
                        for (int r = 0; r < results.Length; r++)
                            Assert.True(NestedArrays.Compare(results[r].Expected(list, sel), NestedArrays.Model(batch.Column(2 + r), i)) == 0, $"{way}, row {i}, {results[r].Name}: {NestedArrays.Render(batch.Column(2 + r), i)} of {NestedArrays.Render(batch.Column(12), i)}");
                    }
                }
            }
            Assert.Equal(table.Rows.Count(static r => r.Sel < 80), rows);
        }

        // Beside lists of any size: rows of both one behind another, and matched.
        LogicalPlan fixedOnes = Project(table.Scan(), ("id", Col("id")), ("l", n)), others = Project(table.Scan(), ("id", Col("id")), ("l", ScalarExpr.NewCast(n, LogicalType.NewArrow(any), true)));
        int valued = table.Rows.Count(r => table.Models[r.Id][11] is not null);
        Assert.InRange(valued, 1, 399);
        foreach (var (left, right) in ((LogicalPlan, LogicalPlan)[])[(fixedOnes, others), (others, fixedOnes)])
        {
            CompiledQuery both = CompiledQuery.Create(LogicalPlan.NewUnion(left, right, true), [SourceBinding.NewTable(table.Source)]);
            Assert.True(both.Schema.FieldsList[1].DataType is ListType);
            using IBatchStream united = both.Execute();
            Assert.Equal(800, Tables.Rows(united).Count);
            using IBatchStream distinct = CompiledQuery.Create(LogicalPlan.NewUnion(left, right, false), [SourceBinding.NewTable(table.Source)]).Execute();
            Assert.Equal(400, Tables.Rows(distinct).Count);
            LogicalPlan joined = LogicalPlan.NewJoin(left, right, ListModule.OfArray([Col("l"), Col("id")]), ListModule.OfArray([Col("l"), Col("id")]), JoinKind.Semi, Microsoft.FSharp.Core.FSharpOption<string>.None, JoinKeyCoalescing.KeepBoth, false, true);
            using IBatchStream matched = CompiledQuery.Create(joined, [SourceBinding.NewTable(table.Source)]).Execute();
            Assert.Equal(valued, Tables.Rows(matched).Count);
        }
    }

    /// <summary>
    /// A value that fails on some rows of a group, of those taken by their number or once alone: computed on the rows left, of one column and of several, listed, picked
    /// and added up; where one of those fails, the query does.
    /// </summary>
    [Fact]
    public void AValueOfSomeOfAGroupsRows_IsComputedOnThoseAlone()
    {
        using Table table = new(new Random(93), 300, 0);
        var groups = table.Rows.GroupBy(static r => r.K).ToList();
        // Below zero (no UInt32) on the rows of the lesser numbers of every group, on none of the two greatest.
        int least = groups.Min(static g => g.OrderByDescending(static r => r.Sel).ElementAt(1).Sel);
        Assert.All(groups, g => Assert.Contains(g, r => r.Sel < least));
        ScalarExpr one = ScalarExpr.NewCast(Bin(BinaryOp.Subtract, Col("sel"), Int(least)), LogicalTypes.UInt32, true);
        ScalarExpr two = Bin(BinaryOp.Add, ScalarExpr.NewCast(one, LogicalTypes.Int64, true), Col("id"));
        static ScalarExpr Aggregated(AggKind kind, ScalarExpr of) => ScalarExpr.NewAggregation(kind, Microsoft.FSharp.Core.FSharpOption<ScalarExpr>.Some(of), false);
        ScalarExpr Two(ScalarExpr value, bool greatest) => ScalarExpr.NewSlice(ScalarExpr.NewSortBy(value, ListModule.OfArray([new SortOrder(Col("sel"), greatest, false)])), 0, 2);
        LogicalPlan Plan(params (string, ScalarExpr)[] values) => GroupBy(table.Scan(), [("k", Col("k"))], values, null, true);
        LogicalPlan plan = Plan(("one", Aggregated(AggKind.List, Two(one, true))), ("two", Aggregated(AggKind.List, Two(two, true))), ("sum", Aggregated(AggKind.Sum, Two(two, true))), ("first", Aggregated(AggKind.First, Two(two, true))));
        foreach (EngineOptions way in Ways)
        {
            using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(table.Source)], way).Execute();
            int g = 0;
            while (stream.ReadNextRecordBatch() is { } batch)
            {
                using (batch)
                {
                    for (int i = 0; i < batch.Length; i++, g++)
                    {
                        var left = groups[g].OrderByDescending(static r => r.Sel).Take(2).ToList();
                        long[] both = [.. left.Select(r => r.Sel - least + r.Id)];
                        object?[] got = [.. Enumerable.Range(1, 4).Select(c => NestedArrays.Model(batch.Column(c), i))];
                        Assert.Equal(left.Select(r => (object?)(uint)(r.Sel - least)), (object?[])got[0]!);
                        Assert.Equal(both.Select(static v => (object?)v), (object?[])got[1]!);
                        Assert.Equal([both.Sum(), both[0]], got[2..]);
                    }
                }
            }
            Assert.Equal(groups.Count, g);
            using IBatchStream failing = CompiledQuery.Create(Plan(("one", Aggregated(AggKind.List, Two(one, false)))), [SourceBinding.NewTable(table.Source)], way).Execute();
            Assert.Contains("is outside the range of UInt32", Assert.Throws<OverflowException>(() => { while (failing.ReadNextRecordBatch() is { } batch) batch.Dispose(); }).Message);
        }
    }

    /// <summary>
    /// The rows of whole partitions as lists, in the order they came and in one of their own, and the value of the row of the least key, beside every row: over more rows
    /// than a thread takes at a time, so that partitions are put together from several threads' parts.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void ThePartitionsRows_AreListedInTheirOrder(int threads)
    {
        const int Rows = 150_000, Partitions = 40_000; // three or four rows each, far apart
        Row[] rows = [.. Enumerable.Range(0, Rows).Select(static i => new Row(i % Partitions, i, (short)(i * 7919L % 1000), null, null, null, null, null, null, null, null, null))];
        WithRows(new Random(97), rows, source =>
        {
            ScalarExpr By(ScalarExpr value) => ScalarExpr.NewSortBy(value, ListModule.OfArray([new SortOrder(Col("S"), true, false)]));
            ScalarExpr[] by = [Col("I")];
            LogicalPlan plan = Project(Scan(), ("L", Col("L")), ("list", Over(Fn(ScalarFunction.Implode, Col("L"), Flag(true)), by)), ("sorted", Over(Fn(ScalarFunction.Implode, By(Col("L")), Flag(true)), by)),
                ("least", Over(Fn(ScalarFunction.MinBy, Col("L"), Col("S")), by)), ("n", Over(Agg(AggKind.Len, null), by)));
            using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], new(Threads: threads)).Execute();
            int seen = 0;
            while (stream.ReadNextRecordBatch() is { } batch)
            {
                using (batch)
                {
                    for (int i = 0; i < batch.Length; i++, seen++)
                    {
                        long number = ((Int64Array)batch.Column(0)).GetValue(i)!.Value;
                        Row[] of = [.. Enumerable.Range(0, 4).Select(k => number % Partitions + (long)k * Partitions).Where(static l => l < Rows).Select(l => rows[l])];
                        Assert.Equal(of.Select(static r => (object?)r.L), (object?[])NestedArrays.Model(batch.Column(1), i)!);
                        Assert.Equal(of.OrderByDescending(static r => r.S).Select(static r => (object?)r.L), (object?[])NestedArrays.Model(batch.Column(2), i)!);
                        Assert.Equal(of.MinBy(static r => r.S)!.L, ((Int64Array)batch.Column(3)).GetValue(i));
                        Assert.Equal((uint)of.Length, ((UInt32Array)batch.Column(4)).GetValue(i));
                    }
                }
            }
            Assert.Equal(Rows, seen);
            return 0;
        });
    }

    /// <summary>
    /// A value of each nested type chosen by a test between two columns (a null of either is one), by the first that is not null of two and of three, every way: the
    /// values of the row each came from, whatever lies under the nulls. Made the items of a list, and such lists put one behind another, they are the same values.
    /// </summary>
    [Fact]
    public void NestedValues_AreChosenAmong_AndMadeItemsOfLists()
    {
        using Table left = new(new Random(95), 200, 0, unique: true), right = new(new Random(96), 200, 1000, unique: true);
        LogicalPlan both = LogicalPlan.NewJoin(left.Scan(0), Project(right.Scan(1), [("k2", Col("k")), ("id2", Col("id")), .. right.Names.Select(static n => ($"{n}_2", Col(n)))]), ListModule.OfArray([Col("k")]), ListModule.OfArray([Col("k2")]), JoinKind.Inner,
            Microsoft.FSharp.Core.FSharpOption<string>.None, JoinKeyCoalescing.KeepBoth, false, false);
        List<(string, ScalarExpr)> columns = [("id", Col("id")), ("id2", Col("id2")), ("sel", Col("sel"))];
        foreach (string name in left.Names)
        {
            ScalarExpr one = Col(name), other = Col($"{name}_2");
            columns.Add(($"case {name}", ScalarExpr.NewConditional(Below(40), one, other)));
            columns.Add(($"first {name}", ScalarExpr.NewCoalesce(ListModule.OfArray([one, other]))));
            columns.Add(($"both {name}", ScalarExpr.NewConditional(Below(20), other, ScalarExpr.NewConditional(Below(60), ScalarExpr.NewCoalesce(ListModule.OfArray([other, one])), one))));
            ScalarExpr made = Fn(ScalarFunction.ListOf, one, other);
            columns.Add(($"list {name}", made));
            columns.Add(($"lists {name}", Fn(ScalarFunction.ListConcat, made, Fn(ScalarFunction.ListFilter, Fn(ScalarFunction.ListOf, other, other, one), ScalarExpr.NewUnary(UnaryOp.IsNotNull, Item)))));
        }
        LogicalPlan plan = Project(LogicalPlan.NewFilter(both, Below(80)), [.. columns]);
        foreach (EngineOptions way in Ways)
        {
            using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(left.Source), SourceBinding.NewTable(right.Source)], way).Execute();
            int rows = 0;
            while (stream.ReadNextRecordBatch() is { } batch)
            {
                using (batch)
                {
                    for (int i = 0; i < batch.Length; i++, rows++)
                    {
                        object?[] one = left.Models[((Int64Array)batch.Column(0)).GetValue(i)!.Value], other = right.Models[((Int64Array)batch.Column(1)).GetValue(i)!.Value];
                        int sel = ((Int32Array)batch.Column(2)).GetValue(i)!.Value;
                        for (int c = 0; c < left.Names.Length; c++)
                        {
                            object?[] wanted = [sel < 40 ? one[c] : other[c], one[c] ?? other[c], sel < 20 ? other[c] : sel < 60 ? other[c] ?? one[c] : one[c],
                                (object?[])[one[c], other[c]], (object?[])[one[c], other[c], .. ((object?[])[other[c], other[c], one[c]]).Where(static v => v is not null)]];
                            for (int w = 0; w < wanted.Length; w++)
                                Assert.True(NestedArrays.Compare(wanted[w], NestedArrays.Model(batch.Column(3 + wanted.Length * c + w), i)) == 0, $"{way}, row {i}, column {left.Names[c]}, way {w}: {NestedArrays.Render(batch.Column(3 + wanted.Length * c + w), i)}");
                        }
                    }
                }
            }
            Assert.Equal(left.Rows.Count(static r => r.Sel < 80), rows);
        }
    }

    /// <summary>Lists of decimals of one scale and of 5 and 38 digits, made items of a list, one behind another, or chosen among: decimals of 38 digits, whichever comes first.</summary>
    [Fact]
    public void DecimalsInsideListsPutTogether_AreOfTheMostDigits()
    {
        using Table table = new(new Random(97), 20, 0);
        static ScalarExpr Of(int digits) => Fn(ScalarFunction.ListOf, ScalarExpr.NewCast(Col("sel"), LogicalTypes.decimalOf(digits, 0), true));
        ScalarExpr few = Fn(ScalarFunction.ListOf, Of(5)), many = Fn(ScalarFunction.ListOf, Of(38));
        LogicalPlan plan = Project(table.Scan(), ("a", Fn(ScalarFunction.ListOf, Of(5), Of(38))), ("b", Fn(ScalarFunction.ListConcat, few, many)), ("c", ScalarExpr.NewConditional(Below(50), few, many)), ("d", Fn(ScalarFunction.ListConcat, many, few)));
        CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(table.Source)]);
        Assert.All(query.Schema.FieldsList, static f => Assert.Equal(38, ((Decimal128Type)((ListType)((ListType)f.DataType).ValueDataType).ValueDataType).Precision));
        using IBatchStream stream = query.Execute();
        Assert.Equal(20, Tables.Rows(stream).Count);
    }

    internal sealed record ListRow(long Id, long[]? L);

    /// <summary>
    /// Rows whose lists hold many items are cut by those: a row in seven a list of 2000, the others one of 100, no more than 6400 in a morsel (64 rows and up
    /// to one longer list), each an item of work of its own; a longer list is one alone. So are a group's lists, which one thread took before for the few
    /// rows they are. The rows are those of one thread, in their order, and pieces of many items come as batches as they are.
    /// </summary>
    [Fact]
    public void MorselsAreCutByTheItemsOfTheirLists()
    {
        ListRow[] rows = [.. Enumerable.Range(0, 1000).Select(static i => new ListRow(i, i % 11 == 5 ? null : [.. Enumerable.Range(0, i == 500 ? 20_000 : i % 7 == 0 ? 2000 : 100).Select(k => (long)(i + k))]))];
        using ArrowRowBuilder<ListRow> builder = new();
        builder.AppendRange(rows);
        using RecordBatch all = builder.ExportBatch();
        MemoryBatchSource source = new("rows", all.Schema, [all], [("Id", new Kaminari.Sazanami.Ordering.SortKey())], DeclaredOrder.Trust);
        LogicalPlan scan = LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), source.Schema);
        // Out of a sort and out of a merged join the rows are named one by one: they count as many items as rows of the batch have on average.
        LogicalPlan sorted = LogicalPlan.NewSort(scan, ListModule.OfArray([new SortOrder(Col("Id"), true, false)]));
        LogicalPlan merged = LogicalPlan.NewJoin(scan, Project(scan, ("other", Col("Id"))), ListModule.OfArray([Col("Id")]), ListModule.OfArray([Col("other")]), JoinKind.Inner, Microsoft.FSharp.Core.FSharpOption<string>.None, JoinKeyCoalescing.KeepBoth, true, true);
        ScalarExpr odd = Bin(BinaryOp.Eq, Bin(BinaryOp.Modulo, Item, Lit(LiteralValue.NewInt64(2))), Lit(LiteralValue.NewInt64(1)));
        long items = rows.Sum(static r => r.L?.Length ?? 0L);
        LogicalPlan groups = LogicalPlan.NewGroupBy(LogicalPlan.NewExplode(scan, ListModule.OfArray(["L"]), false, false), ListModule.OfArray([ScalarExpr.NewAlias(Bin(BinaryOp.Modulo, Col("Id"), Lit(LiteralValue.NewInt64(20))), "g")]),
            ListModule.OfArray([Tuple.Create("L", Agg(AggKind.List, Col("L")))]), Microsoft.FSharp.Core.FSharpOption<ScalarExpr>.None, true);
        (string Name, LogicalPlan Plan, int Least)[] plans =
        [
            ("of each", Project(scan, ("Id", Col("Id")), ("x", OfItems(ScalarFunction.ListEval, Col("L"), Bin(BinaryOp.Add, Item, Item)))), (int)(items / 6400)),
            ("kept", LogicalPlan.NewFilter(scan, OfItems(ScalarFunction.ListAny, Col("L"), odd)), (int)(items / 6400)),
            ("sorted", Project(sorted, ("Id", Col("Id")), ("x", OfItems(ScalarFunction.ListEval, Col("L"), Bin(BinaryOp.Add, Item, Item)))), (int)(items / 6400) / 2),
            ("merged", Project(merged, ("Id", Col("Id")), ("x", OfItems(ScalarFunction.ListEval, Col("L"), Bin(BinaryOp.Add, Item, Item)))), (int)(items / 6400) / 2),
            ("of a group's", Project(groups, ("g", Col("g")), ("x", OfItems(ScalarFunction.ListFilter, Col("L"), odd))), (int)(items / 6400) + 20),
            // Where a list is only looked at, or handed on, its items count nothing.
            ("counted", Project(scan, ("Id", Col("Id")), ("x", ScalarExpr.NewCast(Fn(ScalarFunction.ListLen, Col("L")), LogicalTypes.Int64, false))), 0),
        ];
        foreach (var (name, plan, least) in plans)
        {
            List<string> alone = Rendered(new(Threads: 1), out _);
            WorkWatch work = new();
            Assert.Equal(alone, Rendered(new(Threads: 4, MorselItems: 6400) { Work = work }, out int batches));
            if (least == 0) Assert.True(work.Items == 1 && batches == 1, $"{name}: {work.Items} items, {batches} batches");
            else Assert.True(work.Items >= least && batches >= (name == "of a group's" ? 20 : least / 2), $"{name}: {work.Items} items of work, {batches} batches, not {least}");

            List<string> Rendered(EngineOptions options, out int batches)
            {
                List<string> shown = [];
                batches = 0;
                using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], options).Execute();
                for (; stream.ReadNextRecordBatch() is { } batch; batches++)
                {
                    using (batch) shown.AddRange(Enumerable.Range(0, batch.Length).Select(i => $"{NestedArrays.Render(batch.Column(0), i)}: {NestedArrays.Render(batch.Column(1), i)}"));
                }
                return shown;
            }
        }
    }

    /// <summary>
    /// A raising body behind a condition of its row (the left of an And or an Or, a conditional's test, an earlier value of a Coalesce) is not reached where that keeps it from
    /// being: the guards (<see cref="RaisingGuards"/>) go to the list, which has no item to fail on then, inside another body too.
    /// </summary>
    [Fact]
    public void ARaisingBody_IsGuardedByTheConditionsOfItsRow()
    {
        using Table table = new(new Random(94), 300, 0);
        // No UInt8: numbers below zero and above 255.
        ScalarExpr number = ScalarExpr.NewFunction(ScalarFunction.CheckedNarrow, ListModule.OfArray([Item, Lit(LiteralValue.NewBool(true))]), LogicalTypes.UInt8);
        ScalarExpr any = ScalarExpr.NewFunction(ScalarFunction.ListAny, ListModule.OfArray([Col("n9"), Bin(BinaryOp.Gt, number, Lit(LiteralValue.NewUInt8(200)))]), LogicalTypes.Boolean);
        static bool Fits(object? n) => n is not object?[] items || items.All(static v => v is null or (int and >= 0 and <= 255));
        HashSet<long> wide = [.. table.Models.Where(static m => !Fits(m.Value[9])).Select(static m => m.Key)];
        Assert.InRange(wide.Count, 1, 299);
        ScalarExpr bad = wide.Select(static id => Bin(BinaryOp.Eq, Col("id"), Lit(LiteralValue.NewInt64(id)))).Aggregate(static (a, b) => Bin(BinaryOp.Or, a, b)), good = ScalarExpr.NewUnary(UnaryOp.Not, bad);
        ScalarExpr none = Lit(LiteralValue.NewNull(LogicalTypes.Boolean));
        ScalarExpr length = ScalarExpr.NewFunction(ScalarFunction.ListLen, ListModule.OfArray([OfItems(ScalarFunction.ListEval, Col("n9"), number)]), LogicalTypes.UInt32);
        (string, ScalarExpr)[] values =
        [
            ("and", Bin(BinaryOp.And, good, any)), ("or", Bin(BinaryOp.Or, bad, any)), ("case", ScalarExpr.NewConditional(good, any, none)),
            ("coalesce", ScalarExpr.NewCoalesce(ListModule.OfArray([ScalarExpr.NewConditional(bad, Lit(LiteralValue.NewBool(false)), none), any]))), ("length", ScalarExpr.NewConditional(good, length, Lit(LiteralValue.NewUInt32(7)))),
        ];
        LogicalPlan guarded = RaisingGuards.ofPlan(Project(table.Scan(), [("id", Col("id")), .. values]));
        foreach (EngineOptions way in Ways)
        {
            using IBatchStream stream = CompiledQuery.Create(guarded, [SourceBinding.NewTable(table.Source)], way).Execute();
            foreach (object?[] row in Tables.Rows(stream))
            {
                bool isWide = wide.Contains((long)row[0]!);
                object?[]? items = (object?[]?)table.Models[(long)row[0]!][9];
                bool? said = items?.Any(static v => v is int and > 200);
                Assert.Equal([isWide ? false : said, isWide ? true : said, isWide ? null : said, isWide ? false : said, isWide ? 7u : items is null ? null : (uint)items.Length], row[1..]);
            }
            using IBatchStream failing = CompiledQuery.Create(RaisingGuards.ofPlan(Project(table.Scan(), ("any", length))), [SourceBinding.NewTable(table.Source)], way).Execute();
            Assert.Throws<OverflowException>(() => Tables.Rows(failing));
        }
    }

    /// <summary>A checked cast of a map's values fails on the first value that is none of the new type, of the rows asked for alone.</summary>
    [Fact]
    public void AMapsValuesCast_FailWhereOneIsRead()
    {
        using Table table = new(new Random(92), 200, 0);
        ScalarExpr cast = ScalarExpr.NewCast(Col("n4"), LogicalType.NewArrow(new MapType(StringType.Default, UInt8Type.Default)), true);
        // The rows whose map has a value beyond a byte.
        HashSet<long> wide = [.. table.Models.Where(static m => m.Value[4] is object?[] entries && entries.Any(static e => ((object?[])e!)[1] is int v && v is < 0 or > 255)).Select(static m => m.Key)];
        Assert.InRange(wide.Count, 1, 199);
        ScalarExpr fits = ScalarExpr.NewUnary(UnaryOp.Not, wide.Select(static id => Bin(BinaryOp.Eq, Col("id"), Lit(LiteralValue.NewInt64(id)))).Aggregate(static (a, b) => Bin(BinaryOp.Or, a, b)));
        foreach (EngineOptions way in Ways)
        {
            using IBatchStream failing = CompiledQuery.Create(Project(table.Scan(), ("m", cast)), [SourceBinding.NewTable(table.Source)], way).Execute();
            Assert.Contains("is outside the range of UInt8", Assert.Throws<OverflowException>(() => { while (failing.ReadNextRecordBatch() is { } batch) batch.Dispose(); }).Message);
            using IBatchStream stream = CompiledQuery.Create(Project(LogicalPlan.NewFilter(table.Scan(), fits), ("m", cast)), [SourceBinding.NewTable(table.Source)], way).Execute();
            int rows = 0;
            while (stream.ReadNextRecordBatch() is { } batch)
            {
                rows += batch.Length;
                batch.Dispose();
            }
            Assert.Equal(200 - wide.Count, rows);
        }
    }

    /// <summary>
    /// A body that fails on an item fails the query where LINQ would get to that item: a value for each item, and the items a condition holds for, read every
    /// one; any and all stop at the first item that settles them. Not on the items of rows a filter or a branch leaves out. The error names the item.
    /// </summary>
    [Theory]
    [InlineData("[1, 2, -1]", "Any > 1", true, 500)]
    [InlineData("[1, -1, 2]", "Any > 1", null, 500)]
    [InlineData("[1, 0, -1]", "All > 0", false, 500)]
    [InlineData("[1, -1, 0]", "All > 0", null, 5000)]
    [InlineData("[1, 2, -1]", "Select", null, 5000)]
    [InlineData("[1, 2, -1]", "Any > 1", true)] // 2 settles it before -1
    [InlineData("[1, -1, 2]", "Any > 1", null)]
    [InlineData("[-1, 2]", "Any > 1", null)]
    [InlineData("[1, 1, -1]", "Any > 1", null)] // none settles it
    [InlineData("[1, 0, -1]", "All > 0", false)] // 0 settles it before -1
    [InlineData("[1, -1, 0]", "All > 0", null)]
    [InlineData("[1, 2, 3]", "All > 0", true)]
    [InlineData("[]", "All > 0", true)]
    [InlineData("[1, 2, -1]", "Where > 1", null)]
    [InlineData("[1, 2, -1]", "Select", null)]
    [InlineData("[1, 2]", "Select", true)] // no item fails
    public void ABodyThatFails_FailsWhereTheItemIsReached(string list, string asked, bool? said, int before = 0)
    {
        long[] items = System.Text.Json.JsonDocument.Parse(list).RootElement.EnumerateArray().Select(static e => e.GetInt64()).ToArray();
        // Rows of the list beside others without a failing item, more than a block of them.
        const int Rows = 300, At = 170;
        Int64Array.Builder id = new();
        ListArray.Builder lists = new(Int64Type.Default);
        var values = (Int64Array.Builder)lists.ValueBuilder;
        for (int i = 0; i < Rows; i++)
        {
            id.Append(i);
            lists.Append();
            // (Before them in that row as many items as change nothing, so that they lie in another part of the block's items than the row's first.)
            foreach (long item in i == At ? [.. Enumerable.Repeat(1L, before), .. items] : (long[])[i % 3 + 1]) values.Append(item);
        }
        using RecordBatch batch = new(new Schema([new Field("id", Int64Type.Default, true), new Field("l", new ListType(Int64Type.Default), true)], null), [id.Build(), lists.Build()], Rows);
        MemoryBatchSource source = new("rows", batch.Schema, [batch]);
        LogicalPlan scan = LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), source.Schema);
        // No UInt32 is below zero.
        ScalarExpr number = ScalarExpr.NewCast(Item, LogicalTypes.UInt32, true);
        ScalarExpr Over(uint most) => Bin(BinaryOp.Gt, number, Lit(LiteralValue.NewUInt32(most)));
        ScalarExpr made = asked switch
        {
            "Any > 1" => OfItems(ScalarFunction.ListAny, Col("l"), Over(1)),
            "All > 0" => OfItems(ScalarFunction.ListAll, Col("l"), Over(0)),
            "Where > 1" => OfItems(ScalarFunction.ListFilter, Col("l"), Over(1)),
            _ => OfItems(ScalarFunction.ListEval, Col("l"), number),
        };
        ScalarExpr elsewhere = Bin(BinaryOp.NotEq, Col("id"), Lit(LiteralValue.NewInt64(At)));
        foreach (EngineOptions way in Ways)
        {
            if (said is null)
            {
                Exception failure = Assert.ThrowsAny<OverflowException>(() => Run(Project(scan, ("x", made)), way));
                Assert.Contains("-1 is outside the range of UInt32", failure.Message);
            }
            else if (asked != "Select") Assert.Equal(said, Run(Project(scan, ("x", made)), way)[At][0]);
            else Run(Project(scan, ("x", made)), way);
            Assert.Equal(Rows - 1, Run(Project(LogicalPlan.NewFilter(scan, elsewhere), ("x", made)), way).Count);
            if (asked is "Any > 1" or "All > 0") Assert.Null(Run(Project(scan, ("x", ScalarExpr.NewConditional(elsewhere, made, Lit(LiteralValue.NewNull(LogicalTypes.Boolean))))), way)[At][0]);
        }

        List<object?[]> Run(LogicalPlan plan, EngineOptions way)
        {
            using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], way).Execute();
            List<object?[]> rows = [];
            while (stream.ReadNextRecordBatch() is { } result)
            {
                using (result)
                {
                    for (int i = 0; i < result.Length; i++) rows.Add([.. Enumerable.Range(0, result.ColumnCount).Select(c => NestedArrays.Model(result.Column(c), i))]);
                }
            }
            return rows;
        }
    }
}
