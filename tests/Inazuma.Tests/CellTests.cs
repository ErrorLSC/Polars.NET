using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Ordering;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;
using Polars.TestSupport;
using static Inazuma.Tests.PlanTests;

namespace Inazuma.Tests;

/// <summary>
/// Aggregates of the rows of one value each (a PIVOT), which find their states by the number of the value: each gives what a grouping of its own does, whose one value is
/// tested on every row. <see cref="CompiledQuery.Numbered"/> tells that they do, and that those of the same expressions share one numbering.
/// </summary>
[RunsLong]
public sealed class CellTests
{
    private static ScalarExpr Lit(LiteralValue value) => ScalarExpr.NewLiteral(value);

    private static ScalarExpr Is(ScalarExpr of, LiteralValue value) => ScalarExpr.NewBinary(BinaryOp.Eq, of, Lit(value));

    private static ScalarExpr And(ScalarExpr one, ScalarExpr other) => ScalarExpr.NewBinary(BinaryOp.And, one, other);

    /// <summary><c>CASE WHEN test THEN value END</c>.</summary>
    private static ScalarExpr When(ScalarExpr test, ScalarExpr value) => ScalarExpr.NewConditional(test, value, Lit(LiteralValue.NewNull(LogicalTypes.Null)));

    /// <summary><c>CASE WHEN test THEN value ELSE other END</c>.</summary>
    private static ScalarExpr Else(ScalarExpr test, ScalarExpr value, LiteralValue other) => ScalarExpr.NewConditional(test, value, Lit(other));

    /// <summary>Doubles whose sum is the same in whatever order they are added.</summary>
    private static ScalarExpr Halves() => ScalarExpr.NewCast(Col("S"), LogicalTypes.Float64, true);

    private static ScalarExpr Wide(ScalarExpr e) => ScalarExpr.NewCast(e, LogicalTypes.Int64, true);

    /// <summary>Values each column of the tables has, some at the ends of its type, and one it has not.</summary>
    private static readonly (string Column, LiteralValue[] Values)[] s_values =
    [
        ("I", [.. ((int[])[0, 1, -5, int.MinValue, int.MaxValue, 77]).Select(LiteralValue.NewInt32)]),
        ("L", [.. ((long[])[0L, -1, 5, long.MinValue, 1L << 40, 77]).Select(LiteralValue.NewInt64)]),
        ("S", [.. Enumerable.Range(-6, 13).Select(static i => LiteralValue.NewInt32(i))]),
        ("U", [.. ((uint[])[0u, 3, uint.MaxValue, 9]).Select(LiteralValue.NewUInt32)]),
        ("T", [.. ((string[])["", "a", "ab", "exactly 12 b", "thirteen byte", "a value too long for a view", "a value too long for a vieW", "ünïcode", "none"]).Select(LiteralValue.NewString)]),
        ("Day", [.. Enumerable.Range(0, 9).Select(static i => LiteralValue.NewDate(new DateOnly(1969, 12, 28).AddDays(i)))]),
        ("M", [.. ((decimal[])[0m, 0.5m, -1.5m, 1m, 9m]).Select(LiteralValue.NewDecimal)]),
    ];

    private static readonly Func<ScalarExpr, ScalarExpr>[] s_aggregates =
    [
        static t => Agg(AggKind.Count, When(t, Lit(LiteralValue.NewInt32(1)))), static t => Agg(AggKind.Count, When(t, Col("V"))),
        static t => Agg(AggKind.SumOrNull, Wide(When(t, Col("S")))), static t => Agg(AggKind.Sum, When(t, Wide(Col("S")))), static t => Agg(AggKind.SumOrNull, When(t, Col("M"))),
        // (A cast that may fail, and does on no row.)
        static t => Agg(AggKind.SumOrNull, When(t, ScalarExpr.NewCast(Col("S"), LogicalTypes.Int8, true))), static t => Agg(AggKind.SumOrNull, Else(t, ScalarExpr.NewCast(Col("S"), LogicalTypes.Int8, true), LiteralValue.NewInt8(0))),
        static t => Agg(AggKind.Mean, When(t, Col("S"))), static t => Agg(AggKind.NewVar(1), When(t, Col("S"))),
        static t => Agg(AggKind.Min, When(t, Col("V"))), static t => Agg(AggKind.Max, When(t, Col("L"))), static t => Agg(AggKind.Max, When(t, Col("B"))), static t => Agg(AggKind.MinNanLargest, When(t, Col("F"))),
        static t => Agg(AggKind.FirstNonNull, When(t, Col("V"))), static t => Agg(AggKind.LastNonNull, When(t, Col("L"))),
        static t => Agg(AggKind.BitXor, When(t, Col("L"))),
        static t => Agg(AggKind.Median, When(t, Col("S"))), static t => Agg(AggKind.NewQuantile(0.3, QuantileMethod.Equiprobable), When(t, Col("M"))), static t => Agg(AggKind.NewMode(false), When(t, Col("V"))),
        // Distinct values, a null one of them: of those rows, and of all with a null for the others.
        static t => Agg(AggKind.Count, When(t, Col("V")), true), static t => Agg(AggKind.Count, When(t, Col("S")), true),
        static t => Agg(AggKind.Count, ScalarExpr.NewFunction(ScalarFunction.Filter, ListModule.OfArray([Col("V"), t]), LogicalType.Unknown), true),
        static t => Agg(AggKind.Count, ScalarExpr.NewFunction(ScalarFunction.Filter, ListModule.OfArray([Col("L"), t]), LogicalType.Unknown), true),
        // The other rows with a constant: 0 for a sum, for a count, the least and the greatest whatever it is.
        static t => Agg(AggKind.SumOrNull, Wide(Else(t, Col("S"), LiteralValue.NewInt16(0)))), static t => Agg(AggKind.Sum, Else(t, Wide(Col("S")), LiteralValue.NewInt64(0))),
        static t => Agg(AggKind.SumOrNull, Else(t, Lit(LiteralValue.NewInt32(1)), LiteralValue.NewInt32(0))), static t => Agg(AggKind.SumOrNull, Else(t, Col("M"), LiteralValue.NewDecimal(0))),
        static t => Agg(AggKind.SumOrNull, Else(t, Halves(), LiteralValue.NewFloat64(0))), static t => Agg(AggKind.Count, Else(t, Col("V"), LiteralValue.NewString("x"))),
        static t => Agg(AggKind.Count, Else(t, Col("S"), LiteralValue.NewInt16(0))),
        static t => Agg(AggKind.Max, Else(t, Lit(LiteralValue.NewInt32(1)), LiteralValue.NewInt32(0))), static t => Agg(AggKind.Min, Else(t, Col("S"), LiteralValue.NewInt16(2))),
        static t => Agg(AggKind.Max, Else(t, Col("L"), LiteralValue.NewInt64(-3))), static t => Agg(AggKind.Max, Else(t, Col("V"), LiteralValue.NewString("ab"))),
        // As LINQ writes them (`g.Where(p).Count()`, `g.Where(p).Sum(v)`).
        static t => Agg(AggKind.Len, ScalarExpr.NewFunction(ScalarFunction.Filter, ListModule.OfArray([Col("S"), t]), LogicalType.Unknown)),
        static t => Agg(AggKind.Sum, ScalarExpr.NewFunction(ScalarFunction.Filter, ListModule.OfArray([Col("S"), t]), LogicalType.Unknown)),
    ];

    private static (List<object?[]> Rows, CompiledQuery Query) Run(LogicalPlan plan, IBatchSource source, EngineOptions options)
    {
        CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], options);
        return (Tables.Run(query, plan), query);
    }

    // (The last digits of a variance depend on what each thread took.)
    private static object? Shown(object? value) => value is double d ? d.ToString("G9") : value is object?[] items ? string.Join(",", items) : value;

    // Each aggregate beside the others is what it is alone, over the same groups in the same order.
    private static void Same(LogicalPlan input, (string, ScalarExpr)[] keys, (string Name, ScalarExpr Value)[] aggregates, IBatchSource source, EngineOptions options, int numbered)
    {
        LogicalPlan Plan((string, ScalarExpr)[] of) => keys.Length == 0 ? Project(input, of) : GroupBy(input, keys, of, null, true);
        LogicalPlan plan = Plan(aggregates);
        var (rows, query) = Run(plan, source, options);
        Assert.Equal(numbered, query.Numbered);
        foreach (var (a, aggregate) in aggregates.Index())
        {
            var (alone, single) = Run(Plan([aggregate]), source, options with { Group = false });
            Assert.Equal(0, single.Numbered);
            Assert.Equal(alone.Count, rows.Count);
            foreach (var (expected, got) in alone.Zip(rows))
            {
                Assert.Equal(expected[..keys.Length], got[..keys.Length]);
                if (!Equals(Shown(expected[^1]), Shown(got[keys.Length + a]))) Assert.Fail($"{aggregate.Name}: {expected[^1] ?? "null"} alone, {got[keys.Length + a] ?? "null"} beside others\n{IrOps.Format(plan)}");
            }
        }
    }

    /// <summary>
    /// Values of every type, of one column or of two, asked for some of them, by keys of few groups and of nearly as many as there are rows, whatever is merged, partitioned
    /// or not grouped by the threads, and over rows that come in the order of the key.
    /// </summary>
    [Fact]
    public void EachAggregateIsWhatItIsAlone()
    {
        int grouped = 0;
        for (int round = 0; round < 40; round++)
        {
            Random random = new(7300 + round);
            int count = ((int[])[0, 1, 70, 700, 3000])[random.Next(5)], groups = random.Next(3) switch { 0 => 4, 1 => 60, _ => 2000 };
            Row[] rows = [.. Enumerable.Range(0, count).Select(_ => Tables.Random(random, random.Next(2) * 0.2) with { At = DateTime.UnixEpoch.AddDays(random.Next(groups)) })];
            bool ordered = random.Next(3) == 0;
            if (ordered) rows = [.. rows.OrderBy(static r => r.At)];
            List<RecordBatch> batches = Tables.Batches(random, rows);
            try
            {
                MemoryBatchSource source = new("rows", batches[0].Schema, batches, ordered ? [("At", new SortKey(false, false))] : null);
                var (column, values) = s_values[random.Next(s_values.Length)];
                ScalarExpr of = column == "S" ? ScalarExpr.NewCast(Col("S"), LogicalTypes.Int32, true) : Col(column);
                List<ScalarExpr> tests = [.. values.OrderBy(_ => random.Next()).Take(random.Next(2, values.Length + 1)).Select(v => random.Next(2) == 0 ? Is(of, v) : ScalarExpr.NewBinary(BinaryOp.Eq, Lit(v), of))];
                if (random.Next(3) == 0 && column != "Day")
                {
                    LiteralValue[] days = s_values.First(static v => v.Column == "Day").Values;
                    tests = [.. tests.SelectMany(t => days.Take(2).Select(d => random.Next(2) == 0 ? And(t, Is(Col("Day"), d)) : And(Is(Col("Day"), d), t)))];
                }
                (string, ScalarExpr)[] aggregates = [.. s_aggregates.Where(_ => random.Next(4) == 0).SelectMany((a, i) => tests.Select((t, j) => ($"a{i} {j}", a(t))))];
                if (aggregates.Length == 0) aggregates = [.. tests.Select((t, j) => ($"a{j}", s_aggregates[2](t)))];
                (string, ScalarExpr)[] keys = random.Next(5) == 0 ? [] : [("at", Col("At"))];
                EngineOptions options = new(BlockRows: 64, MorselRows: 128, Threads: random.Next(2) * 3 + 1, RowsApart: ((int[])[16, 300, 16384])[random.Next(3)], GroupRows: random.Next(2) == 0 ? 20 : 65536);
                Same(Scan(), keys, aggregates, source, options, 1);
                if (ordered && keys.Length > 0) grouped += CompiledQuery.Create(GroupBy(Scan(), keys, aggregates, null, true), [SourceBinding.NewTable(source)], options).Grouped;
            }
            finally
            {
                foreach (RecordBatch batch in batches) batch.Dispose();
            }
        }
        Assert.True(grouped > 2, $"{grouped} rounds grouped as the rows come");
    }

    private static T WithTable<T>(Func<IBatchSource, T> use, params Row[] rows)
    {
        List<RecordBatch> batches = Tables.Batches(new(3), rows);
        try
        {
            return use(new MemoryBatchSource("rows", batches[0].Schema, batches));
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }

    private static Row Of(int? i, long? l, short? s = null, decimal? m = null) => new(i, l, s, null, null, null, null, null, null, null, null, m);

    /// <summary>Which aggregates are found by a number: two values of the same expressions or more, however many aggregates; not others, which stand beside them as ever.</summary>
    [Fact]
    public void ANumberingIsShared_AndAskedForByTwoValuesOrMore()
    {
        ScalarExpr One(int value, string column = "I") => Agg(AggKind.SumOrNull, When(Is(Col(column), LiteralValue.NewInt32(value)), Wide(Col("S"))));
        Row[] rows = [.. Enumerable.Range(0, 200).Select(static i => Of(i % 5, i % 3, (short)i))];
        WithTable(source =>
        {
            void Check(int numbered, params ScalarExpr[] aggregates) => Same(Scan(), [("l", Col("L"))], [.. aggregates.Select(static (a, i) => ($"a{i}", a))], source, new(Threads: 1), numbered);
            Check(0, One(1));
            Check(0, One(1), One(1));
            Check(1, One(1), One(2));
            Check(1, One(1), One(2), Agg(AggKind.Count, When(Is(Col("I"), LiteralValue.NewInt32(3)), Col("S"))), Agg(AggKind.Len, null), Agg(AggKind.Median, Col("S")));
            Check(2, One(1), One(2), One(1, "S"), One(2, "S"));
            // Other rows with 0 share it with those that have none; with another number in a sum, or in a mean, they are as they are.
            ScalarExpr Other(int value, short other, AggKind kind) => Agg(kind, Else(Is(Col("I"), LiteralValue.NewInt32(value)), Col("S"), LiteralValue.NewInt16(other)));
            Check(1, One(1), Other(2, 0, AggKind.SumOrNull));
            Check(0, Other(1, 1, AggKind.SumOrNull), Other(2, 1, AggKind.SumOrNull));
            Check(0, Other(1, 0, AggKind.Mean), Other(2, 0, AggKind.Mean));
            // Of other tests than equalities, of two values at once and lists: as they are.
            Check(0, [.. Enumerable.Range(0, 3).Select(static i => Agg(AggKind.Sum, When(ScalarExpr.NewBinary(BinaryOp.Gt, Col("I"), Lit(LiteralValue.NewInt32(i))), Col("S"))))]);
            Check(0, [.. Enumerable.Range(0, 3).Select(static i => Agg(AggKind.Sum, When(And(Is(Col("I"), LiteralValue.NewInt32(i)), Is(Col("I"), LiteralValue.NewInt32(1))), Col("S"))))]);
            Check(0, [.. Enumerable.Range(0, 3).Select(static i => Agg(AggKind.List, ScalarExpr.NewFunction(ScalarFunction.Filter, ListModule.OfArray([Col("S"), Is(Col("I"), LiteralValue.NewInt32(i))]), LogicalType.Unknown)))]);
            Check(1, [.. Enumerable.Range(0, 3).Select(static i => Agg(AggKind.Count, When(Is(Col("I"), LiteralValue.NewInt32(i)), Col("S")), true))]);
            return 0;
        }, rows);
    }

    /// <summary>A thousand values far apart, and as many close together.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(1L << 30)]
    public void ManyValues_AreFound(long apart)
    {
        Row[] rows = [.. Enumerable.Range(0, 3000).Select(i => Of(i % 7, i % 1100 * apart, (short)(i % 100)))];
        (string, ScalarExpr)[] aggregates = [.. Enumerable.Range(0, 1000).Select(v => ($"v{v}", Agg(AggKind.SumOrNull, When(Is(Col("L"), LiteralValue.NewInt64(v * apart)), Wide(Col("S"))))))];
        List<object?[]> got = WithTable(source => Run(GroupBy(Scan(), [("i", Col("I"))], aggregates, null, true), source, new(Threads: 2)).Rows, rows);
        Assert.Equal(7, got.Count);
        foreach (object?[] row in got)
        {
            ILookup<long, Row> own = rows.Where(r => r.I == (int?)row[0]).ToLookup(static r => r.L!.Value);
            Assert.All(Enumerable.Range(0, 1000), v => Assert.Equal(own[v * apart] is var of && of.Any() ? of.Sum(static r => (long)r.S!.Value) : null, row[v + 1]));
        }
    }

    /// <summary>What fails on a row of a value nobody asked for does not fail the query: neither a value that is computed, nor a total.</summary>
    [Fact]
    public void RowsOfOtherValues_FailNothing()
    {
        const decimal most = 9_999_999_999m;
        ScalarExpr narrow = ScalarExpr.NewCast(Col("L"), LogicalTypes.Int32, true);
        WithTable(source =>
        {
            // The number of 40 bits is of a row of the value 9.
            (string, ScalarExpr) Cast(int v) => ($"v{v}", Agg(AggKind.SumOrNull, When(Is(Col("I"), LiteralValue.NewInt32(v)), narrow)));
            (string, ScalarExpr) Count(int v) => ($"n{v}", Agg(AggKind.Count, When(Is(Col("I"), LiteralValue.NewInt32(v)), Col("L"))));
            // Nor where the 9 is asked for another value, whatever its number is.
            foreach (var (aggregates, expected) in (((string, ScalarExpr)[], long[])[])[([Cast(1), Cast(2)], [3, 4]), ([Cast(1), Cast(2), Count(9)], [3, 4, 40]), ([Cast(1), Count(9), Cast(2)], [3, 40, 4]), ([Count(9), Cast(2), Cast(1)], [40, 4, 3])])
            {
                var (rows, query) = Run(Project(Scan(), aggregates), source, new(Threads: 1));
                Assert.Equal(1, query.Numbered);
                Assert.Equal([expected], rows.Select(static r => r.Select(static v => Convert.ToInt64(v)).ToArray()));
            }
            // Asked for by the 9 it fails, as it does alone.
            Assert.Throws<OverflowException>(() => Run(Project(Scan(), [Cast(1), Cast(2), Cast(9)]), source, new(Threads: 1)));
            Assert.Throws<OverflowException>(() => Run(Project(Scan(), [Cast(9)]), source, new(Threads: 1)));
            // Of numbers in too many runs each is tested.
            (string, ScalarExpr)[] apart = [.. Enumerable.Range(10, 20).Select(v => v % 2 == 0 ? Count(v) : Cast(v)), Cast(1)];
            var (one, tested) = Run(Project(Scan(), apart), source, new(Threads: 1));
            Assert.Equal(1, tested.Numbered);
            Assert.Equal(3L, Convert.ToInt64(one.Single()[^1]));
            // A total beyond 38 digits: of the value 9 no one reads it, asked for it fails.
            ScalarExpr large = ScalarExpr.NewCast(Col("M"), LogicalType.NewArrow(new Apache.Arrow.Types.Decimal128Type(38, 27)), true);
            (string, ScalarExpr)[] Totals(params int[] values) => [.. values.Select(v => ($"v{v}", Agg(AggKind.SumOrNull, When(Is(Col("I"), LiteralValue.NewInt32(v)), large))))];
            Assert.Equal([[1m, 2m]], Run(Project(Scan(), Totals(1, 2)), source, new(Threads: 1)).Rows);
            Assert.Throws<OverflowException>(() => Run(Project(Scan(), Totals(1, 2, 9)), source, new(Threads: 1)));
            return 0;
        }, [Of(1, 3, m: 1), Of(2, 4, m: 2), .. Enumerable.Repeat(Of(9, 1L << 40, m: most), 40)]);
    }

    /// <summary>What groups are chosen by, and the levels of grouping sets, some made of others.</summary>
    [Fact]
    public void Having_AndGroupingSets()
    {
        Row[] rows = [.. Enumerable.Range(0, 2000).Select(static i => Of(i % 4, i % 31, (short)(i % 100), i % 7))];
        ScalarExpr Sum(int v) => Agg(AggKind.SumOrNull, When(Is(Col("I"), LiteralValue.NewInt32(v)), Wide(Col("S"))));
        (string, ScalarExpr)[] aggregates = [("a", Sum(0)), ("b", Sum(1))];
        WithTable(source =>
        {
            LogicalPlan all = GroupBy(Scan(), [("l", Col("L"))], aggregates, null, true);
            ScalarExpr enough = ScalarExpr.NewBinary(BinaryOp.Gt, Sum(3), Lit(LiteralValue.NewInt64(800)));
            List<object?[]> expected = [.. Run(GroupBy(Scan(), [("l", Col("L"))], [.. aggregates, ("c", Sum(3))], null, true), source, new(Threads: 1)).Rows.Where(static r => (long)r[3]! > 800).Select(static r => r[..3])];
            Assert.InRange(expected.Count, 1, 30);
            Assert.Equal(expected, Run(GroupBy(Scan(), [("l", Col("L"))], aggregates, enough, true), source, new(Threads: 1)).Rows);

            foreach (int threads in (int[])[1, 4])
            {
                var (levels, query) = Run(GroupingSets(Scan(), [("l", Col("L")), ("m", Col("M"))], aggregates, [Level(0, 0, 1), Level(1, 0), Level(2)], true), source, new(Threads: threads, RowsApart: 16));
                Assert.Equal(1, query.Numbered);
                Assert.Equal(Run(all, source, new(Threads: 1)).Rows, levels.Where(static r => Equals(r[^1], 1)).Select(static r => (object?[])[r[0], r[2], r[3]]));
                Assert.Equal(Run(Project(Scan(), aggregates), source, new(Threads: 1)).Rows, levels.Where(static r => Equals(r[^1], 2)).Select(static r => (object?[])[r[2], r[3]]));
            }
            return 0;
        }, rows);
    }
}
