using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Builders;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;
using Seseragi.Files.Tests;

namespace Inazuma.Tests;

// Aggregations and sorts: in the random plans, and alone.
public sealed partial class PlanTests
{
    private static ScalarExpr Agg(AggKind kind, ScalarExpr? of, bool distinct = false) =>
        ScalarExpr.NewAggregation(kind, of is null ? FSharpOption<ScalarExpr>.None : FSharpOption<ScalarExpr>.Some(of), distinct);

    private static LogicalPlan GroupBy(LogicalPlan input, (string, ScalarExpr)[] keys, (string, ScalarExpr)[] results, ScalarExpr? having = null, bool inOrder = true) => LogicalPlan.NewGroupBy(input,
        ListModule.OfSeq(keys.Select(static k => ScalarExpr.NewAlias(k.Item2, k.Item1))), ListModule.OfSeq(results.Select(static r => Tuple.Create(r.Item1, r.Item2))),
        having is null ? FSharpOption<ScalarExpr>.None : FSharpOption<ScalarExpr>.Some(having), inOrder);

    private static LogicalPlan Sort(LogicalPlan input, params (ScalarExpr Key, bool Descending, bool NullsLast)[] keys) =>
        LogicalPlan.NewSort(input, ListModule.OfSeq(keys.Select(static k => new SortOrder(k.Key, k.Descending, k.NullsLast))));

    // ---------------------------------------------------------------------------------------------------------------
    // The model

    private static bool IsFloating(LogicalType type) => type.Equals(LogicalTypes.Float32) || type.Equals(LogicalTypes.Float64);

    /// <summary>Without negative zeros: which zero a key or an extreme is given as is open, and a quotient by it would tell.</summary>
    private static ScalarExpr OneZero(ScalarExpr e, LogicalType type) =>
        type.Equals(LogicalTypes.Float32) ? Bin(BinaryOp.Add, e, Lit(LiteralValue.NewFloat32(0))) : type.Equals(LogicalTypes.Float64) ? Bin(BinaryOp.Add, e, Lit(LiteralValue.NewFloat64(0))) : e;

    private sealed class Keys : IEqualityComparer<object?[]>
    {
        public bool Equals(object?[]? x, object?[]? y) => x!.AsSpan().SequenceEqual(y);

        public int GetHashCode(object?[] key) => key.Aggregate(0, HashCode.Combine);
    }

    private static (LogicalPlan, Model) Aggregated(Random random, LogicalPlan plan, Model model, RandomExpressions expressions, int depth)
    {
        LogicalSchema schema = SchemaOf(model);
        (string Name, ScalarExpr Value)[] keys = [.. Enumerable.Range(0, random.Next(4)).Select(i =>
        {
            ScalarExpr key = expressions.Of(model.Columns, random.Next(depth));
            return ($"k{i}", OneZero(key, IrOps.InferType(schema, key)));
        })];
        List<(ScalarExpr Aggregate, Func<List<object?[]>, object?> Value)> aggregates = [.. Enumerable.Range(0, random.Next(1, 7)).Select(_ => RandomAggregate(random, model, expressions, depth))];
        if (random.Next(2) == 0) aggregates.Add(aggregates[0]);
        // An expression over aggregates reads them as columns do.
        List<(string Name, LogicalType Type)> computed = [.. aggregates.Select((a, i) => ($"#{i}", IrOps.InferType(schema, a.Aggregate)))];
        ScalarExpr Over(ScalarExpr e) => ScalarExprOps.substitute(FuncConvert.FromFunc<string, FSharpOption<ScalarExpr>>(name => aggregates[int.Parse(name.AsSpan(1))].Aggregate), e);
        (string Name, ScalarExpr Over, ScalarExpr Value)[] results = [.. aggregates.Select((_, i) => ($"a{i}", (ScalarExpr)Col($"#{i}"))).Append(("x", expressions.Of(computed, depth))).Select(r => (r.Item1, r.Item2, Over(r.Item2)))];
        // A constant alone is no aggregation; beside aggregates it is a value of the group's.
        ScalarExpr? having = keys.Length > 0 && random.Next(3) == 0 ? expressions.Of(LogicalTypes.Boolean, computed, depth) : null;

        List<(object?[] Key, List<object?[]> Rows)> groups = keys.Length == 0 ? [([], model.Rows)]
            : [.. model.Rows.GroupBy(r => (object?[])[.. keys.Select(k => IrEvaluator.Eval(k.Value, model.At(r)))], new Keys()).Select(static g => (g.Key, g.ToList()))];
        List<object?[]> rows = [];
        foreach (var (key, members) in groups)
        {
            object?[] values = [.. aggregates.Select(a => a.Value(members))];
            object? At(string name) => values[int.Parse(name.AsSpan(1))];
            if (having is null || IrEvaluator.Eval(having, At) is true) rows.Add([.. key, .. results.Select(r => IrEvaluator.Eval(r.Over, At))]);
        }
        Model result = new([.. keys.Select(k => (k.Name, IrOps.InferType(schema, k.Value))), .. results.Select(r => (r.Name, IrOps.InferType(schema, r.Value)))], rows)
        {
            InOrder = keys.Length == 0 || model.InOrder && random.Next(2) == 0,
        };
        (string, ScalarExpr)[] projected = [.. results.Select(static r => (r.Name, r.Value))];
        return (keys.Length == 0 ? Project(plan, projected) : GroupBy(plan, [.. keys], projected, having is null ? null : Over(having), result.InOrder), result);
    }

    private static (ScalarExpr, Func<List<object?[]>, object?>) RandomAggregate(Random random, Model model, RandomExpressions expressions, int depth)
    {
        LogicalSchema schema = SchemaOf(model);
        if (random.Next(8) == 0) return (Agg(AggKind.Len, null), static rows => (uint)rows.Count);
        Func<List<object?[]>, List<object>> Values(ScalarExpr e) => rows => [.. rows.Select(r => IrEvaluator.Eval(e, model.At(r))).OfType<object>()];
        switch (random.Next(4))
        {
            case 0:
            {
                ScalarExpr any = expressions.Of(model.Columns, depth);
                var values = Values(any);
                int Distinct(List<object?[]> rows) => values(rows).DistinctBy(static v => (object?[])[v], new Keys()).Count();
                return random.Next(4) switch
                {
                    0 => (ScalarExpr.NewAggregation(AggKind.Count, FSharpOption<ScalarExpr>.Some(any), true), rows => (uint)Distinct(rows)),
                    1 => (ScalarExpr.NewFunction(ScalarFunction.NUnique, ListModule.OfArray([any]), LogicalTypes.UInt32), rows => (uint)(Distinct(rows) + (values(rows).Count < rows.Count ? 1 : 0))),
                    _ => (Agg(AggKind.Count, any), rows => (uint)values(rows).Count),
                };
            }
            case 1:
            {
                // Doubles whose sums are exact, whatever their order.
                ScalarExpr whole = ScalarExpr.NewCast(expressions.Of(LogicalTypes.Int16, model.Columns, depth), LogicalTypes.Float64, false);
                ScalarExpr number = random.Next(2) == 0 ? whole : ScalarExpr.NewConditional(expressions.Of(LogicalTypes.Boolean, model.Columns, depth),
                    Lit(LiteralValue.NewFloat64(random.Next(4) switch { 0 => double.NaN, 1 => double.PositiveInfinity, _ => 0.5 })), whole);
                var values = Values(number);
                bool mean = random.Next(2) == 0;
                return (Agg(mean ? AggKind.Mean : AggKind.SumOrNull, number), rows => values(rows) is { Count: > 0 } v ? v.Sum(static x => (double)x) / (mean ? v.Count : 1) : null);
            }
            case 2:
            {
                LogicalType[] types = [LogicalTypes.Int16, LogicalTypes.Int32, LogicalTypes.Int64, LogicalTypes.UInt32, LogicalTypes.Boolean, .. model.Columns.Select(static c => c.Type).Where(static t => t is LogicalType.Arrow { arrowType: Decimal128Type })];
                LogicalType type = types[random.Next(types.Length)];
                ScalarExpr number = expressions.Of(type, model.Columns, depth);
                var values = Values(number);
                bool orNull = random.Next(2) == 0;
                return (Agg(orNull ? AggKind.SumOrNull : AggKind.Sum, number), rows =>
                {
                    List<object> v = values(rows);
                    if (orNull && v.Count == 0) return null;
                    if (type is LogicalType.Arrow { arrowType: Decimal128Type }) return v.Sum(static x => (decimal)x);
                    long sum = v.Aggregate(0L, static (total, x) => unchecked(total + (x is bool b ? b ? 1 : 0 : Convert.ToInt64(x))));
                    return type.Equals(LogicalTypes.Int32) ? (object)unchecked((int)sum) : type.Equals(LogicalTypes.UInt32) || type.Equals(LogicalTypes.Boolean) ? (object)unchecked((uint)sum) : sum;
                });
            }
            default:
            {
                (string Name, LogicalType Type)[] ordered = [.. model.Columns.Where(static c => !c.Type.Equals(LogicalTypes.Boolean) && !c.Type.Equals(LogicalTypes.String))];
                LogicalType type = ordered.Length == 0 ? LogicalTypes.Int32 : ordered[random.Next(ordered.Length)].Type;
                ScalarExpr value = expressions.Of(type, model.Columns, depth);
                if (IrOps.InferType(schema, value) is LogicalType.Arrow { arrowType: NullType }) value = ScalarExpr.NewCast(value, type, false);
                var values = Values(OneZero(value, type));
                int kind = random.Next(4);
                bool least = kind % 2 == 0, nanLargest = kind >= 2;
                return (Agg(kind switch { 0 => AggKind.Min, 1 => AggKind.Max, 2 => AggKind.MinNanLargest, _ => AggKind.MaxNanLargest }, OneZero(value, type)), rows =>
                {
                    List<object> v = values(rows);
                    if (v.Count == 0) return null;
                    v.Sort((a, b) => Order(a, b, nanLargest));
                    return least ? v[0] : v[^1];
                });
            }
        }
    }

    private static int Order(object a, object b, bool nanLargest = true)
    {
        bool x = IrEvaluator.IsNaN(a), y = IrEvaluator.IsNaN(b);
        if (x || y) return x == y ? 0 : x == nanLargest ? 1 : -1;
        return (a, b) switch
        {
            (string s, string t) => Encoding.UTF8.GetBytes(s).AsSpan().SequenceCompareTo(Encoding.UTF8.GetBytes(t)),
            (double d, double e) => d < e ? -1 : d > e ? 1 : 0,
            (float d, float e) => d < e ? -1 : d > e ? 1 : 0,
            _ => ((IComparable)a).CompareTo(b),
        };
    }

    private static (LogicalPlan, Model) Sorted(Random random, LogicalPlan plan, Model model, RandomExpressions expressions, int depth)
    {
        (ScalarExpr Key, bool Descending, bool NullsLast)[] keys = [.. Enumerable.Range(0, random.Next(1, 4)).Select(_ => (expressions.Of(model.Columns, random.Next(depth)), random.Next(2) == 0, random.Next(2) == 0))];
        var rows = model.Rows.Select(r => (Row: r, Key: (object?[])[.. keys.Select(k => IrEvaluator.Eval(k.Key, model.At(r)))]));
        return (Sort(plan, keys), model with { Rows = [.. rows.Order(Comparer<(object?[] Row, object?[] Key)>.Create((x, y) =>
        {
            for (int k = 0; k < keys.Length; k++)
            {
                object? a = x.Key[k], b = y.Key[k];
                int sign = a is null || b is null ? a is null && b is null ? 0 : a is null != keys[k].NullsLast ? -1 : 1 : keys[k].Descending ? -Order(a, b) : Order(a, b);
                if (sign != 0) return sign;
            }
            return 0;
        })).Select(static r => r.Row)] });
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Alone

    private static readonly LogicalType Wide = Decimal(38, 0);

    /// <summary>One decimal column of 38 digits, and the row's group.</summary>
    private static List<object?[]> OverDecimals((int Group, Int128? Value)[] rows, Func<LogicalPlan, LogicalPlan> plan, int block = 64, int threads = 1)
    {
        Schema schema = new([new Field("g", Int32Type.Default, false), new Field("v", new Decimal128Type(38, 0), true)], null);
        using NativeStructBuilder builder = (NativeStructBuilder)NativeColumnBuilder.Create(new StructType(schema.FieldsList));
        foreach (var (group, value) in rows)
        {
            ((NativeFixedWidthBuilder<int>)builder.Children[0]).Append(group);
            if (value is { } v) ((NativeFixedWidthBuilder<Int128>)builder.Children[1]).Append(v);
            else builder.Children[1].AppendNull();
        }
        builder.EndStructs(rows.Length);
        using RecordBatch batch = builder.ExportBatch(schema);
        MemoryBatchSource source = new("decimals", schema, [batch]);
        return Tables.Run(plan(Scan(source.Schema)), source, new(BlockRows: block, Threads: threads, MorselRows: block, RowsApart: threads - 2));
    }

    /// <summary>A total counts, not the sums on the way to it: 10^38 - 1 a hundred times over, and back.</summary>
    [Fact]
    public void ASumOfDecimals_MayLeave128BitsOnTheWay()
    {
        Int128 most = Int128.Parse("99999999999999999999999999999999999999");
        (int, Int128?)[] rows = [(2, null), .. Enumerable.Repeat((1, (Int128?)most), 100), .. Enumerable.Repeat((1, (Int128?)-most), 100), (1, 7), (2, 5), (3, null)];
        ScalarExpr sum = Agg(AggKind.SumOrNull, Col("v"));
        Assert.Equal([[12m]], OverDecimals(rows, scan => Project(scan, ("s", sum))));
        Assert.Equal([[2, 5m], [1, 7m], [3, null]], OverDecimals(rows, scan => GroupBy(scan, [("g", Col("g"))], [("s", sum)])));
        foreach (int sign in (int[])[1, -1])
        {
            // One more than there is room for: by one unit; by so much that 128 bits wrap to a number that would fit.
            foreach (int times in (int[])[1, 6, 340])
            {
                (int, Int128?)[] over = [(1, sign), .. Enumerable.Repeat((1, (Int128?)(sign * most)), times)];
                string message = "A total has more than the 38 digits a decimal holds: Sum(col(\"v\"))";
                ScalarExpr total = Agg(AggKind.Sum, Col("v"));
                Assert.Equal(message, Assert.Throws<OverflowException>(() => OverDecimals(over, scan => Project(scan, ("s", total)))).Message);
                Assert.Equal(message, Assert.Throws<OverflowException>(() => OverDecimals(over, scan => GroupBy(scan, [("g", Col("g"))], [("s", total)]))).Message);
            }
        }
    }

    /// <summary>How many rows a block has never tells in a total.</summary>
    [Fact]
    public void ATotalBeyond38Digits_FailsInBlocksOfAnySize()
    {
        (int, Int128?)[] rows = [.. Enumerable.Repeat((1, (Int128?)((Int128.One << 109) - 1)), 1 << 19)];
        foreach (int block in (int[])[8192, 1 << 19])
            Assert.Throws<OverflowException>(() => OverDecimals(rows, static scan => Project(scan, ("s", Agg(AggKind.Sum, Col("v")))), block));
    }

    [Fact]
    public void ACheckedSum_FailsBeyondItsType()
    {
        ScalarExpr yes = Lit(LiteralValue.NewBool(true));
        ScalarExpr Checked(LogicalType wide, string column, LogicalType type) =>
            ScalarExpr.NewFunction(ScalarFunction.CheckedNarrow, ListModule.OfArray([Agg(AggKind.Sum, ScalarExpr.NewCast(ScalarExpr.NewCast(Col(column), LogicalTypes.Int64, true), wide, true)), yes]), type);
        (string, ScalarExpr)[] sums = [("i", Checked(LogicalTypes.Int64, "I", LogicalTypes.Int32)), ("l", Checked(Wide, "L", LogicalTypes.Int64))];
        static Row Of(int? i, long? l) => new(i, l, null, null, null, null, null, null, null, null, null, null);
        List<object?[]> Run(params Row[] rows) => WithRows(new Random(7), rows, source => Tables.Run(Project(Scan(), sums), source));
        Assert.Equal([int.MaxValue, long.MaxValue], Run(Of(int.MaxValue, long.MaxValue), Of(1, 1), Of(-1, -1), Of(null, null)).Single());
        Assert.Equal([0, 0L], Run().Single());
        Assert.Equal(new OverflowException().Message, Assert.Throws<OverflowException>(() => Run(Of(int.MaxValue, 0), Of(1, 0))).Message);
        Assert.Equal(new OverflowException().Message, Assert.Throws<OverflowException>(() => Run(Of(0, long.MinValue), Of(0, -1))).Message);
    }

    [Fact]
    public void OnlyWhatIsRead_IsComputed_AndEqualAggregatesOnce()
    {
        ScalarExpr sum = Agg(AggKind.Sum, Col("L")), again = Bin(BinaryOp.Add, Agg(AggKind.Sum, Col("L")), Lit(LiteralValue.NewInt64(1)));
        LogicalPlan grouped = GroupBy(Scan(), [("k", Col("I")), ("unread key", Col("S"))], [("s", sum), ("t", again), ("unread", Agg(AggKind.Max, Bin(BinaryOp.Multiply, Col("D"), Col("D"))))]);
        LogicalPlan plan = Sort(Project(grouped, ("s", Col("s")), ("t", Col("t")), ("k", Col("k"))), (Col("t"), false, false));
        var (stages, _) = Kaminari.Inazuma.Binding.PlanBinder.Bind(Project(plan, ("s", Col("s"))), [SourceBinding.NewTable(NoRows)]);
        Assert.Equal(3, stages.Length);
        Assert.Equal(["I", "L", "S"], stages[0].Pipelines.Single().Columns.Select(static c => c.Name).Order());
        Assert.Empty(stages[0].Pipelines.Single().Steps);
        Assert.Equal(2, ((AggregateSink)stages[0].Sink!).Aggregates.Length);
        Assert.Single(stages[1].Pipelines.Single().Columns); // the sum
        Assert.Equal(2, stages[1].Sink!.Inputs.Length); // it, and the key
        Assert.Single(stages[2].Pipelines.Single().Output);
    }

    [Fact]
    public void NoRows_GiveOneRowWithoutKeys_AndNoneWithThem()
    {
        (string, ScalarExpr)[] all = [("n", Agg(AggKind.Len, null)), ("c", Agg(AggKind.Count, Col("T"))), ("s", Agg(AggKind.Sum, Col("M"))), ("z", Agg(AggKind.SumOrNull, Col("I"))),
            ("m", Agg(AggKind.Mean, Col("D"))), ("x", Agg(AggKind.Max, Col("Day"))), ("one", Int(1))];
        foreach (LogicalPlan none in (LogicalPlan[])[Scan(), LogicalPlan.NewEmpty(Tables.Schema), LogicalPlan.NewLimit(Scan(), 0, 0)])
        {
            Assert.Equal([0u, 0u, 0m, null, null, null, 1], Tables.Run(Project(none, all), NoRows).Single());
            Assert.Empty(Tables.Run(GroupBy(none, [("k", Int(1))], all), NoRows));
            Assert.Empty(Tables.Run(Sort(none, (Col("I"), false, false)), NoRows));
        }
        // A literal is a value of every row.
        Row[] rows = [.. Enumerable.Range(0, 200).Select(static i => new Row(i, null, null, null, null, null, null, null, null, null, null, null))];
        List<object?[]> four = WithRows(new Random(8), rows, source => Tables.Run(GroupBy(Scan(), [("k", Int(1))], [("s", Agg(AggKind.Sum, Int(4))), ("n", Agg(AggKind.Count, Lit(LiteralValue.NewNull(LogicalTypes.Int32))))]), source));
        Assert.Equal([1, 800, 0u], four.Single());
    }

    [Fact]
    public void WhatIsNotAggregated_IsNamed()
    {
        string[] Parts(LogicalPlan plan) => [.. Assert.Throws<UnsupportedPlanException>(() => CompiledQuery.Create(plan, [SourceBinding.NewTable(NoRows)])).Parts];
        Assert.Equal(["Project: column 'I' beside aggregates: (Sum(col(\"I\")) + col(\"I\"))"], Parts(Project(Scan(), ("x", Bin(BinaryOp.Add, Agg(AggKind.Sum, Col("I")), Col("I"))))));
        string[] parts = Parts(GroupBy(Scan(), [("k", Col("I"))], [("first", Agg(AggKind.First, Col("L"))), ("text", Agg(AggKind.Min, Col("T"))), ("distinct", Agg(AggKind.Sum, Col("L"), true)), ("fine", Agg(AggKind.Sum, Col("L")))]));
        Assert.Equal(3, parts.Length);
        Assert.StartsWith("GroupBy: First(col(\"L\"))", parts[0]);
        Assert.StartsWith("GroupBy: Min(col(\"T\"))", parts[1]);
        Assert.StartsWith("GroupBy: ", parts[2]);
        // What is above a grouping is looked at too.
        Assert.Contains(Parts(Project(GroupBy(Scan(), [("k", Col("T"))], [("m", Agg(AggKind.Median, Col("D")))]), ("u", ScalarExpr.NewFunction(ScalarFunction.ToUpper, ListModule.OfArray([Col("k")]), LogicalTypes.String)))), static p => p.Contains("to_upper"));
    }
}
