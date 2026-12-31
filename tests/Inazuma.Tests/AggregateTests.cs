using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Expressions;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;
using Seseragi.Files.Tests;

using static Inazuma.Tests.WindowTests;
using static Inazuma.Tests.PlanTests;

namespace Inazuma.Tests;

// Aggregations and sorts: in the random plans, and alone.
public sealed class AggregateTests
{
    internal static ScalarExpr Agg(AggKind kind, ScalarExpr? of, bool distinct = false) =>
        ScalarExpr.NewAggregation(kind, of is null ? FSharpOption<ScalarExpr>.None : FSharpOption<ScalarExpr>.Some(of), distinct);

    internal static LogicalPlan GroupBy(LogicalPlan input, (string, ScalarExpr)[] keys, (string, ScalarExpr)[] results, ScalarExpr? having = null, bool inOrder = true) => LogicalPlan.NewGroupBy(input,
        ListModule.OfSeq(keys.Select(static k => ScalarExpr.NewAlias(k.Item2, k.Item1))), ListModule.OfSeq(results.Select(static r => Tuple.Create(r.Item1, r.Item2))),
        having is null ? FSharpOption<ScalarExpr>.None : FSharpOption<ScalarExpr>.Some(having), inOrder);

    internal static LogicalPlan Sort(LogicalPlan input, params (ScalarExpr Key, bool Descending, bool NullsLast)[] keys) =>
        LogicalPlan.NewSort(input, ListModule.OfSeq(keys.Select(static k => new SortOrder(k.Key, k.Descending, k.NullsLast))));

    // ---------------------------------------------------------------------------------------------------------------
    // The model

    internal static bool IsFloating(LogicalType type) => type.Equals(LogicalTypes.Float32) || type.Equals(LogicalTypes.Float64);

    /// <summary>Without negative zeros: which zero a key or an extreme is given as is open, and a quotient by it would tell.</summary>
    internal static ScalarExpr OneZero(ScalarExpr e, LogicalType type) =>
        type.Equals(LogicalTypes.Float32) ? Bin(BinaryOp.Add, e, Lit(LiteralValue.NewFloat32(0))) : type.Equals(LogicalTypes.Float64) ? Bin(BinaryOp.Add, e, Lit(LiteralValue.NewFloat64(0))) : e;

    internal sealed class Keys : IEqualityComparer<object?[]>
    {
        public bool Equals(object?[]? x, object?[]? y) => x!.AsSpan().SequenceEqual(y);

        public int GetHashCode(object?[] key) => key.Aggregate(0, HashCode.Combine);
    }

    internal static LogicalPlan GroupingSets(LogicalPlan input, (string, ScalarExpr)[] keys, (string, ScalarExpr)[] results, (int[] Keys, (string, ScalarExpr)[] Values)[] levels, bool inOrder = true) =>
        LogicalPlan.NewGroupingSets(input, new(
            ListModule.OfSeq(keys.Select(static k => Tuple.Create(k.Item1, k.Item2))), ListModule.OfSeq(results.Select(static r => Tuple.Create(r.Item1, r.Item2))),
            ListModule.OfSeq(levels.Select(static l => Tuple.Create(ListModule.OfArray(l.Keys), new FSharpMap<string, ScalarExpr>(l.Values.Select(static v => Tuple.Create(v.Item1, v.Item2)))))),
            ListModule.OfSeq([.. keys.Select(static k => k.Item1), .. results.Select(static r => r.Item1), .. levels.SelectMany(static l => l.Values.Select(static v => v.Item1)).Distinct()]),
            inOrder, FSharpOption<FSharpList<Tuple<string, ScalarExpr>>>.None));

    /// <summary>Groups by several sets of keys, each a block of rows. (Compared as a bag where the groups come in any order; that the levels stay in theirs has a test of its own.)</summary>
    internal static (LogicalPlan, Model) Leveled(Random random, LogicalPlan plan, Model model, RandomExpressions expressions, int depth)
    {
        LogicalSchema schema = SchemaOf(model);
        (string Name, ScalarExpr Value)[] keys = [.. Enumerable.Range(0, random.Next(1, 5)).Select(i =>
        {
            ScalarExpr key = expressions.Of(model.Columns, random.Next(depth));
            return ($"k{i}", OneZero(key, IrOps.InferType(schema, key)));
        })];
        List<(ScalarExpr Aggregate, Func<List<object?[]>, object?> Value)> aggregates = [.. Enumerable.Range(0, random.Next(0, 6)).Select(_ => RandomAggregate(random, model, expressions, depth))];
        int[][] sets = random.Next(3) == 0 ? [.. Enumerable.Range(0, keys.Length + 1).Select(n => (int[])[.. Enumerable.Range(0, keys.Length - n)])]
            : [.. Enumerable.Range(0, random.Next(1, 5)).Select(_ => (int[])[.. Enumerable.Range(0, keys.Length).Where(_ => random.Next(2) == 0).OrderBy(_ => random.Next())])];
        List<(object?[] Key, object?[] Row)> keyed = [.. model.Rows.Select(r => ((object?[])[.. keys.Select(k => IrEvaluator.Eval(k.Value, model.At(r)))], r))];
        List<(object?[] Key, List<object?[]> Rows)>[] groups = [.. sets.Select(set => set.Length == 0 ? [(new object?[keys.Length], model.Rows)]
            : keyed.GroupBy(r => (object?[])[.. r.Key.Select((k, i) => set.Contains(i) ? k : null)], static r => r.Row, new Keys()).Select(static g => (g.Key, g.ToList())).ToList())];
        bool inOrder = model.InOrder && random.Next(2) == 0;
        Model result = new([.. keys.Select(k => (k.Name, IrOps.InferType(schema, k.Value))), .. aggregates.Select((a, i) => ($"a{i}", IrOps.InferType(schema, a.Aggregate))), ("level", LogicalTypes.Int32), ("text", LogicalTypes.String)],
            [.. groups.SelectMany((level, l) => level.Select(g => (object?[])[.. g.Key, .. aggregates.Select(a => a.Value(g.Rows)), l, l % 3 == 1 ? null : $"the text of level {l}"]))]) { InOrder = inOrder };
        return (GroupingSets(plan, keys, [.. aggregates.Select(static (a, i) => ($"a{i}", a.Aggregate))],
            [.. sets.Select((set, l) => (set, ((string, ScalarExpr)[])[("level", Int(l)), ("text", Lit(l % 3 == 1 ? LiteralValue.NewNull(LogicalTypes.String) : LiteralValue.NewString($"the text of level {l}")))]))], inOrder), result);
    }

    /// <param name="by">The keys, where they are not to be drawn.</param>
    internal static (LogicalPlan, Model) Aggregated(Random random, LogicalPlan plan, Model model, RandomExpressions expressions, int depth, (string Name, ScalarExpr Value)[]? by = null)
    {
        LogicalSchema schema = SchemaOf(model);
        (string Name, ScalarExpr Value)[] keys = by ?? [.. Enumerable.Range(0, random.Next(4)).Select(i =>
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

    internal static (ScalarExpr, Func<List<object?[]>, object?>) RandomAggregate(Random random, Model model, RandomExpressions expressions, int depth)
    {
        LogicalSchema schema = SchemaOf(model);
        if (random.Next(8) == 0) return (Agg(AggKind.Len, null), static rows => (uint)rows.Count);
        Func<List<object?[]>, List<object>> Values(ScalarExpr e) => rows => [.. rows.Select(r => IrEvaluator.Eval(e, model.At(r))).OfType<object>()];
        switch (random.Next(6))
        {
            case 5: return Quantile(random, model, expressions, depth);
            // The first and the last of rows whose order is known.
            case 4 when model.InOrder:
            {
                ScalarExpr any = expressions.Of(model.Columns, depth);
                bool last = random.Next(2) == 0, nonNull = random.Next(2) == 0;
                return (Agg(last ? nonNull ? AggKind.LastNonNull : AggKind.Last : nonNull ? AggKind.FirstNonNull : AggKind.First, any), rows =>
                {
                    IEnumerable<object?> values = rows.Select(r => IrEvaluator.Eval(any, model.At(r))).Where(v => !nonNull || v is not null);
                    return last ? values.LastOrDefault() : values.FirstOrDefault();
                });
            }
            case 0:
            {
                ScalarExpr any = expressions.Of(model.Columns, depth);
                var values = Values(any);
                // Null is one of the values.
                int Distinct(List<object?[]> rows) => values(rows).DistinctBy(static v => (object?[])[v], new Keys()).Count() + (values(rows).Count < rows.Count ? 1 : 0);
                return random.Next(4) switch
                {
                    0 => (ScalarExpr.NewAggregation(AggKind.Count, FSharpOption<ScalarExpr>.Some(any), true), rows => (uint)Distinct(rows)),
                    1 => (ScalarExpr.NewFunction(ScalarFunction.NUnique, ListModule.OfArray([any]), LogicalTypes.UInt32), rows => (uint)Distinct(rows)),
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
                if (random.Next(3) == 0) return Spread(random, number, values);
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
                // Booleans too: false is below true.
                LogicalType type = model.Columns[random.Next(model.Columns.Count)].Type;
                ScalarExpr value = expressions.Of(type, model.Columns, depth);
                if (IrOps.InferType(schema, value) is LogicalType.Arrow { arrowType: NullType }) value = ScalarExpr.NewCast(value, type, false);
                var values = Values(OneZero(value, type));
                int kind = random.Next(6);
                // The most frequent value: of several as frequent the least, or the greatest.
                if (kind >= 4)
                    return (Agg(AggKind.NewMode(kind == 5), OneZero(value, type)), rows =>
                    {
                        List<object> v = values(rows);
                        if (v.Count == 0) return null;
                        v.Sort((a, b) => kind == 5 ? Order(b, a) : Order(a, b));
                        var (most, best) = (0, 0);
                        for (int start = 0, end; start < v.Count; start = end)
                        {
                            for (end = start + 1; end < v.Count && Order(v[start], v[end]) == 0; end++) { }
                            if (end - start > most) (most, best) = (end - start, start);
                        }
                        return v[best];
                    });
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

    /// <summary>
    /// A median or a quantile: the values in order (NaN the largest), and the one at a place among them, or between two. Over values
    /// without a negative zero: which of two equal values is picked is not told otherwise.
    /// </summary>
    internal static (ScalarExpr, Func<List<object?[]>, object?>) Quantile(Random random, Model model, RandomExpressions expressions, int depth)
    {
        int hundredths = random.Next(6) switch { 0 => 0, 1 => 100, 2 => 50, 3 => 7, _ => random.Next(101) };
        double fraction = hundredths / 100.0;
        int kind = random.Next(3);
        if (kind == 2)
        {
            // One of the values, as it is: the first whose share of them reaches the fraction.
            LogicalType[] types = [LogicalTypes.Int16, LogicalTypes.Int32, LogicalTypes.Int64, LogicalTypes.UInt32, LogicalTypes.Float64, .. model.Columns.Select(static c => c.Type).Where(static t => t is LogicalType.Arrow { arrowType: Decimal128Type })];
            LogicalType type = types[random.Next(types.Length)];
            ScalarExpr one = OneZero(expressions.Of(type, model.Columns, depth), type);
            return (Agg(AggKind.NewQuantile(fraction, QuantileMethod.Equiprobable), one), rows =>
            {
                List<object> v = [.. rows.Select(r => IrEvaluator.Eval(one, model.At(r))).OfType<object>()];
                if (v.Count == 0) return null;
                v.Sort(static (a, b) => Order(a, b));
                return v[Math.Max(0, (hundredths * v.Count + 99) / 100 - 1)];
            });
        }
        // Between two of them: of doubles; the median of any numbers.
        ScalarExpr whole = expressions.Of(random.Next(3) switch { 0 => LogicalTypes.Int16, 1 => LogicalTypes.Int32, _ => LogicalTypes.Int64 }, model.Columns, depth);
        ScalarExpr real = ScalarExpr.NewCast(whole, LogicalTypes.Float64, false);
        ScalarExpr number = kind == 0 && random.Next(2) == 0 ? whole : random.Next(2) == 0 ? real : ScalarExpr.NewConditional(expressions.Of(LogicalTypes.Boolean, model.Columns, depth),
            Lit(LiteralValue.NewFloat64(random.Next(4) switch { 0 => double.NaN, 1 => double.PositiveInfinity, 2 => double.NegativeInfinity, _ => 0.5 })), real);
        if (kind == 0) fraction = 0.5;
        return (Agg(kind == 0 ? AggKind.Median : AggKind.NewQuantile(fraction, QuantileMethod.Linear), number), rows =>
        {
            List<double> v = [.. rows.Select(r => IrEvaluator.Eval(number, model.At(r))).OfType<object>().Select(Convert.ToDouble)];
            if (v.Count == 0) return null;
            v.Sort(static (a, b) => Order(a, b));
            double place = fraction * (v.Count - 1);
            int low = (int)Math.Floor(place);
            if (place == low || v[low] == v[low + 1]) return v[low];
            return v[low] * (1 - (place - low)) + v[low + 1] * (place - low);
        });
    }

    /// <summary>A variance or its root, rounded: its last bits depend on how the rows were split. (Multiplied before, so that no value lies between two.)</summary>
    internal static (ScalarExpr, Func<List<object?[]>, object?>) Spread(Random random, ScalarExpr number, Func<List<object?[]>, List<object>> values)
    {
        bool root = random.Next(2) == 0;
        byte ddof = (byte)random.Next(3);
        int places = root ? 5 : 0;
        const double Off = 0.7310585786300049;
        ScalarExpr spread = Agg(root ? AggKind.NewStd(ddof) : AggKind.NewVar(ddof), number);
        return (Fn(ScalarFunction.NewRound(RoundMode.HalfToEven), Bin(BinaryOp.Multiply, spread, Lit(LiteralValue.NewFloat64(Off))), Int(places)), rows =>
        {
            double[] all = [.. values(rows).Cast<double>()];
            if (all.Length <= ddof) return null;
            if (all.Any(static v => !double.IsFinite(v))) return double.NaN;
            // Halves of integers of 16 bits: the sums are exact.
            decimal sum = (decimal)all.Sum(), squares = (decimal)all.Sum(static v => v * v);
            // (A decimal of 0 may be one below 0 as a double, which none of them is.)
            double variance = 0.0 + (double)((all.Length * squares - sum * sum) / ((decimal)all.Length * (all.Length - ddof)));
            return Math.Round((root ? Math.Sqrt(variance) : variance) * Off, places);
        });
    }

    internal static int Order(object a, object b, bool nanLargest = true)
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

    internal static (LogicalPlan, Model) Sorted(Random random, LogicalPlan plan, Model model, RandomExpressions expressions, int depth)
    {
        (ScalarExpr Key, bool Descending, bool NullsLast)[] keys = [.. Enumerable.Range(0, random.Next(1, 4)).Select(_ => (expressions.Of(model.Columns, random.Next(depth)), random.Next(2) == 0, random.Next(2) == 0))];
        return SortedBy(plan, model, keys);
    }

    /// <summary>The plan sorted by <paramref name="keys"/>, and the model's rows so (rows that tie as they came).</summary>
    internal static (LogicalPlan, Model) SortedBy(LogicalPlan plan, Model model, (ScalarExpr Key, bool Descending, bool NullsLast)[] keys)
    {
        var rows = model.Rows.Select(r => (Row: r, Key: (object?[])[.. keys.Select(k => IrEvaluator.Eval(k.Key, model.At(r)))]));
        return (Sort(plan, keys), model with { Rows = [.. rows.Order(Comparer<(object?[] Row, object?[] Key)>.Create((x, y) => Order(x.Key, y.Key, keys))).Select(static r => r.Row)] });
    }

    /// <summary>How two rows' key values are ordered by a sort.</summary>
    internal static int Order(object?[] x, object?[] y, (ScalarExpr Key, bool Descending, bool NullsLast)[] keys)
    {
        for (int k = 0; k < keys.Length; k++)
        {
            object? a = x[k], b = y[k];
            int sign = a is null || b is null ? a is null && b is null ? 0 : a is null != keys[k].NullsLast ? -1 : 1 : keys[k].Descending ? -Order(a, b) : Order(a, b);
            if (sign != 0) return sign;
        }
        return 0;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Alone

    internal static readonly LogicalType Wide = Decimal(38, 0);

    /// <summary>One decimal column of 38 digits, and the row's group.</summary>
    internal static List<object?[]> OverDecimals((int Group, Int128? Value)[] rows, Func<LogicalPlan, LogicalPlan> plan, int block = 64, int threads = 1)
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

    /// <summary>The distinct values of a group that most rows are of are counted by several threads, each some of the values: in memory (put together once, or on the way too), and of rows in a file, all at once or written once more by the values.</summary>
    [Theory]
    [InlineData(1 << 21, 0)]
    [InlineData(10_000, 0)]
    [InlineData(1 << 21, 1_000_000)]
    [InlineData(1 << 21, 100_000)]
    public void TheDistinctValuesOfALargeGroup_AreShared(int mostApart, int spillFrom) => WithRows(new Random(8), [.. Enumerable.Range(0, 120_000).Select(static i => new Row(i % 5 == 0 ? i % 1000 : 7, i % 9 == 0 ? null : i % 50_000, null, (uint)(i % 30_000), null, null, null, null, null, null, null, null))], source =>
    {
        LogicalPlan plan = GroupBy(Scan(), [("k", Col("I"))], [("a", Agg(AggKind.Count, Col("L"), true)), ("b", Agg(AggKind.Count, Col("U"), true)), ("s", Agg(AggKind.Sum, Col("L"))), ("f", Agg(AggKind.First, Col("U")))], inOrder: true);
        EngineOptions options = new(Threads: 4, MorselRows: 4096, RowsApart: 1000, MostApart: mostApart) { SpillFrom = spillFrom };
        List<object?[]> rows = Tables.Run(plan, source, options);
        Assert.Equal(Tables.Run(plan, source, new(Threads: 1)), rows);
        Assert.Equal(201, rows.Count);
        Assert.Equal(24_000u, rows.Single(static r => r[0] is 7)[2]);
        if (spillFrom > 0) return 0;
        // The same beside each row.
        List<object?[]> beside = Tables.Run(Project(Scan(), ("k", Col("I")), ("b", WindowTests.Over(Agg(AggKind.Count, Col("U"), true), [Col("I")])), ("s", WindowTests.Over(Agg(AggKind.Sum, Col("L")), [Col("I")]))), source, options);
        Dictionary<object, object?[]> groups = rows.ToDictionary(static r => r[0]!);
        Assert.All(beside, r => Assert.Equal((groups[r[0]!][2], groups[r[0]!][3]), (r[1], r[2])));
        return 0;
    });

    /// <summary>More groups than a thread keeps in one table, with the options as they are: few rows each, many, first the one and then the other.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(8)]
    public void ManyGroups_AreThoseOfADictionary(int threads)
    {
        Random random = new(17);
        const int count = 400_000;
        Row[] rows = [.. Enumerable.Range(0, count).Select(i =>
        {
            int key = i < count / 2 ? random.Next(300_000) : random.Next(60_000);
            return new Row(random.Next(50) == 0 ? null : key, key % 7, null, null, null, key % 3, random.Next(9) == 0 ? null : $"key {key} of the strings", random.Next(4) == 0 ? null : $"{random.Next(1000):D3}{(random.Next(2) == 0 ? "" : " and some more")}", null, null, null, random.Next(3) == 0 ? null : random.Next(5));
        })];
        List<RecordBatch> batches = Tables.Batches(random, rows);
        try
        {
            MemoryBatchSource source = new("rows", batches[0].Schema, batches);
            foreach (bool text in (bool[])[false, true])
            {
                foreach (bool inOrder in (bool[])[false, true])
                {
                    LogicalPlan plan = GroupBy(Scan(), [("k", Col(text ? "T" : "I"))], [("n", Agg(AggKind.Len, null)), ("s", Agg(AggKind.SumOrNull, Col("M"))), ("m", Agg(AggKind.Max, Col("L"))), ("a", Agg(AggKind.Mean, Col("D"))), ("d", Agg(AggKind.Count, Col("M"), true)), ("c", Agg(AggKind.Count, Col("I"))),
                        ("first", Agg(AggKind.First, Col("M"))), ("last", Agg(AggKind.Last, Col("T"))), ("some", Agg(AggKind.LastNonNull, Col("T"))), ("least", Agg(AggKind.Min, Col("V"))), ("most", Agg(AggKind.MaxNanLargest, Col("V")))], null, inOrder);
                    var expected = rows.GroupBy(r => text ? (object?)r.T : r.I).Select(static g => (Key: g.Key, Values: (object?[])[g.Key, (uint)g.Count(), g.Any(static r => r.M is not null) ? g.Sum(static r => r.M) : null, g.Max(static r => r.L), g.Average(static r => r.D), (uint)g.Select(static r => r.M).Distinct().Count(), (uint)g.Count(static r => r.I is not null),
                        g.First().M, g.Last().T, g.LastOrDefault(static r => r.T is not null)?.T, g.Min(static r => r.V), g.Max(static r => r.V)])).ToList();
                    List<object?[]> actual = Tables.Run(plan, source, new(Threads: threads));
                    Assert.Equal(expected.Count, actual.Count);
                    Dictionary<object, object?[]> byKey = actual.ToDictionary(static r => r[0] ?? "", static r => r);
                    for (int g = 0; g < expected.Count; g++)
                    {
                        object?[] group = inOrder ? actual[g] : byKey[expected[g].Key ?? ""];
                        if (!expected[g].Values.SequenceEqual(group)) Assert.Fail($"group {g}: {string.Join(", ", group)}, not {string.Join(", ", expected[g].Values)}");
                    }
                }
            }
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }

    /// <summary>A few rows of which a join makes millions are grouped as they come, not kept.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void WhatAJoinMakesOfARow_IsNotKept(int threads)
    {
        // 3,000 rows of one key, and as many keys of a row each, beside 6,000 rows of keys of their own and then 3,000 of that key.
        Row[] rows = [.. Enumerable.Range(0, 6000).Select(static i => new Row(i, i < 3000 ? 0 : i, null, null, null, null, null, null, null, null, null, null)), .. Enumerable.Range(0, 3000).Select(static i => new Row(-1, 0, null, null, null, null, null, null, null, null, null, null))];
        WithRows(new Random(19), rows, source =>
        {
            LogicalPlan plan = GroupBy(Join(Project(Scan(), ("I", Col("I")), ("L", Col("L"))), Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.GtEq, Col("I"), Int(0))), ("k", Col("L")), ("v", Col("I"))), Col("L"), Col("k"), JoinKind.Inner), [("g", Col("I"))], [("n", Agg(AggKind.Len, null))], null, false);
            List<object?[]> result = Tables.Run(plan, source, new(Threads: threads, RowsApart: 500, Build: JoinSide.Right));
            Assert.Equal(6001, result.Count);
            Assert.Equal(9_000_000u, result.Single(static r => (int)r[0]! == -1)[1]);
            return 0;
        });
    }

    /// <summary>Every type a block holds, the first and the last value of rows with a null in front of or behind some of them.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(5)]
    public void FirstAndLast_OfEveryTypeHeld(int threads)
    {
        IArrowType[] types =
        [
            NullType.Default, BooleanType.Default, Int8Type.Default, UInt16Type.Default, Int32Type.Default, UInt64Type.Default, HalfFloatType.Default, FloatType.Default, DoubleType.Default, Date32Type.Default,
            Date64Type.Default, new Time32Type(TimeUnit.Second), new TimestampType(TimeUnit.Millisecond, "UTC"), DurationType.Microsecond, new Decimal128Type(20, 3), StringType.Default, BinaryType.Default,
            StringViewType.Default, BinaryViewType.Default, new FixedSizeBinaryType(5), new FixedSizeBinaryType(16),
        ];
        Schema schema = new([new Field("n", Int32Type.Default, false), .. types.Select(static (t, i) => new Field($"c{i}", t, true))], null);
        using NativeStructBuilder rows = (NativeStructBuilder)NativeColumnBuilder.Create(new StructType(schema.FieldsList));
        const int count = 900;
        for (int i = 0; i < count; i++)
        {
            ((NativeFixedWidthBuilder<int>)rows.Children[0]).Append(i % 3);
            // Group 0 has a null first and a value last, group 1 the other way round, group 2 only nulls.
            bool isNull = (i % 3) switch { 0 => i < 450, 1 => i >= 450, _ => true };
            foreach (NativeColumnBuilder column in rows.Children.AsSpan(1))
            {
                if (isNull) column.AppendNull();
                else column.AppendDefault();
            }
        }
        rows.EndStructs(count);
        using RecordBatch batch = rows.ExportBatch(schema);
        MemoryBatchSource source = new("types", schema, [batch]);
        AggKind[] kinds = [AggKind.First, AggKind.Last, AggKind.FirstNonNull, AggKind.LastNonNull];
        (string, ScalarExpr)[] all = [.. types.SelectMany((_, t) => kinds.Select((kind, k) => ($"a{t}_{k}", Agg(kind, Col($"c{t}")))))];
        foreach (bool grouped in (bool[])[true, false])
        {
            LogicalPlan plan = grouped ? GroupBy(Scan(source.Schema), [("n", Col("n"))], all) : Project(Scan(source.Schema), all);
            using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], new(BlockRows: 64, Threads: threads, MorselRows: 128)).Execute();
            using RecordBatch result = stream.ReadNextRecordBatch()!;
            Assert.Equal(grouped ? 3 : 1, result.Length);
            for (int t = 0; t < types.Length; t++)
            {
                for (int k = 0; k < 4; k++)
                {
                    IArrowArray column = result.Column((grouped ? 1 : 0) + 4 * t + k);
                    IArrowType expected = types[t] switch { StringType => StringViewType.Default, BinaryType => BinaryViewType.Default, var other => other };
                    Assert.True(ValueTypes.Same(expected, column.Data.DataType), $"{types[t].Name} came as {column.Data.DataType.Name}");
                    // By group: first, last, first with a value, last with one. Ungrouped: the first row has a null, as has the last one.
                    bool[] isNull = grouped ? k switch { 0 => [true, false, true], 1 => [false, true, true], _ => [false, false, true] } : [k < 2];
                    for (int g = 0; g < isNull.Length; g++) Assert.True((types[t] is NullType || isNull[g]) == column.IsNull(g), $"{types[t].Name}, {kinds[k]}, group {g}");
                }
            }
            Assert.Null(stream.ReadNextRecordBatch());
        }
    }

    internal static ScalarExpr CountCheck(ScalarExpr count, ScalarExpr value, QueryError few, QueryError many, long least = 0, long? most = 1, ScalarExpr? guard = null) => ScalarExpr.NewFunction(
        ScalarFunction.NewAssertCount(new(least, most is { } m ? FSharpOption<long>.Some(m) : FSharpOption<long>.None, few, many)),
        ListModule.OfArray([count, value, guard ?? Lit(LiteralValue.NewBool(true))]), LogicalType.Unknown);

    [Fact]
    public void ACountOutOfItsRange_FailsWithItsOwnError()
    {
        QueryError few = new(QueryErrorKind.InvalidOperation, "too few"), many = new(QueryErrorKind.ArgumentOutOfRange, "");
        static Row Of(int? i, long? l) => new(i, l, null, null, null, null, null, null, null, null, null, null);
        object?[][] Run(ScalarExpr e, params Row[] rows) => [.. WithRows(new Random(11), rows, source => Tables.Run(Project(Scan(), ("x", e)), source, new(BlockRows: 64)))];
        ScalarExpr one = CountCheck(Agg(AggKind.Len, null), Agg(AggKind.First, Col("L")), few, many, least: 1);
        Assert.Equal([5L], Run(one, Of(1, 5)).Single());
        Assert.Equal([null], Run(one, Of(1, null)).Single());
        Assert.Equal("too few", Assert.Throws<InvalidOperationException>(() => Run(one)).Message);
        Assert.Equal("index", Assert.Throws<ArgumentOutOfRangeException>(() => Run(one, Of(1, 5), Of(2, 6))).ParamName);
        // Row by row: null counts as 0; where the guard is not true there is no value, and no failure.
        ScalarExpr each = CountCheck(Col("L"), Col("I"), few, many, least: 1, most: null, guard: Bin(BinaryOp.Gt, Col("I"), Int(0)));
        Assert.Equal([[1], [null], [null], [2]], Run(each, Of(1, 1), Of(0, 0), Of(null, null), Of(2, long.MaxValue)));
        Assert.Equal("too few", Assert.Throws<InvalidOperationException>(() => Run(each, Of(1, 1), Of(2, null))).Message);
        // What a filter dropped before is not looked at, and what no one reads is not either.
        LogicalPlan kept = Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Gt, Col("L"), Lit(LiteralValue.NewInt64(0)))), ("x", CountCheck(Col("L"), Col("I"), few, many, least: 1, most: null)));
        Row[] rows = [Of(1, 0), Of(2, 1), Of(3, null)];
        Assert.Equal([[2]], WithRows(new Random(12), rows, source => Tables.Run(kept, source)));
        LogicalPlan unread = Project(Project(Scan(), ("x", CountCheck(Col("L"), Col("I"), few, many, least: 1)), ("y", Col("I"))), ("y", Col("y")));
        Assert.Equal(3, WithRows(new Random(13), rows, source => Tables.Run(unread, source)).Count);
        foreach (var (kind, message, type) in ((QueryErrorKind, string, Type)[])
        [
            (QueryErrorKind.Overflow, "", typeof(OverflowException)), (QueryErrorKind.DivideByZero, "zero", typeof(DivideByZeroException)),
            (QueryErrorKind.InvalidCast, "cast", typeof(InvalidCastException)), (QueryErrorKind.ArgumentNull, "key", typeof(ArgumentNullException)),
        ])
        {
            Exception error = Assert.Throws(type, () => Run(CountCheck(Col("L"), Col("I"), new(kind, message), many, least: 1), Of(1, 0)));
            if (message.Length > 0) Assert.Contains(message, error.Message);
        }
    }

    /// <summary>The count of a subquery that reads no outer row is checked whenever the plan runs, also beside an outer side without rows (SEMANTICS.md, No short-circuit).</summary>
    [Theory]
    [InlineData(true, 1)]
    [InlineData(false, 1)]
    [InlineData(true, 4)]
    [InlineData(false, 4)]
    public void ACheckedSubquery_FailsBesideNoRows(bool buildsLeft, int threads)
    {
        QueryError many = new(QueryErrorKind.InvalidOperation, "more than one row");
        LogicalPlan one = Project(Scan(), ("v", CountCheck(Agg(AggKind.Len, null), Agg(AggKind.First, Col("L")), many, many)));
        LogicalPlan none = LogicalPlan.NewFilter(Project(Scan(), ("I", Col("I"))), Bin(BinaryOp.Gt, Col("I"), Int(1000)));
        foreach (LogicalPlan plan in (LogicalPlan[])
        [
            LogicalPlan.NewJoin(none, one, FSharpList<ScalarExpr>.Empty, FSharpList<ScalarExpr>.Empty, JoinKind.Cross, null, JoinKeyCoalescing.Default, false, false),
            LogicalPlan.NewJoin(one, none, FSharpList<ScalarExpr>.Empty, FSharpList<ScalarExpr>.Empty, JoinKind.Cross, null, JoinKeyCoalescing.Default, false, false),
        ])
        {
            static Row Of(int i) => new(i, i, null, null, null, null, null, null, null, null, null, null);
            List<object?[]> Run(params Row[] rows) => WithRows(new Random(14), rows, source => Tables.Run(plan, source, new(Threads: threads, Build: buildsLeft ? JoinSide.Left : JoinSide.Right)));
            Assert.Empty(Run(Of(1)));
            Assert.Equal("more than one row", Assert.Throws<InvalidOperationException>(() => Run(Of(1), Of(2))).Message);
        }
    }

    /// <summary>
    /// The places a median and quantiles are picked at: the first value whose share reaches the fraction as it was written (0.07 of
    /// a hundred values is the seventh, though 0.07 * 100 is more than 7 in doubles), or between two values; NaN is the largest, -0
    /// comes before 0, and between two equal values lies that value, an infinite one too.
    /// </summary>
    [Theory]
    [InlineData(1, false)]
    [InlineData(4, false)]
    [InlineData(4, true)]
    public void QuantilesArePickedAtTheirPlaces(int threads, bool grouped)
    {
        static Row Of(int? i, double? d, decimal? m = null) => new(i, i is null ? null : 101 - i, null, null, null, d, null, null, null, null, null, m);
        static ScalarExpr One(double fraction, string column) => Agg(AggKind.NewQuantile(fraction, QuantileMethod.Equiprobable), Col(column));
        static ScalarExpr Between(double fraction) => Agg(AggKind.NewQuantile(fraction, QuantileMethod.Linear), Col("D"));
        EngineOptions options = new(Threads: threads);
        List<object?[]> Picked(Row[] rows, params ScalarExpr[] picks)
        {
            (string, ScalarExpr)[] named = [.. picks.Select(static (p, i) => ($"p{i}", p))];
            // As one group among others, of other values.
            Row[] all = grouped ? [.. rows.Select(static r => r with { S = 1 }), .. Enumerable.Range(0, 5000).Select(static i => Of(i, i, i) with { S = (short)(2 + i % 300) })] : rows;
            List<object?[]> groups = WithRows(new Random(3), all, source => Tables.Run(grouped ? GroupBy(Scan(), [("k", Col("S"))], named, null, false) : Project(Scan(), named), source, options));
            return grouped ? [.. groups.Where(static g => g[0] is (short)1).Select(static g => g[1..])] : groups;
        }

        Row[] hundred = [.. Enumerable.Range(1, 100).Select(static i => Of(i, i, i / 100m)), Of(null, null)];
        Assert.Equal([7, 8, 1L, 100L, 0.50m, 25.75, 50.5, 100.0, 1.0],
            Picked(hundred, One(0.07, "I"), One(0.071, "I"), One(0, "L"), One(1, "L"), One(0.5, "M"), Between(0.25), Agg(AggKind.Median, Col("I")), Between(1), Between(0)).Single());

        // In order: -Infinity, -0, 0, 1, Infinity, NaN.
        Row[] special = [Of(1, double.NaN), Of(2, 0.0), Of(3, double.PositiveInfinity), Of(4, -0.0), Of(5, double.NegativeInfinity), Of(6, 1)];
        object?[] picked = Picked(special, One(0, "D"), One(1, "D"), One(1 / 3.0, "D"), One(0.5, "D"), Between(0.8), Between(0.9), Between(0.1), Agg(AggKind.Median, Col("D"))).Single();
        Assert.Equal([double.NegativeInfinity, double.NaN, 0.0, 0.0, double.PositiveInfinity, double.NaN, double.NegativeInfinity, 0.5], picked);
        Assert.True(double.IsNegative((double)picked[2]!) && !double.IsNegative((double)picked[3]!), "-0 comes before 0");

        Row[] infinite = [Of(1, double.PositiveInfinity), Of(2, double.PositiveInfinity), Of(3, double.NegativeInfinity), Of(4, null)];
        Assert.Equal([double.PositiveInfinity, double.NaN, double.NegativeInfinity], Picked(infinite, Between(0.75), Between(0.25), Between(0)).Single());

        // No value: null, of one type or the other.
        Assert.Equal([null, null, null], Picked([Of(null, null), Of(null, null)], One(0.5, "I"), Between(0.5), Agg(AggKind.Median, Col("I"))).Single());
    }

    /// <summary>
    /// Groups of so many values that merged tables share them and the places are looked for without an order: alone, over keys of few and many values, beside groups
    /// of few, by several threads and sets of keys at once; each pick is that of the group's values in order.
    /// </summary>
    [Theory]
    [InlineData(1, 16384)]
    [InlineData(4, 16384)]
    [InlineData(4, 700)]
    [InlineData(8, 3000)]
    public void MediansOfManyValues_AreThoseOfTheValuesInOrder(int threads, int apart)
    {
        Random random = new(threads + apart);
        // Groups 0 to 2 have most of the rows, the others few.
        Row[] rows = [.. Enumerable.Range(0, 90_000).Select(i => new Row(random.Next(4) > 0 ? random.Next(3) : random.Next(3000), random.Next(9) == 0 ? null : random.Next(-50_000, 50_000), (short)random.Next(2), null, null,
            random.Next(50) switch { 0 => null, 1 => double.NaN, 2 => -0.0, 3 => 0.0, _ => random.NextDouble() - 0.5 }, null, null, null, null, null, random.Next(1000) / 100m))];
        (string Name, ScalarExpr)[] picks = [("m", Agg(AggKind.Median, Col("L"))), ("d", Agg(AggKind.NewQuantile(0.95, QuantileMethod.Linear), Col("D"))), ("one", Agg(AggKind.NewQuantile(0.07, QuantileMethod.Equiprobable), Col("D"))),
            ("dec", Agg(AggKind.NewQuantile(0.5, QuantileMethod.Equiprobable), Col("M"))), ("n", Agg(AggKind.Len, null))];
        EngineOptions options = new(Threads: threads, RowsApart: apart, MostApart: 4 * apart, MorselRows: 4096);
        WithRows(random, rows, source =>
        {
            Check(Tables.Run(Project(Scan(), picks), source, options), 0, static _ => "");
            foreach (bool inOrder in (bool[])[false, true]) Check(Tables.Run(GroupBy(Scan(), [("k", Col("I"))], picks, null, inOrder), source, options), 1, static r => $"{r.I}");
            Check(Tables.Run(GroupBy(Scan(), [("k", Col("S"))], picks, null, false), source, options), 1, static r => $"{r.S}");
            // The groups by both keys, those by each of them and all rows: the coarser ones from the finer ones' values, side by side.
            List<object?[]> levels = Tables.Run(GroupingSets(Scan(), [("i", Col("I")), ("s", Col("S"))], picks, [Level(0, 0, 1), Level(1, 0), Level(2, 1), Level(3)], false), source, options);
            Check([.. levels.Where(static l => l[^1] is 0)], 2, static r => $"{r.I} {r.S}");
            Check([.. levels.Where(static l => l[^1] is 1)], 2, static r => $"{r.I} ");
            Check([.. levels.Where(static l => l[^1] is 2)], 2, static r => $" {r.S}");
            Check([.. levels.Where(static l => l[^1] is 3)], 2, static r => " ");
            return 0;
        });

        void Check(List<object?[]> actual, int keys, Func<Row, string> key)
        {
            var groups = rows.GroupBy(key).ToDictionary(static g => g.Key, static g => g.ToArray());
            Assert.Equal(groups.Count, actual.Count);
            foreach (object?[] row in actual)
            {
                Row[] group = groups[string.Join(' ', row[..keys])];
                double[] longs = [.. group.Where(static r => r.L is not null).Select(static r => (double)r.L!).Order()];
                double[] doubles = [.. group.Where(static r => r.D is not null).Select(static r => r.D!.Value).OrderBy(static d => double.IsNaN(d)).ThenBy(static d => d).ThenBy(static d => !double.IsNegative(d))];
                decimal[] decimals = [.. group.Select(static r => r.M!.Value).Order()];
                object?[] expected = [Between(longs, 0.5), Between(doubles, 0.95), doubles.Length == 0 ? null : doubles[(int)Math.Clamp(decimal.Ceiling(0.07m * doubles.Length) - 1, 0, doubles.Length - 1)],
                    decimals[(int)decimal.Ceiling(0.5m * decimals.Length) - 1], (uint)group.Length];
                Assert.Equal(expected, row[keys..(keys + picks.Length)]);
            }
        }

        static object? Between(double[] values, double fraction)
        {
            if (values.Length == 0) return null;
            double place = fraction * (values.Length - 1);
            int low = (int)Math.Floor(place);
            double part = place - low;
            return part == 0 || low + 1 == values.Length || values[low] == values[low + 1] ? values[low] : values[low] * (1 - part) + values[low + 1] * part;
        }
    }

    [Fact]
    public void WhatIsNotAggregated_IsNamed()
    {
        string[] Parts(LogicalPlan plan) => [.. Assert.Throws<UnsupportedPlanException>(() => CompiledQuery.Create(plan, [SourceBinding.NewTable(NoRows)])).Parts];
        Assert.Equal(["Project: column 'I' beside aggregates: (Sum(col(\"I\")) + col(\"I\"))"], Parts(Project(Scan(), ("x", Bin(BinaryOp.Add, Agg(AggKind.Sum, Col("I")), Col("I"))))));
        string[] parts = Parts(GroupBy(Scan(), [("k", Col("I"))], [("middle", Agg(AggKind.NewQuantile(0.5, QuantileMethod.Nearest), Col("L"))), ("truth", Agg(AggKind.Min, Col("B"))), ("distinct", Agg(AggKind.NewQuantile(0.5, QuantileMethod.Nearest), Col("I"), true)), ("fine", Agg(AggKind.Sum, Col("L")))]));
        Assert.Equal(2, parts.Length);
        Assert.StartsWith("GroupBy: Quantile", parts[0]);
        Assert.StartsWith("GroupBy: ", parts[1]);
        // What is above a grouping is looked at too.
        Assert.Contains(Parts(Project(GroupBy(Scan(), [("k", Col("T"))], [("m", Agg(AggKind.Median, Col("T")))]), ("u", ScalarExpr.NewFunction(ScalarFunction.NewCustom("no_such_function"), ListModule.OfArray([Col("k")]), LogicalTypes.String)))), static p => p.Contains("no_such_function"));
    }
}
