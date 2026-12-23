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

    private static LogicalPlan GroupingSets(LogicalPlan input, (string, ScalarExpr)[] keys, (string, ScalarExpr)[] results, (int[] Keys, (string, ScalarExpr)[] Values)[] levels, bool inOrder = true) =>
        LogicalPlan.NewGroupingSets(input, new(
            ListModule.OfSeq(keys.Select(static k => Tuple.Create(k.Item1, k.Item2))), ListModule.OfSeq(results.Select(static r => Tuple.Create(r.Item1, r.Item2))),
            ListModule.OfSeq(levels.Select(static l => Tuple.Create(ListModule.OfArray(l.Keys), new FSharpMap<string, ScalarExpr>(l.Values.Select(static v => Tuple.Create(v.Item1, v.Item2)))))),
            ListModule.OfSeq([.. keys.Select(static k => k.Item1), .. results.Select(static r => r.Item1), .. levels.SelectMany(static l => l.Values.Select(static v => v.Item1)).Distinct()]),
            inOrder, FSharpOption<FSharpList<Tuple<string, ScalarExpr>>>.None));

    /// <summary>Groups by several sets of keys, each a block of rows. (Compared as a bag where the groups come in any order; that the levels stay in theirs has a test of its own.)</summary>
    private static (LogicalPlan, Model) Leveled(Random random, LogicalPlan plan, Model model, RandomExpressions expressions, int depth)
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
        switch (random.Next(5))
        {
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
                (string Name, LogicalType Type)[] ordered = [.. model.Columns.Where(static c => !c.Type.Equals(LogicalTypes.Boolean))];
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

    /// <summary>A variance or its root, rounded: its last bits depend on how the rows were split. (Multiplied before, so that no value lies between two.)</summary>
    private static (ScalarExpr, Func<List<object?[]>, object?>) Spread(Random random, ScalarExpr number, Func<List<object?[]>, List<object>> values)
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
            double variance = (double)((all.Length * squares - sum * sum) / ((decimal)all.Length * (all.Length - ddof)));
            return Math.Round((root ? Math.Sqrt(variance) : variance) * Off, places);
        });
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

    /// <summary>What a grouping holds follows its groups: the rows may be any number.</summary>
    [Theory]
    [InlineData(1, false)]
    [InlineData(4, false)]
    [InlineData(4, true)]
    public void MemoryFollowsTheGroups(int threads, bool inOrder)
    {
        Random random = new(18);
        const int groups = 20_000, times = 100;
        // Each key once in a batch: no table of a thread's own shrinks.
        int[] keys = [.. Enumerable.Range(0, groups)];
        random.Shuffle(keys);
        Row[] rows = [.. keys.Select(static k => new Row(k, k, null, null, null, null, null, null, null, null, null, null))];
        WithRows(random, rows, source =>
        {
            Counting many = new(source, times);
            LogicalPlan plan = GroupBy(Scan(), [("k", Col("I"))], [("n", Agg(AggKind.Len, null)), ("s", Agg(AggKind.Sum, Col("L")))], null, inOrder);
            NativeMemoryLedger.ResetPeak();
            long before = NativeMemoryLedger.Bytes;
            List<object?[]> result = Tables.Run(plan, many, new(Threads: threads, BlockRows: 512, MorselRows: 4096, RowsApart: 1000, MostApart: 40_000));
            Assert.Equal(groups, result.Count);
            Assert.All(result, static r => Assert.Equal(((object?)(uint)times, (object?)((long)(int)r[0]! * times)), (r[1], r[2])));
            // All the rows as they are take 24 MB, and as groups of tables several times that.
            Assert.InRange(NativeMemoryLedger.Peak - before, 0, 20_000_000);
            return 0;
        });
    }

    /// <summary>The same of long strings kept of each group: what is set aside is measured by them too.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void MemoryFollowsTheStringsOfTheGroups(bool least)
    {
        Random random = new(20);
        const int groups = 3000, times = 60, length = 2000;
        int[] keys = [.. Enumerable.Range(0, groups)];
        random.Shuffle(keys);
        string text = new('x', length);
        // Each key several times among a few: tables that shrink their rows, and copy a string of each group.
        Row[] rows = [.. keys.Chunk(20).SelectMany(static some => Enumerable.Repeat(some, 6).SelectMany(static k => k)).Select(k => new Row(k, null, null, null, null, null, null, $"{k:D4}{text}", null, null, null, null))];
        WithRows(random, rows, source =>
        {
            Counting many = new(source, times);
            LogicalPlan plan = GroupBy(Scan(), [("k", Col("I"))], [("s", Agg(least ? AggKind.Min : AggKind.Last, Col("V")))], null, false);
            NativeMemoryLedger.ResetPeak();
            long before = NativeMemoryLedger.Bytes;
            // By their number alone no groups would be condensed.
            List<object?[]> result = Tables.Run(plan, many, new(Threads: 4, BlockRows: 512, MorselRows: 4096, RowsApart: 500, MostApart: 200_000));
            Assert.Equal(groups, result.Count);
            Assert.All(result, static r => Assert.StartsWith($"{r[0]:D4}", (string)r[1]!));
            // 6 MB of strings, each of the times they come.
            Assert.InRange(NativeMemoryLedger.Peak - before, 0, 300_000_000);
            return 0;
        });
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

    private static ScalarExpr CountCheck(ScalarExpr count, ScalarExpr value, QueryError few, QueryError many, long least = 0, long? most = 1, ScalarExpr? guard = null) => ScalarExpr.NewFunction(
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

    [Fact]
    public void WhatIsNotAggregated_IsNamed()
    {
        string[] Parts(LogicalPlan plan) => [.. Assert.Throws<UnsupportedPlanException>(() => CompiledQuery.Create(plan, [SourceBinding.NewTable(NoRows)])).Parts];
        Assert.Equal(["Project: column 'I' beside aggregates: (Sum(col(\"I\")) + col(\"I\"))"], Parts(Project(Scan(), ("x", Bin(BinaryOp.Add, Agg(AggKind.Sum, Col("I")), Col("I"))))));
        string[] parts = Parts(GroupBy(Scan(), [("k", Col("I"))], [("middle", Agg(AggKind.Median, Col("L"))), ("truth", Agg(AggKind.Min, Col("B"))), ("distinct", Agg(AggKind.Sum, Col("L"), true)), ("fine", Agg(AggKind.Sum, Col("L")))]));
        Assert.Equal(3, parts.Length);
        Assert.StartsWith("GroupBy: Median(col(\"L\"))", parts[0]);
        Assert.StartsWith("GroupBy: Min(col(\"B\"))", parts[1]);
        Assert.StartsWith("GroupBy: ", parts[2]);
        // What is above a grouping is looked at too.
        Assert.Contains(Parts(Project(GroupBy(Scan(), [("k", Col("T"))], [("m", Agg(AggKind.Median, Col("D")))]), ("u", ScalarExpr.NewFunction(ScalarFunction.ToTitlecase, ListModule.OfArray([Col("k")]), LogicalTypes.String)))), static p => p.Contains("to_titlecase"));
    }
}
