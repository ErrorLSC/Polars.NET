using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;
using Seseragi.Files.Tests;
using static Inazuma.Tests.PlanTests;

namespace Inazuma.Tests;

// Windows, ranks, shifts and cumulative functions: in the random plans, and alone.
public sealed class WindowTests
{
    internal static ScalarExpr Fn(ScalarFunction f, params ScalarExpr[] args) => ScalarExpr.NewFunction(f, ListModule.OfArray(args), LogicalType.Unknown);

    internal static ScalarExpr Over(ScalarExpr e, ScalarExpr[] partitionBy, (ScalarExpr Key, bool Descending, bool NullsLast)[]? orderBy = null, WindowFrame? frame = null) =>
        ScalarExpr.NewWindow(e, ListModule.OfArray(partitionBy), ListModule.OfSeq((orderBy ?? []).Select(static o => new SortOrder(o.Key, o.Descending, o.NullsLast))), frame ?? WindowFrame.Partition);

    internal static WindowFrame Between(FrameUnit unit, long? start, long? finish) => WindowFrame.NewBetween(unit,
        start is { } s ? FSharpOption<long>.Some(s) : FSharpOption<long>.None, finish is { } f ? FSharpOption<long>.Some(f) : FSharpOption<long>.None);

    internal static ScalarExpr Flag(bool value) => Lit(LiteralValue.NewBool(value));

    // ---------------------------------------------------------------------------------------------------------------
    // The model: every row looks through its partition for itself

    /// <summary>Where a row is in its partition: its place, the first and the last one of its frame, those of the rows tied with it, and how many runs of tied rows end before those.</summary>
    internal readonly record struct Place(int At, int Low, int High, int First, int Last, int Runs);

    /// <summary>What a function gives a row of its partition's rows in order.</summary>
    internal delegate object? WindowValue(List<object?[]> rows, Place place);

    /// <summary>
    /// The most rows the model computes windows over: it looks at every row of a frame for every row of its partition, so what joins
    /// made of a table (ten times its rows and more) would take it minutes, and once never ended. A table itself has fewer.
    /// </summary>
    private const int MostModelRows = 3000;

    internal static (LogicalPlan, Model) WithWindows(Random random, LogicalPlan plan, Model model, RandomExpressions expressions, int depth)
    {
        if (model.Rows.Count > MostModelRows) return (plan, model);
        LogicalSchema schema = SchemaOf(model);
        List<(ScalarExpr Window, object?[] Values)> windows = [];
        List<(ScalarExpr[] Keys, (ScalarExpr, bool, bool)[] Orders)> known = [];
        for (int w = random.Next(1, 5); w > 0; w--)
        {
            // Often the partitions, and at times the order, of another one.
            ScalarExpr[] keys = known.Count > 0 && random.Next(2) == 0 ? known[random.Next(known.Count)].Keys : [.. Enumerable.Range(0, random.Next(3)).Select(_ =>
            {
                ScalarExpr key = expressions.Of(model.Columns, random.Next(depth));
                return OneZero(key, IrOps.InferType(schema, key));
            })];
            (ScalarExpr Key, bool Descending, bool NullsLast)[] orders = known.Count > 0 && random.Next(3) == 0 ? known[random.Next(known.Count)].Orders
                : [.. Enumerable.Range(0, random.Next(3)).Select(_ => (expressions.Of(model.Columns, random.Next(depth)), random.Next(2) == 0, random.Next(2) == 0))];
            known.Add((keys, orders));
            long distance = orders.Length != 1 || IrOps.InferType(schema, orders[0].Key) is not LogicalType.Arrow { arrowType: var key } || key is BooleanType or FloatType or DoubleType or StringType or StringViewType or NullType ? 0 : key is Decimal128Type ? (long)Unscaled / 2 : 1;
            var (function, frame, value, byValue) = RandomWindow(random, model, expressions, depth, distance);
            windows.Add((byValue is null && keys.Length == 0 && orders.Length == 0 && frame.IsPartition && random.Next(2) == 0 ? function : Over(function, keys, orders, frame), Evaluated(model, keys, byValue is null ? orders : [(byValue.Value.Key, byValue.Value.Descending, true)], frame, value)));
        }
        // An expression over windows and the row reads them as columns do.
        List<(string Name, LogicalType Type)> computed = [.. model.Columns, .. windows.Select((w, i) => ($"#{i}", IrOps.InferType(schema, w.Window)))];
        ScalarExpr Whole(ScalarExpr e) => ScalarExprOps.substitute(FuncConvert.FromFunc<string, FSharpOption<ScalarExpr>>(name => name[0] == '#' ? FSharpOption<ScalarExpr>.Some(windows[int.Parse(name.AsSpan(1))].Window) : FSharpOption<ScalarExpr>.None), e);
        List<object?[]> wide = [.. model.Rows.Select((r, i) => (object?[])[.. r, .. windows.Select(w => w.Values[i])])];
        Model with = new(computed, wide) { InOrder = model.InOrder };
        if (random.Next(5) == 0)
        {
            ScalarExpr predicate = expressions.Of(LogicalTypes.Boolean, computed, depth);
            return (LogicalPlan.NewFilter(plan, Whole(predicate)), model with { Rows = [.. model.Rows.Where((_, i) => IrEvaluator.Eval(predicate, with.At(wide[i])) is true)] });
        }
        (string Name, ScalarExpr Value)[] added = [.. windows.Select((_, i) => ($"w{model.Columns.Count + i}", (ScalarExpr)Col($"#{i}"))), ($"w{model.Columns.Count + windows.Count}", expressions.Of(computed, depth))];
        Model result = new([.. model.Columns, .. added.Select(a => (a.Name, IrOps.InferType(schema, Whole(a.Value))))],
            [.. model.Rows.Select((r, i) => (object?[])[.. r, .. added.Select(a => IrEvaluator.Eval(a.Value, with.At(wide[i])))])]) { InOrder = model.InOrder };
        (string, ScalarExpr)[] written = [.. added.Select(a => (a.Name, Whole(a.Value)))];
        return (random.Next(2) == 0 ? WithColumns(plan, written) : Project(plan, [.. model.Columns.Select(static c => (c.Name, Col(c.Name))), .. written]), result);
    }

    /// <summary>The first rows of each partition, by a rank that a filter bounds, among other functions and other conditions.</summary>
    internal static (LogicalPlan, Model) Leading(Random random, LogicalPlan plan, Model model, RandomExpressions expressions, int depth)
    {
        LogicalSchema schema = SchemaOf(model);
        // Mostly keys of few values, so that there are more rows than are asked for.
        ScalarExpr[] keys = [.. Enumerable.Range(0, random.Next(3)).Select(_ => random.Next(3) == 0 ? OneZero(expressions.Of(model.Columns, 0)) : expressions.Of(LogicalTypes.Boolean, model.Columns, random.Next(depth)))];
        (ScalarExpr Key, bool Descending, bool NullsLast)[] orders = [.. Enumerable.Range(0, random.Next(model.InOrder ? 0 : 1, 3)).Select(_ => (expressions.Of(model.Columns, random.Next(2)), random.Next(2) == 0, random.Next(2) == 0))];
        List<(ScalarExpr Window, object?[] Values)> ranks = [];
        for (int r = random.Next(1, 4); r > 0; r--)
        {
            (WindowFrame Frame, ScalarExpr Function, WindowValue Value) = random.Next(model.InOrder ? 7 : 5) switch
            {
                0 or 1 => (WindowFrame.Partition, Ranked(RankMethod.Min), (_, place) => (uint)place.First + 1),
                2 => (WindowFrame.Partition, Ranked(RankMethod.Max), (_, place) => (uint)place.Last + 1),
                3 => (WindowFrame.Partition, Ranked(RankMethod.Dense), (_, place) => (uint)place.Runs + 1),
                4 => (Between(FrameUnit.Groups, null, 0), Agg(AggKind.Len, null), (_, place) => (uint)place.Last + 1),
                5 => (WindowFrame.Partition, Ranked(RankMethod.Ordinal), (_, place) => (uint)place.At + 1),
                _ => (WindowFrame.Partition, Fn(ScalarFunction.CumCount, Flag(true), Flag(false)), (WindowValue)((_, place) => (uint)place.At + 1)),
            };
            ranks.Add((Over(Function, keys, orders, Frame), Evaluated(model, keys, orders, Frame, Value)));
        }
        if (random.Next(3) == 0)
        {
            // By a value of the row, whose nulls have no rank.
            ScalarExpr any = expressions.Of(model.Columns, random.Next(2));
            bool descending = random.Next(2) == 0;
            (ScalarExpr, object?[]) byValue = (Over(Fn(ScalarFunction.NewRank(RankMethod.Min, null), any, Flag(descending)), keys),
                Evaluated(model, keys, [(any, descending, true)], WindowFrame.Partition, (rows, place) => IrEvaluator.Eval(any, model.At(rows[place.At])) is null ? null : (uint)place.First + 1));
            if (random.Next(2) == 0) ranks = [byValue];
            else ranks.Insert(random.Next(ranks.Count + 1), byValue);
        }
        // At times one that reads rows left out: then none may be.
        if (random.Next(4) == 0) ranks.Add((Over(Agg(AggKind.Len, null), keys, orders), Evaluated(model, keys, orders, WindowFrame.Partition, static (rows, _) => (uint)rows.Count)));
        int first = model.Columns.Count;
        bool cast = random.Next(2) == 0;
        (string Name, ScalarExpr Value)[] added = [.. ranks.Select((r, i) => ($"r{first + i}", cast ? ScalarExpr.NewCast(r.Window, LogicalTypes.Int64, false) : r.Window))];
        Model with = new([.. model.Columns, .. added.Select(a => (a.Name, IrOps.InferType(schema, a.Value)))],
            [.. model.Rows.Select((r, i) => (object?[])[.. r, .. ranks.Select(k => k.Values[i] is uint v && cast ? (long)v : k.Values[i])])]) { InOrder = model.InOrder };
        int bounded = random.Next(ranks.Count);
        long most = random.Next(4) switch { 0 => 1, 1 => random.Next(0, 5), 2 => random.Next(1, 40), _ => random.Next(1, 1000) };
        ScalarExpr rank = Col(added[bounded].Name), limit = Lit(cast || random.Next(2) == 0 ? LiteralValue.NewInt64(most) : LiteralValue.NewUInt32((uint)most));
        ScalarExpr predicate = random.Next(5) switch { 0 => Bin(BinaryOp.Lt, rank, limit), 1 => Bin(BinaryOp.Eq, limit, rank), 2 => Bin(BinaryOp.GtEq, limit, rank), _ => Bin(BinaryOp.LtEq, rank, limit) };
        if (random.Next(3) == 0) predicate = Bin(BinaryOp.And, expressions.Of(LogicalTypes.Boolean, with.Columns, depth), predicate);
        plan = LogicalPlan.NewFilter(random.Next(2) == 0 ? WithColumns(plan, added) : Project(plan, [.. model.Columns.Select(static c => (c.Name, Col(c.Name))), .. added]), predicate);
        return (plan, with with { Rows = [.. with.Rows.Where(r => IrEvaluator.Eval(predicate, with.At(r)) is true)] });

        static ScalarExpr Ranked(RankMethod method) => Fn(ScalarFunction.NewRank(method, null));

        ScalarExpr OneZero(ScalarExpr key) => AggregateTests.OneZero(key, IrOps.InferType(schema, key));
    }

    internal static object?[] Evaluated(Model model, ScalarExpr[] keys, (ScalarExpr Key, bool Descending, bool NullsLast)[] orders, WindowFrame frame, WindowValue value)
    {
        object?[] values = new object?[model.Rows.Count];
        foreach (var partition in model.Rows.Index().GroupBy(r => (object?[])[.. keys.Select(k => IrEvaluator.Eval(k, model.At(r.Item)))], new Keys()))
        {
            var rows = partition.Select(r => (r.Index, r.Item, Key: (object?[])[.. orders.Select(o => IrEvaluator.Eval(o.Key, model.At(r.Item)))])).ToList();
            int Sign((int, object?[], object?[] Key) x, (int, object?[], object?[] Key) y)
            {
                for (int k = 0; k < orders.Length; k++)
                {
                    object? a = x.Key[k], b = y.Key[k];
                    int sign = a is null || b is null ? a is null && b is null ? 0 : a is null != orders[k].NullsLast ? -1 : 1 : orders[k].Descending ? -Order(a, b) : Order(a, b);
                    if (sign != 0) return sign;
                }
                return 0;
            }
            rows = [.. rows.Order(Comparer<(int, object?[], object?[])>.Create(Sign))]; // stable
            List<object?[]> all = [.. rows.Select(static r => r.Item)];
            int[] groupOf = new int[rows.Count];
            for (int i = 1; i < rows.Count; i++) groupOf[i] = groupOf[i - 1] + (Sign(rows[i - 1], rows[i]) == 0 ? 0 : 1);
            int first = 0, last = -1, runs = -1;
            for (int i = 0; i < rows.Count; i++)
            {
                if (i > last)
                {
                    first = last = i;
                    runs++;
                    while (last + 1 < rows.Count && Sign(rows[i], rows[last + 1]) == 0) last++;
                }
                int low = 0, high = rows.Count - 1;
                if (frame is WindowFrame.Between b)
                {
                    // How far a row is from this one, in the unit of the frame's ends; null: neither before nor behind them.
                    Int128? Away(int other)
                    {
                        if (b.unit.IsRows) return other - i;
                        if (b.unit.IsGroups || orders.Length != 1) return groupOf[other] - groupOf[i];
                        object? own = rows[i].Key[0], its = rows[other].Key[0];
                        if (own is null || its is null) return own is null && its is null ? 0 : null;
                        if (own is string or bool or float or double) return groupOf[other] - groupOf[i];
                        return (Units(its) - Units(own)) * (orders[0].Descending ? -1 : 1);
                    }
                    // Nulls are in at any distance from each other, and beside values where there is no end on their side.
                    bool nulls = b.unit.IsRange && orders.Length == 1 && rows[i].Key[0] is null;
                    bool Holds(int other) => Away(other) is not { } away ? (other < i ? b.start : b.finish) is null
                        : nulls && away == 0 || (b.start is null || away >= b.start.Value) && (b.finish is null || away <= b.finish.Value);
                    if (b.start is not null || b.finish is not null)
                    {
                        while (low <= high && !Holds(low)) low++;
                        while (high >= low && !Holds(high)) high--;
                    }
                }
                values[rows[i].Index] = value(all, new(i, low, high, first, last, runs));
            }
        }
        return values;
    }

    /// <summary>A value as a number of the units a distance counts in.</summary>
    internal static Int128 Units(object value) => value switch
    {
        decimal m => (Int128)(m * Unscaled),
        DateOnly day => day.DayNumber,
        DateTime at => at.Ticks / TimeSpan.TicksPerMicrosecond,
        _ => Convert.ToInt64(value),
    };

    /// <summary>Of <see cref="Row.M"/>'s last place in a one.</summary>
    internal static readonly decimal Unscaled = (decimal)Math.Pow(10, ((Decimal128Type)((LogicalType.Arrow)Tables.Schema.Fields.Single(static f => f.Name == "M").DataType).arrowType).Scale);

    /// <summary>
    /// A function of a window, its frame and its values; where it ranks a value of the row, that is what the rows are ordered by. <paramref name="distance"/>: a step between
    /// values of the order's key, 0 where it has no distances.
    /// </summary>
    internal static (ScalarExpr, WindowFrame, WindowValue, (ScalarExpr Key, bool Descending)?) RandomWindow(Random random, Model model, RandomExpressions expressions, int depth, long distance)
    {
        LogicalSchema schema = SchemaOf(model);
        ScalarExpr any = expressions.Of(model.Columns, depth);
        // The values of an expression for the rows of a partition, by their places: made once (a running total asks for those of all rows before each row).
        (ScalarExpr? Of, List<object?[]>? Rows, object?[] Values) known = (null, null, []);
        object?[] Each(ScalarExpr e, List<object?[]> rows)
        {
            if (known.Of != e || known.Rows != rows) known = (e, rows, [.. rows.Select(r => IrEvaluator.Eval(e, model.At(r)))]);
            return known.Values;
        }
        int kind = random.Next(12);
        // Rows whose order is not known: what treats tied ones alike.
        if (kind >= 5 && !model.InOrder) kind = random.Next(5);
        switch (kind)
        {
            case 3 or 4:
            {
                bool byValue = random.Next(2) == 0, descending = random.Next(2) == 0;
                RankMethod method = random.Next(model.InOrder ? 5 : 4) switch { 0 => RankMethod.Min, 1 => RankMethod.Max, 2 => RankMethod.Average, 3 => RankMethod.Dense, _ => RankMethod.Ordinal };
                ScalarFunction rank = ScalarFunction.NewRank(method, null);
                return (byValue ? Fn(rank, any, Flag(descending)) : Fn(rank), WindowFrame.Partition, (rows, place) =>
                {
                    if (byValue && Each(any, rows)[place.At] is null) return null;
                    if (method.IsAverage) return (place.First + place.Last) / 2.0 + 1;
                    return (uint)((method.IsMin ? place.First : method.IsMax ? place.Last : method.IsDense ? place.Runs : place.At) + 1);
                }, byValue ? (any, descending) : null);
            }
            case >= 5 and <= 7:
            {
                // The public API's functions: over the rows up to this one, or from it on.
                bool back = random.Next(2) == 0;
                int what = random.Next(6);
                ScalarExpr over = what switch
                {
                    0 => random.Next(2) == 0 ? Flag(true) : any,
                    1 => expressions.Of(LogicalTypes.Int64, model.Columns, depth),
                    2 or 3 => OneZero(any, IrOps.InferType(schema, any)),
                    4 => expressions.Of(LogicalTypes.Boolean, model.Columns, depth),
                    _ => any,
                };
                if (what is 2 or 3 && IrOps.InferType(schema, over) is LogicalType.Arrow { arrowType: NullType }) over = ScalarExpr.NewCast(over, LogicalTypes.Int32, false);
                ScalarFunction f = what switch { 0 => ScalarFunction.CumCount, 1 or 4 => ScalarFunction.CumSum, 2 => ScalarFunction.CumMin, 3 => ScalarFunction.CumMax, _ => ScalarFunction.ForwardFill };
                return (what == 5 ? Fn(f, over) : Fn(f, over, Flag(back)), WindowFrame.Partition, (rows, place) =>
                {
                    int at = place.At, first = back && what != 5 ? at : 0, last = back && what != 5 ? rows.Count - 1 : at;
                    object?[] values = Each(over, rows);
                    if (what is not (0 or 5) && values[at] is null) return null;
                    // Of the values in the frame that are no null: how many, how many true, their sum, the last, the least or the greatest (NaN only while there is nothing else).
                    uint count = 0, holds = 0;
                    long total = 0;
                    object? found = null;
                    for (int i = first; i <= last; i++)
                    {
                        if (values[i] is not { } v) continue;
                        count++;
                        if (what == 5) found = v;
                        else if (what == 1) total = unchecked(total + (long)v);
                        else if (what == 4) holds += v is true ? 1u : 0;
                        else if (what is 2 or 3 && (found is null || !IrEvaluator.IsNaN(v) && (IrEvaluator.IsNaN(found) || (what == 2 ? Order(v, found) < 0 : Order(v, found) > 0)))) found = v;
                    }
                    return what switch { 0 => count, 1 => total, 4 => holds, _ => found };
                }, null);
            }
            case 8 or 9:
            {
                bool nonNull = random.Next(2) == 0;
                int offset = random.Next(-3, 4);
                return (Fn(nonNull ? ScalarFunction.ShiftNonNull : ScalarFunction.Shift, any, Lit(LiteralValue.NewInt64(offset))), WindowFrame.Partition, (rows, place) =>
                {
                    int at = place.At, step = offset > 0 ? -1 : 1, left = Math.Abs(offset);
                    object?[] values = Each(any, rows);
                    if (offset == 0) return values[at];
                    if (!nonNull) return at - offset >= 0 && at - offset < rows.Count ? values[at - offset] : null;
                    for (int i = at + step; i >= 0 && i < values.Length; i += step)
                    {
                        if (values[i] is not null && --left == 0) return values[i];
                    }
                    return null;
                }, null);
            }
            default:
            {
                var (aggregate, value) = RandomAggregate(random, model, expressions, depth);
                FrameUnit unit = random.Next(model.InOrder ? 3 : 2) switch { 0 => FrameUnit.Groups, 1 => FrameUnit.Range, _ => FrameUnit.Rows };
                // Distinct values, and a median or a quantile, are of a whole partition: not of a frame, but for how many distinct values there are from the first row on.
                bool distinct = aggregate is ScalarExpr.Aggregation { isDistinct: true } or ScalarExpr.Aggregation { kind: { IsMedian: true } or { IsQuantile: true } or { IsMode: true } } || aggregate is ScalarExpr.Function;
                bool counted = aggregate is ScalarExpr.Aggregation { isDistinct: true, kind.IsCount: true } or ScalarExpr.Function { func.IsNUnique: true };
                WindowFrame frame = random.Next(counted ? 5 : distinct ? 2 : 7) switch { > 2 when counted => Between(unit, null, End()), 0 => WindowFrame.Partition, 1 => Between(unit, null, null), 2 => Between(unit, null, 0), 3 => Between(unit, 0, null), _ => Between(unit, End(), End()) };
                long? End() => random.Next(6) switch
                {
                    0 => null,
                    1 => 0,
                    2 => random.Next(4) switch { 0 => long.MaxValue, 1 => long.MinValue, 2 => 1000, _ => -1000 } * (unit.IsRange && distance == 0 ? 0 : 1),
                    _ => random.Next(-4, 5) * (unit.IsRange ? distance : 1),
                };
                // Rows of one frame come one after another.
                (List<object?[]>? Rows, int Low, int High, object? Value) before = default;
                return (aggregate, frame, (rows, place) =>
                {
                    if (before.Rows != rows || before.Low != place.Low || before.High != place.High) before = (rows, place.Low, place.High, value(rows[place.Low..(place.High + 1)]));
                    return before.Value;
                }, null);
            }
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Alone

    /// <summary>Partitions of many rows, which several threads work on in pieces: every function gives what one thread gives, and that is what the rows say.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(100_000)]
    public void PartitionsOfManyRows_AreWorkedOnInPieces(int partitions)
    {
        int count = partitions == 1 ? 50_000 : 70_000; // pieces of 16384 rows; more groups (some 30,000) than one table takes
        int far = count / 2;
        Random random = new(partitions);
        // One partition holds half of the rows; the order leaves some runs of tied rows longer than a piece.
        Row[] rows = [.. Enumerable.Range(0, count).Select(i => new Row(random.Next(2) == 0 ? 0 : random.Next(partitions), random.Next(4) == 0 ? null : random.Next(-50, 1000), (short)(random.Next(3) == 0 ? random.Next(100) : 7), (uint)i,
            null, random.Next(5) == 0 ? null : random.Next(100) == 0 ? double.NaN : random.Next(1000), random.Next(3) == 0 ? null : $"a text of row {random.Next(500)}", null, random.Next(3) == 0 ? null : random.Next(2) == 0, null, null, random.Next(4) == 0 ? null : random.Next(-100, 100) / 2m))];
        ScalarExpr[] by = [Col("I")];
        (ScalarExpr, bool, bool)[] tied = [(Col("S"), false, false)], one = [(Col("S"), true, false), (Col("U"), false, false)];
        ScalarExpr n(long value) => Lit(LiteralValue.NewInt64(value));
        List<ScalarExpr> functions = [];
        foreach (WindowFrame frame in (WindowFrame[])[WindowFrame.Partition, Between(FrameUnit.Rows, null, 0), Between(FrameUnit.Rows, 0, null), Between(FrameUnit.Range, null, 0), Between(FrameUnit.Groups, 0, null)])
        {
            var order = frame is WindowFrame.Between { unit.IsRows: true } ? one : tied;
            foreach (ScalarExpr e in (ScalarExpr[])[Agg(AggKind.Len, null), Agg(AggKind.Count, Col("L")), Agg(AggKind.SumOrNull, Col("L")), Agg(AggKind.Sum, Col("M")), Agg(AggKind.Mean, Col("L")), Agg(AggKind.MinNanLargest, Col("D")), Agg(AggKind.Max, Col("D")),
                Agg(AggKind.Max, Col("T")), Agg(AggKind.First, Col("U")), Agg(AggKind.Last, Col("U")), Agg(AggKind.FirstNonNull, Col("T")), Agg(AggKind.LastNonNull, Col("L"))]) functions.Add(Over(e, by, order, frame));
        }
        foreach (RankMethod method in (RankMethod[])[RankMethod.Min, RankMethod.Max, RankMethod.Average, RankMethod.Dense, RankMethod.Ordinal])
        {
            functions.Add(Over(Fn(ScalarFunction.NewRank(method, null)), by, tied));
            functions.Add(Over(Fn(ScalarFunction.NewRank(method, null), Col("L"), Flag(true)), by));
        }
        foreach (bool back in (bool[])[false, true])
            foreach (ScalarFunction f in (ScalarFunction[])[ScalarFunction.CumSum, ScalarFunction.CumCount, ScalarFunction.CumMin, ScalarFunction.CumMax]) functions.AddRange([Over(Fn(f, Col("L"), Flag(back)), by), Over(Fn(f, Col("B"), Flag(back)), by, one)]);
        foreach (long offset in (long[])[1, -1, far, -far, long.MaxValue, long.MinValue + 1])
            foreach (ScalarFunction f in (ScalarFunction[])[ScalarFunction.Shift, ScalarFunction.ShiftNonNull]) functions.Add(Over(Fn(f, Col("T"), n(offset)), by, one));
        functions.Add(Over(Fn(ScalarFunction.ForwardFill, Col("L")), by));
        functions.AddRange([Over(Agg(AggKind.Sum, Col("L")), by), Over(Agg(AggKind.Count, Col("T"), true), by), Over(Agg(AggKind.Last, Col("U")), by), Over(Agg(AggKind.Sum, Col("L")), []), Over(Agg(AggKind.SumOrNull, Col("L")), [], one, Between(FrameUnit.Rows, null, 0))]);
        List<object?[]> alone = WithRows(new Random(1), rows, source => Tables.Run(Project(Scan(), [.. functions.Select(static (f, i) => ($"w{i}", f))]), source, new(Threads: 1)));
        // (Compared as they are read: two times so many values would be a gigabyte.)
        int compared = WithRows(new Random(1), rows, source => Tables.Each(Project(Scan(), [.. functions.Select(static (f, i) => ($"w{i}", f))]), source, new(Threads: 6), (i, row) =>
        {
            for (int f = 0; f < functions.Count; f++)
                if (!Equals(alone[i][f], row[f])) Assert.Fail($"row {i}: {row[f] ?? "null"}, not {alone[i][f] ?? "null"}: {IrOps.Format(functions[f])}");
        }));
        Assert.Equal(count, compared);
        // A running total and a last one, by a pass over the rows.
        int total = 2 * 12 + 2 - 12, whole = functions.Count - 5;
        var sums = rows.GroupBy(static r => r.I).ToDictionary(static g => g.Key!.Value, static g => (Sum: g.Sum(static r => r.L ?? 0), Last: g.Last().U, Texts: g.Select(static r => r.T).Distinct().Count()));
        foreach (var partition in rows.Index().GroupBy(static r => r.Item.I))
        {
            long? sum = null;
            foreach (var (i, row) in partition.OrderByDescending(static r => r.Item.S).ThenBy(static r => r.Item.U))
            {
                if (row.L is { } value) sum = (sum ?? 0) + value;
                Assert.Equal(sum, alone[i][total]);
                Assert.Equal(((object)sums[row.I!.Value].Sum, (object)(uint)sums[row.I!.Value].Texts, (object?)sums[row.I!.Value].Last), (alone[i][whole]!, alone[i][whole + 1]!, alone[i][whole + 2]));
            }
        }
    }

    /// <summary>Totals of partitions that are stretches of another function's, which are in order by what these are partitioned by besides: nulls are of one, and a value of the next partition is not of the last.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void PartitionsWithinAnotherOrder_AreItsStretches(int threads)
    {
        const int Count = 40_000; // (more than a piece of 16384)
        Random random = new(5);
        Row[] rows = [.. Enumerable.Range(0, Count).Select(i => new Row(random.Next(3), random.Next(4) == 0 ? null : random.Next(3), (short)random.Next(2), (uint)i, null, null, null, null, null, null, null, null))];
        WithRows(new Random(3), rows, source =>
        {
            (ScalarExpr, bool, bool)[] order = [(Col("L"), true, false), (Col("S"), false, false), (Col("U"), false, false)];
            List<object?[]> found = Tables.Run(Project(Scan(), ("r", Over(Fn(ScalarFunction.NewRank(RankMethod.Ordinal, null)), [Col("I")], order)),
                ("one", Over(Agg(AggKind.Sum, Col("U")), [Col("L"), Col("I")])), ("two", Over(Agg(AggKind.Max, Col("U")), [Col("S"), Col("I"), Col("L")]))), source, new(Threads: threads));
            var one = rows.GroupBy(static r => (r.I, r.L)).ToDictionary(static g => g.Key, static g => g.Sum(static r => (long)r.U!));
            var two = rows.GroupBy(static r => (r.I, r.L, r.S)).ToDictionary(static g => g.Key, static g => g.Max(static r => r.U!.Value));
            foreach (var (i, row) in found.Index())
            {
                Row own = rows[i];
                if (Convert.ToInt64(row[1]) != one[(own.I, own.L)] || (uint)row[2]! != two[(own.I, own.L, own.S)]) Assert.Fail($"row {i}: {row[1]}, {row[2]}");
            }
            return 0;
        });
    }

    /// <summary>What only a grouping computes of a partition is worked out over the rows of each together where there are very many partitions: hardly any row here shares its own.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void DistinctValuesOfVeryManyPartitions_AreCounted(int threads) => WithRows(new Random(3), [.. Enumerable.Range(0, 20_000).Select(static i => new Row(i % 17_000, i / 17_000 * 10, null, null, null, null, null, null, null, null, null, null))], source =>
    {
        List<object?[]> rows = Tables.Run(Project(Scan(), ("n", Over(Agg(AggKind.Count, Col("L"), true), [Col("I")])), ("m", Over(Agg(AggKind.Median, Col("L")), [Col("I")]))), source, new(Threads: threads));
        Assert.Equal(Enumerable.Range(0, 20_000).Select(static i => i % 17_000 < 3_000 ? ((object)2u, (object)5.0) : (1u, 0.0)), rows.Select(static r => (r[0]!, r[1]!)));
        return 0;
    });

    /// <summary>Which filters by a rank leave out rows before the windows: only where nothing else sees those.</summary>
    [Fact]
    public void AFilterByARank_LeavesOutRowsEarly_WhereNothingElseSeesThem()
    {
        ScalarExpr[] by = [Col("I")];
        (ScalarExpr, bool, bool)[] order = [(Col("L"), true, false)];
        ScalarExpr rank = Over(Fn(ScalarFunction.NewRank(RankMethod.Min, null)), by, order), number = Over(Fn(ScalarFunction.CumCount, Flag(true), Flag(false)), by, order), three = Int(3), r = Col("r");
        LogicalPlan ranked = WithColumns(Scan(), ("r", rank));
        ScalarExpr atMost = Bin(BinaryOp.LtEq, r, three);
        Assert.True(Leads(LogicalPlan.NewFilter(ranked, atMost)));
        Assert.True(Leads(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Lt, number, three))));
        Assert.True(Leads(LogicalPlan.NewFilter(LogicalPlan.NewFilter(ranked, Bin(BinaryOp.Gt, Col("S"), Int(0))), Bin(BinaryOp.And, Col("B"), Bin(BinaryOp.Eq, Int(1), r)))));
        Assert.True(Leads(LogicalPlan.NewFilter(Project(ranked, ("x", ScalarExpr.NewCast(r, LogicalTypes.Int64, false))), Bin(BinaryOp.LtEq, Col("x"), three))));
        Assert.True(Leads(LogicalPlan.NewFilter(WithColumns(Scan(), ("r", rank), ("dense", Over(Fn(ScalarFunction.NewRank(RankMethod.Dense, null)), by, order))), atMost)));
        // From the other side, by another number, or by one that says little of the rows before.
        Assert.False(Leads(LogicalPlan.NewFilter(ranked, Bin(BinaryOp.GtEq, r, three))));
        Assert.False(Leads(LogicalPlan.NewFilter(ranked, Bin(BinaryOp.Or, atMost, Col("B")))));
        Assert.False(Leads(LogicalPlan.NewFilter(ranked, Bin(BinaryOp.LtEq, Col("I"), three))));
        Assert.False(Leads(LogicalPlan.NewFilter(WithColumns(Scan(), ("r", Over(Fn(ScalarFunction.NewRank(RankMethod.Dense, null)), by, order))), atMost)));
        Assert.False(Leads(LogicalPlan.NewFilter(WithColumns(Scan(), ("r", Over(Fn(ScalarFunction.NewRank(RankMethod.Min, null)), by))), atMost)));
        // Another function that reads the rows behind, or has an order of its own.
        Assert.False(Leads(LogicalPlan.NewFilter(WithColumns(Scan(), ("r", rank), ("n", Over(Agg(AggKind.Len, null), by))), atMost)));
        Assert.False(Leads(LogicalPlan.NewFilter(WithColumns(Scan(), ("r", rank), ("n", Over(Fn(ScalarFunction.CumCount, Flag(true), Flag(false)), by, [(Col("S"), false, false)]))), atMost)));
        // Every row is looked at in between: by a limit, by a cast that may fail; or by another reader.
        Assert.False(Leads(LogicalPlan.NewFilter(LogicalPlan.NewLimit(ranked, 0, 100), atMost)));
        Assert.False(Leads(LogicalPlan.NewFilter(WithColumns(ranked, ("x", ScalarExpr.NewCast(Col("L"), LogicalTypes.Int16, true))), atMost)));
        LogicalPlan shared = LogicalPlan.NewShared(1, ranked);
        Assert.False(Leads(LogicalPlan.NewUnion(LogicalPlan.NewFilter(shared, atMost), shared, true)));
        // Also with a window of a row's own value, which gathers nothing itself; and where the rows are numbered.
        (string, ScalarExpr)[] own = [("I", Over(Col("I"), by)), ("r", r)];
        Assert.False(Leads(LogicalPlan.NewUnion(LogicalPlan.NewFilter(Project(shared, own), atMost), Project(shared, ("I", Col("I")), ("r", r)), true)));
        Assert.False(Leads(LogicalPlan.NewUnion(LogicalPlan.NewFilter(shared, Bin(BinaryOp.LtEq, Over(r, by), three)), shared, true)));
        Assert.False(Leads(LogicalPlan.NewFilter(Project(LogicalPlan.NewWithRowIndex(ranked, "n", FSharpOption<uint>.None), [.. own, ("n", Col("n"))]), atMost)));
        Assert.True(Leads(LogicalPlan.NewFilter(Project(ranked, own), atMost)));

        static bool Leads(LogicalPlan plan) => Kaminari.Inazuma.Binding.PlanBinder.Bind(plan, [SourceBinding.NewTable(NoRows)]).Stages.SelectMany(static s => s.Pipelines).SelectMany(static p => p.Steps).Any(static s => s is LeadingStep);
    }

    /// <summary>The first rows of partitions of many rows, by one thread and by several, are those of a plan that leaves none out before.</summary>
    [Theory]
    [InlineData(1, 3)]
    [InlineData(1, 5000)]
    [InlineData(40, 1)]
    [InlineData(3000, 2)]
    [InlineData(30_000, 1)]
    public void TheFirstRowsOfManyRows_AreThoseOfAllOfThem(int partitions, int most)
    {
        Random random = new(partitions);
        Row[] rows = [.. Enumerable.Range(0, 40_000).Select(i => new Row(random.Next(partitions), random.Next(9) == 0 ? null : random.Next(1_000_000), null, (uint)i, null, random.Next(20) == 0 ? double.NaN : random.Next(500), null, null, null, null, null, null))];
        ScalarExpr[] by = partitions == 1 ? [] : [Col("I")];
        ScalarExpr number = Fn(ScalarFunction.NewRank(RankMethod.Ordinal, null));
        foreach (ScalarExpr rank in (ScalarExpr[])[Over(Fn(ScalarFunction.NewRank(RankMethod.Min, null)), by, [(Col("L"), false, true)]), Over(number, by, [(Col("L"), true, false)]), Over(number, by, [(Col("D"), true, true), (Col("L"), false, false)]), Over(number, by)])
        {
            (string, ScalarExpr)[] asked = [("U", Col("U")), ("r", rank)];
            ScalarExpr atMost = Bin(BinaryOp.LtEq, Col("r"), Int(most));
            LogicalPlan whole = Project(LogicalPlan.NewFilter(Project(Scan(), [.. asked, ("n", Over(Agg(AggKind.Len, null), by))]), atMost), ("U", Col("U")), ("r", Col("r")));
            List<object?[]> expected = WithRows(new Random(1), rows, source => Tables.Run(whole, source, new(Threads: 1)));
            Assert.NotEmpty(expected);
            foreach (int threads in (int[])[1, 6]) Assert.Equal(expected, WithRows(new Random(1), rows, source => Tables.Run(LogicalPlan.NewFilter(Project(Scan(), asked), atMost), source, new(Threads: threads, MorselRows: 4096))));
        }
    }

    /// <summary>The first rows of a sort by numbers of every kind, whose bound the threads share, are those of the whole sort.</summary>
    [Fact]
    public void TheFirstRowsOfASort_AreThoseOfAllOfIt()
    {
        Random random = new(5);
        Row[] rows = [.. Enumerable.Range(0, 20_000).Select(i => Tables.Random(random, 0.1) with { U = (uint)i })];
        foreach (string key in (string[])["I", "L", "S", "F", "D", "Day", "At", "M", "B", "T"])
        {
            foreach (var (descending, nullsLast) in ((bool, bool)[])[(false, true), (true, false), (true, true)])
            {
                LogicalPlan sorted = LogicalPlan.NewSort(Project(Scan(), ("k", Col(key)), ("U", Col("U"))), ListModule.OfArray([new SortOrder(Col("k"), descending, nullsLast)]));
                List<object?[]> all = WithRows(new Random(1), rows, source => Tables.Run(sorted, source, new(Threads: 6)));
                foreach (var (most, threads) in ((uint, int)[])[(3, 6), (2000, 6), (2000, 1)])
                {
                    List<object?[]> first = WithRows(new Random(1), rows, source => Tables.Run(LogicalPlan.NewLimit(sorted, 0, most), source, new(Threads: threads, MorselRows: 2048)));
                    if (!first.Select(static r => r[1]).SequenceEqual(all.Take((int)most).Select(static r => r[1]))) Assert.Fail($"the first {most} by {key}, {(descending ? "descending" : "ascending")}, nulls {(nullsLast ? "last" : "first")}, {threads} threads");
                }
            }
        }
    }

    /// <summary>
    /// Frames with distances over partitions of many rows, narrow and wider than the part of one whose states are kept apart: as prefix sums and tables
    /// of extremes have them, with one thread and with several.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(100_000)]
    public void FramesOfManyRows_AreWorkedOnInPieces(int partitions)
    {
        int count = partitions == 1 ? 50_000 : 70_000; // pieces of 16384 rows; more groups (some 30,000) than one table takes
        int far = count / 2;
        Random random = new(partitions + 7);
        Row[] rows = [.. Enumerable.Range(0, count).Select(i => new Row(random.Next(2) == 0 ? 0 : random.Next(partitions), random.Next(4) == 0 ? null : random.Next(-50, 1000), random.Next(50) == 0 ? null : (short)(random.Next(3) == 0 ? random.Next(-9000, 9000) : random.Next(100)), (uint)i,
            null, random.Next(5) == 0 ? null : random.Next(-1000, 1000) / 4.0, random.Next(3) == 0 ? null : $"a text of row {random.Next(100, 600)}", null, null, null, null, random.Next(4) == 0 ? null : random.Next(-100, 100) / 2m))];
        (FrameUnit Unit, long? Start, long? Finish)[] frames = [(FrameUnit.Rows, -2, 2), (FrameUnit.Rows, -3000, -5), (FrameUnit.Rows, -far, 30_000), (FrameUnit.Rows, null, 10), (FrameUnit.Rows, 2000, null),
            (FrameUnit.Groups, -1, 1), (FrameUnit.Groups, -40, 40), (FrameUnit.Groups, null, 3), (FrameUnit.Range, -3, 3), (FrameUnit.Range, -2000, -1), (FrameUnit.Range, null, -5), (FrameUnit.Range, 70_000, 80_000)];
        ScalarExpr[] of = [Agg(AggKind.Len, null), Agg(AggKind.SumOrNull, Col("L")), Agg(AggKind.Sum, Col("M")), Agg(AggKind.Mean, Col("D")), Agg(AggKind.Max, Col("L")), Agg(AggKind.Min, Col("T")), Agg(AggKind.First, Col("U")), Agg(AggKind.LastNonNull, Col("L")), Agg(AggKind.Count, Col("L"))];
        // Descending, nulls first; rows are told apart by their number.
        (string, ScalarExpr)[] functions = [.. frames.SelectMany(f => of.Select(e => Over(e, [Col("I")], f.Unit.IsRows ? [(Col("S"), true, false), (Col("U"), false, false)] : [(Col("S"), true, false)], Between(f.Unit, f.Start, f.Finish)))).Select(static (f, i) => ($"w{i}", f))];
        List<object?[]> alone = WithRows(new Random(1), rows, source => Tables.Run(Project(Scan(), functions), source, new(Threads: 1)));
        // (Compared as they are read: two times so many values would be a gigabyte.)
        int compared = WithRows(new Random(1), rows, source => Tables.Each(Project(Scan(), functions), source, new(Threads: 6), (i, row) =>
        {
            for (int f = 0; f < functions.Length; f++)
                if (!Equals(alone[i][f], row[f])) Assert.Fail($"row {i}: {row[f] ?? "null"}, not {alone[i][f] ?? "null"}: {IrOps.Format(functions[f].Item2)}");
        }));
        Assert.Equal(count, compared);
        foreach (var partition in rows.GroupBy(static r => r.I))
        {
            Row[] own = [.. partition.OrderBy(static r => r.S is null ? 0 : 1).ThenByDescending(static r => r.S).ThenBy(static r => r.U)];
            int n = own.Length;
            int[] group = new int[n];
            for (int i = 1; i < n; i++) group[i] = group[i - 1] + (own[i].S == own[i - 1].S ? 0 : 1);
            int nulls = own.Count(static r => r.S is null);
            int[] keys = [.. own.Skip(nulls).Select(static r => -r.S!.Value)];
            long[] sums = new long[n + 1];
            decimal[] totals = new decimal[n + 1];
            double[] reals = new double[n + 1];
            int[] counts = new int[n + 1], realCounts = new int[n + 1], lastValue = new int[n + 1];
            lastValue[0] = -1;
            for (int i = 0; i < n; i++)
            {
                (sums[i + 1], totals[i + 1], reals[i + 1]) = (sums[i] + (own[i].L ?? 0), totals[i] + (own[i].M ?? 0), reals[i] + (own[i].D ?? 0));
                (counts[i + 1], realCounts[i + 1], lastValue[i + 1]) = (counts[i] + (own[i].L is null ? 0 : 1), realCounts[i] + (own[i].D is null ? 0 : 1), own[i].L is null ? lastValue[i] : i);
            }
            Func<int, int, long?> greatest = Greatest([.. own.Select(static r => r.L)]), least = Greatest([.. own.Select(static r => r.T is null ? (long?)null : -long.Parse(r.T.AsSpan(14)))]);
            for (int f = 0; f < frames.Length; f++)
            {
                var (unit, start, finish) = frames[f];
                for (int i = 0; i < n; i++)
                {
                    int low = start is null ? 0 : unit.IsRows ? (int)Math.Clamp(i + start.Value, 0, n) : unit.IsGroups ? First(group, group[i] + start.Value) : own[i].S is null ? 0 : nulls + First(keys, keys[i - nulls] + start.Value);
                    int high = finish is null ? n : unit.IsRows ? (int)Math.Clamp(i + finish.Value + 1, 0, n) : unit.IsGroups ? First(group, group[i] + finish.Value + 1) : own[i].S is null ? nulls : nulls + First(keys, keys[i - nulls] + finish.Value + 1);
                    high = Math.Max(low, high);
                    object?[] row = alone[(int)own[i].U!.Value];
                    int at = f * of.Length;
                    bool any = counts[high] > counts[low];
                    object?[] expected = [(uint)(high - low), any ? sums[high] - sums[low] : null, totals[high] - totals[low], realCounts[high] > realCounts[low] ? (reals[high] - reals[low]) / (realCounts[high] - realCounts[low]) : null,
                        greatest(low, high), least(low, high) is { } text ? $"a text of row {-text}" : null, unit.IsRows ? low < high ? own[low].U : null : row[at + 6], any && unit.IsRows ? own[lastValue[high]].L : any ? row[at + 7] : null, (uint)(counts[high] - counts[low])];
                    for (int e = 0; e < of.Length; e++)
                        if (!Equals(expected[e], row[at + e])) Assert.Fail($"{row[at + e] ?? "null"}, not {expected[e] ?? "null"}, at {i} of {n}, rows {low} to {high}: {IrOps.Format(functions[at + e].Item2)}");
                    // Which of several peers is the first is open, but it is one of them.
                    if (!unit.IsRows && low < high) Assert.Equal(own[low].S, rows[(int)(uint)row[at + 6]!].S);
                }
            }
        }

        // The first place whose number is not below another.
        static int First(int[] ascending, long bound)
        {
            int low = 0;
            for (int high = ascending.Length; low < high;)
            {
                int middle = (low + high) / 2;
                if (ascending[middle] < bound) low = middle + 1;
                else high = middle;
            }
            return low;
        }

        // The greatest of a run of values, by those of runs of 1, 2, 4, ... of them.
        static Func<int, int, long?> Greatest(long?[] values)
        {
            List<long?[]> runs = [values];
            for (int length = 2; length <= values.Length; length *= 2)
            {
                long?[] half = runs[^1];
                runs.Add([.. Enumerable.Range(0, values.Length - length + 1).Select(i => Max(half[i], half[i + length / 2]))]);
            }
            return (low, high) => low == high ? null : runs[System.Numerics.BitOperations.Log2((uint)(high - low))] is var level ? Max(level[low], level[high - (1 << System.Numerics.BitOperations.Log2((uint)(high - low)))]) : null;

            static long? Max(long? a, long? b) => a is null || b > a ? b : a;
        }
    }

    [Fact]
    public void AFrameOfValues_EndsWhereItsKeyDoes()
    {
        static Row Of(long? l, uint? u, int i = 1, decimal? m = null) => new(i, l, null, u, null, null, null, null, null, null, null, m);
        List<object?[]> Run(Row[] rows, ScalarExpr key, bool descending, long? start, long? finish, ScalarExpr[]? by = null) =>
            WithRows(new Random(3), rows, source => Tables.Run(Project(Scan(), ("n", Over(Agg(AggKind.Len, null), by ?? [], [(key, descending, true)], Between(FrameUnit.Range, start, finish)))), source));
        // A key and a distance do not wrap: nothing is behind the last value there is, nor within reach of it from far away.
        Row[] ends = [Of(long.MinValue, 0), Of(long.MaxValue, uint.MaxValue), Of(null, null), Of(0, 7), Of(long.MaxValue - 1, 8)];
        foreach (bool descending in (bool[])[false, true])
        {
            Assert.Equal([1u, 2u, 1u, 1u, 2u], Run(ends, Col("L"), descending, -1, 1).Select(static r => r[0]));
            Assert.Equal(descending ? [0u, 1u, 1u, 0u, 0u] : [0u, 0u, 1u, 0u, 1u], Run(ends, Col("L"), descending, 1, 5).Select(static r => r[0]));
            Assert.Equal([4u, 4u, 1u, 4u, 4u], Run(ends, ScalarExpr.NewCast(Col("U"), LogicalTypes.UInt64, false), descending, long.MinValue, long.MaxValue).Select(static r => r[0]));
        }
        Assert.Equal([1u, 3u, 1u, 4u, 3u], Run(ends, Col("L"), false, long.MinValue, long.MaxValue).Select(static r => r[0]));
        // Past the last value only the nulls behind it are left.
        Assert.Equal([1u, 3u, 1u, 2u, 2u], Run(ends, Col("L"), true, long.MaxValue, null).Select(static r => r[0]));
        // The key of the partitions is still the frame's: a null holds the nulls at any distance.
        Row[] same = [Of(5, 1), Of(5, 1), Of(null, 1), Of(null, 1), Of(null, 1)];
        Assert.Equal([0u, 0u, 3u, 3u, 3u], Run(same, Col("L"), false, 1, 2, [Col("L")]).Select(static r => r[0]));
        Assert.Equal([2u, 2u, 3u, 3u, 3u], Run(same, Col("L"), false, -1, 2, [Col("L")]).Select(static r => r[0]));
        // Literals as keys.
        Assert.Equal([0u, 0u, 0u, 0u, 0u], Run(same, Int(3), false, 1, 2).Select(static r => r[0]));
        Assert.Equal([5u, 5u, 5u, 5u, 5u], Run(same, Lit(LiteralValue.NewNull(LogicalTypes.Int32)), false, 1, 2).Select(static r => r[0]));
    }

    /// <summary>Each function in its own column, and only what is read is worked out; equal ones once, and in one stage where none reads another.</summary>
    [Fact]
    public void WindowsShareAStage_AndOnlyThoseReadAreThere()
    {
        ScalarExpr sum = Over(Agg(AggKind.Sum, Col("L")), [Col("I")]), number = Over(Fn(ScalarFunction.CumCount, Flag(true), Flag(false)), [Col("I")]);
        LogicalPlan plan = Project(WithColumns(Scan(), ("s", sum), ("n", number), ("unread", Over(Agg(AggKind.Max, Col("D")), [Col("T")]))), ("x", Bin(BinaryOp.Add, Col("s"), sum)), ("n", Col("n")));
        var (stages, _) = Kaminari.Inazuma.Binding.PlanBinder.Bind(plan, [SourceBinding.NewTable(NoRows)]);
        Assert.Equal(3, stages.Length);
        Assert.Equal(["I", "L"], stages[0].Pipelines.Single().Columns.Select(static c => c.Name).Order());
        // A window that reads another one's values comes a stage later.
        plan = Project(Scan(), ("x", Over(Agg(AggKind.Max, Over(Agg(AggKind.Sum, Col("L")), [Col("I")])), [Col("S")])), ("y", number));
        Assert.Equal(3, Kaminari.Inazuma.Binding.PlanBinder.Bind(plan, [SourceBinding.NewTable(NoRows)]).Stages.Length);
    }

    [Fact]
    public void WindowsStand_WhereOtherExpressionsDo()
    {
        static Row Of(int i, long? l, string t) => new(i, l, null, null, null, null, t, null, null, null, null, null);
        Row[] rows = [Of(1, 10, "a"), Of(2, 20, "b"), Of(3, null, "a"), Of(4, 30, "b"), Of(5, 50, "a")];
        List<object?[]> Run(LogicalPlan plan) => WithRows(new Random(3), rows, source => Tables.Run(plan, source));
        ScalarExpr sum = Over(Agg(AggKind.Sum, Col("L")), [Col("T")]), len = Agg(AggKind.Len, null);
        // Beside a value of each row an aggregate is of all rows.
        Assert.Equal([[1, 5u], [2, 5u], [3, 5u], [4, 5u], [5, 5u]], Run(Project(Scan(), ("i", Col("I")), ("n", len))));
        // The argument of an aggregate, a sort key, a group key.
        Assert.Equal([[60L]], Run(Project(Scan(), ("m", Agg(AggKind.Max, sum)))));
        // So is one of each value once, made of the list of them: a window and an aggregate over it come a stage later.
        ScalarExpr middle = Over(Agg(AggKind.Median, Col("L"), distinct: true), [Col("T")]);
        Assert.Equal([[30d]], Run(Project(Scan(), ("m", Agg(AggKind.Max, middle)))));
        Assert.Equal([[1, 90d], [2, 50d], [3, 90d], [4, 50d], [5, 90d]], Run(Project(Scan(), ("i", Col("I")), ("s", Over(Agg(AggKind.Sum, middle), [Col("T")])))));
        Assert.Equal([1, 3, 5, 2, 4], Run(Project(Sort(Scan(), (sum, true, false)), ("i", Col("I")))).Select(static r => r[0]));
        Assert.Equal([[60L, 3u], [50L, 2u]], Run(GroupBy(Scan(), [("s", sum)], [("n", len)])));
        // The filter's windows see all of its rows, also those another part of it drops.
        ScalarExpr both = Bin(BinaryOp.And, Bin(BinaryOp.Gt, Col("I"), Int(3)), Bin(BinaryOp.Eq, len, Lit(LiteralValue.NewUInt32(5))));
        Assert.Equal([4, 5], Run(LogicalPlan.NewFilter(Scan(), both)).Select(static r => r[0]));
        // A window of a value of the row itself is that value, also as another one's key.
        Assert.Equal([60L, 50L, 60L, 50L, 60L], Run(Project(Scan(), ("s", Over(Agg(AggKind.Sum, Col("L")), [Over(Col("T"), [])])))).Select(static r => r[0]));
        // Under a limit, and numbered: rows are as they came.
        Assert.Equal([[7u, 2, 50L], [8u, 3, 60L]], Run(Project(LogicalPlan.NewWithRowIndex(LogicalPlan.NewLimit(WithColumns(Scan(), ("s", sum)), 1, 2), "#", FSharpOption<uint>.Some(7)), ("#", Col("#")), ("i", Col("I")), ("s", Col("s")))));
    }

    [Fact]
    public void ARunningTotalBeyond38Digits_Fails()
    {
        Int128 most = Int128.Parse("99999999999999999999999999999999999999");
        ScalarExpr[] by = [Col("g")];
        ScalarExpr running = Over(Agg(AggKind.SumOrNull, Col("v")), by, null, Between(FrameUnit.Rows, null, 0)), all = Over(Agg(AggKind.SumOrNull, Col("v")), by);
        foreach (int threads in (int[])[1, 4])
        {
            // The whole one counts, not the sums on the way to it.
            (int, Int128?)[] back = [(1, most), (2, 5), (1, 1), (1, -1), (2, null)];
            Assert.Equal([5m, 5m], OverDecimals([(2, 5), (2, null)], scan => Project(scan, ("w", running)), threads: threads).Select(static r => r[0]));
            foreach (ScalarExpr window in (ScalarExpr[])[running, Over(Fn(ScalarFunction.CumSum, Col("v"), Flag(false)), by)])
                Assert.StartsWith("A total has more than the 38 digits a decimal holds: ", Assert.Throws<OverflowException>(() => OverDecimals(back, scan => Project(scan, ("w", window)), threads: threads)).Message);
            Assert.Throws<OverflowException>(() => OverDecimals([.. back, (1, 1)], scan => Project(scan, ("w", all)), threads: threads));
            // A frame's total counts, not that of the rows it is put together of: here one that leaves 128 bits.
            ScalarExpr Framed(long? start, long? finish) => Over(Agg(AggKind.Sum, Col("v")), by, null, Between(FrameUnit.Rows, start, finish));
            (int, Int128?)[] high = [(1, most), (1, most), (1, 1 - most), (1, -most)];
            Assert.Equal([1m, 1m, 1m, 1m], OverDecimals(high, scan => Project(scan, ("w", Framed(null, 5))), threads: threads).Select(static r => r[0]));
            Assert.Equal([1m, 1m, 0m, -1m], OverDecimals([(1, 1), (1, 0), (1, 1), (1, -1)], scan => Project(scan, ("w", Framed(0, 1))), threads: threads).Select(static r => r[0]));
            Assert.Throws<OverflowException>(() => OverDecimals(high, scan => Project(scan, ("w", Framed(-1, 0))), threads: threads));
        }
    }

    /// <summary>What a cancelled query is at in the middle of its windows is not worked through.</summary>
    [Fact]
    public void WindowsStop_OnceNoOneWantsThem()
    {
        WindowSink sink = new([], [new([], [])], [new(WindowKind.Rank, new(AggKind.Len, -1, NullType.Default, 0, UInt32Type.Default, Int(0)), 0) { Tied = Kaminari.Sazanami.Windowing.TiedRanks.Ordinal }]);
        foreach (bool stopped in (bool[])[false, true])
        {
            using IGathering gathering = sink.Start();
            gathering.Append([], 100, new());
            StopFlag stop = new();
            if (stopped) stop.Set();
            using IRowBlocks? rows = gathering.Finish(2, stop);
            Assert.Equal(stopped, rows is null);
        }
    }

    [Fact]
    public void AWindowNotSupported_IsNamedWhole()
    {
        string[] Parts(ScalarExpr e) => [.. Assert.Throws<UnsupportedPlanException>(() => CompiledQuery.Create(Project(Scan(), ("x", e)), [SourceBinding.NewTable(NoRows)])).Parts];
        (ScalarExpr, bool, bool)[] order = [(Col("L"), false, false)];
        Assert.Equal(["Project: BitAnd(DISTINCT col(\"L\")) OVER ( PARTITION BY col(\"I\") ORDER BY col(\"L\") ASC ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)"], Parts(Bin(BinaryOp.Add, Over(Agg(AggKind.BitAnd, Col("L"), true), [Col("I")], order, Between(FrameUnit.Rows, -2, 0)), Col("L"))));
        Assert.Contains("OVER", Assert.Single(Parts(Over(Agg(AggKind.BitAnd, Col("L"), true), [Col("I")], order, Between(FrameUnit.Rows, 0, null)))));
        Assert.Contains("rank", Assert.Single(Parts(Fn(ScalarFunction.NewRank(RankMethod.Random, null)))));
        Assert.Contains("cum_prod", Assert.Single(Parts(Over(Fn(ScalarFunction.CumProd, Col("L"), Flag(false)), []))));
        // Distances of a key without any, of several keys; a rolling aggregate by something else than the window's order.
        foreach (string key in (string[])["T", "D", "B"]) Assert.Contains("RANGE BETWEEN 1 PRECEDING", Assert.Single(Parts(Over(Agg(AggKind.Len, null), [], [(Col(key), false, false)], Between(FrameUnit.Range, -1, 0)))));
        Assert.Contains("RANGE BETWEEN 1 PRECEDING", Assert.Single(Parts(Over(Agg(AggKind.Len, null), [], [.. order, (Col("I"), false, false)], Between(FrameUnit.Range, -1, 0)))));
        ScalarExpr rolling = Fn(ScalarFunction.NewRollingWindow(-2, 2), Agg(AggKind.Len, null), Col("I"));
        Assert.Contains("rolling_window", Assert.Single(Parts(Over(rolling, [], order))));
        Assert.Contains("rolling_window", Assert.Single(Parts(rolling)));
        Assert.Contains("cum_sum", Assert.Single(Parts(Over(Fn(ScalarFunction.NewRollingWindow(-2, 2), Fn(ScalarFunction.CumSum, Col("L"), Flag(false)), Col("L")), [], order))));
        // Of a window around a window, the one that is not supported, in the plan's own columns.
        Assert.Contains("cum_prod(Sum(col(\"L\")) OVER ( PARTITION BY col(\"I\"))", Assert.Single(Parts(Over(Fn(ScalarFunction.CumProd, Over(Agg(AggKind.Sum, Col("L")), [Col("I")]), Flag(false)), []))));
        // What a window reads is named alone.
        Assert.Contains("no_such_function", Assert.Single(Parts(Over(Agg(AggKind.Max, ScalarExpr.NewFunction(ScalarFunction.NewCustom("no_such_function"), ListModule.OfArray([Col("T")]), LogicalTypes.String)), []))));
    }

    /// <summary>A column that a window goes by is kept as such, not with the columns it is made of.</summary>
    [Fact]
    public void AKeyThatIsAskedForToo_IsKeptOnce() => WithRows(new Random(1), [.. Enumerable.Range(0, 300).Select(static i => new Row(i % 7, i, null, null, null, null, null, null, null, null, null, null))], source =>
    {
        ScalarExpr key = Bin(BinaryOp.Add, Col("I"), Col("I"));
        LogicalPlan plan = Project(Scan(), ("k", key), ("n", Over(AggregateTests.Agg(AggKind.Max, Col("L")), [key])), ("twice", Bin(BinaryOp.Add, key, Int(1))));
        Assert.Equal(Enumerable.Range(0, 300).Select(static i => $"{i % 7 * 2} {299 - (299 - i % 7) % 7} {i % 7 * 2 + 1}"), Tables.Run(plan, source, new(Threads: 2, BlockRows: 64, MorselRows: 128)).Select(static r => $"{r[0]} {r[1]} {r[2]}"));
        LogicalPlan alone = Project(Scan(), ("k", key), ("n", Over(AggregateTests.Agg(AggKind.Max, Col("L")), [key])));
        Assert.Equal(2, GraphTests.StagesOf(alone).Select(static s => s.Sink).OfType<WindowSink>().Single().Inputs.Length);
        return 0;
    });
}
