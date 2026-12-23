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

namespace Inazuma.Tests;

// Windows, ranks, shifts and cumulative functions: in the random plans, and alone.
public sealed partial class PlanTests
{
    private static ScalarExpr Fn(ScalarFunction f, params ScalarExpr[] args) => ScalarExpr.NewFunction(f, ListModule.OfArray(args), LogicalType.Unknown);

    private static ScalarExpr Over(ScalarExpr e, ScalarExpr[] partitionBy, (ScalarExpr Key, bool Descending, bool NullsLast)[]? orderBy = null, WindowFrame? frame = null) =>
        ScalarExpr.NewWindow(e, ListModule.OfArray(partitionBy), ListModule.OfSeq((orderBy ?? []).Select(static o => new SortOrder(o.Key, o.Descending, o.NullsLast))), frame ?? WindowFrame.Partition);

    private static WindowFrame Between(FrameUnit unit, long? start, long? finish) => WindowFrame.NewBetween(unit,
        start is { } s ? FSharpOption<long>.Some(s) : FSharpOption<long>.None, finish is { } f ? FSharpOption<long>.Some(f) : FSharpOption<long>.None);

    private static ScalarExpr Flag(bool value) => Lit(LiteralValue.NewBool(value));

    // ---------------------------------------------------------------------------------------------------------------
    // The model: every row looks through its partition for itself

    /// <summary>Where a row is in its partition: its place, the first and the last one of its frame, those of the rows tied with it, and how many runs of tied rows end before those.</summary>
    private readonly record struct Place(int At, int Low, int High, int First, int Last, int Runs);

    /// <summary>What a function gives a row of its partition's rows in order.</summary>
    private delegate object? WindowValue(List<object?[]> rows, Place place);

    private static (LogicalPlan, Model) WithWindows(Random random, LogicalPlan plan, Model model, RandomExpressions expressions, int depth)
    {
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
            var (function, frame, value, byValue) = RandomWindow(random, model, expressions, depth, orders.Length > 0);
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

    private static object?[] Evaluated(Model model, ScalarExpr[] keys, (ScalarExpr Key, bool Descending, bool NullsLast)[] orders, WindowFrame frame, WindowValue value)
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
                    if (b.start is not null) low = b.unit.IsRows ? i : first;
                    if (b.finish is not null) high = b.unit.IsRows ? i : last;
                }
                values[rows[i].Index] = value(all, new(i, low, high, first, last, runs));
            }
        }
        return values;
    }

    /// <summary>A function of a window, its frame and its values; where it ranks a value of the row, that is what the rows are ordered by.</summary>
    private static (ScalarExpr, WindowFrame, WindowValue, (ScalarExpr Key, bool Descending)?) RandomWindow(Random random, Model model, RandomExpressions expressions, int depth, bool ordered)
    {
        LogicalSchema schema = SchemaOf(model);
        ScalarExpr any = expressions.Of(model.Columns, depth);
        object? Of(ScalarExpr e, object?[] row) => IrEvaluator.Eval(e, model.At(row));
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
                    if (byValue && Of(any, rows[place.At]) is null) return null;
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
                    int at = place.At;
                    List<object> values = [.. (back && what != 5 ? rows.Skip(at) : rows.Take(at + 1)).Select(r => Of(over, r)).OfType<object>()];
                    if (what == 0) return (uint)values.Count;
                    if (what == 5) return values.LastOrDefault();
                    if (Of(over, rows[at]) is null) return null;
                    if (what == 1) return values.Aggregate(0L, static (total, v) => unchecked(total + (long)v));
                    if (what == 4) return (uint)values.Count(static v => v is true);
                    // NaN only while there is nothing else.
                    if (values.Any(static v => !IrEvaluator.IsNaN(v))) values.RemoveAll(IrEvaluator.IsNaN);
                    values.Sort(static (a, b) => Order(a, b));
                    return what == 2 ? values[0] : values[^1];
                }, null);
            }
            case 8 or 9:
            {
                bool nonNull = random.Next(2) == 0;
                int offset = random.Next(-3, 4);
                return (Fn(nonNull ? ScalarFunction.ShiftNonNull : ScalarFunction.Shift, any, Lit(LiteralValue.NewInt64(offset))), WindowFrame.Partition, (rows, place) =>
                {
                    int at = place.At;
                    if (offset == 0) return Of(any, rows[at]);
                    if (!nonNull) return at - offset >= 0 && at - offset < rows.Count ? Of(any, rows[at - offset]) : null;
                    IEnumerable<object> values = (offset > 0 ? rows.Take(at).Reverse() : rows.Skip(at + 1)).Select(r => Of(any, r)).OfType<object>();
                    return values.Skip(Math.Abs(offset) - 1).FirstOrDefault();
                }, null);
            }
            default:
            {
                var (aggregate, value) = RandomAggregate(random, model, expressions, depth);
                FrameUnit unit = random.Next(model.InOrder ? 3 : 2) switch { 0 => FrameUnit.Groups, 1 => FrameUnit.Range, _ => FrameUnit.Rows };
                bool distinct = aggregate is ScalarExpr.Aggregation { isDistinct: true } || aggregate is ScalarExpr.Function;
                WindowFrame frame = random.Next(4) switch { 1 when !distinct => Between(unit, null, 0), 2 when !distinct => Between(unit, 0, null), 3 => Between(unit, null, null), _ => WindowFrame.Partition };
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
    [InlineData(3)]
    [InlineData(100_000)]
    public void PartitionsOfManyRows_AreWorkedOnInPieces(int partitions)
    {
        const int Count = 140_000; // three pieces
        Random random = new(partitions);
        // One partition holds half of the rows; the order leaves some runs of tied rows longer than a piece.
        Row[] rows = [.. Enumerable.Range(0, Count).Select(i => new Row(random.Next(2) == 0 ? 0 : random.Next(partitions), random.Next(4) == 0 ? null : random.Next(-50, 1000), (short)(random.Next(3) == 0 ? random.Next(100) : 7), (uint)i,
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
        foreach (long offset in (long[])[1, -1, 70_000, -70_000, long.MaxValue, long.MinValue + 1])
            foreach (ScalarFunction f in (ScalarFunction[])[ScalarFunction.Shift, ScalarFunction.ShiftNonNull]) functions.Add(Over(Fn(f, Col("T"), n(offset)), by, one));
        functions.Add(Over(Fn(ScalarFunction.ForwardFill, Col("L")), by));
        functions.AddRange([Over(Agg(AggKind.Sum, Col("L")), by), Over(Agg(AggKind.Count, Col("T"), true), by), Over(Agg(AggKind.Last, Col("U")), by), Over(Agg(AggKind.Sum, Col("L")), []), Over(Agg(AggKind.SumOrNull, Col("L")), [], one, Between(FrameUnit.Rows, null, 0))]);
        List<object?[]> alone = WithRows(new Random(1), rows, source => Tables.Run(Project(Scan(), [.. functions.Select(static (f, i) => ($"w{i}", f))]), source, new(Threads: 1)));
        List<object?[]> several = WithRows(new Random(1), rows, source => Tables.Run(Project(Scan(), [.. functions.Select(static (f, i) => ($"w{i}", f))]), source, new(Threads: 6)));
        for (int i = 0; i < Count; i++)
        {
            for (int f = 0; f < functions.Count; f++)
                if (!Equals(alone[i][f], several[i][f])) Assert.Fail($"row {i}: {several[i][f] ?? "null"}, not {alone[i][f] ?? "null"}: {IrOps.Format(functions[f])}");
        }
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
        Assert.Equal(["Project: Sum(col(\"L\")) OVER ( PARTITION BY col(\"I\") ORDER BY col(\"L\") ASC ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)"], Parts(Bin(BinaryOp.Add, Over(Agg(AggKind.Sum, Col("L")), [Col("I")], order, Between(FrameUnit.Rows, -2, 0)), Col("L"))));
        Assert.Contains("Median(", Assert.Single(Parts(Over(Agg(AggKind.Median, Col("L")), [Col("I")]))));
        Assert.Contains("OVER", Assert.Single(Parts(Over(Agg(AggKind.Count, Col("L"), true), [Col("I")], order, Between(FrameUnit.Rows, null, 0)))));
        Assert.Contains("rank", Assert.Single(Parts(Fn(ScalarFunction.NewRank(RankMethod.Random, null)))));
        Assert.Contains("cum_prod", Assert.Single(Parts(Over(Fn(ScalarFunction.CumProd, Col("L"), Flag(false)), []))));
        // Of a window around a window, the one that is not supported, in the plan's own columns.
        Assert.Contains("cum_prod(Sum(col(\"L\")) OVER ( PARTITION BY col(\"I\"))", Assert.Single(Parts(Over(Fn(ScalarFunction.CumProd, Over(Agg(AggKind.Sum, Col("L")), [Col("I")]), Flag(false)), []))));
        // What a window reads is named alone.
        Assert.Contains("to_upper", Assert.Single(Parts(Over(Agg(AggKind.Max, ScalarExpr.NewFunction(ScalarFunction.ToUpper, ListModule.OfArray([Col("T")]), LogicalTypes.String)), []))));
    }
}
