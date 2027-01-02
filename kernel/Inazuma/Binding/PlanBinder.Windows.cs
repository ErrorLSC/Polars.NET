using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Ordering;
using Kaminari.Sazanami.Windowing;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Binding;

// Expressions that read other rows than their own (windows, ranks, cumulative functions, aggregates beside a row's values): each such
// function becomes a column of a sink that has all rows, and what is around it is computed behind that.
internal sealed partial class PlanBinder
{
    /// <summary>What the columns of such functions stand for, by name: for messages.</summary>
    private readonly Dictionary<string, ScalarExpr> _windows = [];

    /// <summary>The windows and functions one sink computes.</summary>
    private sealed class WindowRound
    {
        public List<WindowOrder> Orders { get; } = [];

        public List<(WindowFunction Function, string Name)> Functions { get; } = [];

        public bool Failed { get; set; }

        /// <summary>The number of an order of rows, one of them each.</summary>
        public int Add(WindowOrder order)
        {
            int known = Orders.FindIndex(o => o.PartitionBy.SequenceEqual(order.PartitionBy) && o.OrderBy.SequenceEqual(order.OrderBy));
            if (known >= 0) return known;
            Orders.Add(order);
            return Orders.Count - 1;
        }
    }

    /// <summary>The window a function stands in: the rows it reads.</summary>
    private sealed record Around(FSharpList<ScalarExpr> PartitionBy, FSharpList<SortOrder> OrderBy, WindowFrame Frame)
    {
        /// <summary>Of a function in none: all rows as they come.</summary>
        public static Around None { get; } = new(ListModule.Empty<ScalarExpr>(), ListModule.Empty<SortOrder>(), WindowFrame.Partition);

        public ScalarExpr Of(ScalarExpr e) => ScalarExpr.NewWindow(e, PartitionBy, OrderBy, Frame);
    }

    /// <summary>Whether an expression reads rows other than its own.</summary>
    private static bool ReadsOtherRows(ScalarExpr e) =>
        e is ScalarExpr.Window or ScalarExpr.Aggregation or ScalarExpr.Udf { invoker.IsScan: true } || e is ScalarExpr.Function { func: var f } && ScalarExprOps.isFrameFunction(f) || OfRow(e).Any(ReadsOtherRows);

    /// <summary>
    /// The rows with a column for every function of other rows in <paramref name="expressions"/>, behind the columns there were, and the
    /// expressions reading those; null for one that is not supported (noted). The rows are as they were where there is none.
    /// </summary>
    private (Bound Rows, ScalarExpr?[] Expressions) Windowed(Bound rows, IReadOnlyList<ScalarExpr> expressions, string node)
    {
        ScalarExpr?[] left = [.. expressions];
        // What is asked for and a window goes by as well is worked out before it, and kept once: not what it is made of beside it, to be worked out again behind.
        foreach (ScalarExpr key in left.OfType<ScalarExpr>().SelectMany(KeysOf).Distinct().ToList())
        {
            if (key is ScalarExpr.Column or ScalarExpr.Literal || ReadsOtherRows(key) || !left.Any(key.Equals) || BindOrNone(rows, key, node) is not (>= 0 and var register)) continue;
            string name = $"\0key {register}";
            rows = rows with { Scope = new([.. rows.Scope.Columns, (name, register, (string?)null)]) };
            for (int e = 0; e < left.Length; e++) left[e] = key.Equals(left[e]) ? ScalarExpr.NewColumn(name) : left[e];
        }
        // The innermost ones first: those around them read their values in the next round.
        while (left.OfType<ScalarExpr>().Any(ReadsOtherRows))
        {
            WindowRound round = new();
            for (int e = 0; e < left.Length; e++)
            {
                if (left[e] is not { } expression || !ReadsOtherRows(expression)) continue;
                round.Failed = false;
                ScalarExpr taken = Taken(expression, Around.None, rows, round, node);
                left[e] = round.Failed ? null : taken;
            }
            if (round.Functions.Count == 0) continue; // windows of a value of the row itself, or refused ones
            Bound next = Behind(rows, new WindowSink(Columns(rows), [.. round.Orders], [.. round.Functions.Select(static f => f.Function)]));
            next.Draft.OwnsWindows = true;
            rows = next with { Scope = new([.. next.Scope.Columns, .. round.Functions.Select(f => (f.Name, next.Draft.Read(next.Expressions.Column(f.Function)), (string?)null))]) };
        }
        return (rows, left);
    }

    // What the windows of an expression are partitioned and ordered by.
    private static IEnumerable<ScalarExpr> KeysOf(ScalarExpr e) => e is ScalarExpr.Window w
        ? [.. w.partitionBy, .. w.orderBy.Select(static o => o.Expr), .. KeysOf(w.expr)]
        : OfRow(e).SelectMany(KeysOf);

    // The expression with the functions that read no other such function's value as columns.
    private ScalarExpr Taken(ScalarExpr e, Around around, Bound rows, WindowRound round, string node)
    {
        switch (e)
        {
            case ScalarExpr.Window w when w.partitionBy.Concat(w.orderBy.Select(static o => o.Expr)).Any(ReadsOtherRows):
                return ScalarExpr.NewWindow(w.expr, ListModule.OfSeq(w.partitionBy.Select(Alone)),
                    ListModule.OfSeq(w.orderBy.Select(o => new SortOrder(Alone(o.Expr), o.Descending, o.NullsLast))), w.frame);
            case ScalarExpr.Window w:
            {
                ScalarExpr inner = Taken(w.expr, new(w.partitionBy, w.orderBy, w.frame), rows, round, node);
                return ReadsOtherRows(inner) ? ScalarExpr.NewWindow(inner, w.partitionBy, w.orderBy, w.frame) : inner;
            }
            case ScalarExpr.Function { func.IsNUnique: true, args: [var values], returnType: var type }:
                return DistinctCount(values, type, count => Taken(count, around, rows, round, node));
            case ScalarExpr.Function { func: ScalarFunction.RollingWindow rolling, args: [var value, var index] } when !ReadsOtherRows(index):
            {
                // The frame of values from behind `offset` on, `length` of them, of the window's key.
                if (!around.Frame.IsPartition || around.OrderBy is not [{ Descending: false, Expr: var key }] || !key.Equals(index) || rolling.offset == long.MaxValue) return Refused();
                long finish = (long)Int128.Clamp((Int128)rolling.offset + rolling.length, long.MinValue, long.MaxValue);
                ScalarExpr inner = Taken(value, around with { Frame = WindowFrame.NewBetween(FrameUnit.Range, FSharpOption<long>.Some(rolling.offset + 1), FSharpOption<long>.Some(finish)) }, rows, round, node);
                return ReadsOtherRows(inner) ? ScalarExpr.NewFunction(rolling, ListModule.OfArray([inner, index]), LogicalType.Unknown) : inner;
            }
            // What is made of the rows of a whole partition as of a group's: a list of them, the value of the row of the least key, an aggregate of some of them.
            case var _ when around.Frame.IsPartition && around.OrderBy.All(static o => o.Expr is ScalarExpr.Literal) && IsOfGroup(e):
                return OfPartition();
            // Of each value once, over the rows from the partition's first on: a value counts in the frames that hold the first row it is in, by the window's order (rows equal in
            // every key by their place, as a frame of rows has them).
            case ScalarExpr.Aggregation { isDistinct: true, expr.Value: var once } distinct when around.Frame is WindowFrame.Between { start: null, finish: not null }
                && (distinct.kind.IsCount || distinct.kind.IsSum || distinct.kind.IsSumOrNull || distinct.kind.IsMean || distinct.kind.IsStd || distinct.kind.IsVar) && !ReadsOtherRows(once) && !HasAggregate(once):
            {
                ScalarExpr place = ScalarExpr.NewWindow(ScalarExpr.NewFunction(ScalarFunction.NewRank(RankMethod.Ordinal, null), ListModule.Empty<ScalarExpr>(), LogicalType.Unknown),
                    ListModule.OfSeq([.. around.PartitionBy, once]), around.OrderBy, WindowFrame.Partition);
                ScalarExpr first = ScalarExpr.NewBinary(BinaryOp.Eq, ScalarExpr.NewCast(place, LogicalTypes.Int64, false), ScalarExpr.NewLiteral(LiteralValue.NewInt64(1)));
                // (A null is one of the values counted.)
                ScalarExpr value = WhereHolds(first, distinct.kind.IsCount ? ScalarExpr.NewLiteral(LiteralValue.NewInt32(1)) : once);
                return Mapped(ScalarExpr.NewAggregation(distinct.kind, FSharpOption<ScalarExpr>.Some(value), false));
            }
            // What goes by all the values of a frame, or by each of them once: of the rows a condition holds for the values of those; what other steps leave is made of the list of them.
            case ScalarExpr.Aggregation { expr.Value: var values } all when !around.Frame.IsPartition && !ReadsOtherRows(values) && !HasAggregate(values) && IsOfAll(all, values):
                return BySteps(values) is not null && Where(values) is null || Stepped(values) is not null ? OfFrame(all, values)
                    : Function(ScalarExpr.NewAggregation(all.kind, FSharpOption<ScalarExpr>.Some(Where(values) is var (kept, holds) ? WhereHolds(holds, kept) : values), false), once: all.isDistinct);
            // The first values of a frame's list in order: none but those are looked at.
            case var _ when !around.Frame.IsPartition && EndsOf(e) is var (ordered, ends) && !ReadsOtherRows(ordered) && !HasAggregate(ordered) && rows.Expressions.TypeOf(ordered, rows.Scope, node) is { } of && OrderedPrefix.CanImage(ValueTypes.ValueType(of)):
                return Function(ScalarExpr.NewAggregation(AggKind.List, FSharpOption<ScalarExpr>.Some(ordered), false), ends: ends);
            // A list of the rows of each frame, or the value of one of them, where some are left out or an order of their own tells which.
            case var _ when OfRows(e) is var (of, some) && !ReadsOtherRows(some.Value) && !HasAggregate(some.Value)
                && (some.Condition is null || !ReadsOtherRows(some.Condition)) && !some.Steps.Any(static s => s.Of.Any(static o => ReadsOtherRows(o.Expr))):
                return Function(of, some);
            case ScalarExpr.Aggregation:
            case ScalarExpr.Function { func: var f } when ScalarExprOps.isFrameFunction(f):
                // An aggregate over aggregates has no rows of its own to read.
                if (ScalarExprOps.children(e).Any(HasAggregate)) return Refused();
                return ScalarExprOps.children(e).Any(ReadsOtherRows) ? Mapped(e) : Function();
            case ScalarExpr.Udf { invoker.IsScan: true }:
                return ScalarExprOps.children(e).Any(ReadsOtherRows) ? Mapped(e) : Function();
            case var _ when ReadsRowsItsOwnWay(e):
                return Refused();
            default:
                return Mapped(e);
        }

        bool IsOfAll(ScalarExpr.Aggregation all, ScalarExpr values) => (all.isDistinct || all.kind.IsMode || all.kind.IsMedian || all.kind.IsQuantile || all.kind.IsMedianDeviation || all.kind.IsCounts)
            && rows.Expressions.TypeOf(values, rows.Scope, node) is { } type
            // (What steps leave is made of a list. A null is one of the values counted once: those a condition leaves out are none.)
            && (all.kind.IsMode || ExpressionBinder.ByItems(all.kind, type) || all.isDistinct && ExpressionBinder.ByValuesOnce(all.kind, type) && (all.kind.IsCount ? BySteps(values) is null : Where(values) is not null || BySteps(values) is null) && Stepped(values) is null) && rows.Expressions.TypeOf(all, rows.Scope, node) is not null;

        ScalarExpr OfFrame(ScalarExpr.Aggregation all, ScalarExpr values)
        {
            Apache.Arrow.Types.IArrowType given = rows.Expressions.TypeOf(all, rows.Scope, node)!;
            ScalarExpr list = Taken(ScalarExpr.NewAggregation(AggKind.List, FSharpOption<ScalarExpr>.Some(values), false), around, rows, round, node);
            if (all.isDistinct) list = ScalarExpr.NewFunction(ScalarFunction.ListUnique, ListModule.OfArray([list]), LogicalTypes.ListOfUnknown);
            return all.kind is AggKind.Mode mode ? ScalarExpr.NewFunction(ScalarFunction.NewListMode(mode.greatest), ListModule.OfArray([list]), LogicalType.NewArrow(given)) : OfItems(all.kind, list, given);
        }

        ScalarExpr Alone(ScalarExpr part) => Taken(part, Around.None, rows, round, node);

        ScalarExpr Mapped(ScalarExpr whole) => MapOfRow(part => Taken(part, around, rows, round, node), whole);

        ScalarExpr Refused()
        {
            round.Failed = true;
            Note($"{node}: {ExactExpressions.Text(Shown())}");
            return e;
        }

        ScalarExpr Shown() => ScalarExprOps.substitute(FuncConvert.FromFunc<string, FSharpOption<ScalarExpr>>(name => _windows.GetValueOrDefault(name) is { } known ? FSharpOption<ScalarExpr>.Some(known) : FSharpOption<ScalarExpr>.None),
            around == Around.None ? e : around.Of(e));

        ScalarExpr Function(ScalarExpr? of = null, ListRows? some = null, bool once = false, FrameEnd? ends = null)
        {
            ExpressionBinder binder = rows.Expressions;
            ScalarExpr shown = Shown();
            int[] partitionBy = PartitionBy();
            bool byDistance = ByDistance(around.Frame);
            var orderBy = around.OrderBy.Where(static o => o.Expr is not ScalarExpr.Literal).Select(o => (Register: byDistance ? binder.BindKey(o.Expr, rows.Scope, node) : Key(o.Expr), Order: new SortKey(o.Descending, !o.NullsLast))).ToArray();
            if (partitionBy.Contains(ExpressionBinder.None) || orderBy.Any(static o => o.Register == ExpressionBinder.None)
                || binder.Window(of ?? e, around.OrderBy, [.. orderBy.Select(static o => o.Register)], around.Frame, shown, rows.Scope, node, some?.Condition,
                    some is null ? [] : [.. some.Steps.Select(s => s with { Of = KeysWhere(some.Condition, s.Of, ordering: s.Kind == RowStepKind.Sort) })], once) is not { } function)
            {
                round.Failed = true;
                return e;
            }
            if (ends is not null) function = function with { Ends = ends };
            // By a value of the rows, whatever their order.
            if (function is { Kind: WindowKind.Rank, Of.Input: >= 0 and var ranked })
                orderBy = [(ranked, new SortKey(((ScalarExpr.Literal)((ScalarExpr.Function)e).args.Tail.Head).value is LiteralValue.Bool { Item: true }, NullsFirst: false))];
            else if (!function.ReadsOrder) orderBy = [];
            // A key says nothing behind an equal one, nor where all rows of a partition have the same: but for its distances.
            orderBy = [.. orderBy.DistinctBy(static o => o.Register).Where(o => function.Frame is { Unit.IsRange: true } || !partitionBy.Contains(o.Register))];
            return Named(function, new([.. partitionBy.Select(r => ColumnOf(rows, r))], [.. orderBy.Select(o => (ColumnOf(rows, o.Register), o.Order))]), shown);
        }

        int[] PartitionBy() => [.. around.PartitionBy.Where(static p => p is not ScalarExpr.Literal).Select(Key).Distinct()];

        int Key(ScalarExpr key) => rows.Expressions.KeyOf(rows.Expressions.BindKey(key, rows.Scope, node), key, rows.Scope, node, typed: false);

        // Whether a frame is told by how far its rows' key is from the row's (which is then computed with, in 128 bits where it is a decimal).
        static bool ByDistance(WindowFrame frame) => frame switch
        {
            WindowFrame.Excluding e => ByDistance(e.frame),
            WindowFrame.Between { unit.IsRange: true } b => b.start?.Value is not (null or 0) || b.finish?.Value is not (null or 0),
            _ => false,
        };

        // The aggregates it is made of are a grouping's of the partition's rows, each a column; what is around them reads those.
        ScalarExpr OfPartition()
        {
            int[] partitionBy = PartitionBy();
            List<Aggregate> aggregates = [];
            if (partitionBy.Contains(ExpressionBinder.None) || OverAggregates(e, rows, aggregates, node) is not { } over)
            {
                round.Failed = true;
                return e;
            }
            ScalarExpr shown = Shown();
            ScalarExpr[] columns = [.. aggregates.Select(a => Named(new(WindowKind.Aggregate, a) { Span = WindowSpan.Partition }, new([.. partitionBy.Select(r => ColumnOf(rows, r))], []), shown))];
            return ScalarExprOps.substitute(FuncConvert.FromFunc<string, FSharpOption<ScalarExpr>>(name => Enumerable.Range(0, columns.Length).FirstOrDefault(a => AggregateName(a) == name, -1) is >= 0 and var at ? columns[at] : FSharpOption<ScalarExpr>.None), over);
        }

        // The column of a function over the rows in an order, one for equal ones.
        ScalarExpr Named(WindowFunction function, WindowOrder order, ScalarExpr shown)
        {
            function = function with { Order = round.Add(order) };
            int known = round.Functions.FindIndex(f => f.Function.IsSame(function));
            if (known < 0)
            {
                known = round.Functions.Count;
                string name = $"\0window {_windows.Count}"; // no column of a plan is named so
                _windows.Add(name, shown);
                round.Functions.Add((function, name));
            }
            return ScalarExpr.NewColumn(round.Functions[known].Name);
        }
    }

    /// <summary>
    /// Whether an expression is an aggregate that is made of a group's rows as <see cref="OverAggregates"/> makes it, and not as a window's function: a list, or of the rows a condition or steps leave,
    /// or of the row of a key.
    /// </summary>
    private static bool IsOfGroup(ScalarExpr e) => e switch
    {
        ScalarExpr.Function { func: { IsMinBy: true } or { IsMaxBy: true } } => true,
        ScalarExpr.Aggregation { kind: var kind, expr.Value: var of } a => kind.IsList || a.isDistinct && !kind.IsCount && !IsExtreme(kind) && !IsPick(kind) || BySteps(of) is not null || Stepped(of) is not null || Where(of) is not null,
        _ => Imploded(e) is not null,
    };

    /// <summary>
    /// What a slice from the start of a list in order is of, where the list is of the values that are not null, each or each once (SQL's <c>max(x, n)</c> over a frame): the value of each row, and which of them.
    /// </summary>
    private static (ScalarExpr Of, FrameEnd Ends)? EndsOf(ScalarExpr e)
    {
        if (e is not ScalarExpr.Function { func.IsListSlice: true, args: [ScalarExpr.Function { func.IsListSort: true, args: [var list, ScalarExpr.Literal { value: LiteralValue.Bool { Item: var descending } }] },
            ScalarExpr.Literal { value: LiteralValue.Int64 { Item: 0 } }, ScalarExpr.Literal { value: LiteralValue.Int64 { Item: > 0 and <= int.MaxValue and var most } }] }) return null;
        bool once = list is ScalarExpr.Function { func.IsListUnique: true };
        if (once) list = ((ScalarExpr.Function)list).args.Head;
        return list is ScalarExpr.Aggregation { kind.IsList: true, isDistinct: false, expr.Value: ScalarExpr.Function { func.IsFilter: true, args: [var of, ScalarExpr.Unary { op.IsIsNotNull: true, expr: var there }] } } && there.Equals(of)
            ? (of, new(descending, (int)most, once)) : null;
    }

    /// <summary>A list, or a first or a last value, of the rows a condition or steps leave, as that of each row's value, and those rows; null for another expression.</summary>
    private static (ScalarExpr Of, ListRows Rows)? OfRows(ScalarExpr e)
    {
        AggKind kind = e is ScalarExpr.Aggregation { isDistinct: false } a && (a.kind.IsList || IsPick(a.kind)) ? a.kind : AggKind.List;
        ListRows? rows = Imploded(e) ?? (e is ScalarExpr.Aggregation { isDistinct: false, kind: var of, expr.Value: var written } && (of.IsList || IsPick(of)) ? BySteps(written) : null);
        return rows is null ? null : (ScalarExpr.NewAggregation(kind, FSharpOption<ScalarExpr>.Some(WhereHolds(rows.Condition, rows.Value)), false), rows);
    }

    /// <summary>
    /// Has rows left out before the windows that <paramref name="rows"/> are read from, where a filter by <paramref name="predicate"/> drops them for their rank
    /// (<see cref="WindowSink.Leading"/>). Not where another reader has those rows too, or something in between looks at every row: a limit, their numbers, a check that may fail.
    /// </summary>
    private static void AskForLeading(Bound rows, ScalarExpr predicate)
    {
        if (rows.Draft is not { OwnsWindows: true, Reads: { Sink: WindowSink sink } before, Limits.Count: 0 } || rows.Draft.Columns.Any(static c => c.Ordinal == SourceColumn.RowNumber) || rows.Expressions.Steps.Any(static s => s is CheckedStep or CountCheckStep or SelectingStep and not FilterStep)) return;
        foreach (var (register, most) in rows.Expressions.Bounds(predicate, rows.Scope, "Filter"))
        {
            if (rows.Draft.Columns.Find(c => c.Register == register) is { } column && sink.Leading(column.Ordinal, most) is { } leading)
            {
                before.Expressions.Steps.Add(leading);
                return;
            }
        }
    }

    /// <summary>The columns there were before <see cref="Windowed"/> added some.</summary>
    private static Bound Without(Bound rows, int columns) => rows with { Scope = new([.. rows.Scope.Columns.Take(columns)]) };

    /// <summary>
    /// The rows with the windows inside the arguments of aggregates in <paramref name="expressions"/>, and those of <paramref name="keys"/>, as
    /// columns; null when one is not supported (noted).
    /// </summary>
    private (Bound Rows, ScalarExpr[] Keys, ScalarExpr[] Expressions)? WindowedArguments(Bound rows, IReadOnlyList<ScalarExpr> keys, IReadOnlyList<ScalarExpr> expressions, string node)
    {
        // Within groups the rows such a function reads would be the group's.
        List<ScalarExpr> arguments = [.. keys];
        if (keys.Count == 0)
        {
            foreach (ScalarExpr e in expressions) OfArguments(e, static (argument, all) => { all.Add(argument); return argument; }, arguments);
        }
        if (!arguments.Any(ReadsOtherRows)) return (rows, [.. keys], [.. expressions]);
        var (with, taken) = Windowed(rows, arguments, node);
        if (taken.Contains(null)) return null;
        Queue<ScalarExpr> left = new(taken.Skip(keys.Count)!);
        return (with, [.. taken.Take(keys.Count)!], [.. expressions.Select(e => left.Count == 0 ? e : OfArguments(e, static (_, left) => left.Dequeue(), left))]);

        // The same with the argument of every aggregate replaced, in turn.
        static ScalarExpr OfArguments<T>(ScalarExpr e, Func<ScalarExpr, T, ScalarExpr> replaced, T state) => e switch
        {
            // (The least and the greatest of the distinct values are those of all.)
            _ when ExtremeOfDistinct(e) is { } ofAll => OfArguments(ofAll, replaced, state),
            // (A value of the rows a condition holds for is the aggregate's own to read: PlanBinder.Where.)
            ScalarExpr.Aggregation { expr.Value: var argument } when Where(argument) is not null => e,
            ScalarExpr.Aggregation { kind.IsList: true, expr.Value: var argument } when BySteps(argument) is not null => e,
            // (So is the first or the last of what steps leave of the rows.)
            ScalarExpr.Aggregation { isDistinct: false, expr.Value: var argument } pick when IsPick(pick.kind) && BySteps(argument) is not null => e,
            // (And any other aggregate of them.)
            ScalarExpr.Aggregation { expr.Value: var argument } when Stepped(argument) is not null => e,
            ScalarExpr.Aggregation { expr.Value: var argument } a => ScalarExpr.NewAggregation(a.kind, FSharpOption<ScalarExpr>.Some(replaced(argument, state)), a.isDistinct),
            _ when ReadsRowsItsOwnWay(e) => e,
            _ => MapOfRow(part => OfArguments(part, replaced, state), e),
        };
    }
}
