using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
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
        e is ScalarExpr.Window or ScalarExpr.Aggregation || e is ScalarExpr.Function { func: var f } && ScalarExprOps.isFrameFunction(f) || ScalarExprOps.children(e).Any(ReadsOtherRows);

    /// <summary>
    /// The rows with a column for every function of other rows in <paramref name="expressions"/>, behind the columns there were, and the
    /// expressions reading those; null for one that is not supported (noted). The rows are as they were where there is none.
    /// </summary>
    private (Bound Rows, ScalarExpr?[] Expressions) Windowed(Bound rows, IReadOnlyList<ScalarExpr> expressions, string node)
    {
        ScalarExpr?[] left = [.. expressions];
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
            WindowSink sink = new([.. Carried(rows).Select(r => ColumnOf(rows, r))], [.. round.Orders], [.. round.Functions.Select(static f => f.Function)]);
            Bound next = Moved(rows, Follow(rows.Draft, sink));
            next.Draft.OwnsWindows = true;
            rows = next with { Scope = new([.. next.Scope.Columns, .. round.Functions.Select(f => (f.Name, next.Draft.Read(next.Expressions.Column(f.Function)), (string?)null))]) };
        }
        return (rows, left);
    }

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
            {
                ScalarExpr count = Taken(ScalarExpr.NewAggregation(AggKind.Count, FSharpOption<ScalarExpr>.Some(values), true), around, rows, round, node);
                return type is LogicalType.Arrow ? ScalarExpr.NewCast(count, type, false) : count;
            }
            case ScalarExpr.Function { func: ScalarFunction.RollingWindow rolling, args: [var value, var index] } when !ReadsOtherRows(index):
            {
                // The frame of values from behind `offset` on, `length` of them, of the window's key.
                if (!around.Frame.IsPartition || around.OrderBy is not [{ Descending: false, Expr: var key }] || !key.Equals(index) || rolling.offset == long.MaxValue) return Refused();
                long finish = (long)Int128.Clamp((Int128)rolling.offset + rolling.length, long.MinValue, long.MaxValue);
                ScalarExpr inner = Taken(value, around with { Frame = WindowFrame.NewBetween(FrameUnit.Range, FSharpOption<long>.Some(rolling.offset + 1), FSharpOption<long>.Some(finish)) }, rows, round, node);
                return ReadsOtherRows(inner) ? ScalarExpr.NewFunction(rolling, ListModule.OfArray([inner, index]), LogicalType.Unknown) : inner;
            }
            case ScalarExpr.Aggregation:
            case ScalarExpr.Function { func: var f } when ScalarExprOps.isFrameFunction(f):
                // An aggregate over aggregates has no rows of its own to read.
                if (ScalarExprOps.children(e).Any(HasAggregate)) return Refused();
                return ScalarExprOps.children(e).Any(ReadsOtherRows) ? Mapped(e) : Function();
            case var _ when ReadsRowsItsOwnWay(e):
                return Refused();
            default:
                return Mapped(e);
        }

        ScalarExpr Alone(ScalarExpr part) => Taken(part, Around.None, rows, round, node);

        ScalarExpr Mapped(ScalarExpr whole) => ScalarExprOps.mapChildren(FuncConvert.FromFunc<ScalarExpr, ScalarExpr>(part => Taken(part, around, rows, round, node)), whole);

        ScalarExpr Refused()
        {
            round.Failed = true;
            string part = $"{node}: {ExactExpressions.Text(Shown())}";
            if (!_unsupported.Contains(part)) _unsupported.Add(part);
            return e;
        }

        ScalarExpr Shown() => ScalarExprOps.substitute(FuncConvert.FromFunc<string, FSharpOption<ScalarExpr>>(name => _windows.GetValueOrDefault(name) is { } known ? FSharpOption<ScalarExpr>.Some(known) : FSharpOption<ScalarExpr>.None),
            around == Around.None ? e : around.Of(e));

        ScalarExpr Function()
        {
            ExpressionBinder binder = rows.Expressions;
            ScalarExpr shown = Shown();
            int[] partitionBy = [.. around.PartitionBy.Where(static p => p is not ScalarExpr.Literal).Select(p => binder.BindKey(p, rows.Scope, node)).Distinct()];
            var orderBy = around.OrderBy.Where(static o => o.Expr is not ScalarExpr.Literal).Select(o => (Register: binder.BindKey(o.Expr, rows.Scope, node), Order: new SortKey(o.Descending, !o.NullsLast))).ToArray();
            if (partitionBy.Contains(ExpressionBinder.None) || orderBy.Any(static o => o.Register == ExpressionBinder.None)
                || binder.Window(e, around.OrderBy, [.. orderBy.Select(static o => o.Register)], around.Frame, shown, rows.Scope, node) is not { } function)
            {
                round.Failed = true;
                return e;
            }
            // By a value of the rows, whatever their order.
            if (function is { Kind: WindowKind.Rank, Of.Input: >= 0 and var ranked })
                orderBy = [(ranked, new SortKey(((ScalarExpr.Literal)((ScalarExpr.Function)e).args.Tail.Head).value is LiteralValue.Bool { Item: true }, NullsFirst: false))];
            else if (!function.ReadsOrder) orderBy = [];
            // A key says nothing behind an equal one, nor where all rows of a partition have the same: but for its distances.
            orderBy = [.. orderBy.DistinctBy(static o => o.Register).Where(o => function.Frame is { Unit.IsRange: true } || !partitionBy.Contains(o.Register))];
            function = function with { Order = round.Add(new([.. partitionBy.Select(r => ColumnOf(rows, r))], [.. orderBy.Select(o => (ColumnOf(rows, o.Register), o.Order))])) };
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
            ScalarExpr.Aggregation { expr.Value: ScalarExpr.Function { func.IsUnique: true, args: [var values] } } extreme when IsExtreme(extreme.kind) =>
                OfArguments(ScalarExpr.NewAggregation(extreme.kind, FSharpOption<ScalarExpr>.Some(values), false), replaced, state),
            // (A value of the rows a condition holds for is the aggregate's own to read: PlanBinder.Where.)
            ScalarExpr.Aggregation { expr.Value: var argument } when Where(argument) is not null => e,
            ScalarExpr.Aggregation { kind.IsList: true, expr.Value: var argument } when Step(argument) is not null && ListOf(argument) is not null => e,
            // (So is the first or the last of what steps leave of the rows.)
            ScalarExpr.Aggregation { isDistinct: false, kind: { IsFirst: true } or { IsLast: true } or { IsFirstNonNull: true } or { IsLastNonNull: true }, expr.Value: var argument } when Step(argument) is not null && ListOf(argument) is not null => e,
            ScalarExpr.Aggregation { expr.Value: var argument } a => ScalarExpr.NewAggregation(a.kind, FSharpOption<ScalarExpr>.Some(replaced(argument, state)), a.isDistinct),
            _ when ReadsRowsItsOwnWay(e) => e,
            _ => ScalarExprOps.mapChildren(FuncConvert.FromFunc<ScalarExpr, ScalarExpr>(part => OfArguments(part, replaced, state)), e),
        };
    }
}
