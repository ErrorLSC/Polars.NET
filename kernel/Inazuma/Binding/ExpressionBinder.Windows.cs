using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Data.Udf;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Windowing;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Binding;

// Functions over other rows than a row's own: what a window's sink computes, a column for each.
internal sealed partial class ExpressionBinder
{
    /// <summary>A register for a value of the stage before.</summary>
    public int Column(WindowFunction function) => Column(function.Of);

    /// <summary>
    /// An aggregate or a function of the rows of a window in the order <paramref name="orderBy"/>, whose keys but for literals are in <paramref name="keys"/>,
    /// without its window yet; null when it is not supported: <paramref name="whole"/>, or a part of it, is noted then.
    /// With <paramref name="once"/> it is of each value of a frame once.
    /// A list and a first or a last value may be of the rows <paramref name="where"/> is true for alone, the latter two in an order of <paramref name="steps"/>.
    /// </summary>
    public WindowFunction? Window(ScalarExpr function, FSharpList<SortOrder> orderBy, ReadOnlySpan<int> keys, WindowFrame frame, ScalarExpr whole, Scope scope, string node, ScalarExpr? where = null, ReadOnlySpan<WrittenStep> steps = default, bool once = false)
    {
        if (SpanOf(frame, orderBy, keys) is not var (span, reversed, distances)) return Refused();
        if (function is ScalarExpr.Aggregation { expr: var over } aggregation)
        {
            // How many rows have a value that all have is how many there are; counted once it is one.
            if (!once && aggregation is { kind.IsCount: true, isDistinct: false } && IsValue(over.Value)) aggregation = Len();
            if (Aggregate(aggregation, scope, node, whole, where, steps, mayBeNarrow: true) is not { } aggregate) return null;
            if (aggregate.Lists && aggregate.Steps.Length > 0) return Refused();
            WindowFunction ofFrame = new(WindowKind.Aggregate, aggregate with { Distinct = aggregate.Distinct || once }) { Frame = distances ?? DistancesOf(span, reversed) };
            // (A list's rows are told by where its frame begins and ends, in the window's own order; so is what goes by all the values of a frame, or by each once.)
            if (aggregate.Lists || once) return ofFrame;
            WindowFunction reads = new(WindowKind.Aggregate, aggregate) { Span = span, Reversed = reversed, Frame = distances };
            // (All those of a partition are a grouping's.)
            return !aggregate.Distinct && !aggregate.Collects || reads.OfWhole ? reads : aggregate.Distinct ? Refused() : ofFrame;
        }
        if (function is ScalarExpr.Udf { invoker: UdfInvoker.Scan { Item: var call } } udf)
        {
            if (!frame.IsPartition || InRegisters(udf, scope, node) is not ScalarExpr.Udf bound) return Refused();
            if (Given(call.Method, call, bound, node) is not var (method, inputs, arguments)) return null;
            return new(WindowKind.Scan, Of(Len(), None, method.Result.Stored)) { Scan = new((UserScan)method, [.. inputs.Select(r => new KeptColumn(r, ValueTypes.AsViews(TypeOf(r))))], arguments, bound) };
        }
        if (function is not ScalarExpr.Function { func: var f, args: var args, returnType: var declared } || !frame.IsPartition) return Refused();
        if (f is ScalarFunction.Rank rank)
        {
            TiedRanks? tied = rank.method switch
            {
                { IsMin: true } => TiedRanks.Least,
                { IsMax: true } => TiedRanks.Greatest,
                { IsAverage: true } => TiedRanks.Average,
                { IsDense: true } => TiedRanks.Dense,
                { IsOrdinal: true } => TiedRanks.Ordinal,
                _ => null,
            };
            IArrowType type = tied == TiedRanks.Average ? DoubleType.Default : UInt32Type.Default;
            if (tied is null || !Is(type)) return Refused();
            if (args.IsEmpty) return new(WindowKind.Rank, Of(Len(), None, type)) { Tied = tied.Value };
            if (args is not [var ranked, ScalarExpr.Literal { value: LiteralValue.Bool }]) return Refused();
            int by = Bind(ranked, scope, node);
            return by == None ? null : new(WindowKind.Rank, Of(Len(), by, type)) { Tied = tied.Value };
        }
        if (f.IsShift || f.IsShiftNonNull)
        {
            if (args is not [var shifted, ScalarExpr.Literal count] || Whole(count) is not { } offset) return Refused();
            int from = Bind(shifted, scope, node);
            if (from == None) return null;
            if (!Is(TypeOf(from)) || !Aggregates(AggKind.First, TypeOf(from))) return Refused();
            from = KeyOf(from, shifted, scope, node, typed: true);
            return new(f.IsShift ? WindowKind.Shift : WindowKind.ShiftNonNull, Of(Picking(AggKind.First), from, TypeOf(from))) { Offset = offset };
        }
        AggKind? kind = f.IsCumCount ? AggKind.Count : f.IsCumSum ? AggKind.Sum : f.IsCumMin ? AggKind.MinNanLargest : f.IsCumMax ? AggKind.Max : f.IsForwardFill ? AggKind.LastNonNull : null;
        if (kind is null || args.IsEmpty || Backwards() is not { } backwards) return Refused();
        if (kind.IsCount && IsValue(args.Head)) return Is(UInt32Type.Default) ? Running(Of(Len(), None, UInt32Type.Default)) : Refused();
        int input = Bind(args.Head, scope, node);
        if (input == None) return null;
        IArrowType values = TypeOf(input);
        ScalarExpr total = ScalarExpr.NewAggregation(kind, FSharpOption<ScalarExpr>.Some(Name(input)), false);
        if (!Aggregates(kind, values) || TypeOf(total) is not { } result || !Is(result)) return Refused();
        return Running(Of((ScalarExpr.Aggregation)total, input, result)) with { NullWhereInputIs = f.IsCumSum || f.IsCumMin || f.IsCumMax };

        WindowFunction Running(Aggregate of) => new(WindowKind.Aggregate, of) { Span = WindowSpan.ToRow, Reversed = backwards };

        Aggregate Of(ScalarExpr.Aggregation what, int input, IArrowType type) => new(what.kind, input, input == None ? NullType.Default : TypeOf(input), input == None ? 0 : _registers[input].Digits, type, whole);

        static ScalarExpr.Aggregation Len() => Picking(AggKind.Len);

        static ScalarExpr.Aggregation Picking(AggKind kind) => (ScalarExpr.Aggregation)ScalarExpr.NewAggregation(kind, FSharpOption<ScalarExpr>.None, false);

        // Whether the values are of the type the plan says.
        bool Is(IArrowType type) => declared is LogicalType.Arrow { arrowType: var said } ? ValueTypes.Same(said, type) || ValueTypes.IsBytes(said) && ValueTypes.IsBytes(type) : declared.IsUnknown;

        bool? Backwards() => args.Tail.IsEmpty ? false : args.Tail is [ScalarExpr.Literal { value: LiteralValue.Bool { Item: var back } }] ? back : null;

        static bool IsValue(ScalarExpr e) => e is ScalarExpr.Literal { value: not LiteralValue.Null };

        WindowFunction? Refused()
        {
            Note($"{node}: {ExactExpressions.Text(whole)}");
            return null;
        }
    }

    /// <summary>The rows of a span, or of one told from the partition's other end, by their distances.</summary>
    private static FrameDistances DistancesOf(WindowSpan span, bool backwards) => (span, backwards) switch
    {
        (WindowSpan.Partition, _) => new(FrameUnit.Rows, null, null),
        (WindowSpan.ToRow, false) => new(FrameUnit.Rows, null, 0),
        (WindowSpan.ToRow, true) => new(FrameUnit.Rows, 0, null),
        (_, false) => new(FrameUnit.Groups, null, 0),
        (_, true) => new(FrameUnit.Groups, 0, null),
    };

    /// <summary>The rows a frame holds: a span, and whether it is told from the partition's other end, or distances; null for one that is not supported.</summary>
    private (WindowSpan Span, bool Reversed, FrameDistances? Distances)? SpanOf(WindowFrame frame, FSharpList<SortOrder> orderBy, ReadOnlySpan<int> keys)
    {
        if (frame is WindowFrame.Excluding { frame: var whole, excluded: var around })
        {
            if (SpanOf(whole, orderBy, keys) is not var (span, backwards, distances)) return null;
            ExcludedRows excluded = around.IsCurrentRow ? ExcludedRows.Row : around.IsGroup ? ExcludedRows.Peers : ExcludedRows.Ties;
            return (WindowSpan.Partition, false, (distances ?? DistancesOf(span, backwards)) with { Excluded = excluded });
        }
        if (frame is not WindowFrame.Between { unit: var unit, start: var from, finish: var to }) return (WindowSpan.Partition, false, null);
        (long? start, long? finish) = (from?.Value, to?.Value);
        if (!unit.IsRows && keys.IsEmpty)
        {
            // All rows of a partition are tied, and no distance away from each other; nulls hold each other at any distance.
            return !(start > 0) && !(finish < 0) || unit.IsRange && orderBy is [{ Expr: ScalarExpr.Literal { value: LiteralValue.Null } }] ? (WindowSpan.Partition, false, null)
                : (WindowSpan.Partition, false, new(FrameUnit.Groups, 1, 1));
        }
        WindowSpan running = unit.IsRows ? WindowSpan.ToRow : WindowSpan.ToPeers;
        switch (start, finish)
        {
            case (null, null): return (WindowSpan.Partition, false, null);
            case (null, 0): return (running, false, null);
            case (0, null): return (running, true, null);
        }
        if (unit.IsRange && start is null or 0 && finish is null or 0) unit = FrameUnit.Groups; // the row's peers
        if (unit.IsRange && (orderBy.Length != 1 || !ValueTypes.IsNumeric(TypeOf(keys[0])) || ValueTypes.IsFloating(ValueTypes.ValueType(TypeOf(keys[0]))))) return null;
        return (WindowSpan.Partition, false, new(unit, start, finish));
    }
}
