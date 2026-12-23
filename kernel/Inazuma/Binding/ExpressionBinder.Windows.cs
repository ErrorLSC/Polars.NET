using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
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
    /// An aggregate or a function of the rows of a window whose rows are in an order or not (<paramref name="ordered"/>), without its
    /// window yet; null when it is not supported: <paramref name="whole"/>, or a part of it, is noted then.
    /// </summary>
    public WindowFunction? Window(ScalarExpr function, bool ordered, WindowFrame frame, ScalarExpr whole, Scope scope, string node)
    {
        if (SpanOf(frame, ordered) is not var (span, reversed)) return Refused();
        if (function is ScalarExpr.Aggregation { expr: var over } aggregation)
        {
            // How many rows have a value that all have is how many there are.
            if (aggregation is { kind.IsCount: true, isDistinct: false } && IsValue(over.Value)) aggregation = Len();
            if (Aggregate(aggregation, scope, node, whole) is not { } aggregate) return null;
            return aggregate.Distinct && span != WindowSpan.Partition ? Refused() : new(WindowKind.Aggregate, aggregate) { Span = span, Reversed = reversed };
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
            return Is(TypeOf(from)) ? new(f.IsShift ? WindowKind.Shift : WindowKind.ShiftNonNull, Of(Picking(AggKind.First), from, TypeOf(from))) { Offset = offset } : Refused();
        }
        AggKind? kind = f.IsCumCount ? AggKind.Count : f.IsCumSum ? AggKind.Sum : f.IsCumMin ? AggKind.MinNanLargest : f.IsCumMax ? AggKind.Max : f.IsForwardFill ? AggKind.LastNonNull : null;
        if (kind is null || args.IsEmpty || Backwards() is not { } backwards) return Refused();
        if (kind.IsCount && IsValue(args.Head)) return Is(UInt32Type.Default) ? Running(Of(Len(), None, UInt32Type.Default)) : Refused();
        int input = Bind(args.Head, scope, node);
        if (input == None) return null;
        IArrowType values = TypeOf(input);
        ScalarExpr total = ScalarExpr.NewAggregation(kind, FSharpOption<ScalarExpr>.Some(Name(input)), false);
        if (!Aggregates(kind, values) && !((kind.IsMax || kind.IsMinNanLargest) && values is BooleanType) || TypeOf(total) is not { } result || !Is(result)) return Refused();
        return Running(Of((ScalarExpr.Aggregation)total, input, result)) with { NullWhereInputIs = f.IsCumSum || f.IsCumMin || f.IsCumMax };

        WindowFunction Running(Aggregate of) => new(WindowKind.Aggregate, of) { Span = WindowSpan.ToRow, Reversed = backwards };

        Aggregate Of(ScalarExpr.Aggregation what, int input, IArrowType type) => new(what.kind, input, input == None ? NullType.Default : TypeOf(input), input == None ? 0 : _registers[input].Digits, type, whole);

        static ScalarExpr.Aggregation Len() => (ScalarExpr.Aggregation)ScalarExpr.NewAggregation(AggKind.Len, FSharpOption<ScalarExpr>.None, false);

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

    /// <summary>The rows a frame holds, and whether they are told from the partition's other end; null for one that is not supported.</summary>
    private static (WindowSpan Span, bool Reversed)? SpanOf(WindowFrame frame, bool ordered)
    {
        if (frame is not WindowFrame.Between between) return (WindowSpan.Partition, false);
        // Without an order all rows of a partition are tied.
        WindowSpan running = between.unit.IsRows ? WindowSpan.ToRow : ordered ? WindowSpan.ToPeers : WindowSpan.Partition;
        return (between.start?.Value, between.finish?.Value) switch
        {
            (null, null) => (WindowSpan.Partition, false),
            (null, 0) => (running, false),
            (0, null) => (running, true),
            _ => null,
        };
    }
}
