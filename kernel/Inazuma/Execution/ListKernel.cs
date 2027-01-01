using System.Numerics;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Binding;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;

namespace Kaminari.Inazuma.Execution;

/// <summary>What an aggregate that goes by all the values of a group makes of the items of each list of a block.</summary>
internal abstract class ListKernel
{
    /// <summary>That of an aggregate over values of <paramref name="item"/> (<see cref="ExpressionBinder.ByItems"/>, or a mode).</summary>
    public static ListKernel Of(AggKind kind, IArrowType item) => kind switch
    {
        AggKind.Mode mode => new Mode(item, mode.greatest),
        { IsCounts: true } => new Counted(item, Aggregate.RuleOf(kind)),
        _ => ValueTypes.Visit<OfNumbers, ListKernel>(item, new(kind)),
    };

    public abstract ColumnBlock Run(in ColumnBlock lists, ReadOnlySpan<ulong> wanted, BlockScratch scratch);

    private sealed class Spread<T>(int ddof, bool root) : ListKernel where T : unmanaged, INumber<T>
    {
        public override ColumnBlock Run(in ColumnBlock lists, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => ListBlocks.Spread<T>(lists, ddof, root, wanted, scratch);
    }

    private sealed class Quantile<T>(QuantileRule rule, bool floating) : ListKernel where T : unmanaged, INumber<T>
    {
        public override ColumnBlock Run(in ColumnBlock lists, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => ListBlocks.Quantile<T>(lists, rule, floating, wanted, scratch);
    }

    private sealed class Measured<TState>(NumberStatistic statistic) : ListKernel where TState : unmanaged, INumberState<TState>
    {
        public override ColumnBlock Run(in ColumnBlock lists, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => ListBlocks.Measure<TState>(lists, statistic, wanted, scratch);
    }

    private sealed class Counted(IArrowType item, CountRule rule) : ListKernel
    {
        public override ColumnBlock Run(in ColumnBlock lists, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => ListBlocks.Counted(lists, item, rule, wanted, scratch);
    }

    private sealed class Mode(IArrowType item, bool greatest) : ListKernel
    {
        public override ColumnBlock Run(in ColumnBlock lists, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => ListBlocks.Mode(lists, item, greatest, wanted, scratch);
    }

    private readonly struct OfNumbers(AggKind kind) : INumericVisitor<ListKernel>
    {
        public ListKernel Visit<T>(bool floating) where T : unmanaged, INumber<T>
        {
            if (kind.IsNumbers) return Aggregate.StatisticOf(kind) is var statistic && Aggregate.IsOfShape(statistic) ? new Measured<Shape>(statistic) : new Measured<Tally>(statistic);
            if (kind.IsMedian || kind.IsQuantile || kind.IsMedianDeviation) return new Quantile<T>(Aggregate.QuantileOf(kind), floating);
            var (ddof, root) = Aggregate.SpreadOf(kind);
            return new Spread<T>(ddof, root);
        }
    }
}
