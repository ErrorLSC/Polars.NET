using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;

namespace Kaminari.Inazuma.Binding;

// Functions of dates and strings, and conversions, that no program of the readers has: a step each.
internal sealed partial class ExpressionBinder
{
    /// <summary>The register of such a function; null for another expression, or operands it does not take.</summary>
    private int? Function(ScalarExpr e, string node)
    {
        switch (e)
        {
            case ScalarExpr.Function { func.IsDtYear: true, args: [var time], returnType: LogicalType.Arrow { arrowType: Int32Type } } when TypeOf(time) is { } type && TemporalBlocks.HasYears(type):
                return Mapped(e, time, Int32Type.Default, node, (target, input) => new YearStep(target, input, type));
            case ScalarExpr.Function { func.IsSlice: true, args: [var text, ScalarExpr.Literal start, ScalarExpr.Literal count] } // without a count (null) to the end
                when TypeOf(text) is StringType or StringViewType && Whole(start) is { } from and >= 0 && (count.value is LiteralValue.Null ? long.MaxValue : Whole(count)) is { } length and >= 0:
                return Mapped(e, text, TypeOf(text)!, node, (target, input) => new SubstringStep(target, input, from, length));
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: (IntegerType or FloatType or DoubleType) and var number } } c when TypeOf(c.expr) is BooleanType:
                return Mapped(e, c.expr, number, node, (target, input) => new BooleanCastStep(target, input, number));
            // Where a guard is not true there is null, and no failure.
            case ScalarExpr.Function { func: var f, args: [var value, var guard], returnType: var type } when (f.IsCheckedRescale || f.IsCheckedNarrow) && !IsTrue(guard):
                return Guarded(guard, type, always => ScalarExpr.NewFunction(f, Microsoft.FSharp.Collections.ListModule.OfArray([value, always]), type));
            case ScalarExpr.Function { func: { IsAssertCount: true } check, args: [var count, var value, var guard] } when !IsTrue(guard) && TypeOf(value) is { } held:
                return Guarded(guard, LogicalType.NewArrow(held), always => ScalarExpr.NewFunction(check, Microsoft.FSharp.Collections.ListModule.OfArray([count, value, always]), LogicalType.NewArrow(held)));
            default:
                return null;
        }

        static bool IsTrue(ScalarExpr guard) => guard is ScalarExpr.Literal { value: LiteralValue.Bool { Item: true } };

        int Guarded(ScalarExpr guard, LogicalType type, Func<ScalarExpr, ScalarExpr> under)
        {
            ScalarExpr none = ScalarExpr.NewLiteral(LiteralValue.NewNull(type));
            return Bind(guard is ScalarExpr.Literal ? none : ScalarExpr.NewConditional(guard, under(ScalarExpr.NewLiteral(LiteralValue.NewBool(true))), none), node);
        }
    }

    private int Mapped(ScalarExpr e, ScalarExpr operand, IArrowType type, string node, Func<int, int, Step> step)
    {
        int input = Bind(operand, node);
        if (input == None) return None;
        int target = Add(type, e, Under(input));
        Steps.Add(step(target, input));
        return target;
    }

    private static long? Whole(ScalarExpr.Literal literal) => literal.value switch
    {
        LiteralValue.Int32 i => i.Item,
        LiteralValue.Int64 i => i.Item,
        LiteralValue.UInt32 i => i.Item,
        _ => null,
    };
}
