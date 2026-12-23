using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Kernels;
using Microsoft.FSharp.Collections;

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
            case ScalarExpr.Function { func: { IsToUpper: true } or { IsToLower: true } } f when f.args is [var text] && TypeOf(text) is StringType or StringViewType:
                return Mapped(e, text, TypeOf(text)!, node, (target, input) => new CaseStep(target, input, f.func.IsToLower));
            case ScalarExpr.Function { func.IsConcatString: true, args: { IsEmpty: false, Head: ScalarExpr.Literal separator, Tail: var items } } when TextOf(separator) is { } between:
                return Joined(e, [.. items.SelectMany((item, i) => i == 0 || between.Length == 0 ? (ScalarExpr[])[item] : [Text(between), item])], node);
            case ScalarExpr.Function { func.IsFormatString: true, args: { IsEmpty: false, Head: ScalarExpr.Literal { value: LiteralValue.String { Item: var format } }, Tail: var items } }:
            {
                // Nothing but places for the arguments: a brace that stands for itself is written twice.
                string[] pieces = format.Split("{}");
                if (pieces.Length != items.Length + 1 || pieces.Any(static p => p.AsSpan().ContainsAny('{', '}'))) return null;
                return Joined(e, [.. pieces.Zip([.. items, Text("")], static (p, item) => (ScalarExpr[])[Text(p), item]).SelectMany(static p => p).Where(static p => p is not ScalarExpr.Literal { value: LiteralValue.String { Item: "" } })], node);
            }
            case ScalarExpr.Binary { op.IsStringConcat: true } joined:
                return Joined(e, [joined.left, joined.right], node);
            case ScalarExpr.Function { func: ScalarFunction.Round { mode: var mode }, args: { IsEmpty: false, Head: var number, Tail: var places } } when TypeOf(e) is { } rounded && Places(places) is { } digits:
                return Rounded(e, number, digits, mode.IsHalfToEven ? MidpointRounding.ToEven : mode.IsToZero ? MidpointRounding.ToZero : MidpointRounding.AwayFromZero, rounded, node);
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

    private static ScalarExpr Text(string value) => ScalarExpr.NewLiteral(LiteralValue.NewString(value));

    /// <summary>The text of a literal, empty for a null; null for one of another type.</summary>
    private static string? TextOf(ScalarExpr.Literal literal) => literal.value switch
    {
        LiteralValue.String s => s.Item,
        LiteralValue.Null => "",
        _ => null,
    };

    /// <summary>Strings one behind another; null where one of them is of another type.</summary>
    private int? Joined(ScalarExpr e, ScalarExpr[] pieces, string node)
    {
        if (!pieces.All(p => TypeOf(p) is StringType or StringViewType or NullType)) return null;
        // Literals that follow one another are one piece, and an empty one is none: fewer pieces to put behind each other for every row.
        List<ScalarExpr> joined = [];
        string known = "";
        foreach (ScalarExpr piece in pieces)
        {
            if (piece is ScalarExpr.Literal literal && TextOf(literal) is { } text)
            {
                known += text;
                continue;
            }
            if (known.Length > 0) joined.Add(Text(known));
            known = "";
            joined.Add(piece);
        }
        if (known.Length > 0 || joined.Count == 0) joined.Add(Text(known));
        int[] inputs = [.. joined.Select(p => Bind(p, node))];
        if (inputs.Contains(None)) return None;
        int target = Add(StringViewType.Default, e, Under(inputs));
        Steps.Add(new ConcatStep(target, inputs));
        return target;
    }

    /// <summary>The places a number is rounded to: none said are 0; null where they are no literal, or below 0.</summary>
    private static long? Places(FSharpList<ScalarExpr> args) => args switch
    {
        [] => 0,
        [ScalarExpr.Literal digits] => Whole(digits) is >= 0 and var places ? places : null,
        _ => null,
    };

    private int? Rounded(ScalarExpr e, ScalarExpr number, long digits, MidpointRounding mode, IArrowType type, string node)
    {
        switch (type)
        {
            case IntegerType:
                return Bind(number, node);
            // As many places as .NET rounds to.
            case FloatType or DoubleType when digits <= (type is FloatType ? 6 : 15):
                return Mapped(e, number, type, node, (target, input) => new RoundStep(target, input, type, (int)digits, mode));
            case Decimal128Type { Scale: >= 0 } decimals when TypeOf(number) is Decimal128Type:
            {
                int input = Bind(number, node);
                if (input == None || digits >= decimals.Scale) return input;
                // Rounded up, 9.99 is 10.0.
                int most = _registers[input].Digits + (mode == MidpointRounding.ToZero ? 0 : 1);
                bool fails = most > DecimalMath.MaxDigits;
                ActiveRows active = fails ? Active(node) : ActiveRows.All;
                int target = Add(type, e, fails ? _guard : Under(input), most);
                Steps.Add(new DecimalRoundStep(target, new(input, decimals.Scale), decimals.Scale - (int)digits, mode, active, _registers[target].Shown));
                return target;
            }
            default:
                return null;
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
