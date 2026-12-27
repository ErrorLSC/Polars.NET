using System.Globalization;
using System.Numerics;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Text;
using Microsoft.FSharp.Collections;

namespace Kaminari.Inazuma.Binding;

/// <summary>
/// A vector written out in a query (<c>[0.12, -0.5, ...]</c>, an array a lambda has captured): the numbers of it, known when the plan is
/// bound. As registers it would be hundreds of them, copied one behind another for every row.
/// </summary>
internal static class ConstantVector
{
    /// <summary>
    /// The items of a list written out of numbers, also cast (item by item, or to a list of a fixed size it has), as values of <typeparamref name="T"/>, the
    /// type they are of. Null for any other list, for one with a null item, and for one that would fail: it does so when a row needs it.
    /// </summary>
    public static T[]? Of<T>(ScalarExpr list) where T : unmanaged, IBinaryFloatingPointIeee754<T>
    {
        if (Items(list) is not { } items) return null;
        var vector = new T[items.Length];
        for (int i = 0; i < vector.Length; i++)
        {
            if (Number(items[i]) is not T number) return null;
            vector[i] = number;
        }
        return vector;
    }

    private static ScalarExpr[]? Items(ScalarExpr list) => list switch
    {
        ScalarExpr.Function { func.IsListOf: true, args: var items } => [.. items],
        ScalarExpr.Literal { value: LiteralValue.EmptyList } => [],
        ScalarExpr.Cast { expr: var inner, targetType: var type, isStrict: var strict } => Cast(inner, type, strict),
        ScalarExpr.Function { func.IsCheckedCast: true, args: [var inner, ScalarExpr.Literal { value: LiteralValue.Bool { Item: true } }], returnType: var type } => Cast(inner, type, true),
        ScalarExpr.Function { func.IsListEval: true, args: [var inner, var body] } when IsCast(body) => Items(inner) is { } items ? [.. items.Select(item => Of(body, item))] : null,
        _ => null,
    };

    private static ScalarExpr[]? Cast(ScalarExpr list, LogicalType type, bool strict)
    {
        if (LogicalTypes.tryItem(type) is not { Value: var item } || Items(list) is not { } items) return null;
        if (type is LogicalType.Arrow { arrowType: FixedSizeListType { ListSize: var size } } && size != items.Length) return null;
        return [.. items.Select(value => ScalarExpr.NewCast(value, item, strict))];
    }

    // What is worked out for each item: the item itself, or casts of it.
    private static bool IsCast(ScalarExpr body) => body is ScalarExpr.Column { name: "" } || Inner(body) is { } inner && IsCast(inner);

    // What is cast, by a cast or by the conversion of a decimal.
    private static ScalarExpr? Inner(ScalarExpr e) => e switch
    {
        ScalarExpr.Cast { expr: var inner } => inner,
        ScalarExpr.Function { func.IsDecimalToFloating: true, args: [var inner] } => inner,
        _ => null,
    };

    private static ScalarExpr Of(ScalarExpr body, ScalarExpr item) => body switch
    {
        ScalarExpr.Cast c => ScalarExpr.NewCast(Of(c.expr, item), c.targetType, c.isStrict),
        ScalarExpr.Function f => ScalarExpr.NewFunction(f.func, ListModule.OfArray([Of(f.args.Head, item)]), f.returnType),
        _ => item,
    };

    // The value of a number, a float or a double as its type is; null for another expression.
    private static object? Number(ScalarExpr e)
    {
        switch (e)
        {
            case ScalarExpr.Literal { value: LiteralValue.Float32 { Item: var single } }:
                return single;
            case ScalarExpr.Literal { value: LiteralValue.Float64 { Item: var number } }:
                return number;
            case ScalarExpr.Unary { op.IsNegate: true, expr: var negated }:
                return Number(negated) switch { float single => -single, double number => -number, _ => null };
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: (FloatType or DoubleType) and var type } }:
                return Cast(Inner(e)!, type is FloatType);
            case ScalarExpr.Function { func.IsDecimalToFloating: true, returnType: LogicalType.Arrow { arrowType: (FloatType or DoubleType) and var type } }:
                return Cast(Inner(e)!, type is FloatType);
            default:
                return null;
        }

        static object? Cast(ScalarExpr inner, bool toSingle)
        {
            // A whole number or a decimal is rounded once: as its text is read.
            if (Constant.Of(inner) is { Value: var exact, Type: IntegerType or Decimal128Type } constant)
            {
                if (exact is not { } value) return null;
                string text = DecimalText.Format(value, constant.Type is Decimal128Type d ? d.Scale : 0, false);
                return toSingle ? (object)float.Parse(text, CultureInfo.InvariantCulture) : double.Parse(text, CultureInfo.InvariantCulture);
            }
            return Number(inner) switch
            {
                float single => toSingle ? single : (object)(double)single,
                double number => toSingle ? (object)(float)number : number,
                _ => null,
            };
        }
    }
}
