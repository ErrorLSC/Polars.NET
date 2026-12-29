using System.Numerics;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Kernels;
using Kaminari.Sazanami.Text;

namespace Kaminari.Inazuma.Binding;

/// <summary>A value known when a plan is bound: a decimal (unscaled), an integer, or a date (its days); null for a null.</summary>
internal sealed record Constant(IArrowType Type, Int128? Value)
{
    /// <summary>
    /// The value of an expression without columns: literals, their casts to decimals and integers, decimal arithmetic, the bits of integers, a
    /// date moved by months or days (<c>0.06 - 0.01</c>, <c>DATE '1994-01-01' + INTERVAL '1' YEAR</c>). Null for any other
    /// expression, and for one that would fail: it does so when a row needs it, not when the plan is bound.
    /// </summary>
    public static Constant? Of(ScalarExpr e)
    {
        Depth.check();
        switch (e)
        {
            case ScalarExpr.Literal { value: var literal }:
            {
                if (literal.DataType is not LogicalType.Arrow { arrowType: Decimal128Type { Scale: >= 0 } or Date32Type or IntegerType } known) return null;
                if (literal is LiteralValue.Null) return new(known.arrowType, null);
                return LiteralConversion.ofArrowType(known.arrowType) is { } domain && LiteralConversion.tryConvert(domain.Value, literal) is { Value: StoredLiteral.Integer { half: false } stored }
                    ? new(known.arrowType, stored.value) : null;
            }
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: Decimal128Type { Scale: >= 0 } target }, isStrict: var strict } cast:
            {
                if (Of(cast.expr) is not { Type: not Date32Type } source) return null;
                if (source.Value is not { } value) return new(target, null);
                return DecimalMath.TryRescale(value, target.Scale - source.Scale, target.Precision, out Int128 result) ? new(target, result) : strict ? null : new(target, null);
            }
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: IntegerType target }, isStrict: var strict } cast:
            {
                if (Of(cast.expr) is not { Type: not Date32Type } source) return null;
                if (source.Value is not { } value) return new(target, null);
                Int128 whole = value / PowersOfTen.Int128s[source.Scale]; // toward zero
                if (ValueTypes.Visit<Holds, bool>(target, new(whole))) return new(target, whole);
                return strict || source.Type is not Decimal128Type ? null : new(target, null); // an integer wraps
            }
            case ScalarExpr.Unary { op.IsNegate: true } negated:
                return Of(negated.expr) is { Type: Decimal128Type } operand ? operand with { Value = -operand.Value } : null;
            case ScalarExpr.Unary { op.IsAbs: true } absolute:
                return Of(absolute.expr) is { Type: Decimal128Type } signed ? signed with { Value = signed.Value is { } any ? Int128.Abs(any) : null } : null;
            case ScalarExpr.Binary { op: var op } b when op.IsAdd || op.IsSubtract || op.IsMultiply || op.IsDivide:
            {
                if (Of(b.left) is not { } left || Of(b.right) is not { } right) return null;
                if (left.Type is not Decimal128Type && right.Type is not Decimal128Type || left.Type is Date32Type || right.Type is Date32Type) return null;
                Decimal128Type type = new(DecimalMath.MaxDigits, Math.Max(left.Scale, right.Scale));
                if (left.Value is not { } x || right.Value is not { } y || op.IsDivide && y == 0) return new(type, null);
                bool fits = op.IsMultiply ? DecimalMath.TryMultiply(x, y, type.Scale - left.Scale - right.Scale, out Int128 result)
                    : op.IsDivide ? DecimalMath.TryDivide(x, y, type.Scale + right.Scale - left.Scale, out result)
                    : DecimalMath.TryAdd(x, type.Scale - left.Scale, op.IsSubtract ? -y : y, type.Scale - right.Scale, out result);
                return fits ? new(type, result) : null;
            }
            // (Wide, a value has its sign or none on every bit above its own: so has the result.)
            case ScalarExpr.Binary { op: var bits } b when bits.IsBitAnd || bits.IsBitOr || bits.IsXor:
            {
                if (Of(b.left) is not { Type: IntegerType of } left || Of(b.right) is not { Type: IntegerType } right || !ValueTypes.Same(left.Type, right.Type)) return null;
                return left.Value is not { } x || right.Value is not { } y ? new(of, null) : new(of, bits.IsBitAnd ? x & y : bits.IsBitOr ? x | y : x ^ y);
            }
            case ScalarExpr.Function { func.IsDtOffsetMonths: true, args: [var moved, var by] } f when f.returnType.Equals(LogicalTypes.Date):
            {
                if (Of(moved) is not { Type: Date32Type } date || Of(by) is not { Type: Int32Type } months) return null;
                if (date.Value is not { } days || months.Value is not { } count) return new(date.Type, null);
                // Months that leave the calendar are left to fail, or not, where a row needs them.
                long day = s_epoch + (long)days;
                if (day < 0 || day > DateOnly.MaxValue.DayNumber) return null;
                DateOnly start = DateOnly.FromDayNumber((int)day);
                long month = start.Year * 12L + start.Month - 1 + (long)count;
                return month is >= 12 and < 120_000 ? new(date.Type, start.AddMonths((int)count).DayNumber - s_epoch) : null;
            }
            case ScalarExpr.Function { func.IsDtOffsetBy: true, args: [var from, ScalarExpr.Literal { value: LiteralValue.TimeSpan { Item: var by } }] }:
            {
                if (Of(from) is not { Type: Date32Type } date || by.Ticks % TimeSpan.TicksPerDay != 0) return null;
                if (date.Value is not { } days) return date;
                Int128 day = days + by.Days;
                return s_epoch + day is var number && number >= 0 && number <= DateOnly.MaxValue.DayNumber ? new(date.Type, day) : null;
            }
            default:
                return null;
        }
    }

    private const int s_epoch = IsoTemporal.UnixEpochDayNumber;

    /// <summary>Whether an integer type has a value.</summary>
    private readonly struct Holds(Int128 value) : INumericVisitor<bool>
    {
        public bool Visit<T>(bool floating) where T : unmanaged, INumber<T> => Int128.CreateTruncating(T.CreateSaturating(value)) == value;
    }

    private int Scale => Type is Decimal128Type d ? d.Scale : 0;

    /// <summary>The value as a literal of the IR, of its value but not always of its type (a literal has a scale of its own), or null where no literal holds it.</summary>
    public ScalarExpr? AsLiteral()
    {
        if (Value is not { } value) return ScalarExpr.NewLiteral(LiteralValue.NewNull(LogicalType.NewArrow(Type)));
        switch (Type)
        {
            case Date32Type:
                return ScalarExpr.NewLiteral(LiteralValue.NewDate(DateOnly.FromDayNumber(s_epoch + (int)value)));
            case Decimal128Type:
                // Unrounded: the scale is lowered where digits had to go.
                return DecimalScaling.TryUnscale(value, Scale, out decimal d) && d.Scale == Scale ? ScalarExpr.NewLiteral(LiteralValue.NewDecimal(d)) : null;
            case IntegerType when value >= long.MinValue && value <= long.MaxValue:
                return ScalarExpr.NewLiteral(LiteralValue.NewInt64((long)value));
            default:
                return null;
        }
    }
}
