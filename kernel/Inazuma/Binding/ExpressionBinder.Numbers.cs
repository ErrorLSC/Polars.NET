using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;

namespace Kaminari.Inazuma.Binding;

// Functions of numbers.
internal sealed partial class ExpressionBinder
{
    /// <summary>The register of a function of numbers. Null for another expression.</summary>
    private int? OfNumber(ScalarExpr e, string node)
    {
        switch (e)
        {
            case ScalarExpr.Binary { op.IsFloorDivide: true, right: ScalarExpr.Literal divisor } divided when Whole(divisor) is { } by and > 1 && TypeOf(divided.left) is (Int64Type or Int32Type) and { } whole
                && TypeOf(divisor) is { } same && ValueTypes.Same(whole, same):
                return Mapped(e, divided.left, whole, node, (in block, scratch) => whole is Int64Type ? BlockKernels.FloorDivide<long>(block, by, scratch) : BlockKernels.FloorDivide<int>(block, by, scratch));
            // The whole number at or below a quotient of integers: the quotient towards zero, one less where something is left over and the signs differ.
            case ScalarExpr.Binary { op.IsFloorDivide: true } divided when TypeOf(divided.left) is IntegerType whole && TypeOf(divided.right) is { } by && ValueTypes.Same(whole, by):
            {
                int x = Bind(divided.left, node), y = Bind(divided.right, node);
                if (x == None || y == None) return None;
                ScalarExpr quotient = ScalarExpr.NewBinary(BinaryOp.TruncatedDivide, Name(x), Name(y));
                if (!whole.IsSigned) return Bind(quotient, node);
                ScalarExpr zero = ScalarExpr.NewCast(ScalarExpr.NewLiteral(LiteralValue.NewInt32(0)), LogicalType.NewArrow(whole), false), one = ScalarExpr.NewCast(ScalarExpr.NewLiteral(LiteralValue.NewInt32(1)), LogicalType.NewArrow(whole), false);
                ScalarExpr rest = ScalarExpr.NewBinary(BinaryOp.Modulo, Name(x), Name(y));
                ScalarExpr below = ScalarExpr.NewBinary(BinaryOp.Or,
                    ScalarExpr.NewBinary(BinaryOp.And, ScalarExpr.NewBinary(BinaryOp.Lt, rest, zero), ScalarExpr.NewBinary(BinaryOp.Gt, Name(y), zero)),
                    ScalarExpr.NewBinary(BinaryOp.And, ScalarExpr.NewBinary(BinaryOp.Gt, rest, zero), ScalarExpr.NewBinary(BinaryOp.Lt, Name(y), zero)));
                return Bind(ScalarExpr.NewConditional(below, ScalarExpr.NewBinary(BinaryOp.Subtract, quotient, one), quotient), node);
            }
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: (IntegerType or FloatType or DoubleType) and var number } } c when TypeOf(c.expr) is BooleanType:
                return Mapped(e, c.expr, number, node, (target, input) => new BooleanCastStep(target, input, number));
            // .NET's conversion of a floating number: towards zero, and no farther than the type goes.
            case ScalarExpr.Cast { isStrict: false, targetType: LogicalType.Arrow { arrowType: IntegerType whole } } c when TypeOf(c.expr) is (FloatType or DoubleType) and var number:
                return Mapped(e, c.expr, whole, node, (target, input) => new SaturatingCastStep(target, input, number, whole));
            case ScalarExpr.Function { func: ScalarFunction.Round { mode: var mode }, args: { IsEmpty: false, Head: var number, Tail: var places } } when TypeOf(e) is { } rounded && Places(places) is { } digits:
                return Rounded(e, number, digits, mode.IsHalfToEven ? MidpointRounding.ToEven : mode.IsToZero ? MidpointRounding.ToZero : MidpointRounding.AwayFromZero, rounded, node);
            // The logarithms to the bases 2 and 10 have functions of their own, exact where the general one is not (1000 to the base 10).
            case ScalarExpr.Function { func.IsLog: true, args: [var number, ScalarExpr.Literal { value: LiteralValue.Float64 { Item: (2 or 10) and var to } }] } when TypeOf(number) is DoubleType && TypeOf(e) is DoubleType:
                return Mapped(e, number, DoubleType.Default, node, (in block, scratch, memo) => MathBlocks.Map<double>(block, to == 2 ? MathFunction.Log2 : MathFunction.Log10, scratch, memo));
            // A floating sort key as an integer in .NET's order (NaN first, -0.0 as 0.0).
            case ScalarExpr.Function { func.IsFloatOrderKey: true, args: [var number] } when TypeOf(number) is (FloatType or DoubleType) and var ordered && TypeOf(e) is Int64Type:
                return Mapped(e, number, Int64Type.Default, node, (in block, scratch) => ordered is FloatType ? MathBlocks.OrderKeys<float>(block, scratch) : MathBlocks.OrderKeys<double>(block, scratch));
            case ScalarExpr.Function { func.IsILogB: true, args: [var number] } when TypeOf(number) is (FloatType or DoubleType) and var scaled:
                return Mapped(e, number, Int32Type.Default, node, (in block, scratch) => scaled is FloatType ? MathBlocks.Exponents<float>(block, scratch) : MathBlocks.Exponents<double>(block, scratch));
            case ScalarExpr.Function { func: var f, args: [var number] } when OfOne(f) is { } function && TypeOf(number) is (FloatType or DoubleType) and var floating && ValueTypes.Same(TypeOf(e) ?? NullType.Default, floating):
                return Mapped(e, number, floating, node, (in block, scratch, memo) => floating is FloatType ? MathBlocks.Map<float>(block, function, scratch, memo) : MathBlocks.Map<double>(block, function, scratch, memo));
            case ScalarExpr.Function { func: var f, args: [var first, var second] } when OfTwo(f) is { } function && TypeOf(first) is (FloatType or DoubleType) and var floating
                && ValueTypes.Same(TypeOf(second) ?? NullType.Default, floating) && ValueTypes.Same(TypeOf(e) ?? NullType.Default, floating):
            {
                int x = Bind(first, node), y = Bind(second, node);
                if (x == None || y == None) return None;
                return Made(e, floating, [x, y], target => new MathStep2(target, x, y, floating, function));
            }
            case ScalarExpr.Function { func: { IsGreatestCommonDivisor: true } or { IsLeastCommonMultiple: true } or { IsCombinations: true }, args: [var first, var second] } f when TypeOf(first) is Int64Type && TypeOf(second) is Int64Type:
            {
                int x = Bind(first, node), y = Bind(second, node);
                if (x == None || y == None) return None;
                RowKernelStep.Kernel kernel = f.func switch
                {
                    { IsGreatestCommonDivisor: true } => static (inputs, scratch) => WholeNumberBlocks.GreatestDivisors(inputs[0], inputs[1], scratch),
                    { IsLeastCommonMultiple: true } => static (inputs, scratch) => WholeNumberBlocks.LeastMultiples(inputs[0], inputs[1], scratch),
                    _ => static (inputs, scratch) => WholeNumberBlocks.Combinations(inputs[0], inputs[1], scratch),
                };
                return f.func.IsCombinations ? Made(e, new Decimal128Type(38, 0), [x, y], target => new RowKernelStep(target, [x, y], kernel)) : Made(e, Int64Type.Default, [x, y], target => new RowKernelStep(target, [x, y], kernel));
            }
            case ScalarExpr.Function { func.IsFactorial: true, args: [var number] } when TypeOf(number) is Int64Type:
            {
                int input = Bind(number, node);
                return input == None ? None : Made(e, new Decimal128Type(38, 0), [input], target => new RowKernelStep(target, [input], static (inputs, scratch) => WholeNumberBlocks.Factorials(inputs[0], scratch)));
            }
            // Each operand is bound once: what of them is no number is compared by its register.
            case ScalarExpr.Function { func: ScalarFunction.Extremum { greatest: var greatest, rule: var rule }, args: [var first, var second] }:
            {
                int x = Bind(first, node), y = Bind(second, node);
                if (x == None || y == None) return None;
                IArrowType type = TypeOf(x);
                if (!ValueTypes.IsNumeric(type) || !ValueTypes.Same(type, TypeOf(y))) return Bind(ScalarExprOps.extremumWritten(greatest, rule, ValueTypes.IsFloating(type), Name(x), Name(y)), node);
                return Made(e, type, [x, y], target => new ExtremumStep(target, x, y, type, greatest, rule), Math.Max(_registers[x].Digits, _registers[y].Digits));
            }
            case ScalarExpr.Function { func.IsClamp: true, args: [var value, var least, var greatest] }:
            {
                int[] three = [Bind(value, node), Bind(least, node), Bind(greatest, node)];
                if (three.Contains(None) || BroughtTogether(three, node) is not { } type || !ValueTypes.IsNumeric(type)) return None;
                return Made(e, type, three, target => new ClampStep(target, three[0], three[1], three[2], type), three.Max(v => _registers[v].Digits));
            }
            // An Int32 whatever the number's type.
            case ScalarExpr.Function { func.IsSign: true, args: [var number] } when TypeOf(number) is IntegerType or FloatType or DoubleType or Decimal128Type:
            {
                int input = Bind(number, node);
                return input == None ? None : Made(e, Int32Type.Default, [input], target => new SignStep(target, input, TypeOf(input)));
            }
            case ScalarExpr.Function { func.IsSignBit: true, args: [var number] } when TypeOf(number) is (FloatType or DoubleType) and var signed:
                return Mapped(e, number, BooleanType.Default, node, (in block, scratch) => signed is FloatType ? MathBlocks.AreNegative<float>(block, scratch) : MathBlocks.AreNegative<double>(block, scratch));
            case ScalarExpr.Function { func.IsScaleB: true, args: [var number, var power] } when TypeOf(number) is (FloatType or DoubleType) and var scaled && TypeOf(power) is Int32Type:
            {
                int x = Bind(number, node), by = Bind(power, node);
                if (x == None || by == None) return None;
                return Made(e, scaled, [x, by], target => new ScaleStep(target, x, by, scaled));
            }
            case ScalarExpr.Function { func.IsFusedMultiplyAdd: true, args: [var first, var second, var added] } when TypeOf(first) is (FloatType or DoubleType) and var multiplied
                && ValueTypes.Same(TypeOf(second) ?? NullType.Default, multiplied) && ValueTypes.Same(TypeOf(added) ?? NullType.Default, multiplied):
            {
                int x = Bind(first, node), y = Bind(second, node), z = Bind(added, node);
                if (x == None || y == None || z == None) return None;
                return Made(e, multiplied, [x, y, z], target => new MultiplyAddStep(target, x, y, z, multiplied));
            }
            case ScalarExpr.Function { func: { IsFloor: true } or { IsCeil: true } or { IsTruncate: true }, args: [var number] } f when TypeOf(e) is Decimal128Type whole:
                return Rounded(e, number, 0, f.func.IsFloor ? MidpointRounding.ToNegativeInfinity : f.func.IsCeil ? MidpointRounding.ToPositiveInfinity : MidpointRounding.ToZero, whole, node);
            case ScalarExpr.Binary { op.IsPower: true } power when TypeOf(power.left) is (FloatType or DoubleType) and var raised && ValueTypes.Same(TypeOf(power.right) ?? NullType.Default, raised):
            {
                int x = Bind(power.left, node), y = Bind(power.right, node);
                if (x == None || y == None) return None;
                return Made(e, raised, [x, y], target => new MathStep2(target, x, y, raised, MathFunction2.Pow));
            }
            case ScalarExpr.Function { func: { IsBitLeftShift: true } or { IsBitRightShift: true }, args: [var bits, var count] } f when TypeOf(bits) is IntegerType moved && TypeOf(count) is Int32Type:
            {
                int x = Bind(bits, node), by = Bind(count, node);
                if (x == None || by == None) return None;
                return Made(e, moved, [x, by], target => new ShiftStep(target, x, by, StorageTypes.Of(moved), f.func.IsBitLeftShift));
            }
            case ScalarExpr.Function { func: { IsBitwiseCountOnes: true } or { IsBitwiseLeadingZeros: true } or { IsBitwiseTrailingZeros: true }, args: [var bits] } f when TypeOf(bits) is IntegerType of && TypeOf(e) is UInt32Type:
                return Mapped(e, bits, UInt32Type.Default, node, (in block, scratch) => BitBlocks.Counted(block, StorageTypes.Of(of), f.func.IsBitwiseCountOnes ? BitCount.Ones : f.func.IsBitwiseLeadingZeros ? BitCount.LeadingZeros : BitCount.TrailingZeros, scratch));
            default:
                return null;
        }

        static MathFunction? OfOne(ScalarFunction f) => f switch
        {
            { IsFloor: true } => MathFunction.Floor,
            { IsCeil: true } => MathFunction.Ceiling,
            { IsTruncate: true } => MathFunction.Truncate,
            { IsSqrt: true } => MathFunction.Sqrt,
            { IsCbrt: true } => MathFunction.Cbrt,
            { IsExp: true } => MathFunction.Exp,
            { IsLog: true } => MathFunction.Log,
            { IsSin: true } => MathFunction.Sin,
            { IsCos: true } => MathFunction.Cos,
            { IsTan: true } => MathFunction.Tan,
            { IsAsin: true } => MathFunction.Asin,
            { IsAcos: true } => MathFunction.Acos,
            { IsAtan: true } => MathFunction.Atan,
            { IsSinh: true } => MathFunction.Sinh,
            { IsCosh: true } => MathFunction.Cosh,
            { IsTanh: true } => MathFunction.Tanh,
            { IsAsinh: true } => MathFunction.Asinh,
            { IsAcosh: true } => MathFunction.Acosh,
            { IsAtanh: true } => MathFunction.Atanh,
            { IsLog2: true } => MathFunction.Log2,
            { IsLog10: true } => MathFunction.Log10,
            { IsGamma: true } => MathFunction.Gamma,
            { IsLogGamma: true } => MathFunction.LogGamma,
            { IsEvenFromZero: true } => MathFunction.Even,
            _ => null,
        };

        static MathFunction2? OfTwo(ScalarFunction f) => f switch
        {
            { IsLog: true } => MathFunction2.Log,
            { IsPow: true } => MathFunction2.Pow,
            { IsAtan2: true } => MathFunction2.Atan2,
            { IsIEEERemainder: true } => MathFunction2.Remainder,
            { IsFloorRemainder: true } => MathFunction2.FloorRemainder,
            { IsNextAfter: true } => MathFunction2.Next,
            _ => null,
        };
    }
}
