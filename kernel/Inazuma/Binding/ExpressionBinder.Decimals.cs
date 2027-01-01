using System.Runtime.InteropServices;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Kernels;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Binding;

// Decimal arithmetic, and the casts that must look at each value (SEMANTICS.md, Decimals and Casts): steps of their own,
// not programs, for they may fail the query, which depends on the rows an expression is computed for.
internal sealed partial class ExpressionBinder
{
    /// <summary>
    /// The branch of a conditional an expression is in: the rows where <paramref name="Test"/> (over registers) is true,
    /// or is not, among those of <paramref name="Outer"/>.
    /// </summary>
    private sealed record Guard(ScalarExpr Test, bool When, Guard? Outer)
    {
        public bool Equals(Guard? other) => other is not null && When == other.When && ExactExpressions.AreEqual(Test, other.Test) && Equals(Outer, other.Outer);

        public override int GetHashCode() => HashCode.Combine(Test, When, Outer);

        /// <summary>Whether the rows of <paramref name="inner"/> are all among these.</summary>
        public bool Covers(Guard? inner)
        {
            for (; inner is not null; inner = inner.Outer)
            {
                if (Equals(inner)) return true;
            }
            return false;
        }
    }

    /// <summary>The branch being bound; null outside of any.</summary>
    private Guard? _guard;

    /// <summary>A number as decimal arithmetic takes it: its register, its places, and the most digits its unscaled values have (often fewer than its type says).</summary>
    private readonly record struct Operand(int Register, int Scale, int Digits)
    {
        public DecimalOperand Bound => new(Register, Scale);
    }

    /// <summary>Sums, differences and products as operands, bound once each for the rows of a branch: a chain of thousands is asked for again at each of its steps.</summary>
    private readonly Dictionary<ScalarExpr, List<Operand>> _operands = [];

    /// <summary>The digits an integer type's values may have, or 0 for another type.</summary>
    private static int IntegerDigits(IArrowType type) => type is IntegerType integer ? ArrowWidening.Digits(integer) : 0;

    /// <summary>The digits of a decimal type, which its values may all have, or 0 for another type.</summary>
    private static int OwnDigits(IArrowType type) => type switch { Decimal128Type wide => wide.Precision, Decimal64Type narrow => narrow.Precision, _ => 0 };

    /// <summary>The types decimal arithmetic takes: integers, and decimals with places (a negative scale has no kernel).</summary>
    private static bool IsExact(IArrowType? type) => type is Decimal128Type { Scale: >= 0 } or IntegerType;

    /// <summary>The type of an expression over registers.</summary>
    private IArrowType? TypeOf(ScalarExpr e) => LogicalTypeOf(e) is LogicalType.Arrow { arrowType: var type } ? type : null;

    /// <summary>The type of an expression over registers, found once for each of its parts: who binds a sum of thousands asks for that of every sum within it, again and again.</summary>
    private LogicalType LogicalTypeOf(ScalarExpr e)
    {
        if (e is ScalarExpr.Column c) return LogicalType.NewArrow(TypeOf(Number(c.name)));
        if (_types.TryGetValue(e, out LogicalType? known)) return known;
        return _types[e] = SchemaInference.inferScalarTypeKnown(_arithmetic, Schema(e), e);
    }

    private readonly Dictionary<ScalarExpr, LogicalType> _types = new(ReferenceEqualityComparer.Instance);
    private readonly FSharpRef<Dictionary<ScalarExpr, LogicalType>> _arithmetic = new(null!); // of the parts it went through (a register's type is what it is)

    /// <summary>The register of a decimal computation or of a cast that checks its values; null for another expression.</summary>
    private int? Checked(ScalarExpr e, string node)
    {
        switch (e)
        {
            case ScalarExpr.Binary { op: var o } b when o.IsAdd || o.IsSubtract || o.IsMultiply || o.IsDivide || o.IsModulo:
            {
                if (TypeOf(e) is not Decimal128Type type || !IsExact(TypeOf(b.left)) || !IsExact(TypeOf(b.right))) return null;
                return Arithmetic(e, o.IsAdd ? DecimalOp.Add : o.IsSubtract ? DecimalOp.Subtract : o.IsMultiply ? DecimalOp.Multiply : o.IsDivide ? DecimalOp.Divide : DecimalOp.Remainder, b.left, b.right, type, node);
            }
            case ScalarExpr.Unary { op: { IsNegate: true } or { IsAbs: true } } u when TypeOf(u.expr) is Decimal128Type type:
            {
                int operand = Bind(u.expr, node); // as it is: the result has its type
                return operand == None ? None : Convert(new(operand, type.Scale, _registers[operand].Digits), u.op.IsAbs ? PlainConversion.Abs : PlainConversion.Negate, type, e);
            }
            case ScalarExpr.Function { func.IsDecimalToFloating: true, args: [var value], returnType: LogicalType.Arrow { arrowType: FloatType or DoubleType } floating } when TypeOf(value) is Decimal128Type { Scale: >= 0 }:
                return AsOperand(value, node) is { } number ? Convert(number, floating.arrowType is FloatType ? PlainConversion.ToSingle : PlainConversion.ToDouble, floating.arrowType, e) : None;
            // (.NET's conversion is null where it has no value; SQL's cast fails.)
            case ScalarExpr.Function { func.IsFloatingToDecimal: true, args: [var value], returnType: LogicalType.Arrow { arrowType: Decimal128Type { Scale: >= 0 } made } } when TypeOf(value) is FloatType or DoubleType:
                return OfFloating(e, value, made, strict: false, once: false, node);
            case ScalarExpr.Function { func.IsCheckedFloatingToDecimal: true, args: [var value, var guard], returnType: LogicalType.Arrow { arrowType: Decimal128Type { Scale: >= 0 } made } } when IsTrue(guard) && TypeOf(value) is FloatType or DoubleType:
                return OfFloating(e, value, made, strict: true, once: false, node);
            case ScalarExpr.Function { func.IsCheckedCast: true, args: [var value, var guard], returnType: LogicalType.Arrow { arrowType: Decimal128Type { Scale: >= 0 } made } } when IsTrue(guard) && TypeOf(value) is FloatType or DoubleType:
                return OfFloating(e, value, made, strict: true, once: true, node);
            case ScalarExpr.Function { func.IsRescaleOrNull: true, args: [var value], returnType: LogicalType.Arrow { arrowType: Decimal128Type { Scale: >= 0 } made } } when TypeOf(value) is { } given && (given is FloatType or DoubleType || IsExact(given)):
                return IsExact(given) ? ToDecimal(e, value, false, true, made, node) : OfFloating(e, value, made, strict: false, once: true, node);
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: Decimal128Type { Scale: >= 0 } } } c when TypeOf(c.expr) is BooleanType:
                return Bind(ScalarExpr.NewCast(ScalarExpr.NewCast(c.expr, LogicalTypes.Int32, true), c.targetType, c.isStrict), node);
            // A number is true where it is not 0, a NaN too.
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: BooleanType } } c when TypeOf(c.expr) is IntegerType or FloatType or DoubleType:
                return Bind(ScalarExpr.NewBinary(BinaryOp.NotEq, c.expr, ScalarExpr.NewCast(ScalarExpr.NewLiteral(LiteralValue.NewInt32(0)), LogicalType.NewArrow(TypeOf(c.expr)!), false)), node);
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: var target } } c when TypeOf(c.expr) is { } source && IsExact(source) && IsExact(target):
                if (target is Decimal128Type t) return ToDecimal(e, c.expr, c.isStrict, false, t, node);
                // Integers to integers wrap, or are known to fit: only a strict cast looks at them.
                return source is Decimal128Type || c.isStrict && !FilterShapes.castKeepsValues(source, target) ? ToInteger(e, c, source, target, node) : null;
            case ScalarExpr.Function { func.IsCheckedRescale: true, args: [var value, var guard], returnType: LogicalType.Arrow { arrowType: Decimal128Type { Scale: >= 0 } rescaled } } when IsTrue(guard) && IsExact(TypeOf(value)):
                return ToDecimal(e, value, true, true, rescaled, node);
            // A checked conversion that every row takes is a strict cast; its guard is for a branch otherwise.
            case ScalarExpr.Function { func.IsCheckedNarrow: true, args: [var value, var guard], returnType: LogicalType.Arrow { arrowType: IntegerType } narrow } when IsTrue(guard):
            {
                if (TypeOf(value) is not { } source) return null;
                if (source is FloatType or DoubleType) return ToInteger(e, value, source, narrow.arrowType, true, node);
                if (!IsExact(source)) return null;
                ScalarExpr cast = ScalarExpr.NewCast(value, narrow, true);
                return FilterShapes.castKeepsValues(source, narrow.arrowType) ? Bind(cast, node) : ToInteger(e, (ScalarExpr.Cast)cast, source, narrow.arrowType, node, ofNet: true);
            }
            case ScalarExpr.Function { func.IsNarrowOrNull: true, args: [var value], returnType: LogicalType.Arrow { arrowType: IntegerType } narrow }:
            {
                if (TypeOf(value) is not { } source) return null;
                if (source is FloatType or DoubleType) return ToInteger(e, value, source, narrow.arrowType, false, node);
                if (!IsExact(source)) return null;
                bool keeps = FilterShapes.castKeepsValues(source, narrow.arrowType);
                ScalarExpr cast = ScalarExpr.NewCast(value, narrow, keeps);
                return keeps ? Bind(cast, node) : ToInteger(e, (ScalarExpr.Cast)cast, source, narrow.arrowType, node);
            }
            case ScalarExpr.Function { func: ScalarFunction.AssertCount { check: var check }, args: [var count, var value, var guard] } when IsTrue(guard) && TypeOf(count) is IntegerType counts:
            {
                int counted = Bind(counts is Int64Type ? count : ScalarExpr.NewCast(count, LogicalTypes.Int64, false), node), values = Bind(value, node);
                if (counted == None || values == None) return None;
                // On a row of another branch the value stands for nothing.
                int target = Add(_registers[values].Type, e, _guard ?? Under(values), _registers[values].Digits);
                Steps.Add(new CountCheckStep(target, counted, values, check, Active(node)));
                return target;
            }
            default:
                return null;
        }
    }

    private int Arithmetic(ScalarExpr e, DecimalOp op, ScalarExpr left, ScalarExpr right, Decimal128Type type, string node) =>
        Operands(op, left, right, node) is var (l, r) ? Arithmetic(e, op, l, r, type, node) : None;

    // (`written`: the places the plan gives the result, where those of the type are fewer.)
    private int Arithmetic(ScalarExpr e, DecimalOp op, Operand l, Operand r, Decimal128Type type, string node, int written = 0)
    {
        int moved = type.Scale - l.Scale - r.Scale;
        // What is left of a division has at least the places of both operands (which may have fewer than their types say).
        if (op == DecimalOp.Remainder && type.Scale < Math.Max(l.Scale, r.Scale)) return None;
        int digits = op switch
        {
            DecimalOp.Remainder => Math.Min(DecimalMath.MaxDigits, Math.Min(l.Digits - l.Scale, r.Digits - r.Scale) + type.Scale), // no further from zero than either operand
            DecimalOp.Multiply => l.Digits + r.Digits + moved + (moved < 0 ? 1 : 0), // rounded up, 9.99 is 10.0
            DecimalOp.Divide => l.Digits + type.Scale + r.Scale - l.Scale, // at most the dividend: the divisor is 1 or more
            _ => Math.Max(l.Digits + type.Scale - l.Scale, r.Digits + type.Scale - r.Scale) + 1,
        };
        written = Math.Max(written, type.Scale);
        return Failing(e, type, [l.Register, r.Register], true, digits + written - type.Scale > DecimalMath.MaxDigits, digits, node,
            (target, active, shown) => new DecimalStep(target, op, l.Bound, r.Bound, type.Scale, written, active!, shown));
    }

    /// <summary>What an operation takes; null when it does not have both. A constant is without the zeros it ends in: beside the places a sum has anyway they are no gain.</summary>
    private (Operand Left, Operand Right)? Operands(DecimalOp op, ScalarExpr left, ScalarExpr right, string node)
    {
        bool trims = op is DecimalOp.Add or DecimalOp.Subtract or DecimalOp.Multiply;
        bool isFirstConstant = trims && Constant.Of(left) is not null;
        // Both, so that what either refuses is named.
        Operand? first = isFirstConstant ? null : AsOperand(left, node);
        Operand? second = AsOperand(trims ? Trimmed(right, op == DecimalOp.Multiply ? 0 : first?.Scale ?? DecimalMath.MaxDigits) : right, node);
        if (isFirstConstant) first = AsOperand(Trimmed(left, op == DecimalOp.Multiply ? 0 : second?.Scale ?? DecimalMath.MaxDigits), node);
        return first is { } l && second is { } r ? (l, r) : null;
    }

    /// <summary>A constant without the zeros it ends in, with <paramref name="least"/> places at least; any other expression as it is.</summary>
    private static ScalarExpr Trimmed(ScalarExpr e, int least)
    {
        if (Constant.Of(e) is not { Type: Decimal128Type { Scale: > 0 } type, Value: { } value }) return e;
        int places = Math.Max(Math.Min(least, type.Scale), PlacesOf(value, type.Scale));
        return places == type.Scale ? e : ScalarExpr.NewCast(e, LogicalType.NewArrow(new Decimal128Type(Math.Max(1, DecimalMath.Digits(value / PowersOfTen.Int128s[type.Scale - places])), places)), true);
    }

    /// <summary>The places an unscaled value of <paramref name="scale"/> places needs: those before the zeros it ends in.</summary>
    private static int PlacesOf(Int128 value, int scale)
    {
        if (value == 0) return 0;
        for (; scale > 0 && value % 10 == 0; scale--) value /= 10;
        return scale;
    }

    /// <summary>The places the values of a decimal or an integer are known to need: often fewer than its type has. Null for another type.</summary>
    private int? Places(ScalarExpr e)
    {
        Depth.check();
        if (Constant.Of(e) is { Type: Decimal128Type { Scale: >= 0 and var given }, Value: var known }) return PlacesOf(known ?? 0, given);
        if (TypeOf(e) is not { } type || !IsExact(type)) return null;
        if (type is not Decimal128Type { Scale: var scale }) return 0;
        int? needed = e switch
        {
            ScalarExpr.Cast c => Places(c.expr),
            ScalarExpr.Unary { op: { IsNegate: true } or { IsAbs: true } } u => Places(u.expr),
            ScalarExpr.Binary b when b.op.IsAdd || b.op.IsSubtract => Places(b.left) is { } l && Places(b.right) is { } r ? Math.Max(l, r) : null,
            ScalarExpr.Binary { op.IsMultiply: true } b => Places(b.left) + Places(b.right),
            ScalarExpr.Conditional c => Places(c.ifTrue) is { } l && Places(c.ifFalse) is { } r ? Math.Max(l, r) : null,
            _ => null,
        };
        return Math.Min(scale, needed ?? scale);
    }

    /// <summary>
    /// What a sum adds up instead of <paramref name="value"/>: the same numbers with the places they need, where the plan gives them more
    /// (.NET's decimals are of 18). Null where it does not.
    /// </summary>
    public ScalarExpr? WithFewerPlaces(ScalarExpr value, Scope scope, string node)
    {
        if (InRegisters(value, scope, node) is not { } e || TypeOf(e) is not Decimal128Type { Scale: >= 0 } type || Places(e) is not { } places || places >= type.Scale) return null;
        return With(value, LogicalType.NewArrow(new Decimal128Type(DecimalMath.MaxDigits, places)));

        static ScalarExpr With(ScalarExpr e, LogicalType type) => e is ScalarExpr.Conditional c ? ScalarExpr.NewConditional(c.test, With(c.ifTrue, type), With(c.ifFalse, type)) : ScalarExpr.NewCast(e, type, false);
    }

    /// <summary>
    /// The value of <paramref name="e"/>, a decimal or an integer, for decimal arithmetic: without the casts around it
    /// that are known to change no value. The front ends widen the operands of a product to the places of both; without
    /// those casts the product of the unscaled values is the result's.
    /// </summary>
    private Operand? AsOperand(ScalarExpr e, string node)
    {
        if (Constant.Of(e) is null)
        {
            if (e is ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: Decimal128Type type } } cast && TypeOf(cast.expr) is { } source && (source is Decimal128Type || IntegerDigits(source) > 0))
            {
                if (AsOperand(cast.expr, node) is not { } inner) return null;
                if (type.Scale >= inner.Scale && inner.Digits + type.Scale - inner.Scale <= type.Precision) return inner;
            }
            // Arithmetic with more places than its operands have: with theirs alone, the same number.
            else if (e is ScalarExpr.Binary { op: var o } b && (o.IsAdd || o.IsSubtract || o.IsMultiply) && TypeOf(e) is Decimal128Type { Scale: > 0 } wide && IsExact(TypeOf(b.left)) && IsExact(TypeOf(b.right)))
            {
                foreach (Operand held in _operands.GetValueOrDefault(e) ?? [])
                {
                    if (_registers[held.Register].Under is not { } under || under.Covers(_guard)) return held;
                }
                DecimalOp op = o.IsAdd ? DecimalOp.Add : o.IsSubtract ? DecimalOp.Subtract : DecimalOp.Multiply;
                if (Operands(op, b.left, b.right, node) is not var (l, r)) return null;
                int places = op == DecimalOp.Multiply ? l.Scale + r.Scale : Math.Max(l.Scale, r.Scale);
                bool isNarrower = places < wide.Scale;
                int made = isNarrower ? Arithmetic(e, op, l, r, new(DecimalMath.MaxDigits, places), node, wide.Scale) : Bind(e, node);
                if (made == None) return null;
                Operand operand = new(made, isNarrower ? places : wide.Scale, _registers[made].Digits);
                if (_operands.TryGetValue(e, out List<Operand>? others)) others.Add(operand);
                else _operands.Add(e, [operand]);
                return operand;
            }
            else if (TypeOf(e) is { } integer && IntegerDigits(integer) is > 0 and var digits)
            {
                e = ScalarExpr.NewCast(e, LogicalType.NewArrow(new Decimal128Type(digits, 0)), true);
            }
        }
        int register = Bind(e, node);
        if (register == None) return null;
        return TypeOf(register) switch
        {
            Decimal128Type d => new(register, d.Scale, _registers[register].Digits),
            _ => Bind(ScalarExpr.NewCast(e, LogicalType.NewArrow(new Decimal128Type(IntegerDigits(TypeOf(register)), 0)), true), node) is var wide and not None ? new(wide, 0, _registers[wide].Digits) : null,
        };
    }

    private int ToDecimal(ScalarExpr e, ScalarExpr value, bool strict, bool awayFromZero, Decimal128Type type, string node)
    {
        // Integers as they are, when the target has room for all of them and no places.
        if (TypeOf(value) is not Decimal128Type and { } integer && type.Scale == 0 && type.Precision >= IntegerDigits(integer))
        {
            int integers = Bind(value, node);
            return integers == None ? None : Convert(new(integers, 0, IntegerDigits(integer)), PlainConversion.OfIntegers, type, e);
        }
        if (AsOperand(value, node) is not { } source) return None;
        int moved = type.Scale - source.Scale, digits = source.Digits + moved + (moved < 0 ? 1 : 0);
        bool mayFail = digits > type.Precision;
        if (moved == 0 && !mayFail)
        {
            // The same values, under a type of its own where that is another.
            return TypeOf(source.Register) is Decimal128Type own && own.Precision == type.Precision ? source.Register
                : Made(e, type, [source.Register], target => new SameStorageStep(target, source.Register), source.Digits);
        }
        return Failing(e, type, [source.Register], strict, mayFail, digits, node, (target, active, shown) => new DecimalCastStep(target, source.Bound, type, awayFromZero, active, shown));
    }

    /// <summary>Floating values as decimals: as .NET has them, or rounded <paramref name="once"/> as SQL's casts do; where there is none it is null, or fails the query where it is <paramref name="strict"/> (of .NET's: where .NET has one).</summary>
    private int OfFloating(ScalarExpr e, ScalarExpr value, Decimal128Type type, bool strict, bool once, string node)
    {
        int numbers = Bind(value, node);
        if (numbers == None) return None;
        bool isSingle = TypeOf(numbers) is FloatType;
        return Failing(e, type, [numbers], strict, true, type.Precision, node, (target, active, shown) => new FloatingToDecimalStep(target, numbers, isSingle, type, once, active, shown));
    }

    private int ToInteger(ScalarExpr e, ScalarExpr.Cast cast, IArrowType from, IArrowType type, string node, bool ofNet = false)
    {
        Operand source;
        if (from is Decimal128Type)
        {
            if (AsOperand(cast.expr, node) is not { } number) return None;
            source = number;
        }
        else
        {
            int integers = Bind(cast.expr, node);
            if (integers == None) return None;
            source = new(integers, 0, IntegerDigits(from));
        }
        // Whether fewer digits than the type's own are left: every number of those fits.
        bool mayFail = source.Digits - source.Scale >= IntegerDigits(type) || type is UInt8Type or UInt16Type or UInt32Type or UInt64Type;
        return Failing(e, type, [source.Register], cast.isStrict, mayFail, 0, node,
            (target, active, shown) => new IntegerCastStep(target, source.Bound, from, type, active, ofNet ? null : shown));
    }

    /// <summary>The whole part of floating values as integers of <paramref name="type"/>: one beyond its range, or a NaN, fails the query where it is <paramref name="strict"/>, else it is null.</summary>
    private int ToInteger(ScalarExpr e, ScalarExpr value, IArrowType from, IArrowType type, bool strict, string node)
    {
        int numbers = Bind(value, node);
        return numbers == None ? None : Failing(e, type, [numbers], strict, true, 0, node, (target, active, shown) => new FloatingToIntegerStep(target, numbers, from, type, active, shown));
    }

    /// <summary>
    /// A new register for what a step that may fail the query makes of <paramref name="inputs"/>. Where it is
    /// <paramref name="strict"/> and a value <paramref name="mayFail"/>, it fails on the rows of the branch being bound alone,
    /// and holds no value outside of them; strict otherwise, it looks at every row and fails on none; not strict, it has no
    /// rows to fail on (null) and gives null for such a value.
    /// </summary>
    private int Failing(ScalarExpr e, IArrowType type, ReadOnlySpan<int> inputs, bool strict, bool mayFail, int digits, string node, Func<int, ActiveRows?, ScalarExpr, Step> step)
    {
        bool fails = strict && mayFail;
        ActiveRows? active = !strict ? null : fails ? Active(node) : ActiveRows.All;
        int target = Add(type, e, fails ? _guard : Under(inputs), digits);
        Steps.Add(step(target, active, _registers[target].Shown));
        return target;
    }

    private int Convert(Operand source, PlainConversion conversion, IArrowType type, ScalarExpr e) =>
        Made(e, type, [source.Register], target => new PlainConversionStep(target, source.Bound, conversion), source.Digits);

    /// <summary>The rows of the branch being bound, its tests computed into registers.</summary>
    private ActiveRows Active(string node)
    {
        if (_guard is null) return ActiveRows.All;
        List<(int, bool)> tests = [];
        Guard? branch = _guard;
        for (Guard? g = branch; g is not null; g = g.Outer)
        {
            _guard = g.Outer; // a test is computed for the rows around its conditional
            int test = Bind(g.Test, node);
            if (test != None) tests.Add((test, g.When)); // else it is refused, and noted
        }
        _guard = branch;
        return new([.. tests]);
    }

    /// <summary>The rows outside of which one of the registers holds no value to be read: the innermost branch among theirs.</summary>
    private Guard? Under(params ReadOnlySpan<int> registers)
    {
        Guard? inner = null;
        foreach (int r in registers)
        {
            if (_registers[r].Under is { } under && (inner is null || inner.Covers(under))) inner = under;
        }
        return inner;
    }

    /// <summary>
    /// The rows outside of which a conditional of <paramref name="test"/> holds no value to be read: what a branch computed
    /// for its own rows alone is not read on the others.
    /// </summary>
    private Guard? UnderBranches(PredicateProgram test, params ReadOnlySpan<int> branches)
    {
        foreach (int branch in branches)
        {
            if (_registers[branch].Under?.Covers(_guard) == false) return _guard;
        }
        return Under([.. test.Inputs, .. branches]);
    }

    /// <summary>
    /// Binds the branch of a conditional: what may fail in it does so on its own rows alone. What it computes for the rows
    /// around the branch too (it cannot fail, or is known already) stays usable there.
    /// </summary>
    private int InBranch(ScalarExpr test, bool when, Func<int> bind)
    {
        Guard? outer = _guard;
        _guard = new(test, when, outer);
        int register = bind();
        _guard = outer;
        return register;
    }

    /// <summary>A register of decimals brought to the scale of <paramref name="type"/>, the type of the values it is one of; a value without room there fails the query.</summary>
    private int Aligned(int register, IArrowType type, string node) =>
        type is Decimal128Type target && TypeOf(register) is Decimal128Type own && own.Scale != target.Scale
            ? Bind(ScalarExpr.NewCast(Name(register), LogicalType.NewArrow(target), true), node)
            : register;

    /// <summary>
    /// A comparison of decimals of two scales, or of a decimal with an integer, as one of decimals of the larger scale;
    /// null for another expression.
    /// </summary>
    private ScalarExpr? SameScale(ScalarExpr e, string node)
    {
        if (e is not ScalarExpr.Binary b || !IsComparison(b.op) || b.left is ScalarExpr.Literal || b.right is ScalarExpr.Literal) return null;
        if (TypeOf(b.left) is not { } x || TypeOf(b.right) is not { } y || ValueTypes.Same(x, y)) return null;
        if (x is not Decimal128Type && y is not Decimal128Type || !IsExact(x) || !IsExact(y)) return null;
        Operand? first = AsOperand(b.left, node), second = AsOperand(b.right, node);
        if (first is not { } l || second is not { } r) return null;
        int scale = Math.Max(l.Scale, r.Scale), digits = Math.Max(l.Digits - l.Scale, r.Digits - r.Scale) + scale;
        Decimal128Type type = new(Math.Min(digits, DecimalMath.MaxDigits), scale);
        return ScalarExpr.NewBinary(b.op, Name(Comparable(l)), Name(Comparable(r)));

        // At the larger scale a value may have more than 38 digits, but no value of the other operand (which is at that
        // scale already) has: any number beyond them compares as it does.
        int Comparable(Operand operand)
        {
            if (operand.Scale == scale) return operand.Register;
            if (operand.Digits + scale - operand.Scale <= DecimalMath.MaxDigits) return Aligned(operand.Register, type, node);
            return Made(e, type, [operand.Register], target => new DecimalCompareStep(target, operand.Bound, scale), DecimalMath.MaxDigits);
        }
    }

    private static bool IsComparison(BinaryOp op) => op.IsEq || op.IsNotEq || op.IsLt || op.IsLtEq || op.IsGt || op.IsGtEq || op.IsEqMissing || op.IsNotEqMissing;

    private int ConstantOf(Constant constant, ScalarExpr shown)
    {
        if (constant.Value is not { } value) return Literal(LiteralValue.NewNull(LogicalType.NewArrow(constant.Type)), shown);
        return Literal(constant.Type, ValueTypes.Visit<Writer, byte[]>(constant.Type, new(StoredScalar.Integer(value), constant.Type)), shown);
    }

    /// <summary>The digits of a literal's value (0 for other types than decimals).</summary>
    private static int LiteralDigits(IArrowType type, byte[]? bytes) => type is not Decimal128Type ? 0 : bytes is null ? 1 : DecimalMath.Digits(MemoryMarshal.Read<Int128>(bytes));
}
