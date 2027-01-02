using System.Runtime.InteropServices;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Kernels;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Binding;

// Decimals of at most 18 digits in 64 bits. A column that comes so has two registers: the one it is held in, and the one it is named by, of 128 bits, which a step fills from the
// other before it is first read (Pipeline.Widened). Everything that binds a name reads that one, and need know nothing of this; who can compute with 64 bits asks for the other.
internal sealed partial class ExpressionBinder
{
    private readonly Dictionary<int, int> _held = []; // by the register that names a column, the one that holds it in 64 bits
    private readonly Dictionary<int, int> _named = []; // and the other way round

    /// <summary>By the register that names a column of decimals, the one that holds it in 64 bits, of those held so.</summary>
    public IReadOnlyDictionary<int, int> HeldNarrow => _held;

    /// <summary>The register a column is held in: what goes on to another stage or pipeline where nothing is computed of it.</summary>
    public int Held(int register) => _held.GetValueOrDefault(register, register);

    /// <summary>The register a column held in <paramref name="register"/> is named by.</summary>
    public int Named(int register) => _named.GetValueOrDefault(register, register);

    /// <summary>A register for a column of what is read, by which it is named: where it comes in 64 bits, one of 128 beside that.</summary>
    private int AddColumn(IArrowType type, Meaning meaning, int digits)
    {
        int held = Add(type, meaning, null, digits);
        if (type is not Decimal64Type narrow) return held;
        int named = Add(new Decimal128Type(narrow.Precision, narrow.Scale), meaning, null, digits);
        _held.Add(named, held);
        _named.Add(held, named);
        return named;
    }

    /// <summary>An expression over registers that reads the columns held in 64 bits there; null: it reads none.</summary>
    private ScalarExpr? OverHeld(ScalarExpr e)
    {
        if (_held.Count == 0) return null;
        bool any = false;
        ScalarExpr over = ScalarExprOps.substitute(FuncConvert.FromFunc<string, FSharpOption<ScalarExpr>>(name =>
        {
            if (!int.TryParse(name, out int register) || !_held.TryGetValue(register, out int held)) return FSharpOption<ScalarExpr>.None;
            any = true;
            return Name(held);
        }), e);
        return any ? over : null;
    }

    private readonly Dictionary<ScalarExpr, List<int>> _knownNarrow = new(new ExactExpressions());

    /// <summary>
    /// A register with the values of <paramref name="e"/>, decimals over registers, in 64 bits: of a column held so, whatever is cast to more digits at its scale, and of conditionals and
    /// coalesced values of such ones and constants. <see cref="None"/> for any other, nothing noted, and where a part is not supported (noted).
    /// </summary>
    private int Narrow(ScalarExpr e, string node)
    {
        if (_held.Count == 0 || !ReadsHeld(e) || TypeOf(e) is not Decimal128Type { Scale: >= 0 and var scale } || NarrowDigits(e, scale) is null) return None;
        return Narrowed(e, scale, node);
    }

    /// <summary>
    /// The register rows are ordered, grouped or matched by where a key's values are <paramref name="expression"/>'s, bound as <paramref name="register"/>: of decimals that are had in 64 bits
    /// the one of those, of the digits the expression has where it is <paramref name="typed"/> (whoever reads the key behind it then has its type).
    /// </summary>
    public int KeyOf(int register, ScalarExpr expression, Scope scope, string node, bool typed) =>
        register != None && TypeOf(register) is Decimal128Type && InRegisters(expression, scope, node) is { } e && (typed ? NarrowTyped(e, node) : Narrow(e, node)) is var narrow and not None ? narrow : register;

    /// <summary>As <see cref="Narrow"/>, a register of the digits the expression has; <see cref="None"/> where those are more than 64 bits hold.</summary>
    private int NarrowTyped(ScalarExpr e, string node)
    {
        if (TypeOf(e) is not Decimal128Type { Precision: <= MostDigits and var digits, Scale: var scale } || Narrow(e, node) is not (var narrow and not None)) return None;
        if (TypeOf(narrow) is Decimal64Type own && own.Precision == digits) return narrow;
        if (_typed.TryGetValue((narrow, digits), out int known)) return known;
        int target = Add(new Decimal64Type(digits, scale), _registers[narrow].Meaning, _registers[narrow].Under, _registers[narrow].Digits);
        Steps.Add(new SameStorageStep(target, narrow));
        return _typed[(narrow, digits)] = target;
    }

    private readonly Dictionary<(int Register, int Digits), int> _typed = [];

    private bool ReadsHeld(ScalarExpr e) => e switch
    {
        ScalarExpr.Column c => _held.ContainsKey(Number(c.name)),
        ScalarExpr.Cast c => ReadsHeld(c.expr),
        ScalarExpr.Conditional c => ReadsHeld(c.ifTrue) || ReadsHeld(c.ifFalse),
        ScalarExpr.Coalesce c => c.exprs.Any(ReadsHeld),
        _ => false,
    };

    // The most digits its values have, where they are had in 64 bits with `scale` places, none of them computed; else null.
    private int? NarrowDigits(ScalarExpr e, int scale)
    {
        Depth.check();
        if (KnownAt(e, scale, out long? value)) return DecimalMath.Digits(value ?? 0);
        switch (e)
        {
            case ScalarExpr.Column c:
                return _held.TryGetValue(Number(c.name), out int held) && _registers[held] is { Type: Decimal64Type own } register && own.Scale == scale ? register.Digits : null;
            // (One to fewer digits than the values may have looks at each.)
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: Decimal128Type to } } c when to.Scale == scale:
                return NarrowDigits(c.expr, scale) is { } digits && digits <= to.Precision ? digits : null;
            case ScalarExpr.Conditional c:
                return NarrowDigits(c.ifTrue, scale) is { } first && NarrowDigits(c.ifFalse, scale) is { } second ? Math.Max(first, second) : null;
            case ScalarExpr.Coalesce { exprs.IsEmpty: false } c:
                int most = 1;
                foreach (ScalarExpr part in c.exprs)
                {
                    if (NarrowDigits(part, scale) is not { } of) return null;
                    most = Math.Max(most, of);
                }
                return most;
            default:
                return null;
        }
    }

    // Whether it is a null or a decimal constant of which 64 bits hold the value with `scale` places, and that.
    private static bool KnownAt(ScalarExpr e, int scale, out long? value)
    {
        value = null;
        if (e is ScalarExpr.Literal { value: LiteralValue.Null } || e is ScalarExpr.Cast { expr: var inner } && KnownAt(inner, scale, out long? none) && none is null) return true;
        if (Constant.Of(e) is not { Type: Decimal128Type { Scale: >= 0 and var own }, Value: var known }) return false;
        if (known is not { } unscaled) return true;
        int moved = scale - own;
        if (moved < 0 && unscaled % PowersOfTen.Int128s[-moved] != 0 || DecimalMath.Digits(unscaled) + moved > MostDigits) return false;
        value = (long)(moved < 0 ? unscaled / PowersOfTen.Int128s[-moved] : unscaled * PowersOfTen.Int128s[moved]);
        return true;
    }

    /// <summary>The digits that 64 bits hold any decimal of.</summary>
    private const int MostDigits = 18;

    private int Narrowed(ScalarExpr e, int scale, string node)
    {
        if (e is ScalarExpr.Column c) return Held(Number(c.name));
        bool isKnown = KnownAt(e, scale, out long? value);
        if (!isKnown && e is ScalarExpr.Cast cast) return Narrowed(cast.expr, scale, node);
        foreach (int known in _knownNarrow.GetValueOrDefault(e) ?? [])
        {
            if (_registers[known].Under is not { } under || under.Covers(_guard)) return known;
        }
        int register = e switch
        {
            _ when isKnown => Literal(new Decimal64Type(MostDigits, scale), value is { } stored ? [.. MemoryMarshal.AsBytes<long>([stored])] : null, e),
            ScalarExpr.Conditional x => Chosen(x),
            ScalarExpr.Coalesce x => First(x),
            _ => None,
        };
        if (register == None) return None;
        if (_knownNarrow.TryGetValue(e, out List<int>? others)) others.Add(register);
        else _knownNarrow.Add(e, [register]);
        return register;

        int Chosen(ScalarExpr.Conditional x)
        {
            if (Predicate(x.test, node) is not { } test) return None;
            int ifTrue = InBranch(x.test, true, () => Narrowed(x.ifTrue, scale, node)), ifFalse = InBranch(x.test, false, () => Narrowed(x.ifFalse, scale, node));
            if (ifTrue == None || ifFalse == None) return None;
            int target = Add(new Decimal64Type(MostDigits, scale), x, UnderBranches(test, ifTrue, ifFalse), Math.Max(_registers[ifTrue].Digits, _registers[ifFalse].Digits));
            Steps.Add(new ConditionalStep(target, test, ifTrue, ifFalse, _registers[target].Storage));
            return target;
        }

        int First(ScalarExpr.Coalesce x)
        {
            int[] values = [.. x.exprs.Select(part => Narrowed(part, scale, node))];
            if (values.Contains(None)) return None;
            int target = Add(new Decimal64Type(MostDigits, scale), x, Under(values), values.Max(v => _registers[v].Digits));
            Steps.Add(new CoalesceStep(target, values, _registers[target].Storage));
            return target;
        }
    }
}
