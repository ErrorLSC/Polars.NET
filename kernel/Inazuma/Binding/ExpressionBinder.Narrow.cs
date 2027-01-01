using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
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
}
