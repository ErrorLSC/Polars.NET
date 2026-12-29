using Kaminari.Samidare;
using Kaminari.Samidare.IR;

namespace Kaminari.Inazuma.Binding;

/// <summary>
/// Expressions that compute the same thing. The IR's own equality compares the values of literals, by which 3.0 is 3.00
/// and 0.0 is -0.0: here the scale of a decimal (that of its quotients) and the sign of a zero count too.
/// </summary>
internal sealed class ExactExpressions : IEqualityComparer<ScalarExpr>
{
    private readonly Dictionary<ScalarExpr, int> _hashes = new(ReferenceEqualityComparer.Instance);


    /// <summary>The parts of an expression that are written out in a message at most.</summary>
    private const int MostParts = 200;

    public bool Equals(ScalarExpr? x, ScalarExpr? y) => AreEqual(x, y);

    public static bool AreEqual(ScalarExpr? x, ScalarExpr? y) => ReferenceEquals(x, y) || x is not null && y is not null && x.Equals(y) && SameLiterals(x, y);

    /// <summary>A node's own, with those of its parts, each made once: whoever asks for every part of an expression goes through it once, not once for each.</summary>
    public int GetHashCode(ScalarExpr e)
    {
        if (_hashes.TryGetValue(e, out int known)) return known;
        HashCode hash = new();
        hash.Add(e.Tag);
        switch (e)
        {
            case ScalarExpr.Column c: hash.Add(c.name); break;
            case ScalarExpr.Literal l: hash.Add(l.value); break;
            case ScalarExpr.Binary b: hash.Add(b.op.Tag); break;
            case ScalarExpr.Unary u: hash.Add(u.op.Tag); break;
            case ScalarExpr.Function f: hash.Add(f.func); break;
            case ScalarExpr.Cast cast: hash.Add(cast.targetType); break;
        }
        foreach (ScalarExpr part in ScalarExprOps.children(e)) hash.Add(GetHashCode(part));
        return _hashes[e] = hash.ToHashCode();
    }

    // Of two expressions that are equal but for their literals.
    private static bool SameLiterals(ScalarExpr x, ScalarExpr y)
    {
        if (ReferenceEquals(x, y)) return true;
        if (x is ScalarExpr.Literal a && y is ScalarExpr.Literal b)
        {
            return (a.value, b.value) switch
            {
                (LiteralValue.Decimal p, LiteralValue.Decimal q) => p.Item.Scale == q.Item.Scale,
                (LiteralValue.Float64 p, LiteralValue.Float64 q) => double.IsNegative(p.Item) == double.IsNegative(q.Item),
                (LiteralValue.Float32 p, LiteralValue.Float32 q) => float.IsNegative(p.Item) == float.IsNegative(q.Item),
                (LiteralValue.Float16 p, LiteralValue.Float16 q) => Half.IsNegative(p.Item) == Half.IsNegative(q.Item),
                _ => true,
            };
        }
        return ScalarExprOps.children(x).Zip(ScalarExprOps.children(y), SameLiterals).All(static same => same);
    }

    /// <summary>An expression as text for a message: one whose parts are shared may be small in memory and endless as text.</summary>
    public static string Text(ScalarExpr e)
    {
        int left = MostParts;
        return Fits(e) ? IrOps.Format(e) : $"an expression of more than {MostParts} parts";

        bool Fits(ScalarExpr part) => --left >= 0 && ScalarExprOps.children(part).All(Fits);
    }
}
