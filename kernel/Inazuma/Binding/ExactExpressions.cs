using Kaminari.Samidare;
using Kaminari.Samidare.IR;

namespace Kaminari.Inazuma.Binding;

/// <summary>
/// Expressions that compute the same thing. The IR's own equality compares the values of literals, by which 3.0 is 3.00
/// and 0.0 is -0.0: here the scale of a decimal (that of its quotients) and the sign of a zero count too.
/// </summary>
internal sealed class ExactExpressions : IEqualityComparer<ScalarExpr>
{
    public static ExactExpressions Instance { get; } = new();

    /// <summary>The parts of an expression that are written out in a message at most.</summary>
    private const int MostParts = 200;

    public bool Equals(ScalarExpr? x, ScalarExpr? y) => ReferenceEquals(x, y) || x is not null && y is not null && x.Equals(y) && SameLiterals(x, y);

    public int GetHashCode(ScalarExpr e) => e.GetHashCode();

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
