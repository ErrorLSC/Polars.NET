using Apache.Arrow.Types;
using Kaminari.Samidare.IR;

namespace Kaminari.Seseragi.Files.Parquet.Pruning;

/// <summary>What share of a column's values a filter asks for, by the least and the greatest it has: of its rows too, if each value came as often.</summary>
internal static class FilterShare
{
    private static readonly int s_epoch = new DateOnly(1970, 1, 1).DayNumber;

    /// <summary>
    /// The share of the whole numbers from <paramref name="values"/>.From to .To (of dates: their days since 1970) that <paramref name="conjuncts"/> leave, which read
    /// one column of <paramref name="type"/> alone; what says nothing of a range or a list of values leaves them all.
    /// </summary>
    public static double Of(IEnumerable<ScalarExpr> conjuncts, IArrowType type, (long From, long To) values)
    {
        Int128 from = values.From, to = values.To, listed = Int128.MaxValue;
        foreach (ScalarExpr conjunct in conjuncts)
        {
            if (conjunct is ScalarExpr.InList { source: InListSource.Literals list, negated: false } among && IsColumn(among.expr)) listed = Int128.Min(listed, list.Item.Length);
            else if (conjunct is ScalarExpr.Binary { right: ScalarExpr.Literal right } before && IsColumn(before.left) && Whole(right.value) is { } bound) Narrow(before.op, bound);
            else if (conjunct is ScalarExpr.Binary { left: ScalarExpr.Literal left } after && IsColumn(after.right) && Whole(left.value) is { } value) Narrow(Turned(after.op), value);
        }
        return (double)Int128.Min(Int128.Max(to - from + 1, 0), listed) / ((double)values.To - values.From + 1);

        bool IsColumn(ScalarExpr e) => e is ScalarExpr.Column
            || e is ScalarExpr.Cast { expr: ScalarExpr.Column, targetType: LogicalType.Arrow { arrowType: var target } } && FilterShapes.castKeepsValues(type, target);

        void Narrow(BinaryOp op, Int128 bound)
        {
            if (op.IsEq || op.IsEqMissing || op.IsGtEq) from = Int128.Max(from, bound);
            if (op.IsEq || op.IsEqMissing || op.IsLtEq) to = Int128.Min(to, bound);
            if (op.IsGt) from = Int128.Max(from, bound + 1);
            if (op.IsLt) to = Int128.Min(to, bound - 1);
        }

        static BinaryOp Turned(BinaryOp op) => op switch
        {
            { IsGt: true } => BinaryOp.Lt,
            { IsGtEq: true } => BinaryOp.LtEq,
            { IsLt: true } => BinaryOp.Gt,
            { IsLtEq: true } => BinaryOp.GtEq,
            _ => op,
        };

        static Int128? Whole(LiteralValue value) => value switch
        {
            LiteralValue.Int32 v => v.Item,
            LiteralValue.Int64 v => v.Item,
            LiteralValue.Date v => v.Item.DayNumber - s_epoch,
            _ => null,
        };
    }
}
