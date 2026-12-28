using System.Collections;
using Kaminari.Samidare.IR;
using Microsoft.FSharp.Collections;

namespace Kaminari.Inazuma.Files;

/// <summary>What the files hold where a table gives times in microseconds.</summary>
/// <param name="IsInstant">Whether they are instants (timestamps in UTC), whatever the table makes of them.</param>
/// <param name="IsFiner">Whether they are counted in a finer unit: the table gives the microsecond each is in.</param>
/// <param name="IsSpan">Whether they are lengths of time, which the readers' filters do not compare.</param>
internal readonly record struct StoredTimes(bool IsInstant, bool IsFiner, bool IsSpan);

/// <summary>
/// Filters of a table that gives times otherwise than its files hold them, for the reader of the files: a time such a column is compared with is
/// written as the files' values are, and a microsecond is, among nanoseconds, all those in it. What else a filter does with such a column the reader does not take.
/// </summary>
internal static class TimeFilters
{
    /// <summary><paramref name="filter"/> over the files' values; null where it does more with one of <paramref name="times"/> than the reader can be told.</summary>
    public static ScalarExpr? OfFiles(ScalarExpr filter, IReadOnlyDictionary<string, StoredTimes> times)
    {
        if (!ScalarExprOps.collectColumns(filter).Any(times.ContainsKey)) return filter;
        switch (filter)
        {
            case ScalarExpr.Binary { op: { IsAnd: true } or { IsOr: true } } both:
                return OfFiles(both.left, times) is { } left && OfFiles(both.right, times) is { } right ? ScalarExpr.NewBinary(both.op, left, right) : null;
            case ScalarExpr.Unary { op.IsNot: true } not:
                return OfFiles(not.expr, times) is { } inner ? ScalarExpr.NewUnary(not.op, inner) : null;
            case ScalarExpr.Unary { expr: ScalarExpr.Column, op: { IsIsNull: true } or { IsIsNotNull: true } }:
                return filter;
            case ScalarExpr.Binary { left: ScalarExpr.Column column, right: ScalarExpr.Literal literal } b:
                return Compared(column, b.op, literal.value, times[column.name]);
            case ScalarExpr.Binary { left: ScalarExpr.Literal literal, right: ScalarExpr.Column column } b:
                return Mirror(b.op) is { } op ? Compared(column, op, literal.value, times[column.name]) : null;
            case ScalarExpr.InList { expr: ScalarExpr.Column column } list when times[column.name] is { IsFiner: false, IsSpan: false } stored:
                return Listed(list.source, stored) is { } source ? ScalarExpr.NewInList(column, source, list.negated, list.nullsEqual) : null;
            default:
                return null;
        }
    }

    private static ScalarExpr? Compared(ScalarExpr column, BinaryOp op, LiteralValue value, StoredTimes stored)
    {
        if (stored.IsSpan || TicksOf(value) is not { } ticks || Mirror(op) is null) return null;
        if (!stored.IsFiner) return Beside(op, ticks);
        // A value is in the microsecond of `ticks`, or after it, where it is not before its start and before the next one's.
        if (ticks % TimeSpan.TicksPerMicrosecond != 0 || ticks > DateTime.MaxValue.Ticks - TimeSpan.TicksPerMicrosecond) return null;
        long next = ticks + TimeSpan.TicksPerMicrosecond;
        return op switch
        {
            { IsGtEq: true } or { IsLt: true } => Beside(op, ticks),
            { IsGt: true } => Beside(BinaryOp.GtEq, next),
            { IsLtEq: true } => Beside(BinaryOp.Lt, next),
            { IsEq: true } => ScalarExpr.NewBinary(BinaryOp.And, Beside(BinaryOp.GtEq, ticks), Beside(BinaryOp.Lt, next)),
            { IsNotEq: true } => ScalarExpr.NewBinary(BinaryOp.Or, Beside(BinaryOp.Lt, ticks), Beside(BinaryOp.GtEq, next)),
            _ => null, // (one that is no null for a null)
        };

        ScalarExpr Beside(BinaryOp op, long ticks) => ScalarExpr.NewBinary(op, column, ScalarExpr.NewLiteral(Stored(ticks, stored)));
    }

    // The comparison with its sides changed over; null for what is none.
    private static BinaryOp? Mirror(BinaryOp op) => op switch
    {
        { IsEq: true } or { IsNotEq: true } or { IsEqMissing: true } or { IsNotEqMissing: true } => op,
        { IsLt: true } => BinaryOp.Gt,
        { IsLtEq: true } => BinaryOp.GtEq,
        { IsGt: true } => BinaryOp.Lt,
        { IsGtEq: true } => BinaryOp.LtEq,
        _ => null,
    };

    // (Whatever kind a DateTime says it is of, it is compared by its ticks.)
    private static long? TicksOf(LiteralValue value) => value switch
    {
        LiteralValue.DateTime time => time.Item.Ticks,
        LiteralValue.DateTimeOffset instant => instant.Item.UtcTicks,
        _ => null,
    };

    private static LiteralValue Stored(long ticks, StoredTimes stored) =>
        stored.IsInstant ? LiteralValue.NewDateTimeOffset(new(ticks, TimeSpan.Zero)) : LiteralValue.NewDateTime(new(ticks));

    private static InListSource? Listed(InListSource source, StoredTimes stored)
    {
        List<LiteralValue> values = [];
        switch (source)
        {
            case InListSource.Literals literals:
                foreach (LiteralValue value in literals.Item)
                {
                    if (TicksOf(value) is { } ticks) values.Add(Stored(ticks, stored));
                    else if (value.IsNull) values.Add(value);
                    else return null;
                }
                break;
            case InListSource.Collection collection:
                foreach (object? value in (IEnumerable)collection.values)
                {
                    switch (value)
                    {
                        case null: values.Add(LiteralValue.NewNull(LogicalTypes.Datetime)); break;
                        case DateTime time: values.Add(Stored(time.Ticks, stored)); break;
                        case DateTimeOffset instant: values.Add(Stored(instant.UtcTicks, stored)); break;
                        default: return null;
                    }
                }
                break;
        }
        return InListSource.NewLiterals(ListModule.OfSeq(values));
    }
}
