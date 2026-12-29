using System.Collections;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Files;

/// <summary>What the files hold where a table gives a column in another type.</summary>
internal enum StoredKind
{
    /// <summary>Times without a zone, given in microseconds.</summary>
    Times,

    /// <summary>Instants (timestamps in UTC), whatever the table makes of them, given in microseconds.</summary>
    Instants,

    /// <summary>Lengths of time, given in microseconds: the readers' filters do not compare them.</summary>
    Spans,

    /// <summary>UUIDs, given as the Guids of .NET.</summary>
    Uuids,

    /// <summary>Whole numbers, given as narrower ones: the same values.</summary>
    Integers,

    /// <summary>Decimals of 32 or 64 bits, or values that hold some, given in 128 bits: the readers' filters do not compare them.</summary>
    Decimals,
}

/// <summary>The values of the files behind a column that a table gives in another type.</summary>
/// <param name="Kind">What they are.</param>
/// <param name="IsFiner">Whether they are counted in a finer unit: the table gives the microsecond each is in.</param>
internal readonly record struct StoredValues(StoredKind Kind, bool IsFiner = false);

/// <summary>
/// Filters of a table that gives columns otherwise than its files hold them, for the reader of the files: a time such a column is compared with is
/// written as the files' values are, and a microsecond is, among nanoseconds, all those in it; a whole number is the same in any width. What else a filter
/// does with such a column the reader does not take, but of whole numbers that are all known to be in the range of the type given, computed in that type (a sum wraps around in an <c>int</c> where it does not in a <c>long</c>).
/// </summary>
internal static class StoredFilters
{
    /// <summary><paramref name="filter"/> over the files' values; null where it does more with one of <paramref name="stored"/> than the reader can be told.</summary>
    /// <param name="filter">The filter, over the table's columns.</param>
    /// <param name="stored">Its columns given in another type.</param>
    /// <param name="holdsAll">The type a column of whole numbers is given in, where it is known to hold all of them; else null.</param>
    public static ScalarExpr? OfFiles(ScalarExpr filter, IReadOnlyDictionary<string, StoredValues> stored, Func<string, IArrowType?> holdsAll)
    {
        if (!ScalarExprOps.collectColumns(filter).Any(stored.ContainsKey)) return filter;
        switch (filter)
        {
            case ScalarExpr.Binary { op: { IsAnd: true } or { IsOr: true } } both:
                return OfFiles(both.left, stored, holdsAll) is { } left && OfFiles(both.right, stored, holdsAll) is { } right ? ScalarExpr.NewBinary(both.op, left, right) : null;
            case ScalarExpr.Unary { op.IsNot: true } not:
                return OfFiles(not.expr, stored, holdsAll) is { } inner ? ScalarExpr.NewUnary(not.op, inner) : null;
            case ScalarExpr.Unary { expr: ScalarExpr.Column, op: { IsIsNull: true } or { IsIsNotNull: true } }:
                return filter;
            case ScalarExpr.Binary { left: ScalarExpr.Column column, right: ScalarExpr.Literal literal } b:
                return Compared(column, b.op, literal.value, stored[column.name]);
            case ScalarExpr.Binary { left: ScalarExpr.Literal literal, right: ScalarExpr.Column column } b:
                return Mirror(b.op) is { } op ? Compared(column, op, literal.value, stored[column.name]) : null;
            case ScalarExpr.InList { expr: ScalarExpr.Column column } list when stored[column.name] is { IsFiner: false, Kind: not (StoredKind.Spans or StoredKind.Decimals) } values:
                return values.Kind == StoredKind.Integers ? filter : Listed(list.source, values) is { } source ? ScalarExpr.NewInList(column, source, list.negated, list.nullsEqual) : null;
            default:
                return Computed(filter, stored, holdsAll);
        }
    }

    // What else is computed of whole numbers, computed of them as the members they are read into: where no number is beyond its member's range, for of one
    // that is there is nothing to compute.
    private static ScalarExpr? Computed(ScalarExpr filter, IReadOnlyDictionary<string, StoredValues> stored, Func<string, IArrowType?> holdsAll)
    {
        Dictionary<string, ScalarExpr> given = [];
        foreach (string column in ScalarExprOps.collectColumns(filter).Where(stored.ContainsKey))
        {
            if (stored[column].Kind != StoredKind.Integers || holdsAll(column) is not { } type) return null;
            given.Add(column, ScalarExpr.NewCast(ScalarExpr.NewColumn(column), LogicalType.NewArrow(type), false));
        }
        return ScalarExprOps.substitute(FuncConvert.FromFunc((string name) => given.TryGetValue(name, out ScalarExpr? cast) ? FSharpOption<ScalarExpr>.Some(cast) : FSharpOption<ScalarExpr>.None), filter);
    }

    private static ScalarExpr? Compared(ScalarExpr column, BinaryOp op, LiteralValue value, StoredValues stored)
    {
        if (stored.Kind == StoredKind.Integers) return IsInteger(value) && Mirror(op) is not null ? ScalarExpr.NewBinary(op, column, ScalarExpr.NewLiteral(value)) : null;
        // (Guids are ordered by other values than their bytes: what orders them is no comparison of the column.)
        if (stored.Kind == StoredKind.Uuids) return value is LiteralValue.Guid && (op.IsEq || op.IsNotEq || op.IsEqMissing || op.IsNotEqMissing) ? ScalarExpr.NewBinary(op, column, ScalarExpr.NewLiteral(UuidOf(value))) : null;
        if (stored.Kind is StoredKind.Spans or StoredKind.Decimals || TicksOf(value) is not { } ticks || Mirror(op) is null) return null;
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

    private static bool IsInteger(LiteralValue value) =>
        value is LiteralValue.Int8 or LiteralValue.Int16 or LiteralValue.Int32 or LiteralValue.Int64 or LiteralValue.UInt8 or LiteralValue.UInt16 or LiteralValue.UInt32 or LiteralValue.UInt64;

    // (Whatever kind a DateTime says it is of, it is compared by its ticks.)
    private static long? TicksOf(LiteralValue value) => value switch
    {
        LiteralValue.DateTime time => time.Item.Ticks,
        LiteralValue.DateTimeOffset instant => instant.Item.UtcTicks,
        _ => null,
    };

    private static LiteralValue Stored(long ticks, StoredValues stored) =>
        stored.Kind == StoredKind.Instants ? LiteralValue.NewDateTimeOffset(new(ticks, TimeSpan.Zero)) : LiteralValue.NewDateTime(new(ticks));

    private static LiteralValue UuidOf(LiteralValue guid) => LiteralValue.NewUuid(((LiteralValue.Guid)guid).Item);

    private static InListSource? Listed(InListSource source, StoredValues stored)
    {
        List<LiteralValue> values = [];
        if (stored.Kind == StoredKind.Uuids)
        {
            LiteralValue?[] uuids = source is InListSource.Literals given
                ? [.. given.Item.Select(static value => value is LiteralValue.Guid ? UuidOf(value) : value.IsNull ? LiteralValue.NewNull(LogicalTypes.Uuid) : null)]
                : [.. ((IEnumerable)((InListSource.Collection)source).values).Cast<object?>().Select(static value => value is Guid guid ? LiteralValue.NewUuid(guid) : value is null ? LiteralValue.NewNull(LogicalTypes.Uuid) : null)];
            return uuids.Contains(null) ? null : InListSource.NewLiterals(ListModule.OfSeq(uuids!));
        }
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
