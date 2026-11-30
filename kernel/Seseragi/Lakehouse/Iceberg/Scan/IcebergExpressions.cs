using System.Globalization;
using System.Text.Json;
using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Microsoft.FSharp.Collections;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Scan;

/// <summary>
/// A filter as an Iceberg expression a REST catalog plans a scan with (the JSON Iceberg's Java library parses:
/// <c>{"type": "lt", "term": "x", "value": 5}</c>, <c>and</c>/<c>or</c> with <c>left</c> and <c>right</c>, <c>not</c>
/// with <c>child</c>): a superset of the filter, so that no file holding a row it keeps is planned out. Under an
/// <c>and</c> a part that cannot be written is left out; an <c>or</c> or a <c>not</c> is written whole or not at all.
/// Comparisons of a top-level column with a literal of its type are written: integers, doubles, decimals the scale
/// holds, strings (ordered comparisons only with characters below U+D800, where Java's UTF-16 order is the code point
/// order), dates, times and timestamps to the microsecond, booleans; floats are not (Java compares them at single
/// precision, the engine at double).
/// </summary>
internal static class IcebergExpressions
{
    private abstract record Node;
    private sealed record And(Node Left, Node Right) : Node;
    private sealed record Or(Node Left, Node Right) : Node;
    private sealed record Not(Node Child) : Node;
    private sealed record Unary(string Type, string Term) : Node;
    private sealed record Compare(string Type, string Term, Value Literal) : Node;
    private sealed record Set(string Type, string Term, Value[] Literals) : Node;

    /// <summary>A literal as the JSON writes it.</summary>
    private abstract record Value
    {
        public sealed record Number(long V) : Value;
        public sealed record Real(double V) : Value;
        public sealed record Text(string V) : Value;
        public sealed record Flag(bool V) : Value;
    }

    /// <summary>The expression of <paramref name="filter"/> over <paramref name="schema"/>'s columns, or null when no part of it can be written.</summary>
    public static Action<Utf8JsonWriter>? Of(ScalarExpr filter, IcebergSchema schema) =>
        Superset(FilterShapes.normalize(filter), schema) is { } node ? w => Write(w, node) : null;

    /// <summary>A superset of <paramref name="e"/>: an <c>and</c> keeps what it can of its parts.</summary>
    private static Node? Superset(ScalarExpr e, IcebergSchema schema) => e switch
    {
        ScalarExpr.Alias a => Superset(a.expr, schema),
        ScalarExpr.Binary b when b.op.IsAnd => (Superset(b.left, schema), Superset(b.right, schema)) switch
        {
            ({ } l, { } r) => new And(l, r),
            (var l, var r) => l ?? r,
        },
        _ => Exact(e, schema),
    };

    /// <summary><paramref name="e"/> exactly, or null.</summary>
    private static Node? Exact(ScalarExpr e, IcebergSchema schema)
    {
        switch (e)
        {
            case ScalarExpr.Alias a:
                return Exact(a.expr, schema);
            case ScalarExpr.Binary b when b.op.IsAnd || b.op.IsOr:
                if (Exact(b.left, schema) is not { } left || Exact(b.right, schema) is not { } right) return null;
                return b.op.IsAnd ? new And(left, right) : new Or(left, right);
            case ScalarExpr.Unary u when u.op.IsNot:
                return Exact(u.expr, schema) is { } child ? new Not(child) : null;
            case ScalarExpr.Unary u when u.op.IsIsNull || u.op.IsIsNotNull || u.op.IsIsNan:
                if (Column(u.expr, schema) is not { } tested) return null;
                if (u.op.IsIsNan && tested.Type.Kind != PrimitiveKind.Double) return null;
                return new Unary(u.op.IsIsNull ? "is-null" : u.op.IsIsNotNull ? "not-null" : "is-nan", tested.Name);
            case ScalarExpr.Binary b when b.op.IsStartsWith:
                return Column(b.left, schema) is { Type.Kind: PrimitiveKind.String } c && b.right is ScalarExpr.Literal { value: LiteralValue.String prefix }
                    ? new Compare("starts-with", c.Name, new Value.Text(prefix.Item))
                    : null;
            case ScalarExpr.Binary b when Comparison(b.op) is { } op:
                if (Column(b.left, schema) is { } lc && b.right is ScalarExpr.Literal rl) return Comparing(op, lc, rl.value);
                if (Column(b.right, schema) is { } rc && b.left is ScalarExpr.Literal ll) return Comparing(Flipped(op), rc, ll.value);
                return null;
            case ScalarExpr.InList list when !list.nullsEqual && list.source is InListSource.Literals literals && Column(list.expr, schema) is { } column:
            {
                var values = new List<Value>();
                foreach (LiteralValue literal in literals.Item)
                {
                    if (Literal(literal, column.Type, ordered: false) is not { } value) return null;
                    values.Add(value);
                }
                return values.Count == 0 ? null : new Set(list.negated ? "not-in" : "in", column.Name, [.. values]);
            }
            case ScalarExpr.Column when Column(e, schema) is { Type.Kind: PrimitiveKind.Boolean } flag:
                return new Compare("eq", flag.Name, new Value.Flag(true));
            default:
                return null;
        }
    }

    private static Node? Comparing(string op, (string Name, IcebergPrimitive Type) column, LiteralValue literal) =>
        Literal(literal, column.Type, ordered: op is "lt" or "lt-eq" or "gt" or "gt-eq") is { } value ? new Compare(op, column.Name, value) : null;

    private static string? Comparison(BinaryOp op) =>
        op.IsEq ? "eq" : op.IsNotEq ? "not-eq" : op.IsLt ? "lt" : op.IsLtEq ? "lt-eq" : op.IsGt ? "gt" : op.IsGtEq ? "gt-eq" : null;

    private static string Flipped(string op) => op switch
    {
        "lt" => "gt",
        "lt-eq" => "gt-eq",
        "gt" => "lt",
        "gt-eq" => "lt-eq",
        _ => op,
    };

    /// <summary>A top-level primitive column of the schema the expression names (through aliases), or null.</summary>
    private static (string Name, IcebergPrimitive Type)? Column(ScalarExpr e, IcebergSchema schema) => e switch
    {
        ScalarExpr.Alias a => Column(a.expr, schema),
        ScalarExpr.Column c when schema.Fields.FirstOrDefault(f => f.Name == c.name) is { Type: IcebergPrimitive type } => (c.name, type),
        _ => null,
    };

    /// <summary>A literal as a value of <paramref name="type"/> exactly, or null (a null literal, another type, a value the type does not hold).</summary>
    private static Value? Literal(LiteralValue literal, IcebergPrimitive type, bool ordered)
    {
        long? integer = literal switch
        {
            LiteralValue.Int8 v => v.Item,
            LiteralValue.Int16 v => v.Item,
            LiteralValue.Int32 v => v.Item,
            LiteralValue.Int64 v => v.Item,
            LiteralValue.UInt8 v => v.Item,
            LiteralValue.UInt16 v => v.Item,
            LiteralValue.UInt32 v => v.Item,
            LiteralValue.UInt64 v when v.Item <= long.MaxValue => (long)v.Item,
            _ => null,
        };
        return (type.Kind, literal) switch
        {
            (PrimitiveKind.Boolean, LiteralValue.Bool b) => new Value.Flag(b.Item),
            (PrimitiveKind.Int, _) when integer is >= int.MinValue and <= int.MaxValue => new Value.Number(integer.Value),
            (PrimitiveKind.Long, _) when integer is { } i => new Value.Number(i),
            (PrimitiveKind.Double, LiteralValue.Float64 d) when double.IsFinite(d.Item) => new Value.Real(d.Item),
            (PrimitiveKind.Double, LiteralValue.Float32 f) when float.IsFinite(f.Item) => new Value.Real(f.Item),
            (PrimitiveKind.Double, _) when integer is { } i && Math.Abs(i) <= 1L << 53 => new Value.Real(i),
            (PrimitiveKind.Decimal, LiteralValue.Decimal m) => DecimalText(m.Item, type.Scale) is { } text ? new Value.Text(text) : null,
            (PrimitiveKind.Decimal, _) when integer is { } i => DecimalText(i, type.Scale) is { } text ? new Value.Text(text) : null,
            (PrimitiveKind.String, LiteralValue.String s) when !ordered || s.Item.All(c => c < '\uD800') => new Value.Text(s.Item),
            (PrimitiveKind.Date, LiteralValue.Date d) => new Value.Text(d.Item.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)),
            (PrimitiveKind.Time, LiteralValue.TimeOnly t) when t.Item.Ticks % 10 == 0 => new Value.Text(t.Item.ToString("HH:mm:ss.ffffff", CultureInfo.InvariantCulture)),
            (PrimitiveKind.Timestamp, LiteralValue.DateTime t) when t.Item.Ticks % 10 == 0 =>
                new Value.Text(t.Item.ToString("yyyy-MM-dd'T'HH:mm:ss.ffffff", CultureInfo.InvariantCulture)),
            (PrimitiveKind.TimestampTz, LiteralValue.DateTimeOffset t) when t.Item.Ticks % 10 == 0 =>
                new Value.Text(t.Item.ToUniversalTime().ToString("yyyy-MM-dd'T'HH:mm:ss.ffffff'+00:00'", CultureInfo.InvariantCulture)),
            _ => null,
        };
    }

    /// <summary>A decimal's text at <paramref name="scale"/> digits after the point; null when it has more.</summary>
    private static string? DecimalText(decimal value, int scale)
    {
        decimal rounded = Math.Round(value, scale);
        return rounded == value ? rounded.ToString("F" + scale.ToString(CultureInfo.InvariantCulture), CultureInfo.InvariantCulture) : null;
    }

    private static void Write(Utf8JsonWriter w, Node node)
    {
        w.WriteStartObject();
        switch (node)
        {
            case And a:
                w.WriteString("type", "and");
                w.WritePropertyName("left");
                Write(w, a.Left);
                w.WritePropertyName("right");
                Write(w, a.Right);
                break;
            case Or o:
                w.WriteString("type", "or");
                w.WritePropertyName("left");
                Write(w, o.Left);
                w.WritePropertyName("right");
                Write(w, o.Right);
                break;
            case Not n:
                w.WriteString("type", "not");
                w.WritePropertyName("child");
                Write(w, n.Child);
                break;
            case Unary u:
                w.WriteString("type", u.Type);
                w.WriteString("term", u.Term);
                break;
            case Compare c:
                w.WriteString("type", c.Type);
                w.WriteString("term", c.Term);
                w.WritePropertyName("value");
                WriteValue(w, c.Literal);
                break;
            case Set s:
                w.WriteString("type", s.Type);
                w.WriteString("term", s.Term);
                w.WriteStartArray("values");
                foreach (Value v in s.Literals) WriteValue(w, v);
                w.WriteEndArray();
                break;
        }
        w.WriteEndObject();
    }

    private static void WriteValue(Utf8JsonWriter w, Value value)
    {
        switch (value)
        {
            case Value.Number n:
                w.WriteNumberValue(n.V);
                break;
            case Value.Real r:
                w.WriteNumberValue(r.V);
                break;
            case Value.Text t:
                w.WriteStringValue(t.V);
                break;
            case Value.Flag f:
                w.WriteBooleanValue(f.V);
                break;
        }
    }
}
