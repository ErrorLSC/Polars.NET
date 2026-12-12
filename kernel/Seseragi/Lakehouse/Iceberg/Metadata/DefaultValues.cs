using System.Globalization;
using System.Numerics;
using System.Text.Encodings.Web;
using System.Text.Json;
using Kaminari.Sazanami.Text;
using Kaminari.Sazanami.Variants;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

/// <summary>
/// A field's default value (format version 3's <c>initial-default</c> and <c>write-default</c>) as the schema's JSON holds
/// it (the spec's Appendix D single values), written as Iceberg's Java library writes it: numbers as Java prints them
/// (<c>2.0</c>, <c>1.0E20</c>), decimals at the column's scale as text (<c>"12.30"</c>), dates, times and timestamps in
/// ISO 8601 with the fewest fraction digits (<c>"2024-01-02T03:04:05.1+00:00"</c>), binaries and fixed values as upper-case
/// hexadecimal, uuids in their canonical lower-case text.
/// </summary>
internal static class DefaultValues
{
    /// <summary>The JSON of <paramref name="value"/> as a default of a column of <paramref name="type"/>.</summary>
    /// <param name="value">
    /// The value: <see cref="bool"/>; integers for int and long (in range); <see cref="float"/> (or a <see cref="double"/>
    /// or integer a float holds exactly) for float; <see cref="double"/>, <see cref="float"/> or an integer for double;
    /// <see cref="decimal"/> or an integer for a decimal (of the column's scale or fewer digits after the point, within
    /// its precision); a string; <see cref="DateOnly"/>; <see cref="TimeOnly"/> or a <see cref="TimeSpan"/> within a day;
    /// <see cref="DateTime"/> for timestamps without a time zone (its clock time); <see cref="DateTimeOffset"/> (or a UTC
    /// <see cref="DateTime"/>) for timestamps with one; <see cref="byte"/>[] or <see cref="ReadOnlyMemory{T}"/> of bytes
    /// for binaries and fixed values (of the length); <see cref="Guid"/> for uuids.
    /// </param>
    /// <param name="type">The column's type: a primitive one other than variant, geometry, geography and unknown.</param>
    /// <param name="column">The column, as messages name it.</param>
    /// <exception cref="ArgumentException">The value is not one of the type (the message says why and what it takes).</exception>
    public static string Json(object value, IcebergType type, string column)
    {
        ArgumentNullException.ThrowIfNull(value);
        if (type is not IcebergPrimitive p || p.Kind is PrimitiveKind.Variant or PrimitiveKind.Geometry or PrimitiveKind.Geography or PrimitiveKind.Unknown)
            throw new ArgumentException($"The column '{column}' is of type {Describe(type)}, which takes no default value (only primitive columns do; "
                                        + "variants, geospatial values and the unknown type none).");
        return p.Kind switch
        {
            PrimitiveKind.Boolean => value is bool b ? (b ? "true" : "false") : throw Wrong(value, p, column, "a bool"),
            PrimitiveKind.Int => Integer(value) is { } i && i >= int.MinValue && i <= int.MaxValue
                ? i.ToString(CultureInfo.InvariantCulture)
                : throw Wrong(value, p, column, "an integer within the range of a 32-bit integer"),
            PrimitiveKind.Long => Integer(value) is { } l && l >= long.MinValue && l <= long.MaxValue
                ? l.ToString(CultureInfo.InvariantCulture)
                : throw Wrong(value, p, column, "an integer within the range of a 64-bit integer"),
            PrimitiveKind.Float => JavaNumber(Float(value) ?? throw Wrong(value, p, column, "a float (0.5f), or a double or integer a float holds exactly"), column),
            PrimitiveKind.Double => JavaNumber(Double(value) ?? throw Wrong(value, p, column, "a double, a float or an integer"), column),
            PrimitiveKind.Decimal => Quoted(Decimal(value, p, column)),
            PrimitiveKind.String => value is string s ? Quoted(s) : throw Wrong(value, p, column, "a string"),
            PrimitiveKind.Date => value is DateOnly d ? Quoted(d.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)) : throw Wrong(value, p, column, "a DateOnly"),
            PrimitiveKind.Time => Quoted(Clock(Time(value) ?? throw Wrong(value, p, column, "a TimeOnly, or a TimeSpan within a day"), 6, column)),
            PrimitiveKind.Timestamp or PrimitiveKind.TimestampNs => value is DateTime t
                ? Quoted(t.ToString("yyyy-MM-dd'T'", CultureInfo.InvariantCulture) + Clock(t.TimeOfDay, p.Kind == PrimitiveKind.Timestamp ? 6 : 9, column))
                : throw Wrong(value, p, column, "a DateTime (its clock time: the column has no time zone)"),
            PrimitiveKind.TimestampTz or PrimitiveKind.TimestampTzNs => Instant(value) is { } utc
                ? Quoted(utc.ToString("yyyy-MM-dd'T'", CultureInfo.InvariantCulture) + Clock(utc.TimeOfDay, p.Kind == PrimitiveKind.TimestampTz ? 6 : 9, column) + "+00:00")
                : throw Wrong(value, p, column, "a DateTimeOffset, or a DateTime of DateTimeKind.Utc"),
            PrimitiveKind.Binary => Quoted(Hex(value, -1) ?? throw Wrong(value, p, column, "a byte[]")),
            PrimitiveKind.Fixed => Quoted(Hex(value, p.Length) ?? throw Wrong(value, p, column, $"a byte[] of {p.Length} bytes")),
            PrimitiveKind.Uuid => value is Guid g ? Quoted(g.ToString("D")) : throw Wrong(value, p, column, "a Guid"),
            _ => throw new ArgumentException($"The column '{column}' is of type {p}, which takes no default value here."),
        };
    }

    /// <summary>
    /// A float's default as a double's (format version 3: a float column widened to double keeps its value, as Java's
    /// library converts the default): the JSON of the double the float is; null for null.
    /// </summary>
    public static string? FloatToDouble(string? json, string column)
    {
        if (json is null || json == "null") return json;
        if (!float.TryParse(json, NumberStyles.Float, CultureInfo.InvariantCulture, out float f))
            throw new ArgumentException($"The default of the float column '{column}' ({json}) is not a float.");
        return JavaNumber((double)f, column);
    }

    private static string Quoted(string text) => "\"" + JsonEncodedText.Encode(text, JavaScriptEncoder.UnsafeRelaxedJsonEscaping) + "\"";

    private static string Describe(IcebergType type) => type switch { IcebergStruct => "struct", IcebergList => "list", IcebergMap => "map", _ => type.ToString() };

    private static ArgumentException Wrong(object value, IcebergPrimitive type, string column, string takes) =>
        new($"The default value {Show(value)} ({value.GetType().Name}) is not one of the column '{column}' of type {type}: give {takes}.");

    private static string Show(object value) => value switch
    {
        string s => $"\"{s}\"",
        IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
        _ => value.ToString() ?? "",
    };

    private static BigInteger? Integer(object value) => value switch
    {
        sbyte v => v, byte v => v, short v => v, ushort v => v, int v => v, uint v => v, long v => v, ulong v => v,
        Int128 v => (BigInteger)v, UInt128 v => (BigInteger)v, BigInteger v => v,
        _ => null,
    };

    private static float? Float(object value) => value switch
    {
        float f => f,
        Half h => (float)h,
        double d when (double)(float)d == d || double.IsNaN(d) => (float)d,
        _ when Integer(value) is { } i && (BigInteger)(float)i == i => (float)i,
        _ => null,
    };

    private static double? Double(object value) => value switch
    {
        double d => d,
        float f => f,
        Half h => (double)h,
        _ when Integer(value) is { } i && (BigInteger)(double)i == i => (double)i,
        _ => null,
    };

    /// <summary>A float or double as Java prints it (<c>Float.toString</c>, <c>Double.toString</c>: <see cref="JavaNumbers"/>); never NaN or an
    /// infinity (Java's library writes them as text it cannot read back).</summary>
    private static string JavaNumber(double value, string column, bool single = false) => double.IsFinite(value)
        ? single ? JavaNumbers.Float((float)value) : JavaNumbers.Double(value)
        : throw new ArgumentException($"The default value {value.ToString(CultureInfo.InvariantCulture)} of the column '{column}' is not a finite number: "
                                      + "Iceberg's Java library writes NaN and infinities as text it cannot read back, so no default is one of them.");

    private static string JavaNumber(float value, string column) => JavaNumber(value, column, single: true);

    /// <summary>
    /// A decimal at the column's scale (fewer digits after the point padded; more refused unless zeros), within its
    /// precision, as plain text (<see cref="DecimalText"/>).
    /// </summary>
    private static string Decimal(object value, IcebergPrimitive type, string column)
    {
        string text = value switch
        {
            // A decimal's scale is at most 28: a column of a larger one holds every decimal's digits.
            decimal m when type.Scale < 28 && decimal.Round(m, type.Scale) != m => throw new ArgumentException(
                $"The default value {m.ToString(CultureInfo.InvariantCulture)} of the column '{column}' of type {type} has more "
                + $"digits after the point than its scale ({type.Scale}): round it first."),
            decimal m => m.ToString(CultureInfo.InvariantCulture),
            _ => Integer(value)?.ToString(CultureInfo.InvariantCulture) ?? throw Wrong(value, type, column, "a decimal or an integer"),
        };
        return DecimalText.TryParse(text, type.Precision, type.Scale, out Int128 unscaled)
            ? DecimalText.Format(unscaled, type.Scale, strip: false)
            : throw new ArgumentException($"The default value {Show(value)} of the column '{column}' of type {type} has more digits than its precision ({type.Precision}).");
    }

    private static TimeSpan? Time(object value) => value switch
    {
        TimeOnly t => t.ToTimeSpan(),
        TimeSpan s when s >= TimeSpan.Zero && s < TimeSpan.FromDays(1) => s,
        _ => null,
    };

    private static DateTime? Instant(object value) => value switch
    {
        DateTimeOffset o => o.UtcDateTime,
        DateTime { Kind: DateTimeKind.Utc } t => t,
        _ => null,
    };

    /// <summary>A time of day as Java's ISO formatter prints it: hours, minutes and seconds, then the fraction's digits without trailing zeros (up to <paramref name="digits"/>).</summary>
    private static string Clock(TimeSpan time, int digits, string column)
    {
        long ticks = time.Ticks % TimeSpan.TicksPerSecond;
        if (digits == 6 && ticks % 10 != 0)
            throw new ArgumentException($"The default value of the column '{column}' has a fraction of a second finer than microseconds, which the column does not hold.");
        string clock = $"{time.Hours:D2}:{time.Minutes:D2}:{time.Seconds:D2}";
        if (ticks == 0) return clock;
        string fraction = (ticks * 100).ToString("D9", CultureInfo.InvariantCulture).TrimEnd('0');
        return clock + "." + fraction;
    }

    /// <summary>Bytes as upper-case hexadecimal; null when the value holds no bytes (or not <paramref name="length"/> of them, when not -1).</summary>
    private static string? Hex(object value, int length)
    {
        ReadOnlySpan<byte> bytes = value switch
        {
            byte[] b => b,
            ReadOnlyMemory<byte> r => r.Span,
            Memory<byte> r => r.Span,
            _ => default,
        };
        if (value is not (byte[] or ReadOnlyMemory<byte> or Memory<byte>) || length >= 0 && bytes.Length != length) return null;
        return Convert.ToHexString(bytes);
    }
}
