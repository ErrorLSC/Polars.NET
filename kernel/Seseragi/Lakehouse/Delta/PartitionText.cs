using System.Globalization;
using Kaminari.Sazanami.Text;
using Kaminari.Sazanami.Variants;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>
/// A file's partition value as the log keeps it (text) read as its column's type: the one reading of the log's
/// <c>partitionValues</c> that every reader of a Delta table shares (scans, file skipping, checkpoints, UniForm,
/// CONVERT). Text with exactly one meaning reads; text whose value would be a guess is refused, as the
/// delta-kernel-rs readers (DuckDB, delta-rs, the engine) and Trino refuse it (Spark's cast reads some of it, and its
/// filters then fail on it):
/// <list type="bullet">
/// <item>null, or an empty string, is null for every type, a string's too (the protocol's rule);</item>
/// <item>a boolean is <c>true</c> or <c>false</c>, in any case;</item>
/// <item>an integer is ASCII digits after an optional sign (zeros before them allowed), within its type's range;</item>
/// <item>a float or double is digits with an optional point (<c>1.5</c>, <c>.5</c>, <c>5.</c>) and exponent
/// (<c>1.0E10</c>, as Spark writes it), after an optional sign, or <c>NaN</c>, <c>Infinity</c> or <c>inf</c> in any
/// case; a value past the type's range is an infinity;</item>
/// <item>a decimal is <see cref="DecimalText"/>'s text: exactly a value of the type (fewer digits after the point
/// are padded, more refused unless zeros; not rounded), within its precision;</item>
/// <item>dates and timestamps as Spark's cast reads them (<see cref="SparkDates"/>): an instant without a zone in the
/// session time zone, a wall time's zone left out;</item>
/// <item>a string or binary value as it is.</item>
/// </list>
/// No other text reads: no spaces around a value, no fraction or exponent in an integer, no <c>t</c>/<c>yes</c>/<c>1</c>
/// for a boolean, no <c>f</c>/<c>d</c> suffix or hexadecimal float, no rounding of a decimal.
/// </summary>
internal static class PartitionText
{
    /// <summary>
    /// Reads <paramref name="text"/> as a value of <paramref name="type"/>; false when it is none (<see cref="Refusal"/>
    /// tells why). With <paramref name="historicOffsets"/> a timestamp in a region time zone before
    /// <see cref="SparkDates.FirstRegionYear"/> takes .NET's offset then; without, it does not read.
    /// </summary>
    public static bool TryParse(string? text, DeltaType type, TimeZoneInfo zone, bool historicOffsets, out PartitionValue value)
    {
        value = default;
        if (string.IsNullOrEmpty(text)) return true;
        switch (type)
        {
            case DecimalType d:
                if (!DecimalText.TryParse(text, d.Precision, d.Scale, out Int128 unscaled)) return false;
                value = new PartitionValue(PartitionKind.Decimal, unscaled: unscaled, scale: d.Scale);
                return true;
            case PrimitiveType p:
                switch (p.Name)
                {
                    case PrimitiveType.String or PrimitiveType.Binary:
                        value = new PartitionValue(p.Name == PrimitiveType.String ? PartitionKind.String : PartitionKind.Binary, text: text);
                        return true;
                    case PrimitiveType.Boolean:
                        bool truth = text.Equals("true", StringComparison.OrdinalIgnoreCase);
                        if (!truth && !text.Equals("false", StringComparison.OrdinalIgnoreCase)) return false;
                        value = new PartitionValue(PartitionKind.Boolean, integer: truth ? 1 : 0);
                        return true;
                    case PrimitiveType.Byte or PrimitiveType.Short or PrimitiveType.Integer or PrimitiveType.Long:
                        if (!TryInteger(text, out long integer) || !Fits(integer, p.Name)) return false;
                        value = new PartitionValue(PartitionKind.Integer, integer: integer);
                        return true;
                    case PrimitiveType.Float or PrimitiveType.Double:
                        if (!TryReal(text, p.Name == PrimitiveType.Float, out double real)) return false;
                        value = new PartitionValue(p.Name == PrimitiveType.Float ? PartitionKind.Float : PartitionKind.Double, real: real);
                        return true;
                    case PrimitiveType.Date:
                        if (!SparkDates.TryParseDate(text, out int days)) return false;
                        value = new PartitionValue(PartitionKind.Date, integer: days);
                        return true;
                    case PrimitiveType.Timestamp:
                        if (!SparkDates.TryParseTimestamp(text, zone, historicOffsets, out long micros)) return false;
                        value = new PartitionValue(PartitionKind.Timestamp, integer: micros);
                        return true;
                    case PrimitiveType.TimestampNtz:
                        if (!SparkDates.TryParseTimestampNtz(text, allowZone: true, out long wall)) return false;
                        value = new PartitionValue(PartitionKind.TimestampNtz, integer: wall);
                        return true;
                }
                return false;
            default:
                return false;
        }
    }

    /// <summary>
    /// Why <see cref="TryParse"/> does not read <paramref name="text"/> as <paramref name="type"/>: a sentence that
    /// follows "is not …", telling what the type's partition text is.
    /// </summary>
    public static string Refusal(string text, DeltaType type, TimeZoneInfo zone) => type switch
    {
        DecimalType d => $"a value of {d}: at most {d.Precision - d.Scale} digits before the point and {d.Scale} after it (such as "
            + $"{(d.Scale == 0 ? "1" : "1." + "5".PadRight(d.Scale, '0'))}); finer values are not rounded",
        PrimitiveType { Name: PrimitiveType.Boolean } => "a boolean: true or false",
        PrimitiveType { Name: PrimitiveType.Byte or PrimitiveType.Short or PrimitiveType.Integer or PrimitiveType.Long } p =>
            $"a value of {p.Name}: digits with an optional sign, from {Range(p.Name).Min} to {Range(p.Name).Max}, without spaces, a fraction or an exponent",
        PrimitiveType { Name: PrimitiveType.Float or PrimitiveType.Double } p =>
            $"a value of {p.Name}: a number such as 1.5, -2.0E-5 or 1.0E10, or NaN, Infinity or -Infinity, without spaces or a suffix",
        PrimitiveType { Name: PrimitiveType.Date } => "a date such as 2024-01-31",
        PrimitiveType { Name: PrimitiveType.Timestamp } when SparkDates.TryParseTimestamp(text, zone, historicOffsets: true, out _) =>
            $"a timestamp this machine can read: a time before {SparkDates.FirstRegionYear} in a region time zone (its own or the session "
            + $"time zone {zone.Id}), whose offset then this machine cannot give to the second; give the value with an offset (such as +08:00)",
        PrimitiveType { Name: PrimitiveType.Timestamp } => "a timestamp such as 2024-01-31 12:00:00 or 2024-01-31T12:00:00Z",
        PrimitiveType { Name: PrimitiveType.TimestampNtz } => "a timestamp without time zone such as 2024-01-31 12:00:00",
        _ => $"a partition value: a column of type {type} cannot be a partition column",
    };

    /// <summary>
    /// A refusal of a file's partition value: the value, its column (and file) and what the type's text is.
    /// </summary>
    public static DeltaException Refused(string text, DeltaType type, string column, string? file, TimeZoneInfo zone) =>
        new($"The partition value '{text}' of column '{column}'{(file is null ? "" : $" of the file {file}")} is not {Refusal(text, type, zone)}.");

    /// <summary>Reads the text as <see cref="TryParse"/> does; refused as <see cref="Refused"/> says.</summary>
    /// <exception cref="DeltaException">The text is not a value of the type.</exception>
    public static PartitionValue Parse(string? text, DeltaType type, string column, string? file, TimeZoneInfo zone, bool historicOffsets) =>
        TryParse(text, type, zone, historicOffsets, out PartitionValue value) ? value : throw Refused(text!, type, column, file, zone);

    /// <summary>An integer: ASCII digits after an optional sign, within a long.</summary>
    private static bool TryInteger(string text, out long value)
    {
        value = 0;
        int start = text[0] is '+' or '-' ? 1 : 0;
        return start < text.Length && !text.AsSpan(start).ContainsAnyExceptInRange('0', '9')
            && long.TryParse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out value);
    }

    private static bool Fits(long value, string type)
    {
        var (min, max) = Range(type);
        return value >= min && value <= max;
    }

    private static (long Min, long Max) Range(string type) => type switch
    {
        PrimitiveType.Byte => (sbyte.MinValue, sbyte.MaxValue),
        PrimitiveType.Short => (short.MinValue, short.MaxValue),
        PrimitiveType.Integer => (int.MinValue, int.MaxValue),
        _ => (long.MinValue, long.MaxValue),
    };

    /// <summary>
    /// A float or double: <c>[+-](digits[.[digits]] | .digits)[(e|E)[+-]digits]</c>, or <c>NaN</c>, <c>Infinity</c>
    /// or <c>inf</c> (any case) after an optional sign; rounded once, to a float for a float.
    /// </summary>
    private static bool TryReal(string text, bool single, out double value)
    {
        value = 0;
        ReadOnlySpan<char> rest = text;
        bool negative = false;
        if (rest[0] is '+' or '-')
        {
            negative = rest[0] == '-';
            rest = rest[1..];
        }
        if (rest.Equals("NaN", StringComparison.OrdinalIgnoreCase))
        {
            value = double.NaN;
            return true;
        }
        if (rest.Equals("Infinity", StringComparison.OrdinalIgnoreCase) || rest.Equals("inf", StringComparison.OrdinalIgnoreCase))
        {
            value = negative ? double.NegativeInfinity : double.PositiveInfinity;
            return true;
        }
        int i = 0, digits = 0;
        for (; i < rest.Length && char.IsAsciiDigit(rest[i]); i++) digits++;
        if (i < rest.Length && rest[i] == '.')
            for (i++; i < rest.Length && char.IsAsciiDigit(rest[i]); i++) digits++;
        if (digits == 0) return false;
        if (i < rest.Length && rest[i] is 'e' or 'E')
        {
            i++;
            if (i < rest.Length && rest[i] is '+' or '-') i++;
            int exponentStart = i;
            for (; i < rest.Length && char.IsAsciiDigit(rest[i]); i++) { }
            if (i == exponentStart) return false;
        }
        if (i != rest.Length) return false;
        const NumberStyles Shape = NumberStyles.AllowLeadingSign | NumberStyles.AllowDecimalPoint | NumberStyles.AllowExponent;
        if (single)
        {
            bool read = float.TryParse(text, Shape, CultureInfo.InvariantCulture, out float f);
            value = f;
            return read;
        }
        return double.TryParse(text, Shape, CultureInfo.InvariantCulture, out value);
    }
}

/// <summary>What a <see cref="PartitionValue"/> holds: its column's type, as far as its value tells.</summary>
internal enum PartitionKind : byte
{
    /// <summary>Null (no text, or an empty one).</summary>
    Null,
    /// <summary>A boolean: <see cref="PartitionValue.Boolean"/>.</summary>
    Boolean,
    /// <summary>A byte, short, integer or long: <see cref="PartitionValue.Integer"/>.</summary>
    Integer,
    /// <summary>A float: <see cref="PartitionValue.Real"/> holds it exactly.</summary>
    Float,
    /// <summary>A double: <see cref="PartitionValue.Real"/>.</summary>
    Double,
    /// <summary>A decimal: <see cref="PartitionValue.Unscaled"/> at <see cref="PartitionValue.Scale"/>.</summary>
    Decimal,
    /// <summary>A string: <see cref="PartitionValue.Text"/>.</summary>
    String,
    /// <summary>Binary: <see cref="PartitionValue.Text"/> as the log writes it.</summary>
    Binary,
    /// <summary>A date: days since 1970-01-01 in <see cref="PartitionValue.Integer"/>.</summary>
    Date,
    /// <summary>An instant: microseconds since 1970-01-01T00:00:00Z in <see cref="PartitionValue.Integer"/>.</summary>
    Timestamp,
    /// <summary>A wall time: microseconds since 1970-01-01 00:00:00 in <see cref="PartitionValue.Integer"/>.</summary>
    TimestampNtz,
}

/// <summary>A partition value read by <see cref="PartitionText"/>; each reader takes it in its own form.</summary>
internal readonly struct PartitionValue(PartitionKind kind, long integer = 0, double real = 0, Int128 unscaled = default, int scale = 0, string? text = null)
{
    public PartitionKind Kind { get; } = kind;

    /// <summary>An integer; a boolean as 1 or 0; days of a date; microseconds of a timestamp.</summary>
    public long Integer { get; } = integer;

    /// <summary>A float's or double's value.</summary>
    public double Real { get; } = real;

    /// <summary>A decimal's unscaled value.</summary>
    public Int128 Unscaled { get; } = unscaled;

    /// <summary>A decimal's scale (its column's).</summary>
    public int Scale { get; } = scale;

    /// <summary>A string's or binary value's text.</summary>
    public string? Text { get; } = text;

    public bool IsNull => Kind == PartitionKind.Null;

    public bool Boolean => Integer != 0;

    /// <summary>
    /// The value as Spark writes it in the log: <c>true</c>/<c>false</c>, an integer's digits, a float or double as
    /// Java prints it (<c>1.0E10</c>, <c>NaN</c>, <c>-Infinity</c>), a decimal with every digit of its scale
    /// (<c>1.50</c>), a date, a timestamp as a UTC instant, a wall time, a string as it is; null for null.
    /// </summary>
    public string? ToText() => Kind switch
    {
        PartitionKind.Null => null,
        PartitionKind.Boolean => Boolean ? "true" : "false",
        PartitionKind.Integer => Integer.ToString(CultureInfo.InvariantCulture),
        PartitionKind.Float => JavaNumbers.Float((float)Real),
        PartitionKind.Double => JavaNumbers.Double(Real),
        PartitionKind.Decimal => DecimalText.Format(Unscaled, Scale, strip: false),
        PartitionKind.Date => SparkDates.FormatDate((int)Integer),
        PartitionKind.Timestamp => SparkDates.FormatUtcPartition(Integer),
        PartitionKind.TimestampNtz => SparkDates.FormatTimestamp(Integer),
        _ => Text,
    };
}
