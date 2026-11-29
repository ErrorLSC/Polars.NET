using System.Buffers;
using System.Globalization;
using System.Numerics;
using System.Text;

namespace Kaminari.Sazanami.Variants;

/// <summary>
/// Variant values converted as Spark's <c>try_variant_get</c> converts them (probed against Spark 4.2: the oracle is
/// <c>spark_variant_get.json</c> in the Seseragi tests): each method gives false where Spark gives null — a missing or
/// null value, a type with no conversion, a value out of the target's range, text that does not parse. Instants are
/// read in UTC (the session time zone of the oracle); timestamps without zone keep their wall time.
/// </summary>
/// <remarks>
/// Kinds Spark has no type for (times of day, nanosecond timestamps, UUIDs) convert only to text and to variants.
/// </remarks>
internal static class VariantCast
{
    private const long MicrosPerSecond = 1_000_000, MicrosPerDay = 86_400 * MicrosPerSecond;

    // ---- boolean ----------------------------------------------------------------------------------------------------

    public static bool TryBoolean(in VariantValue v, out bool result)
    {
        result = false;
        switch (v.Kind)
        {
            case VariantKind.Boolean:
                result = v.GetBoolean();
                return true;
            case VariantKind.Int8 or VariantKind.Int16 or VariantKind.Int32 or VariantKind.Int64:
                result = v.GetInt64() != 0;
                return true;
            case VariantKind.Double:
                result = v.GetDouble() != 0; // NaN is true
                return true;
            case VariantKind.Float:
                result = v.GetFloat() != 0;
                return true;
            case VariantKind.Decimal4 or VariantKind.Decimal8 or VariantKind.Decimal16:
                result = v.GetDecimal(out _) != 0;
                return true;
            case VariantKind.String:
                string text = Trimmed(v).ToLowerInvariant();
                if (text is "t" or "true" or "y" or "yes" or "1") result = true;
                else if (text is not ("f" or "false" or "n" or "no" or "0")) return false;
                return true;
            default:
                return false;
        }
    }

    // ---- integers ----------------------------------------------------------------------------------------------------

    /// <summary>An integer within [<paramref name="min"/>, <paramref name="max"/>]: fractions cut toward zero, instants as whole seconds (floor).</summary>
    public static bool TryInteger(in VariantValue v, long min, long max, out long result)
    {
        result = 0;
        Int128 value;
        switch (v.Kind)
        {
            case VariantKind.Boolean:
                value = v.GetBoolean() ? 1 : 0;
                break;
            case VariantKind.Int8 or VariantKind.Int16 or VariantKind.Int32 or VariantKind.Int64:
                value = v.GetInt64();
                break;
            case VariantKind.Double or VariantKind.Float:
                double d = v.Kind == VariantKind.Double ? v.GetDouble() : v.GetFloat();
                if (!double.IsFinite(d) || Math.Truncate(d) < min || Math.Truncate(d) > max) return false;
                value = (long)Math.Truncate(d);
                break;
            case VariantKind.Decimal4 or VariantKind.Decimal8 or VariantKind.Decimal16:
                Int128 unscaled = v.GetDecimal(out int scale);
                value = unscaled / Pow10(scale); // toward zero
                break;
            case VariantKind.String:
                string text = Trimmed(v);
                if (text.Length == 0 || !long.TryParse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long parsed)) return false;
                value = parsed;
                break;
            case VariantKind.Timestamp:
                value = Math.DivRem(v.GetTemporal(), MicrosPerSecond, out long rest) - (rest < 0 ? 1 : 0); // floor
                break;
            default:
                return false;
        }
        if (value < min || value > max) return false;
        result = (long)value;
        return true;
    }

    // ---- floating point --------------------------------------------------------------------------------------------

    public static bool TryDouble(in VariantValue v, out double result)
    {
        result = 0;
        switch (v.Kind)
        {
            case VariantKind.Boolean:
                result = v.GetBoolean() ? 1 : 0;
                return true;
            case VariantKind.Int8 or VariantKind.Int16 or VariantKind.Int32 or VariantKind.Int64:
                result = v.GetInt64();
                return true;
            case VariantKind.Double:
                result = v.GetDouble();
                return true;
            case VariantKind.Float:
                result = v.GetFloat(); // widened exactly: 1.1f is 1.100000023841858
                return true;
            case VariantKind.Decimal4 or VariantKind.Decimal8 or VariantKind.Decimal16:
                result = double.Parse(DecimalBytes(v, stackalloc byte[JavaNumbers.MaxDecimalBytes]), CultureInfo.InvariantCulture);
                return true;
            case VariantKind.String:
                return TryParseFloating(Trimmed(v), out result);
            case VariantKind.Timestamp:
                result = v.GetTemporal() / (double)MicrosPerSecond;
                return true;
            default:
                return false;
        }
    }

    public static bool TryFloat(in VariantValue v, out float result)
    {
        result = 0;
        if (v.Kind == VariantKind.String)
        {
            string text = Trimmed(v);
            if (Special(text) is { } special)
            {
                result = (float)special;
                return true;
            }
            return text.Length > 0 && IsDecimalNumber(text) && float.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out result);
        }
        switch (v.Kind)
        {
            case VariantKind.Int8 or VariantKind.Int16 or VariantKind.Int32 or VariantKind.Int64:
                result = v.GetInt64(); // rounded once, as Java's long to float
                return true;
            case VariantKind.Decimal4 or VariantKind.Decimal8 or VariantKind.Decimal16:
                result = float.Parse(DecimalBytes(v, stackalloc byte[JavaNumbers.MaxDecimalBytes]), CultureInfo.InvariantCulture);
                return true;
        }
        if (!TryDouble(v, out double d)) return false;
        result = (float)d;
        return true;
    }

    private static bool TryParseFloating(string text, out double result)
    {
        if (Special(text) is { } special)
        {
            result = special;
            return true;
        }
        result = 0;
        return text.Length > 0 && IsDecimalNumber(text) && double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out result);
    }

    /// <summary>NaN and the infinities as Java's and Spark's casts spell them (any case).</summary>
    private static double? Special(string text) => text.ToLowerInvariant() switch
    {
        "nan" => double.NaN,
        "inf" or "+inf" or "infinity" or "+infinity" => double.PositiveInfinity,
        "-inf" or "-infinity" => double.NegativeInfinity,
        _ => null,
    };

    /// <summary>Digits with an optional sign, point and exponent (no thousands, no hexadecimal, no words).</summary>
    private static bool IsDecimalNumber(string text)
    {
        int i = 0;
        if (i < text.Length && text[i] is '+' or '-') i++;
        int digits = 0;
        while (i < text.Length && char.IsAsciiDigit(text[i])) { i++; digits++; }
        if (i < text.Length && text[i] == '.')
        {
            i++;
            while (i < text.Length && char.IsAsciiDigit(text[i])) { i++; digits++; }
        }
        if (digits == 0) return false;
        if (i < text.Length && text[i] is 'e' or 'E')
        {
            i++;
            if (i < text.Length && text[i] is '+' or '-') i++;
            int exponent = 0;
            while (i < text.Length && char.IsAsciiDigit(text[i])) { i++; exponent++; }
            if (exponent == 0) return false;
        }
        return i == text.Length;
    }

    // ---- decimals ----------------------------------------------------------------------------------------------------

    /// <summary>A decimal of <paramref name="precision"/> digits, <paramref name="scale"/> after the point, rounded half up (away from zero).</summary>
    public static bool TryDecimal(in VariantValue v, int precision, int scale, out Int128 result)
    {
        result = 0;
        BigInteger unscaled;
        int from;
        switch (v.Kind)
        {
            case VariantKind.Boolean:
                (unscaled, from) = (v.GetBoolean() ? 1 : 0, 0);
                break;
            case VariantKind.Int8 or VariantKind.Int16 or VariantKind.Int32 or VariantKind.Int64:
                (unscaled, from) = (v.GetInt64(), 0);
                break;
            case VariantKind.Decimal4 or VariantKind.Decimal8 or VariantKind.Decimal16:
                unscaled = (BigInteger)v.GetDecimal(out from);
                break;
            case VariantKind.Double or VariantKind.Float:
                // Spark takes the shortest text of the value (BigDecimal.valueOf): 2.675 is 2.675, not 2.67499…
                double d = v.Kind == VariantKind.Double ? v.GetDouble() : v.GetFloat();
                if (!double.IsFinite(d)) return false;
                string shortest = v.Kind == VariantKind.Double ? d.ToString("R", CultureInfo.InvariantCulture) : v.GetFloat().ToString("R", CultureInfo.InvariantCulture);
                if (!TryParseDecimal(shortest, out unscaled, out from)) return false;
                break;
            case VariantKind.String:
                if (!TryParseDecimal(Trimmed(v), out unscaled, out from)) return false;
                break;
            case VariantKind.Timestamp:
                (unscaled, from) = (v.GetTemporal(), 6); // seconds, to the microsecond
                break;
            default:
                return false;
        }
        BigInteger rescaled = Rescale(unscaled, from, scale);
        if (BigInteger.Abs(rescaled) >= BigInteger.Pow(10, precision)) return false;
        result = (Int128)rescaled;
        return true;
    }

    private static BigInteger Rescale(BigInteger unscaled, int from, int to)
    {
        if (to >= from) return unscaled * BigInteger.Pow(10, to - from);
        BigInteger divisor = BigInteger.Pow(10, from - to);
        BigInteger quotient = BigInteger.DivRem(unscaled, divisor, out BigInteger remainder);
        if (BigInteger.Abs(remainder) * 2 >= divisor) quotient += unscaled.Sign; // half up: away from zero
        return quotient;
    }

    /// <summary>Text of a decimal number (sign, digits, point, exponent) as an unscaled integer and a scale.</summary>
    private static bool TryParseDecimal(string text, out BigInteger unscaled, out int scale)
    {
        unscaled = 0;
        scale = 0;
        if (!IsDecimalNumber(text)) return false;
        int e = text.IndexOfAny(['e', 'E']);
        int exponent = e < 0 ? 0 : int.Parse(text.AsSpan(e + 1), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture);
        string mantissa = e < 0 ? text : text[..e];
        int point = mantissa.IndexOf('.');
        string digits = point < 0 ? mantissa : mantissa.Remove(point, 1);
        if (digits is "+" or "-" or "") digits += "0";
        scale = (point < 0 ? 0 : mantissa.Length - point - 1) - exponent;
        unscaled = BigInteger.Parse(digits, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture);
        if (scale < 0)
        {
            unscaled *= BigInteger.Pow(10, -scale);
            scale = 0;
        }
        return true;
    }

    private static Int128 Pow10(int n)
    {
        Int128 p = 1;
        for (int i = 0; i < n; i++) p *= 10;
        return p;
    }

    /// <summary>A decimal's text: all digits, no exponent; with <paramref name="strip"/> no zeros at the end of the fraction.</summary>
    internal static string DecimalText(Int128 unscaled, int scale, bool strip) => JavaNumbers.Decimal(unscaled, scale, strip);

    // A decimal variant's digits (scale kept) in the room given.
    private static ReadOnlySpan<byte> DecimalBytes(in VariantValue v, Span<byte> room) =>
        room[..JavaNumbers.Decimal(v.GetDecimal(out int scale), scale, strip: false, room)];

    // ---- text and bytes ----------------------------------------------------------------------------------------------

    /// <summary>The value as Spark's cast to string writes it: strings as they are, objects and arrays as JSON.</summary>
    public static bool TryText(in VariantValue v, IBufferWriter<byte> output)
    {
        switch (v.Kind)
        {
            case VariantKind.Null:
                return false;
            case VariantKind.String:
                Write(output, v.GetBytes());
                return true;
            case VariantKind.Binary:
                ReadOnlySpan<byte> bytes = v.GetBytes();
                if (System.Text.Unicode.Utf8.IsValid(bytes)) Write(output, bytes);
                else Write(output, Encoding.UTF8.GetBytes(Encoding.UTF8.GetString(bytes))); // invalid sequences replaced, as Java's new String does
                return true;
            case VariantKind.Boolean:
                Write(output, v.GetBoolean() ? "true"u8 : "false"u8);
                return true;
            case VariantKind.Int8 or VariantKind.Int16 or VariantKind.Int32 or VariantKind.Int64:
                v.GetInt64().TryFormat(output.GetSpan(20), out int digits, default, CultureInfo.InvariantCulture);
                output.Advance(digits);
                return true;
            case VariantKind.Double:
                output.Advance(JavaNumbers.Double(v.GetDouble(), output.GetSpan(JavaNumbers.MaxBytes)));
                return true;
            case VariantKind.Float:
                output.Advance(JavaNumbers.Float(v.GetFloat(), output.GetSpan(JavaNumbers.MaxBytes)));
                return true;
            case VariantKind.Decimal4 or VariantKind.Decimal8 or VariantKind.Decimal16:
                output.Advance(JavaNumbers.Decimal(v.GetDecimal(out int scale), scale, strip: true, output.GetSpan(JavaNumbers.MaxDecimalBytes)));
                return true;
            case VariantKind.Date:
                output.Advance(JavaTime.Date(v.GetDate(), output.GetSpan(JavaTime.MaxBytes)));
                return true;
            case VariantKind.Timestamp or VariantKind.TimestampNtz:
                output.Advance(JavaTime.DateTime(v.GetTemporal(), output.GetSpan(JavaTime.MaxBytes)));
                return true;
            case VariantKind.TimestampNanos or VariantKind.TimestampNtzNanos:
                output.Advance(JavaTime.DateTimeNanos(v.GetTemporal(), output.GetSpan(JavaTime.MaxBytes)));
                return true;
            case VariantKind.Time:
                output.Advance(JavaTime.Time(v.GetTemporal(), output.GetSpan(JavaTime.MaxBytes)));
                return true;
            case VariantKind.Uuid:
                v.GetUuid().TryFormat(output.GetSpan(36), out int written, "D");
                output.Advance(written);
                return true;
            default: // objects and arrays
                VariantJson.Write(v.Metadata.Bytes, v.Bytes, output);
                return true;
        }
    }

    /// <summary>The bytes of a binary, or the UTF-8 bytes of a string.</summary>
    public static bool TryBinary(in VariantValue v, out ReadOnlySpan<byte> result)
    {
        result = default;
        if (v.Kind is not (VariantKind.Binary or VariantKind.String)) return false;
        result = v.GetBytes();
        return true;
    }

    // ---- dates and instants ----------------------------------------------------------------------------------------

    /// <summary>A date (days since 1970-01-01): of a date, an instant (UTC), a wall time, or date text.</summary>
    public static bool TryDate(in VariantValue v, out int result)
    {
        result = 0;
        switch (v.Kind)
        {
            case VariantKind.Date:
                result = v.GetDate();
                return true;
            case VariantKind.Timestamp or VariantKind.TimestampNtz:
                long micros = v.GetTemporal();
                result = (int)(Math.DivRem(micros, MicrosPerDay, out long rest) - (rest < 0 ? 1 : 0));
                return true;
            case VariantKind.String:
                return SparkDates.TryParseDate(Trimmed(v), out result);
            default:
                return false;
        }
    }

    /// <summary>
    /// An instant in microseconds since the epoch (UTC) or, with <paramref name="local"/>, a wall time: of an instant,
    /// a wall time, a date (midnight), text (its zone applied to an instant, left out of a wall time) and, for an
    /// instant only, a number of seconds.
    /// </summary>
    public static bool TryTimestamp(in VariantValue v, bool local, out long result)
    {
        result = 0;
        switch (v.Kind)
        {
            case VariantKind.Timestamp or VariantKind.TimestampNtz:
                result = v.GetTemporal();
                return true;
            case VariantKind.Date:
                result = v.GetDate() * MicrosPerDay;
                return true;
            case VariantKind.String:
                return SparkDates.TryParseTimestamp(Trimmed(v), local, out result);
            case VariantKind.Int8 or VariantKind.Int16 or VariantKind.Int32 or VariantKind.Int64 when !local:
                long seconds = v.GetInt64();
                if (seconds > long.MaxValue / MicrosPerSecond || seconds < long.MinValue / MicrosPerSecond) return false;
                result = seconds * MicrosPerSecond;
                return true;
            case VariantKind.Double or VariantKind.Float when !local:
                double d = (v.Kind == VariantKind.Double ? v.GetDouble() : v.GetFloat()) * MicrosPerSecond;
                if (!double.IsFinite(d) || d >= 9.2233720368547758e18 || d < -9.2233720368547758e18) return false;
                result = (long)d; // toward zero
                return true;
            case VariantKind.Decimal4 or VariantKind.Decimal8 or VariantKind.Decimal16 when !local:
                BigInteger micros = (BigInteger)v.GetDecimal(out int scale) * MicrosPerSecond / BigInteger.Pow(10, scale); // toward zero
                if (micros > long.MaxValue || micros < long.MinValue) return false;
                result = (long)micros;
                return true;
            default:
                return false;
        }
    }

    // ---- helpers -----------------------------------------------------------------------------------------------------

    private static string Trimmed(in VariantValue v) => Encoding.UTF8.GetString(v.GetBytes()).Trim();

    private static void Write(IBufferWriter<byte> output, ReadOnlySpan<byte> bytes)
    {
        bytes.CopyTo(output.GetSpan(bytes.Length));
        output.Advance(bytes.Length);
    }

    private static void Write(IBufferWriter<byte> output, string text)
    {
        Span<byte> span = output.GetSpan(Encoding.UTF8.GetMaxByteCount(text.Length));
        output.Advance(Encoding.UTF8.GetBytes(text, span));
    }
}
