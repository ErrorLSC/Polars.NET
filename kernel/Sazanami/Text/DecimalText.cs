using System.Globalization;
using System.Numerics;
using System.Text;

namespace Kaminari.Sazanami.Text;

/// <summary>
/// Decimals as plain text and back: an unscaled value and a scale as Java's <c>BigDecimal.toPlainString</c> writes them
/// (every digit, no exponent), optionally without the fraction's trailing zeros (as after <c>stripTrailingZeros</c>, the
/// text of Hive's and ORC's decimals); exact decimal text to a Decimal128 unscaled value.
/// </summary>
internal static class DecimalText
{
    /// <summary>The most bytes <see cref="Format(Int128, int, bool, Span{byte})"/> writes at a scale of 0 to 38 (39 digits, zeros before them, a point and a sign).</summary>
    public const int MaxFormatBytes = 48;

    /// <summary>
    /// Writes <paramref name="unscaled"/> at <paramref name="scale"/> as plain text into <paramref name="destination"/>
    /// (<see cref="MaxFormatBytes"/> bytes; and as many more as a negative scale adds zeros); returns the bytes written.
    /// One digit at least before the point; with <paramref name="strip"/> no zeros at the end of the fraction (and no
    /// point when none is left). A zero is never negative.
    /// </summary>
    public static int Format(Int128 unscaled, int scale, bool strip, Span<byte> destination)
    {
        Span<byte> digits = stackalloc byte[40];
        UInt128 magnitude = unscaled < 0 ? -(UInt128)unscaled : (UInt128)unscaled;
        magnitude.TryFormat(digits, out int count, default, CultureInfo.InvariantCulture);
        int at = 0;
        if (unscaled < 0) destination[at++] = (byte)'-';
        if (scale <= 0)
        {
            digits[..count].CopyTo(destination[at..]);
            at += count;
            if (unscaled == 0 || scale == 0) return at;
            destination.Slice(at, -scale).Fill((byte)'0');
            return at - scale;
        }
        // Zeros before the digits so that one is left of the point.
        int padded = Math.Max(count, scale + 1), zeros = padded - count, whole = padded - scale, fraction = scale;
        if (strip)
        {
            while (fraction > 0 && Digit(digits, zeros, whole + fraction - 1) == '0') fraction--;
        }
        for (int i = 0; i < whole; i++) destination[at++] = Digit(digits, zeros, i);
        if (fraction > 0)
        {
            destination[at++] = (byte)'.';
            for (int i = 0; i < fraction; i++) destination[at++] = Digit(digits, zeros, whole + i);
        }
        return at;

        // Digit i of the digits with zeros before them.
        static byte Digit(ReadOnlySpan<byte> digits, int zeros, int i) => i < zeros ? (byte)'0' : digits[i - zeros];
    }

    /// <inheritdoc cref="Format(Int128, int, bool, Span{byte})"/>
    public static string Format(Int128 unscaled, int scale, bool strip)
    {
        if (scale < 0) return Format((BigInteger)unscaled, scale, strip);
        Span<byte> text = stackalloc byte[MaxFormatBytes];
        return Encoding.ASCII.GetString(text[..Format(unscaled, scale, strip, text)]);
    }

    /// <summary>A decimal of any width as <see cref="Format(Int128, int, bool, Span{byte})"/> writes one, as a string.</summary>
    public static string Format(BigInteger unscaled, int scale, bool strip)
    {
        if (scale <= 0) return (unscaled * BigInteger.Pow(10, -scale)).ToString(CultureInfo.InvariantCulture);
        string digits = BigInteger.Abs(unscaled).ToString(CultureInfo.InvariantCulture).PadLeft(scale + 1, '0');
        string whole = digits[..^scale], fraction = digits[^scale..];
        if (strip) fraction = fraction.TrimEnd('0');
        string text = fraction.Length == 0 ? whole : $"{whole}.{fraction}";
        return unscaled.Sign < 0 ? "-" + text : text;
    }

    /// <summary>
    /// Parses <c>[-+]digits[.digits][e[-+]digits]</c> as an unscaled integer at <paramref name="scale"/>; false when
    /// the value has more fraction digits than the scale holds (non-zero ones) or more than
    /// <paramref name="precision"/> digits in all.
    /// </summary>
    public static bool TryParse(ReadOnlySpan<byte> text, int precision, int scale, out Int128 unscaled)
    {
        unscaled = 0;
        int i = 0;
        bool negative = false;
        if (i < text.Length && text[i] is (byte)'-' or (byte)'+') negative = text[i++] == (byte)'-';
        int start = i;
        int pointAt = -1;
        int end = i;
        for (; end < text.Length; end++)
        {
            byte c = text[end];
            if (c == (byte)'.' && pointAt < 0) pointAt = end;
            else if ((uint)(c - '0') > 9) break;
        }
        if (end == start || (end == start + 1 && pointAt == start)) return false;
        int exponent = 0;
        if (end < text.Length)
        {
            if (text[end] is not ((byte)'e' or (byte)'E')) return false;
            if (!int.TryParse(text[(end + 1)..], NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out exponent)) return false;
            if (Math.Abs(exponent) > 400) return false;
        }
        // Digits d1..dn with the decimal point after position p: value = digits * 10^(p - n + exponent).
        Int128 digits = 0;
        int count = 0, fractionDigits = 0;
        bool afterPoint = false;
        for (int k = start; k < end; k++)
        {
            if (k == pointAt)
            {
                afterPoint = true;
                continue;
            }
            int d = text[k] - '0';
            if (afterPoint) fractionDigits++;
            if (count == 0 && d == 0)
            {
                continue; // leading zeros
            }
            if (++count > 38) return false;
            digits = digits * 10 + d;
        }
        // Strip trailing zeros of the fraction (they do not need scale).
        int shift = scale - fractionDigits + exponent; // multiply digits by 10^shift
        while (shift < 0 && digits != 0 && digits % 10 == 0)
        {
            digits /= 10;
            shift++;
        }
        if (digits == 0)
        {
            unscaled = 0;
            return true;
        }
        if (shift < 0) return false;
        Int128 limit = Kernels.PowersOfTen.Int128s[precision];
        for (int k = 0; k < shift; k++)
        {
            digits *= 10;
            if (digits >= limit) return false;
        }
        if (digits >= limit) return false;
        unscaled = negative ? -digits : digits;
        return true;
    }
}
