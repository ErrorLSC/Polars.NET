using System.Buffers;
using System.Globalization;
using System.Numerics;
using System.Text;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Text;

/// <summary>
/// Decimals as plain text and back: an unscaled value and a scale as Java's <c>BigDecimal.toPlainString</c> writes them
/// (every digit, no exponent), optionally without the fraction's trailing zeros (as after <c>stripTrailingZeros</c>, the
/// text of Hive's and ORC's decimals); exact decimal text (UTF-8 or UTF-16) to a Decimal128 unscaled value.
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
    [System.Runtime.CompilerServices.SkipLocalsInit]
    public static int Format(Int128 unscaled, int scale, bool strip, Span<byte> destination)
    {
        int at = 0;
        if (unscaled < 0) destination[at++] = (byte)'-';
        UInt128 magnitude = unscaled < 0 ? -(UInt128)unscaled : (UInt128)unscaled;
        if (scale <= 0)
        {
            magnitude.TryFormat(destination[at..], out int length, default, CultureInfo.InvariantCulture);
            at += length;
            if (unscaled == 0 || scale == 0) return at;
            destination.Slice(at, -scale).Fill((byte)'0');
            return at - scale;
        }
        // The digits apart, then copied around the point (no copy over itself).
        Span<byte> digits = stackalloc byte[40];
        magnitude.TryFormat(digits, out int count, default, CultureInfo.InvariantCulture);
        int whole = count - scale, start = Math.Max(whole, 0), end = count;
        if (whole > 0)
        {
            digits[..whole].CopyTo(destination[at..]);
            at += whole;
        }
        else destination[at++] = (byte)'0';
        if (strip)
        {
            // The fraction's trailing zeros, then a bare point, left out.
            while (end > start && digits[end - 1] == (byte)'0') end--;
            if (end == start) return at;
        }
        destination[at++] = (byte)'.';
        if (whole < 0)
        {
            destination.Slice(at, -whole).Fill((byte)'0');
            at -= whole;
        }
        digits[start..end].CopyTo(destination[at..]);
        return at + end - start;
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

    /// <inheritdoc cref="TryParse(ReadOnlySpan{byte}, int, int, out Int128)"/>
    [System.Runtime.CompilerServices.SkipLocalsInit] // every byte read is written by the transcoding first
    public static bool TryParse(ReadOnlySpan<char> text, int precision, int scale, out Int128 unscaled)
    {
        unscaled = 0;
        // Decimal text is ASCII: other text is no decimal.
        using NativeArray<byte>? large = text.Length > 128 ? new NativeArray<byte>(text.Length) : null;
        Span<byte> ascii = large is null ? stackalloc byte[128] : large.Span;
        return Ascii.FromUtf16(text, ascii, out int length) == OperationStatus.Done && TryParse(ascii[..length], precision, scale, out unscaled);
    }

    /// <summary>
    /// Parses <c>[-+]digits[.digits][e[-+]digits]</c> as an unscaled integer at <paramref name="scale"/>; false when
    /// the value has more fraction digits than the scale holds (non-zero ones) or more than
    /// <paramref name="precision"/> digits in all (38 at most: a precision past it is taken as 38, a negative one reads nothing).
    /// </summary>
    public static bool TryParse(ReadOnlySpan<byte> text, int precision, int scale, out Int128 unscaled)
    {
        unscaled = 0;
        if (precision < 0) return false;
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
        // Digits d1..dn with the decimal point after position p: value = digits * 10^(p - n + exponent). Zeros count
        // towards the 38 digits only once a digit that is not zero follows them: trailing zeros go into the shift.
        Int128 digits = 0;
        int count = 0, fractionDigits = 0, zeros = 0;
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
            if (d == 0)
            {
                if (count > 0) zeros++; // leading zeros never count
                continue;
            }
            count += zeros + 1;
            if (count > 38) return false;
            for (; zeros > 0; zeros--) digits *= 10;
            digits = digits * 10 + d;
        }
        // Strip trailing zeros of the fraction (they do not need scale).
        int shift = scale - fractionDigits + exponent + zeros; // multiply digits by 10^shift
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
        Int128 limit = Kernels.PowersOfTen.Int128s[Math.Min(precision, 38)];
        if (digits >= limit) return false;
        // Up a power of ten at a time, refused before the product reaches the limit (10^38 times 10 would wrap).
        Int128 mostBeforeShift = (limit - 1) / 10;
        for (int k = 0; k < shift; k++)
        {
            if (digits > mostBeforeShift) return false;
            digits *= 10;
        }
        unscaled = negative ? -digits : digits;
        return true;
    }
}
