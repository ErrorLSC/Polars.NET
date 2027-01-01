using System.Buffers;
using System.Globalization;
using System.Numerics;

namespace Kaminari.Sazanami.Text;

/// <summary>Sizes in bytes as people write them in settings: <c>512MiB</c>, <c>2 GiB</c>, <c>1.5GB</c>, <c>1048576</c>.</summary>
internal static class ByteSizes
{
    /// <summary>
    /// Reads a size: a number (decimals allowed) and a unit, case-insensitive, spaces around ignored: none or <c>B</c>
    /// for bytes; <c>K</c>, <c>KiB</c>, <c>M</c>, <c>MiB</c>, <c>G</c>, <c>GiB</c>, <c>T</c>, <c>TiB</c> in powers of
    /// 1024; <c>KB</c>, <c>MB</c>, <c>GB</c>, <c>TB</c> in powers of 1000. False for anything else, a negative size or one
    /// beyond <see cref="long.MaxValue"/>.
    /// </summary>
    public static bool TryParse(ReadOnlySpan<char> text, out long bytes)
    {
        bytes = 0;
        text = text.Trim();
        int unitAt = text.Length;
        while (unitAt > 0 && char.IsAsciiLetter(text[unitAt - 1])) unitAt--;
        double? scale = text[unitAt..].ToString().ToLowerInvariant() switch
        {
            "" or "b" => 1,
            "k" or "kib" => 1L << 10,
            "m" or "mib" => 1L << 20,
            "g" or "gib" => 1L << 30,
            "t" or "tib" => 1L << 40,
            "kb" => 1e3,
            "mb" => 1e6,
            "gb" => 1e9,
            "tb" => 1e12,
            _ => null,
        };
        if (scale is not double factor
            || !double.TryParse(text[..unitAt].Trim(), NumberStyles.AllowDecimalPoint, CultureInfo.InvariantCulture, out double number))
            return false;
        double value = Math.Round(number * factor);
        if (value is < 0 or >= long.MaxValue) return false;
        bytes = (long)value;
        return true;
    }

    /// <summary>
    /// Reads a size as Spark reads one in a setting (<c>JavaUtils.byteStringAsBytes</c>): a whole number and a unit,
    /// case-insensitive, spaces around and between ignored: none or <c>b</c> for bytes; <c>k</c>/<c>kb</c>, <c>m</c>/<c>mb</c>,
    /// <c>g</c>/<c>gb</c>, <c>t</c>/<c>tb</c>, <c>p</c>/<c>pb</c> all in powers of 1024 (Spark's <c>128mb</c> is
    /// 128 MiB). False for anything else, a fraction (Spark refuses one) or a size beyond <see cref="long.MaxValue"/>.
    /// </summary>
    public static bool TryParseSpark(ReadOnlySpan<char> text, out long bytes)
    {
        bytes = 0;
        text = text.Trim();
        int digits = 0;
        while (digits < text.Length && char.IsAsciiDigit(text[digits])) digits++;
        int shift = text[digits..].TrimStart().ToString().ToLowerInvariant() switch
        {
            "" or "b" => 0,
            "k" or "kb" => 10,
            "m" or "mb" => 20,
            "g" or "gb" => 30,
            "t" or "tb" => 40,
            "p" or "pb" => 50,
            _ => -1,
        };
        if (digits == 0 || shift < 0
            || !long.TryParse(text[..digits], NumberStyles.None, CultureInfo.InvariantCulture, out long count)
            || count > long.MaxValue >> shift)
            return false;
        bytes = count << shift;
        return true;
    }

    private static readonly SearchValues<byte> s_ofNumbers = SearchValues.Create("0123456789.eE-"u8), s_space = SearchValues.Create(" \t\n\v\f\r"u8);

    /// <summary>
    /// Reads a size as DuckDB does: a number (with a fraction or an exponent, if it likes) and a unit that is always there, in any case: <c>B</c>, <c>byte</c>, <c>bytes</c>;
    /// <c>K</c>, <c>KB</c>, <c>kilobyte</c>, <c>kilobytes</c> and the like of mega, giga and tera in powers of 1000; <c>KiB</c>, <c>MiB</c>, <c>GiB</c>, <c>TiB</c> in powers of 1024. A
    /// part of a byte is cut off, and what stands behind the unit and a space is not read. False for anything else, a size below 0 or one a UInt64 does not hold.
    /// </summary>
    public static bool TryParseNamed(ReadOnlySpan<byte> text, out ulong bytes)
    {
        bytes = 0;
        text = WithoutSpace(text);
        int digits = text.IndexOfAnyExcept(s_ofNumbers);
        if (digits <= 0) return false;
        ReadOnlySpan<byte> number = text[..digits], unit = WithoutSpace(text[digits..]);
        if (unit.IndexOfAny(s_space) is >= 0 and var end) unit = unit[..end];
        Span<char> name = stackalloc char[9]; // as many as the longest has
        if (unit.Length > name.Length || System.Text.Ascii.ToLower(unit, name, out int written) != OperationStatus.Done) return false;
        ulong factor = name[..written] switch
        {
            "b" or "byte" or "bytes" => 1,
            "k" or "kb" or "kilobyte" or "kilobytes" => 1_000,
            "m" or "mb" or "megabyte" or "megabytes" => 1_000_000,
            "g" or "gb" or "gigabyte" or "gigabytes" => 1_000_000_000,
            "t" or "tb" or "terabyte" or "terabytes" => 1_000_000_000_000,
            "kib" => 1UL << 10,
            "mib" => 1UL << 20,
            "gib" => 1UL << 30,
            "tib" => 1UL << 40,
            _ => 0,
        };
        if (factor == 0) return false;
        // A whole number exactly: a double has 53 bits.
        if (!number.ContainsAnyExceptInRange((byte)'0', (byte)'9'))
        {
            if (!ulong.TryParse(number, NumberStyles.None, CultureInfo.InvariantCulture, out ulong whole) || whole > ulong.MaxValue / factor) return false;
            bytes = whole * factor;
            return true;
        }
        if (!double.TryParse(number, NumberStyles.AllowDecimalPoint | NumberStyles.AllowExponent | NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out double value)) return false;
        value *= factor;
        if (!(value is >= 0 and < 18446744073709551616.0)) return false;
        bytes = (ulong)value;
        return true;

        static ReadOnlySpan<byte> WithoutSpace(ReadOnlySpan<byte> text) => text.IndexOfAnyExcept(s_space) is >= 0 and var start ? text[start..] : [];
    }

    /// <summary>The most bytes <see cref="Write"/> writes.</summary>
    public const int MostWritten = 16;

    /// <summary>Writes a count of bytes as people read it, in powers of 1024 with one place, the rest cut off: <c>15.6 KiB</c>, <c>1 byte</c>, <c>-1.0 MiB</c>. The bytes written.</summary>
    public static int Write(long bytes, Span<byte> to)
    {
        int written = 0;
        if (bytes < 0) to[written++] = (byte)'-';
        ulong count = bytes < 0 ? 0 - (ulong)bytes : (ulong)bytes;
        int power = Math.Min(BitOperations.Log2(count) / 10, 5);
        (count >> 10 * power).TryFormat(to[written..], out int digits, default, CultureInfo.InvariantCulture);
        written += digits;
        ReadOnlySpan<byte> unit = power switch
        {
            0 => count == 1 ? " byte"u8 : " bytes"u8,
            1 => " KiB"u8,
            2 => " MiB"u8,
            3 => " GiB"u8,
            4 => " TiB"u8,
            _ => " PiB"u8,
        };
        if (power > 0)
        {
            to[written++] = (byte)'.';
            to[written++] = (byte)('0' + (count >> 10 * (power - 1) & 1023) * 10 / 1024);
        }
        unit.CopyTo(to[written..]);
        return written + unit.Length;
    }

    /// <summary>
    /// Reads a size as <see cref="TryParse"/> does, or a share of <paramref name="whole"/> bytes: a number above 0 and at
    /// most 100 followed by <c>%</c> (<c>25%</c>, <c>12.5 %</c>), at least one byte.
    /// </summary>
    public static bool TryParseSizeOrShare(ReadOnlySpan<char> text, long whole, out long bytes)
    {
        text = text.Trim();
        if (text is not [.., '%']) return TryParse(text, out bytes);
        bytes = 0;
        if (!double.TryParse(text[..^1].Trim(), NumberStyles.AllowDecimalPoint, CultureInfo.InvariantCulture, out double percent)
            || percent is not (> 0 and <= 100))
            return false;
        bytes = Math.Max(1, (long)(whole * percent / 100));
        return true;
    }
}
