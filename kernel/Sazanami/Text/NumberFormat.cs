using System.Globalization;
using System.Numerics;
using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Sazanami.Text;

/// <summary>How a <see cref="NumberFormat"/> writes a number's digits.</summary>
internal enum NumberNotation
{
    /// <summary>All its digits: an integer's, a decimal's with the places of its scale, a floating number's shortest ones (<see cref="FloatText.Shortest{T}"/>).</summary>
    Plain,

    /// <summary>With <see cref="NumberFormat.Precision"/> places: C's <c>f</c>.</summary>
    Fixed,

    /// <summary>One digit, <see cref="NumberFormat.Precision"/> places and an exponent of two digits at least: C's <c>e</c>.</summary>
    Scientific,

    /// <summary><see cref="NumberFormat.Precision"/> digits without zeros at their end, with an exponent where it is below -4 or not below the precision: C's <c>g</c>.</summary>
    General,

    /// <summary>An integer in hexadecimal digits, one below 0 behind its sign.</summary>
    Hexadecimal,
}

/// <summary>Where a text or a number stands in a width it does not fill.</summary>
internal enum TextAlign
{
    Start,
    End,
    Center,

    /// <summary>Filled up between a number's sign and its digits.</summary>
    Inside,
}

/// <summary>
/// A way to write numbers: the digits, what stands before and behind them, what parts groups of them, and the width they are filled up to. What C's
/// <c>printf</c>, Python's and fmt's <c>format</c> and .NET's formats F and N ask for. A floating number's digits are those of its exact value, half to
/// even; a decimal is rounded half away from zero, and has no zero below 0.
/// </summary>
internal sealed class NumberFormat
{
    /// <summary>The most places or digits a format asks for.</summary>
    public const int MaxPrecision = 999;

    public NumberNotation Notation { get; init; }

    /// <summary>Whether hexadecimal digits and the letter of an exponent are capitals.</summary>
    public bool Upper { get; init; }

    public int Precision { get; init; }

    /// <summary>What stands before a number not below 0.</summary>
    public byte[] PositivePrefix { get; init; } = [];

    /// <summary>What stands behind it.</summary>
    public byte[] PositiveSuffix { get; init; } = [];

    public byte[] NegativePrefix { get; init; } = [(byte)'-'];

    public byte[] NegativeSuffix { get; init; } = [];

    public byte[] Point { get; init; } = [(byte)'.'];

    /// <summary>What parts groups of the digits before the point; empty: nothing.</summary>
    public byte[] Separator { get; init; } = [];

    /// <summary>The sizes of the groups from the point on, the last of them again and again; a 0 at the end: the digits left are one group.</summary>
    public int[] GroupSizes { get; init; } = [3];

    public byte[] NaN { get; init; } = [.. "NaN"u8];

    public byte[] PositiveInfinity { get; init; } = [.. "inf"u8];

    public byte[] NegativeInfinity { get; init; } = [.. "-inf"u8];

    /// <summary>The width in characters a text is filled up to.</summary>
    public int Width { get; init; }

    public TextAlign Align { get; init; } = TextAlign.End;

    /// <summary>The character it is filled up with.</summary>
    public byte[] Fill { get; init; } = [(byte)' '];

    // The most bytes of the digits (with the point and an exponent) before they are laid out.
    private int MostDigits(int whole) => whole + Precision + 16;

    /// <summary>The most bytes a number of <paramref name="whole"/> digits before the point takes.</summary>
    public int Most(int whole)
    {
        int digits = Math.Max(MostDigits(whole), FloatText.MaxShortestBytes);
        int around = Math.Max(PositivePrefix.Length + PositiveSuffix.Length, NegativePrefix.Length + NegativeSuffix.Length) + Point.Length + Math.Max(NaN.Length, Math.Max(PositiveInfinity.Length, NegativeInfinity.Length));
        return digits + (whole + 1) * Separator.Length + around + Width * Fill.Length;
    }

    /// <summary>Writes an integer of 64 bits at most to the start of <paramref name="to"/> (<see cref="Most"/> bytes at least): the bytes written.</summary>
    [SkipLocalsInit]
    public int Write<T>(T value, Span<byte> to) where T : unmanaged, IBinaryInteger<T>
    {
        if (Notation is not (NumberNotation.Plain or NumberNotation.Hexadecimal)) return WriteDecimal(Int128.CreateChecked(value), 0, to);
        bool negative = T.IsNegative(value);
        ulong magnitude = negative ? 0 - ulong.CreateTruncating(value) : ulong.CreateTruncating(value);
        Span<byte> digits = stackalloc byte[20];
        magnitude.TryFormat(digits, out int count, Notation == NumberNotation.Plain ? default : Upper ? "X" : "x", CultureInfo.InvariantCulture);
        return Lay(digits[..count], negative, to);
    }

    /// <summary>Writes a floating number to the start of <paramref name="to"/> (<see cref="Most"/> bytes at least): the bytes written.</summary>
    [SkipLocalsInit]
    public int WriteFloating<T>(T value, Span<byte> to) where T : unmanaged, IFloatingPointIeee754<T>, IUtf8SpanFormattable
    {
        if (!T.IsFinite(value)) return Named(T.IsNaN(value) ? NaN : T.IsNegative(value) ? NegativeInfinity : PositiveInfinity, to);
        bool negative = T.IsNegative(value);
        T size = T.Abs(value);
        Span<byte> digits = stackalloc byte[FloatText.MaxFixedBytes(MaxPrecision) + 32];
        int count;
        switch (Notation)
        {
            case NumberNotation.Fixed:
                count = FloatText.Fixed(double.CreateChecked(size), Precision, digits);
                break;
            case NumberNotation.Scientific or NumberNotation.General:
            {
                Span<byte> written = stackalloc byte[MaxPrecision + 32];
                int places = Notation == NumberNotation.Scientific ? Precision : Math.Max(Precision, 1) - 1;
                int length = FloatText.FixedScientific(double.CreateChecked(size), places, written); // d.ddde-x
                int exponent = int.Parse(written[(places == 0 ? 2 : places + 3)..length], NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture);
                if (places > 0) written.Slice(2, places).CopyTo(written[1..]);
                count = Exponential(written[..(places + 1)], exponent, digits);
                break;
            }
            default:
                count = FloatText.Shortest(size, digits);
                break;
        }
        return Lay(digits[..count], negative, to);
    }

    /// <summary>Writes the decimal <paramref name="unscaled"/> / 10^<paramref name="scale"/> to the start of <paramref name="to"/> (<see cref="Most"/> bytes at least): the bytes written.</summary>
    [SkipLocalsInit]
    public int WriteDecimal(Int128 unscaled, int scale, Span<byte> to)
    {
        UInt128 magnitude = Magnitude(unscaled);
        Span<byte> digits = stackalloc byte[MaxPrecision + 64];
        int count;
        switch (Notation)
        {
            case NumberNotation.Fixed:
            {
                int places = Math.Min(Precision, scale);
                magnitude = Shortened(magnitude, scale - places);
                count = DecimalText.Format((Int128)magnitude, places, strip: false, digits);
                if (Precision > places)
                {
                    if (places == 0) digits[count++] = (byte)'.';
                    digits.Slice(count, Precision - places).Fill((byte)'0');
                    count += Precision - places;
                }
                break;
            }
            case NumberNotation.Scientific or NumberNotation.General:
            {
                Span<byte> written = stackalloc byte[MaxPrecision + 64];
                int asked = Notation == NumberNotation.Scientific ? Precision + 1 : Math.Max(Precision, 1);
                magnitude.TryFormat(written, out int has, default, CultureInfo.InvariantCulture);
                int exponent = magnitude == 0 ? 0 : has - 1 - scale;
                if (has > asked)
                {
                    magnitude = Shortened(magnitude, has - asked);
                    magnitude.TryFormat(written, out int kept, default, CultureInfo.InvariantCulture);
                    if (kept > asked) exponent++; // 9.99 became 10.0
                }
                else written[has..asked].Fill((byte)'0');
                count = Exponential(written[..asked], exponent, digits);
                break;
            }
            default:
                count = DecimalText.Format((Int128)magnitude, scale, strip: false, digits);
                break;
        }
        return Lay(digits[..count], unscaled < 0 && magnitude != 0, to);
    }

    private static UInt128 Magnitude(Int128 value) => value < 0 ? -(UInt128)value : (UInt128)value;

    // Without its last digits, rounded half up.
    private static UInt128 Shortened(UInt128 value, int digits)
    {
        if (digits <= 0) return value;
        var (quotient, rest) = UInt128.DivRem(value, (UInt128)PowersOfTen.Int128s[digits]);
        return rest >= (UInt128)PowersOfTen.Int128s[digits] / 2 ? quotient + 1 : quotient;
    }

    // Digits d₀d₁… × 10^exponent as `Scientific` or `General` write them.
    private int Exponential(scoped ReadOnlySpan<byte> digits, int exponent, Span<byte> to)
    {
        int at = 0;
        if (Notation == NumberNotation.General)
        {
            int asked = digits.Length;
            digits = digits.TrimEnd((byte)'0');
            if (exponent >= -4 && exponent < asked)
            {
                if (digits.IsEmpty) digits = "0"u8;
                if (exponent < 0)
                {
                    "0."u8.CopyTo(to);
                    to.Slice(2, -exponent - 1).Fill((byte)'0');
                    digits.CopyTo(to[(1 - exponent)..]);
                    return 1 - exponent + digits.Length;
                }
                int whole = exponent + 1;
                if (digits.Length <= whole)
                {
                    digits.CopyTo(to);
                    to[digits.Length..whole].Fill((byte)'0');
                    return whole;
                }
                digits[..whole].CopyTo(to);
                to[whole] = (byte)'.';
                digits[whole..].CopyTo(to[(whole + 1)..]);
                return digits.Length + 1;
            }
        }
        to[at++] = digits[0];
        if (digits.Length > 1)
        {
            to[at++] = (byte)'.';
            digits[1..].CopyTo(to[at..]);
            at += digits.Length - 1;
        }
        to[at++] = Upper ? (byte)'E' : (byte)'e';
        to[at++] = exponent < 0 ? (byte)'-' : (byte)'+';
        Math.Abs(exponent).TryFormat(to[at..], out int written, "00", CultureInfo.InvariantCulture);
        return at + written;
    }

    // What is no number's digits: its name, never filled up with zeros.
    private int Named(ReadOnlySpan<byte> name, Span<byte> to)
    {
        bool inside = Align == TextAlign.Inside;
        int written = Begin(name.Length, inside ? TextAlign.End : Align, inside ? " "u8 : Fill, to, out int behind);
        name.CopyTo(to[written..]);
        return Filled(to, written + name.Length, behind, inside ? " "u8 : Fill);
    }

    // The digits of a number's size (with a point and an exponent) between what stands around them.
    private int Lay(scoped ReadOnlySpan<byte> digits, bool negative, Span<byte> to)
    {
        ReadOnlySpan<byte> prefix = negative ? NegativePrefix : PositivePrefix, suffix = negative ? NegativeSuffix : PositiveSuffix;
        int whole = digits.IndexOfAnyExceptInRange((byte)'0', (byte)'9');
        if (whole < 0 || Notation == NumberNotation.Hexadecimal) whole = digits.Length;
        bool hasPoint = whole < digits.Length && digits[whole] == '.';
        int length = prefix.Length + digits.Length + (hasPoint ? Point.Length - 1 : 0) + suffix.Length + (Separator.Length == 0 ? 0 : Separators(whole) * Separator.Length);
        // (Counted in bytes: a format that asks for a width has signs, points and separators of one byte.)
        int at = Begin(length, Align, Fill, to, out int behind);
        if (Align == TextAlign.Inside)
        {
            prefix.CopyTo(to);
            at = Filled(to, prefix.Length, behind, Fill);
            behind = 0;
        }
        else
        {
            prefix.CopyTo(to[at..]);
            at += prefix.Length;
        }
        if (Separator.Length == 0)
        {
            digits[..whole].CopyTo(to[at..]);
            at += whole;
        }
        else at = Grouped(digits[..whole], to, at);
        if (hasPoint)
        {
            Point.CopyTo(to[at..]);
            at += Point.Length;
            whole++;
        }
        digits[whole..].CopyTo(to[at..]);
        at += digits.Length - whole;
        suffix.CopyTo(to[at..]);
        return Filled(to, at + suffix.Length, behind, Fill);
    }

    // What a text of so many characters is filled up with before it (written) and behind it.
    private int Begin(int length, TextAlign align, scoped ReadOnlySpan<byte> fill, Span<byte> to, out int behind)
    {
        int missing = Math.Max(Width - length, 0);
        int before = align switch { TextAlign.End => missing, TextAlign.Center => missing / 2, _ => 0 };
        behind = missing - before;
        return Filled(to, 0, before, fill);
    }

    /// <summary>Writes <paramref name="fill"/> <paramref name="times"/> times at <paramref name="at"/>: the place behind them.</summary>
    internal static int Filled(Span<byte> to, int at, int times, scoped ReadOnlySpan<byte> fill)
    {
        if (fill.Length == 1)
        {
            to.Slice(at, times).Fill(fill[0]);
            return at + times;
        }
        for (int i = 0; i < times; i++, at += fill.Length) fill.CopyTo(to[at..]);
        return at;
    }

    private int Separators(int whole)
    {
        int count = 0;
        for (int group = 0; ; group++)
        {
            int size = GroupSizes.Length == 0 ? 0 : GroupSizes[Math.Min(group, GroupSizes.Length - 1)];
            if (size == 0 || whole <= size) return count;
            whole -= size;
            count++;
        }
    }

    private int Grouped(scoped ReadOnlySpan<byte> digits, Span<byte> to, int at)
    {
        int end = at + digits.Length + Separators(digits.Length) * Separator.Length, place = end;
        for (int group = 0; ; group++)
        {
            int size = GroupSizes.Length == 0 ? 0 : GroupSizes[Math.Min(group, GroupSizes.Length - 1)];
            if (size == 0 || digits.Length <= size)
            {
                digits.CopyTo(to[at..]);
                return end;
            }
            place -= size;
            digits[^size..].CopyTo(to[place..]);
            place -= Separator.Length;
            Separator.CopyTo(to[place..]);
            digits = digits[..^size];
        }
    }
}
