using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Arrow.Builders;

namespace Kaminari.Sazanami.Kernels;

/// <summary>
/// Arithmetic on the unscaled values of decimals of up to 38 digits, exact whatever the operands (256 bits where 128 are
/// too few) and rounded once, half to even; a result of more digits than asked for is refused (and 0). One value at a time: over
/// columns, <c>Blocks.DecimalBlocks</c> is several times faster.
/// </summary>
internal static class DecimalMath
{
    /// <summary>The digits a Decimal128 holds.</summary>
    public const int MaxDigits = 38;

    /// <summary>Whether |<paramref name="value"/>| is below 10^<paramref name="digits"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool Fits(Int128 value, int digits)
    {
        Int128 bound = PowersOfTen.Int128s[digits];
        return value < bound && value > -bound;
    }

    /// <summary>The digits of <paramref name="value"/> (1 for zero).</summary>
    public static int Digits(Int128 value)
    {
        UInt128 magnitude = Magnitude(value);
        int digits = 1;
        while (digits <= MaxDigits && magnitude >= (UInt128)PowersOfTen.Int128s[digits]) digits++;
        return digits;
    }

    /// <summary><paramref name="a"/> × 10^<paramref name="shiftA"/> + <paramref name="b"/> × 10^<paramref name="shiftB"/> (shifts of 0 to 38); false when it has more than 38 digits.</summary>
    public static bool TryAdd(Int128 a, int shiftA, Int128 b, int shiftB, out Int128 sum)
    {
        Int256Bits wide = Int256Math.Add(Scaled(a, shiftA), Scaled(b, shiftB));
        sum = 0;
        if (!Int256Math.FitsDigits(wide, MaxDigits)) return false;
        sum = new Int128(wide.P1, wide.P0);
        return true;

        static Int256Bits Scaled(Int128 value, int shift)
        {
            Int256Bits scaled = Int256Math.Multiply(Magnitude(value), (UInt128)PowersOfTen.Int128s[shift]);
            return value < 0 ? Int256Math.Negate(scaled) : scaled;
        }
    }

    /// <summary><paramref name="a"/> × <paramref name="b"/> × 10^<paramref name="shift"/> (-38 to 38), rounded; false when it has more than 38 digits.</summary>
    public static bool TryMultiply(Int128 a, Int128 b, int shift, out Int128 product)
    {
        Int256Bits wide = Int256Math.Multiply(Magnitude(a), Magnitude(b));
        if (shift < 0) return TrySigned(Rounded(wide, (UInt128)PowersOfTen.Int128s[-shift]), a < 0 != b < 0, out product);
        product = 0;
        if (!Int256Math.FitsDigits(wide, MaxDigits)) return false;
        return TrySigned(Int256Math.Multiply(new UInt128(wide.P1, wide.P0), (UInt128)PowersOfTen.Int128s[shift]), a < 0 != b < 0, out product);
    }

    /// <summary><paramref name="a"/> × 10^<paramref name="shift"/> (0 to 76) / <paramref name="b"/> (not zero), rounded; false when it has more than 38 digits.</summary>
    public static bool TryDivide(Int128 a, Int128 b, int shift, out Int128 quotient)
    {
        UInt128 dividend = Magnitude(a);
        if (shift > MaxDigits)
        {
            // A dividend of more than 76 digits over a divisor of up to 38 leaves more than 38.
            Int256Bits first = Int256Math.Multiply(dividend, (UInt128)PowersOfTen.Int128s[shift - MaxDigits]);
            quotient = 0;
            if (!Int256Math.FitsDigits(first, MaxDigits)) return false;
            (dividend, shift) = (new UInt128(first.P1, first.P0), MaxDigits);
        }
        return TrySigned(Rounded(Int256Math.Multiply(dividend, (UInt128)PowersOfTen.Int128s[shift]), Magnitude(b)), a < 0 != b < 0, out quotient);
    }

    /// <summary>
    /// What is left of <paramref name="a"/> × 10^<paramref name="shiftA"/> divided towards zero by <paramref name="b"/>
    /// × 10^<paramref name="shiftB"/> (not zero; one of the shifts is 0, the other up to 38): the sign of
    /// <paramref name="a"/>, and no further from zero than either, so it always has a value.
    /// </summary>
    public static Int128 Remainder(Int128 a, int shiftA, Int128 b, int shiftB)
    {
        UInt128 dividend = Magnitude(a), divisor = Magnitude(b), rest;
        if (shiftB == 0) Int256Math.DivRem(Int256Math.Multiply(dividend, (UInt128)PowersOfTen.Int128s[shiftA]), divisor, out rest);
        else
        {
            Int256Bits wide = Int256Math.Multiply(divisor, (UInt128)PowersOfTen.Int128s[shiftB]);
            // A divisor beyond 128 bits is beyond the dividend, which is left whole.
            rest = (wide.P2 | wide.P3) != 0 ? dividend : dividend % new UInt128(wide.P1, wide.P0);
        }
        return a < 0 ? -(Int128)rest : (Int128)rest;
    }

    /// <summary>
    /// <paramref name="value"/> × 10^<paramref name="shift"/> (-38 to 38), rounded half to even, or
    /// <paramref name="awayFromZero"/>; false when it has more than <paramref name="digits"/> digits.
    /// </summary>
    public static bool TryRescale(Int128 value, int shift, int digits, out Int128 result, bool awayFromZero = false)
    {
        if (shift < 0)
        {
            Int128 divisor = PowersOfTen.Int128s[-shift];
            result = awayFromZero ? DivideAwayFromZero(value, divisor) : Divide(value, divisor);
            if (Fits(result, digits)) return true;
            result = 0;
            return false;
        }
        // Compared before it is multiplied: what fits then does not wrap.
        bool fits = value == 0 || shift < digits && Fits(value, digits - shift);
        result = fits ? value * PowersOfTen.Int128s[shift] : 0;
        return fits;
    }

    /// <summary><paramref name="value"/> / <paramref name="divisor"/> (above zero), rounded half to even.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static Int128 Divide(Int128 value, Int128 divisor)
    {
        UInt128 magnitude = Magnitude(value), by = (UInt128)divisor;
        UInt128 quotient;
        if ((magnitude | by) >> 64 == 0)
        {
            (ulong q, ulong rest) = Math.DivRem((ulong)magnitude, (ulong)by);
            quotient = q + (IsUp(q, rest, (ulong)by) ? 1UL : 0);
        }
        else
        {
            (quotient, UInt128 rest) = UInt128.DivRem(magnitude, by);
            if (rest > by - rest || rest == by - rest && (quotient & 1) != 0) quotient++;
        }
        return value < 0 ? -(Int128)quotient : (Int128)quotient;

        static bool IsUp(ulong quotient, ulong rest, ulong by) => rest > by - rest || rest == by - rest && (quotient & 1) != 0;
    }

    /// <summary><paramref name="value"/> / <paramref name="divisor"/> (above zero, at most 10^38), rounded half away from zero.</summary>
    public static Int128 DivideAwayFromZero(Int128 value, Int128 divisor)
    {
        (Int128 quotient, Int128 rest) = Int128.DivRem(value, divisor);
        rest = Int128.Abs(rest);
        return rest < divisor - rest ? quotient : value < 0 ? quotient - 1 : quotient + 1;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static UInt128 Magnitude(Int128 value) => value < 0 ? unchecked(-(UInt128)value) : (UInt128)value;

    private static Int256Bits Rounded(in Int256Bits dividend, UInt128 divisor)
    {
        Int256Bits quotient = Int256Math.DivRem(dividend, divisor, out UInt128 rest);
        bool up = rest > divisor - rest || rest == divisor - rest && (quotient.P0 & 1) != 0;
        return up ? Int256Math.Add(quotient, new Int256Bits { P0 = 1 }) : quotient;
    }

    private static bool TrySigned(in Int256Bits magnitude, bool negative, out Int128 value)
    {
        value = 0;
        if (!Int256Math.FitsDigits(magnitude, MaxDigits)) return false;
        value = new Int128(magnitude.P1, magnitude.P0);
        if (negative) value = -value;
        return true;
    }
}
