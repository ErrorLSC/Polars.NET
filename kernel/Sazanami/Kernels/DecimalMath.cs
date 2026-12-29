using System.Numerics;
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

    /// <summary>
    /// A floating value as a decimal of <paramref name="scale"/> places as .NET 11 has it, on every runtime: the exact binary value
    /// rounded half to even where System.Decimal's 96 bits end, and that half to even at the scale. False (and 0) for a NaN, a value beyond
    /// System.Decimal (2^96), and one of more than <paramref name="digits"/> digits.
    /// </summary>
    public static bool TryOfDouble(double value, int digits, int scale, out Int128 result)
    {
        result = 0;
        (ulong mantissa, int exponent) = Parts(value);
        if (exponent > MaxExponent || BitOperations.Log2(mantissa | 1) + exponent >= 96) return false;
        if (mantissa == 0) return true;
        // At most floor(log10 |value|), and at least that less 1.
        int magnitude = (BitOperations.Log2(mantissa) + exponent) * 1233 >> 12;
        // System.Decimal keeps this many places at least, and at most 28.
        int kept = Math.Clamp(25 - magnitude, 0, 28);
        UInt128 whole;
        if (scale < kept)
        {
            // |value| × 10^scale = scaled × 2^shift, which is below 10^28. What System.Decimal makes of the value is no farther from it than half
            // of its last place: rounding either gives the same but where the fraction is that near to a half.
            UInt128 scaled = new(Math.BigMul(mantissa, PowerOfFive(scale), out ulong low), low);
            int shift = exponent + scale;
            if (shift >= 0) whole = scaled << shift;
            else if (shift <= -128) return true;
            else
            {
                whole = scaled >> -shift;
                UInt128 half = UInt128.One << (-shift - 1), fraction = scaled - (whole << -shift);
                // (10^-n / 2 is at most 2^-(1 + floor(n log2 10)).)
                int near = -shift - 1 - (127 - (int)Int128.LeadingZeroCount(PowersOfTen.Int128s[kept - scale]));
                UInt128 apart = fraction > half ? fraction - half : half - fraction;
                if (apart == 0 || near >= 0 && apart <= UInt128.One << near) return Twice(out result);
                if (fraction > half) whole++;
            }
            if (whole >= (UInt128)PowersOfTen.Int128s[digits]) return false;
            result = value < 0 ? -(Int128)whole : (Int128)whole;
            return true;
        }
        return Twice(out result);

        // By System.Decimal's own value: the largest scale up to 28 whose digits 96 bits hold.
        bool Twice(out Int128 result)
        {
            for (int own = Math.Clamp(28 - magnitude, 0, 28); ; own--)
            {
                UInt128 scaled = (UInt128)mantissa * (UInt128)(PowersOfTen.Int128s[own] >> own);
                int shift = exponent + own;
                if (shift > 0 && 128 - (int)UInt128.LeadingZeroCount(scaled) + shift > 96) continue; // (Of a scale of 0 it is below 2^96.)
                UInt128 rounded = shift >= 0 ? scaled << shift : ShiftedToEven(scaled, -shift);
                if (rounded >> 96 != 0) continue;
                return TryRescale(value < 0 ? -(Int128)rounded : (Int128)rounded, scale - own, digits, out result);
            }
        }

        static UInt128 ShiftedToEven(UInt128 value, int by)
        {
            if (by >= 128) return 0; // less than half
            UInt128 whole = value >> by, rest = value - (whole << by), half = UInt128.One << (by - 1);
            return rest > half || rest == half && (whole & 1) != 0 ? whole + 1 : whole;
        }
    }

    /// <summary>
    /// A floating value as a decimal of <paramref name="scale"/> places as SQL has it: the exact binary value rounded once, half away from
    /// zero. False (and 0) for a NaN, an infinity and a value of more than <paramref name="digits"/> digits.
    /// </summary>
    public static bool TryRoundDouble(double value, int digits, int scale, out Int128 result)
    {
        result = 0;
        (ulong mantissa, int exponent) = Parts(value);
        if (exponent > MaxExponent) return false;
        if (mantissa == 0) return true;
        // |value| × 10^scale = scaled × 2^shift, scaled of at most 142 bits; a half is the last bit shifted out.
        Int256Bits scaled = Int256Math.Multiply(mantissa, (UInt128)(PowersOfTen.Int128s[scale] >> scale));
        int shift = exponent + scale;
        UInt128 low = new(scaled.P1, scaled.P0), whole;
        if (shift >= 0)
        {
            if (scaled.P2 != 0 || shift > (int)UInt128.LeadingZeroCount(low)) return false;
            whole = low << shift;
        }
        else
        {
            int by = -shift - 1;
            if (by >= 192) return true; // less than half
            UInt128 twice;
            if (by < 128)
            {
                if (scaled.P2 >> Math.Min(by, 63) != 0) return false; // 2^128 and beyond
                twice = by == 0 ? low : low >> by | (UInt128)scaled.P2 << (128 - by);
            }
            else twice = scaled.P2 >> (by - 128);
            whole = (twice >> 1) + (twice & 1);
        }
        if (whole >= (UInt128)PowersOfTen.Int128s[digits]) return false;
        result = value < 0 ? -(Int128)whole : (Int128)whole;
        return true;
    }

    /// <summary>The exponent of the largest finite doubles, as <see cref="Parts"/> gives it.</summary>
    private const int MaxExponent = 971;

    /// <summary>|<paramref name="value"/>| as a whole number of 53 bits times a power of two; one of a NaN or an infinity is above <see cref="MaxExponent"/>.</summary>
    private static (ulong Mantissa, int Exponent) Parts(double value)
    {
        ulong bits = BitConverter.DoubleToUInt64Bits(value), fraction = bits & (1UL << 52) - 1;
        int biased = (int)(bits >> 52) & 0x7FF;
        return biased == 0 ? (fraction, -1074) : (fraction | 1UL << 52, biased - 1075);
    }

    /// <summary>5^<paramref name="exponent"/> (0 to 27).</summary>
    private static ulong PowerOfFive(int exponent) => (ulong)(PowersOfTen.Int128s[exponent] >> exponent);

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
