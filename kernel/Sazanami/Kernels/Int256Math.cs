using Kaminari.Sazanami.Arrow.Builders;

namespace Kaminari.Sazanami.Kernels;

/// <summary>
/// 256-bit two's complement integers as Arrow's Decimal256 stores them (<see cref="Int256Bits"/>: little-endian 64-bit
/// words): checked against a precision and negated, without a heap allocation per value (big-endian bytes are read
/// into them by <see cref="TwosComplement.TryReadInt256"/>).
/// </summary>
internal static class Int256Math
{
    /// <summary>Whether the value is negative.</summary>
    public static bool IsNegative(in Int256Bits value) => (long)value.P3 < 0;

    /// <summary>Whether |<paramref name="value"/>| is below 10^<paramref name="digits"/> (a decimal of that precision holds it).</summary>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="digits"/> is not 0 to 76.</exception>
    public static bool FitsDigits(in Int256Bits value, int digits)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan((uint)digits, (uint)(PowersOfTen.Int256s.Length - 1), nameof(digits));
        Int256Bits magnitude = IsNegative(value) ? Negate(value) : value;
        Int256Bits bound = PowersOfTen.Int256s[digits];
        // The words from the most significant: the first that differs decides.
        if (magnitude.P3 != bound.P3) return magnitude.P3 < bound.P3;
        if (magnitude.P2 != bound.P2) return magnitude.P2 < bound.P2;
        if (magnitude.P1 != bound.P1) return magnitude.P1 < bound.P1;
        return magnitude.P0 < bound.P0;
    }

    /// <summary>-<paramref name="value"/> (wrapping: the most negative value is its own negation, read as 2^255 unsigned).</summary>
    public static Int256Bits Negate(in Int256Bits value)
    {
        Int256Bits negated = default;
        UInt128 carry = 1;
        carry += ~value.P0;
        negated.P0 = (ulong)carry;
        carry = (carry >> 64) + ~value.P1;
        negated.P1 = (ulong)carry;
        carry = (carry >> 64) + ~value.P2;
        negated.P2 = (ulong)carry;
        carry = (carry >> 64) + ~value.P3;
        negated.P3 = (ulong)carry;
        return negated;
    }
}
