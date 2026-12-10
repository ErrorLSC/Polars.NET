using Kaminari.Sazanami.Arrow.Builders;

namespace Kaminari.Sazanami.Kernels;

/// <summary>
/// 256-bit two's complement integers as Arrow's Decimal256 stores them (<see cref="Int256Bits"/>: little-endian 64-bit
/// words): read from big-endian bytes (as Parquet, Avro and Iceberg store decimals) and checked against a precision,
/// without a heap allocation per value.
/// </summary>
internal static class Int256Math
{
    /// <summary>
    /// Big-endian two's complement of any length as 256 bits (an empty span is 0); false when it does not fit (bytes
    /// beyond the last 32 that are not sign extension).
    /// </summary>
    public static bool TryFromBigEndian(ReadOnlySpan<byte> bigEndian, out Int256Bits value)
    {
        value = default;
        if (bigEndian.IsEmpty) return true;
        bool negative = (sbyte)bigEndian[0] < 0;
        byte sign = negative ? (byte)0xFF : (byte)0;
        if (bigEndian.Length > 32)
        {
            int extra = bigEndian.Length - 32;
            if (bigEndian[..extra].ContainsAnyExcept(sign) || (sbyte)bigEndian[extra] < 0 != negative) return false;
            bigEndian = bigEndian[extra..];
        }
        ulong fill = negative ? ulong.MaxValue : 0;
        value.P0 = Word(bigEndian, 0, fill);
        value.P1 = Word(bigEndian, 1, fill);
        value.P2 = Word(bigEndian, 2, fill);
        value.P3 = Word(bigEndian, 3, fill);
        return true;

        // Little-endian word w of the value: the bytes it holds, from the end of the big-endian span, sign-filled above.
        static ulong Word(ReadOnlySpan<byte> bigEndian, int w, ulong fill)
        {
            ulong word = fill;
            for (int b = 0; b < 8; b++)
            {
                int at = bigEndian.Length - 1 - (8 * w + b);
                if (at < 0) break;
                word = word & ~(0xFFUL << (8 * b)) | (ulong)bigEndian[at] << (8 * b);
            }
            return word;
        }
    }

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
