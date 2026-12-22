using Kaminari.Sazanami.Arrow.Builders;

namespace Kaminari.Sazanami.Kernels;

/// <summary>
/// 256-bit two's complement integers as Arrow's Decimal256 stores them (<see cref="Int256Bits"/>: little-endian 64-bit
/// words): checked against a precision, negated, added, and the products and quotients of 128-bit numbers, without a heap
/// allocation per value (big-endian bytes are read into them by <see cref="TwosComplement.TryReadInt256"/>).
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

    /// <summary><paramref name="a"/> + <paramref name="b"/> (wrapping).</summary>
    public static Int256Bits Add(in Int256Bits a, in Int256Bits b)
    {
        Int256Bits sum = default;
        UInt128 carry = (UInt128)a.P0 + b.P0;
        sum.P0 = (ulong)carry;
        carry = (carry >> 64) + a.P1 + b.P1;
        sum.P1 = (ulong)carry;
        carry = (carry >> 64) + a.P2 + b.P2;
        sum.P2 = (ulong)carry;
        carry = (carry >> 64) + a.P3 + b.P3;
        sum.P3 = (ulong)carry;
        return sum;
    }

    /// <summary>The whole product of two 128-bit numbers, unsigned.</summary>
    public static Int256Bits Multiply(UInt128 a, UInt128 b)
    {
        ulong a0 = (ulong)a, a1 = (ulong)(a >> 64), b0 = (ulong)b, b1 = (ulong)(b >> 64);
        Int256Bits product = default;
        ulong high = Math.BigMul(a0, b0, out product.P0);
        UInt128 middle = (UInt128)Math.BigMul(a0, b1, out ulong low1) + Math.BigMul(a1, b0, out ulong low2);
        UInt128 word1 = (UInt128)high + low1 + low2;
        product.P1 = (ulong)word1;
        ulong top = Math.BigMul(a1, b1, out ulong low3);
        UInt128 word2 = middle + low3 + (word1 >> 64);
        product.P2 = (ulong)word2;
        product.P3 = top + (ulong)(word2 >> 64);
        return product;
    }

    /// <summary><paramref name="dividend"/> / <paramref name="divisor"/> (not zero), both unsigned, and what is left.</summary>
    public static Int256Bits DivRem(in Int256Bits dividend, UInt128 divisor, out UInt128 remainder)
    {
        if (divisor == 0) throw new DivideByZeroException();
        // Schoolbook division by words of 64 bits (Knuth, 4.3.1, D), the divisor shifted until its top bit is set. With a
        // divisor of two words the estimate of each digit, corrected by the second word, is exact: nothing is added back.
        int shift = (int)UInt128.LeadingZeroCount(divisor);
        divisor <<= shift;
        ulong high = (ulong)(divisor >> 64), low = (ulong)divisor;
        int skipped = shift >> 6, bits = shift & 63; // the dividend shifted likewise, into six words
        ReadOnlySpan<ulong> words = [dividend.P0, dividend.P1, dividend.P2, dividend.P3];
        Int256Bits quotient = default;
        UInt128 left = 0;
        for (int i = 5; i >= 0; i--)
        {
            ulong next = Word(words, i - skipped) << bits | (bits == 0 ? 0 : Word(words, i - skipped - 1) >> (64 - bits));
            UInt128 digit, rest;
            if ((ulong)(left >> 64) >= high)
            {
                digit = ulong.MaxValue;
                rest = left - digit * high;
            }
            else (digit, rest) = UInt128.DivRem(left, high);
            while (rest >> 64 == 0 && digit * low > (rest << 64 | next))
            {
                digit--;
                rest += high;
            }
            left = unchecked((rest << 64 | next) - digit * low);
            switch (i)
            {
                case 0: quotient.P0 = (ulong)digit; break;
                case 1: quotient.P1 = (ulong)digit; break;
                case 2: quotient.P2 = (ulong)digit; break;
                case 3: quotient.P3 = (ulong)digit; break;
            }
        }
        remainder = left >> shift;
        return quotient;

        static ulong Word(ReadOnlySpan<ulong> words, int i) => (uint)i < (uint)words.Length ? words[i] : 0;
    }
}
