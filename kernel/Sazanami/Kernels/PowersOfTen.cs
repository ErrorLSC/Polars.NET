using Kaminari.Sazanami.Arrow.Builders;

namespace Kaminari.Sazanami.Kernels;

/// <summary>The powers of ten as tables: every one a 64-bit, a 128-bit and a 256-bit integer holds.</summary>
internal static class PowersOfTen
{
    /// <summary>10^0 to 10^18, by exponent.</summary>
    public static ReadOnlySpan<long> Longs =>
    [
        1, 10, 100, 1_000, 10_000, 100_000, 1_000_000, 10_000_000, 100_000_000, 1_000_000_000, 10_000_000_000, 100_000_000_000,
        1_000_000_000_000, 10_000_000_000_000, 100_000_000_000_000, 1_000_000_000_000_000, 10_000_000_000_000_000,
        100_000_000_000_000_000, 1_000_000_000_000_000_000,
    ];

    /// <summary>10^0 to 10^38, by exponent.</summary>
    public static ReadOnlySpan<Int128> Int128s => Wide;

    private static readonly Int128[] Wide = Powers();

    /// <summary>10^0 to 10^76, by exponent, as 256-bit integers (Decimal256's precisions).</summary>
    public static ReadOnlySpan<Int256Bits> Int256s => Widest;

    private static readonly Int256Bits[] Widest = Powers256();

    // Each power ten times the one before, word by word with the carry.
    private static Int256Bits[] Powers256()
    {
        var powers = new Int256Bits[77];
        powers[0].P0 = 1;
        for (int i = 1; i < powers.Length; i++)
        {
            Int256Bits p = powers[i - 1];
            UInt128 carry = (UInt128)p.P0 * 10;
            powers[i].P0 = (ulong)carry;
            carry = (carry >> 64) + (UInt128)p.P1 * 10;
            powers[i].P1 = (ulong)carry;
            carry = (carry >> 64) + (UInt128)p.P2 * 10;
            powers[i].P2 = (ulong)carry;
            carry = (carry >> 64) + (UInt128)p.P3 * 10;
            powers[i].P3 = (ulong)carry;
        }
        return powers;
    }

    private static Int128[] Powers()
    {
        var powers = new Int128[39];
        powers[0] = 1;
        for (int i = 1; i < powers.Length; i++) powers[i] = powers[i - 1] * 10;
        return powers;
    }
}
