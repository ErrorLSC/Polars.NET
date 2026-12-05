namespace Kaminari.Sazanami.Kernels;

/// <summary>The powers of ten as tables: every one a 64-bit integer holds, and every one a 128-bit integer holds.</summary>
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

    private static Int128[] Powers()
    {
        var powers = new Int128[39];
        powers[0] = 1;
        for (int i = 1; i < powers.Length; i++) powers[i] = powers[i - 1] * 10;
        return powers;
    }
}
