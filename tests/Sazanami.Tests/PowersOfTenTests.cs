using System.Numerics;
using Kaminari.Sazanami.Kernels;

namespace Sazanami.Tests;

/// <summary><see cref="PowersOfTen"/>: every power of ten a 64-bit and a 128-bit integer hold, by exponent.</summary>
public class PowersOfTenTests
{
    [Fact]
    public void The_tables_hold_every_power_of_ten_their_integers_hold()
    {
        Assert.Equal(19, PowersOfTen.Longs.Length);
        for (int e = 0; e < PowersOfTen.Longs.Length; e++) Assert.Equal(BigInteger.Pow(10, e), (BigInteger)PowersOfTen.Longs[e]);
        Assert.True(BigInteger.Pow(10, 19) > long.MaxValue);
        Assert.Equal(39, PowersOfTen.Int128s.Length);
        for (int e = 0; e < PowersOfTen.Int128s.Length; e++) Assert.Equal(BigInteger.Pow(10, e), (BigInteger)PowersOfTen.Int128s[e]);
        Assert.True(BigInteger.Pow(10, 39) > (BigInteger)Int128.MaxValue);
    }
}
