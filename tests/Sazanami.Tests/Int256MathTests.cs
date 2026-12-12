using System.Numerics;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Kernels;

namespace Sazanami.Tests;

/// <summary><see cref="Int256Math"/> against BigInteger: big-endian bytes of any length read, precisions checked, negation.</summary>
public class Int256MathTests
{
    private static BigInteger Of(Int256Bits v)
    {
        byte[] little = new byte[32];
        BitConverter.TryWriteBytes(little.AsSpan(0, 8), v.P0);
        BitConverter.TryWriteBytes(little.AsSpan(8, 8), v.P1);
        BitConverter.TryWriteBytes(little.AsSpan(16, 8), v.P2);
        BitConverter.TryWriteBytes(little.AsSpan(24, 8), v.P3);
        return new BigInteger(little, isUnsigned: false, isBigEndian: false);
    }

    [Fact]
    public void BigEndianValues_ReadAsTheirValue_OrRefusedWhenTheyDoNotFit()
    {
        var random = new Random(256);
        BigInteger max = BigInteger.Pow(2, 255) - 1, min = -BigInteger.Pow(2, 255);
        for (int round = 0; round < 5000; round++)
        {
            int length = random.Next(0, 40);
            byte[] bytes = new byte[length];
            random.NextBytes(bytes);
            if (length > 32 && round % 2 == 0)
            {
                // Sign extension ahead of the last 32 bytes (fits when the 33rd byte from the end agrees).
                byte sign = (sbyte)bytes[0] < 0 ? (byte)0xFF : (byte)0;
                bytes.AsSpan(0, length - 32).Fill(sign);
            }
            BigInteger expected = length == 0 ? BigInteger.Zero : new BigInteger(bytes, isUnsigned: false, isBigEndian: true);
            bool fits = expected >= min && expected <= max;
            Assert.Equal(fits, TwosComplement.TryReadInt256(bytes, out Int256Bits value));
            if (!fits) continue;
            Assert.Equal(expected, Of(value));
            Assert.Equal(expected < 0, Int256Math.IsNegative(value));
            Assert.Equal(expected == min ? min : -expected, Of(Int256Math.Negate(value)));
            int digits = random.Next(0, 77);
            Assert.Equal(BigInteger.Abs(expected) < BigInteger.Pow(10, digits), Int256Math.FitsDigits(value, digits));
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(38)]
    [InlineData(39)]
    [InlineData(76)]
    public void TheBoundsOfAPrecision_AreExact(int digits)
    {
        BigInteger bound = BigInteger.Pow(10, digits);
        foreach (BigInteger v in (BigInteger[])[bound - 1, bound, -(bound - 1), -bound])
        {
            Assert.True(TwosComplement.TryReadInt256(v.ToByteArray(isUnsigned: false, isBigEndian: true), out Int256Bits value));
            Assert.Equal(BigInteger.Abs(v) < bound, Int256Math.FitsDigits(value, digits));
        }
        Assert.Equal(bound, Of(PowersOfTen.Int256s[digits]));
        Assert.Throws<ArgumentOutOfRangeException>(() => Int256Math.FitsDigits(default, 77));
    }
}
