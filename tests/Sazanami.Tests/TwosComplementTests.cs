using System.Numerics;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Kernels;

namespace Sazanami.Tests;

/// <summary><see cref="TwosComplement"/> against BigInteger: big-endian bytes read into 64, 128 and 256 bits, little-endian values written back at any width.</summary>
public class TwosComplementTests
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

    // Random big-endian bytes, half of the long ones sign extension ahead of their last `keep` bytes.
    private static byte[] BigEndian(Random random, int length, int keep, int round)
    {
        byte[] bytes = new byte[length];
        random.NextBytes(bytes);
        if (length > keep && round % 2 == 0) bytes.AsSpan(0, length - keep).Fill((sbyte)bytes[0] < 0 ? (byte)0xFF : (byte)0);
        if (length > keep && round % 4 == 0) bytes[length - keep] ^= 0x80; // the first byte kept disagrees with the sign
        return bytes;
    }

    [Fact]
    public void BigEndianBytes_ReadAsTheirValue_OrRefusedWhenTheyDoNotFit()
    {
        var random = new Random(128);
        for (int round = 0; round < 6000; round++)
        {
            byte[] bytes = BigEndian(random, random.Next(0, 40), round % 3 == 0 ? 16 : 32, round);
            BigInteger expected = bytes.Length == 0 ? BigInteger.Zero : new BigInteger(bytes, isUnsigned: false, isBigEndian: true);
            bool fits128 = expected >= (BigInteger)Int128.MinValue && expected <= (BigInteger)Int128.MaxValue;
            Assert.Equal(fits128, TwosComplement.TryReadInt128(bytes, out Int128 value128));
            if (fits128) Assert.Equal(expected, (BigInteger)value128);
            bool fits256 = expected >= -BigInteger.Pow(2, 255) && expected < BigInteger.Pow(2, 255);
            Assert.Equal(fits256, TwosComplement.TryReadInt256(bytes, out Int256Bits value256));
            if (fits256) Assert.Equal(expected, Of(value256));
            if (bytes.Length is > 0 and <= 8) Assert.Equal(expected, (BigInteger)TwosComplement.ReadLong(bytes));
        }
    }

    [Fact]
    public void LittleEndianValues_WrittenAtAnyWidth_OrRefusedWhenTheyDoNotHold()
    {
        var random = new Random(256);
        foreach (int width in (int[])[4, 8, 16, 32])
        for (int round = 0; round < 3000; round++)
        {
            // A value of a random magnitude, sign-extended to the width.
            int significant = random.Next(1, width + 1);
            byte[] le = new byte[width];
            random.NextBytes(le.AsSpan(0, significant));
            le.AsSpan(significant).Fill((sbyte)le[significant - 1] < 0 ? (byte)0xFF : (byte)0);
            BigInteger value = new(le, isUnsigned: false, isBigEndian: false);
            int shortest = value.GetByteCount(isUnsigned: false);

            int target = random.Next(1, 40);
            bool holds = shortest <= target;
            Assert.Equal(holds, TwosComplement.FitsIn(le, target));
            byte[] be = Enumerable.Repeat((byte)0x5A, target).ToArray();
            Assert.Equal(holds, TwosComplement.TryWriteBigEndian(le, be));
            if (holds) Assert.Equal(value, new BigInteger(be, isUnsigned: false, isBigEndian: true));
            else Assert.All(be, b => Assert.Equal(0x5A, b)); // nothing written
        }
    }

    [Fact]
    public void Edges_AreExact()
    {
        Assert.True(TwosComplement.FitsIn([0x80, 0xFF], 1));
        Assert.False(TwosComplement.FitsIn([0x80, 0x00], 1));
        Assert.False(TwosComplement.FitsIn([0x7F, 0xFF], 1));
        Assert.Throws<ArgumentOutOfRangeException>(() => TwosComplement.FitsIn([0], 0));
        // Wider than the value: sign-extended.
        byte[] wide = new byte[6];
        Assert.True(TwosComplement.TryWriteBigEndian([0xFE, 0xFF], wide));
        Assert.Equal([0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFE], wide);
        Assert.True(TwosComplement.TryReadInt128([], out Int128 zero));
        Assert.Equal(Int128.Zero, zero);
    }
}
