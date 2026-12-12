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
    [Fact]
    public void ResizeAndMinimal_AgainstBigInteger()
    {
        var random = new Random(77);
        for (int round = 0; round < 20_000; round++)
        {
            byte[] source = new byte[random.Next(0, 24)];
            random.NextBytes(source);
            if (source.Length > 1 && random.Next(2) == 0) source.AsSpan(0, random.Next(1, source.Length)).Fill((sbyte)source[^1] < 0 ? (byte)0xFF : (byte)0);
            BigInteger value = source.Length == 0 ? BigInteger.Zero : new BigInteger(source, isUnsigned: false, isBigEndian: true);
            int target = random.Next(0, 24);
            bool holds = value.IsZero || value.GetByteCount(isUnsigned: false) <= target;
            byte[] into = Enumerable.Repeat((byte)0x5A, target).ToArray();
            Assert.Equal(holds, TwosComplement.TryResizeBigEndian(source, into));
            if (holds && target > 0) Assert.Equal(value, new BigInteger(into, isUnsigned: false, isBigEndian: true));
            else if (!holds) Assert.All(into, b => Assert.Equal(0x5A, b)); // nothing written

            if (value.GetByteCount(isUnsigned: false) > 16) continue;
            byte[] minimal = TwosComplement.MinimalBigEndian((Int128)value);
            Assert.Equal(value.ToByteArray(isUnsigned: false, isBigEndian: true), minimal); // BigInteger's are the fewest too
        }
    }

    [Fact]
    public void ResizeAndMinimal_Edges()
    {
        Assert.Equal([0x00], TwosComplement.MinimalBigEndian(0));
        Assert.Equal([0xFF], TwosComplement.MinimalBigEndian(-1));
        Assert.Equal([0x00, 0x80], TwosComplement.MinimalBigEndian(128));
        Assert.Equal([0xFF, 0x7F], TwosComplement.MinimalBigEndian(-129));
        Assert.Equal(16, TwosComplement.MinimalBigEndian(Int128.MinValue).Length);
        byte[] wide = new byte[4];
        Assert.True(TwosComplement.TryResizeBigEndian([0x80], wide));
        Assert.Equal([0xFF, 0xFF, 0xFF, 0x80], wide);
        Assert.True(TwosComplement.TryResizeBigEndian([0xFF, 0xFF, 0x80], wide.AsSpan(0, 1))); // narrowed over sign extension
        Assert.Equal(0x80, wide[0]);
        Assert.False(TwosComplement.TryResizeBigEndian([0x00, 0x80], wide.AsSpan(0, 1)));
        Assert.False(TwosComplement.TryResizeBigEndian([0x01], []));
        Assert.True(TwosComplement.TryResizeBigEndian([], wide));
        Assert.Equal([0, 0, 0, 0], wide);
    }

    [Fact]
    public void Big_endian_values_of_any_lengths_compare_by_value()
    {
        // Against BigInteger: lengths 0 to 20, values around the sign and the widths, and random ones.
        var random = new Random(20261212);
        List<byte[]> values = [[], [0x00], [0xFF], [0x7F], [0x80], [0x00, 0x80], [0xFF, 0x7F], [0xFF, 0xFF, 0x80], [0x00, 0x00, 0x01]];
        for (int i = 0; i < 400; i++)
        {
            byte[] v = new byte[random.Next(0, 21)];
            random.NextBytes(v);
            if (v.Length > 1 && random.Next(3) == 0) v[0] = (sbyte)v[1] < 0 ? (byte)0xFF : (byte)0; // sign extension
            values.Add(v);
        }
        foreach (byte[] a in values)
        {
            foreach (byte[] b in values)
            {
                BigInteger x = new(a, isUnsigned: false, isBigEndian: true), y = new(b, isUnsigned: false, isBigEndian: true);
                Assert.Equal(x.CompareTo(y), Math.Sign(TwosComplement.CompareBigEndian(a, b)));
            }
        }
    }

    [Fact]
    public void LittleEndianBytes_AreBitConverters()
    {
        Assert.Equal(BitConverter.GetBytes(-2), LittleEndianBytes.Int32(-2));
        Assert.Equal(BitConverter.GetBytes(long.MinValue + 3), LittleEndianBytes.Int64(long.MinValue + 3));
        Assert.Equal(BitConverter.GetBytes(-0.0f), LittleEndianBytes.Single(-0.0f));
        Assert.Equal(BitConverter.GetBytes(double.Epsilon), LittleEndianBytes.Double(double.Epsilon));
    }
}
