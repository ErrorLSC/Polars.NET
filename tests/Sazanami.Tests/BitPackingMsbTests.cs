using Kaminari.Sazanami.Encodings;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="BitPackingMsb"/> against a plain bit writer and back through <see cref="BitUnpackingMsb"/>: every width
/// 1–64, counts that end mid-byte, the bits past the last value zero, values too wide and too short a destination
/// refused.
/// </summary>
public class BitPackingMsbTests
{
    private static byte[] Reference(ulong[] values, int width)
    {
        byte[] packed = new byte[(values.Length * width + 7) / 8];
        long bit = 0;
        foreach (ulong value in values)
        {
            for (int b = width - 1; b >= 0; b--, bit++)
            {
                if (((value >> b) & 1) != 0) packed[bit >> 3] |= (byte)(0x80 >> (int)(bit & 7));
            }
        }
        return packed;
    }

    private static ulong[] Values(Random random, int count, int width) =>
        [.. Enumerable.Range(0, count).Select(_ => width == 64 ? (ulong)random.NextInt64() ^ ((ulong)random.Next(2) << 63) : (ulong)random.NextInt64() & ((1UL << width) - 1))];

    [Fact]
    public void Every_width_packs_as_the_reference_and_unpacks_back()
    {
        var random = new Random(5);
        for (int width = 1; width <= 64; width++)
        {
            foreach (int count in (int[])[0, 1, 7, 8, 9, 70, 512])
            {
                ulong[] values = Values(random, count, width);
                if (count > 2)
                {
                    values[0] = width == 64 ? ulong.MaxValue : (1UL << width) - 1; // all ones
                    values[1] = 0;
                }
                byte[] packed = new byte[BitUnpackingMsb.PackedBytes(count, width) + 3];
                packed.AsSpan().Fill(0xAB);
                int written = BitPackingMsb.Pack(values, width, packed);
                Assert.Equal(BitUnpackingMsb.PackedBytes(count, width), written);
                Assert.Equal(Reference(values, width), packed[..written]);
                Assert.All(packed[written..], static b => Assert.Equal(0xAB, b));
                ulong[] read = new ulong[count];
                BitUnpackingMsb.Unpack<ulong>(packed, 0, width, read);
                Assert.Equal(values, read);
            }
        }
    }

    [Fact]
    public void Width_zero_writes_nothing_and_misfits_are_refused()
    {
        Assert.Equal(0, BitPackingMsb.Pack([0, 0, 0], 0, []));
        Assert.Throws<ArgumentException>(() => BitPackingMsb.Pack([4], 2, new byte[1]));
        Assert.Throws<ArgumentException>(() => BitPackingMsb.Pack([1, 1, 1], 3, new byte[1]));
        // whole-byte widths, the misfit after values that fit
        Assert.Throws<ArgumentException>(() => BitPackingMsb.Pack([1, 256], 8, new byte[2]));
        Assert.Throws<ArgumentException>(() => BitPackingMsb.Pack([1, 2, 1UL << 24], 24, new byte[9]));
        Assert.Throws<ArgumentException>(() => BitPackingMsb.Pack([1, 1UL << 56], 56, new byte[14]));
        Assert.Throws<ArgumentOutOfRangeException>(() => BitPackingMsb.Pack([1], 65, new byte[9]));
    }
}
