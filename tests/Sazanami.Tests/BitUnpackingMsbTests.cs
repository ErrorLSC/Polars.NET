using Kaminari.Sazanami.Encodings;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="BitUnpackingMsb"/> against values packed most significant bit first by a plain bit writer: every width
/// 1–64 into 64-bit integers (by groups where bytes follow the values, whatever they hold), the widths that fit into
/// narrower ones (the byte-swapping paths included), from every start offset, up to the very end of the input; zigzag
/// decoding in the same pass; too short an input is refused.
/// </summary>
public class BitUnpackingMsbTests
{
    private static byte[] Pack(ulong[] values, int width)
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
    public void Every_width_into_longs_from_every_offset()
    {
        var random = new Random(11);
        for (int width = 1; width <= 64; width++)
        {
            ulong[] values = Values(random, 70, width);
            byte[] packed = Pack(values, width);
            foreach (int first in (int[])[0, 1, 3, 7, 8, 9, 33])
            {
                long[] read = new long[values.Length - first];
                BitUnpackingMsb.Unpack<long>(packed, first, width, read);
                Assert.Equal(values[first..].Select(v => (long)v), read);
                // The value-by-value path agrees with the bulk ones.
                long[] general = new long[read.Length];
                BitUnpackingMsb.UnpackGeneral<long>(packed, first, width, general);
                Assert.Equal(read, general);
            }
        }
    }

    /// <summary>The packed values followed by <paramref name="slack"/> random bytes (a stream going on past them).</summary>
    private static byte[] WithSlack(byte[] packed, int slack, Random random)
    {
        byte[] more = new byte[packed.Length + slack];
        random.NextBytes(more);
        packed.CopyTo(more, 0);
        return more;
    }

    [Fact]
    public void Groups_run_to_the_end_where_bytes_follow_the_values_whatever_those_bytes()
    {
        var random = new Random(13);
        for (int width = 1; width <= 64; width++)
        {
            foreach (int count in (int[])[0, 1, 7, 8, 9, 15, 16, 17, 20, 512])
            {
                ulong[] values = Values(random, count, width);
                byte[] packed = WithSlack(Pack(values, width), 8, random);
                foreach (int first in (int[])[0, 8])
                {
                    if (first > count) continue;
                    long[] read = new long[count - first];
                    BitUnpackingMsb.Unpack<long>(packed, first, width, read);
                    Assert.Equal(values[first..].Select(v => (long)v), read);
                    ulong[] unsigned = new ulong[count - first];
                    BitUnpackingMsb.Unpack<ulong>(packed, first, width, unsigned);
                    Assert.Equal(values[first..], unsigned);
                }
            }
        }
    }

    [Fact]
    public void Zigzag_unpacking_is_unpacking_then_zigzag_decoding()
    {
        var random = new Random(14);
        for (int width = 1; width <= 64; width++)
        {
            foreach (int count in (int[])[0, 5, 8, 23, 512])
            {
                ulong[] values = Values(random, count, width);
                foreach (byte[] packed in (byte[][])[Pack(values, width), WithSlack(Pack(values, width), 8, random)])
                {
                    foreach (int first in (int[])[0, 3, 8])
                    {
                        if (first > count) continue;
                        long[] read = new long[count - first];
                        BitUnpackingMsb.UnpackZigZag(packed, first, width, read);
                        Assert.Equal(values[first..].Select(Varint.ZigZag), read);
                    }
                }
            }
        }
        Assert.Throws<ArgumentException>(() => BitUnpackingMsb.UnpackZigZag(Pack([1, 2, 3], 5), 0, 5, new long[4]));
    }

    [Fact]
    public void Narrow_types_take_the_widths_that_fit()
    {
        var random = new Random(12);
        Check<byte>(8);
        Check<short>(16);
        Check<short>(11);
        Check<ushort>(16);
        Check<int>(32);
        Check<int>(24);
        Check<uint>(32);
        Check<int>(8);
        Check<ulong>(64);

        void Check<T>(int width) where T : unmanaged, System.Numerics.IBinaryInteger<T>
        {
            ulong[] values = Values(random, 100, width);
            byte[] packed = Pack(values, width);
            T[] read = new T[97];
            BitUnpackingMsb.Unpack<T>(packed, 3, width, read);
            Assert.Equal(values[3..].Select(T.CreateTruncating), read);
        }
    }

    [Fact]
    public void Refuses_too_short_an_input_and_too_wide_a_width()
    {
        byte[] packed = Pack([1, 2, 3], 5);
        Assert.Throws<ArgumentException>(() => BitUnpackingMsb.Unpack<long>(packed, 0, 5, new long[4]));
        Assert.Throws<ArgumentOutOfRangeException>(() => BitUnpackingMsb.Unpack<int>(packed, 0, 33, new int[1]));
        long[] zeros = [9, 9];
        BitUnpackingMsb.Unpack<long>([], 0, 0, zeros);
        Assert.Equal([0L, 0L], zeros);
    }
}
