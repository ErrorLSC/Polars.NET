using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Hashing;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="HiveBloomFilter"/> and <see cref="Murmur3.Hash64"/> against ORC Java 2.2.1 (its <c>Murmur3.hash64</c>,
/// <c>BloomFilter.getLongHash</c>, <c>BloomFilterUtf8</c> sizes and bits; the values come from a Java run, the tool
/// Vectors.java of the ORC writer's bloom filter work).
/// </summary>
public class HiveBloomFilterTests
{
    // bytes[i] = (i * 37 + 200) & 0xff: every length from 0 to 24 (3 blocks, every tail length, bytes of 0x80 and more)
    private static readonly byte[] Data = [.. Enumerable.Range(0, 24).Select(static i => (byte)((i * 37 + 200) & 0xff))];

    private static readonly long[] Hash64OfLength =
    [
        8404154273843829576, 6533136074869544368, -6405535410217474004, -8275458796499747902, 9201942306698280035,
        -7877365328081118220, -7522449382090299555, -7340304536565842653, 1752612453973639258, 7190144023480316827,
        -7874532792415857292, 5414297722143578285, 8815226116718936613, 938437125742813640, 5473336847026659410,
        -5110835937325405565, -2436891511464236991, -5811581959496832845, -1289977422944432492, -3429227984834905027,
        -1226214383282812738, 3205548056788081068, -7008614090506128444, 7664315115503265795, -7191304461078049156,
    ];

    [Fact]
    public void Hash64IsHivesForEveryLength()
    {
        for (int n = 0; n <= 24; n++) Assert.Equal(Hash64OfLength[n], Murmur3.Hash64(Data.AsSpan(0, n)));
        Assert.Equal(163373622333318395, Murmur3.Hash64(Data.AsSpan(3, 10)));
        Assert.Equal(-3450324897950453817, Murmur3.Hash64(Data.AsSpan(0, 10), seed: -1)); // a negative seed, sign-extended as Java's int
        Assert.Equal(-7353034519945068578, Murmur3.Hash64(Data.AsSpan(0, 13), seed: 0));
    }

    [Theory]
    [InlineData(0L, 0L)]
    [InlineData(1L, 6614235796240398542L)]
    [InlineData(-1L, 6614246905173314819L)]
    [InlineData(42L, 1098236396662648698L)]
    [InlineData(long.MinValue, 4316648529147585864L)]
    [InlineData(long.MaxValue, -9102528624353286089L)]
    [InlineData(1_600_000_000_123L, 2793174277075712482L)]
    [InlineData(-86_400_000L, 2852980090058529449L)]
    public void LongHashIsJavas(long value, long hash) => Assert.Equal(hash, HiveBloomFilter.LongHash(value));

    [Theory]
    [InlineData(1, 0.05, 64, 44)]
    [InlineData(100, 0.5, 192, 1)]
    [InlineData(100, 0.2, 384, 3)]
    [InlineData(100, 0.05, 640, 4)]
    [InlineData(100, 0.01, 960, 7)]
    [InlineData(100, 0.001, 1472, 10)]
    [InlineData(1000, 0.5, 1472, 1)]
    [InlineData(1000, 0.05, 6272, 4)]
    [InlineData(1000, 0.01, 9600, 7)]
    [InlineData(10000, 0.5, 14464, 1)]
    [InlineData(10000, 0.2, 33536, 2)]
    [InlineData(10000, 0.05, 62400, 4)]
    [InlineData(10000, 0.01, 95872, 7)]
    [InlineData(10000, 0.001, 143808, 10)]
    [InlineData(12345, 0.05, 76992, 4)]
    [InlineData(12345, 0.001, 177536, 10)]
    [InlineData(45, 0.5, 128, 2)]       // bits a whole 64 before the rounding: 64 more all the same
    [InlineData(49, 0.001, 768, 11)]
    [InlineData(72, 0.05, 512, 5)]
    [InlineData(113, 0.05, 768, 5)]
    public void SizesAreJavas(long entries, double fpp, int bits, int functions)
    {
        Assert.Equal((bits, functions), HiveBloomFilter.Size(entries, fpp));
        Assert.Equal(HiveBloomFilter.Size(1, fpp), HiveBloomFilter.Size(0, fpp)); // at least one entry
    }

    [Fact]
    public void FastModuloIsTheRemainder()
    {
        var random = new Random(3);
        uint[] divisors = [64, 128, 640, 6272, 62400, 95872, 177536, 1u << 30, int.MaxValue - 63, .. Enumerable.Range(0, 200).Select(_ => (uint)random.Next(1, int.MaxValue))];
        foreach (uint d in divisors)
        {
            ulong modulus = ulong.MaxValue / d + 1;
            uint[] values = [0, 1, d - 1, d, d + 1, int.MaxValue, uint.MaxValue, .. Enumerable.Range(0, 2000).Select(_ => (uint)random.NextInt64(0, 1L << 32))];
            foreach (uint v in values) Assert.Equal((int)(v % d), HiveBloomFilter.Mod(v, d, modulus));
        }
    }

    [Theory]
    [InlineData(0.0)]
    [InlineData(1.0)]
    [InlineData(-0.5)]
    [InlineData(double.NaN)]
    public void FppOutsideZeroToOneIsRefused(double fpp) => Assert.Throws<ArgumentOutOfRangeException>(() => HiveBloomFilter.Size(100, fpp));

    [Fact]
    public void BitsAreJavasAfterLongsStringsDoublesAndBytes()
    {
        using var filter = new HiveBloomFilter(100, 0.05);
        for (long v = 0; v < 10; v++) filter.AddLong(v);
        foreach (string s in (string[])["a", "bc", "", "é中😀", "0123456789abcdef!"]) filter.AddBytes(System.Text.Encoding.UTF8.GetBytes(s));
        // a second NaN payload hashes as Java's one NaN
        foreach (double d in (double[])[1.5, double.NaN, -0.0, 0.0, BitConverter.Int64BitsToDouble(0x7ff0000000000123)]) filter.AddDouble(d);
        filter.AddBytes(Data.AsSpan(2, 9));
        Assert.Equal((640, 4), (filter.BitCount, filter.HashFunctions));
        long[] java = [1434312951992321, 79165378286080, 7512039934056735232, 576460752303424073, 38465319082131456,
                       36028797304176896, 1170935937551631872, 288234912241156096, -9223371964844335104, 19421773393038361];
        Assert.Equal(java, filter.Words.ToArray().Select(static w => (long)w));

        byte[] bytes = new byte[filter.ByteCount];
        filter.CopyTo(bytes);
        Assert.Equal(java[1], BitConverter.ToInt64(bytes, 8));
        using HiveBloomFilter read = HiveBloomFilter.FromBytes(bytes, 4);
        Assert.Equal(filter.Words.ToArray(), read.Words.ToArray());
        Assert.True(read.TestLong(9) && read.TestBytes("bc"u8) && read.TestDouble(-0.0));
        Assert.Throws<ArgumentException>(() => HiveBloomFilter.FromBytes(bytes.AsSpan(0, 12), 4));
        Assert.Throws<ArgumentException>(() => HiveBloomFilter.FromBytes(bytes, 0));
    }

    [Fact]
    public void RecordedValuesTestTrueAndClearEmptiesIt()
    {
        using var filter = new HiveBloomFilter(1000, 0.05);
        for (long v = 0; v < 1000; v++)
        {
            filter.AddLong(v * 7919);
            filter.AddDouble(v / 3.0);
            filter.AddBytes(BitConverter.GetBytes(v));
        }
        for (long v = 0; v < 1000; v++)
        {
            Assert.True(filter.TestLong(v * 7919));
            Assert.True(filter.TestDouble(v / 3.0));
            Assert.True(filter.TestBytes(BitConverter.GetBytes(v)));
        }
        filter.AddDouble(double.NaN);
        Assert.True(filter.TestDouble(BitConverter.Int64BitsToDouble(0x7ff8000000000042)));
        // 3000 entries in a filter for 1000: many absent values still test false
        Assert.Contains(Enumerable.Range(1, 1000), v => !filter.TestLong(-v));
        filter.Clear();
        Assert.All(filter.Words.ToArray(), static w => Assert.Equal(0UL, w));
        Assert.False(filter.TestLong(0));
    }
}
