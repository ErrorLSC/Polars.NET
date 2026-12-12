using Kaminari.Sazanami.Kernels;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="AdjacentBytes"/> against plain loops: strings of 0 to 80 bytes sharing random prefixes (every window size
/// and the vector tail), high bytes (unsigned order), prefixes of each other; neighbours' prefixes with and without
/// a previous value; their order (both directions, ties) with and without data after the last value; bad offsets.
/// </summary>
public class AdjacentBytesTests
{
    private static int Model(ReadOnlySpan<byte> x, ReadOnlySpan<byte> y) => x.CommonPrefixLength(y);

    /// <summary>A value: a shared stem cut at random, then random bytes (often none), high bytes among them.</summary>
    private static byte[] Value(Random random, byte[] stem)
    {
        int keep = random.Next(stem.Length + 1);
        byte[] tail = new byte[random.Next(4) == 0 ? 0 : random.Next(1, 20)];
        random.NextBytes(tail);
        if (random.Next(3) == 0 && tail.Length > 0) tail[0] = (byte)(random.Next(2) == 0 ? 0xFF : 0);
        return [.. stem.AsSpan(0, keep), .. tail];
    }

    private static byte[] Stem(Random random)
    {
        byte[] stem = new byte[random.Next(0, 81)];
        random.NextBytes(stem);
        return stem;
    }

    [Fact]
    public void CommonPrefixAndCompareFollowPlainLoops()
    {
        var random = new Random(1);
        for (int round = 0; round < 200_000; round++)
        {
            byte[] stem = Stem(random), x = Value(random, stem), y = random.Next(10) == 0 ? [.. x] : Value(random, stem);
            Assert.Equal(Model(x, y), AdjacentBytes.CommonPrefix(x, y));
            Assert.Equal(Math.Sign(x.AsSpan().SequenceCompareTo(y)), Math.Sign(AdjacentBytes.Compare(x, y)));
        }
    }

    [Fact]
    public void ComparesNeverReadPastTheStrings()
    {
        // Each string at the very end of its own array: a read past it would throw or see other bytes.
        var random = new Random(2);
        for (int length = 0; length <= 40; length++)
        {
            for (int round = 0; round < 200; round++)
            {
                byte[] x = new byte[length];
                random.NextBytes(x);
                byte[] y = [.. x];
                if (length > 0 && random.Next(2) == 0) y[random.Next(length)] ^= 0x80;
                Assert.Equal(Model(x, y), AdjacentBytes.CommonPrefix(x.AsSpan(), y.AsSpan()));
            }
        }
    }

    /// <summary>Values back to back and their offsets; with <paramref name="slack"/>, bytes after the last.</summary>
    private static (byte[] Data, int[] Offsets) Pack(byte[][] values, int slack)
    {
        int[] offsets = new int[values.Length + 1];
        for (int i = 0; i < values.Length; i++) offsets[i + 1] = offsets[i] + values[i].Length;
        byte[] data = [.. values.SelectMany(v => v), .. new byte[slack]];
        return (data, offsets);
    }

    [Fact]
    public void PrefixesAreEachValuesWithTheOneBefore()
    {
        var random = new Random(3);
        for (int round = 0; round < 2000; round++)
        {
            byte[] stem = Stem(random);
            byte[][] values = [.. Enumerable.Range(0, random.Next(1, 300)).Select(_ => Value(random, stem))];
            byte[] previous = random.Next(2) == 0 ? [] : Value(random, stem);
            var (data, offsets) = Pack(values, random.Next(2) * 20);
            int[] prefixes = new int[values.Length];
            AdjacentBytes.Prefixes(data, offsets, prefixes, previous);
            for (int i = 0; i < values.Length; i++) Assert.Equal(Model(i == 0 ? previous : values[i - 1], values[i]), prefixes[i]);
        }
    }

    [Theory]
    [InlineData(false, 0)]
    [InlineData(false, 20)]
    [InlineData(true, 0)]
    [InlineData(true, 20)]
    public void OrderMarksValuesOutOfOrderAndTies(bool descending, int slack)
    {
        // Short values (the one-vector loop, when the data has 16 bytes after the last but one) and long ones.
        var random = new Random(slack + (descending ? 7 : 0));
        for (int round = 0; round < 2000; round++)
        {
            byte[] full = Stem(random);
            byte[] stem = full[..Math.Min(full.Length, random.Next(2) == 0 ? 0 : random.Next(0, 12))];
            int n = random.Next(2, 400);
            byte[][] values = [.. Enumerable.Range(0, n).Select(_ => random.Next(3) == 0 && n > 0 ? stem : Value(random, stem))];
            if (random.Next(2) == 0)
            {
                Comparison<byte[]> order = (a, b) => a.AsSpan().SequenceCompareTo(b);
                System.Array.Sort(values, descending ? (a, b) => order(b, a) : order);
            }
            var (data, offsets) = Pack(values, slack);
            ulong[] bad = new ulong[(n + 62) / 64 + 1], tie = new ulong[(n + 62) / 64 + 1];
            AdjacentBytes.Order(data, offsets, descending, bad, tie, ties: true);
            for (int i = 1; i < n; i++)
            {
                int sign = Math.Sign(values[i - 1].AsSpan().SequenceCompareTo(values[i])) * (descending ? -1 : 1);
                Assert.Equal(sign > 0, (bad[(i - 1) >> 6] >> ((i - 1) & 63) & 1) != 0);
                Assert.Equal(sign == 0, (tie[(i - 1) >> 6] >> ((i - 1) & 63) & 1) != 0);
            }
            // Without ties wanted, the tie bitmap stays as it was.
            ulong[] untouched = new ulong[tie.Length];
            AdjacentBytes.Order(data, offsets, descending, new ulong[bad.Length], untouched, ties: false);
            Assert.All(untouched, w => Assert.Equal(0UL, w));
        }
    }

    [Fact]
    public void OffsetsOutOfTheDataAreRefused()
    {
        byte[] data = "abcdef"u8.ToArray();
        Assert.Throws<ArgumentException>(() => AdjacentBytes.Order(data, [0, 3, 2, 6], false, new ulong[1], new ulong[1], true));
        Assert.Throws<ArgumentException>(() => AdjacentBytes.Order(data, [0, 3, 7], false, new ulong[1], new ulong[1], true));
        Assert.Throws<ArgumentException>(() => AdjacentBytes.Prefixes(data, [-1, 3, 6], new int[2]));
        Assert.False(AdjacentBytes.ValidOffsets(data, [0, 4, 3]));
        // A fall among enough offsets to be looked at a vector at a time.
        int[] many = [0, 0, 1, 1, 2, 3, 4, 4, 5, 6, 6, 6, 6, 6, 6, 6, 6];
        Assert.True(AdjacentBytes.ValidOffsets(data, many));
        many[5] = 1;
        Assert.False(AdjacentBytes.ValidOffsets(data, many));
        Assert.True(AdjacentBytes.ValidOffsets(data, [0, 3, 6]));
    }
}
