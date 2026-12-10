using Kaminari.Sazanami.Filters;

namespace Sazanami.Tests;

public class SplitBlockBloomFilterTests
{
    [Fact]
    public void InsertedHashes_AreAlwaysFound_OthersRarely()
    {
        var random = new Random(11);
        int blocks = SplitBlockBloomFilter.BlocksFor(2000, 0.01);
        using var filter = SplitBlockBloomFilter.Empty(blocks);
        ulong[] inserted = [.. Enumerable.Range(0, 2000).Select(_ => (ulong)random.NextInt64() ^ ((ulong)random.Next() << 63))];
        foreach (ulong h in inserted) filter.Insert(h);
        Assert.All(inserted, h => Assert.True(filter.MightContain(h)));
        int falsePositives = Enumerable.Range(0, 100_000).Count(_ => filter.MightContain((ulong)random.NextInt64()));
        Assert.InRange(falsePositives, 1, 2500); // about 1 % asked for
        Assert.Equal(blocks * SplitBlockBloomFilter.BlockBytes, filter.Bitset.Length);
        Assert.Throws<ArgumentException>(() => new SplitBlockBloomFilter(new byte[33]));
        using var empty = SplitBlockBloomFilter.Empty(3);
        Assert.False(empty.MightContain(12345));
        Assert.True(empty.Bitset.IndexOfAnyExcept((byte)0) < 0, "an empty filter's bits are not all clear");
    }

    [Fact]
    public void AFilterOverGivenBytes_TestsWhatTheyHold_AndCopiesThem()
    {
        using var built = SplitBlockBloomFilter.Empty(4);
        ulong[] hashes = [1, 0xDEAD_BEEF_0000_0001, 0x1234_5678_9ABC_DEF0];
        foreach (ulong h in hashes) built.Insert(h);
        byte[] bytes = built.Bitset.ToArray();
        using var read = new SplitBlockBloomFilter(bytes);
        bytes.AsSpan().Clear();
        Assert.All(hashes, h => Assert.True(read.MightContain(h)));
        Assert.True(read.Bitset.SequenceEqual(built.Bitset));
    }
}
