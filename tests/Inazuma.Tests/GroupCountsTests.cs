using Kaminari.Inazuma.Execution;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Xunit;

namespace Inazuma.Tests;

/// <summary>Counts of groups in 32 bits that become 64 wide: here once 10 were counted.</summary>
public sealed class GroupCountsTests
{
    private static unsafe GroupCounts Of(long most, params ReadOnlySpan<int> groups)
    {
        GroupCounts counts = new(most: most);
        counts.Grow(0, 3);
        fixed (int* rows = groups) counts.Add(rows, groups.Length);
        return counts;
    }

    private static long[] Read(GroupCounts counts, int groups)
    {
        using BlockScratch scratch = new();
        return [.. counts.Read(0, groups, scratch)];
    }

    [Fact]
    public void CountsStayWhenTheyAreMadeWider()
    {
        using GroupCounts counts = Of(10, 0, 1, 1, 2);
        Assert.Equal([1, 2, 1], Read(counts, 3));
        counts.Add(2, 5_000_000_000);
        counts.Grow(3, 4);
        counts.Add(3, 7);
        Assert.Equal([1, 2, 5_000_000_001, 7], Read(counts, 4));
        Assert.Equal(5_000_000_011, counts.Total);
        counts.Reorder([3, 0]);
        Assert.Equal([7, 1], Read(counts, 2));
    }

    /// <summary>Narrow into narrow, past the most; wide into narrow; and narrow into wide.</summary>
    [Theory]
    [InlineData(6, 6)]
    [InlineData(100, 2)]
    [InlineData(2, 100)]
    public void CountsOfTwoWidthsAreMerged(long most, long othersMost)
    {
        using GroupCounts counts = Of(most, 0, 1, 1, 2), others = Of(othersMost, 2, 2, 0);
        counts.Merge(others, [1, 0, 2], 0);
        Assert.Equal([1, 3, 3], Read(counts, 3));
        Assert.Equal(7, counts.Total);
    }

    [Theory]
    [InlineData(100)]
    [InlineData(6)]
    public void PartsAreLaidBehindOneAnother(long most)
    {
        using GroupCounts first = Of(most, 0, 1, 1, 2), second = Of(2, 2, 2, 0), all = new(most: most);
        all.Reserve(9, [first, second]);
        all.Put(first, 3, 0);
        all.Put(null, 3, 3);
        all.Put(second, 3, 6);
        Assert.Equal([1, 2, 1, 0, 0, 0, 1, 0, 2], Read(all, 9));
    }
}
