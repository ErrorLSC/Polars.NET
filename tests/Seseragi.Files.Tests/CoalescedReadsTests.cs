using Kaminari.Seseragi.Files.IO;

namespace Seseragi.Files.Tests;

/// <summary>
/// <see cref="CoalescedReads"/>: ranges at most the gap apart share a read (touching ones at a gap of 0), a read grows
/// no larger than the limit (a single larger range read alone), ranges given in any order and overlapping, each found
/// in its read; an empty range needs no read.
/// </summary>
public class CoalescedReadsTests
{
    private static (long Start, long Length)[] Reads(long gap, params (long Start, long Length)[] ranges)
    {
        using var reads = new CoalescedReads(ranges, gap);
        return [.. reads.Reads.Select(static r => (r.Start, r.Length))];
    }

    [Fact]
    public void Ranges_at_most_the_gap_apart_share_a_read()
    {
        Assert.Equal([(0L, 15L)], Reads(0, (0, 10), (10, 5)));
        Assert.Equal([(0L, 10L), (11L, 5L)], Reads(0, (0, 10), (11, 5)));
        Assert.Equal([(0L, 16L)], Reads(1, (0, 10), (11, 5)));
        Assert.Equal([(0L, 10L), (12L, 5L)], Reads(1, (0, 10), (12, 5)));
        // In any order, overlapping, one inside another.
        Assert.Equal([(0L, 30L), (100L, 1L)], Reads(0, (100, 1), (20, 10), (0, 25), (5, 3)));
    }

    [Fact]
    public void A_read_grows_no_larger_than_the_limit()
    {
        long limit = CoalescedReads.Limit;
        Assert.Equal([(0L, limit)], Reads(CoalescedReads.Gap, (0, limit - 10), (limit - 10, 10)));
        Assert.Equal([(0L, limit - 10), (limit - 10, 11L)], Reads(CoalescedReads.Gap, (0, limit - 10), (limit - 10, 11)));
    }

    [Fact]
    public void Each_range_is_found_in_its_read()
    {
        (long Start, long Length)[] ranges = [(40, 4), (0, 8), (6, 4), (1000, 3)];
        using var reads = new CoalescedReads(ranges, 16);
        foreach (var (start, length, buffer) in reads.Reads)
        {
            Span<byte> bytes = buffer.Span[..(int)length];
            for (int i = 0; i < bytes.Length; i++) bytes[i] = (byte)(start + i);
        }
        for (int r = 0; r < ranges.Length; r++)
        {
            var (start, length) = ranges[r];
            Assert.Equal([.. Enumerable.Range(0, (int)length).Select(i => (byte)(start + i))], reads.Span(r).ToArray());
            Assert.Equal(reads.Span(r).ToArray(), reads.Memory(r).ToArray());
        }
    }

    [Fact]
    public void An_empty_range_needs_no_read()
    {
        Assert.Equal([(0L, 10L), (100L, 5L)], Reads(0, (50, 0), (0, 10), (100, 5), (10, 0)));
        Assert.Empty(Reads(CoalescedReads.Gap, (7, 0)));
        using var reads = new CoalescedReads([(0, 4), (500, 0)], 0);
        Assert.Equal(0, reads.Span(1).Length);
        Assert.Equal(0, reads.Memory(1).Length);
        Assert.Equal(4, reads.Span(0).Length);
    }
}
