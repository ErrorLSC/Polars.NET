using Kaminari.Sazanami.Network;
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
        Assert.Equal([(0L, limit)], Reads(CoalescedReads.RemoteGap, (0, limit - 10), (limit - 10, 10)));
        Assert.Equal([(0L, limit - 10), (limit - 10, 11L)], Reads(CoalescedReads.RemoteGap, (0, limit - 10), (limit - 10, 11)));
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
        Assert.Empty(Reads(CoalescedReads.RemoteGap, (7, 0)));
        using var reads = new CoalescedReads([(0, 4), (500, 0)], 0);
        Assert.Equal(0, reads.Span(1).Length);
        Assert.Equal(0, reads.Memory(1).Length);
        Assert.Equal(4, reads.Span(0).Length);
    }

    [Fact]
    public void The_gap_follows_the_source()
    {
        string path = Path.GetTempFileName();
        try
        {
            File.WriteAllBytes(path, new byte[64]);
            using var file = new RandomAccessSource(new FileStream(path, FileMode.Open, FileAccess.Read), leaveOpen: false, copy: null);
            Assert.Equal(CoalescedReads.LocalGap, CoalescedReads.GapFor(file));
            Assert.Equal(CoalescedReads.LocalGap, CoalescedReads.GapFor(new RandomAccessSlice(file, 10)));
            Assert.Equal(CoalescedReads.LocalGap, CoalescedReads.GapFor(new MemoryRandomAccess(new byte[64])));
            Assert.Equal(CoalescedReads.LocalGap, CoalescedReads.GapFor(new RandomAccessSource(new MemoryStream(new byte[64]), leaveOpen: false, copy: null)));
            // A stream neither a file nor memory is read under a gate; a source of no kind this library knows (a store's object).
            using var other = new RandomAccessSource(new BufferedStream(new MemoryStream(new byte[64])), leaveOpen: false, copy: null);
            Assert.Equal(CoalescedReads.RemoteGap, CoalescedReads.GapFor(other));
            Assert.Equal(CoalescedReads.RemoteGap, CoalescedReads.GapFor(new RandomAccessSlice(other, 10)));
            Assert.Equal(CoalescedReads.RemoteGap, CoalescedReads.GapFor(new Orc.OrcRowGroupTests.Counting(new byte[64])));
        }
        finally
        {
            File.Delete(path);
        }
    }

    private static readonly byte[] Bytes = [.. Enumerable.Range(0, 300).Select(static i => (byte)(i * 7))];

    private static Exception Ended(long offset, int read, int length) => new InvalidDataException($"{read} of {length} at {offset}");

    /// <summary>Reads <paramref name="ranges"/> of <see cref="Bytes"/> into memory of their own, checking each's bytes.</summary>
    private static async Task ReadAndCheck(IRandomAccess source, (long Start, int Length)[] ranges, RequestGate? gate, bool useAsync, int parallel, int partBytes)
    {
        (long Start, Memory<byte> Into)[] reads = [.. ranges.Select(static r => (r.Start, (Memory<byte>)new byte[r.Length]))];
        await CoalescedReads.ReadRangesAsync(source, reads, Ended, gate, 0, useAsync, default, parallel, partBytes);
        foreach (var (start, into) in reads) Assert.Equal(Bytes.AsSpan((int)start, into.Length).ToArray(), into.ToArray());
    }

    [Fact]
    public async Task Reads_from_a_remote_source_are_cut_into_parts_read_side_by_side()
    {
        var source = new Remote(Bytes) { Delay = 20 };
        await ReadAndCheck(source, [(0, 25), (100, 7), (200, 0), (250, 16)], null, useAsync: true, parallel: 4, partBytes: 8);
        // 25 bytes in 4 parts of 6 or 7 (none longer than 8), 7 whole, 16 in two; nothing for an empty read.
        Assert.Equal([(0L, 6), (6L, 6), (12L, 6), (18L, 7), (100L, 7), (250L, 8), (258L, 8)], [.. source.Requests.Order()]);
        Assert.InRange(source.Peak, 2, 4);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Reads_from_a_local_source_or_one_at_a_time_are_whole(bool useAsync)
    {
        var local = new LocalCounting(Bytes);
        await ReadAndCheck(local, [(0, 25), (100, 7)], null, useAsync, parallel: 4, partBytes: 8);
        Assert.Equal(2, local.Calls);
        var remote = new Remote(Bytes);
        await ReadAndCheck(remote, [(0, 25), (100, 7)], null, useAsync, parallel: 1, partBytes: 8);
        Assert.Equal([(0L, 25), (100L, 7)], remote.Requests);
        Assert.Equal(1, remote.Peak);
    }

    [Fact]
    public async Task Blocking_reads_from_a_remote_source_are_whole_on_this_thread()
    {
        // Such a read may wait for the thread pool itself (HttpClient.Send makes its connections there): never run by it.
        var remote = new Remote(Bytes) { Delay = 5 };
        await ReadAndCheck(remote, [(0, 25), (100, 7)], null, useAsync: false, parallel: 4, partBytes: 8);
        Assert.Equal([(0L, 25), (100L, 7)], remote.Requests);
        Assert.Equal(1, remote.Peak);
    }

    [Fact]
    public async Task Each_part_holds_a_place_of_the_gate_while_it_runs()
    {
        var gate = new RequestGate(2);
        var source = new Remote(Bytes) { Delay = 20 };
        await ReadAndCheck(source, [(0, 80)], gate, useAsync: true, parallel: 8, partBytes: 8);
        Assert.Equal(10, source.Requests.Count);
        Assert.Equal(2, gate.PeakInside);
        Assert.InRange(source.Peak, 1, 2);
        Assert.Equal(0, gate.Inside);
    }

    [Fact]
    public async Task A_part_that_comes_short_fails_the_read_once_no_part_runs()
    {
        var source = new Remote(Bytes) { Delay = 20, ShortAt = 16 };
        var e = await Assert.ThrowsAsync<InvalidDataException>(() => ReadAndCheck(source, [(0, 64)], null, useAsync: true, parallel: 4, partBytes: 8));
        Assert.Equal("7 of 8 at 16", e.Message);
        Assert.Equal(0, source.Inside);
        var whole = new Remote(Bytes) { ShortAt = 0 };
        e = await Assert.ThrowsAsync<InvalidDataException>(() => ReadAndCheck(whole, [(0, 64)], null, useAsync: false, parallel: 4, partBytes: 8));
        Assert.Equal("63 of 64 at 0", e.Message);
    }

    /// <summary>A source of no kind this library knows (a store's object): records its requests and how many run at once.</summary>
    internal sealed class Remote(byte[] bytes) : IRandomAccess
    {
        private readonly System.Threading.Lock _lock = new();
        private int _inside, _peak;

        public int Delay { get; init; }

        /// <summary>A request at this offset gets one byte less.</summary>
        public long ShortAt { get; init; } = -1;

        public List<(long Offset, int Length)> Requests { get; } = [];

        public int Peak => Volatile.Read(ref _peak);

        public int Inside => Volatile.Read(ref _inside);

        public long Length => bytes.Length;

        public int ReadAt(long offset, Span<byte> destination)
        {
            Enter(offset, destination.Length);
            try
            {
                if (Delay > 0) Thread.Sleep(Delay);
                return Copy(offset, destination);
            }
            finally
            {
                Interlocked.Decrement(ref _inside);
            }
        }

        public async ValueTask<int> ReadAtAsync(long offset, Memory<byte> destination, CancellationToken cancellationToken)
        {
            Enter(offset, destination.Length);
            try
            {
                if (Delay > 0) await Task.Delay(Delay, cancellationToken);
                return Copy(offset, destination.Span);
            }
            finally
            {
                Interlocked.Decrement(ref _inside);
            }
        }

        private void Enter(long offset, int length)
        {
            int inside = Interlocked.Increment(ref _inside);
            lock (_lock)
            {
                Requests.Add((offset, length));
                _peak = Math.Max(_peak, inside);
            }
        }

        private int Copy(long offset, Span<byte> destination)
        {
            int n = (int)Math.Min(destination.Length, bytes.Length - offset) - (offset == ShortAt ? 1 : 0);
            bytes.AsSpan((int)offset, n).CopyTo(destination);
            return n;
        }
    }

    /// <summary>A file in memory read as a local file is (small reads cheap), counting its reads.</summary>
    internal sealed class LocalCounting(byte[] bytes) : IRandomAccess, ILocalSource
    {
        public long Calls;

        public long Length => bytes.Length;

        public int ReadAt(long offset, Span<byte> destination)
        {
            int n = (int)Math.Min(destination.Length, bytes.Length - offset);
            bytes.AsSpan((int)offset, n).CopyTo(destination);
            Interlocked.Increment(ref Calls);
            return n;
        }

        public ValueTask<int> ReadAtAsync(long offset, Memory<byte> destination, CancellationToken cancellationToken) =>
            ValueTask.FromResult(ReadAt(offset, destination.Span));

        public bool TryGetMemory(out ReadOnlyMemory<byte> memory)
        {
            memory = default;
            return false;
        }

        public bool SmallReadsAreCheap => true;

        public Kaminari.Sazanami.Buffers.MappedFile? Map(out long start)
        {
            start = 0;
            return null;
        }
    }
}
