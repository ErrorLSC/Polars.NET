using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Network;

namespace Kaminari.Seseragi.Files.IO;

/// <summary>
/// Byte ranges of a source fetched in few reads: ranges whose gap is at most a given one (<see cref="GapFor"/> the
/// source) share a read (which grows no larger than <see cref="Limit"/>; a single larger range is read alone), each
/// read into a native buffer. <see cref="ReadAsync"/> makes the reads as the source suits, then each range's bytes are
/// found in its read.
/// </summary>
internal sealed class CoalescedReads : IDisposable
{
    /// <summary>
    /// The gap for a local file or memory: a read costs little more than its bytes, so a gap is worth bridging only
    /// when it is small (in our measurements up to 128 KiB the bytes read stay within about 1 % of reading each range
    /// alone, while the reads drop by a fifth or more).
    /// </summary>
    public const long LocalGap = 128 << 10;

    /// <summary>The gap for other sources (objects in a store: each read is a request, whose latency a megabyte of bytes costs about).</summary>
    public const long RemoteGap = 1 << 20;

    /// <summary>A read of several ranges grows no larger than this.</summary>
    public const long Limit = 64L << 20;

    /// <summary>
    /// From a source that is not local, a read longer than this is cut into parts of about this size (at most), read
    /// side by side when read asynchronously: one stream of a store's object is slow, and its latency is paid once for
    /// the parts.
    /// </summary>
    public const int PartBytes = 8 << 20;

    /// <summary>The most parts of one fetch from a source that is not local read at once, asynchronously (a dataset's request gate bounds all of its reads).</summary>
    public const int Parallel = 8;

    private readonly List<(long Start, long Length, NativeByteBuffer Buffer)> _reads = [];
    private readonly (int Read, long Offset, int Length)[] _ranges;
    private readonly NativeBufferPool? _pool;

    /// <summary>The gap that suits <paramref name="source"/>: <see cref="LocalGap"/> where small reads are cheap, else <see cref="RemoteGap"/>.</summary>
    public static long GapFor(IRandomAccess source) => source is ILocalSource { SmallReadsAreCheap: true } ? LocalGap : RemoteGap;

    /// <summary>
    /// Plans the reads of <paramref name="ranges"/> (in any order; each shorter than 2 GB), coalescing those at most
    /// <paramref name="gap"/> apart (an empty range needs no read); buffers come from <paramref name="pool"/> when given.
    /// </summary>
    public CoalescedReads(ReadOnlySpan<(long Start, long Length)> ranges, long gap, NativeBufferPool? pool = null)
    {
        _pool = pool;
        _ranges = new (int, long, int)[ranges.Length];
        int count = 0;
        for (int i = 0; i < ranges.Length; i++)
        {
            if ((ulong)ranges[i].Length > int.MaxValue) throw new ArgumentOutOfRangeException(nameof(ranges), $"A range of {ranges[i].Length} bytes cannot be read at once.");
            if (ranges[i].Length == 0) _ranges[i] = (-1, 0, 0);
            else count++;
        }
        long[] starts = new long[count];
        int[] order = new int[count];
        for (int i = 0, n = 0; i < ranges.Length; i++)
        {
            if (ranges[i].Length == 0) continue;
            starts[n] = ranges[i].Start;
            order[n++] = i;
        }
        Array.Sort(starts, order);
        long readStart = 0, readEnd = -1;
        int first = 0;
        for (int k = 0; k < order.Length; k++)
        {
            var (start, length) = ranges[order[k]];
            if (k > first && start - readEnd <= gap && Math.Max(readEnd, start + length) - readStart <= Limit) readEnd = Math.Max(readEnd, start + length);
            else
            {
                Close(ranges, order, first, k);
                (first, readStart, readEnd) = (k, start, start + length);
            }
        }
        Close(ranges, order, first, order.Length);

        void Close(ReadOnlySpan<(long Start, long Length)> ranges, int[] order, int from, int to)
        {
            if (from == to) return;
            long length = readEnd - readStart;
            NativeByteBuffer buffer;
            if (pool is not null) buffer = pool.Rent(length);
            else
            {
                buffer = new NativeByteBuffer(0, pooled: true);
                buffer.EnsureCapacity(length);
            }
            _reads.Add((readStart, length, buffer));
            for (int k = from; k < to; k++)
            {
                var (start, size) = ranges[order[k]];
                _ranges[order[k]] = (_reads.Count - 1, start - readStart, (int)size);
            }
        }
    }

    /// <summary>Makes <see cref="Reads"/> (see <see cref="ReadRangesAsync"/>).</summary>
    public ValueTask ReadAsync(IRandomAccess source, Func<long, int, int, Exception> ended, RequestGate? gate, long order, bool useAsync, CancellationToken ct,
        int parallel = Parallel) =>
        ReadRangesAsync(source, [.. _reads.Select(static r => (r.Start, r.Buffer.Memory[..(int)r.Length]))], ended, gate, order, useAsync, ct, parallel);

    /// <summary>
    /// Reads each of <paramref name="reads"/> (bytes from its start, filling its memory): from a local file or memory
    /// one after another; from other sources, asynchronously, cut into parts of at most <paramref name="partBytes"/>, up
    /// to <paramref name="parallel"/> of them at once (one: the reads whole, one after another). Blocking reads of other
    /// sources stay whole, one after another on this thread: such a read may itself wait for the thread pool (a new
    /// connection of <see cref="HttpClient.Send(HttpRequestMessage)"/> is made there), so parts run by the pool's
    /// threads would hold them while they wait for the pool. Each request holds a place of <paramref name="gate"/> (by
    /// <paramref name="order"/>) while it runs, never while it waits for another; one that comes back short fails with
    /// <paramref name="ended"/>(offset, bytes read, bytes asked). Returns once no request runs (a failed one ends the
    /// others first), so the memory can be let go then.
    /// </summary>
    public static async ValueTask ReadRangesAsync(IRandomAccess source, (long Start, Memory<byte> Into)[] reads, Func<long, int, int, Exception> ended, RequestGate? gate,
        long order, bool useAsync, CancellationToken ct, int parallel = Parallel, int partBytes = PartBytes)
    {
        if (source is ILocalSource || parallel <= 1 || !useAsync)
        {
            foreach (var (start, into) in reads)
            {
                if (!into.IsEmpty) await ReadOneAsync(start, into, ct).ConfigureAwait(false);
            }
            return;
        }
        List<(long Start, Memory<byte> Into)> parts = [];
        foreach (var (start, into) in reads)
        {
            int count = (int)((into.Length + (long)partBytes - 1) / partBytes);
            for (int k = 0; k < count; k++)
            {
                int from = (int)((long)into.Length * k / count), to = (int)((long)into.Length * (k + 1) / count);
                parts.Add((start + from, into[from..to]));
            }
        }
        if (parts.Count == 1) await ReadOneAsync(parts[0].Start, parts[0].Into, ct).ConfigureAwait(false);
        else await WorkGroup.ForAsync(parts.Count, parallel, (i, token) => ReadOneAsync(parts[i].Start, parts[i].Into, token), async: true, ct).ConfigureAwait(false);

        async ValueTask ReadOneAsync(long start, Memory<byte> into, CancellationToken token)
        {
            using RequestGate.Lease lease = gate is null ? default : await gate.EnterAsync(order, useAsync, token).ConfigureAwait(false);
            int read = useAsync ? await source.ReadAtAsync(start, into, token).ConfigureAwait(false) : source.ReadAt(start, into.Span);
            if (read != into.Length) throw ended(start, read, into.Length);
        }
    }

    /// <summary>The reads to make: where each starts, its length, and the buffer it goes into (from its start).</summary>
    public IReadOnlyList<(long Start, long Length, NativeByteBuffer Buffer)> Reads => _reads;

    /// <summary>The bytes of range <paramref name="range"/> (by its place among those given), once its read is made.</summary>
    public ReadOnlyMemory<byte> Memory(int range)
    {
        var (read, offset, length) = _ranges[range];
        return read < 0 ? default : _reads[read].Buffer.Memory.Slice((int)offset, length);
    }

    /// <inheritdoc cref="Memory"/>
    public ReadOnlySpan<byte> Span(int range)
    {
        var (read, offset, length) = _ranges[range];
        return read < 0 ? default : _reads[read].Buffer.Span.Slice((int)offset, length);
    }

    public void Dispose()
    {
        foreach (var (_, _, buffer) in _reads)
        {
            if (_pool is null) buffer.Release();
            else _pool.Return(buffer);
        }
        _reads.Clear();
    }
}
