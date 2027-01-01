using System.Numerics;
using Apache.Arrow;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Sazanami.Windowing;

/// <summary>What came before some rows, of the partition their first one goes on with (all 0: that one begins a partition).</summary>
/// <param name="Rows">Its rows.</param>
/// <param name="Peers">Its runs of peers, but for one that goes on with the first row.</param>
/// <param name="Tied">The rows of that run; 0: the first row begins one.</param>
internal readonly record struct RowsBefore(long Rows, long Peers, long Tied);

/// <summary>
/// The rows of a table in partitions, each in an order of its own: which row is at each place, where the partitions begin, and
/// where, within them, the runs of rows that order leaves tied (peers). The rows themselves stay where they are.
/// </summary>
internal sealed unsafe class RowPartitions : IDisposable
{
    /// <summary>The rows a thread takes at a time.</summary>
    public const int ChunkRows = 16384;

    private readonly NativeArray<int> _order, _starts = new(), _peers = new();
    private readonly bool _ordered; // else the peers are the partitions
    private readonly bool _shares; // the order is another one's

    private RowPartitions(int rows, bool ordered)
    {
        (Rows, _ordered, _order) = (rows, ordered, new());
        _order.Reserve(Math.Max(1, rows));
    }

    private RowPartitions(RowPartitions of) => (Rows, _order, _shares) = (of.Rows, of._order, true);

    public int Rows { get; }

    /// <summary>The row at each place.</summary>
    public int* Order => _order.Pointer;

    public int Count { get; private set; }

    /// <summary>The place where each partition begins, and behind them the number of rows.</summary>
    public int* Starts => _starts.Pointer;

    /// <summary>How many runs of peers there are: without an order one of each partition.</summary>
    public int PeerCount { get; private set; }

    /// <summary>The same of the runs of peers.</summary>
    public int* PeerStarts => _ordered ? _peers.Pointer : _starts.Pointer;

    /// <summary>
    /// The rows equal in <paramref name="partitionBy"/> (as grouping keys are; none: all rows) together, in the order of
    /// <paramref name="orderBy"/>, tied ones as they came. The partitions come in any order, or, <paramref name="sorted"/>, in that of their keys.
    /// </summary>
    /// <exception cref="NotSupportedException">A key's values have no order here.</exception>
    public static RowPartitions Of(ReadOnlySpan<IArrowArray> partitionBy, ReadOnlySpan<IArrowArray> orderBy, ReadOnlySpan<SortKey> orders, int rows, int threads, bool sorted = false)
    {
        RowPartitions all = new(rows, orderBy.Length > 0);
        try
        {
            if (partitionBy.Length + orderBy.Length == 0)
            {
                int* order = all.Order;
                for (int i = 0; i < rows; i++) order[i] = i;
                all._starts.Reserve(2);
                (all.Starts[0], all.Starts[1]) = (0, rows);
                all.Count = all.PeerCount = rows == 0 ? 0 : 1;
                return all;
            }
            using NativeArray<byte> breaks = new(Math.Max(1, rows));
            RowSort.Partition([.. partitionBy, .. orderBy], partitionBy.Length, [.. new SortKey[partitionBy.Length], .. orders], rows, all._order.AsSpan(0, rows), breaks.AsSpan(0, rows), threads, sorted);
            all.Count = Begins(breaks.Pointer, rows, RowSort.NewPartition, all._starts, threads);
            all.PeerCount = all._ordered ? Begins(breaks.Pointer, rows, RowSort.NewPeer, all._peers, threads) : all.Count;
            return all;
        }
        catch
        {
            all.Dispose();
            throw;
        }
    }

    /// <summary>What came before the first row, of its partition: ranks and folds go on from there, as if those rows were here.</summary>
    public RowsBefore Before { get; private init; }

    /// <summary>
    /// The places from <paramref name="from"/> to before <paramref name="end"/> alone, the rows there numbered from <paramref name="shift"/> on: that is how far before them other rows lie. A partition cut
    /// at either end is there with its rows between them.
    /// </summary>
    public RowPartitions Between(int from, int end, int shift, RowsBefore before = default)
    {
        RowPartitions some = new(end - from, _ordered) { Before = before };
        int* order = Order, own = some.Order;
        for (int i = from; i < end; i++) own[i - from] = order[i] + shift;
        some.Count = Cut(_starts, Count, some._starts);
        some.PeerCount = _ordered ? Cut(_peers, PeerCount, some._peers) : some.Count;
        return some;

        int Cut(NativeArray<int> starts, int count, NativeArray<int> to)
        {
            if (from == end) return 0;
            int first = At(starts.Pointer, count, from), last = At(starts.Pointer, count, end - 1);
            to.Reserve(last - first + 2);
            int* places = to.Pointer;
            for (int s = first; s <= last; s++) places[s - first] = Math.Max(0, starts.Pointer[s] - from);
            places[last - first + 1] = end - from;
            return last - first + 1;
        }
    }

    /// <summary>What comes before the row behind the last one here, should it be of the same partition and tied with that.</summary>
    public RowsBefore Behind()
    {
        if (Rows == 0) return Before;
        int partition = Count - 1, peer = PeerCount - 1;
        long tied = Rows - PeerStarts[peer], rows = Rows - Starts[partition], peers = peer - At(PeerStarts, PeerCount, Starts[partition]);
        return new(rows + (partition == 0 ? Before.Rows : 0), peers + (partition == 0 ? Before.Peers : 0), tied + (peer == 0 ? Before.Tied : 0));
    }

    /// <summary>The same partitions, each the other way around: what is behind a row here is before it there.</summary>
    public RowPartitions Reversed(int threads)
    {
        RowPartitions other = new(Rows, _ordered) { Count = Count, PeerCount = PeerCount };
        int* order = Order, turned = other.Order;
        int last = Rows - 1;
        Each(Rows, threads, (start, end) =>
        {
            for (int i = start; i < end; i++) turned[i] = order[last - i];
        });
        Turn(_starts, other._starts, Count);
        if (_ordered) Turn(_peers, other._peers, PeerCount);
        return other;

        void Turn(NativeArray<int> from, NativeArray<int> to, int count)
        {
            to.Reserve(count + 1);
            int* source = from.Pointer, target = to.Pointer;
            int rows = Rows;
            Each(count + 1, threads, (start, end) =>
            {
                for (int i = start; i < end; i++) target[i] = rows - source[count - i];
            });
        }
    }

    /// <summary>
    /// The same rows at the same places, which are read from this one as long as it lives, in smaller partitions without an order: one begins where this one's does, and where a row has another
    /// value than the one before it, a null being equal to a null. Each value of a partition has one of its own where the rows are ordered by <paramref name="values"/> first.
    /// </summary>
    /// <param name="values">The value of each row, by whose own equality they are told apart.</param>
    /// <param name="valid">The rows that have one.</param>
    /// <param name="threads">The threads that look.</param>
    public RowPartitions Finer<T>(T* values, ValidRows valid, int threads) where T : unmanaged, IEqualityOperators<T, T, bool>
    {
        RowPartitions finer = new(this);
        try
        {
            // (All written before they are read.)
            using NativeArray<byte> breaks = new(Math.Max(1, Rows));
            byte* begins = breaks.Pointer;
            int* order = Order, starts = Starts;
            int rows = Rows, count = Count;
            Each(rows, threads, (start, end) =>
            {
                int before = order[Math.Max(0, start - 1)];
                for (int i = start; i < end; i++)
                {
                    int row = order[i];
                    bool has = valid[row];
                    begins[i] = has != valid[before] || has && values[row] != values[before] ? RowSort.NewPartition : (byte)0;
                    before = row;
                }
                int next = new ReadOnlySpan<int>(starts, count).BinarySearch(start);
                for (next = next >= 0 ? next : ~next; next < count && starts[next] < end; next++) begins[starts[next]] = RowSort.NewPartition;
            });
            finer.Count = finer.PeerCount = Begins(begins, rows, RowSort.NewPartition, finer._starts, threads);
            return finer;
        }
        catch
        {
            finer.Dispose();
            throw;
        }
    }

    // The places where something begins, as many as are returned, and the end of all.
    private static int Begins(byte* breaks, int rows, byte what, NativeArray<int> starts, int threads)
    {
        int chunks = Chunks(rows);
        int[] first = new int[chunks + 1];
        WorkGroup.For(0, chunks, threads, c =>
        {
            int count = 0;
            for (int i = c * ChunkRows, end = (int)Math.Min(rows, (long)i + ChunkRows); i < end; i++) count += (breaks[i] & what) == what ? 1 : 0;
            first[c + 1] = count;
        });
        for (int c = 0; c < chunks; c++) first[c + 1] += first[c];
        starts.Reserve(first[chunks] + 1);
        int* places = starts.Pointer;
        WorkGroup.For(0, chunks, threads, c =>
        {
            int at = first[c], most = first[c + 1];
            for (int i = c * ChunkRows; at < most; i++)
            {
                places[at] = i;
                at += (breaks[i] & what) == what ? 1 : 0;
            }
        });
        places[first[chunks]] = rows;
        return first[chunks];
    }

    public static int Chunks(int rows) => (int)(((long)rows + ChunkRows - 1) / ChunkRows);

    /// <summary>Runs <paramref name="body"/> over runs of rows (the first one's number, and the one behind the last), side by side.</summary>
    public static void Each(int rows, int threads, Action<int, int> body) =>
        WorkGroup.For(0, Chunks(rows), threads, c => body(c * ChunkRows, (int)Math.Min(rows, (c + 1L) * ChunkRows)));

    /// <summary>The partition of the row at <paramref name="place"/>.</summary>
    public int PartitionAt(int place) => At(Starts, Count, place);

    /// <summary>The first place from <paramref name="place"/> on where peers begin, or the number of rows.</summary>
    public int PeersFrom(int place)
    {
        int found = new ReadOnlySpan<int>(PeerStarts, PeerCount).BinarySearch(place);
        return PeerStarts[found >= 0 ? found : ~found];
    }

    /// <summary>The number of the last of <paramref name="count"/> starts that is at or before <paramref name="place"/>.</summary>
    public static int At(int* starts, int count, int place)
    {
        int found = new ReadOnlySpan<int>(starts, count).BinarySearch(place);
        return found >= 0 ? found : ~found - 1;
    }

    public void Dispose()
    {
        if (!_shares) _order.Dispose();
        _starts.Dispose();
        _peers.Dispose();
    }
}
