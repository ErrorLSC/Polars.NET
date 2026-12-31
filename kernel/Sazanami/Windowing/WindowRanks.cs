using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Windowing;

/// <summary>How rows tied in the order of their partition are ranked.</summary>
internal enum TiedRanks
{
    /// <summary>Each by its place: the row's number.</summary>
    Ordinal,

    /// <summary>All by the first of them.</summary>
    Least,

    /// <summary>All by the last of them.</summary>
    Greatest,

    /// <summary>All by the mean of the two.</summary>
    Average,

    /// <summary>All by the number of runs of tied rows up to theirs.</summary>
    Dense,
}

/// <summary>What a row's place in its partition says alone: its rank, how many rows there are, and which are some places before it.</summary>
internal static unsafe class WindowRanks
{
    /// <summary>How many rows each row reads (<paramref name="span"/>), by row. (Of a partition as a whole only those here: what came before is not all of it either.)</summary>
    public static void Rows(RowPartitions partitions, WindowSpan span, uint* counts, int threads)
    {
        if (span == WindowSpan.ToRow)
        {
            Ranks(partitions, TiedRanks.Ordinal, counts, threads);
            return;
        }
        if (span == WindowSpan.ToPeers)
        {
            Ranks(partitions, TiedRanks.Greatest, counts, threads);
            return;
        }
        int* starts = partitions.Starts, order = partitions.Order;
        RowPartitions.Each(partitions.Rows, threads, (low, high) =>
        {
            for (int p = partitions.PartitionAt(low), i = low; i < high; p++)
            {
                uint count = (uint)(starts[p + 1] - starts[p]);
                for (int end = Math.Min(high, starts[p + 1]); i < end; i++) counts[order[i]] = count;
            }
        });
    }

    /// <summary>The rank of each row in the order of its partition, from 1, by row.</summary>
    public static void Ranks(RowPartitions partitions, TiedRanks tied, uint* ranks, int threads)
    {
        int* starts = partitions.Starts, order = partitions.Order;
        if (tied == TiedRanks.Ordinal)
        {
            RowPartitions.Each(partitions.Rows, threads, (low, high) =>
            {
                for (int p = partitions.PartitionAt(low), i = low; i < high; p++)
                {
                    long before = starts[p] - 1 - (p == 0 ? partitions.Before.Rows : 0);
                    for (int end = Math.Min(high, starts[p + 1]); i < end; i++) ranks[order[i]] = (uint)(i - before);
                }
            });
            return;
        }
        OfPeers(partitions, threads, (start, firstPeer, peer, from, end, low, high) =>
        {
            uint rank = tied switch
            {
                TiedRanks.Least => (uint)(from - start + 1),
                TiedRanks.Greatest => (uint)(end - start),
                TiedRanks.Dense => (uint)(peer - firstPeer + 1),
                _ => throw new ArgumentException($"Ranks that are {tied} are no whole numbers.", nameof(tied)),
            };
            for (int i = low; i < high; i++) ranks[order[i]] = rank;
        });
    }

    /// <summary>The mean of the first and the last rank of the rows tied with each row, by row.</summary>
    public static void Averages(RowPartitions partitions, double* ranks, int threads)
    {
        int* order = partitions.Order;
        OfPeers(partitions, threads, (start, _, _, from, end, low, high) =>
        {
            double rank = ((double)(from - start + 1) + (end - start)) / 2;
            for (int i = low; i < high; i++) ranks[order[i]] = rank;
        });
    }

    private delegate void PeersOf(long start, long firstPeer, int peer, long from, int end, int low, int high);

    // Each run of peers: where its partition starts, that one's first run, the run, where it starts and ends, and the part of it at hand. (What began before these rows starts before place 0.)
    private static void OfPeers(RowPartitions partitions, int threads, PeersOf body)
    {
        int* starts = partitions.Starts, peers = partitions.PeerStarts;
        int count = partitions.PeerCount;
        RowsBefore before = partitions.Before;
        RowPartitions.Each(partitions.Rows, threads, (low, high) =>
        {
            int peer = RowPartitions.At(peers, count, low);
            for (int p = partitions.PartitionAt(low), i = low; i < high; p++)
            {
                int start = starts[p], first = start < low ? RowPartitions.At(peers, count, start) : peer;
                for (int end = Math.Min(high, starts[p + 1]); i < end; peer++)
                {
                    int last = Math.Min(high, peers[peer + 1]);
                    body(start - (p == 0 ? before.Rows : 0), first - (p == 0 ? before.Peers : 0), peer, peers[peer] - (peer == 0 ? before.Tied : 0), peers[peer + 1], i, last);
                    i = last;
                }
            }
        });
    }

    /// <summary>For each row the one <paramref name="offset"/> places before it in its partition (behind it for a negative one), by row; -1: there is none.</summary>
    public static void Shifted(RowPartitions partitions, long offset, int* rows, int threads)
    {
        int* starts = partitions.Starts, order = partitions.Order;
        RowPartitions.Each(partitions.Rows, threads, (low, high) =>
        {
            for (int p = partitions.PartitionAt(low), i = low; i < high; p++)
            {
                long first = starts[p], behind = starts[p + 1];
                for (int end = Math.Min(high, starts[p + 1]); i < end; i++)
                {
                    long at = i - offset;
                    rows[order[i]] = at >= first && at < behind ? order[at] : -1;
                }
            }
        });
    }

    /// <summary>As <see cref="Shifted"/>, but only the rows of <paramref name="valid"/> count: the n-th of them before the row, 0 being the row itself (-1 where it is none of them).</summary>
    public static void ShiftedAmong(RowPartitions partitions, ValidRows valid, long offset, int* rows, int threads)
    {
        int count = partitions.Rows, chunks = RowPartitions.Chunks(count);
        int* starts = partitions.Starts, order = partitions.Order;
        // The places of the rows that count, and how many there are before each chunk.
        using NativeArray<int> counted = new(Math.Max(1, count));
        int* places = counted.Pointer;
        int[] before = new int[chunks + 1];
        RowPartitions.Each(count, threads, (low, high) =>
        {
            int own = 0;
            for (int i = low; i < high; i++) own += valid[order[i]] ? 1 : 0;
            before[low / RowPartitions.ChunkRows + 1] = own;
        });
        for (int c = 0; c < chunks; c++) before[c + 1] += before[c];
        RowPartitions.Each(count, threads, (low, high) =>
        {
            int at = before[low / RowPartitions.ChunkRows];
            for (int i = low; i < high; i++) if (valid[order[i]]) places[at++] = i;
        });
        int all = before[chunks];
        RowPartitions.Each(count, threads, (low, high) =>
        {
            int next = before[low / RowPartitions.ChunkRows]; // the first of those places that is not before the row's
            for (int p = partitions.PartitionAt(low), i = low; i < high; p++)
            {
                int end = Math.Min(high, starts[p + 1]);
                for (; i < end; i++)
                {
                    int row = order[i];
                    bool counts = valid[row];
                    // Of those behind the row the first is the one after its own.
                    long at = offset > 0 ? next - offset : offset < 0 ? next + (counts ? 1 : 0) - offset - 1 : counts ? next : -1;
                    rows[row] = at >= 0 && at < all && places[at] >= starts[p] && places[at] < starts[p + 1] ? order[places[at]] : -1;
                    next += counts ? 1 : 0;
                }
            }
        });
    }
}
