using System.Numerics;
using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Windowing;

/// <summary>The rows around each row that are left out of its frame.</summary>
internal enum ExcludedRows
{
    None,

    /// <summary>The row itself.</summary>
    Row,

    /// <summary>The row and its peers.</summary>
    Peers,

    /// <summary>Its peers, not the row itself.</summary>
    Ties,
}

/// <summary>
/// A frame that rows are left out of: the places from <paramref name="Low"/> up to <paramref name="Cut"/>, the row's own (<paramref name="Own"/>; -1: it is left out too), and those from
/// <paramref name="Next"/> up to <paramref name="High"/>.
/// </summary>
internal readonly record struct FrameParts(int Low, int Cut, int Own, int Next, int High);

/// <summary>
/// The frame of each row: a run of places of its partition, whose ends are distances from the row. From one row to the next in the
/// partition neither end moves back. Rows that share their frame are a unit: each row is one of its own, or each run of peers is.
/// </summary>
internal sealed unsafe class RowFrames : IDisposable
{
    /// <summary>The most units <see cref="Ends"/> tells about at a time.</summary>
    public const int Step = 512;

    private readonly RowPartitions _partitions;
    private readonly long? _start, _finish;
    private readonly NativeArray<int>? _lows, _highs; // of each run of peers; null: by rows, worked out as they are read
    private readonly bool _reachesRow;
    private int _widest;

    private RowFrames(RowPartitions partitions, long? start, long? finish, bool byPeers, ExcludedRows excluded)
    {
        Excluded = excluded;
        // No partition has more rows, and places plus distances stay far from the end of 64 bits.
        (_partitions, _start, _finish) = (partitions, start is { } s ? Math.Clamp(s, -int.MaxValue, int.MaxValue) : null, finish is { } f ? Math.Clamp(f, -int.MaxValue, int.MaxValue) : null);
        _reachesRow = !(start > 0) && !(finish < 0);
        if (byPeers) (_lows, _highs) = (new(Math.Max(1, partitions.PeerCount)), new(Math.Max(1, partitions.PeerCount)));
        else _widest = (int)Math.Clamp(_finish - _start + 1 ?? partitions.Rows, 0, partitions.Rows);
    }

    /// <summary>Whether every row is in its own frame; else some may be without rows.</summary>
    public bool HoldsRow => _reachesRow && (Excluded is ExcludedRows.None or ExcludedRows.Ties);

    /// <summary>The rows left out of each row's frame. Where there are some, <see cref="PartsOf"/> tells what is left; <see cref="Ends"/> does not know of them.</summary>
    public ExcludedRows Excluded { get; }

    /// <summary>Whether all rows of a partition have the start of their frames in common.</summary>
    public bool FromStart => _start is null;

    /// <summary>No frame has more rows.</summary>
    public int Widest => _widest;

    /// <summary>How many units there are.</summary>
    public int Units => _lows is null ? _partitions.Rows : _partitions.PeerCount;

    /// <summary>The place where each unit begins, and behind them the number of rows; null: a unit is a place.</summary>
    public int* UnitStarts => _lows is null ? null : _partitions.PeerStarts;

    /// <summary>
    /// The rows from <paramref name="start"/> to <paramref name="finish"/> places behind each row (before it where negative), both with it;
    /// null: the partition's end on that side.
    /// </summary>
    public static RowFrames OfRows(RowPartitions partitions, long? start, long? finish, ExcludedRows excluded = ExcludedRows.None) => new(partitions, start, finish, byPeers: false, excluded);

    /// <summary>The same, counted in runs of peers: 0 is the row's own.</summary>
    public static RowFrames OfPeers(RowPartitions partitions, long? start, long? finish, int threads, ExcludedRows excluded = ExcludedRows.None)
    {
        RowFrames frames = new(partitions, start, finish, byPeers: true, excluded);
        try
        {
            int* peers = partitions.PeerStarts;
            long back = frames._start ?? 0, on = frames._finish + 1 ?? 0;
            frames.Write(threads, (first, end, from, to, lows, highs) =>
            {
                for (int u = from; u < to; u++)
                {
                    lows[u] = peers[start is null ? first : (int)Math.Clamp(u + back, first, end)];
                    highs[u] = peers[finish is null ? end : (int)Math.Clamp(u + on, first, end)];
                }
            });
            return frames;
        }
        catch
        {
            frames.Dispose();
            throw;
        }
    }

    /// <summary>
    /// The same, counted in values of the one key the partitions are in the order of: 0 are the row's peers. The frame of a null holds the
    /// nulls, whatever the distances; that of a value holds them only behind an end that is null.
    /// </summary>
    /// <param name="partitions">The rows in the order of the key.</param>
    /// <param name="keys">Integers, or what is counted as such: by row.</param>
    /// <param name="valid">The rows with one.</param>
    /// <param name="descending">Whether the greatest come first: the distances count downwards then.</param>
    /// <param name="start">The first value, from the row's.</param>
    /// <param name="finish">The last value, from the row's.</param>
    /// <param name="threads">The threads at work.</param>
    /// <param name="excluded">The rows around each row left out.</param>
    public static RowFrames OfValues<T>(RowPartitions partitions, T* keys, ValidRows valid, bool descending, long? start, long? finish, int threads, ExcludedRows excluded = ExcludedRows.None) where T : unmanaged, INumber<T>
    {
        if (typeof(T) == typeof(Int128)) return OfOrdered<Int128, Int128, Unscaled>(partitions, (Int128*)keys, valid, descending, start, finish, threads, excluded);
        return OfOrdered<T, long, Counted<T>>(partitions, keys, valid, descending, start, finish, threads, excluded);
    }

    /// <summary>A key as a signed number: order and distances are the same.</summary>
    private interface IOrdinal<T, TKey>
    {
        static abstract TKey Of(T value);
    }

    private readonly struct Unscaled : IOrdinal<Int128, Int128>
    {
        public static Int128 Of(Int128 value) => value;
    }

    private readonly struct Counted<T> : IOrdinal<T, long> where T : unmanaged, INumber<T>
    {
        // Unsigned ones of 64 bits from the least of all on.
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static long Of(T value) => typeof(T) == typeof(ulong) ? (long)ulong.CreateTruncating(value) ^ long.MinValue : long.CreateTruncating(value);
    }

    private static RowFrames OfOrdered<T, TKey, TOrdinal>(RowPartitions partitions, T* keys, ValidRows valid, bool descending, long? start, long? finish, int threads, ExcludedRows excluded)
        where T : unmanaged where TKey : unmanaged, IBinaryInteger<TKey>, IMinMaxValue<TKey> where TOrdinal : struct, IOrdinal<T, TKey>
    {
        RowFrames frames = new(partitions, start, finish, byPeers: true, excluded);
        try
        {
            int* order = partitions.Order, peers = partitions.PeerStarts;
            // The key of each run of peers, ascending; that of nulls is anything.
            using NativeArray<TKey> ordered = new(Math.Max(1, partitions.PeerCount));
            TKey* sorted = ordered.Pointer;
            RowPartitions.Each(partitions.PeerCount, threads, (from, to) =>
            {
                for (int u = from; u < to; u++)
                {
                    TKey key = TOrdinal.Of(keys[order[peers[u]]]);
                    sorted[u] = descending ? ~key : key; // the other way around, as far apart
                }
            });
            TKey back = TKey.CreateChecked(start ?? 0), on = TKey.CreateChecked(finish ?? 0);
            frames.Write(threads, (first, end, from, to, lows, highs) =>
            {
                // The runs with a value: the nulls are one, at either end.
                int least = first + (valid[order[peers[first]]] ? 0 : 1), most = end - (end > least && !valid[order[peers[end - 1]]] ? 1 : 0);
                int low = least, high = least; // the first run within the frame, and the first behind it
                if (from > least && from < most)
                {
                    low = start is null ? least : Search(least, most, sorted[from], back, orEqual: false);
                    high = finish is null ? least : Search(least, most, sorted[from], on, orEqual: true);
                }
                for (int u = from; u < to; u++)
                {
                    bool isNull = u < least || u >= most;
                    if (!isNull)
                    {
                        TKey key = sorted[u];
                        if (IsAbove(key, back)) low = most;
                        else if (start is not null && !IsBelow(key, back)) for (TKey bound = Moved(key, back); low < most && sorted[low] < bound;) low++;
                        if (IsAbove(key, on)) high = most;
                        else if (finish is not null && !IsBelow(key, on)) for (TKey bound = Moved(key, on); high < most && sorted[high] <= bound;) high++;
                    }
                    lows[u] = peers[start is null ? first : isNull ? u : low];
                    highs[u] = peers[finish is null ? end : isNull ? u + 1 : high];
                }
            });
            return frames;

            // How many runs are before the key moved by a distance, or (orEqual) not behind it.
            int Search(int low, int high, TKey key, TKey by, bool orEqual)
            {
                if (IsAbove(key, by)) return high;
                if (IsBelow(key, by)) return low;
                TKey bound = Moved(key, by);
                while (low < high)
                {
                    int middle = low + (high - low) / 2;
                    if (sorted[middle] < bound || orEqual && sorted[middle] == bound) low = middle + 1;
                    else high = middle;
                }
                return low;
            }
        }
        catch
        {
            frames.Dispose();
            throw;
        }

        // A key moved by a distance does not wrap: it is beyond all others.
        static bool IsAbove(TKey key, TKey by) => by > TKey.Zero && key > TKey.MaxValue - by;

        static bool IsBelow(TKey key, TKey by) => by < TKey.Zero && key < TKey.MinValue - by;

        static TKey Moved(TKey key, TKey by) => unchecked(key + by);
    }

    /// <summary>Writes the frames of the runs of peers from..to of a partition, which has those first..end.</summary>
    private delegate void PeersOf(int first, int end, int from, int to, int* lows, int* highs);

    private void Write(int threads, PeersOf body)
    {
        int* starts = _partitions.Starts, peers = _partitions.PeerStarts, lows = _lows!.Pointer, highs = _highs!.Pointer;
        int count = _partitions.PeerCount;
        RowPartitions.Each(count, threads, (from, to) =>
        {
            int widest = 0;
            for (int p = _partitions.PartitionAt(peers[from]), u = from; u < to; p++)
            {
                int first = peers[u] == starts[p] ? u : RowPartitions.At(peers, count, starts[p]), next = u;
                while (next < to && peers[next] < starts[p + 1]) next++;
                int end = peers[next] == starts[p + 1] ? next : p + 1 == _partitions.Count ? count : RowPartitions.At(peers, count, starts[p + 1]);
                body(first, end, u, next, lows, highs);
                for (; u < next; u++)
                {
                    if (highs[u] < lows[u]) highs[u] = lows[u];
                    widest = Math.Max(widest, highs[u] - lows[u]);
                }
            }
            for (int known = Volatile.Read(ref _widest); widest > known;)
            {
                int now = Interlocked.CompareExchange(ref _widest, widest, known);
                if (now == known) break;
                known = now;
            }
        });
    }

    /// <summary>
    /// Where the frames of <paramref name="count"/> units (up to <see cref="Step"/>) from <paramref name="unit"/> on begin and where they end:
    /// the place behind the last one, the same where a frame has no rows. They are written to <paramref name="lows"/> and <paramref name="highs"/>
    /// where they are not at hand.
    /// </summary>
    public void Ends(int unit, int count, ref int* lows, ref int* highs)
    {
        if (_lows is not null)
        {
            lows = _lows.Pointer + unit;
            highs = _highs!.Pointer + unit;
            return;
        }
        int* starts = _partitions.Starts;
        long back = _start ?? 0, on = _finish + 1 ?? 0;
        for (int p = _partitions.PartitionAt(unit), i = unit, behind = unit + count; i < behind; p++)
        {
            long first = starts[p], end = starts[p + 1];
            for (int most = (int)Math.Min(behind, end); i < most; i++)
            {
                long low = _start is null ? first : Math.Clamp(i + back, first, end), high = _finish is null ? end : Math.Clamp(i + on, first, end);
                lows[i - unit] = (int)low;
                highs[i - unit] = (int)Math.Max(low, high);
            }
        }
    }

    /// <summary>The number of places from the first on whose frames end before the last of all places: rows behind that one would change none of them.</summary>
    public int Told()
    {
        int low = 0, high = Units;
        while (low < high)
        {
            int middle = low + (high - low) / 2;
            if (EndsOf(middle).High < _partitions.Rows) low = middle + 1;
            else high = middle;
        }
        return low == Units ? _partitions.Rows : UnitStarts == null ? low : UnitStarts[low];
    }

    /// <summary>Where the frame of the row at <paramref name="place"/> begins: no row behind it reads one before that.</summary>
    public int LowAt(int place) => EndsOf(UnitStarts == null ? place : RowPartitions.At(UnitStarts, Units, place)).Low;

    /// <summary>The place behind the frame of the row at <paramref name="place"/>: no row before it reads that one or one behind it.</summary>
    public int HighAt(int place) => EndsOf(UnitStarts == null ? place : RowPartitions.At(UnitStarts, Units, place)).High;

    private (int Low, int High) EndsOf(int unit)
    {
        int low, high;
        int* lows = &low, highs = &high;
        Ends(unit, 1, ref lows, ref highs);
        return (*lows, *highs);
    }

    /// <summary>What is left of the frames of the rows at <paramref name="count"/> places (up to <see cref="Step"/>) from <paramref name="place"/> on. From one row to the next no end of either part moves back.</summary>
    public void PartsOf(int place, int count, FrameParts* parts)
    {
        int* own = stackalloc int[2 * Step]; // once for many rows: that it is zeroed does not matter
        int* lows = own, highs = own + Step, peers = _partitions.PeerStarts;
        bool byPlace = _lows is null;
        if (byPlace) Ends(place, count, ref lows, ref highs);
        else
        {
            lows = _lows!.Pointer;
            highs = _highs!.Pointer;
        }
        int peer = new ReadOnlySpan<int>(peers, _partitions.PeerCount).BinarySearch(place);
        if (peer < 0) peer = ~peer - 1;
        for (int k = 0; k < count; k++)
        {
            int i = place + k;
            while (peer + 1 < _partitions.PeerCount && peers[peer + 1] <= i) peer++;
            int at = byPlace ? k : peer, low = lows[at], high = highs[at];
            var (from, to) = Excluded == ExcludedRows.Row ? (i, i + 1) : (peers[peer], peer + 1 < _partitions.PeerCount ? peers[peer + 1] : _partitions.Rows);
            parts[k] = new(low, Math.Clamp(from, low, high), Excluded == ExcludedRows.Ties && i >= low && i < high ? i : -1, Math.Clamp(to, low, high), high);
        }
    }

    /// <summary>The first unit that begins at <paramref name="place"/> or behind it.</summary>
    public int UnitFrom(int place)
    {
        if (_lows is null) return place;
        int found = new ReadOnlySpan<int>(UnitStarts, Units).BinarySearch(place);
        return found >= 0 ? found : ~found;
    }

    /// <summary>How many rows each frame has, by row.</summary>
    public void Sizes(uint* counts, int threads)
    {
        if (Excluded != ExcludedRows.None)
        {
            EachParts(threads, static (_, part) => part.Cut - part.Low + (part.Own >= 0 ? 1 : 0) + part.High - part.Next, (int*)counts);
            return;
        }
        Each(threads, static (_, lows, highs, count, sizes) =>
        {
            for (int k = 0; k < count; k++) sizes[k] = highs[k] - lows[k];
        }, (int*)counts);
    }

    /// <summary>The places each frame begins at and ends before, by row.</summary>
    public void AllEnds(int* lows, int* highs, int threads)
    {
        Each(threads, static (_, lows, _, count, ends) => new ReadOnlySpan<int>(lows, count).CopyTo(new(ends, count)), lows);
        Each(threads, static (_, _, highs, count, ends) => new ReadOnlySpan<int>(highs, count).CopyTo(new(ends, count)), highs);
    }

    /// <summary>What is left of each frame, by row (<see cref="Excluded"/>).</summary>
    public void Parts(FrameParts* byRow, int threads)
    {
        int* order = _partitions.Order;
        RowPartitions.Each(_partitions.Rows, threads, (from, to) =>
        {
            FrameParts* parts = stackalloc FrameParts[Step]; // once for many rows: that it is zeroed does not matter
            for (int place = from, count; place < to; place += count)
            {
                count = Math.Min(Step, to - place);
                PartsOf(place, count, parts);
                for (int k = 0; k < count; k++) byRow[order[place + k]] = parts[k];
            }
        });
    }

    /// <summary>Each frame by row, one whole part where no rows are left out.</summary>
    public void AllParts(FrameParts* byRow, int threads)
    {
        if (Excluded != ExcludedRows.None)
        {
            Parts(byRow, threads);
            return;
        }
        int* order = _partitions.Order, units = UnitStarts;
        RowPartitions.Each(_partitions.Rows, threads, (from, to) =>
        {
            int* own = stackalloc int[2 * Step]; // once for many rows: that it is zeroed does not matter
            FrameParts* parts = stackalloc FrameParts[Step];
            for (int unit = UnitFrom(from), end = UnitFrom(to), count; unit < end; unit += count) // never past the end: that may be the last number there is
            {
                int* lows = own, highs = own + Step;
                count = Math.Min(Step, end - unit);
                Ends(unit, count, ref lows, ref highs);
                for (int k = 0; k < count; k++) parts[k] = new(lows[k], highs[k], -1, highs[k], highs[k]);
                WindowFolds.Spread(order, unit, count, units, parts, byRow);
            }
        });
    }

    /// <summary>The first or the <paramref name="last"/> row of each frame, by row; -1: it has none.</summary>
    public void Edges(bool last, int* rows, int threads)
    {
        if (Excluded != ExcludedRows.None)
        {
            EachParts(threads, last
                ? static (order, part) => part.Next < part.High ? order[part.High - 1] : part.Own >= 0 ? order[part.Own] : part.Low < part.Cut ? order[part.Cut - 1] : -1
                : static (order, part) => part.Low < part.Cut ? order[part.Low] : part.Own >= 0 ? order[part.Own] : part.Next < part.High ? order[part.Next] : -1, rows);
            return;
        }
        Each(threads, last
            ? static (order, lows, highs, count, edges) =>
            {
                for (int k = 0; k < count; k++) edges[k] = lows[k] < highs[k] ? order[highs[k] - 1] : -1;
            }
            : static (order, lows, highs, count, edges) =>
            {
                for (int k = 0; k < count; k++) edges[k] = lows[k] < highs[k] ? order[lows[k]] : -1;
            }, rows);
    }

    /// <summary>A value of what is left of a frame.</summary>
    private delegate int OfParts(int* order, FrameParts part);

    private void EachParts(int threads, OfParts body, int* values)
    {
        int* order = _partitions.Order;
        RowPartitions.Each(_partitions.Rows, threads, (from, to) =>
        {
            FrameParts* parts = stackalloc FrameParts[Step]; // once for many rows: that it is zeroed does not matter
            for (int place = from, count; place < to; place += count)
            {
                count = Math.Min(Step, to - place);
                PartsOf(place, count, parts);
                for (int k = 0; k < count; k++) values[order[place + k]] = body(order, parts[k]);
            }
        });
    }

    /// <summary>A value of each of some frames.</summary>
    private delegate void OfFrames(int* order, int* lows, int* highs, int count, int* values);

    private void Each(int threads, OfFrames body, int* values)
    {
        int* order = _partitions.Order, units = UnitStarts;
        RowPartitions.Each(_partitions.Rows, threads, (from, to) =>
        {
            int* own = stackalloc int[3 * Step]; // once for many rows: that it is zeroed does not matter
            for (int unit = UnitFrom(from), end = UnitFrom(to), count; unit < end; unit += count) // never past the end: that may be the last number there is
            {
                int* lows = own, highs = own + Step, results = own + 2 * Step;
                count = Math.Min(Step, end - unit);
                Ends(unit, count, ref lows, ref highs);
                body(order, lows, highs, count, results);
                WindowFolds.Spread(order, unit, count, units, results, values);
            }
        });
    }

    public void Dispose()
    {
        _lows?.Dispose();
        _highs?.Dispose();
    }
}
