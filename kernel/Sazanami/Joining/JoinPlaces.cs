using System.Numerics;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Sazanami.Joining;

/// <summary>
/// The rows of a join's build side by a key that is one whole number (or date, or time) of a small range: an array with a
/// place for every number between the least and the greatest. Nothing is hashed or compared, and keys that come in order
/// are found in order. What <see cref="JoinTable"/> builds where it may; it searches with the answers of that class.
/// </summary>
internal sealed unsafe class JoinPlaces : IDisposable
{
    /// <summary>
    /// The places a row may cost, four bytes each, while there are at most <see cref="ManyPlaces"/>, and beyond: there as much as
    /// the hash table costs. Few rows of a table whose keys were filtered lie far apart, and are still found faster this way.
    /// </summary>
    private const int PlacesPerRow = 32, PlacesPerRowOfMany = 8;

    private const int ManyPlaces = 1 << 26;

    /// <summary>A range that is always small enough.</summary>
    private const int SmallRange = 4096;

    /// <summary>The rows a thread takes at a time (whole mask words), and the rows of a partition, about.</summary>
    private const int ChunkRows = 16384;

    private readonly int _size; // of a key in bytes
    private readonly ulong _least; // as the bits of the key's type
    private readonly int _range;
    // Of unique keys the row of each, or -1; else where the rows of each start among _rows, those of the next one behind
    // them. One more place, that no key has, is for all numbers outside the range.
    private int* _places;
    private int* _rows;

    public bool IsUnique { get; private set; }

    public int Distinct { get; private set; }

    /// <summary>The rows with a key.</summary>
    public int Rows { get; }

    /// <summary>The places: one for each number between the least key and the greatest.</summary>
    public int Range => _range;

    /// <summary>The rows of the keys side by side (null: they are unique), the caller's from now on.</summary>
    public int* TakeRows()
    {
        int* rows = _rows;
        _rows = null;
        return rows;
    }

    /// <summary>The table of <paramref name="keys"/>, a flat block, or null where the numbers lie too far apart for one.</summary>
    /// <param name="keys">The keys.</param>
    /// <param name="threads">The threads to work with.</param>
    /// <param name="range">The least and the greatest of them, table or not; null where they are no whole numbers or there are none.</param>
    public static JoinPlaces? TryBuild(in ColumnBlock keys, int threads, out (Int128, Int128)? range)
    {
        range = null;
        if (keys.Storage is < StorageType.Int8 or > StorageType.UInt64) return null;
        return StorageTypes.Size(keys.Storage) switch
        {
            1 => TryBuild<sbyte, byte>(keys, threads, out range),
            2 => TryBuild<short, ushort>(keys, threads, out range),
            4 => TryBuild<int, uint>(keys, threads, out range),
            _ => TryBuild<long, ulong>(keys, threads, out range),
        };
    }

    // Read as signed numbers whatever they are: what is subtracted is the same, and unsigned ones on both sides of the
    // middle only seem far apart.
    private static JoinPlaces? TryBuild<T, TBits>(in ColumnBlock keys, int threads, out (Int128, Int128)? range)
        where T : unmanaged, IBinaryInteger<T>, IMinMaxValue<T>
        where TBits : unmanaged, IBinaryInteger<TBits>
    {
        range = null;
        int length = keys.Length, chunks = Chunks(length);
        T* values = (T*)keys.Values;
        ulong* valid = keys.Valid;
        T least = T.MaxValue, greatest = T.MinValue;
        long rows = 0;
        object merging = new();
        WorkGroup.For(0, chunks, threads, c =>
        {
            int start = c * ChunkRows, end = (int)Math.Min(length, (long)start + ChunkRows), some = end - start;
            T low = T.MaxValue, high = T.MinValue;
            if (valid == null) MinMax.Integers(new ReadOnlySpan<T>(values + start, some), out low, out high);
            else
            {
                some = 0;
                for (int i = start; i < end; i++)
                {
                    if (!Has(valid, i)) continue;
                    low = T.Min(low, values[i]);
                    high = T.Max(high, values[i]);
                    some++;
                }
            }
            lock (merging)
            {
                least = T.Min(least, low);
                greatest = T.Max(greatest, high);
                rows += some;
            }
        });
        if (rows == 0) return null;
        bool signed = keys.Storage is StorageType.Int8 or StorageType.Int16 or StorageType.Int32 or StorageType.Int64;
        if (signed || T.Sign(least) == T.Sign(greatest) || T.Sign(least) >= 0) range = signed ? (Int128.CreateTruncating(least), Int128.CreateTruncating(greatest)) : (Int128.CreateTruncating(TBits.CreateTruncating(least)), Int128.CreateTruncating(TBits.CreateTruncating(greatest)));
        ulong apart = ulong.CreateTruncating(TBits.CreateTruncating(greatest) - TBits.CreateTruncating(least));
        long most = Math.Max(Math.Min(rows * PlacesPerRow, ManyPlaces), rows * PlacesPerRowOfMany);
        if (apart >= (ulong)Math.Min(int.MaxValue - 2, Math.Max(SmallRange, most))) return null;
        JoinPlaces table = new(sizeof(T), ulong.CreateTruncating(TBits.CreateTruncating(least)), (int)apart + 1, (int)rows);
        try
        {
            if (!table.TryUnique((TBits*)values, valid, length, threads)) table.Group((TBits*)values, valid, length, threads);
            return table;
        }
        catch
        {
            table.Dispose();
            throw;
        }
    }

    private JoinPlaces(int size, ulong least, int range, int rows)
    {
        (_size, _least, _range, Rows) = (size, least, range, rows);
        _places = (int*)NativeMemoryPool.Alloc((range + 2L) * sizeof(int));
    }

    private static int Chunks(int length) => (int)(((long)length + ChunkRows - 1) / ChunkRows);

    private static bool Has(ulong* valid, int row) => valid == null || (valid[row >> 6] >> (row & 63) & 1) != 0;

    /// <summary>Each row at its key's place; false when one is no longer there, for another row has the key too.</summary>
    private bool TryUnique<T>(T* keys, ulong* valid, int length, int threads) where T : unmanaged, IBinaryInteger<T>
    {
        if (Rows > _range) return false;
        int* places = _places;
        T least = T.CreateTruncating(_least);
        int slices = Chunks(_range + 2);
        WorkGroup.For(0, slices, threads, s => new Span<int>(places + (long)s * ChunkRows, (int)Math.Min(ChunkRows, _range + 2L - (long)s * ChunkRows)).Fill(-1));
        int chunks = Chunks(length);
        // Threads may write one place at the same time: one of the rows stays, and the other finds it there.
        WorkGroup.For(0, chunks, threads, c =>
        {
            for (int i = c * ChunkRows, end = (int)Math.Min(length, (long)i + ChunkRows); i < end; i++)
            {
                if (Has(valid, i)) places[uint.CreateTruncating(keys[i] - least)] = i;
            }
        });
        bool twice = false;
        WorkGroup.For(0, chunks, threads, c =>
        {
            if (Volatile.Read(ref twice)) return;
            bool all = true;
            for (int i = c * ChunkRows, end = (int)Math.Min(length, (long)i + ChunkRows); i < end; i++)
            {
                if (Has(valid, i)) all &= places[uint.CreateTruncating(keys[i] - least)] == i;
            }
            if (!all) Volatile.Write(ref twice, true);
        });
        IsUnique = !twice;
        Distinct = Rows;
        return IsUnique;
    }

    private struct Entry
    {
        public int Place;
        public int Row;
    }

    /// <summary>
    /// The rows of each key side by side, in their order: scattered into partitions of neighbouring keys first, each of which
    /// then has places and rows of its own to fill.
    /// </summary>
    private void Group<T>(T* keys, ulong* valid, int length, int threads) where T : unmanaged, IBinaryInteger<T>
    {
        int partitions = length <= 2 * ChunkRows ? 1 : (int)BitOperations.RoundUpToPowerOf2((uint)Math.Min(256, length / ChunkRows));
        int shift = Math.Max(0, 32 - BitOperations.LeadingZeroCount((uint)_range) - BitOperations.Log2((uint)partitions)), chunks = Chunks(length), stride = Math.Max(16, partitions);
        T least = T.CreateTruncating(_least);
        int* places = _places;
        _rows = (int*)NativeMemoryPool.Alloc(Math.Max(1, Rows) * (long)sizeof(int));
        Entry* entries = null;
        int* counts = null;
        try
        {
            entries = (Entry*)NativeMemoryPool.Alloc(Math.Max(1, Rows) * (long)sizeof(Entry));
            counts = (int*)NativeMemoryPool.Alloc((long)chunks * stride * sizeof(int));
            int* own = counts;
            Entry* to = entries;
            WorkGroup.For(0, chunks, threads, c =>
            {
                int* count = own + (long)c * stride;
                new Span<int>(count, partitions).Clear();
                for (int i = c * ChunkRows, end = (int)Math.Min(length, (long)i + ChunkRows); i < end; i++)
                {
                    if (Has(valid, i)) count[uint.CreateTruncating(keys[i] - least) >> shift]++;
                }
            });
            int[] starts = new int[partitions + 1];
            int at = 0;
            for (int p = 0; p < partitions; p++)
            {
                starts[p] = at;
                for (int c = 0; c < chunks; c++)
                {
                    ref int count = ref counts[(long)c * stride + p];
                    (count, at) = (at, at + count);
                }
            }
            starts[partitions] = at;
            WorkGroup.For(0, chunks, threads, c =>
            {
                int* next = own + (long)c * stride;
                for (int i = c * ChunkRows, end = (int)Math.Min(length, (long)i + ChunkRows); i < end; i++)
                {
                    if (!Has(valid, i)) continue;
                    int place = int.CreateTruncating(keys[i] - least);
                    to[next[place >> shift]++] = new() { Place = place, Row = i };
                }
            });
            int distinct = 0;
            places[0] = 0;
            places[_range + 1] = at;
            // The rows of a place are put where the one behind it points, which ends at their end: where its own start.
            WorkGroup.For(0, partitions, threads, p =>
            {
                long low = Math.Min((long)p << shift, _range), high = p == partitions - 1 ? _range : Math.Min((p + 1L) << shift, _range);
                int* behind = places + 1;
                new Span<int>(behind + low, (int)(high - low)).Clear();
                for (int e = starts[p]; e < starts[p + 1]; e++) behind[to[e].Place]++;
                int next = starts[p], keysHere = 0;
                for (long k = low; k < high; k++)
                {
                    int count = behind[k];
                    behind[k] = next;
                    next += count;
                    keysHere += JoinKeys.One(count != 0);
                }
                for (int e = starts[p]; e < starts[p + 1]; e++) _rows[behind[to[e].Place]++] = to[e].Row;
                Interlocked.Add(ref distinct, keysHere);
            });
            Distinct = distinct;
        }
        finally
        {
            NativeMemoryPool.Free(entries);
            NativeMemoryPool.Free(counts);
        }
    }

    /// <summary>As <see cref="JoinTable.Find"/>, of flat <paramref name="keys"/>; rows that are null or not <paramref name="wanted"/> count 0.</summary>
    public void Find(in ColumnBlock keys, ReadOnlySpan<ulong> wanted, int* firsts, int* counts)
    {
        int length = keys.Length;
        if (keys.Storage == StorageType.Null)
        {
            new Span<int>(counts, length).Clear();
            return;
        }
        switch (_size)
        {
            case 1: Find((byte*)keys.Values, length, firsts, counts); break;
            case 2: Find((ushort*)keys.Values, length, firsts, counts); break;
            case 4: Find((uint*)keys.Values, length, firsts, counts); break;
            default: Find((ulong*)keys.Values, length, firsts, counts); break;
        }
        // What a null row holds was looked for too.
        if (keys.Valid == null && wanted.IsEmpty) return;
        for (int w = 0; w < Masks.Words(length); w++)
        {
            ulong word = (wanted.IsEmpty ? ulong.MaxValue : wanted[w]) & (keys.Valid == null ? ulong.MaxValue : keys.Valid[w]);
            if (word == ulong.MaxValue) continue;
            for (int i = w << 6, end = Math.Min(length, i + 64); i < end; i++) counts[i] &= -(int)(word >> (i & 63) & 1);
        }
    }

    private void Find<T>(T* keys, int length, int* firsts, int* counts) where T : unmanaged, IBinaryInteger<T>
    {
        T least = T.CreateTruncating(_least);
        int* places = _places;
        ulong none = (ulong)_range; // the place no key has
        if (IsUnique)
        {
            for (int i = 0; i < length; i++)
            {
                int row = places[Math.Min(ulong.CreateTruncating(keys[i] - least), none)];
                firsts[i] = row;
                counts[i] = row >>> 31 ^ 1;
            }
            return;
        }
        for (int i = 0; i < length; i++)
        {
            int* place = places + Math.Min(ulong.CreateTruncating(keys[i] - least), none);
            int start = *place;
            firsts[i] = start;
            counts[i] = place[1] - start;
        }
    }

    /// <summary>As <see cref="JoinTable.KeysWithSeveralRows"/>, of the keys at some of the places; they are not unique.</summary>
    public int KeysWithSeveralRows(int from, int to, int* firsts, int* counts)
    {
        int keys = 0;
        for (int k = from; k < to; k++)
        {
            int start = _places[k], count = _places[k + 1] - start;
            (firsts[keys], counts[keys]) = (start, count);
            keys += JoinKeys.One(count > 1);
        }
        return keys;
    }

    /// <summary>As <see cref="JoinTable.Marked"/>, of keys that are not unique.</summary>
    public void Marked(byte* marks, int* rowsOfKeys, Span<ulong> rows)
    {
        for (int k = 0; k < _range; k++)
        {
            int start = _places[k], end = _places[k + 1];
            if (start == end || marks[start] == 0) continue;
            for (int r = start; r < end; r++) rows[rowsOfKeys[r] >> 6] |= 1UL << (rowsOfKeys[r] & 63);
        }
    }

    /// <summary>The bytes it holds.</summary>
    public long Bytes => NativeMemoryPool.HeldBy(_places) + NativeMemoryPool.HeldBy(_rows);

    public void Dispose()
    {
        NativeMemoryPool.Free(_places);
        NativeMemoryPool.Free(_rows);
        _places = null;
        _rows = null;
    }
}
