using System.Numerics;
using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Sazanami.Joining;

/// <summary>On which side of a value the nearest one is looked for.</summary>
internal enum NearestSide
{
    /// <summary>The greatest value not above it; of equal ones the last that came.</summary>
    Below,

    /// <summary>The least value not below it; of equal ones the first that came.</summary>
    Above,

    /// <summary>The value at the least distance, the greater one of two at the same; of equal ones the last that came.</summary>
    Either,
}

/// <summary>Which row is the nearest (<see cref="NearestRows"/>).</summary>
/// <param name="Side">Where it lies.</param>
/// <param name="AllowEqual">Whether an equal value is one to choose.</param>
/// <param name="Within">How far away it may be, in the units the values are stored in: null as far as it likes. Of whole numbers and decimals.</param>
/// <param name="WithinFloating">The same of floating-point numbers.</param>
internal readonly record struct NearestRule(NearestSide Side, bool AllowEqual = true, UInt128? Within = null, double? WithinFloating = null);

/// <summary>
/// The rows of an as-of join's build side: for a row of the other side the one of its key whose value (a time, say) is
/// nearest to its own. Built once, by several threads, then read by any number (<see cref="Find"/>).
/// </summary>
/// <remarks>
/// A <see cref="JoinTable"/> has the rows of each key side by side; here they are in the order of their values, which lie
/// beside them as numbers that sort as they do, one behind another. A search is a halving of a key's numbers, a few rows
/// at a time and without a branch. Rows that come ascending within their key, as those of a time series do, are seen to and
/// not sorted. Without a key there is no table either. A row with a null key or value is not among them.
/// </remarks>
internal sealed unsafe class NearestRows : IDisposable
{
    /// <summary>The rows a thread takes at a time (whole mask words).</summary>
    private const int ChunkRows = 65536;

    /// <summary>The rows searched for side by side.</summary>
    private const int Step = 256;

    /// <summary>The rows of a key from which more than one thread sorts them.</summary>
    private const int ManyRows = 1 << 17;

    private readonly NearestRule _rule;
    private readonly StorageType _storage;
    private ulong* _valid; // the rows with a key and a value, where some have none: read by the table
    private void* _on; // by place: ulong, or UInt128 of decimals
    private int* _rows; // by place; null: a place is a row
    private bool _ownsRows;

    /// <param name="keys">How the keys are compared, nulls matching nothing; null: there is no key, and each row may be the nearest of any.</param>
    /// <param name="columns">The key columns: flat blocks that must stay as they are while this is used.</param>
    /// <param name="on">The values: a flat block of numbers (or dates, or times).</param>
    /// <param name="rule">Which row is the nearest.</param>
    /// <param name="threads">The threads that build it, at most.</param>
    public NearestRows(JoinKeys? keys, ReadOnlySpan<ColumnBlock> columns, in ColumnBlock on, NearestRule rule, int threads)
    {
        if (keys?.NullsEqual == true) throw new ArgumentException("A null key is no row's nearest.", nameof(keys));
        if (!CanSearch(on.Storage) || on.Encoding != BlockEncoding.Flat) throw new ArgumentException($"No nearest one of {on.Storage} values.", nameof(on));
        (_rule, _storage) = (rule, on.Storage);
        if (on.Storage == StorageType.Null || on.Length == 0) return;
        if (on.Length <= ChunkRows) threads = 1;
        try
        {
            if (keys is null)
            {
                Rows = on.Length;
                if (on.Valid != null)
                {
                    _ownsRows = true;
                    _rows = Allocate<int>(on.Length);
                    Rows = SetRows(on.ValidWords, on.Length, _rows);
                }
            }
            else
            {
                Table = new(keys, With(columns, on), on.Length, threads);
                Rows = Table.Rows;
                _rows = Table.IsUnique ? null : Table.RowsOfKeys;
            }
            if (Rows == 0) return;
            if (_storage == StorageType.Int128) Build<UInt128>(on, threads);
            else Build<ulong>(on, threads);
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    /// <summary>Whether the values of such blocks are searched.</summary>
    public static bool CanSearch(StorageType storage) => storage is StorageType.Null or StorageType.Int128 || OrderedPrefix.HasValue(storage);

    /// <summary>The rows by their key; null without one, or without a row that has a value. Its <see cref="JoinTable.RowsOfKeys"/> are in the order of their values.</summary>
    public JoinTable? Table { get; private set; }

    /// <summary>The rows there are to be found.</summary>
    public int Rows { get; }

    private static T* Allocate<T>(long count) where T : unmanaged => (T*)NativeMemoryPool.Alloc(Math.Max(1, count) * sizeof(T));

    // The rows set in a mask, in order; how many they are.
    private static int SetRows(ReadOnlySpan<ulong> mask, int length, int* rows)
    {
        int count = 0;
        for (int w = 0; w < Masks.Words(length); w++)
        {
            for (ulong word = mask[w]; word != 0; word &= word - 1) rows[count++] = (w << 6) + BitOperations.TrailingZeroCount(word);
        }
        return count;
    }

    // The key columns, a row without a value as one without a key.
    private ColumnBlock[] With(ReadOnlySpan<ColumnBlock> columns, in ColumnBlock on)
    {
        ColumnBlock[] keys = [.. columns];
        if (on.Valid == null || keys[0].Storage == StorageType.Null) return keys;
        int words = Masks.Words(on.Length);
        _valid = Allocate<ulong>(words);
        on.ValidWords.CopyTo(new(_valid, words));
        if (keys[0].Valid != null) Masks.And(new(_valid, words), keys[0].ValidWords);
        keys[0].Valid = _valid;
        return keys;
    }

    private static void Chunks(int rows, int threads, Action<int, int> body) =>
        WorkGroup.For(0, (int)(((long)rows + ChunkRows - 1) / ChunkRows), threads, c => body(c * ChunkRows, (int)Math.Min(rows, (c + 1L) * ChunkRows)));

    // ---------------------------------------------------------------------------------------------------------------
    // Building

    private void Build<T>(ColumnBlock on, int threads) where T : unmanaged, IBinaryInteger<T>, IUnsignedNumber<T>
    {
        // Where a place is a row, those without a key have theirs too, which no one looks at.
        int places = _rows == null ? on.Length : Rows, size = StorageTypes.Size(on.Storage);
        T* numbers = Allocate<T>(places);
        _on = numbers;
        int* rows = _rows;
        on.Valid = null; // the rows have values
        Chunks(places, threads, (start, end) =>
        {
            using BlockScratch scratch = new();
            ColumnBlock some = on;
            if (rows == null)
            {
                some.Values = (byte*)on.Values + (long)start * size;
                some.Length = end - start;
            }
            else some = BlockKernels.Take(on, rows + start, end - start, nullRows: false, scratch);
            Numbers(some, numbers + start);
        });
        if (Table is not { } table)
        {
            if (IsAscending(numbers, Rows, threads)) return;
            if (rows == null)
            {
                // They are to leave their places.
                _ownsRows = true;
                _rows = Allocate<int>(Rows);
                for (int i = 0; i < Rows; i++) _rows[i] = i;
            }
            Sort(numbers, 0, Rows, threads);
            return;
        }
        if (rows == null) return; // one row each
        List<(int First, int Count)> large = [];
        WorkGroup.For(0, table.KeyChunks, threads, chunk => SortKeys(table, chunk, numbers, large));
        foreach (var (first, count) in large) Sort(numbers, first, count, threads);
    }

    // The rows of each key of a chunk; those of keys with very many are left to all threads, one key after another.
    [SkipLocalsInit] // 32 KB a chunk of as many keys, written before it is read
    private void SortKeys<T>(JoinTable table, int chunk, T* numbers, List<(int First, int Count)> large) where T : unmanaged, IBinaryInteger<T>
    {
        int* firsts = stackalloc int[2 * JoinTable.KeysOfChunk], counts = firsts + JoinTable.KeysOfChunk;
        int keys = table.KeysWithSeveralRows(chunk, firsts, counts);
        for (int k = 0; k < keys; k++)
        {
            if (IsAscending(numbers + firsts[k], counts[k], 1)) continue;
            if (counts[k] < ManyRows) Sort(numbers, firsts[k], counts[k], 1);
            else lock (large) large.Add((firsts[k], counts[k]));
        }
    }

    /// <summary>Numbers that sort as the values do, a NaN above all others, and are as far apart as they are (but those of floating-point numbers).</summary>
    internal static void Numbers<T>(in ColumnBlock values, T* numbers) where T : unmanaged
    {
        if (typeof(T) == typeof(ulong))
        {
            OrderedPrefix.Write(values, new SortKey(), new Span<ulong>(numbers, values.Length));
            return;
        }
        var target = (UInt128*)numbers;
        var source = (Int128*)values.Values;
        for (int i = 0; i < values.Length; i++) target[i] = (UInt128)source[i] ^ UInt128.One << 127;
    }

    private static bool IsAscending<T>(T* numbers, int count, int threads) where T : unmanaged, IBinaryInteger<T>
    {
        if (count <= ChunkRows) return IsSorted(0, count);
        bool sorted = true;
        Chunks(count, threads, (start, end) =>
        {
            if (Volatile.Read(ref sorted) && !IsSorted(start, end)) Volatile.Write(ref sorted, false);
        });
        return sorted;

        bool IsSorted(int start, int end)
        {
            int at = Math.Max(1, start);
            while (at < end)
            {
                // Some at a time without a look at each; rows out of order are found soon.
                int stop = Math.Min(end, at + 1024), wrong = 0;
                for (; at < stop; at++) wrong += JoinKeys.One(numbers[at] < numbers[at - 1]);
                if (wrong > 0) return false;
            }
            return true;
        }
    }

    // The rows of a key by their numbers, equal ones as they came.
    private void Sort<T>(T* numbers, int first, int count, int threads) where T : unmanaged, IBinaryInteger<T>
    {
        if (_rows == null) throw new InvalidOperationException("Rows out of order have places of their own.");
        T* on = numbers + first;
        int* rows = _rows + first;
        if (typeof(T) == typeof(ulong) && count >= ManyRows)
        {
            SortMany((ulong*)on, rows, count, threads);
            return;
        }
        new Span<T>(on, count).Sort(new Span<int>(rows, count));
        // The sort is not stable; but a key's rows came by their number.
        for (int start = 0; start < count;)
        {
            int end = start + 1;
            while (end < count && on[end] == on[start]) end++;
            if (end - start > 1) new Span<int>(rows + start, end - start).Sort();
            start = end;
        }
    }

    private static void SortMany(ulong* on, int* rows, int count, int threads)
    {
        ulong* numbers = Allocate<ulong>(count);
        int* order = Allocate<int>(count), were = Allocate<int>(count);
        try
        {
            ulong least = ulong.MaxValue, greatest = 0;
            for (int i = 0; i < count; i++) (least, greatest) = (Math.Min(least, on[i]), Math.Max(greatest, on[i]));
            Chunks(count, threads, (start, end) =>
            {
                for (int i = start; i < end; i++) (numbers[i], were[i]) = (on[i] - least, rows[i]);
            });
            RowSort.Order(new Span<ulong>(numbers, count), 64 - BitOperations.LeadingZeroCount(greatest - least), new Span<int>(order, count), threads);
            // The numbers are lost to the sort: taken again from where they were.
            Chunks(count, threads, (start, end) =>
            {
                for (int i = start; i < end; i++) numbers[i] = on[order[i]];
            });
            Chunks(count, threads, (start, end) =>
            {
                for (int i = start; i < end; i++) (on[i], rows[i]) = (numbers[i], were[order[i]]);
            });
        }
        finally
        {
            NativeMemoryPool.Free(numbers);
            NativeMemoryPool.Free(order);
            NativeMemoryPool.Free(were);
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Searching

    /// <summary>
    /// For each of <paramref name="length"/> rows whether there is a nearest one (<paramref name="counts"/>: 1, else 0), and which row it is
    /// (<paramref name="found"/>, where there is one).
    /// </summary>
    /// <param name="columns">The key columns, of the build side's types.</param>
    /// <param name="on">The values, of the build side's type.</param>
    /// <param name="length">The rows.</param>
    /// <param name="wanted">The rows to look for, as a mask (empty: all); the others count 0.</param>
    /// <param name="memory">The calling thread's.</param>
    /// <param name="scratch">Memory for the search.</param>
    /// <param name="found">As many as rows.</param>
    /// <param name="counts">As many as rows.</param>
    public void Find(ReadOnlySpan<ColumnBlock> columns, in ColumnBlock on, int length, ReadOnlySpan<ulong> wanted, ref JoinTable.Memory memory, BlockScratch scratch, int* found, int* counts)
    {
        if (Rows == 0 || length == 0 || on.Storage == StorageType.Null)
        {
            new Span<int>(counts, length).Clear();
            return;
        }
        if (Table is not null) Table.Find(columns, length, wanted, ref memory, scratch, found, counts);
        else
        {
            new Span<int>(found, length).Clear();
            new Span<int>(counts, length).Fill(Rows);
            if (!wanted.IsEmpty) Leave(counts, wanted, length);
        }
        ColumnBlock values = BlockKernels.Flatten(on, _storage, scratch);
        if (values.Valid != null) Leave(counts, values.ValidWords, length);
        if (_storage == StorageType.Int128) Nearest<UInt128, Whole<UInt128>>(new(_rule.Within ?? UInt128.MaxValue), _rule.Within is not null);
        else if (_storage is StorageType.Float16 or StorageType.Float32 or StorageType.Float64) Nearest<ulong, Floating>(new(_rule.WithinFloating ?? 0), _rule.WithinFloating is not null);
        else Nearest<ulong, Whole<ulong>>(new(_rule.Within is { } within ? ulong.CreateSaturating(within) : 0), _rule.Within is not null);

        void Nearest<T, TMeasure>(TMeasure measure, bool limited) where T : unmanaged, IBinaryInteger<T>, IUnsignedNumber<T> where TMeasure : struct, IMeasure<T>
        {
            T* want = scratch.RentPointer<T>(length);
            Numbers(values, want);
            Choose((T*)_on, want, found, counts, length, measure, limited, scratch);
            if (_rows == null) return;
            for (int i = 0; i < length; i++) found[i] = _rows[found[i]];
        }

        // The rows not set in the mask count 0.
        static void Leave(int* counts, ReadOnlySpan<ulong> mask, int length)
        {
            for (int i = 0; i < length; i++) counts[i] &= -(int)(mask[i >> 6] >> (i & 63) & 1);
        }
    }

    // From where the numbers of each row's key start and how many they are: the place of the nearest, and 1; or place 0, and 0.
    private void Choose<T, TMeasure>(T* on, T* want, int* places, int* counts, int length, TMeasure measure, bool limited, BlockScratch scratch)
        where T : unmanaged, IBinaryInteger<T>
        where TMeasure : struct, IMeasure<T>
    {
        int* behind = scratch.RentPointer<int>(length);
        // The first place behind those below (or equal).
        if (_rule.AllowEqual == (_rule.Side == NearestSide.Above)) Behind<T, Less<T>>(on, want, places, counts, behind, length);
        else Behind<T, LessOrEqual<T>>(on, want, places, counts, behind, length);
        switch (_rule.Side)
        {
            case NearestSide.Below:
                for (int i = 0; i < length; i++)
                {
                    int has = JoinKeys.One(counts[i] != 0) & JoinKeys.One(behind[i] > places[i]);
                    (places[i], counts[i]) = ((behind[i] - 1) & -has, has);
                }
                break;
            case NearestSide.Above:
                for (int i = 0; i < length; i++)
                {
                    int has = JoinKeys.One(behind[i] - places[i] < counts[i]) & JoinKeys.One(counts[i] != 0);
                    (places[i], counts[i]) = (behind[i] & -has, has);
                }
                break;
            default:
                for (int i = 0; i < length; i++) (places[i], counts[i]) = Either(on, want[i], places[i], counts[i], behind[i], measure);
                break;
        }
        if (!limited) return;
        for (int i = 0; i < length; i++)
        {
            counts[i] &= JoinKeys.One(measure.IsWithin(on[places[i]], want[i]));
            places[i] &= -counts[i];
        }
    }

    // `behind`: the first place above the value where an equal one may be chosen, else the first one not below it.
    private (int Place, int Has) Either<T, TMeasure>(T* on, T want, int first, int count, int behind, TMeasure measure) where T : unmanaged, IBinaryInteger<T> where TMeasure : struct, IMeasure<T>
    {
        if (count == 0) return (0, 0);
        int end = first + count, below = behind - 1, above = behind;
        if (!_rule.AllowEqual && above < end && on[above] == want) above = After(above, want);
        if (above == end) return below < first ? (0, 0) : (below, 1);
        return below >= first && !measure.IsNoFarther(on[above], on[below], want) ? (below, 1) : (After(above, on[above]) - 1, 1);

        // The place behind the last of those equal to the one at `place`.
        int After(int place, T value)
        {
            int low = place, high = end; // on[low] is equal, on[high] is not
            for (int step = 1; low + step < high; step <<= 1)
            {
                if (on[low + step] == value) low += step;
                else high = low + step;
            }
            while (high - low > 1)
            {
                int middle = low + (high - low >> 1);
                if (on[middle] == value) low = middle; else high = middle;
            }
            return high;
        }
    }

    internal interface IBelow<T>
    {
        static abstract bool Is(T number, T want);
    }

    internal readonly struct Less<T> : IBelow<T> where T : IBinaryInteger<T>
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static bool Is(T number, T want) => number < want;
    }

    internal readonly struct LessOrEqual<T> : IBelow<T> where T : IBinaryInteger<T>
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static bool Is(T number, T want) => number <= want;
    }

    /// <summary>For each row the first place of its key's whose number is not below its own: the end of them where all are.</summary>
    [SkipLocalsInit] // 1 KB a block of rows, written before it is read
    private static void Behind<T, TBelow>(T* on, T* want, int* firsts, int* counts, int* behind, int length) where T : unmanaged, IBinaryInteger<T> where TBelow : struct, IBelow<T>
    {
        // Rows of one key that ascend: each starts where the one before it ended. (Of one key in any order that costs twice the halving.)
        int following = 0, looked = Math.Min(length, 64);
        for (int i = 1; i < looked; i++) following += JoinKeys.One(firsts[i] == firsts[i - 1]) & JoinKeys.One(want[i] >= want[i - 1]);
        if (following > looked / 2)
        {
            Follow<T, TBelow>(on, want, firsts, counts, behind, length);
            return;
        }
        int* left = stackalloc int[Step];
        for (int start = 0; start < length; start += Step)
        {
            int some = Math.Min(Step, length - start), most = 0;
            int* first = behind + start;
            T* wanted = want + start;
            for (int i = 0; i < some; i++)
            {
                left[i] = counts[start + i];
                first[i] = firsts[start + i] & -JoinKeys.One(left[i] != 0); // else any place: it is read
                most = Math.Max(most, left[i]);
            }
            for (; most > 1; most -= most >> 1)
            {
                for (int i = 0; i < some; i++)
                {
                    int half = left[i] >> 1, middle = first[i] + half;
                    first[i] = TBelow.Is(on[middle], wanted[i]) ? middle : first[i];
                    left[i] -= half;
                }
            }
            for (int i = 0; i < some; i++) first[i] += JoinKeys.One(TBelow.Is(on[first[i]], wanted[i]));
        }
    }

    private static void Follow<T, TBelow>(T* on, T* want, int* firsts, int* counts, int* behind, int length) where T : unmanaged, IBinaryInteger<T> where TBelow : struct, IBelow<T>
    {
        int key = -1, place = 0;
        T before = T.Zero;
        for (int i = 0; i < length; i++)
        {
            if (counts[i] == 0)
            {
                behind[i] = 0;
                continue;
            }
            int first = firsts[i], end = first + counts[i], low = first;
            T wanted = want[i];
            if (first == key && wanted >= before)
            {
                // All before `place` are below: then steps of twice the length, until one is not.
                low = place;
                int step = 1;
                while (low + step <= end && TBelow.Is(on[low + step - 1], wanted))
                {
                    low += step;
                    step <<= 1;
                }
                end = Math.Min(end, low + step - 1);
            }
            while (low < end)
            {
                int middle = low + (end - low >> 1);
                if (TBelow.Is(on[middle], wanted)) low = middle + 1; else end = middle;
            }
            (key, before, place, behind[i]) = (first, wanted, low, low);
        }
    }

    /// <summary>How far numbers are from one another.</summary>
    private interface IMeasure<T>
    {
        /// <summary>Whether <paramref name="above"/> is as near as <paramref name="below"/>, or nearer: numbers on both sides of <paramref name="want"/>.</summary>
        bool IsNoFarther(T above, T below, T want);

        bool IsWithin(T number, T want);
    }

    private readonly struct Whole<T>(T within) : IMeasure<T> where T : IBinaryInteger<T>
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool IsNoFarther(T above, T below, T want) => above - want <= want - below;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool IsWithin(T number, T want) => (number > want ? number - want : want - number) <= within;
    }

    private readonly struct Floating(double within) : IMeasure<ulong>
    {
        public bool IsNoFarther(ulong above, ulong below, ulong want) => Distance(above, want) <= Distance(below, want);

        public bool IsWithin(ulong number, ulong want) => Distance(number, want) <= within;

        // From a NaN to a number, as from an infinity to one: farther than any other.
        private static double Distance(ulong a, ulong b)
        {
            if (a == b) return 0;
            double apart = Math.Abs(Value(a) - Value(b));
            return double.IsNaN(apart) ? double.PositiveInfinity : apart;
        }

        private static double Value(ulong image) => OrderedPrefix.Value(image, StorageType.Float64, descending: false).FloatValue;
    }

    public void Dispose()
    {
        Table?.Dispose();
        if (_ownsRows) NativeMemoryPool.Free(_rows);
        NativeMemoryPool.Free(_on);
        NativeMemoryPool.Free(_valid);
        _rows = null;
        _on = null;
        _valid = null;
    }
}
