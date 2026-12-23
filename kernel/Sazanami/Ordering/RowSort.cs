using System.Buffers.Binary;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Grouping;

namespace Kaminari.Sazanami.Ordering;

/// <summary>
/// The order of rows by several keys, ties as they came: every key becomes a whole number that sorts as it does, the numbers
/// of a row are packed into one of 64 bits, and those are sorted by their digits. Values are compared only where the
/// number does not hold all of a row's keys (long strings, keys of many bits).
/// </summary>
/// <remarks>
/// A key takes the bits its values need between the least and the greatest; strings first lose the bytes all of them begin with, and long
/// ones that are few become their ranks. The first key that does not fit, or whose values are longer than a number, gives its upper bits, and the ones behind it none. Many rows are cut into parts by bounds drawn from a sample, each
/// sorted by one thread in its cache. Which rows come first when only some are asked for is known once the parts before
/// theirs are counted: the others are not sorted.
/// </remarks>
internal static unsafe class RowSort
{
    /// <summary>The rows a thread takes at a time, and from which more than one is worth it.</summary>
    private const int ChunkRows = 65536;

    /// <summary>The parts of many rows: as many as a thread can write to side by side.</summary>
    private const int PartBits = 8, Parts = 1 << PartBits;

    /// <summary>Below this many rows of a part comparing words is faster than counting digits.</summary>
    private const int FewRows = 128;

    /// <summary>The most distinct strings that become ranks, and the rows at the start that tell whether there may be so few.</summary>
    private const int MostRanks = 4096, ProbedRows = 2048;

    /// <summary>The longest strings that become ranks: the distinct ones are copied, a chunk of rows by each thread before it knows that they are many.</summary>
    private const int LongestRanked = 128;

    /// <summary>
    /// Writes the numbers of the rows of <paramref name="keys"/>, all of one length, in the order of <paramref name="orders"/> to
    /// <paramref name="order"/>: as many as it has places, the first of them. Returns whether they are in order as they come (the
    /// numbers then count up).
    /// </summary>
    /// <exception cref="NotSupportedException">A key's values have no order here (dictionaries are to be looked up first).</exception>
    public static bool Order(ReadOnlySpan<IArrowArray> keys, ReadOnlySpan<SortKey> orders, int rows, Span<int> order, int threads)
    {
        if (keys.Length != orders.Length) throw new ArgumentException("Every key needs its order.", nameof(orders));
        if (order.Length > rows) throw new ArgumentException($"{order.Length} places for {rows} rows.", nameof(order));
        if (order.IsEmpty) return true;
        fixed (int* target = order) return Order(keys, 0, orders, rows, target, order.Length, null, threads);
    }

    /// <summary>
    /// The rows of <paramref name="keys"/> in partitions: those equal in the first <paramref name="partitionBy"/> keys come together, the
    /// partitions in any order, each in that of the other keys, ties as they came. <paramref name="breaks"/> says of each place what
    /// begins there (<see cref="NewPeer"/>, <see cref="NewPartition"/>, or 0: the row is tied with the one before). Returns whether the
    /// rows came so.
    /// </summary>
    /// <exception cref="NotSupportedException">A key's values have no order here (dictionaries are to be looked up first).</exception>
    public static bool Partition(ReadOnlySpan<IArrowArray> keys, int partitionBy, ReadOnlySpan<SortKey> orders, int rows, Span<int> order, Span<byte> breaks, int threads)
    {
        if (keys.Length != orders.Length) throw new ArgumentException("Every key needs its order.", nameof(orders));
        if ((uint)partitionBy > (uint)keys.Length) throw new ArgumentOutOfRangeException(nameof(partitionBy));
        if (order.Length != rows || breaks.Length != rows) throw new ArgumentException($"{order.Length} places and {breaks.Length} breaks for {rows} rows.", nameof(order));
        if (rows == 0) return true;
        fixed (int* target = order)
        fixed (byte* begins = breaks) return Order(keys, partitionBy, orders, rows, target, rows, begins, threads);
    }

    /// <summary>What <see cref="Partition"/> says of a place whose row is not tied with the one before, in the same partition.</summary>
    public const byte NewPeer = 1;

    /// <summary>And of one where a partition begins, and its first peers with it.</summary>
    public const byte NewPartition = 3;

    // `breaks` null: nobody asks for them, and `partitionBy` is 0.
    private static bool Order(ReadOnlySpan<IArrowArray> keys, int partitionBy, ReadOnlySpan<SortKey> orders, int rows, int* target, int wanted, byte* breaks, int threads)
    {
        threads = rows < 2 * ChunkRows ? 1 : threads;
        // A column of nulls alone orders nothing.
        partitionBy -= keys[..partitionBy].ToArray().Count(static k => k.Data.DataType is NullType);
        var some = keys.ToArray().Zip(orders.ToArray()).Where(static k => k.First.Data.DataType is not NullType).ToArray();
        keys = (IArrowArray[])[.. some.Select(static k => k.First)];
        orders = (SortKey[])[.. some.Select(static k => k.Second)];
        using NativeArray<ulong> words = new(rows);
        ulong* packed = words.Pointer;
        int rowBits = 32 - BitOperations.LeadingZeroCount((uint)(rows - 1));
        int bits = Pack(keys, partitionBy, orders, rows, packed, 0, threads, out int told, out int orderBits);
        // Partitions may come in any order: numbered, they take few bits, and leave room for the keys behind them.
        if (told < keys.Length && partitionBy > 0 && (told < partitionBy || bits - orderBits > rowBits) && Numbered(keys[..partitionBy], rows, packed, threads) is { } numbers)
        {
            keys = keys[partitionBy..];
            orders = orders[partitionBy..];
            partitionBy = 0;
            bits = Pack(keys, 0, orders, rows, packed, numbers, threads, out told, out _);
            orderBits = bits - numbers;
        }
        bool whole = told == keys.Length;
        Breaks begins = new(breaks, orderBits, Math.Max(0, partitionBy - told));
        if (IsAscending(packed, rows, strictly: !whole, threads))
        {
            for (int i = 0; i < wanted; i++) target[i] = i;
            if (!begins.Wanted) return true;
            begins.First();
            Each(rows, threads, (start, end) =>
            {
                for (int i = Math.Max(1, start); i < end; i++) begins.Write(i, packed[i - 1] ^ packed[i]);
            });
            return true;
        }
        Ties? ties = whole ? null : new(ArrowOrder.Columns([.. keys[told..].ToArray().Select(static k => new OrderColumn(k))]), [.. orders[told..]]);
        if (bits + rowBits <= 64) Sort<OneWord>(packed, rows, bits, rowBits, target, wanted, ties, begins, threads);
        else Sort<WordAndRow>(packed, rows, bits, rowBits, target, wanted, ties, begins, threads);
        return false;
    }

    /// <summary>Where what begins at each place is written, if someone asks.</summary>
    /// <param name="at">By place; null: no one does.</param>
    /// <param name="orderBits">The lower bits of a word that say nothing of the partition.</param>
    /// <param name="tied">How many of the keys that tied rows are compared by are still the partition's.</param>
    private readonly struct Breaks(byte* at, int orderBits, int tied)
    {
        public bool Wanted => at != null;

        public void First() => *at = NewPartition;

        /// <summary>By the bits in which the word of a row differs from that of the one before.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Write(int place, ulong differ) => at[place] = differ == 0 ? (byte)0 : orderBits < 64 && differ >> orderBits != 0 ? NewPartition : NewPeer;

        /// <summary>By the first key that two rows of one word differ in.</summary>
        public void Write(int place, int key) => at[place] = key < 0 ? (byte)0 : key < tied ? NewPartition : NewPeer;
    }

    /// <summary>
    /// The rows' partitions as numbers in the upper bits of their words, as many bits as are returned; null, and the words as they were,
    /// where most rows seem to be one alone.
    /// </summary>
    private static int? Numbered(ReadOnlySpan<IArrowArray> keys, int rows, ulong* words, int threads)
    {
        using NativeArray<int> ids = new(rows);
        if (Distinct([.. keys], rows, ids.Pointer, int.MaxValue, threads) is not { } rowOf) return null;
        int bits = 32 - BitOperations.LeadingZeroCount((uint)(rowOf.Count - 1));
        int* idOf = ids.Pointer;
        Each(rows, threads, (start, end) =>
        {
            for (int i = start; i < end; i++) words[i] = bits == 0 ? 0 : (ulong)idOf[i] << (64 - bits);
        });
        return bits;
    }

    /// <summary>
    /// The same of rows that have one number each already, of <paramref name="bits"/> bits at most: <paramref name="order"/> takes the
    /// numbers of all of them. The numbers are lost.
    /// </summary>
    public static bool Order(Span<ulong> numbers, int bits, Span<int> order, int threads)
    {
        int rows = numbers.Length;
        if (order.Length != rows) throw new ArgumentException($"{order.Length} places for {rows} rows.", nameof(order));
        if (rows == 0) return true;
        threads = rows < 2 * ChunkRows ? 1 : threads;
        fixed (ulong* words = numbers)
        fixed (int* target = order)
        {
            if (IsAscending(words, rows, strictly: false, threads))
            {
                for (int i = 0; i < rows; i++) target[i] = i;
                return true;
            }
            int rowBits = 32 - BitOperations.LeadingZeroCount((uint)(rows - 1));
            if (bits + rowBits <= 64) Sort<OneWord>(words, rows, bits, rowBits, target, rows, null, default, threads);
            else Sort<WordAndRow>(words, rows, bits, rowBits, target, rows, null, default, threads);
            return false;
        }
    }

    // Whether no word is below the one before it, nor equal to it where equal ones do not say all. Most rows out of order are found at once.
    private static bool IsAscending(ulong* words, int rows, bool strictly, int threads)
    {
        bool broken = false;
        Each(rows, threads, (start, end) =>
        {
            if (Volatile.Read(ref broken)) return;
            for (int i = Math.Max(1, start); i < end; i++)
            {
                if (words[i - 1] < words[i] || !strictly && words[i - 1] == words[i]) continue;
                Volatile.Write(ref broken, true);
                return;
            }
        });
        return !broken;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Keys as numbers

    /// <summary>
    /// The keys of each row in one number of so many bits, behind the <paramref name="used"/> upper ones it has already;
    /// <paramref name="told"/>: how many of the first keys are equal where those are; <paramref name="orderBits"/>: how many of the bits are
    /// of keys behind the first <paramref name="partitionBy"/>.
    /// </summary>
    private static int Pack(ReadOnlySpan<IArrowArray> keys, int partitionBy, ReadOnlySpan<SortKey> orders, int rows, ulong* words, int used, int threads, out int told, out int orderBits)
    {
        if (used == 0) new Span<ulong>(words, rows).Clear();
        using NativeArray<ulong> images = new(rows);
        ulong* image = (ulong*)Unsafe.AsPointer(ref images.At(0));
        told = keys.Length;
        int ofPartition = -1;
        for (int k = 0; k < keys.Length; k++)
        {
            if (k == partitionBy) ofPartition = used;
            IArrowArray key = keys[k];
            SortKey direction = orders[k];
            bool all = Images(key, rows, image, threads, out ulong least, out ulong greatest, out int idle);
            bool nulls = key.NullCount > 0;
            if (nulls && greatest - least >> idle == ulong.MaxValue)
            {
                // No number is left for a null: half as many for the values.
                Each(rows, threads, (start, end) =>
                {
                    for (int i = start; i < end; i++) image[i] >>= 1;
                });
                (least, greatest, all) = (least >> 1, greatest >> 1, false);
            }
            // Their lowest bits, where they are the same for all, tell nothing: a short string's image ends in zeros.
            ulong range = greatest - least >> idle, above = nulls && direction.NullsFirst ? 1UL : 0, ofNull = direction.NullsFirst ? 0 : range + 1;
            int bits = 64 - BitOperations.LeadingZeroCount(range + (nulls ? 1UL : 0)), left = 64 - used, dropped = Math.Max(0, bits - left);
            if (bits == 0 && all) continue; // one value
            int shift = left - (bits - dropped);
            bool down = direction.Descending;
            Each(rows, threads, (start, end) =>
            {
                for (int i = start; i < end; i++)
                {
                    ulong value = ((down ? greatest - image[i] : image[i] - least) >> idle) + above;
                    if (nulls && key.IsNull(i)) value = ofNull;
                    words[i] |= value >> dropped << shift;
                }
            });
            used += bits - dropped;
            // Behind a key that is not all there no other one may count: its values are compared before theirs.
            if (!all || dropped > 0 || used == 64)
            {
                told = all && dropped == 0 ? k + 1 : k;
                break;
            }
        }
        // The upper bits hold them; moved down, so that a row's number has room below.
        int unused = 64 - used;
        if (used > 0 && unused > 0) Each(rows, threads, (start, end) =>
        {
            for (int i = start; i < end; i++) words[i] >>= unused;
        });
        orderBits = ofPartition < 0 ? 0 : used - ofPartition;
        return used;
    }

    /// <summary>Some rows of a key, which holds the key's memory until it is disposed.</summary>
    private static IArrowArray Slice(IArrowArray key, int start, int end) => ArrowArrayFactory.BuildArray(key.Data.SliceShared(start, end - start));

    private static void Each(int rows, int threads, Action<int, int> body) =>
        WorkGroup.For(0, (int)(((long)rows + ChunkRows - 1) / ChunkRows), threads, c => body(c * ChunkRows, (int)Math.Min(rows, (c + 1L) * ChunkRows)));

    /// <summary>Numbers that sort as the values of <paramref name="key"/> do, with the least and the greatest of them and how many of their lowest bits are the same in all (of rows without a value: any number, not counted); whether equal ones are equal values.</summary>
    private static bool Images(IArrowArray key, int rows, ulong* images, int threads, out ulong least, out ulong greatest, out int idle)
    {
        bool whole = true;
        IArrowType type = key.Data.DataType;
        if (key is BinaryViewArray or BinaryArray or LargeBinaryArray) whole = Bytes(key, rows, images, threads);
        else if (type is Decimal128Type) whole = Decimals(key, rows, images, threads);
        else
        {
            if (type is DictionaryType || !OrderedPrefix.CanImage(type)) throw new NotSupportedException($"Values of type {type.Name} have no order here.");
            whole = type is not FixedSizeBinaryType || type is Decimal32Type or Decimal64Type; // of bytes a prefix
            Each(rows, threads, (start, end) =>
            {
                using IArrowArray own = Slice(key, start, end);
                OrderedPrefix.Write(own, new(images + start, end - start));
            });
        }
        ulong low = ulong.MaxValue, high = 0, differ = 0;
        object merging = new();
        bool nulls = key.NullCount > 0;
        Each(rows, threads, (start, end) =>
        {
            ulong a = ulong.MaxValue, b = 0, set = 0, clear = 0;
            for (int i = start; i < end; i++)
            {
                if (nulls && key.IsNull(i)) continue;
                a = Math.Min(a, images[i]);
                b = Math.Max(b, images[i]);
                set |= images[i];
                clear |= ~images[i];
            }
            if (a > b) return; // nulls alone
            lock (merging) (low, high, differ) = (Math.Min(low, a), Math.Max(high, b), differ | set & clear | (high < low ? 0 : low ^ a));
        });
        idle = differ == 0 ? 0 : BitOperations.TrailingZeroCount(differ);
        (least, greatest) = low > high ? (0, 0) : (low, high); // nulls alone
        return whole;
    }

    // Decimals as their lower half where that is all of them, else as the upper one.
    private static bool Decimals(IArrowArray key, int rows, ulong* images, int threads)
    {
        ArrayData data = key.Data;
        bool nulls = key.NullCount > 0, wide = false;
        ReadOnlyMemory<byte> values = data.Buffers[1].Memory.Slice(data.Offset * 16, rows * 16);
        Each(rows, threads, (start, end) =>
        {
            ReadOnlySpan<Int128> own = MemoryMarshal.Cast<byte, Int128>(values.Span);
            bool beyond = false;
            for (int i = start; i < end; i++)
            {
                Int128 value = nulls && key.IsNull(i) ? 0 : own[i];
                beyond |= value != (long)value;
                images[i] = (ulong)(long)value ^ 1UL << 63;
            }
            if (beyond) Volatile.Write(ref wide, true);
        });
        if (!wide) return true;
        Each(rows, threads, (start, end) =>
        {
            ReadOnlySpan<Int128> own = MemoryMarshal.Cast<byte, Int128>(values.Span);
            for (int i = start; i < end; i++) images[i] = (ulong)(long)(own[i] >> 64) ^ 1UL << 63;
        });
        return false;
    }

    // Eight bytes behind those that all have in common; they are all there is where the values have one length and end with them.
    private static bool Bytes(IArrowArray key, int rows, ulong* images, int threads)
    {
        int first = 0;
        while (first < rows && key.IsNull(first)) first++;
        if (first == rows) return true;
        byte[] model = ArrowBytes.Of(key, first).ToArray(); // one value of a sort
        int common = model.Length, longest = 0;
        bool oneLength = true;
        object merging = new();
        Each(rows, threads, (start, end) =>
        {
            int own = model.Length, most = 0;
            bool same = true;
            for (int i = start; i < end; i++)
            {
                if (key.IsNull(i)) continue;
                ReadOnlySpan<byte> value = ArrowBytes.Of(key, i);
                own = value.CommonPrefixLength(model.AsSpan(0, own));
                same &= value.Length == model.Length;
                most = Math.Max(most, value.Length);
            }
            lock (merging) (common, oneLength, longest) = (Math.Min(common, own), oneLength & same, Math.Max(longest, most));
        });
        Each(rows, threads, (start, end) =>
        {
            Span<byte> last = stackalloc byte[8];
            for (int i = start; i < end; i++)
            {
                images[i] = 0;
                if (key.IsNull(i)) continue;
                ReadOnlySpan<byte> rest = ArrowBytes.Of(key, i)[common..];
                if (rest.Length >= 8) images[i] = BinaryPrimitives.ReadUInt64BigEndian(rest);
                else
                {
                    last.Clear();
                    rest.CopyTo(last);
                    images[i] = BinaryPrimitives.ReadUInt64BigEndian(last);
                }
            }
        });
        return oneLength && model.Length - common <= 8 || longest <= LongestRanked && Ranks(key, rows, images, threads);
    }

    /// <summary>
    /// Strings as their places among the distinct ones, where those are few: they then take few bits, and none is compared once
    /// the rows are sorted. False, and nothing written, where they are many: the first rows tell most such columns.
    /// </summary>
    private static bool Ranks(IArrowArray key, int rows, ulong* images, int threads)
    {
        using NativeArray<int> ids = new(rows); // of each row
        int* idOf = ids.Pointer;
        if (Distinct([key], rows, idOf, MostRanks, threads) is not { } rowOf) return false;
        int[] sorted = [.. Enumerable.Range(0, rowOf.Count)];
        System.Array.Sort(sorted, (x, y) => ArrowBytes.Of(key, rowOf[x]).SequenceCompareTo(ArrowBytes.Of(key, rowOf[y]))); // a null's place counts nowhere
        ulong[] ranks = new ulong[sorted.Length];
        for (int rank = 0; rank < sorted.Length; rank++) ranks[sorted[rank]] = (ulong)rank;
        Each(rows, threads, (start, end) =>
        {
            for (int i = start; i < end; i++) images[i] = ranks[idOf[i]];
        });
        return true;
    }

    /// <summary>
    /// The rows' distinct keys, numbered (<paramref name="idOf"/>), and a row of each; null where there are more than
    /// <paramref name="most"/>, or most of the first rows have one of their own: those tell most such columns.
    /// </summary>
    private static List<int>? Distinct(IArrowArray[] keys, int rows, int* idOf, int most, int threads)
    {
        if (rows < FewRows) return null;
        int probed = Math.Min(rows, ProbedRows);
        using (KeyGroups first = new(keys.Length))
        using (NativeArray<int> groups = new(probed), firsts = new(probed))
        {
            if (Group(first, 0, probed, groups, firsts) > probed / 2) return null;
        }
        using KeyGroups all = new(keys.Length);
        List<int> rowOf = [];
        bool many = false;
        Each(rows, threads, (start, end) =>
        {
            if (Volatile.Read(ref many)) return;
            using KeyGroups own = new(keys.Length);
            using NativeArray<int> groups = new(end - start), firsts = new(end - start);
            int count = Group(own, start, end, groups, firsts);
            if (count > most)
            {
                Volatile.Write(ref many, true);
                return;
            }
            lock (all)
            {
                all.Merge(own, groups.AsSpan(0, count));
                // New ones are numbered on in their order.
                for (int g = 0; g < count; g++) if (groups.At(g) == rowOf.Count) rowOf.Add(start + firsts.At(g));
                if (all.Count > most) Volatile.Write(ref many, true);
            }
            for (int i = start; i < end; i++) idOf[i] = groups.At(idOf[i]);
        });
        return many ? null : rowOf;

        int Group(KeyGroups table, int start, int end, NativeArray<int> groups, NativeArray<int> firsts)
        {
            IArrowArray[] own = [.. keys.Select(k => Slice(k, start, end))];
            try
            {
                return table.Assign(own, new(idOf + start, end - start), groups.Span, firsts.Span);
            }
            finally
            {
                foreach (IArrowArray slice in own) slice.Dispose();
            }
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Numbers with their rows, sorted

    /// <summary>A row's number of its keys and the row.</summary>
    private interface IEntry<T> where T : unmanaged, IEntry<T>
    {
        static abstract T Of(ulong word, int row, int rowBits);

        ulong Word(int rowBits);

        int Row(int rowBits);
    }

    private readonly struct OneWord(ulong both) : IEntry<OneWord>
    {
        private readonly ulong _both = both;

        public static OneWord Of(ulong word, int row, int rowBits) => new((rowBits == 64 ? 0 : word << rowBits) | (uint)row);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ulong Word(int rowBits) => _both >> rowBits;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int Row(int rowBits) => (int)(_both & ((1UL << rowBits) - 1));
    }

    private readonly struct WordAndRow(ulong word, int row) : IEntry<WordAndRow>
    {
        private readonly ulong _word = word;
        private readonly int _row = row;

        public static WordAndRow Of(ulong word, int row, int rowBits) => new(word, row);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ulong Word(int rowBits) => _word;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int Row(int rowBits) => _row;
    }

    private static void Sort<T>(ulong* words, int rows, int bits, int rowBits, int* order, int wanted, Ties? ties, Breaks breaks, int threads) where T : unmanaged, IEntry<T>
    {
        using NativeArray<T> entries = new(rows), other = new(rows);
        T* from = (T*)Unsafe.AsPointer(ref entries.At(0)), to = (T*)Unsafe.AsPointer(ref other.At(0));
        if (threads == 1)
        {
            for (int i = 0; i < rows; i++) from[i] = T.Of(words[i], i, rowBits);
            Write(Digits(from, to, rows, rowBits), 0, rows);
            Begin(0);
            return;
        }
        ulong[] bounds = Bounds(words, rows);
        int chunks = (int)(((long)rows + ChunkRows - 1) / ChunkRows);
        using NativeArray<int> counts = new(chunks * Parts);
        using NativeArray<byte> partOf = new(rows);
        int* count = (int*)Unsafe.AsPointer(ref counts.At(0));
        byte* parts = (byte*)Unsafe.AsPointer(ref partOf.At(0));
        Each(rows, threads, (start, end) =>
        {
            int* own = count + start / ChunkRows * Parts;
            new Span<int>(own, Parts).Clear();
            fixed (ulong* bound = bounds)
            {
                for (int i = start; i < end; i++)
                {
                    // How many bounds are at or below the word: half of those left at a time.
                    ulong word = words[i];
                    int at = 0;
                    for (int half = Parts / 2; half > 0; half >>= 1) at += bound[at + half - 1] <= word ? half : 0;
                    parts[i] = (byte)at;
                    own[at]++;
                }
            }
        });
        int[] starts = new int[Parts + 1];
        for (int p = 0, at = 0; p < Parts; p++)
        {
            for (int c = 0; c < chunks; c++)
            {
                ref int own = ref count[c * Parts + p];
                (own, at) = (at, at + own);
            }
            starts[p + 1] = at;
        }
        Each(rows, threads, (start, end) =>
        {
            int* next = count + start / ChunkRows * Parts;
            for (int i = start; i < end; i++) from[next[parts[i]]++] = T.Of(words[i], i, rowBits);
        });
        WorkGroup.For(0, Parts, threads, p =>
        {
            int start = starts[p], length = starts[p + 1] - start;
            if (length > 0 && start < wanted) Write(Digits(from + start, to + start, length, rowBits), start, length);
        });
        for (int p = 0; p < Parts; p++)
        {
            if (starts[p] < starts[p + 1]) Begin(starts[p]);
        }

        // What begins at the first place of a run, once the rows before it are known: those have other words.
        void Begin(int place)
        {
            if (!breaks.Wanted) return;
            if (place == 0) breaks.First();
            else breaks.Write(place, words[order[place - 1]] ^ words[order[place]]);
        }

        // The rows of a sorted run to their places, those of equal words compared where the words do not say all.
        void Write(T* sorted, int start, int length)
        {
            int most = Math.Min(length, wanted - start);
            if (ties is null)
            {
                for (int i = 0; i < most; i++) order[start + i] = sorted[i].Row(rowBits);
                if (!breaks.Wanted) return;
                for (int i = 1; i < most; i++) breaks.Write(start + i, sorted[i - 1].Word(rowBits) ^ sorted[i].Word(rowBits));
                return;
            }
            for (int i = 0; i < most;)
            {
                ulong word = sorted[i].Word(rowBits);
                int end = i + 1;
                while (end < length && sorted[end].Word(rowBits) == word) end++;
                if (breaks.Wanted && i > 0) breaks.Write(start + i, sorted[i - 1].Word(rowBits) ^ word);
                if (end == i + 1) order[start + i] = sorted[i].Row(rowBits);
                else
                {
                    int[] tied = new int[end - i];
                    for (int t = 0; t < tied.Length; t++) tied[t] = sorted[i + t].Row(rowBits);
                    System.Array.Sort(tied, ties);
                    tied.AsSpan(0, Math.Min(tied.Length, most - i)).CopyTo(new(order + start + i, most - i));
                    for (int t = 1; breaks.Wanted && t < tied.Length; t++) breaks.Write(start + i + t, ties.FirstToDiffer(tied[t - 1], tied[t]));
                }
                i = end;
            }
        }
    }

    /// <summary>Bounds that cut the words into <see cref="Parts"/> of about equal size, by a sample; the last is above every part's start.</summary>
    private static ulong[] Bounds(ulong* words, int rows)
    {
        const int PerPart = 16;
        ulong[] sample = new ulong[Parts * PerPart];
        // Evenly spread, each at a place of its stretch that differs from the others'.
        for (int s = 0; s < sample.Length; s++) sample[s] = words[(int)(((ulong)s * 0x9E37_79B9UL % 1024 + (ulong)s * 1024) * (ulong)rows / ((ulong)sample.Length * 1024))];
        System.Array.Sort(sample);
        ulong[] bounds = new ulong[Parts];
        for (int p = 1; p < Parts; p++) bounds[p - 1] = sample[p * PerPart];
        bounds[Parts - 1] = ulong.MaxValue;
        return bounds;
    }

    /// <summary>Sorts by the words, equal ones as they lie, a digit of 8 bits at a time from the lowest on; where the result is: one of the two.</summary>
    private static T* Digits<T>(T* from, T* to, int length, int rowBits) where T : unmanaged, IEntry<T>
    {
        ulong first = from[0].Word(rowBits), differ = 0;
        for (int i = 1; i < length; i++) differ |= from[i].Word(rowBits) ^ first;
        if (differ == 0) return from;
        if (length < FewRows)
        {
            for (int i = 1; i < length; i++)
            {
                T entry = from[i];
                ulong word = entry.Word(rowBits);
                int at = i - 1;
                for (; at >= 0 && from[at].Word(rowBits) > word; at--) from[at + 1] = from[at];
                from[at + 1] = entry;
            }
            return from;
        }
        int* counts = stackalloc int[256]; // 1 KB, cleared for each digit
        while (differ != 0)
        {
            int shift = BitOperations.TrailingZeroCount(differ);
            new Span<int>(counts, 256).Clear();
            for (int i = 0; i < length; i++) counts[(byte)(from[i].Word(rowBits) >> shift)]++;
            for (int d = 0, at = 0; d < 256; d++) (counts[d], at) = (at, at + counts[d]);
            for (int i = 0; i < length; i++) to[counts[(byte)(from[i].Word(rowBits) >> shift)]++] = from[i];
            T* sorted = to;
            to = from;
            from = sorted;
            differ = shift + 8 >= 64 ? 0 : differ >> (shift + 8) << (shift + 8);
        }
        return from;
    }

    /// <summary>Compares rows by the values of their keys, tied ones by their numbers.</summary>
    private sealed class Ties(ArrowOrder.Column[] columns, SortKey[] orders) : IComparer<int>
    {
        public int Compare(int x, int y)
        {
            for (int k = 0; k < columns.Length; k++)
            {
                int sign = ArrowOrder.Compare(columns[k], x, columns[k], y, orders[k]);
                if (sign != 0) return sign;
            }
            return x.CompareTo(y);
        }

        /// <summary>The first key in which two rows are not equal; -1: they are tied.</summary>
        public int FirstToDiffer(int x, int y)
        {
            for (int k = 0; k < columns.Length; k++)
            {
                if (ArrowOrder.Compare(columns[k], x, columns[k], y, orders[k]) != 0) return k;
            }
            return -1;
        }
    }
}
