using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Grouping;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Sazanami.Ordering;

/// <summary>
/// The order of rows by several keys, ties as they came: every key becomes a whole number that sorts as it does, the numbers
/// of a row are packed into one of 64 bits, and those are sorted by their digits. Values are compared only where the
/// number does not hold all of a row's keys (long strings, keys of many bits).
/// </summary>
/// <remarks>
/// A key takes the bits its values need between the least and the greatest; strings first lose the bytes all of them begin with, bits in between that are the same in all are left out, and values
/// that are few become their ranks where they would take many bits, or are longer than a number. The first key that does not fit, or whose values are longer than a number, gives its upper bits, and the ones behind it none. Many rows are cut into parts by bounds drawn from a sample, each
/// sorted by one thread in its cache. Which rows come first when only some are asked for is known once the parts before
/// theirs are counted: the others are not sorted.
/// </remarks>
internal static unsafe class RowSort
{
    /// <summary>The rows a thread takes at a time of few rows, half of those from which more than one thread is worth it.</summary>
    private const int ChunkRows = 16384;

    /// <summary>
    /// The rows a thread takes at a time: more of many, where every thread has some anyway. What is worked out once a chunk (the numbers of the
    /// strings that repeat in it, the counts of its parts) is then for more rows: repeated strings sorted in chunks of 16384 took a fifth longer.
    /// </summary>
    private static int ChunkOf(int rows) => rows < 1 << 20 ? ChunkRows : 4 * ChunkRows;

    /// <summary>The parts of many rows: as many as a thread can write to side by side.</summary>
    private const int PartBits = 8, Parts = 1 << PartBits;

    /// <summary>Below this many rows of a part comparing words is faster than counting digits.</summary>
    private const int FewRows = 128;

    /// <summary>
    /// The most distinct values that become ranks, and the rows at the start of a large table that tell whether there may be so few: of as many
    /// values, equally frequent, a sixteenth of those rows has one that came before.
    /// </summary>
    private const int MostRanks = 65536, ProbedRows = 8192;

    /// <summary>The same of a table that is not many times as large, or where any number of values will do: half of them must have come before, for a hash table of nearly as many values as rows does not pay.</summary>
    private const int FewProbedRows = 2048;

    /// <summary>The bits above which a key's values become ranks where they are few and another key comes behind it: it leaves no room for that one.</summary>
    private const int WideBits = 40;

    /// <summary>The bits of a key that must be the same in all rows for it to be worth leaving them out: a pass over the rows.</summary>
    private const int WorthLeavingOut = 4;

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
    /// rows came so. With <paramref name="sorted"/> the partitions too come in the order of their keys, as <see cref="Order(ReadOnlySpan{IArrowArray}, ReadOnlySpan{SortKey}, int, Span{int}, int)"/> has the rows.
    /// </summary>
    /// <exception cref="NotSupportedException">A key's values have no order here (dictionaries are to be looked up first).</exception>
    public static bool Partition(ReadOnlySpan<IArrowArray> keys, int partitionBy, ReadOnlySpan<SortKey> orders, int rows, Span<int> order, Span<byte> breaks, int threads, bool sorted = false)
    {
        if (keys.Length != orders.Length) throw new ArgumentException("Every key needs its order.", nameof(orders));
        if ((uint)partitionBy > (uint)keys.Length) throw new ArgumentOutOfRangeException(nameof(partitionBy));
        if (order.Length != rows || breaks.Length != rows) throw new ArgumentException($"{order.Length} places and {breaks.Length} breaks for {rows} rows.", nameof(order));
        if (rows == 0) return true;
        fixed (int* target = order)
        fixed (byte* begins = breaks) return Order(keys, partitionBy, orders, rows, target, rows, begins, threads, sorted);
    }

    /// <summary>What <see cref="Partition"/> says of a place whose row is not tied with the one before, in the same partition.</summary>
    public const byte NewPeer = 1;

    /// <summary>And of one where a partition begins, and its first peers with it.</summary>
    public const byte NewPartition = 3;

    // `breaks` null: nobody asks for them, and `partitionBy` is 0.
    private static bool Order(ReadOnlySpan<IArrowArray> keys, int partitionBy, ReadOnlySpan<SortKey> orders, int rows, int* target, int wanted, byte* breaks, int threads, bool sorted = false)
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
        if (!sorted && told < keys.Length && partitionBy > 0 && (told < partitionBy || bits - orderBits > rowBits) && Numbered(keys[..partitionBy], rows, packed, threads) is { } numbers)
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

        public int OrderBits => orderBits;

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
            bool all = Images(key, isLast: k == keys.Length - 1, rows, image, threads, out ulong least, out ulong greatest, out int idle);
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
    private static IArrowArray Slice(IArrowArray key, int start, int end) => ArrowBatches.SliceShared(key, start, end - start);

    private static void Each(int rows, int threads, Action<int, int> body)
    {
        int chunk = ChunkOf(rows);
        WorkGroup.For(0, (int)(((long)rows + chunk - 1) / chunk), threads, c => body(c * chunk, (int)Math.Min(rows, (c + 1L) * chunk)));
    }

    /// <summary>Numbers that sort as the values of <paramref name="key"/> do, with the least and the greatest of them and how many of their lowest bits are the same in all (of rows without a value: any number, not counted); whether equal ones are equal values.</summary>
    private static bool Images(IArrowArray key, bool isLast, int rows, ulong* images, int threads, out ulong least, out ulong greatest, out int idle)
    {
        bool whole = true, ranked = true;
        IArrowType type = key.Data.DataType;
        if (key is BinaryViewArray or BinaryArray or LargeBinaryArray) whole = Bytes(key, rows, images, threads, out ranked);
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
        int bits = 64 - BitOperations.LeadingZeroCount(greatest - least >> idle), held = BitOperations.PopCount(differ);
        if (ranked && (!whole || !isLast && Math.Min(bits, held) > WideBits) && Ranks(key, whole, rows, images, threads) is { } count)
        {
            (least, greatest, idle) = (0, (ulong)count - 1, 0);
            return true;
        }
        if (held + WorthLeavingOut > bits) return whole;
        // Bits in between that are the same in all: of digits as text one half.
        BitGather varying = new(differ);
        Each(rows, threads, (start, end) => varying.InPlace(new(images + start, end - start)));
        (least, greatest, idle) = (varying.Of(least), varying.Of(greatest), 0);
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
    private static bool Bytes(IArrowArray key, int rows, ulong* images, int threads, out bool ranked)
    {
        if (key is LargeBinaryArray) return Bytes(new ArrayTexts(key), rows, images, threads, out ranked);
        using ArrowBlocks blocks = new();
        using BlockScratch scratch = new();
        blocks.Open([key]);
        return Bytes(new BlockTexts(blocks.Block(0, 0, rows, scratch)), rows, images, threads, out ranked);
    }

    /// <summary>Strings by row (a type of its own for each layout: they are read in the innermost loops).</summary>
    private interface ITexts
    {
        bool IsNull(int row);

        ReadOnlySpan<byte> this[int row] { get; }
    }

    private readonly struct BlockTexts(ColumnBlock block) : ITexts
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool IsNull(int row) => block.Valid != null && (block.Valid[row >> 6] >> (row & 63) & 1) == 0;

        public ReadOnlySpan<byte> this[int row]
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get => block.Bytes(row);
        }
    }

    private readonly struct ArrayTexts(IArrowArray array) : ITexts
    {
        public bool IsNull(int row) => array.IsNull(row);

        public ReadOnlySpan<byte> this[int row] => ArrowBytes.Of(array, row);
    }

    // `ranked`: whether they are short enough to become ranks.
    private static bool Bytes<T>(T texts, int rows, ulong* images, int threads, out bool ranked) where T : struct, ITexts
    {
        ranked = false;
        int first = 0;
        while (first < rows && texts.IsNull(first)) first++;
        if (first == rows) return true;
        byte[] model = texts[first].ToArray(); // one value of a sort
        // What some of them have in common is mostly what all have: the images are made of what is behind that at once, and again where it was too much.
        int common = model.Length, longest = 0;
        for (int s = 0; s < 64; s++)
        {
            int row = (int)((long)rows * s / 64);
            if (!texts.IsNull(row)) common = texts[row].CommonPrefixLength(model.AsSpan(0, common));
        }
        bool oneLength = true;
        object merging = new();
        for (int assumed = -1; assumed != common;)
        {
            assumed = common;
            Each(rows, threads, (start, end) =>
            {
                Write(texts, model, start, end, images, out int own, out int most, out bool same);
                lock (merging) (common, oneLength, longest) = (Math.Min(common, own), oneLength & same, Math.Max(longest, most));
            });
        }
        ranked = longest <= LongestRanked;
        return oneLength && model.Length - common <= 8;

        // The images of some rows behind what is assumed; how much they have in common with the first value (at most that), the longest one, and whether all are as long.
        void Write(T texts, ReadOnlySpan<byte> model, int start, int end, ulong* images, out int own, out int most, out bool same)
        {
            own = common;
            (most, same) = (0, true);
            ReadOnlySpan<byte> begin = model[..own];
            ulong beginning = OrderedPrefix.OfBytes(begin);
            int others = own > 8 ? 0 : 64 - 8 * own; // the bits of the first eight bytes that are not all of what they begin with
            for (int i = start; i < end; i++)
            {
                if (texts.IsNull(i))
                {
                    images[i] = 0;
                    continue;
                }
                ReadOnlySpan<byte> value = texts[i];
                same &= value.Length == model.Length;
                most = Math.Max(most, value.Length);
                if (own > 0 && (value.Length < own || (OrderedPrefix.OfBytes(value) ^ beginning) >> others != 0 || own > 8 && !value[8..].StartsWith(begin[8..])))
                {
                    own = value.CommonPrefixLength(model[..own]);
                    begin = model[..own];
                    beginning = OrderedPrefix.OfBytes(begin);
                    others = own > 8 ? 0 : 64 - 8 * own;
                }
                images[i] = OrderedPrefix.OfBytes(value[own..]);
            }
        }
    }

    /// <summary>
    /// Values as their places among the distinct ones, where those are few: they then take few bits, and none is compared once
    /// the rows are sorted. How many there are; null, and the images as they were, where they are many: the first rows tell most such columns.
    /// </summary>
    /// <param name="key">The values.</param>
    /// <param name="whole">Whether those of one image are equal.</param>
    /// <param name="rows">How many.</param>
    /// <param name="images">Their images, which become the places.</param>
    /// <param name="threads">The threads at work.</param>
    private static int? Ranks(IArrowArray key, bool whole, int rows, ulong* images, int threads)
    {
        using NativeArray<int> ids = new(rows); // of each row
        int* idOf = ids.Pointer;
        if (Distinct([key], rows, idOf, MostRanks, threads) is not { } rowOf) return null;
        ArrowOrder.Column[] column = ArrowOrder.Columns([new OrderColumn(key)]);
        int[] sorted = [.. Enumerable.Range(0, rowOf.Count)];
        System.Array.Sort(sorted, (x, y) => // a null's place counts nowhere
        {
            int order = images[rowOf[x]].CompareTo(images[rowOf[y]]);
            return order != 0 || whole ? order : ArrowOrder.Compare(column[0], rowOf[x], column[0], rowOf[y], default);
        });
        ulong[] ranks = new ulong[sorted.Length];
        for (int rank = 0; rank < sorted.Length; rank++) ranks[sorted[rank]] = (ulong)rank;
        Each(rows, threads, (start, end) =>
        {
            for (int i = start; i < end; i++) images[i] = ranks[idOf[i]];
        });
        return sorted.Length;
    }

    /// <summary>
    /// The rows' distinct keys, numbered (<paramref name="idOf"/>), and a row of each; null where there are more than
    /// <paramref name="most"/>, or the first rows seldom repeat one: those tell most such columns.
    /// </summary>
    private static List<int>? Distinct(IArrowArray[] keys, int rows, int* idOf, int most, int threads)
    {
        if (rows < FewRows) return null;
        bool large = rows >= 8 * ProbedRows && most < int.MaxValue;
        int probed = large ? ProbedRows : Math.Min(rows, FewProbedRows);
        using (KeyGroups first = new(keys.Length))
        using (NativeArray<int> groups = new(probed), firsts = new(probed))
        {
            if (Group(first, 0, probed, groups, firsts) > (large ? probed - probed / 16 : probed / 2)) return null;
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
        ulong[] sample = Sample(words, rows), bounds = Bounds(sample);
        int below = breaks.OrderBits;
        bool scatters = breaks.Wanted && below < bits && Scatters(sample, below);
        int chunk = ChunkOf(rows), chunks = (int)(((long)rows + chunk - 1) / chunk);
        using NativeArray<int> counts = new(chunks * Parts);
        using NativeArray<byte> partOf = new(rows);
        int* count = (int*)Unsafe.AsPointer(ref counts.At(0));
        byte* parts = (byte*)Unsafe.AsPointer(ref partOf.At(0));
        Each(rows, threads, (start, end) =>
        {
            int* own = count + start / chunk * Parts;
            new Span<int>(own, Parts).Clear();
            if (scatters)
            {
                for (int i = start; i < end; i++)
                {
                    byte part = PartOf(words[i] >> below);
                    parts[i] = part;
                    own[part]++;
                }
                return;
            }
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
            int* next = count + start / chunk * Parts;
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

    private const int SampledOfPart = 16;

    /// <summary>Some of the words, evenly spread, each at a place of its stretch that differs from the others'.</summary>
    private static ulong[] Sample(ulong* words, int rows)
    {
        ulong[] sample = new ulong[Parts * SampledOfPart];
        for (int s = 0; s < sample.Length; s++) sample[s] = words[(int)(((ulong)s * 0x9E37_79B9UL % 1024 + (ulong)s * 1024) * (ulong)rows / ((ulong)sample.Length * 1024))];
        return sample;
    }

    /// <summary>Bounds that cut the words into <see cref="Parts"/> of about equal size, by a sample; the last is above every part's start.</summary>
    private static ulong[] Bounds(ulong[] sample)
    {
        System.Array.Sort(sample);
        ulong[] bounds = new ulong[Parts];
        for (int p = 1; p < Parts; p++) bounds[p - 1] = sample[p * SampledOfPart];
        bounds[Parts - 1] = ulong.MaxValue;
        return bounds;
    }

    /// <summary>The part of a partition's rows where the partitions may lie in any order: no bounds are searched.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static byte PartOf(ulong partition) => (byte)(partition * 0x9E37_79B9_7F4A_7C15UL >> (64 - PartBits));

    /// <summary>Whether that makes parts of about equal size: not where partitions are few, or some large.</summary>
    private static bool Scatters(ulong[] sample, int orderBits)
    {
        Span<int> counts = stackalloc int[Parts]; // 1 KB, once for a sort
        counts.Clear();
        foreach (ulong word in sample) counts[PartOf(word >> orderBits)]++;
        return counts.IndexOfAnyExceptInRange(0, 3 * SampledOfPart) < 0;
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
