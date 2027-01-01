using System.Numerics;
using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Sazanami.Blocks;

/// <summary>
/// What is made of each list of a block (<see cref="StorageType.List"/>): its sum, its mean, its least and greatest item,
/// whether it holds a value, its strings joined; and lists made of values of the row. A null list gives null. Each for
/// the rows wanted alone (an empty <c>wanted</c>: every row); a row not wanted gets any value.
/// </summary>
internal static unsafe partial class ListBlocks
{
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool Has(ReadOnlySpan<ulong> rows, int row) => NestedBlocks.Has(rows, row);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool IsValid(in ColumnBlock block, int at) => NestedBlocks.IsValid(block, at);

    /// <summary>
    /// The sum of each list's items that are not null, as <paramref name="result"/> values (<see cref="SumOf"/>): 0 for a
    /// list without such an item. The items are added in their order; integers wrap, as unchecked arithmetic does; Float32
    /// items are added as doubles (as .NET adds them). Decimals: <see cref="SumDecimals"/>.
    /// </summary>
    public static ColumnBlock Sum(in ColumnBlock lists, StorageType result, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        if (lists.Storage == StorageType.Null) return ColumnBlock.Nulls(lists.Length);
        ColumnBlock items = lists.Items;
        return (items.Storage, result) switch
        {
            (StorageType.Null, _) => Zeros(lists, result, scratch),
            (StorageType.Int8, StorageType.Int64) => Sum<sbyte, long, long>(lists, items, wanted, scratch),
            (StorageType.UInt8, StorageType.Int64) => Sum<byte, long, long>(lists, items, wanted, scratch),
            (StorageType.Int16, StorageType.Int64) => Sum<short, long, long>(lists, items, wanted, scratch),
            (StorageType.UInt16, StorageType.Int64) => Sum<ushort, long, long>(lists, items, wanted, scratch),
            (StorageType.Int32, StorageType.Int32) => Sum<int, int, int>(lists, items, wanted, scratch),
            // Summed in a type that holds every sum of such items: the caller checks the total.
            (StorageType.Int32, StorageType.Int64) => Sum<int, long, long>(lists, items, wanted, scratch),
            (StorageType.Int64, StorageType.Int128) => Sum<long, Int128, Int128>(lists, items, wanted, scratch),
            (StorageType.UInt32, StorageType.UInt32) => Sum<uint, uint, uint>(lists, items, wanted, scratch),
            (StorageType.Int64, StorageType.Int64) => Sum<long, long, long>(lists, items, wanted, scratch),
            (StorageType.UInt64, StorageType.UInt64) => Sum<ulong, ulong, ulong>(lists, items, wanted, scratch),
            (StorageType.Float32, StorageType.Float32) => Sum<float, double, float>(lists, items, wanted, scratch),
            (StorageType.Float64, StorageType.Float64) => Sum<double, double, double>(lists, items, wanted, scratch),
            _ => throw new ArgumentException($"A sum of {items.Storage} items as {result} values."),
        };
    }

    /// <summary>The rows whose list has another number of items than <paramref name="size"/> (a null list has none to count); null: there are none. The lists may be named by their rows (<see cref="BlockKernels.Refer"/>).</summary>
    public static ulong* OfOtherSize(in ColumnBlock lists, int size, BlockScratch scratch)
    {
        if (lists.Storage == StorageType.Null) return null;
        int* named = lists.Encoding == BlockEncoding.Dictionary ? (int*)lists.Values : null, offsets = (int*)(named == null ? lists.Values : lists.Entries->Values);
        int other = 0;
        if (named == null) for (int i = 0; i < lists.Length; i++) other |= offsets[i + 1] - offsets[i] ^ size;
        else for (int i = 0; i < lists.Length; i++) other |= offsets[named[i] + 1] - offsets[named[i]] ^ size;
        if (other == 0) return null;
        ulong* rows = scratch.RentPointer<ulong>(Masks.Words(lists.Length));
        var words = new Span<ulong>(rows, Masks.Words(lists.Length));
        words.Clear();
        for (int i = 0; i < lists.Length; i++)
        {
            int at = named == null ? i : named[i];
            if (IsValid(lists, i) && (named == null || IsValid(*lists.Entries, at)) && offsets[at + 1] - offsets[at] != size) rows[i >> 6] |= 1UL << (i & 63);
        }
        return Masks.IsZero(words) ? null : rows;
    }

    /// <summary>The storage <see cref="Sum"/> gives for items of <paramref name="items"/> (of decimals: <see cref="SumDecimals"/>'s), or null where neither sums them.</summary>
    public static StorageType? SumOf(StorageType items) => items switch
    {
        StorageType.Int8 or StorageType.UInt8 or StorageType.Int16 or StorageType.UInt16 => StorageType.Int64,
        StorageType.Int32 or StorageType.UInt32 or StorageType.Int64 or StorageType.UInt64 or StorageType.Float32 or StorageType.Float64 or StorageType.Int128 => items,
        _ => null,
    };

    private static ColumnBlock Zeros(in ColumnBlock lists, StorageType result, BlockScratch scratch)
    {
        int size = StorageTypes.Size(result);
        byte* zeros = scratch.RentPointer<byte>(Math.Max(1, lists.Length * size));
        new Span<byte>(zeros, lists.Length * size).Clear();
        return ColumnBlock.Flat(result, zeros, lists.Valid, lists.Length);
    }

    private static ColumnBlock Sum<TItem, TTotal, TSum>(in ColumnBlock lists, in ColumnBlock items, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
        where TItem : unmanaged, INumber<TItem>
        where TTotal : unmanaged, INumber<TTotal>
        where TSum : unmanaged, INumber<TSum>
    {
        int length = lists.Length;
        int* offsets = (int*)lists.Values;
        TItem* values = (TItem*)items.Values;
        TSum* sums = scratch.RentPointer<TSum>(length);
        int first = length == 0 ? 0 : offsets[0];
        for (int i = 0; i < length; i++)
        {
            TTotal sum = TTotal.Zero;
            if (Has(wanted, i) && IsValid(lists, i))
            {
                // In the order of the items, one after another: what a sum of floating values is depends on it.
                for (int k = offsets[i] - first, end = offsets[i + 1] - first; k < end; k++)
                {
                    if (items.Valid == null || (items.Valid[k >> 6] >> (k & 63) & 1) != 0) sum += TTotal.CreateTruncating(values[k]);
                }
            }
            sums[i] = TSum.CreateTruncating(sum);
        }
        return ColumnBlock.Flat(StorageTypes.Of<TSum>(), sums, lists.Valid, length);
    }

    /// <summary>
    /// The sum of each list's decimals that are not null (unscaled values, at the items' scale): 0 for a list without such
    /// an item. A row whose total has more than 38 digits has none: its bit is set in <paramref name="failed"/> (null:
    /// there is no such row). The total alone counts: sums on the way to it may be beyond what 128 bits hold.
    /// </summary>
    public static ColumnBlock SumDecimals(in ColumnBlock lists, ReadOnlySpan<ulong> wanted, BlockScratch scratch, out ulong* failed)
    {
        failed = null;
        if (lists.Storage == StorageType.Null) return ColumnBlock.Nulls(lists.Length);
        ColumnBlock items = lists.Items;
        if (items.Storage == StorageType.Null) return Zeros(lists, StorageType.Int128, scratch);
        if (items.Storage != StorageType.Int128) throw new ArgumentException($"A sum of {items.Storage} items as decimals.");
        int length = lists.Length;
        int* offsets = (int*)lists.Values;
        Int128* values = (Int128*)items.Values, sums = scratch.RentPointer<Int128>(length);
        int first = length == 0 ? 0 : offsets[0];
        Span<ulong> without = scratch.RentMask(length);
        without.Clear();
        bool any = false;
        for (int i = 0; i < length; i++)
        {
            Int128 sum = 0;
            // How many times the sum went past what 128 bits hold, upwards less downwards: 0 where the total is the sum.
            int carries = 0;
            if (Has(wanted, i) && IsValid(lists, i))
            {
                for (int k = offsets[i] - first, end = offsets[i + 1] - first; k < end; k++)
                {
                    if (items.Valid != null && (items.Valid[k >> 6] >> (k & 63) & 1) == 0) continue;
                    Int128 value = values[k], next = unchecked(sum + value);
                    if (((sum ^ next) & (value ^ next)) < 0) carries += value < 0 ? -1 : 1;
                    sum = next;
                }
            }
            if (carries != 0 || !DecimalMath.Fits(sum, DecimalMath.MaxDigits))
            {
                without[i >> 6] |= 1UL << (i & 63);
                any = true;
                sum = 0;
            }
            sums[i] = sum;
        }
        if (any)
        {
            fixed (ulong* bits = without) failed = bits; // scratch: native memory, whose address holds
        }
        return ColumnBlock.Flat(StorageType.Int128, sums, lists.Valid, length);
    }

    /// <summary>The mean of each list's numbers that are not null, as Float64: null for a list without such an item.</summary>
    public static ColumnBlock Mean(in ColumnBlock lists, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        if (lists.Storage == StorageType.Null) return ColumnBlock.Nulls(lists.Length);
        ColumnBlock items = lists.Items;
        return items.Storage switch
        {
            StorageType.Null => ColumnBlock.Nulls(lists.Length),
            StorageType.Int8 => Mean<sbyte>(lists, items, wanted, scratch),
            StorageType.UInt8 => Mean<byte>(lists, items, wanted, scratch),
            StorageType.Int16 => Mean<short>(lists, items, wanted, scratch),
            StorageType.UInt16 => Mean<ushort>(lists, items, wanted, scratch),
            StorageType.Int32 => Mean<int>(lists, items, wanted, scratch),
            StorageType.UInt32 => Mean<uint>(lists, items, wanted, scratch),
            StorageType.Int64 => Mean<long>(lists, items, wanted, scratch),
            StorageType.UInt64 => Mean<ulong>(lists, items, wanted, scratch),
            StorageType.Float32 => Mean<float>(lists, items, wanted, scratch),
            StorageType.Float64 => Mean<double>(lists, items, wanted, scratch),
            _ => throw new ArgumentException($"A mean of {items.Storage} items."),
        };
    }

    /// <summary>Whether <see cref="Mean"/> takes items of <paramref name="items"/>.</summary>
    public static bool HasMean(StorageType items) => items is >= StorageType.Int8 and <= StorageType.UInt64 or StorageType.Float32 or StorageType.Float64;

    private static ColumnBlock Mean<TItem>(in ColumnBlock lists, in ColumnBlock items, ReadOnlySpan<ulong> wanted, BlockScratch scratch) where TItem : unmanaged, INumber<TItem>
    {
        int length = lists.Length;
        int* offsets = (int*)lists.Values;
        TItem* values = (TItem*)items.Values;
        double* means = scratch.RentPointer<double>(length);
        Span<ulong> valid = scratch.RentMask(length);
        valid.Clear();
        int first = length == 0 ? 0 : offsets[0];
        // Whole numbers are added as such where they fit (as .NET's Average of them does), floating ones as doubles.
        bool whole = typeof(TItem) != typeof(float) && typeof(TItem) != typeof(double) && typeof(TItem) != typeof(ulong);
        for (int i = 0; i < length; i++)
        {
            means[i] = 0;
            if (!Has(wanted, i) || !IsValid(lists, i)) continue;
            double sum = 0;
            long exact = 0;
            bool fits = whole;
            int count = 0;
            for (int k = offsets[i] - first, end = offsets[i + 1] - first; k < end; k++)
            {
                if (items.Valid != null && (items.Valid[k >> 6] >> (k & 63) & 1) == 0) continue;
                count++;
                if (fits)
                {
                    long value = long.CreateTruncating(values[k]);
                    long next = unchecked(exact + value);
                    // Past what a long holds: the rest as doubles.
                    if (((exact ^ next) & (value ^ next)) < 0) (fits, sum) = (false, (double)exact + value);
                    else exact = next;
                }
                else sum += double.CreateTruncating(values[k]);
            }
            if (count == 0) continue;
            means[i] = (fits ? exact : sum) / count;
            valid[i >> 6] |= 1UL << (i & 63);
        }
        fixed (ulong* bits = valid) return ColumnBlock.Flat(StorageType.Float64, means, bits, length); // scratch: native memory, whose address holds
    }

    /// <summary>
    /// The variance of each list's numbers that are not null, or its <paramref name="root"/>, as Float64 (<see cref="Deviation"/>): null for a list
    /// with at most <paramref name="ddof"/> such items.
    /// </summary>
    public static ColumnBlock Spread<TItem>(in ColumnBlock lists, int ddof, bool root, ReadOnlySpan<ulong> wanted, BlockScratch scratch) where TItem : unmanaged, INumber<TItem>
    {
        int length = lists.Length;
        if (lists.Storage == StorageType.Null || lists.Items.Storage == StorageType.Null) return ColumnBlock.Nulls(length);
        double* spreads = scratch.RentPointer<double>(length), there = scratch.RentPointer<double>(lists.Items.Length);
        Span<ulong> valid = scratch.RentMask(length);
        valid.Clear();
        for (int i = 0; i < length; i++)
        {
            spreads[i] = 0;
            int count = Has(wanted, i) ? There<TItem, double>(lists, i, there) : 0;
            if (count > ddof && Deviation.Of(new(there, count)).Read(ddof, root, out spreads[i])) valid[i >> 6] |= 1UL << (i & 63);
        }
        fixed (ulong* bits = valid) return ColumnBlock.Flat(StorageType.Float64, spreads, bits, length); // scratch: native memory, whose address holds
    }

    /// <summary>What <paramref name="statistic"/> says of each list's doubles that are not null, as of a group's (<see cref="INumberState{TSelf}"/>): null for a list without enough of them.</summary>
    public static ColumnBlock Measure<TState>(in ColumnBlock lists, NumberStatistic statistic, ReadOnlySpan<ulong> wanted, BlockScratch scratch) where TState : unmanaged, INumberState<TState>
    {
        int length = lists.Length;
        if (lists.Storage == StorageType.Null || lists.Items.Storage == StorageType.Null) return ColumnBlock.Nulls(length);
        double* results = scratch.RentPointer<double>(length), there = scratch.RentPointer<double>(lists.Items.Length);
        Span<ulong> valid = scratch.RentMask(length);
        valid.Clear();
        for (int i = 0; i < length; i++)
        {
            TState state = default;
            AggregateKernels.Take(there, null, null, Has(wanted, i) ? There<double, double>(lists, i, there) : 0, &state, 1);
            valid[i >> 6] |= (state.Read(statistic, out results[i]) ? 1UL : 0) << (i & 63);
        }
        fixed (ulong* bits = valid) return ColumnBlock.Flat(StorageType.Float64, results, bits, length); // scratch: native memory, whose address holds
    }

    /// <summary>The median or the quantile of each list's numbers that are not null (<paramref name="rule"/>): null for a list without such an item.</summary>
    public static ColumnBlock Quantile<TItem>(in ColumnBlock lists, QuantileRule rule, bool floating, ReadOnlySpan<ulong> wanted, BlockScratch scratch) where TItem : unmanaged, INumber<TItem>
    {
        int length = lists.Length;
        if (lists.Storage == StorageType.Null || lists.Items.Storage == StorageType.Null) return ColumnBlock.Nulls(length);
        TItem* there = scratch.RentPointer<TItem>(lists.Items.Length), ones = rule.Between ? null : scratch.RentPointer<TItem>(length);
        double* doubles = rule.Between ? scratch.RentPointer<double>(length) : null;
        Span<ulong> valid = scratch.RentMask(length);
        valid.Clear();
        for (int i = 0; i < length; i++)
        {
            Span<TItem> values = new(there, Has(wanted, i) ? There<TItem, TItem>(lists, i, there) : 0);
            int nans = values.IsEmpty ? 0 : AggregateKernels.Order(values, floating);
            if (rule.Between) doubles[i] = values.IsEmpty ? 0 : rule.Double<TItem>(values, nans);
            else ones[i] = values.IsEmpty ? TItem.Zero : rule.One<TItem>(values, nans);
            if (!values.IsEmpty) valid[i >> 6] |= 1UL << (i & 63);
        }
        fixed (ulong* bits = valid) // scratch: native memory, whose address holds
        {
            return rule.Between ? ColumnBlock.Flat(StorageType.Float64, doubles, bits, length) : ColumnBlock.Flat(StorageTypes.Of<TItem>(), ones, bits, length);
        }
    }

    // The items of a list that are not null, one after another; how many there are (none of a null list).
    private static int There<TItem, T>(in ColumnBlock lists, int list, T* there) where TItem : unmanaged, INumber<TItem> where T : unmanaged, INumber<T>
    {
        if (!IsValid(lists, list)) return 0;
        int* offsets = (int*)lists.Values;
        ColumnBlock items = lists.Items;
        TItem* values = (TItem*)items.Values;
        int count = 0;
        for (int k = offsets[list] - offsets[0], end = offsets[list + 1] - offsets[0]; k < end; k++)
        {
            there[count] = T.CreateTruncating(values[k]);
            count += items.Valid == null ? 1 : (int)(items.Valid[k >> 6] >> (k & 63) & 1);
        }
        return count;
    }

    /// <summary>
    /// The least item of each list that is not null, or with <paramref name="greatest"/> the greatest: null for a list
    /// without such an item. Numbers by their value, a NaN passed over unless every item is one; strings and binaries by
    /// their bytes; booleans false before true.
    /// </summary>
    public static ColumnBlock Extreme(in ColumnBlock lists, bool greatest, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        int length = lists.Length;
        if (lists.Storage == StorageType.Null) return ColumnBlock.Nulls(length);
        ColumnBlock items = lists.Items;
        if (items.Storage == StorageType.Null) return ColumnBlock.Nulls(length);
        int* offsets = (int*)lists.Values, picked = scratch.RentPointer<int>(length);
        int first = length == 0 ? 0 : offsets[0];
        for (int i = 0; i < length; i++)
        {
            picked[i] = -1;
            if (!Has(wanted, i) || !IsValid(lists, i)) continue;
            int from = offsets[i] - first, end = offsets[i + 1] - first;
            picked[i] = items.Storage switch
            {
                StorageType.Int8 => Pick<sbyte>(items, from, end, greatest),
                StorageType.UInt8 => Pick<byte>(items, from, end, greatest),
                StorageType.Int16 => Pick<short>(items, from, end, greatest),
                StorageType.UInt16 => Pick<ushort>(items, from, end, greatest),
                StorageType.Int32 => Pick<int>(items, from, end, greatest),
                StorageType.UInt32 => Pick<uint>(items, from, end, greatest),
                StorageType.Int64 => Pick<long>(items, from, end, greatest),
                StorageType.UInt64 => Pick<ulong>(items, from, end, greatest),
                StorageType.Int128 => Pick<Int128>(items, from, end, greatest),
                StorageType.Float16 => Pick<Half>(items, from, end, greatest),
                StorageType.Float32 => Pick<float>(items, from, end, greatest),
                StorageType.Float64 => Pick<double>(items, from, end, greatest),
                StorageType.Views or StorageType.Offsets or StorageType.FixedBytes => PickBytes(items, from, end, greatest),
                StorageType.Bit => PickBit(items, from, end, greatest),
                _ => throw new ArgumentException($"The least or greatest of {items.Storage} items."),
            };
        }
        return BlockKernels.Take(items, picked, length, nullRows: true, scratch);
    }

    /// <summary>Whether <see cref="Extreme"/> takes items of <paramref name="items"/>.</summary>
    public static bool HasExtreme(StorageType items) => items is >= StorageType.Bit and <= StorageType.FixedBytes;

    // The place of the least (greatest) item that is not null, the first of equal ones; -1 without one. A NaN is taken only while no number is known.
    private static int Pick<T>(in ColumnBlock items, int from, int end, bool greatest) where T : unmanaged, INumber<T>
    {
        T* values = (T*)items.Values;
        int best = -1;
        for (int k = from; k < end; k++)
        {
            if (items.Valid != null && (items.Valid[k >> 6] >> (k & 63) & 1) == 0) continue;
            T value = values[k];
            if (best < 0 || T.IsNaN(values[best]) && !T.IsNaN(value) || (greatest ? value > values[best] : value < values[best])) best = k;
        }
        return best;
    }

    private static int PickBytes(in ColumnBlock items, int from, int end, bool greatest)
    {
        int best = -1;
        for (int k = from; k < end; k++)
        {
            if (items.Valid != null && (items.Valid[k >> 6] >> (k & 63) & 1) == 0) continue;
            if (best < 0 || (items.Bytes(k).SequenceCompareTo(items.Bytes(best)) is var order && (greatest ? order > 0 : order < 0))) best = k;
        }
        return best;
    }

    private static int PickBit(in ColumnBlock items, int from, int end, bool greatest)
    {
        ulong* bits = (ulong*)items.Values;
        int best = -1;
        for (int k = from; k < end; k++)
        {
            if (items.Valid != null && (items.Valid[k >> 6] >> (k & 63) & 1) == 0) continue;
            bool value = (bits[k >> 6] >> (k & 63) & 1) != 0;
            if (best < 0) best = k;
            if (value == greatest) return k;
        }
        return best;
    }

    /// <summary>
    /// Whether each list holds the row's value of <paramref name="value"/> (a block of the rows, of the items' storage or of
    /// nulls), as <see cref="NestedBlocks.Same"/> says. With <paramref name="nullsEqual"/> a null value is held by a list
    /// with a null item; without, a null value gives null and no item equals it.
    /// </summary>
    public static ColumnBlock Contains(in ColumnBlock lists, in ColumnBlock value, bool nullsEqual, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        int length = lists.Length;
        if (lists.Storage == StorageType.Null) return ColumnBlock.Nulls(length);
        ColumnBlock items = lists.Items, looked = LookedFor(value, items, scratch);
        int* offsets = (int*)lists.Values;
        int first = length == 0 ? 0 : offsets[0], step = looked.Encoding == BlockEncoding.Constant ? 0 : 1;
        Span<ulong> held = scratch.RentMask(length), valid = scratch.RentMask(length);
        held.Clear();
        valid.Clear();
        for (int i = 0; i < length; i++)
        {
            if (!Has(wanted, i) || !IsValid(lists, i)) continue;
            bool isNull = !IsValid(looked, i * step);
            if (isNull && !nullsEqual) continue;
            valid[i >> 6] |= 1UL << (i & 63);
            if (Find(items, offsets[i] - first, offsets[i + 1] - first, looked, i * step, isNull) >= 0) held[i >> 6] |= 1UL << (i & 63);
        }
        fixed (ulong* bits = held, validBits = valid) return ColumnBlock.Flat(StorageType.Bit, bits, validBits, length); // scratch: native memory, whose addresses hold
    }

    // The first of the items `from` to `end` that is the value `at` of `looked`, or with `isNull` that is null; -1: none.
    private static int Find(in ColumnBlock items, int from, int end, in ColumnBlock looked, int at, bool isNull)
    {
        for (int k = from; k < end; k++)
        {
            if (isNull ? !IsValid(items, k) : IsValid(items, k) && NestedBlocks.Same(items, k, looked, at)) return k;
        }
        return -1;
    }

    /// <summary>
    /// The number, from 1, of the first item of each list that is the row's value of <paramref name="value"/>, as <see cref="Contains"/> finds it, a null
    /// value at a null item: 64-bit integers, null where the list has none or is null.
    /// </summary>
    public static ColumnBlock Position(in ColumnBlock lists, in ColumnBlock value, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        int length = lists.Length;
        if (lists.Storage == StorageType.Null) return ColumnBlock.Nulls(length);
        ColumnBlock items = lists.Items, looked = LookedFor(value, items, scratch);
        int* offsets = (int*)lists.Values;
        int first = length == 0 ? 0 : offsets[0], step = looked.Encoding == BlockEncoding.Constant ? 0 : 1;
        long* numbers = scratch.RentPointer<long>(Math.Max(1, length));
        Span<ulong> valid = scratch.RentMask(length);
        valid.Clear();
        for (int i = 0; i < length; i++)
        {
            numbers[i] = 0;
            if (!Has(wanted, i) || !IsValid(lists, i)) continue;
            int from = offsets[i] - first, found = Find(items, from, offsets[i + 1] - first, looked, i * step, !IsValid(looked, i * step));
            if (found < 0) continue;
            numbers[i] = found - from + 1;
            valid[i >> 6] |= 1UL << (i & 63);
        }
        fixed (ulong* validBits = valid) return ColumnBlock.Flat(StorageType.Int64, numbers, validBits, length); // scratch: native memory, whose address holds
    }

    // A block of values looked for among `items`, each where its row says.
    private static ColumnBlock LookedFor(in ColumnBlock value, in ColumnBlock items, BlockScratch scratch)
    {
        ColumnBlock looked = value.Encoding == BlockEncoding.Dictionary ? BlockKernels.Flatten(value, value.Storage, scratch) : value;
        if (looked.Storage != StorageType.Null && items.Storage != StorageType.Null && looked.Storage != items.Storage)
            throw new ArgumentException($"A value of {looked.Storage} looked for among items of {items.Storage}.");
        return looked;
    }

    /// <summary>
    /// The strings of each list one behind another with the row's of <paramref name="separators"/> (strings or nulls, of any encoding) between them, a null item
    /// as an empty string, or with <paramref name="skipNulls"/> left out with its separator: views, the long ones in the scratch. Null where the list or the separator is.
    /// </summary>
    public static ColumnBlock Join(in ColumnBlock lists, in ColumnBlock separators, bool skipNulls, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        int length = lists.Length;
        if (lists.Storage == StorageType.Null || separators.Storage == StorageType.Null) return ColumnBlock.Nulls(length);
        ColumnBlock items = lists.Items, between = separators.Encoding == BlockEncoding.Dictionary ? BlockKernels.Flatten(separators, separators.Storage, scratch) : separators;
        int step = between.Encoding == BlockEncoding.Constant ? 0 : 1;
        // (A separator that is null for every row, or for some.)
        if (step == 0 && length > 0 && !IsValid(between, 0)) return ColumnBlock.Nulls(length);
        ulong* joins = lists.Valid;
        if (step == 1 && between.Valid != null)
        {
            Span<ulong> both = scratch.RentMask(length);
            for (int w = 0; w < both.Length; w++) both[w] = between.Valid[w] & (lists.Valid == null ? ulong.MaxValue : lists.Valid[w]);
            fixed (ulong* bits = both) joins = bits; // scratch: native memory, whose address holds
        }
        if (items.Storage is not (StorageType.Null or StorageType.Views or StorageType.Offsets)) throw new ArgumentException($"Items of {items.Storage} joined as strings.");
        int* offsets = (int*)lists.Values;
        int first = length == 0 ? 0 : offsets[0];
        long bytes = 0;
        for (int i = 0; i < length; i++)
        {
            if (!Has(wanted, i) || !IsSet(joins, i)) continue;
            int from = offsets[i] - first, end = offsets[i + 1] - first;
            if (end - from > 1) bytes += (long)(end - from - 1) * between.Bytes(i * step).Length;
            for (int k = from; k < end; k++)
            {
                if (IsValid(items, k)) bytes += items.Bytes(k).Length;
            }
        }
        if (bytes > int.MaxValue) throw new NotSupportedException($"The strings of the lists of {length} rows joined are {bytes} bytes: more than 2 GB in one block.");
        byte* text = scratch.RentPointer<byte>((int)Math.Max(1, bytes));
        Int128* views = scratch.RentPointer<Int128>(length);
        int written = 0;
        for (int i = 0; i < length; i++)
        {
            int start = written;
            bool joined = false;
            if (Has(wanted, i) && IsSet(joins, i))
            {
                ReadOnlySpan<byte> separator = between.Bytes(i * step);
                for (int k = offsets[i] - first, end = offsets[i + 1] - first, from = k; k < end; k++)
                {
                    bool valid = IsValid(items, k);
                    if (skipNulls && !valid) continue;
                    // (With nulls skipped: behind an item written, which the bytes written since the row's start tell,
                    // or an empty one, which they do not: the flag.)
                    if (skipNulls ? joined : k > from)
                    {
                        separator.CopyTo(new Span<byte>(text + written, separator.Length));
                        written += separator.Length;
                    }
                    joined = true;
                    if (!valid) continue;
                    ReadOnlySpan<byte> item = items.Bytes(k);
                    item.CopyTo(new Span<byte>(text + written, item.Length));
                    written += item.Length;
                }
            }
            views[i] = NativeBinaryViewBuilder.View(new ReadOnlySpan<byte>(text + start, written - start), 0, start);
        }
        ColumnBlock result = ColumnBlock.Flat(StorageType.Views, views, joins, length);
        result.Buffers = scratch.RentPointer<BytesBuffer>(1);
        *result.Buffers = new(text, written);
        result.BufferCount = 1;
        return result;

        static bool IsSet(ulong* valid, int row) => valid == null || (valid[row >> 6] >> (row & 63) & 1) != 0;
    }

    /// <summary>
    /// A list for each row of the row's values of <paramref name="parts"/>, in their order (blocks of the rows of one
    /// storage or of nulls, of any encoding): never null, a null value a null item.
    /// </summary>
    public static ColumnBlock Of(ReadOnlySpan<ColumnBlock> parts, int length, BlockScratch scratch)
    {
        int count = parts.Length;
        Span<ColumnBlock> plain = scratch.Rent<ColumnBlock>(count);
        for (int p = 0; p < count; p++) plain[p] = parts[p].Encoding == BlockEncoding.Dictionary ? BlockKernels.Flatten(parts[p], parts[p].Storage, scratch) : parts[p];
        long all = (long)count * length;
        if (all > int.MaxValue) throw new NotSupportedException($"Lists of {count} items for {length} rows: more items than a block holds.");
        int* offsets = scratch.RentPointer<int>(length + 1), from = scratch.RentPointer<int>((int)Math.Max(1, all)), rows = scratch.RentPointer<int>((int)Math.Max(1, all));
        for (int i = 0; i <= length; i++) offsets[i] = i * count;
        for (int i = 0, k = 0; i < length; i++)
        {
            for (int p = 0; p < count; p++, k++) (from[k], rows[k]) = (p, plain[p].Encoding == BlockEncoding.Constant ? 0 : i);
        }
        ColumnBlock* items = scratch.RentPointer<ColumnBlock>(1);
        *items = NestedBlocks.Gather(plain, from, rows, (int)all, scratch);
        return new ColumnBlock { Storage = StorageType.List, Values = offsets, Length = length, Entries = items };
    }
}
