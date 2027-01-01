using Apache.Arrow.Types;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Grouping;

namespace Kaminari.Sazanami.Blocks;

// How often each item of a list comes, and the one that comes most often.
internal static unsafe partial class ListBlocks
{
    // The most items of a list that are put in order to be counted: those of a longer one are looked up.
    private const int CountedInOrder = 32;

    private const int CountedAtOnce = 2048;

    /// <summary>
    /// The item of each list (of the type <paramref name="type"/>) that comes most often, null items passed over: of several that come as often the least in the
    /// rule's order (<see cref="Compare"/>), or with <paramref name="greatest"/> the greatest. Null for a list without such an item.
    /// </summary>
    public static ColumnBlock Mode(in ColumnBlock lists, IArrowType type, bool greatest, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        int length = lists.Length;
        if (lists.Storage == StorageType.Null || lists.Items.Storage == StorageType.Null) return ColumnBlock.Nulls(length);
        ColumnBlock items = lists.Items;
        int* offsets = (int*)lists.Values, picked = scratch.RentPointer<int>(length), numbers = stackalloc int[CountedInOrder];
        int first = length == 0 ? 0 : offsets[0];
        ByValue order = new(items, greatest);
        KeyGroups? values = null;
        using NativeArray<int> counts = new(), firsts = new();
        using BlockScratch counted = new();
        try
        {
            for (int i = 0; i < length; i++)
            {
                picked[i] = -1;
                if (!Has(wanted, i) || !IsValid(lists, i)) continue;
                if (offsets[i + 1] - offsets[i] > CountedInOrder)
                {
                    // (A table that held far more values than this list has items costs more to empty than a new one.)
                    if (values?.Count > 1024 + 4L * (offsets[i + 1] - offsets[i]))
                    {
                        values.Dispose();
                        values = null;
                    }
                    if (values is null) values = new(1);
                    else values.Clear();
                    picked[i] = MostFrequent(items, type, offsets[i] - first, offsets[i + 1] - first, order, values, counts, firsts, counted);
                    continue;
                }
                int count = 0;
                for (int k = offsets[i] - first; k < offsets[i + 1] - first; k++)
                {
                    if (IsValid(items, k)) numbers[count++] = k;
                }
                new Span<int>(numbers, count).Sort(order);
                // The longest run of equal items, the first of those as long.
                int most = 0;
                for (int start = 0, end; start < count; start = end)
                {
                    for (end = start + 1; end < count && Compare(items, numbers[start], items, numbers[end]) == 0; end++) { }
                    if (end - start <= most) continue;
                    most = end - start;
                    picked[i] = numbers[start];
                }
            }
        }
        finally
        {
            values?.Dispose();
        }
        return BlockKernels.Take(items, picked, length, nullRows: true, scratch);
    }

    // The place of the most frequent of the items `from` to `end`, the first in `order` of several; -1: all are null.
    private static int MostFrequent(in ColumnBlock items, IArrowType type, int from, int end, in ByValue order, KeyGroups values, NativeArray<int> counts, NativeArray<int> firsts, BlockScratch scratch)
    {
        int known = Tallied(items, type, from, end, values, counts, firsts, scratch), best = -1;
        for (int v = 0; v < known; v++)
        {
            if (best < 0 || counts.At(v) > counts.At(best) || counts.At(v) == counts.At(best) && order.Compare(firsts.At(v), firsts.At(best)) < 0) best = v;
        }
        return best < 0 ? -1 : firsts.At(best);
    }

    // Counts the items `from` to `end` that are not null. Each value is numbered as it appears in `values`, which knows none: how often it comes, and the place it first has. How many there are.
    private static int Tallied(in ColumnBlock items, IArrowType type, int from, int end, KeyGroups values, NativeArray<int> counts, NativeArray<int> firsts, BlockScratch scratch)
    {
        int known = 0;
        for (int at = from; at < end;)
        {
            scratch.Reset();
            int* rows = scratch.RentPointer<int>(CountedAtOnce), numbers = scratch.RentPointer<int>(CountedAtOnce);
            int taken = 0;
            for (; at < end && taken < CountedAtOnce; at++)
            {
                rows[taken] = at;
                if (IsValid(items, at)) taken++;
            }
            if (taken == 0) break;
            values.Assign([BlockKernels.Take(items, rows, taken, nullRows: false, scratch)], [type], new(numbers, taken), scratch);
            counts.Grow(values.Count, known);
            firsts.Grow(values.Count, known);
            for (int r = 0; r < taken; r++)
            {
                int value = numbers[r];
                if (value == known)
                {
                    (counts.At(value), firsts.At(value)) = (0, rows[r]);
                    known++;
                }
                counts.At(value)++;
            }
        }
        return known;
    }

    /// <summary>What <paramref name="rule"/> says of how often each item (of the type <paramref name="type"/>) of each list comes, null items passed over (<see cref="ValueCounts"/>): null for a list without others.</summary>
    public static ColumnBlock Counted(in ColumnBlock lists, IArrowType type, CountRule rule, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        int length = lists.Length;
        if (lists.Storage == StorageType.Null || lists.Items.Storage == StorageType.Null) return ColumnBlock.Nulls(length);
        ColumnBlock items = lists.Items;
        int* offsets = (int*)lists.Values, starts = scratch.RentPointer<int>(length + 1), rows = scratch.RentPointer<int>(items.Length), numbers = stackalloc int[CountedInOrder];
        long* often = scratch.RentPointer<long>(items.Length);
        int first = length == 0 ? 0 : offsets[0], total = 0;
        ByValue order = new(items, false);
        KeyGroups? values = null;
        using NativeArray<int> counts = new(), firsts = new();
        using BlockScratch counted = new();
        try
        {
            for (int i = 0; i < length; i++)
            {
                starts[i] = total;
                if (!Has(wanted, i) || !IsValid(lists, i)) continue;
                int from = offsets[i] - first, end = offsets[i + 1] - first, begun = total;
                if (end - from > CountedInOrder)
                {
                    // (As above.)
                    if (values?.Count > 1024 + 4L * (end - from))
                    {
                        values.Dispose();
                        values = null;
                    }
                    if (values is null) values = new(1);
                    else values.Clear();
                    for (int v = 0, known = Tallied(items, type, from, end, values, counts, firsts, counted); v < known; v++) (rows[total], often[total++]) = (firsts.At(v), counts.At(v));
                    continue;
                }
                // In order, equal ones as they came: the first of each value is the one it is known by.
                int count = 0;
                for (int k = from; k < end; k++)
                {
                    if (IsValid(items, k)) numbers[count++] = k;
                }
                new Span<int>(numbers, count).Sort(order);
                for (int start = 0, next; start < count; start = next)
                {
                    for (next = start + 1; next < count && Compare(items, numbers[start], items, numbers[next]) == 0; next++) { }
                    (rows[total], often[total++]) = (numbers[start], next - start);
                }
                new Span<int>(rows + begun, total - begun).Sort(new Span<long>(often + begun, total - begun)); // by the first places, as they are numbered above
            }
        }
        finally
        {
            values?.Dispose();
        }
        starts[length] = total;
        return ValueCounts.Read(rule, items, rows, often, starts, length, scratch);
    }
}
