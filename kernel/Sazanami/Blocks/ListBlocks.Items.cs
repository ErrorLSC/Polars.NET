using System.Numerics;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Blocks;

// Lists and what is worked out for their items, a block of all of them: the lists a program is run over the items of
// (Own), and what becomes of them with its results: other items in their place, some of the items, whether one or every
// item is what was asked for. A null list gives a null.
internal static unsafe partial class ListBlocks
{
    /// <summary>
    /// The lists whose items, one behind another, are those of the rows <paramref name="wanted"/> alone: a list of another row has none, and
    /// neither has a null list (one may have items where it lies). Themselves where that is so already.
    /// </summary>
    public static ColumnBlock Own(in ColumnBlock lists, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        int length = lists.Length;
        if (lists.Storage == StorageType.Null || length == 0 || lists.Valid == null && wanted.IsEmpty) return lists;
        int* offsets = (int*)lists.Values;
        int row = 0;
        while (row < length && (offsets[row] == offsets[row + 1] || Has(wanted, row) && IsValid(lists, row))) row++;
        if (row == length) return lists;
        int* made = scratch.RentPointer<int>(length + 1), taken = scratch.RentPointer<int>(offsets[length] - offsets[0]);
        int first = offsets[0], total = 0;
        for (int i = 0; i < length; i++)
        {
            made[i] = total;
            if (!Has(wanted, i) || !IsValid(lists, i)) continue;
            for (int k = offsets[i] - first; k < offsets[i + 1] - first; k++) taken[total++] = k;
        }
        made[length] = total;
        return Made(lists, made, taken, total, lists.Valid, scratch);
    }

    /// <summary>The lists with <paramref name="items"/> in the place of theirs, one for each, in their order.</summary>
    public static ColumnBlock With(in ColumnBlock lists, in ColumnBlock items, BlockScratch scratch)
    {
        ColumnBlock with = lists;
        with.Entries = scratch.RentPointer<ColumnBlock>(1);
        *with.Entries = items;
        return with;
    }

    /// <summary>Of each list the items that <paramref name="kept"/> has the bits of, in their order.</summary>
    public static ColumnBlock Filter(in ColumnBlock lists, ReadOnlySpan<ulong> kept, BlockScratch scratch)
    {
        if (lists.Storage == StorageType.Null) return lists;
        int count = Masks.Count(kept);
        ColumnBlock items = lists.Items;
        if (count == items.Length) return lists;
        // The bits before each word, so that those before any item are one count away.
        int words = kept.Length, length = lists.Length;
        int* before = scratch.RentPointer<int>(words + 1), offsets = (int*)lists.Values, made = scratch.RentPointer<int>(length + 1);
        before[0] = 0;
        for (int w = 0; w < words; w++) before[w + 1] = before[w] + BitOperations.PopCount(kept[w]);
        for (int i = 0; i <= length; i++)
        {
            int at = offsets[i] - offsets[0];
            made[i] = before[at >> 6] + ((at & 63) == 0 ? 0 : BitOperations.PopCount(kept[at >> 6] << (64 - (at & 63))));
        }
        return With(new ColumnBlock { Storage = StorageType.List, Values = made, Valid = lists.Valid, Length = length }, BlockKernels.Compact(items, kept, count, scratch), scratch);
    }

    /// <summary>Whether one item of each list has its bit in <paramref name="isTrue"/>, or with <paramref name="all"/> every one (as in a list without items).</summary>
    public static ColumnBlock Quantified(in ColumnBlock lists, ReadOnlySpan<ulong> isTrue, bool all, BlockScratch scratch)
    {
        int length = lists.Length;
        if (lists.Storage == StorageType.Null) return ColumnBlock.Nulls(length);
        ReadOnlySpan<ulong> deciding = Deciding(isTrue, lists.Items.Length, all, scratch);
        int* offsets = (int*)lists.Values;
        Span<ulong> result = scratch.RentMask(length);
        result.Clear(); // set by OR
        for (int i = 0, first = length == 0 ? 0 : offsets[0]; i < length; i++)
        {
            int start = offsets[i] - first, end = offsets[i + 1] - first;
            result[i >> 6] |= (Masks.NextSet(deciding, start, end) < end != all ? 1UL : 0) << (i & 63);
        }
        fixed (ulong* bits = result) return ColumnBlock.Flat(StorageType.Bit, bits, lists.Valid, length); // scratch: native memory, whose address holds
    }

    /// <summary>
    /// The items that settle <see cref="Quantified"/> for the list they are of, whatever comes behind them: those with their bit in <paramref name="isTrue"/>, or
    /// with <paramref name="all"/> those without it.
    /// </summary>
    public static ReadOnlySpan<ulong> Deciding(ReadOnlySpan<ulong> isTrue, int items, bool all, BlockScratch scratch)
    {
        if (!all) return isTrue;
        Span<ulong> isNot = scratch.RentMask(items);
        isTrue.CopyTo(isNot);
        Masks.Not(isNot, items);
        return isNot;
    }
}
