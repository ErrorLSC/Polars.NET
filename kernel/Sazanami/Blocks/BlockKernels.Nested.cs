using System.Numerics;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Blocks;

// Lists and structs moved: the rows of a list as new offsets from 0 and its items moved in turn, the fields of a struct each as the struct.
internal static unsafe partial class BlockKernels
{
    private static ColumnBlock CompactNested(in ColumnBlock block, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch)
    {
        ColumnBlock result = block;
        result.Length = kept;
        result.Valid = CompactValid(block, keep, kept, scratch);
        if (block.Storage == StorageType.Struct)
        {
            result.Entries = scratch.RentPointer<ColumnBlock>(block.Width);
            for (int f = 0; f < block.Width; f++) result.Entries[f] = Compact(block.Field(f), keep, kept, scratch);
            return result;
        }
        int* from = (int*)block.Values, offsets = scratch.RentPointer<int>(kept + 1);
        int first = from[0], items = from[block.Length] - first, taken = KeptItems(from, block.Length, keep, offsets, out ulong* itemsKept, scratch);
        result.Values = offsets;
        result.Entries = scratch.RentPointer<ColumnBlock>(1);
        *result.Entries = taken == items ? block.Items : Compact(block.Items, new ReadOnlySpan<ulong>(itemsKept, Masks.Words(items)), taken, scratch);
        return result;
    }

    /// <summary>
    /// Of lists given by their <paramref name="offsets"/> (one more than the <paramref name="length"/> rows), those that
    /// <paramref name="keep"/> has the bits of: their offsets from 0 into <paramref name="kept"/> (one more than them) and the
    /// bits of their items, counted from the first row's first, into <paramref name="itemsKept"/>. Returns the items kept.
    /// </summary>
    public static int KeptItems(int* offsets, int length, ReadOnlySpan<ulong> keep, int* kept, out ulong* itemsKept, BlockScratch scratch)
    {
        int first = offsets[0], items = offsets[length] - first, at = 0, k = 0;
        Span<ulong> bits = scratch.RentMask(items);
        bits.Clear();
        kept[0] = 0;
        for (int w = 0; w < Masks.Words(length); w++)
        {
            ulong rows = keep[w];
            while (rows != 0)
            {
                // Rows kept that follow each other: their items are one run.
                int start = BitOperations.TrailingZeroCount(rows), run = BitOperations.TrailingZeroCount(~(rows >> start));
                int row = (w << 6) + start, from = offsets[row] - first, count = offsets[row + run] - first - from;
                if (count > 0) Masks.SetRange(bits, from, count);
                for (int i = 1; i <= run; i++) kept[++k] = at + (offsets[row + i] - first - from);
                at += count;
                rows = run == 64 ? 0 : rows & ~(((1UL << run) - 1) << start);
            }
        }
        fixed (ulong* words = bits) itemsKept = words; // scratch: native memory, whose address holds
        return at;
    }

    private static ColumnBlock TakeNested(in ColumnBlock block, int* rows, int count, bool nullRows, ColumnBlock result, BlockScratch scratch)
    {
        if (block.Storage == StorageType.Struct)
        {
            result.Entries = scratch.RentPointer<ColumnBlock>(block.Width);
            for (int f = 0; f < block.Width; f++) result.Entries[f] = Take(block.Field(f), rows, count, nullRows, scratch);
            return result;
        }
        int* from = (int*)block.Values, offsets = scratch.RentPointer<int>(count + 1);
        int first = from[0];
        long total = 0;
        offsets[0] = 0;
        for (int i = 0; i < count; i++)
        {
            int row = rows[i];
            if (row >= 0) total += from[row + 1] - from[row];
            offsets[i + 1] = (int)total;
        }
        if (total > int.MaxValue) throw new NotSupportedException($"A query that takes {count} rows whose lists hold {total} items at once (rows of a join that match many others, or of a sort): more than a column of lists holds.");
        int* items = scratch.RentPointer<int>((int)total);
        for (int i = 0, at = 0; i < count; i++)
        {
            int row = rows[i];
            if (row < 0) continue;
            for (int item = from[row] - first, end = from[row + 1] - first; item < end; item++) items[at++] = item;
        }
        result.Values = offsets;
        result.Entries = scratch.RentPointer<ColumnBlock>(1);
        *result.Entries = Take(block.Items, items, (int)total, nullRows: false, scratch);
        return result;
    }
}
