using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Sazanami.Blocks;

// Numbers a step apart: how many each row has, and the indices of as many, as lists or as rows.
internal static unsafe partial class ListBlocks
{
    /// <summary>
    /// For each row how many of the numbers <paramref name="firsts"/>, a step (<paramref name="steps"/>) apart, come before <paramref name="stops"/>, or with
    /// <paramref name="includesStop"/> up to it (<see cref="Series.Count"/>; blocks of Int64 values or of nulls, of any encoding): null where one of the three is.
    /// <paramref name="failed"/>: the rows whose step is 0 or that have more numbers than an Int64 counts (null: none), which hold 0.
    /// </summary>
    public static ColumnBlock SeriesCounts(in ColumnBlock firsts, in ColumnBlock stops, in ColumnBlock steps, bool includesStop, BlockScratch scratch, out ulong* failed)
    {
        failed = null;
        int length = firsts.Length, words = Masks.Words(length);
        if (firsts.Storage == StorageType.Null || stops.Storage == StorageType.Null || steps.Storage == StorageType.Null) return ColumnBlock.Nulls(length);
        ColumnBlock a = BlockKernels.Flatten(firsts, StorageType.Int64, scratch), b = BlockKernels.Flatten(stops, StorageType.Int64, scratch), c = BlockKernels.Flatten(steps, StorageType.Int64, scratch);
        ulong* valid = null;
        if (a.Valid != null || b.Valid != null || c.Valid != null)
        {
            valid = scratch.RentPointer<ulong>(words);
            Span<ulong> all = new(valid, words);
            Masks.Fill(all, length, true);
            if (a.Valid != null) Masks.And(all, new(a.Valid, words));
            if (b.Valid != null) Masks.And(all, new(b.Valid, words));
            if (c.Valid != null) Masks.And(all, new(c.Valid, words));
        }
        long* counts = scratch.RentPointer<long>(length); // every row is written
        long* first = (long*)a.Values, stop = (long*)b.Values, step = (long*)c.Values;
        for (int i = 0; i < length; i++)
        {
            // (What a null row holds is no number of it.)
            counts[i] = valid != null && (valid[i >> 6] >> (i & 63) & 1) == 0 ? 0 : Series.Count(first[i], stop[i], step[i], includesStop);
            if (counts[i] >= 0) continue;
            if (failed == null)
            {
                failed = scratch.RentPointer<ulong>(words);
                new Span<ulong>(failed, words).Clear();
            }
            failed[i >> 6] |= 1UL << (i & 63);
            counts[i] = 0;
        }
        return ColumnBlock.Flat(StorageType.Int64, counts, valid, length);
    }

    /// <summary>
    /// For each row of <paramref name="rows"/> (a mask) the numbers from 0 up to its count, as a list: null for a null count, without items on the other rows.
    /// The lists of a block have at most <paramref name="most"/> items: <paramref name="past"/> is the first row that has more with those before it (-1: none), which and those behind it have none.
    /// </summary>
    public static ColumnBlock Indices(in ColumnBlock counts, ReadOnlySpan<ulong> rows, int most, BlockScratch scratch, out int past)
    {
        past = -1;
        int length = counts.Length;
        if (counts.Storage == StorageType.Null) return ColumnBlock.Nulls(length);
        ColumnBlock flat = BlockKernels.Flatten(counts, StorageType.Int64, scratch);
        long* values = (long*)flat.Values;
        int* offsets = scratch.RentPointer<int>(length + 1);
        offsets[0] = 0;
        for (int i = 0; i < length; i++)
        {
            long count = past < 0 && Has(rows, i) && (flat.Valid == null || (flat.Valid[i >> 6] >> (i & 63) & 1) != 0) ? values[i] : 0;
            if (count > most - offsets[i]) (past, count) = (i, 0);
            offsets[i + 1] = offsets[i] + (int)count;
        }
        long* numbers = scratch.RentPointer<long>(Math.Max(1, offsets[length]));
        for (int i = 0; i < length; i++) Series.Fill(new Span<long>(numbers + offsets[i], offsets[i + 1] - offsets[i]), 0, 1);
        ColumnBlock* items = scratch.RentPointer<ColumnBlock>(1);
        *items = ColumnBlock.Flat(StorageType.Int64, numbers, null, offsets[length]);
        return new ColumnBlock { Storage = StorageType.List, Values = offsets, Valid = flat.Valid, Length = length, Entries = items };
    }

    /// <summary>
    /// The rows a block of counts (flat Int64 values, or nulls) explodes into, as <see cref="Exploded"/> does those of the lists <see cref="Indices"/> would make of them, without
    /// making them: for each one the row it comes from (<paramref name="rows"/>) and its number from 0 (<paramref name="indices"/>; no value where <paramref name="valid"/> has its bit
    /// clear). <paramref name="valid"/> has room for <paramref name="most"/> bits, and is written where <paramref name="nulls"/>.
    /// </summary>
    public static int Counted(in ColumnBlock counts, ReadOnlySpan<ulong> wanted, bool emptyAsNull, bool keepNulls, ref int row, ref long index, int* rows, long* indices, ulong* valid, int most, out bool nulls)
    {
        long* values = counts.Storage == StorageType.Int64 ? (long*)counts.Values : null;
        int count = 0;
        nulls = false;
        for (; row < counts.Length; row++, index = 0)
        {
            if (!wanted.IsEmpty && (wanted[row >> 6] >> (row & 63) & 1) == 0) continue;
            bool isNull = values == null || counts.Valid != null && (counts.Valid[row >> 6] >> (row & 63) & 1) == 0;
            long length = isNull ? 0 : values[row];
            if (length == 0)
            {
                if (!(isNull ? keepNulls : emptyAsNull)) continue;
                if (count == most) return count;
                if (!nulls) Masks.Fill(new(valid, Masks.Words(most)), most, true);
                nulls = true;
                valid[count >> 6] &= ~(1UL << (count & 63));
                (rows[count], indices[count]) = (row, 0);
                count++;
                continue;
            }
            int taken = (int)Math.Min(length - index, most - count);
            new Span<int>(rows + count, taken).Fill(row);
            Series.Fill(new Span<long>(indices + count, taken), index, 1);
            count += taken;
            index += taken;
            if (index < length) return count; // no room for the rest of them
        }
        return count;
    }
}
