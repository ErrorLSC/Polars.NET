namespace Kaminari.Sazanami.Blocks;

// Lists side by side, the numbers of a list's items, and a map of a list of entries.
internal static unsafe partial class ListBlocks
{
    /// <summary>The numbers of each list's items, from 1, as 64-bit integers: lists that lie as those of <paramref name="lists"/> do, null where they are.</summary>
    public static ColumnBlock Numbers(in ColumnBlock lists, BlockScratch scratch)
    {
        int length = lists.Length;
        if (lists.Storage == StorageType.Null) return lists;
        int* offsets = (int*)lists.Values, made = scratch.RentPointer<int>(length + 1);
        int first = length == 0 ? 0 : offsets[0], all = length == 0 ? 0 : offsets[length] - first;
        long* numbers = scratch.RentPointer<long>(Math.Max(1, all));
        made[0] = 0;
        for (int i = 0; i < length; i++)
        {
            made[i + 1] = offsets[i + 1] - first;
            for (int k = made[i]; k < made[i + 1]; k++) numbers[k] = k - made[i] + 1;
        }
        ColumnBlock* items = scratch.RentPointer<ColumnBlock>(1);
        *items = ColumnBlock.Flat(StorageType.Int64, numbers, null, all);
        return new ColumnBlock { Storage = StorageType.List, Values = made, Valid = lists.Valid, Length = length, Entries = items };
    }

    /// <summary>
    /// For each row a list of structs, the items of <paramref name="lists"/> side by side, a field each: as many as the longest list has, with
    /// nulls for what another lacks, or with <paramref name="shortest"/> as the shortest. A null list has no items; a row whose lists are all null has a null one.
    /// The items stay where they lie where each row's lists have the same number.
    /// </summary>
    /// <exception cref="NotSupportedException">The lists made have more items than a block holds.</exception>
    public static ColumnBlock Zip(ReadOnlySpan<ColumnBlock> lists, bool shortest, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        int length = lists[0].Length, width = lists.Length;
        ColumnBlock* fields = scratch.RentPointer<ColumnBlock>(width), items = scratch.RentPointer<ColumnBlock>(1);
        int* made = scratch.RentPointer<int>(length + 1);
        if (AreEven(lists))
        {
            if (lists[0].Storage == StorageType.Null) return ColumnBlock.Nulls(length);
            int* offsets = (int*)lists[0].Values;
            for (int i = 0; i <= length; i++) made[i] = length == 0 ? 0 : offsets[i] - offsets[0];
            for (int f = 0; f < width; f++) fields[f] = lists[f].Items;
            return Of(lists[0].Valid, made[length]);
        }
        Span<ulong> valid = scratch.RentMask(length);
        valid.Clear();
        long total = 0;
        for (int i = 0; i < length; i++)
        {
            made[i] = (int)total;
            bool any = false;
            int count = shortest ? int.MaxValue : 0;
            foreach (ref readonly ColumnBlock list in lists)
            {
                any |= IsValid(list, i);
                count = shortest ? Math.Min(count, CountOf(list, i)) : Math.Max(count, CountOf(list, i));
            }
            if (any) valid[i >> 6] |= 1UL << (i & 63);
            if (Has(wanted, i)) total += count;
            if (total > System.Array.MaxLength) throw new NotSupportedException($"Lists put side by side have more than {System.Array.MaxLength} items together.");
        }
        made[length] = (int)total;
        for (int f = 0; f < width; f++)
        {
            if (lists[f].Storage == StorageType.Null)
            {
                fields[f] = ColumnBlock.Nulls((int)total);
                continue;
            }
            // (Every number is written.)
            int* rows = scratch.RentPointer<int>(Math.Max(1, (int)total)), offsets = (int*)lists[f].Values;
            for (int i = 0; i < length; i++)
            {
                int count = CountOf(lists[f], i), from = offsets[i] - offsets[0];
                for (int k = made[i]; k < made[i + 1]; k++) rows[k] = k - made[i] < count ? from + k - made[i] : -1;
            }
            fields[f] = BlockKernels.Take(lists[f].Items, rows, (int)total, nullRows: true, scratch);
        }
        fixed (ulong* bits = valid) return Of(bits, (int)total); // scratch: native memory, whose address holds

        ColumnBlock Of(ulong* valid, int count)
        {
            *items = new() { Storage = StorageType.Struct, Width = width, Length = count, Entries = fields };
            return new() { Storage = StorageType.List, Values = made, Valid = valid, Length = length, Entries = items };
        }

        static int CountOf(in ColumnBlock list, int row) => IsValid(list, row) ? ((int*)list.Values)[row + 1] - ((int*)list.Values)[row] : 0;

        // Whether in each row the lists are all null or none is, and have one number of items where they lie.
        static bool AreEven(ReadOnlySpan<ColumnBlock> lists)
        {
            ColumnBlock first = lists[0];
            foreach (ref readonly ColumnBlock list in lists[1..])
            {
                if (list.Storage != first.Storage) return false;
                if (list.Storage == StorageType.Null) continue;
                int* x = (int*)first.Values, y = (int*)list.Values;
                for (int i = 0; i < list.Length; i++)
                {
                    if (x[i + 1] - x[i] != y[i + 1] - y[i] || IsValid(first, i) != IsValid(list, i)) return false;
                }
            }
            return true;
        }
    }

    /// <summary>
    /// A map of each list of entries (structs of a key and its value): a key that comes again keeps its first place and takes the last value. A row with
    /// a null entry, or one whose key is null, has no map: its bit is set in <paramref name="nullKeys"/> (null: there is no such row) and its map has no entry.
    /// </summary>
    public static ColumnBlock MapOfEntries(in ColumnBlock lists, ReadOnlySpan<ulong> wanted, BlockScratch scratch, out ulong* nullKeys)
    {
        nullKeys = null;
        int length = lists.Length;
        if (lists.Storage == StorageType.Null) return lists;
        ColumnBlock entries = lists.Items;
        bool none = entries.Storage == StorageType.Null;
        ColumnBlock keys = none ? entries : entries.Field(0), values = none ? entries : entries.Field(1);
        int* offsets = (int*)lists.Values, made = scratch.RentPointer<int>(length + 1);
        int first = length == 0 ? 0 : offsets[0], room = Math.Max(1, entries.Length), total = 0;
        // (Each is written before it is read.)
        int* keyOf = scratch.RentPointer<int>(room), valueOf = scratch.RentPointer<int>(room), last = scratch.RentPointer<int>(room), order = scratch.RentPointer<int>(room);
        Span<ulong> failed = scratch.RentMask(length);
        failed.Clear();
        bool fails = false;
        for (int i = 0; i < length; i++)
        {
            made[i] = total;
            if (!Has(wanted, i) || !IsValid(lists, i)) continue;
            int start = offsets[i] - first, end = offsets[i + 1] - first;
            bool nulls = false;
            for (int k = start; k < end; k++) nulls |= !IsValid(entries, k) || !IsValid(keys, k);
            if (nulls)
            {
                failed[i >> 6] |= 1UL << (i & 63);
                fails = true;
                continue;
            }
            // Equal keys side by side, those of one value in the order of their places: the first keeps its place, the last its value.
            Span<int> sorted = new(order, end - start);
            for (int k = 0; k < sorted.Length; k++) (sorted[k], last[start + k]) = (start + k, -1);
            sorted.Sort(new ByValue(keys, false));
            for (int k = 0; k < sorted.Length;)
            {
                int run = k;
                while (++k < sorted.Length && Compare(keys, sorted[run], keys, sorted[k]) == 0)
                {
                }
                last[sorted[run]] = sorted[k - 1];
            }
            for (int k = start; k < end; k++)
            {
                if (last[k] >= 0) (keyOf[total], valueOf[total++]) = (k, last[k]);
            }
        }
        made[length] = total;
        ColumnBlock* fields = scratch.RentPointer<ColumnBlock>(2), items = scratch.RentPointer<ColumnBlock>(1);
        fields[0] = BlockKernels.Take(keys, keyOf, total, nullRows: false, scratch);
        fields[1] = BlockKernels.Take(values, valueOf, total, nullRows: false, scratch);
        *items = new() { Storage = StorageType.Struct, Width = 2, Length = total, Entries = fields };
        if (fails) fixed (ulong* bits = failed) nullKeys = bits; // scratch: native memory, whose address holds
        return new() { Storage = StorageType.List, Values = made, Valid = lists.Valid, Length = length, Entries = items };
    }
}
