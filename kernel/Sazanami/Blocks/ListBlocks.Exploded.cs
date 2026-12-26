namespace Kaminari.Sazanami.Blocks;

// Rows made of the items of lists: a row for each item, the other columns of its row beside it.
internal static unsafe partial class ListBlocks
{
    /// <summary>
    /// The rows a block of lists (or of nulls) explodes into, some at a time: for each one the row it comes from (<paramref name="rows"/>)
    /// and the number of its item among the block's items (<paramref name="items"/>; -1: none, a null). A list gives a row for each of
    /// its items, in their order; one without items gives one row without an item where <paramref name="emptyAsNull"/>, a null list
    /// where <paramref name="keepNulls"/>, else none. Rows not <paramref name="wanted"/> (empty: all are) give none.
    /// The first call starts at <paramref name="row"/> 0 with <paramref name="item"/> 0 (the items of that row's list taken so far); each
    /// moves both on to where the next goes on, and the block is done once the row is its length. At most <paramref name="most"/> rows
    /// are written a call (the count is returned); <paramref name="nulls"/> says whether one of them has no item.
    /// </summary>
    public static int Exploded(in ColumnBlock lists, ReadOnlySpan<ulong> wanted, bool emptyAsNull, bool keepNulls, ref int row, ref int item, int* rows, int* items, int most, out bool nulls)
    {
        if (lists.Storage is not (StorageType.List or StorageType.Null)) throw new ArgumentException($"Rows made of the items of {lists.Storage} values.", nameof(lists));
        int* offsets = lists.Storage == StorageType.List ? (int*)lists.Values : null;
        ulong* valid = lists.Valid;
        int count = 0;
        nulls = false;
        for (; row < lists.Length; row++, item = 0)
        {
            if (!wanted.IsEmpty && (wanted[row >> 6] >> (row & 63) & 1) == 0) continue;
            // (A null list may have items where it lies: they are not its.)
            bool isNull = offsets == null || valid != null && (valid[row >> 6] >> (row & 63) & 1) == 0;
            int length = isNull ? 0 : offsets[row + 1] - offsets[row];
            if (length == 0)
            {
                if (!(isNull ? keepNulls : emptyAsNull)) continue;
                if (count == most) return count;
                (rows[count], items[count]) = (row, -1);
                count++;
                nulls = true;
                continue;
            }
            int first = offsets[row] - offsets[0] + item, taken = Math.Min(length - item, most - count);
            for (int i = 0; i < taken; i++) (rows[count + i], items[count + i]) = (row, first + i);
            count += taken;
            item += taken;
            if (item < length) return count; // no room for the rest of them
        }
        return count;
    }
}
