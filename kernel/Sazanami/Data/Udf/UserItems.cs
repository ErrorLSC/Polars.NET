using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Data.Udf;

/// <summary>
/// The items of each row of a block of lists, read as values of .NET: all of the block's side by side, and where those of a row lie among them. What is made of them (an array for a
/// method, a state a fold goes through) is its reader's. Holds memory of the scratch, and <paramref name="items"/>.
/// </summary>
internal readonly unsafe struct ItemRanges<T>(UserBuffer<T> items, ColumnBlock lists)
{
    private readonly int* _offsets = (int*)lists.Values;

    /// <summary>Reads the items of <paramref name="rows"/>.</summary>
    public static ItemRanges<T> Load(UserBuffer<T> items, in ColumnBlock lists, ReadOnlySpan<ulong> rows, int length, BlockScratch scratch)
    {
        ItemRanges<T> ranges = new(items, lists);
        if (lists.Storage == StorageType.Null) return ranges;
        ColumnBlock all = lists.Items;
        Span<ulong> wanted = scratch.RentMask(all.Length);
        bool isAll = Masks.IsFull(rows, length);
        Masks.Fill(wanted, all.Length, isAll);
        for (int row = isAll ? length : Masks.NextSet(rows, 0, length); row < length; row = Masks.NextSet(rows, row + 1, length))
        {
            if (ranges.Of(row, out int first, out int count) && count > 0) Masks.SetRange(wanted, first, count);
        }
        items.Load(all, wanted, all.Length, scratch);
        return ranges;
    }

    /// <summary>Where the items of a row lie; false for a list that is null.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool Of(int row, out int first, out int count)
    {
        if (!NestedBlocks.IsValid(lists, row))
        {
            first = count = 0;
            return false;
        }
        (first, count) = (_offsets[row] - _offsets[0], _offsets[row + 1] - _offsets[row]);
        return true;
    }

    /// <summary>The value of each item of the block, by its place.</summary>
    public UserColumn<T> Items => items.Column;
}

/// <summary>Several values for each row, as a parameter takes them: an array of its own for each call, or a List.</summary>
internal sealed unsafe class ItemsBuffer<TItems, T>(UserBuffer<T> items) : UserBuffer<TItems> where TItems : class
{
    public override void LeaveOut(in ColumnBlock block, Span<ulong> rows, int length, BlockScratch scratch)
    {
        if (block.Storage == StorageType.Null) return;
        ColumnBlock all = block.Items;
        if (all.AllValid && all.Storage != StorageType.Struct) return;
        Span<ulong> there = scratch.RentMask(all.Length);
        Masks.Fill(there, all.Length, true);
        items.LeaveOut(all, there, all.Length, scratch);
        if (Masks.IsFull(there, all.Length)) return;
        ItemRanges<T> ranges = new(items, block);
        for (int row = Masks.NextSet(rows, 0, length); row < length; row = Masks.NextSet(rows, row + 1, length))
        {
            if (ranges.Of(row, out int first, out int count) && Masks.NextClear(there, first, first + count) < first + count) rows[row >> 6] &= ~(1UL << (row & 63));
        }
    }

    public override void Load(in ColumnBlock block, ReadOnlySpan<ulong> rows, int length, BlockScratch scratch)
    {
        Begin(length, scratch);
        ItemRanges<T> ranges = ItemRanges<T>.Load(items, block, rows, length, scratch);
        for (int row = Masks.NextSet(rows, 0, length); row < length; row = Masks.NextSet(rows, row + 1, length))
        {
            Column.Set(row, ranges.Of(row, out int first, out int count) ? Made(ranges.Items.Slice(first, count)) : null!);
        }
    }

    // (A method may keep what it is given, or change it.)
    private static TItems Made(ReadOnlySpan<T> values)
    {
        if (typeof(TItems) != typeof(List<T>)) return (TItems)(object)values.ToArray();
        List<T> list = [];
        CollectionsMarshal.SetCount(list, values.Length);
        values.CopyTo(CollectionsMarshal.AsSpan(list));
        return (TItems)(object)list;
    }

    public override bool Holds => typeof(TItems).IsInterface;

    public override TItems Held(TItems value) => value is null or T[] or List<T> ? value! : (TItems)(object)((IEnumerable<T>)value).ToArray();

    private static ReadOnlySpan<T> Given(TItems value) => value is T[] array ? array : CollectionsMarshal.AsSpan((List<T>)(object)value);

    public override ColumnBlock Store(Span<ulong> rows, int length, BlockScratch scratch)
    {
        int* offsets = scratch.RentPointer<int>(length + 1);
        long total = 0;
        offsets[0] = 0;
        for (int row = 0; row < length; row++)
        {
            if ((rows[row >> 6] >> (row & 63) & 1) != 0)
            {
                if (Column[row] is { } value) total += Given(value).Length;
                else rows[row >> 6] &= ~(1UL << (row & 63));
            }
            if (total > int.MaxValue) throw new InvalidOperationException($"A method gave more than {int.MaxValue} items for {length} rows.");
            offsets[row + 1] = (int)total;
        }
        items.Begin((int)total, scratch);
        for (int row = Masks.NextSet(rows, 0, length); row < length; row = Masks.NextSet(rows, row + 1, length)) items.Column.Write(offsets[row], Given(Column[row]));
        Span<ulong> all = scratch.RentMask((int)total);
        Masks.Fill(all, (int)total, true);
        ColumnBlock* made = scratch.RentPointer<ColumnBlock>(1);
        *made = items.Store(all, (int)total, scratch);
        ColumnBlock lists = ColumnBlock.Flat(StorageType.List, offsets, Masks.IsFull(rows, length) ? null : (ulong*)Unsafe.AsPointer(ref MemoryMarshal.GetReference(rows)), length); // (the mask is scratch: native memory)
        lists.Entries = made;
        return lists;
    }

    public override void Dispose() => items.Dispose();
}
