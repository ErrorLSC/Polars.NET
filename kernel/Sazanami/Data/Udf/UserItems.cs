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
        items.OpenItems(all, wanted, all.Length, scratch);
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

    /// <summary>The values of the items from the block's item <paramref name="first"/> on.</summary>
    public void Copy(int first, Span<T> to) => items.Copy(first, to);
}

/// <summary>
/// Several values for each row, as a parameter takes them: an array of its own for each call, or a List, made when the method is called. What a method gives is written behind what it gave before
/// as it gives it. So neither the arrays nor the objects in them live longer than a call, however many a block has: held to its end each would be moved by the collector.
/// </summary>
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

    private ItemRanges<T> _ranges;

    // Of results: where each row's items begin, up to the row `_next`, and the rows whose list is there.
    private int* _offsets;
    private ulong* _there;
    private int _next, _total;

    public override void Load(in ColumnBlock block, ReadOnlySpan<ulong> rows, int length, BlockScratch scratch)
    {
        _ranges = ItemRanges<T>.Load(items, block, rows, length, scratch);
        Column = new(this);
    }

    // (A method may keep what it is given, or change it.)
    public override TItems Make(int row)
    {
        if (!_ranges.Of(row, out int first, out int count)) return null!;
        if (typeof(TItems) != typeof(List<T>))
        {
            T[] array = count == 0 ? [] : GC.AllocateUninitializedArray<T>(count);
            _ranges.Copy(first, array);
            return (TItems)(object)array;
        }
        List<T> list = [];
        CollectionsMarshal.SetCount(list, count);
        _ranges.Copy(first, CollectionsMarshal.AsSpan(list));
        return (TItems)(object)list;
    }

    public override void BeginResults(int length, BlockScratch scratch)
    {
        (_next, _total) = (0, 0);
        _offsets = scratch.RentPointer<int>(length + 1);
        _there = scratch.RentPointer<ulong>(Masks.Words(length));
        new Span<ulong>(_there, Masks.Words(length)).Clear();
        items.BeginItems(scratch);
    }

    public override bool Takes => true;

    public override void Take(int row, TItems value)
    {
        // (Items of a row before that failed while they were read are that row's, whose list is null.)
        while (_next <= row) _offsets[_next++] = _total;
        if (value is null) return;
        if (value is T[] array) Add(array);
        else if (value is List<T> list) Add(CollectionsMarshal.AsSpan(list));
        else
        {
            foreach (T item in (IEnumerable<T>)value) Add(new(in item));
        }
        _there[row >> 6] |= 1UL << (row & 63);
    }

    private void Add(ReadOnlySpan<T> given)
    {
        if (given.Length > int.MaxValue - _total) throw new InvalidOperationException($"A method gave more than {int.MaxValue} items for the rows of a block.");
        items.Add(given);
        _total += given.Length;
    }

    public override ColumnBlock Store(Span<ulong> rows, int length, BlockScratch scratch)
    {
        while (_next <= length) _offsets[_next++] = _total;
        Masks.And(rows, new ReadOnlySpan<ulong>(_there, rows.Length));
        ColumnBlock* made = scratch.RentPointer<ColumnBlock>(1);
        *made = items.StoreItems(scratch);
        ColumnBlock lists = ColumnBlock.Flat(StorageType.List, _offsets, Masks.IsFull(rows, length) ? null : (ulong*)Unsafe.AsPointer(ref MemoryMarshal.GetReference(rows)), length); // (the mask is scratch: native memory)
        lists.Entries = made;
        return lists;
    }

    public override void Dispose() => items.Dispose();
}
