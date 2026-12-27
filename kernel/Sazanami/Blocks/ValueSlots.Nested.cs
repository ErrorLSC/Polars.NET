using Apache.Arrow.Types;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Blocks;

/// <summary>Structs kept by number: the values of each field in slots of their own, under the structs' numbers.</summary>
internal sealed unsafe class StructSlots(ValueSlots[] fields) : ValueSlots
{
    public override long BytesUsed => fields.Sum(static f => f.BytesUsed);

    public override void Grow(int from, int to)
    {
        base.Grow(from, to);
        foreach (ValueSlots field in fields) field.Grow(from, to);
    }

    protected override void Write(in ColumnBlock values, int* slots, BlockScratch scratch)
    {
        // (A block of as many rows as slots: every one, whose numbers are not asked for.)
        for (int f = 0; f < fields.Length; f++) fields[f].Set(values.Field(f), null, slots, values.Length, scratch);
    }

    public override void Set(ValueSlots other, int* from, int* slots, int count)
    {
        base.Set(other, from, slots, count);
        ValueSlots[] others = ((StructSlots)other).Fields;
        for (int f = 0; f < fields.Length; f++) fields[f].Set(others[f], from, slots, count);
    }

    private ValueSlots[] Fields => fields;

    public override void Reserve(int count, int parts)
    {
        base.Reserve(count, parts);
        foreach (ValueSlots field in fields) field.Reserve(count, parts);
    }

    public override void Put(ValueSlots part, int number, int count, int at)
    {
        base.Put(part, number, count, at);
        ValueSlots[] others = ((StructSlots)part).Fields;
        for (int f = 0; f < fields.Length; f++) fields[f].Put(others[f], number, count, at);
    }

    public override void Reorder(ReadOnlySpan<int> order)
    {
        base.Reorder(order);
        foreach (ValueSlots field in fields) field.Reorder(order);
    }

    public override void Clear()
    {
        foreach (ValueSlots field in fields) field.Clear();
    }

    protected override ColumnBlock Values(int start, int length, BlockScratch scratch)
    {
        ColumnBlock* read = scratch.RentPointer<ColumnBlock>(fields.Length);
        for (int f = 0; f < fields.Length; f++) read[f] = fields[f].Read(start, length, scratch);
        return Of(read, length);
    }

    protected override ColumnBlock Values(int* slots, int count, BlockScratch scratch)
    {
        ColumnBlock* read = scratch.RentPointer<ColumnBlock>(fields.Length);
        for (int f = 0; f < fields.Length; f++) read[f] = fields[f].Read(slots, count, scratch);
        return Of(read, count);
    }

    private ColumnBlock Of(ColumnBlock* read, int length) => new() { Storage = StorageType.Struct, Width = fields.Length, Length = length, Entries = read };

    public override void Dispose()
    {
        base.Dispose();
        foreach (ValueSlots field in fields) field.Dispose();
    }
}

/// <summary>
/// Lists (and maps: lists of entries) kept by number: the items lie in slots of their own, those of one list side by side. A list that replaces another takes
/// its place where it is no longer; what is lost so is won back once it is most of the items.
/// </summary>
/// <param name="item">The type of the items.</param>
/// <param name="most">The most items.</param>
internal sealed unsafe class ListSlots(IArrowType item, int most) : ValueSlots
{
    public ListSlots(IArrowType item) : this(item, System.Array.MaxLength)
    {
    }

    private readonly NativeArray<int> _starts = new(), _lengths = new(); // where the items of each list lie, and how many it has
    private readonly NativeArray<int> _partOf = new(); // once it is put together of parts: whose items those are
    private ValueSlots _items = Create(item);
    private int _count, _room; // the slots; those there are for items
    private int _used; // of those for items, the ones given to a list at some time: from the first on
    private long _live; // the items the lists have
    private ValueSlots?[] _parts = []; // once it is put together of parts: the items of each

    private readonly int _width = Width(item);

    private static int Width(IArrowType type) => type switch
    {
        StructType fields => fields.Fields.Sum(static f => Width(f.DataType)),
        NestedType => 2 * sizeof(int),
        NullType or BooleanType => 1,
        _ => StorageTypes.Size(StorageTypes.InBlocks(type)),
    };

    public override long BytesUsed => (long)_used * _width + _items.BytesUsed;

    /// <summary>The slots there are for items: for tests.</summary>
    public int Room => _room;

    public override void Grow(int from, int to)
    {
        base.Grow(from, to);
        _starts.Grow(to, from);
        _lengths.Grow(to, from);
        _starts.AsSpan(from, to - from).Clear(); // a list without items lies at the first
        _lengths.AsSpan(from, to - from).Clear();
        _count = to;
    }

    protected override void Write(in ColumnBlock values, int* slots, BlockScratch scratch)
    {
        int* offsets = (int*)values.Values;
        int length = values.Length, first = offsets[0], all = offsets[length] - first, total = 0;
        MakeRoom(all);
        // (Each is written before it is read: `total` of them.)
        int* rows = scratch.RentPointer<int>(Math.Max(1, all)), to = scratch.RentPointer<int>(Math.Max(1, all));
        for (int i = 0; i < length; i++)
        {
            // (A null list may have items where it lies: they are left out.)
            int count = Has(slots[i]) && NestedBlocks.IsValid(values, i) ? offsets[i + 1] - offsets[i] : 0, at = Place(slots[i], count);
            for (int k = 0; k < count; k++) (rows[total], to[total++]) = (offsets[i] - first + k, at + k);
        }
        if (total > 0) _items.Set(values.Items, rows, to, total, scratch);
    }

    public override void Set(ValueSlots other, int* from, int* slots, int count)
    {
        base.Set(other, from, slots, count);
        var lists = (ListSlots)other;
        long all = 0;
        for (int i = 0; i < count; i++) all += lists.LengthOf(from[i]);
        MakeRoom(all);
        using NativeArray<int> theirs = new(Math.Max(1, (int)all)), ours = new(Math.Max(1, (int)all)); // every one is written
        int total = 0;
        for (int i = 0; i < count; i++)
        {
            int length = lists.LengthOf(from[i]), start = lists._starts.At(from[i]), at = Place(slots[i], length);
            for (int k = 0; k < length; k++) (theirs.At(total), ours.At(total++)) = (start + k, at + k);
        }
        if (total > 0) _items.Set(lists._items, theirs.Pointer, ours.Pointer, total);
    }

    // The items of a slot: a null one's do not count, whatever it had.
    private int LengthOf(int slot) => Has(slot) ? _lengths.At(slot) : 0;

    // Where the items of a slot go from now on, for which there is room.
    private int Place(int slot, int length)
    {
        int before = _lengths.At(slot);
        _live += length - before;
        _lengths.At(slot) = length;
        if (length <= before) return _starts.At(slot);
        int at = _used;
        _used += length;
        return _starts.At(slot) = at;
    }

    /// <exception cref="NotSupportedException">All of them have more items than an array holds.</exception>
    private void MakeRoom(long more)
    {
        if (_used + more > _room)
        {
            // Each slot is looked at then, and what is left copied: not for less than that.
            if (_used - _live > _live + _count || _used + more > most && _used > _live) Compact();
            if (_used + more > most) throw new NotSupportedException($"The lists kept of all groups (the first or the last one of each) have more than {most} items together.");
        }
        if (_used + more <= _room) return;
        int grown = (int)Math.Min(Math.Max(_used + more, 2L * _room), most);
        _items.Grow(_room, grown);
        _room = grown;
    }

    private void Compact()
    {
        using NativeArray<int> from = new(Math.Max(1, (int)_live)), to = new(Math.Max(1, (int)_live)); // every one is written
        int at = 0;
        for (int slot = 0; slot < _count; slot++)
        {
            int length = LengthOf(slot), start = _starts.At(slot);
            (_starts.At(slot), _lengths.At(slot)) = (at, length);
            for (int k = 0; k < length; k++, at++) (from.At(at), to.At(at)) = (start + k, at);
        }
        ValueSlots kept = Create(item);
        try
        {
            kept.Grow(0, at);
            if (at > 0) kept.Set(_items, from.Pointer, to.Pointer, at);
        }
        catch
        {
            kept.Dispose();
            throw;
        }
        _items.Dispose();
        _items = kept;
        (_room, _used, _live) = (at, at, at);
    }

    public override void Reserve(int count, int parts)
    {
        base.Reserve(count, parts);
        _starts.Reserve(count);
        _lengths.Reserve(count);
        _partOf.Reserve(count);
        _parts = new ValueSlots?[parts];
    }

    // The items stay where the part has them.
    public override void Put(ValueSlots part, int number, int count, int at)
    {
        base.Put(part, number, count, at);
        var lists = (ListSlots)part;
        lists._starts.AsSpan(0, count).CopyTo(_starts.AsSpan(at));
        lists._lengths.AsSpan(0, count).CopyTo(_lengths.AsSpan(at));
        _partOf.AsSpan(at, count).Fill(number);
        (_parts[number], lists._items) = (lists._items, Create(item));
    }

    public override void Reorder(ReadOnlySpan<int> order)
    {
        base.Reorder(order);
        _starts.Reorder(order);
        _lengths.Reorder(order);
        if (_parts.Length > 0) _partOf.Reorder(order);
    }

    public override void Clear()
    {
        _items.Clear();
        (_count, _room, _used, _live) = (0, 0, 0, 0);
    }

    protected override ColumnBlock Values(int start, int length, BlockScratch scratch)
    {
        int* slots = scratch.RentPointer<int>(length);
        for (int i = 0; i < length; i++) slots[i] = start + i;
        return Values(slots, length, scratch);
    }

    protected override ColumnBlock Values(int* slots, int count, BlockScratch scratch)
    {
        int* offsets = scratch.RentPointer<int>(count + 1);
        long all = 0;
        for (int i = 0; i < count; i++)
        {
            offsets[i] = (int)all;
            all += LengthOf(slots[i]);
            if (all > System.Array.MaxLength) throw new NotSupportedException($"{count} lists have more than {System.Array.MaxLength} items together.");
        }
        offsets[count] = (int)all;
        ColumnBlock* items = scratch.RentPointer<ColumnBlock>(1);
        *items = _parts.Length == 0 ? OfOne(_items, -1, slots, count, (int)all, scratch) : OfParts(slots, count, offsets, scratch);
        return new() { Storage = StorageType.List, Values = offsets, Length = count, Entries = items };
    }

    // The items of the slots named whose items `items` has (those of part `part`; -1: all), one list's behind another's: `total` of them.
    private ColumnBlock OfOne(ValueSlots items, int part, int* slots, int count, int total, BlockScratch scratch)
    {
        int* taken = scratch.RentPointer<int>(Math.Max(1, total));
        int at = 0;
        for (int i = 0; i < count; i++)
        {
            int length = LengthOf(slots[i]), start = _starts.At(slots[i]);
            if (part >= 0 && _partOf.At(slots[i]) != part) continue;
            for (int k = 0; k < length; k++) taken[at++] = start + k;
        }
        return items.Read(taken, total, scratch);
    }

    private ColumnBlock OfParts(int* slots, int count, int* offsets, BlockScratch scratch)
    {
        int all = offsets[count];
        Span<int> totals = scratch.Rent<int>(_parts.Length);
        totals.Clear();
        for (int i = 0; i < count; i++) totals[_partOf.At(slots[i])] += offsets[i + 1] - offsets[i];
        Span<ColumnBlock> blocks = scratch.Rent<ColumnBlock>(_parts.Length);
        for (int p = 0; p < blocks.Length; p++)
        {
            blocks[p] = ColumnBlock.Nulls(0);
            if (_parts[p] is not { } items || totals[p] == 0) continue;
            blocks[p] = OfOne(items, p, slots, count, totals[p], scratch);
            if (totals[p] == all) return blocks[p];
        }
        // (No item at all: a block of the items' storage still.)
        if (all == 0) return _items.Read(slots, 0, scratch);
        // Each item is the next one of its part.
        int* from = scratch.RentPointer<int>(all), rows = scratch.RentPointer<int>(all);
        totals.Clear();
        for (int i = 0; i < count; i++)
        {
            int part = _partOf.At(slots[i]);
            for (int k = offsets[i]; k < offsets[i + 1]; k++) (from[k], rows[k]) = (part, totals[part]++);
        }
        return NestedBlocks.Gather(blocks, from, rows, all, scratch);
    }

    public override void Dispose()
    {
        base.Dispose();
        _starts.Dispose();
        _lengths.Dispose();
        _partOf.Dispose();
        _items.Dispose();
        foreach (ValueSlots? part in _parts) part?.Dispose();
        _parts = [];
    }
}
