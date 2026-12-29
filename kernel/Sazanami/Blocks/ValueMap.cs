using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Blocks;

/// <summary>
/// What stands for each of some values, integers or strings (the names of an enum's members for its numbers, and the other way
/// around): the values of a block looked up. It holds what it gives, so it outlives the blocks it made. Not thread-safe: one per worker.
/// Where only the place of a value among them is asked for, <see cref="ValuePlaces"/> is all there is to it.
/// </summary>
internal sealed unsafe class ValueMap : IDisposable
{
    private readonly BlockScratch _lasting = new();
    private readonly ValuePlaces _places;
    private readonly ColumnBlock* _entries; // what stands for each key, and a null behind them
    private readonly int _count;
    private readonly long _id = ArrowBlocks.NextDictionary();

    /// <param name="from">How the values looked up are stored: integers or views.</param>
    /// <param name="keys">Those there are, each as it is stored (a string: its bytes); of two alike the first counts.</param>
    /// <param name="to">How what stands for them is stored: integers or views.</param>
    /// <param name="values">What stands for each.</param>
    public ValueMap(StorageType from, byte[][] keys, StorageType to, byte[][] values)
    {
        if (keys.Length != values.Length) throw new ArgumentException($"{keys.Length} keys and {values.Length} values.");
        _count = keys.Length;
        _places = new(from, keys);
        int entries = _count + 1, words = Masks.Words(entries), width = StorageTypes.Size(to);
        ulong* valid = _lasting.RentPointer<ulong>(words);
        Masks.Fill(new Span<ulong>(valid, words), entries, true);
        valid[_count >> 6] &= ~(1UL << (_count & 63));
        byte* stored = _lasting.RentPointer<byte>(entries * width);
        new Span<byte>(stored + _count * width, width).Clear(); // the null's
        ColumnBlock block = ColumnBlock.Flat(to, stored, valid, entries);
        if (to == StorageType.Views)
        {
            int length = values.Sum(static v => v.Length), at = 0;
            byte* bytes = _lasting.RentPointer<byte>(length);
            for (int i = 0; i < _count; i++)
            {
                values[i].CopyTo(new Span<byte>(bytes + at, values[i].Length));
                ((Int128*)stored)[i] = NativeBinaryViewBuilder.View(values[i], 0, at);
                at += values[i].Length;
            }
            block.Buffers = _lasting.RentPointer<BytesBuffer>(1);
            *block.Buffers = new(bytes, length);
            block.BufferCount = 1;
        }
        else
        {
            for (int i = 0; i < _count; i++) values[i].CopyTo(new Span<byte>(stored + i * width, width));
        }
        _entries = _lasting.RentPointer<ColumnBlock>(1);
        *_entries = block;
    }

    /// <summary>What stands for the value of each row, null where nothing does (nor for a null); the rows where something does into <paramref name="listed"/>.</summary>
    public ColumnBlock Map(in ColumnBlock block, Span<ulong> listed, BlockScratch scratch)
    {
        int length = block.Length;
        listed.Clear();
        if (block.Storage == StorageType.Null) return ColumnBlock.Nulls(length);
        int* places = _places.Find(block, scratch);
        for (int row = 0; row < length; row++) listed[row >> 6] |= (places[row] != _count ? 1UL : 0) << (row & 63);
        ColumnBlock found = ColumnBlock.Flat(_entries->Storage, places, null, length);
        found.Encoding = BlockEncoding.Dictionary;
        found.Entries = _entries;
        found.EntriesId = _id;
        // (Strings are read by their number further on; a number is as short itself.)
        return found.Storage == StorageType.Views ? found : BlockKernels.Flatten(found, found.Storage, scratch);
    }

    public void Dispose() => _lasting.Dispose();
}
