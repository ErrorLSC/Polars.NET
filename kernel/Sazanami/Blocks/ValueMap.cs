using System.Buffers.Binary;
using System.Numerics;
using System.Runtime.InteropServices;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Blocks;

/// <summary>
/// What stands for each of a few values, integers or strings (the names of an enum's members for its numbers, and the other way
/// around): the values of a block looked up. It holds what it gives, so it outlives the blocks it made. Not thread-safe: one per worker.
/// </summary>
internal sealed unsafe class ValueMap : IDisposable
{
    private readonly BlockScratch _lasting = new();
    private readonly StorageType _from;
    private readonly Finder _finder;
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
        (_from, _count) = (from, keys.Length);
        _finder = Finder.Of(from, keys);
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
        int* places = scratch.RentPointer<int>(length);
        if (block.Encoding == BlockEncoding.Dictionary && block.Entries->Length <= length)
        {
            int* ofEntries = scratch.RentPointer<int>(block.Entries->Length);
            _finder.Find(*block.Entries, ofEntries);
            for (int row = 0; row < length; row++)
                places[row] = block.Valid == null || (block.Valid[row >> 6] >> (row & 63) & 1) != 0 ? ofEntries[block.IndexOf(row)] : _count;
        }
        else _finder.Find(BlockKernels.Flatten(block, _from, scratch), places);
        for (int row = 0; row < length; row++) listed[row >> 6] |= (places[row] != _count ? 1UL : 0) << (row & 63);
        ColumnBlock found = ColumnBlock.Flat(_entries->Storage, places, null, length);
        found.Encoding = BlockEncoding.Dictionary;
        found.Entries = _entries;
        found.EntriesId = _id;
        // (Strings are read by their number further on; a number is as short itself.)
        return found.Storage == StorageType.Views ? found : BlockKernels.Flatten(found, found.Storage, scratch);
    }

    public void Dispose() => _lasting.Dispose();

    /// <summary>Finds values among the keys.</summary>
    private abstract class Finder
    {
        /// <summary>The place of each value of a flat block among the keys; their count for one that is not there, and for a null.</summary>
        public abstract void Find(in ColumnBlock values, int* places);

        public static Finder Of(StorageType storage, byte[][] keys) => storage switch
        {
            StorageType.Views => new Texts(keys),
            StorageType.Int8 => new Numbers<sbyte>(keys),
            StorageType.UInt8 => new Numbers<byte>(keys),
            StorageType.Int16 => new Numbers<short>(keys),
            StorageType.UInt16 => new Numbers<ushort>(keys),
            StorageType.Int32 => new Numbers<int>(keys),
            StorageType.UInt32 => new Numbers<uint>(keys),
            StorageType.Int64 => new Numbers<long>(keys),
            StorageType.UInt64 => new Numbers<ulong>(keys),
            _ => throw new ArgumentException($"{storage} values are not looked up."),
        };
    }

    private sealed class Numbers<T>(byte[][] keys) : Finder where T : unmanaged, IBinaryInteger<T>
    {
        private readonly T[] _keys = [.. keys.Select(static key => MemoryMarshal.Read<T>(key))];

        public override void Find(in ColumnBlock values, int* places)
        {
            ReadOnlySpan<T> keys = _keys;
            ulong* valid = values.Valid;
            var from = (T*)values.Values;
            for (int i = 0; i < values.Length; i++)
            {
                int place = valid == null || (valid[i >> 6] >> (i & 63) & 1) != 0 ? keys.IndexOf(from[i]) : -1;
                places[i] = place < 0 ? keys.Length : place;
            }
        }
    }

    private sealed class Texts(byte[][] keys) : Finder
    {
        // The length and the first four bytes of each, as a view starts.
        private readonly ulong[] _starts = [.. keys.Select(Start)];

        public override void Find(in ColumnBlock values, int* places)
        {
            ulong* valid = values.Valid;
            for (int i = 0; i < values.Length; i++)
                places[i] = valid == null || (valid[i >> 6] >> (i & 63) & 1) != 0 ? Place(values.Bytes(i)) : keys.Length;
        }

        private int Place(ReadOnlySpan<byte> text)
        {
            ReadOnlySpan<ulong> starts = _starts;
            ulong start = Start(text);
            for (int from = 0; ; from++)
            {
                int next = starts[from..].IndexOf(start);
                if (next < 0) return keys.Length;
                from += next;
                if (text.Length <= sizeof(int) || text.SequenceEqual(keys[from])) return from;
            }
        }

        private static ulong Start(byte[] text) => Start(text.AsSpan());

        private static ulong Start(ReadOnlySpan<byte> text)
        {
            uint first = 0;
            if (text.Length >= sizeof(uint)) first = BinaryPrimitives.ReadUInt32LittleEndian(text);
            else for (int i = 0; i < text.Length; i++) first |= (uint)text[i] << (8 * i);
            return (ulong)first << 32 | (uint)text.Length;
        }
    }
}
