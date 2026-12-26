using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Grouping;

/// <summary>
/// The groups of short keys by a code of 64 bits that holds a row's whole key, asked before <see cref="KeyGroups"/>
/// hashes it: numbers of up to 64 bits, strings and binaries of a few bytes. Each key column has an equal part of the
/// code. Two codes may be one key (0.0 and -0.0): both then lead to its group. Codes are only ever added, up to half of a small
/// table; where keys are longer or more, it turns itself off. Not thread-safe.
/// </summary>
internal sealed unsafe class KeyCodes : IDisposable
{
    private const int SlotBits = 12, Slots = 1 << SlotBits, Capacity = Slots / 2;

    /// <summary>The blocks that may bring keys it does not hold, once it is full, or keys too long, before it is off.</summary>
    private const int MostFailures = 4;

    private readonly NativeArray<Slot> _slots = new();
    private int _count, _failures;
    private bool _off;
    private ulong* _codes; // of the block last asked for; null when its keys have none

    private struct Slot
    {
        public ulong Code;
        public int Entry; // group + 1; 0: empty
    }

    public long ScratchBytes => (long)sizeof(Slot) * _slots.Capacity;

    /// <summary>The group of each row of flat blocks (views for strings), when every key is known; else false, and the groups are to be learned (<see cref="Learn"/>).</summary>
    public bool TryFind(ReadOnlySpan<ColumnBlock> keys, Span<int> groups, BlockScratch scratch)
    {
        _codes = null;
        if (_off) return false;
        ulong* codes = scratch.RentPointer<ulong>(groups.Length);
        if (!TryEncode(keys, codes, groups.Length))
        {
            _off = ++_failures >= MostFailures;
            return false;
        }
        _codes = codes;
        if (_count == 0) return false;
        ref Slot slots = ref _slots.At(0);
        for (int row = 0; row < groups.Length; row++)
        {
            ulong code = codes[row];
            int at = First(code);
            ref Slot slot = ref Unsafe.Add(ref slots, at);
            while (slot.Code != code || slot.Entry == 0)
            {
                if (slot.Entry == 0) return false;
                at = (at + 1) & (Slots - 1);
                slot = ref Unsafe.Add(ref slots, at);
            }
            groups[row] = slot.Entry - 1;
        }
        return true;
    }

    /// <summary>Takes in the groups found for the rows last asked for.</summary>
    public void Learn(ReadOnlySpan<int> groups)
    {
        if (_codes == null) return;
        if (_count >= Capacity)
        {
            _off = ++_failures >= MostFailures;
            return;
        }
        if (_count == 0)
        {
            _slots.Reserve(Slots);
            _slots.AsSpan(0, Slots).Clear();
        }
        for (int row = 0; row < groups.Length && _count < Capacity; row++)
        {
            ulong code = _codes[row];
            int at = First(code);
            while (_slots.At(at).Entry != 0 && _slots.At(at).Code != code) at = (at + 1) & (Slots - 1);
            if (_slots.At(at).Entry != 0) continue;
            _slots.At(at) = new() { Code = code, Entry = groups[row] + 1 };
            _count++;
        }
    }

    /// <summary>Forgets every key.</summary>
    public void Clear()
    {
        (_count, _failures, _off) = (0, 0, false);
        _codes = null;
    }

    public void Dispose() => _slots.Dispose();

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int First(ulong code) => (int)(code * 0x9E37_79B9_7F4A_7C15UL >> (64 - SlotBits));

    private static bool TryEncode(ReadOnlySpan<ColumnBlock> keys, ulong* codes, int rows)
    {
        if (keys.Length > 8) return false;
        int bits = 64 / keys.Length / 8 * 8;
        new Span<ulong>(codes, rows).Clear();
        for (int c = 0; c < keys.Length; c++)
        {
            ref readonly ColumnBlock key = ref keys[c];
            int shift = c * bits;
            switch (key.Storage)
            {
                case StorageType.Null:
                    return false; // the column's values in other blocks have codes that would be a null's
                case StorageType.Bit:
                    for (int row = 0; row < rows; row++) codes[row] |= (IsNull(key, row) ? 2 : key.Bits[row >> 6] >> (row & 63) & 1) << shift;
                    continue;
                case StorageType.Views:
                    if (!Views(key, codes, rows, bits, shift)) return false;
                    continue;
                case StorageType.List or StorageType.Struct:
                    throw new NotSupportedException($"A key of {key.Storage} values has no code: lists, maps and structs are not grouped by yet.");
                default:
                    int width = StorageTypes.Size(key.Storage) * 8;
                    // A null needs a code no value has.
                    if (width > bits || width == bits && key.Valid != null) return false;
                    switch (width)
                    {
                        case 8: Fixed<byte>(key, codes, rows, width, shift); break;
                        case 16: Fixed<ushort>(key, codes, rows, width, shift); break;
                        case 32: Fixed<uint>(key, codes, rows, width, shift); break;
                        default: Fixed<ulong>(key, codes, rows, width, shift); break;
                    }
                    continue;
            }
        }
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool IsNull(in ColumnBlock key, int row) => key.Valid != null && (key.Valid[row >> 6] >> (row & 63) & 1) == 0;

    private static void Fixed<T>(in ColumnBlock key, ulong* codes, int rows, int width, int shift) where T : unmanaged, System.Numerics.INumberBase<T>
    {
        T* values = (T*)key.Values;
        if (key.Valid == null)
        {
            for (int row = 0; row < rows; row++) codes[row] |= ulong.CreateTruncating(values[row]) << shift;
            return;
        }
        for (int row = 0; row < rows; row++) codes[row] |= (IsNull(key, row) ? 1UL << width : ulong.CreateTruncating(values[row])) << shift;
    }

    // A length in the low byte, then the bytes; a null has a length no value here has.
    private static bool Views(in ColumnBlock key, ulong* codes, int rows, int bits, int shift)
    {
        const ulong Null = 0xFF;
        int most = bits / 8 - 1;
        byte* views = (byte*)key.Values;
        bool plain = key.Valid == null;
        uint longest = 0;
        for (int row = 0; row < rows; row++)
        {
            byte* view = views + 16L * row;
            uint length = *(uint*)view;
            ulong bytes = Unsafe.ReadUnaligned<ulong>(view + 4) & ((1UL << (int)(8 * (length & 7))) - 1);
            ulong code = length | bytes << 8;
            if (!plain && IsNull(key, row)) (length, code) = (0, Null);
            longest = Math.Max(longest, length);
            codes[row] |= code << shift;
        }
        return longest <= (uint)most;
    }
}
