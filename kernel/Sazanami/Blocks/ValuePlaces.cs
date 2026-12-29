using System.Buffers.Binary;
using System.IO.Hashing;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Kaminari.Sazanami.Blocks;

/// <summary>
/// The place of a value among some listed ones: integers (dates, times and decimals as they are stored) or strings. Numbers that lie close together
/// have an array with a place for each; of others a few are compared one after another, more are found by their hash. Any number of threads may ask at once.
/// </summary>
internal sealed unsafe class ValuePlaces
{
    /// <summary>The values listed up to which each is compared: a vector's worth or two of them.</summary>
    private const int Few = 16;

    /// <summary>The range of numbers that always gets an array, and the places a number listed may cost beyond.</summary>
    private const int SmallRange = 4096, PlacesPerKey = 32;

    private readonly StorageType _storage;
    private readonly Finder _finder;

    /// <param name="storage">How the values looked up are stored: integers or views.</param>
    /// <param name="keys">Those listed, each as it is stored (a string: its bytes); of two alike the first counts.</param>
    public ValuePlaces(StorageType storage, byte[][] keys)
    {
        (_storage, Count) = (storage, keys.Length);
        _finder = storage switch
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
            StorageType.Int128 => new Numbers<Int128>(keys),
            _ => throw new ArgumentException($"{storage} values are not looked up."),
        };
    }

    /// <summary>How many values are listed: the place of one that is not, and of a null.</summary>
    public int Count { get; }

    /// <summary>The place of each row's value, in memory of <paramref name="scratch"/>.</summary>
    public int* Find(in ColumnBlock block, BlockScratch scratch)
    {
        int length = block.Length;
        int* places = scratch.RentPointer<int>(length);
        if (block.Storage == StorageType.Null) new Span<int>(places, length).Fill(Count);
        else if (block.Encoding == BlockEncoding.Constant)
        {
            ColumnBlock one = block;
            one.Length = 1;
            _finder.Find(BlockKernels.Flatten(one, _storage, scratch), places);
            new Span<int>(places, length).Fill(places[0]);
        }
        else if (block.Encoding == BlockEncoding.Dictionary && block.Entries->Length <= length)
        {
            // (The entry of a null row is any number.)
            int* ofEntries = scratch.RentPointer<int>(block.Entries->Length);
            _finder.Find(*block.Entries, ofEntries);
            for (int row = 0; row < length; row++) places[row] = IsNull(block.Valid, row) ? Count : ofEntries[block.IndexOf(row)];
        }
        else _finder.Find(BlockKernels.Flatten(block, _storage, scratch), places);
        return places;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool IsNull(ulong* valid, int row) => valid != null && (valid[row >> 6] >> (row & 63) & 1) == 0;

    private abstract class Finder
    {
        /// <summary>The place of each value of a flat block; the count of those listed for one that is not, and for a null.</summary>
        public abstract void Find(in ColumnBlock values, int* places);

        // The places of keys by their hash, one more than each (0: free), at most half of the slots taken.
        protected static int[] Hashed(int keys, Func<int, uint> hash, Func<int, int, bool> equal)
        {
            int[] slots = new int[BitOperations.RoundUpToPowerOf2((uint)keys * 2)];
            for (int k = 0; k < keys; k++)
            {
                uint at = hash(k) & (uint)(slots.Length - 1);
                while (slots[at] != 0 && !equal(slots[at] - 1, k)) at = (at + 1) & (uint)(slots.Length - 1);
                if (slots[at] == 0) slots[at] = k + 1;
            }
            return slots;
        }
    }

    private sealed class Numbers<T> : Finder where T : unmanaged, IBinaryInteger<T>
    {
        private readonly T[] _keys;
        private readonly T _least;
        private readonly int[]? _array; // the place of each number from the least on, and that of the others behind them
        private readonly int[]? _slots;

        public Numbers(byte[][] keys)
        {
            _keys = [.. keys.Select(static key => MemoryMarshal.Read<T>(key))];
            if (_keys.Length == 0) return;
            _least = _keys.Min();
            Int128 range = Range(_keys.Max());
            if (range < Math.Max(SmallRange, (long)PlacesPerKey * _keys.Length))
            {
                _array = new int[(int)range + 2];
                _array.AsSpan().Fill(_keys.Length);
                for (int k = _keys.Length - 1; k >= 0; k--) _array[(int)Range(_keys[k])] = k;
            }
            else if (_keys.Length > Few) _slots = Hashed(_keys.Length, k => Hash(_keys[k]), (a, b) => _keys[a] == _keys[b]);
        }

        // How far a number listed lies above the least (one that no Int128 holds is far enough).
        private Int128 Range(T value) => Int128.CreateTruncating(value) - Int128.CreateTruncating(_least) is var range && range >= 0 ? range : Int128.MaxValue;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static uint Hash(T value)
        {
            ulong low = ulong.CreateTruncating(value);
            if (sizeof(T) > sizeof(ulong)) low ^= ulong.CreateTruncating(value >>> 64) * 0xC2B2_AE3D_27D4_EB4FUL;
            return (uint)(low * 0x9E37_79B9_7F4A_7C15UL >> 32);
        }

        public override void Find(in ColumnBlock values, int* places)
        {
            var from = (T*)values.Values;
            int rows = values.Length, none = _keys.Length;
            if (_array is not null)
            {
                T least = _least;
                ulong others = (ulong)_array.Length - 1;
                fixed (int* array = _array)
                {
                    // (Below the least the difference wraps: beyond every range that has an array. Of 16 bytes it is cut to 8: looked at whole.)
                    if (sizeof(T) > sizeof(ulong)) for (int i = 0; i < rows; i++) places[i] = array[from[i] - least is var far && far >= T.Zero && far < T.CreateTruncating(others) ? ulong.CreateTruncating(far) : others];
                    else for (int i = 0; i < rows; i++) places[i] = array[Math.Min(Unsigned(from[i] - least), others)];
                }
            }
            else if (_slots is not null)
            {
                uint mask = (uint)_slots.Length - 1;
                fixed (int* slots = _slots)
                fixed (T* keys = _keys)
                {
                    for (int i = 0; i < rows; i++)
                    {
                        T value = from[i];
                        uint at = Hash(value) & mask;
                        while (slots[at] != 0 && keys[slots[at] - 1] != value) at = (at + 1) & mask;
                        places[i] = slots[at] == 0 ? none : slots[at] - 1;
                    }
                }
            }
            else
            {
                ReadOnlySpan<T> keys = _keys;
                for (int i = 0; i < rows; i++) places[i] = keys.IndexOf(from[i]) is >= 0 and var place ? place : none;
            }
            // What a null row holds was looked for too.
            if (values.Valid == null) return;
            for (int i = 0; i < rows; i++) if (IsNull(values.Valid, i)) places[i] = none;
        }

        // The bits of a number without its sign.
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static ulong Unsigned(T value) => sizeof(T) switch
        {
            1 => Unsafe.BitCast<T, byte>(value),
            2 => Unsafe.BitCast<T, ushort>(value),
            4 => Unsafe.BitCast<T, uint>(value),
            _ => ulong.CreateTruncating(value),
        };
    }

    private sealed class Texts : Finder
    {
        private readonly byte[][] _keys;
        private readonly ulong[] _starts; // the length and the first four bytes of each, as a view starts
        private readonly int[]? _slots;

        public Texts(byte[][] keys)
        {
            _keys = keys;
            _starts = [.. keys.Select(static key => Start(key))];
            if (keys.Length > Few) _slots = Hashed(keys.Length, k => (uint)XxHash3.HashToUInt64(keys[k]), (a, b) => keys[a].AsSpan().SequenceEqual(keys[b]));
        }

        public override void Find(in ColumnBlock values, int* places)
        {
            for (int i = 0; i < values.Length; i++)
                places[i] = IsNull(values.Valid, i) ? _keys.Length : _slots is null ? Compared(values.Bytes(i)) : Hashed(values.Bytes(i), _slots);
        }

        private int Hashed(ReadOnlySpan<byte> text, int[] slots)
        {
            uint mask = (uint)slots.Length - 1, at = (uint)XxHash3.HashToUInt64(text) & mask;
            for (; slots[at] != 0; at = (at + 1) & mask)
            {
                if (text.SequenceEqual(_keys[slots[at] - 1])) return slots[at] - 1;
            }
            return _keys.Length;
        }

        private int Compared(ReadOnlySpan<byte> text)
        {
            ReadOnlySpan<ulong> starts = _starts;
            ulong start = Start(text);
            for (int from = 0; ; from++)
            {
                int next = starts[from..].IndexOf(start);
                if (next < 0) return _keys.Length;
                from += next;
                if (text.Length <= sizeof(int) || text.SequenceEqual(_keys[from])) return from;
            }
        }

        private static ulong Start(ReadOnlySpan<byte> text)
        {
            uint first = 0;
            if (text.Length >= sizeof(uint)) first = BinaryPrimitives.ReadUInt32LittleEndian(text);
            else for (int i = 0; i < text.Length; i++) first |= (uint)text[i] << (8 * i);
            return (ulong)first << 32 | (uint)text.Length;
        }
    }
}
