using System.Numerics;
using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Grouping;

/// <summary>
/// How the keys of several whole numbers (dates, booleans) are put into one of 64 bits, for all tables that are merged with one another (<see cref="KeyGroups.Packing"/>): a layout
/// made once, of the keys of the table that first has enough of them. Until then, and where they do not fit, keys are held column by column.
/// </summary>
/// <param name="from">The keys a layout is made of at least.</param>
internal sealed class KeyPacking(int from = KeyPacking.EnoughKeys)
{
    /// <summary>Of fewer keys a table is small either way, and their range says little of those to come.</summary>
    public const int EnoughKeys = 512;

    private readonly object _lock = new();
    private volatile bool _decided;
    private int _unpacked;

    public KeyLayout? Layout { get; private set; }

    public bool IsDecided => _decided;

    public int From => from;

    /// <summary>The tables that met a key the layout has no room for, and hold theirs by columns since; for tests and measurements.</summary>
    public int Unpacked => _unpacked;

    public void CountUnpacked() => Interlocked.Increment(ref _unpacked);

    /// <summary>Makes the layout of the first <paramref name="groups"/> keys of <paramref name="keys"/>, or decides for none where they are too few or do not fit, unless someone did; from any thread.</summary>
    public void Decide(StoredKeys[] keys, int groups)
    {
        if (_decided) return;
        lock (_lock)
        {
            if (_decided) return;
            Layout = groups < from ? null : KeyLayout.Of(keys, groups);
            _decided = true;
        }
    }
}

/// <summary>
/// The place of each key column in a code of 64 bits: its value less the column's least one, and 1 more; 0 is null. The bits that the keys it was made of leave over are shared out, room on
/// both sides of each column's values. A key of other values has no code. Two keys have one code only if they are equal.
/// </summary>
internal sealed unsafe class KeyLayout
{
    private readonly record struct Part(KeyKind Kind, long Least, int Shift, int Bits)
    {
        public ulong Mask => (1UL << Bits) - 1;
    }

    private readonly Part[] _parts;

    private KeyLayout(Part[] parts) => _parts = parts;

    /// <summary>Whether keys of a kind are whole numbers, that lie in a range.</summary>
    public static bool Packs(KeyKind kind) => WidthOf(kind) > 0;

    private static int WidthOf(KeyKind kind) => kind switch { KeyKind.Bool => 1, KeyKind.Fixed8 => 8, KeyKind.Fixed16 => 16, KeyKind.Fixed32 => 32, KeyKind.Fixed64 => 64, _ => 0 };

    /// <summary>The layout for keys like the first <paramref name="groups"/> of <paramref name="keys"/>; null where they take more than 64 bits, and for one column (<see cref="KeyPlaces"/> finds those where they lie).</summary>
    public static KeyLayout? Of(StoredKeys[] keys, int groups)
    {
        if (keys.Length < 2) return null;
        var ranges = new (long Least, ulong Range)[keys.Length];
        var bits = new int[keys.Length];
        for (int c = 0; c < keys.Length; c++)
        {
            if (!Packs(keys[c].Kind)) return null;
            long least = long.MaxValue, greatest = long.MinValue;
            for (int g = 0; g < groups; g++)
            {
                if (!keys[c].TryValue(g, out ulong image)) continue;
                long value = Signed(keys[c].Kind, image);
                (least, greatest) = (Math.Min(least, value), Math.Max(greatest, value));
            }
            if (least > greatest) (least, greatest) = (0, 0);
            ulong range = (ulong)(greatest - least);
            if (range >= 1UL << 62) return null;
            (ranges[c], bits[c]) = ((least, range), 64 - BitOperations.LeadingZeroCount(range + 1));
        }
        int left = 64 - bits.Sum();
        if (left < 0) return null;
        for (bool given = true; given && left > 0;)
        {
            given = false;
            for (int c = 0; c < bits.Length && left > 0; c++)
            {
                if (bits[c] > Math.Min(WidthOf(keys[c].Kind), 62)) continue; // (one bit more than its values: for null)
                bits[c]++;
                left--;
                given = true;
            }
        }
        var parts = new Part[keys.Length];
        for (int c = 0, shift = 0; c < parts.Length; shift += bits[c++])
        {
            ulong room = (1UL << bits[c]) - 2 - ranges[c].Range;
            parts[c] = new(keys[c].Kind, unchecked(ranges[c].Least - (long)(room / 2)), shift, bits[c]);
        }
        return new(parts);
    }

    /// <summary>A code's hash.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static ulong Hash(ulong code) => KeyGroups.Final(code ^ KeyGroups.Seed);

    // Numbers of every width as if they had a sign: those without one differ as much from one another.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static long Signed(KeyKind kind, ulong image) => kind switch
    {
        KeyKind.Fixed8 => (sbyte)image,
        KeyKind.Fixed16 => (short)image,
        KeyKind.Fixed32 => (int)image,
        _ => (long)image,
    };

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool TryPack(in Part part, ulong image, ref ulong code)
    {
        ulong above = (ulong)Signed(part.Kind, image) - (ulong)part.Least;
        code |= above + 1 << part.Shift;
        return above < part.Mask;
    }

    /// <summary>The codes of the rows of a batch's columns, when each has one; else false, and <paramref name="codes"/> says nothing.</summary>
    public bool TryPack(ReadOnlySpan<BatchKey> keys, ulong* codes, int rows)
    {
        new Span<ulong>(codes, rows).Clear();
        for (int c = 0; c < _parts.Length; c++)
        {
            ref readonly BatchKey key = ref keys[c];
            bool fits = key.Kind switch
            {
                KeyKind.Null => true,
                KeyKind.Fixed8 => TryAdd((sbyte*)key.Values, key.RowValidity, in _parts[c], codes, rows),
                KeyKind.Fixed16 => TryAdd((short*)key.Values, key.RowValidity, in _parts[c], codes, rows),
                KeyKind.Fixed32 => TryAdd((int*)key.Values, key.RowValidity, in _parts[c], codes, rows),
                KeyKind.Fixed64 => TryAdd((long*)key.Values, key.RowValidity, in _parts[c], codes, rows),
                _ => TryAddBits(in key, in _parts[c], codes, rows),
            };
            if (!fits) return false;
        }
        return true;
    }

    private static bool TryAdd<T>(T* values, byte* valid, in Part part, ulong* codes, int rows) where T : unmanaged, IBinaryInteger<T>
    {
        ulong least = (ulong)part.Least, over = 0;
        int shift = part.Shift;
        if (valid == null)
        {
            for (int row = 0; row < rows; row++)
            {
                ulong above = ulong.CreateTruncating(values[row]) - least;
                over |= above | above + 1;
                codes[row] |= above + 1 << shift;
            }
        }
        else
        {
            for (int row = 0; row < rows; row++)
            {
                ulong there = 0UL - (ulong)(valid[row >> 3] >> (row & 7) & 1), above = ulong.CreateTruncating(values[row]) - least;
                over |= (above | above + 1) & there;
                codes[row] |= (above + 1 & there) << shift;
            }
        }
        return (over & ~part.Mask) == 0;
    }

    private static bool TryAddBits(in BatchKey key, in Part part, ulong* codes, int rows)
    {
        bool fits = true;
        for (int row = 0; row < rows; row++)
        {
            int at = key.Resolve(row);
            if (at >= 0) fits &= TryPack(in part, key.Fixed(at), ref codes[row]);
        }
        return fits;
    }

    /// <summary>The code of one row of a batch's columns, if it has one.</summary>
    public bool TryPack(ReadOnlySpan<BatchKey> keys, int row, out ulong code)
    {
        code = 0;
        for (int c = 0; c < _parts.Length; c++)
        {
            int at = keys[c].Resolve(row);
            if (at >= 0 && !TryPack(in _parts[c], keys[c].Fixed(at), ref code)) return false;
        }
        return true;
    }

    /// <summary>The code of a group's key held by columns, if it has one.</summary>
    public bool TryPack(StoredKeys[] keys, int group, out ulong code)
    {
        code = 0;
        for (int c = 0; c < _parts.Length; c++)
        {
            if (keys[c].TryValue(group, out ulong image) && !TryPack(in _parts[c], image, ref code)) return false;
        }
        return true;
    }

    /// <summary>The value of a column in a code, as the bits of its type; false: null.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryValue(int column, ulong code, out ulong image)
    {
        ref readonly Part part = ref _parts[column];
        ulong above = code >> part.Shift & part.Mask;
        ulong value = (ulong)part.Least + above - 1;
        image = above == 0 ? 0 : part.Kind switch { KeyKind.Fixed8 => (byte)value, KeyKind.Fixed16 => (ushort)value, KeyKind.Fixed32 => (uint)value, _ => value };
        return above != 0;
    }

    /// <summary>A column of the keys with these codes, stored as <paramref name="storage"/>.</summary>
    public ColumnBlock Read(int column, ReadOnlySpan<ulong> codes, StorageType storage, BlockScratch scratch)
    {
        if (storage == StorageType.Null) return ColumnBlock.Nulls(codes.Length);
        ColumnBlock keys = ColumnBlock.Flat(storage, null, null, codes.Length);
        ref readonly Part part = ref _parts[column];
        if (storage == StorageType.Bit)
        {
            ulong* bits = scratch.RentPointer<ulong>(Masks.Words(codes.Length));
            new Span<ulong>(bits, Masks.Words(codes.Length)).Clear();
            for (int i = 0; i < codes.Length; i++) bits[i >> 6] |= (TryValue(column, codes[i], out ulong value) && value != 0 ? 1UL : 0) << (i & 63);
            keys.Values = bits;
        }
        else
        {
            keys.Values = StorageTypes.Size(storage) switch
            {
                1 => Values<byte>(in part, codes, scratch),
                2 => Values<ushort>(in part, codes, scratch),
                4 => Values<uint>(in part, codes, scratch),
                8 => Values<ulong>(in part, codes, scratch),
                _ => throw new InvalidOperationException($"A whole number is not stored as {storage}."),
            };
        }
        ulong held = part.Mask << part.Shift;
        bool anyNull = false;
        foreach (ulong code in codes) anyNull |= (code & held) == 0;
        if (!anyNull) return keys;
        keys.Valid = scratch.RentPointer<ulong>(Masks.Words(codes.Length));
        new Span<ulong>(keys.Valid, Masks.Words(codes.Length)).Clear();
        for (int i = 0; i < codes.Length; i++) keys.Valid[i >> 6] |= ((codes[i] & held) != 0 ? 1UL : 0) << (i & 63);
        return keys;
    }

    // (What a null has as its value says nothing.)
    private static T* Values<T>(in Part part, ReadOnlySpan<ulong> codes, BlockScratch scratch) where T : unmanaged, IBinaryInteger<T>
    {
        T* values = scratch.RentPointer<T>(codes.Length);
        ulong mask = part.Mask, before = (ulong)part.Least - 1;
        int shift = part.Shift;
        for (int i = 0; i < codes.Length; i++) values[i] = T.CreateTruncating((codes[i] >> shift & mask) + before);
        return values;
    }
}
