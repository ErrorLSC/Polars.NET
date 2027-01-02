using System.Numerics;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Grouping;

/// <summary>
/// The groups of a key that is one whole number (or date, or time) by an array with a place for each number of a range, asked before
/// <see cref="KeyGroups"/> hashes the key. It is laid out anew each time the table grows, where the numbers of the keys there are lie close enough that it takes
/// no more memory than the table's slots. Keys outside the range are not in it, and rows of those are hashed: what it says is always so. Not thread-safe.
/// </summary>
internal sealed unsafe class KeyPlaces : IDisposable
{
    private readonly NativeArray<int> _places = new(); // group + 1; 0: no key; one more at the end, that no number has
    private ulong _least; // as the bits of the key's type
    private uint _range; // 0: none laid out

    public long ScratchBytes => sizeof(int) * (long)_places.Capacity;

    /// <summary>Places for the numbers between the least of <paramref name="keys"/> and the greatest, or none.</summary>
    /// <param name="keys">The number of each group, as the bits of its type.</param>
    /// <param name="isNull">Which of them is null (not 0): it has no place.</param>
    /// <param name="most">As many places as there may be.</param>
    public void Lay<T>(ReadOnlySpan<T> keys, ReadOnlySpan<byte> isNull, int most) where T : unmanaged, IBinaryInteger<T>
    {
        ulong least = ulong.MaxValue, greatest = 0;
        for (int g = 0; g < keys.Length; g++)
        {
            if (isNull[g] != 0) continue;
            ulong key = ulong.CreateTruncating(keys[g]);
            (least, greatest) = (Math.Min(least, key), Math.Max(greatest, key));
        }
        _range = 0;
        if (least > greatest || greatest - least >= (ulong)most) return;
        (_least, _range) = (least, (uint)(greatest - least) + 1);
        _places.Reserve((int)_range + 1);
        _places.AsSpan(0, (int)_range + 1).Clear();
        for (int g = 0; g < keys.Length; g++)
        {
            if (isNull[g] == 0) Add(ulong.CreateTruncating(keys[g]), g);
        }
    }

    /// <summary>A new group's key, not null.</summary>
    public void Add(ulong key, int group)
    {
        if (key - _least < _range) _places.At((int)(key - _least)) = group + 1;
    }

    /// <summary>The group of each row of a column without nulls, when all of them are here; else false, and <paramref name="groups"/> says nothing.</summary>
    public bool TryFind(in BatchKey key, Span<int> groups) => _range > 0 && key.Plain && key.Kind switch
    {
        KeyKind.Fixed8 => TryFind((byte*)key.Values, groups),
        KeyKind.Fixed16 => TryFind((ushort*)key.Values, groups),
        KeyKind.Fixed32 => TryFind((uint*)key.Values, groups),
        KeyKind.Fixed64 => TryFind((ulong*)key.Values, groups),
        _ => false,
    };

    private bool TryFind<T>(T* keys, Span<int> groups) where T : unmanaged, IBinaryInteger<T>
    {
        int* places = _places.Pointer;
        ulong least = _least, none = _range;
        int any = 0; // negative once a row has no group
        for (int row = 0; row < groups.Length; row++)
        {
            int group = places[Math.Min(ulong.CreateTruncating(keys[row]) - least, none)] - 1;
            groups[row] = group;
            any |= group;
        }
        return any >= 0;
    }

    /// <summary>Forgets every key.</summary>
    public void Clear() => _range = 0;

    public void Dispose() => _places.Dispose();
}
