using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;

namespace Kaminari.Sazanami.Kernels;

/// <summary>
/// Byte strings against their neighbours (a column's values back to back, value i at offsets[i] .. [i + 1]): the
/// prefix each shares with the one before it, and their order, unsigned bytewise (code point order for UTF-8). One
/// primitive under both: where two strings first differ, found 16 bytes at a time, and below 16 bytes by two
/// overlapping 8- or 4-byte windows, never reading past either string. Sorted columns and the encodings of them
/// (DELTA_BYTE_ARRAY prefixes, order checks, runs of equal values) are its users.
/// </summary>
internal static class AdjacentBytes
{
    /// <summary>The number of leading bytes <paramref name="x"/> and <paramref name="y"/> share.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int CommonPrefix(ReadOnlySpan<byte> x, ReadOnlySpan<byte> y) =>
        CommonPrefix(ref MemoryMarshal.GetReference(x), ref MemoryMarshal.GetReference(y), Math.Min(x.Length, y.Length));

    /// <summary>
    /// How <paramref name="x"/> compares with <paramref name="y"/> in unsigned bytewise order: negative before, 0 equal,
    /// positive after (not only -1 and 1).
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int Compare(ReadOnlySpan<byte> x, ReadOnlySpan<byte> y)
    {
        int shared = Math.Min(x.Length, y.Length);
        int at = CommonPrefix(ref MemoryMarshal.GetReference(x), ref MemoryMarshal.GetReference(y), shared);
        return at < shared ? x[at] - y[at] : x.Length - y.Length;
    }

    /// <summary>The number of leading bytes of <paramref name="shared"/> that <paramref name="x"/> and <paramref name="y"/> agree on (both hold that many).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int CommonPrefix(ref byte x, ref byte y, int shared)
    {
        if (!BitConverter.IsLittleEndian) return Bytewise(ref x, ref y, shared);
        if (shared >= 16 && Vector128.IsHardwareAccelerated)
        {
            int i = 0;
            for (; i + 16 <= shared; i += 16)
            {
                uint equal = Vector128.ExtractMostSignificantBits(Vector128.Equals(Vector128.LoadUnsafe(ref x, (nuint)i), Vector128.LoadUnsafe(ref y, (nuint)i)));
                if (equal != 0xFFFF) return i + BitOperations.TrailingZeroCount(~equal);
            }
            if (i == shared) return shared;
            // The last 16 shared bytes, overlapping those found equal.
            int last = shared - 16;
            uint tail = Vector128.ExtractMostSignificantBits(Vector128.Equals(Vector128.LoadUnsafe(ref x, (nuint)last), Vector128.LoadUnsafe(ref y, (nuint)last)));
            return tail == 0xFFFF ? shared : last + BitOperations.TrailingZeroCount(~tail);
        }
        if (shared >= 8)
        {
            // Two windows of 8, the first at the start, the second ending at the last shared byte (they cover 16 at most:
            // longer strings take the vectors, or the loop below without them).
            int i = 0;
            for (; i + 8 <= shared - 8; i += 8)
            {
                ulong d = Unsafe.ReadUnaligned<ulong>(ref Unsafe.Add(ref x, i)) ^ Unsafe.ReadUnaligned<ulong>(ref Unsafe.Add(ref y, i));
                if (d != 0) return i + (BitOperations.TrailingZeroCount(d) >> 3);
            }
            ulong a = Unsafe.ReadUnaligned<ulong>(ref Unsafe.Add(ref x, i)) ^ Unsafe.ReadUnaligned<ulong>(ref Unsafe.Add(ref y, i));
            if (a != 0) return i + (BitOperations.TrailingZeroCount(a) >> 3);
            int end = shared - 8;
            ulong b = Unsafe.ReadUnaligned<ulong>(ref Unsafe.Add(ref x, end)) ^ Unsafe.ReadUnaligned<ulong>(ref Unsafe.Add(ref y, end));
            return b == 0 ? shared : end + (BitOperations.TrailingZeroCount(b) >> 3);
        }
        if (shared >= 4)
        {
            uint a = Unsafe.ReadUnaligned<uint>(ref x) ^ Unsafe.ReadUnaligned<uint>(ref y);
            if (a != 0) return BitOperations.TrailingZeroCount(a) >> 3;
            int end = shared - 4;
            uint b = Unsafe.ReadUnaligned<uint>(ref Unsafe.Add(ref x, end)) ^ Unsafe.ReadUnaligned<uint>(ref Unsafe.Add(ref y, end));
            return b == 0 ? shared : end + (BitOperations.TrailingZeroCount(b) >> 3);
        }
        return Bytewise(ref x, ref y, shared);
    }

    private static int Bytewise(ref byte x, ref byte y, int shared)
    {
        int i = 0;
        while (i < shared && Unsafe.Add(ref x, i) == Unsafe.Add(ref y, i)) i++;
        return i;
    }

    /// <summary>
    /// The prefix each value shares with the one before it into <paramref name="prefixes"/> (one per value; the first
    /// value's with <paramref name="previous"/>, empty for none).
    /// </summary>
    /// <param name="data">The values' bytes.</param>
    /// <param name="offsets">Where each value starts, and where the last ends (one more than the values); rising, within the data.</param>
    /// <param name="prefixes">The shared prefix lengths, one per value.</param>
    /// <param name="previous">The value before the first (empty: none).</param>
    /// <exception cref="ArgumentException">The offsets fall or leave the data.</exception>
    public static void Prefixes(ReadOnlySpan<byte> data, ReadOnlySpan<int> offsets, Span<int> prefixes, ReadOnlySpan<byte> previous = default)
    {
        int count = offsets.Length - 1;
        if (count <= 0) return;
        CheckOffsets(data, offsets);
        ref byte bytes = ref MemoryMarshal.GetReference(data);
        ref int offset = ref MemoryMarshal.GetReference(offsets);
        prefixes = prefixes[..count];
        prefixes[0] = CommonPrefix(previous, data[offsets[0]..offsets[1]]);
        int start = offset, middle = Unsafe.Add(ref offset, 1);
        for (int i = 1; i < count; i++)
        {
            int end = Unsafe.Add(ref offset, i + 1);
            prefixes[i] = CommonPrefix(ref Unsafe.Add(ref bytes, start), ref Unsafe.Add(ref bytes, middle), Math.Min(middle - start, end - middle));
            (start, middle) = (middle, end);
        }
    }

    /// <summary>
    /// The order of each value against the one before it, for values 1 .. offsets.Length - 2 (bit i - 1 of the
    /// bitmaps for value i): in <paramref name="bad"/> the values that sort before the one before them (with
    /// <paramref name="descending"/>, after), in <paramref name="tie"/> (with <paramref name="ties"/>) those equal to
    /// it. Bits are set, not cleared.
    /// </summary>
    /// <exception cref="ArgumentException">The offsets fall or leave the data.</exception>
    public static void Order(ReadOnlySpan<byte> data, ReadOnlySpan<int> offsets, bool descending, Span<ulong> bad, Span<ulong> tie, bool ties)
    {
        if (offsets.Length < 3) return;
        CheckOffsets(data, offsets);
        OrderChecked(data, offsets, descending, bad, tie, ties);
    }

    /// <summary><see cref="Order"/> over offsets already checked (<see cref="ValidOffsets"/>).</summary>
    internal static void OrderChecked(ReadOnlySpan<byte> data, ReadOnlySpan<int> offsets, bool descending, Span<ulong> bad, Span<ulong> tie, bool ties)
    {
        int n = offsets.Length - 2;
        if (n <= 0) return;
        ref int offset = ref MemoryMarshal.GetReference(offsets);
        ref byte bytes = ref MemoryMarshal.GetReference(data);
        int direction = descending ? -1 : 1;
        // Values of at most 16 bytes with 16 bytes of data from the last but one on: one vector compare a pair,
        // without a call (a call in the loop spills its variables).
        if (Vector128.IsHardwareAccelerated && offsets[^2] <= data.Length - 16 && AtMost16(offsets))
        {
            int start = offset, middle = Unsafe.Add(ref offset, 1);
            ulong wrong = 0, tied = 0;
            for (int j = 0; j < n; j++)
            {
                int end = Unsafe.Add(ref offset, j + 2);
                int xLength = middle - start, yLength = end - middle, shared = Math.Min(xLength, yLength);
                ref byte x = ref Unsafe.Add(ref bytes, start), y = ref Unsafe.Add(ref bytes, middle);
                uint differ = ~Vector128.ExtractMostSignificantBits(Vector128.Equals(Vector128.LoadUnsafe(ref x), Vector128.LoadUnsafe(ref y)));
                int at = BitOperations.TrailingZeroCount(differ | 1u << 16);
                int sign = (at < shared ? Unsafe.Add(ref x, at) - Unsafe.Add(ref y, at) : xLength - yLength) * direction;
                wrong |= (ulong)(sign > 0 ? 1 : 0) << j;
                tied |= (ulong)(sign == 0 ? 1 : 0) << j;
                if ((j & 63) == 63)
                {
                    bad[j >> 6] |= wrong;
                    if (ties) tie[j >> 6] |= tied;
                    wrong = tied = 0;
                }
                (start, middle) = (middle, end);
            }
            if ((n & 63) != 0)
            {
                bad[n >> 6] |= wrong;
                if (ties) tie[n >> 6] |= tied;
            }
            return;
        }
        for (int j = 0; j < n; j++)
        {
            int x = Unsafe.Add(ref offset, j), y = Unsafe.Add(ref offset, j + 1), end = Unsafe.Add(ref offset, j + 2);
            int shared = Math.Min(y - x, end - y);
            int at = CommonPrefix(ref Unsafe.Add(ref bytes, x), ref Unsafe.Add(ref bytes, y), shared);
            int sign = (at < shared ? Unsafe.Add(ref bytes, x + at) - Unsafe.Add(ref bytes, y + at) : (y - x) - (end - y)) * direction;
            if (sign > 0) bad[j >> 6] |= 1UL << j;
            else if (sign == 0 && ties) tie[j >> 6] |= 1UL << j;
        }
    }

    /// <summary>Whether every value takes at most 16 bytes, a vector of offsets at a time (falling offsets wrap above 16 too).</summary>
    private static bool AtMost16(ReadOnlySpan<int> offsets)
    {
        int i = 1;
        if (Vector256.IsHardwareAccelerated)
        {
            ref int o = ref MemoryMarshal.GetReference(offsets);
            Vector256<uint> limit = Vector256.Create(16u);
            for (; i + Vector256<int>.Count <= offsets.Length; i += Vector256<int>.Count)
            {
                Vector256<uint> lengths = (Vector256.LoadUnsafe(ref o, (nuint)i) - Vector256.LoadUnsafe(ref o, (nuint)(i - 1))).AsUInt32();
                if (Vector256.GreaterThanAny(lengths, limit)) return false;
            }
        }
        for (; i < offsets.Length; i++)
        {
            if ((uint)(offsets[i] - offsets[i - 1]) > 16) return false;
        }
        return true;
    }

    /// <summary>The offsets rise from within the data to its end at most (every value lies in it).</summary>
    private static void CheckOffsets(ReadOnlySpan<byte> data, ReadOnlySpan<int> offsets)
    {
        if (!ValidOffsets(data, offsets)) throw new ArgumentException("The offsets fall, or leave the data.", nameof(offsets));
    }

    /// <summary>Whether the offsets rise from within the data to its end at most (without throwing), a vector at a time.</summary>
    public static bool ValidOffsets(ReadOnlySpan<byte> data, ReadOnlySpan<int> offsets)
    {
        if (offsets.IsEmpty || offsets[0] < 0 || offsets[^1] > data.Length) return false;
        int i = 1;
        if (Vector256.IsHardwareAccelerated)
        {
            ref int o = ref MemoryMarshal.GetReference(offsets);
            for (; i + Vector256<int>.Count <= offsets.Length; i += Vector256<int>.Count)
            {
                if (Vector256.LessThanAny(Vector256.LoadUnsafe(ref o, (nuint)i), Vector256.LoadUnsafe(ref o, (nuint)(i - 1)))) return false;
            }
        }
        for (; i < offsets.Length; i++)
        {
            if (offsets[i] < offsets[i - 1]) return false;
        }
        return true;
    }
}
