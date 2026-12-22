using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Kaminari.Sazanami.Kernels;

/// <summary>
/// Row filtering inside decoding, the counterpart of <see cref="MaskExpand"/>: of <c>n</c> slots whose values are
/// stored densely (one per valid slot), the values of the slots a keep mask selects, in order. Masks are 64-bit words
/// (slot i is bit i % 64 of word i / 64, LSB first, bits past the last slot ignored), as the filters make them. The
/// lengths are checked once, before the first value: the loops over the bits check nothing.
/// </summary>
internal static class MaskCompact
{
    /// <summary>
    /// Copies the values of the kept valid slots of <paramref name="n"/> slots to <paramref name="target"/>, in order;
    /// returns how many. <paramref name="values"/> holds a value per valid slot (<paramref name="valid"/> empty: every
    /// slot is valid).
    /// </summary>
    /// <exception cref="ArgumentException">The masks are shorter than the slots, or the values or the target too short.</exception>
    public static int Values<T>(ReadOnlySpan<T> values, ReadOnlySpan<ulong> keep, ReadOnlySpan<ulong> valid, int n, Span<T> target)
    {
        int words = Check(keep, valid, n);
        if (values.Length < (valid.IsEmpty ? n : Kept(valid, default, n))) throw new ArgumentException("Fewer values than valid slots.", nameof(values));
        int total = Kept(keep, valid, n);
        if (target.Length < total) throw new ArgumentException("The target is shorter than the values kept.", nameof(target));
        ref T from = ref MemoryMarshal.GetReference(values);
        ref T to = ref MemoryMarshal.GetReference(target);
        int j = 0;
        if (valid.IsEmpty)
        {
            for (int w = 0; w < words; w++, from = ref Unsafe.Add(ref from, 64))
            {
                ulong kept = keep[w];
                if (kept == 0) continue;
                if (w == words - 1) kept &= Slots(w, n);
                int count = BitOperations.PopCount(kept);
                Word(ref from, kept, count, ref Unsafe.Add(ref to, j), j + count < total);
                j += count;
            }
            return total;
        }
        for (int w = 0; w < words; w++)
        {
            ulong present = valid[w] & Slots(w, n), kept = keep[w] & present;
            int count = BitOperations.PopCount(kept);
            if (present == ulong.MaxValue) Word(ref from, kept, count, ref Unsafe.Add(ref to, j), j + count < total);
            else
            {
                ref T next = ref Unsafe.Add(ref to, j);
                for (; kept != 0; kept &= kept - 1)
                {
                    next = Unsafe.Add(ref from, BitOperations.PopCount(present & ((kept & (0 - kept)) - 1)));
                    next = ref Unsafe.Add(ref next, 1);
                }
            }
            j += count;
            from = ref Unsafe.Add(ref from, BitOperations.PopCount(present));
        }
        return total;
    }

    /// <summary>
    /// The <paramref name="count"/> values of a word that <paramref name="kept"/> has the bits of. <paramref name="more"/>:
    /// others follow, so that the word is whole and there is room behind its values.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void Word<T>(ref T from, ulong kept, int count, ref T to, bool more)
    {
        const int Dense = 40; // of 64: from about here on no branch at all costs less than one per value kept
        if (count == 64) MemoryMarshal.CreateReadOnlySpan(ref from, 64).CopyTo(MemoryMarshal.CreateSpan(ref to, 64));
        else if (more && count >= Dense && Unsafe.SizeOf<T>() <= sizeof(ulong))
        {
            // Every value is written, over the one before when that was not kept: the last ones may land one past the word's.
            nint j = 0;
            for (nint i = 0; i < 64; i += 4)
            {
                Unsafe.Add(ref to, j) = Unsafe.Add(ref from, i);
                j += (nint)(kept & 1);
                Unsafe.Add(ref to, j) = Unsafe.Add(ref from, i + 1);
                j += (nint)(kept >> 1 & 1);
                Unsafe.Add(ref to, j) = Unsafe.Add(ref from, i + 2);
                j += (nint)(kept >> 2 & 1);
                Unsafe.Add(ref to, j) = Unsafe.Add(ref from, i + 3);
                j += (nint)(kept >> 3 & 1);
                kept >>= 4;
            }
        }
        else
        {
            for (; kept != 0; kept &= kept - 1)
            {
                to = Unsafe.Add(ref from, BitOperations.TrailingZeroCount(kept));
                to = ref Unsafe.Add(ref to, 1);
            }
        }
    }

    /// <summary>
    /// As <see cref="Values{T}"/> for values of <paramref name="width"/> bytes each (PLAIN fixed-width values of any
    /// width): copies <paramref name="width"/> bytes per kept valid slot; returns how many values.
    /// </summary>
    public static int Values(ReadOnlySpan<byte> values, int width, ReadOnlySpan<ulong> keep, ReadOnlySpan<ulong> valid, int n, Span<byte> target)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(width);
        switch (width)
        {
            case 1: return Values(values, keep, valid, n, target);
            case 2: return Values(MemoryMarshal.Cast<byte, ushort>(values), keep, valid, n, MemoryMarshal.Cast<byte, ushort>(target));
            case 4: return Values(MemoryMarshal.Cast<byte, uint>(values), keep, valid, n, MemoryMarshal.Cast<byte, uint>(target));
            case 8: return Values(MemoryMarshal.Cast<byte, ulong>(values), keep, valid, n, MemoryMarshal.Cast<byte, ulong>(target));
            case 16: return Values(MemoryMarshal.Cast<byte, Int128>(values), keep, valid, n, MemoryMarshal.Cast<byte, Int128>(target));
        }
        int words = Check(keep, valid, n);
        if (values.Length / width < (valid.IsEmpty ? n : Kept(valid, default, n))) throw new ArgumentException("Fewer values than valid slots.", nameof(values));
        if (target.Length / width < Kept(keep, valid, n)) throw new ArgumentException("The target is shorter than the values kept.", nameof(target));
        int j = 0, rank = 0;
        for (int w = 0; w < words; w++)
        {
            ulong present = valid.IsEmpty ? Slots(w, n) : valid[w] & Slots(w, n);
            for (ulong kept = keep[w] & present; kept != 0; kept &= kept - 1, j++)
            {
                int bit = BitOperations.TrailingZeroCount(kept);
                int at = valid.IsEmpty ? (w << 6) + bit : rank + BitOperations.PopCount(present & ((1UL << bit) - 1));
                values.Slice(at * width, width).CopyTo(target[(j * width)..]);
            }
            if (!valid.IsEmpty) rank += BitOperations.PopCount(present);
        }
        return j;
    }

    /// <summary>
    /// The bits of the kept slots, packed: bit j of <paramref name="target"/> is the bit of <paramref name="bits"/> at
    /// the j-th kept slot (a validity of the slots kept); bits past them are 0. Returns how many are set.
    /// </summary>
    public static int Bits(ReadOnlySpan<ulong> bits, ReadOnlySpan<ulong> keep, int n, Span<ulong> target)
    {
        int words = Check(keep, default, n);
        if (bits.Length < words) throw new ArgumentException("The bits are fewer than the slots.", nameof(bits));
        int kept = Kept(keep, default, n);
        if (target.Length < (kept + 63) >> 6) throw new ArgumentException("The target is shorter than the bits kept.", nameof(target));
        target[..((kept + 63) >> 6)].Clear();
        int j = 0, set = 0;
        for (int w = 0; w < words; w++)
        {
            ulong selected = keep[w] & Slots(w, n), source = bits[w];
            if (selected == ulong.MaxValue)
            {
                // A whole word lands across at most two target words.
                target[j >> 6] |= source << (j & 63);
                if ((j & 63) != 0) target[(j >> 6) + 1] |= source >> (64 - (j & 63));
                set += BitOperations.PopCount(source);
                j += 64;
                continue;
            }
            for (; selected != 0; selected &= selected - 1, j++)
            {
                ulong bit = source >> BitOperations.TrailingZeroCount(selected) & 1;
                target[j >> 6] |= bit << (j & 63);
                set += (int)bit;
            }
        }
        return set;
    }

    // The words of n slots, checked against the masks (a validity may be empty).
    private static int Check(ReadOnlySpan<ulong> keep, ReadOnlySpan<ulong> valid, int n)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(n);
        int words = (int)(((uint)n + 63) >> 6);
        if (keep.Length < words) throw new ArgumentException("The keep mask is shorter than the slots.", nameof(keep));
        if (!valid.IsEmpty && valid.Length < words) throw new ArgumentException("The validity is shorter than the slots.", nameof(valid));
        return words;
    }

    /// <summary>The bits of word <paramref name="w"/> that are slots.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong Slots(int w, int n) => n - (w << 6) is >= 0 and < 64 and var left ? (1UL << left) - 1 : ulong.MaxValue;

    private static int Kept(ReadOnlySpan<ulong> keep, ReadOnlySpan<ulong> valid, int n)
    {
        int count = 0, words = (int)(((uint)n + 63) >> 6);
        if (words == 0) return 0;
        if (valid.IsEmpty) foreach (ulong word in keep[..(words - 1)]) count += BitOperations.PopCount(word);
        else for (int w = 0; w < words - 1; w++) count += BitOperations.PopCount(keep[w] & valid[w]);
        return count + BitOperations.PopCount((valid.IsEmpty ? keep[words - 1] : keep[words - 1] & valid[words - 1]) & Slots(words - 1, n));
    }
}
