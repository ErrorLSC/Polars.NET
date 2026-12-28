using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;

namespace Kaminari.Sazanami.Filters;

/// <summary>
/// The outcomes of a small dictionary's entries looked up for its rows, 16 rows at a time: the entries' bits lie in one vector, a row's byte of them and its bit
/// in that byte are two byte shuffles. Measured on 65,536 rows (Native AOT, x86-64-v3, ns a row): 0.17-0.21 for 11 to 120 entries; without shuffles, the bit
/// made of the index as a float's exponent 0.25 for 31 entries and 0.64 for 120, a shift of the bits row by row 0.49, a table of a byte an entry 0.80.
/// </summary>
internal static class EntryBits
{
    /// <summary>The most entries whose bits a vector holds.</summary>
    public const int Most = 128;

    /// <summary>Whether shuffles by indices known at run time alone are instructions: the .NET 8 runtime calls a scalar loop for each.</summary>
    private static readonly bool s_shuffles = Vector128.IsHardwareAccelerated && Environment.Version.Major >= 9;

    /// <summary>
    /// Sets bit i of <paramref name="rows"/> to bit <paramref name="indices"/>[i] of <paramref name="bits"/>, and clears the bits past the last row. False, the rows then
    /// of no meaning, where this is no quicker than a lookup row by row (many entries, few rows, no shuffles), or an index is not below <paramref name="entries"/>.
    /// </summary>
    public static bool TryLookup(ReadOnlySpan<int> indices, ReadOnlySpan<ulong> bits, int entries, Span<ulong> rows) => TryLookup(indices, bits, entries, rows, s_shuffles);

    /// <summary>The same with shuffles or without (then of 64 entries at most).</summary>
    internal static bool TryLookup(ReadOnlySpan<int> indices, ReadOnlySpan<ulong> bits, int entries, Span<ulong> rows, bool shuffles)
    {
        if (entries > (shuffles ? Most : 64) || entries == 0 || indices.Length < 64) return false;
        ulong first = bits[0], second = entries > 64 ? bits[1] : 0;
        if (!shuffles) return Shifted(indices, first, entries, rows);
        Vector128<byte> table = Vector128.Create(first, second).AsByte(), bitOf = Vector128.Create(0x8040201008040201ul).AsByte();
        Vector128<byte> low = Vector128.Create((byte)7);
        ref int index = ref MemoryMarshal.GetReference(indices);
        Vector128<uint> most = Vector128<uint>.Zero;
        int full = indices.Length >> 6;
        for (int w = 0; w < full; w++, index = ref Unsafe.Add(ref index, 64))
        {
            ulong word = 0;
            for (int k = 0; k < 64; k += 16)
            {
                nuint at = (nuint)k;
                Vector128<uint> a = Vector128.LoadUnsafe(ref index, at).AsUInt32(), b = Vector128.LoadUnsafe(ref index, at + 4).AsUInt32();
                Vector128<uint> c = Vector128.LoadUnsafe(ref index, at + 8).AsUInt32(), d = Vector128.LoadUnsafe(ref index, at + 12).AsUInt32();
                // (In the same pass: a batch's indices are more than a core's caches hold.)
                most = Vector128.Max(most, Vector128.Max(Vector128.Max(a, b), Vector128.Max(c, d)));
                Vector128<byte> entry = Vector128.Narrow(Vector128.Narrow(a, b), Vector128.Narrow(c, d));
                // (An entry is below 128: its byte is below 16.)
                Vector128<byte> held = Vector128.Shuffle(table, Vector128.ShiftRightLogical(entry, 3)), bit = Vector128.Shuffle(bitOf, entry & low);
                word |= (ulong)Vector128.Equals(held & bit, bit).ExtractMostSignificantBits() << k;
            }
            rows[w] = word;
        }
        if ((indices.Length & 63) != 0)
        {
            ulong word = 0;
            for (int i = full << 6; i < indices.Length; i++)
            {
                if ((uint)indices[i] >= (uint)entries) return false;
                word |= ((indices[i] < 64 ? first : second) >> (indices[i] & 63) & 1) << (i & 63);
            }
            rows[full] = word;
        }
        return Vector128.LessThanAll(most, Vector128.Create((uint)entries));
    }

    private static bool Shifted(ReadOnlySpan<int> indices, ulong bits, int entries, Span<ulong> rows)
    {
        uint most = 0;
        for (int w = 0; w << 6 < indices.Length; w++)
        {
            ReadOnlySpan<int> run = indices[(w << 6)..Math.Min(indices.Length, (w + 1) << 6)];
            ulong word = 0;
            for (int k = 0; k < run.Length; k++)
            {
                most = Math.Max(most, (uint)run[k]);
                word |= (bits >> run[k] & 1) << k;
            }
            rows[w] = word;
        }
        return most < (uint)entries;
    }
}
