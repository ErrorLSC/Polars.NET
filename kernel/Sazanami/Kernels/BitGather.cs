using System.Numerics;
using System.Runtime.InteropServices;

namespace Kaminari.Sazanami.Kernels;

/// <summary>
/// The bits of 64-bit words that a mask names, moved together at the lower end in the order they had. Words that differ in those bits
/// alone keep their order: a key takes no more bits than vary in it (digits as text: 4 of each 8).
/// </summary>
internal readonly struct BitGather
{
    private readonly ulong _mask;
    private readonly Moves _moves; // the bits that go down by 1, 2, 4, .. 32 places, in turn

    [System.Runtime.CompilerServices.InlineArray(6)]
    private struct Moves
    {
        private ulong _first;
    }

    public BitGather(ulong mask)
    {
        _mask = mask;
        ulong left = mask, gaps = ~mask << 1; // at each bit whether the one below it is not in the mask
        for (int i = 0; i < 6; i++)
        {
            // Bits with an odd number of gaps below them, among those not made up for yet.
            ulong odd = gaps;
            for (int s = 1; s < 64; s <<= 1) odd ^= odd << s;
            ulong moved = odd & left;
            _moves[i] = moved;
            left = left ^ moved | moved >> (1 << i);
            gaps &= ~odd;
        }
    }

    /// <summary>The bits of one word.</summary>
    public ulong Of(ulong word)
    {
        word &= _mask;
        for (int i = 0; i < 6; i++)
        {
            ulong moved = word & _moves[i];
            word = word ^ moved | moved >> (1 << i);
        }
        return word;
    }

    /// <summary>Each word replaced by its bits.</summary>
    public void InPlace(Span<ulong> words)
    {
        Span<Vector<ulong>> vectors = MemoryMarshal.Cast<ulong, Vector<ulong>>(words);
        Vector<ulong> mask = new(_mask);
        for (int v = 0; v < vectors.Length; v++) vectors[v] &= mask;
        for (int i = 0; i < 6; i++)
        {
            if (_moves[i] == 0) continue;
            Vector<ulong> moves = new(_moves[i]);
            int by = 1 << i;
            for (int v = 0; v < vectors.Length; v++)
            {
                Vector<ulong> word = vectors[v], moved = word & moves;
                vectors[v] = word ^ moved | Vector.ShiftRightLogical(moved, by);
            }
        }
        foreach (ref ulong word in words[(vectors.Length * Vector<ulong>.Count)..]) word = Of(word);
    }
}
