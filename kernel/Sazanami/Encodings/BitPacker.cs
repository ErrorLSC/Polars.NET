using System.Buffers.Binary;

namespace Kaminari.Sazanami.Encodings;

/// <summary>
/// Packing of values of 0–32 bits least significant bit first (Parquet's hybrid encoding, Arrow bitmaps and others):
/// the inverse of <see cref="BitUnpacking"/>.
/// </summary>
internal static class BitPacker
{
    /// <summary>The bytes <paramref name="count"/> values of <paramref name="bitWidth"/> bits take.</summary>
    public static long Bytes(long count, int bitWidth) => (count * bitWidth + 7) >> 3;

    /// <summary>
    /// Packs <paramref name="values"/> (each below 2^<paramref name="bitWidth"/>) into the first
    /// <see cref="Bytes"/> bytes of <paramref name="destination"/>; the bits past the last value are zero.
    /// </summary>
    public static void Pack(ReadOnlySpan<uint> values, int bitWidth, Span<byte> destination)
    {
        if (bitWidth == 0) return;
        ulong pending = 0;
        int bits = 0, o = 0;
        foreach (uint value in values)
        {
            pending |= (ulong)value << bits;
            bits += bitWidth;
            while (bits >= 8)
            {
                destination[o++] = (byte)pending;
                pending >>= 8;
                bits -= 8;
            }
        }
        if (bits > 0) destination[o] = (byte)pending;
    }

    /// <summary>Packs values of 0–8 bits (each below 2^<paramref name="bitWidth"/>), as <see cref="Pack(ReadOnlySpan{uint}, int, Span{byte})"/> does.</summary>
    public static void Pack(ReadOnlySpan<byte> values, int bitWidth, Span<byte> destination)
    {
        if (bitWidth == 0) return;
        // Eight values (a word of bytes) at a time, packed in the word: bitWidth whole bytes each; the rest one by one.
        // A whole word is stored while it ends within the packed bytes (nothing past them is touched).
        int o = 0, whole = values.Length & ~7, end = (int)Bytes(values.Length, bitWidth);
        for (int i = 0; i < whole; i += 8)
        {
            ulong packed = Compact(BinaryPrimitives.ReadUInt64LittleEndian(values[i..]), bitWidth);
            if (end - o >= 8) BinaryPrimitives.WriteUInt64LittleEndian(destination[o..], packed);
            else
                for (int b = 0; b < bitWidth; b++) destination[o + b] = (byte)(packed >> (8 * b));
            o += bitWidth;
        }
        uint pending = 0;
        int bits = 0;
        foreach (byte value in values[whole..])
        {
            pending |= (uint)value << bits;
            bits += bitWidth;
            if (bits >= 8)
            {
                destination[o++] = (byte)pending;
                pending >>= 8;
                bits -= 8;
            }
        }
        if (bits > 0) destination[o] = (byte)pending;
    }

    /// <summary>
    /// Eight values of <paramref name="bitWidth"/> bits, one in each byte of a word (the first lowest), packed into its
    /// lowest 8 × <paramref name="bitWidth"/> bits: pairs of bytes, then of halves, then of words joined, each shifted
    /// down onto the end of the one below it.
    /// </summary>
    private static ulong Compact(ulong x, int bitWidth)
    {
        x = (x & 0x00FF00FF00FF00FFUL) | ((x & 0xFF00FF00FF00FF00UL) >> (8 - bitWidth));
        x = (x & 0x0000FFFF0000FFFFUL) | ((x & 0xFFFF0000FFFF0000UL) >> (16 - 2 * bitWidth));
        return (x & 0x00000000FFFFFFFFUL) | ((x & 0xFFFFFFFF00000000UL) >> (32 - 4 * bitWidth));
    }

    /// <summary>Packs values of 0–64 bits (each below 2^<paramref name="bitWidth"/>), as <see cref="Pack(ReadOnlySpan{uint}, int, Span{byte})"/> does.</summary>
    public static void Pack(ReadOnlySpan<ulong> values, int bitWidth, Span<byte> destination)
    {
        if (bitWidth == 0) return;
        UInt128 pending = 0;
        int bits = 0, o = 0;
        foreach (ulong value in values)
        {
            pending |= (UInt128)value << bits;
            bits += bitWidth;
            while (bits >= 8)
            {
                destination[o++] = (byte)pending;
                pending >>= 8;
                bits -= 8;
            }
        }
        if (bits > 0) destination[o] = (byte)pending;
    }
}
