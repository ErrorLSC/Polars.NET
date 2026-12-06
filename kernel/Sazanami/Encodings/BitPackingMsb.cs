namespace Kaminari.Sazanami.Encodings;

/// <summary>
/// Packing of values of 1–64 bits most significant bit first (ORC's run-length encodings: the first value in the high
/// bits of the first byte), the inverse of <see cref="BitUnpackingMsb"/>. Portable scalar code; the
/// least-significant-first counterpart is <see cref="BitPacker"/>.
/// </summary>
internal static class BitPackingMsb
{
    /// <summary>
    /// Packs <paramref name="values"/> (each below 2^<paramref name="bitWidth"/>) into the first
    /// <see cref="BitUnpackingMsb.PackedBytes"/> bytes of <paramref name="destination"/>; the bits past the last value
    /// are zero. Returns the bytes written.
    /// </summary>
    /// <exception cref="ArgumentException">A value does not fit <paramref name="bitWidth"/> bits, or <paramref name="destination"/> is too short.</exception>
    public static int Pack(ReadOnlySpan<ulong> values, int bitWidth, Span<byte> destination)
    {
        if ((uint)bitWidth > 64u) throw new ArgumentOutOfRangeException(nameof(bitWidth), $"Values of {bitWidth} bits cannot be packed.");
        int bytes = (int)BitUnpackingMsb.PackedBytes(values.Length, bitWidth);
        if (bytes > destination.Length) throw new ArgumentException($"{values.Length} values of {bitWidth} bits need {bytes} bytes, more than the {destination.Length} given.", nameof(destination));
        if (bitWidth == 0) return 0;
        ulong limit = bitWidth == 64 ? ulong.MaxValue : (1UL << bitWidth) - 1;
        // The bits not written out yet, in the low end of the accumulator: fewer than 8 between values.
        UInt128 pending = 0;
        int bits = 0, o = 0;
        foreach (ulong value in values)
        {
            if (value > limit) throw new ArgumentException($"The value {value} does not fit {bitWidth} bits.", nameof(values));
            pending = pending << bitWidth | value;
            bits += bitWidth;
            while (bits >= 8)
            {
                bits -= 8;
                destination[o++] = (byte)(pending >> bits);
            }
            pending &= ((UInt128)1 << bits) - 1;
        }
        if (bits > 0) destination[o++] = (byte)(pending << (8 - bits));
        return o;
    }
}
