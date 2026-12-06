using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Kaminari.Sazanami.Encodings;

/// <summary>
/// Packing of values of 1–64 bits most significant bit first (ORC's run-length encodings: the first value in the high
/// bits of the first byte), the inverse of <see cref="BitUnpackingMsb"/>. Portable scalar code: whole-byte widths
/// (8, 16, … 64 bits: ORC's aligned widths) stored as big-endian words, other widths through a 64-bit accumulator;
/// the least-significant-first counterpart is <see cref="BitPacker"/>.
/// </summary>
internal static class BitPackingMsb
{
    /// <summary>
    /// Packs <paramref name="values"/> (each below 2^<paramref name="bitWidth"/>) into the first
    /// <see cref="BitUnpackingMsb.PackedBytes"/> bytes of <paramref name="destination"/>; the bits past the last value
    /// are zero, the bytes past them untouched. Returns the bytes written.
    /// </summary>
    /// <exception cref="ArgumentException">A value does not fit <paramref name="bitWidth"/> bits, or <paramref name="destination"/> is too short.</exception>
    public static int Pack(ReadOnlySpan<ulong> values, int bitWidth, Span<byte> destination)
    {
        if ((uint)bitWidth > 64u) throw new ArgumentOutOfRangeException(nameof(bitWidth), $"Values of {bitWidth} bits cannot be packed.");
        int bytes = (int)BitUnpackingMsb.PackedBytes(values.Length, bitWidth);
        if (bytes > destination.Length) throw new ArgumentException($"{values.Length} values of {bitWidth} bits need {bytes} bytes, more than the {destination.Length} given.", nameof(destination));
        if (bitWidth == 0) return 0;
        ulong limit = bitWidth == 64 ? ulong.MaxValue : (1UL << bitWidth) - 1;
        ulong all = (bitWidth & 7) == 0 ? WholeBytes(values, bitWidth >> 3, destination[..bytes])
            : bitWidth <= 56 ? Accumulated(values, bitWidth, destination)
            : Wide(values, bitWidth, destination);
        if (all > limit)
        {
            foreach (ulong value in values)
            {
                if (value > limit) throw new ArgumentException($"The value {value} does not fit {bitWidth} bits.", nameof(values));
            }
        }
        return bytes;

        // Whole-byte widths: each value its low `size` bytes, big-endian; 8-byte stores where the next 8 bytes are the run's.
        // Returns the values OR-ed (checked against the width by the caller).
        static ulong WholeBytes(ReadOnlySpan<ulong> values, int size, Span<byte> destination)
        {
            ulong all = 0;
            ref byte d = ref MemoryMarshal.GetReference(destination);
            int i = 0;
            switch (size)
            {
                case 1:
                    for (; i < values.Length; i++)
                    {
                        ulong v = values[i];
                        all |= v;
                        Unsafe.Add(ref d, i) = (byte)v;
                    }
                    return all;
                case 2:
                    for (; i < values.Length; i++)
                    {
                        ulong v = values[i];
                        all |= v;
                        Unsafe.WriteUnaligned(ref Unsafe.Add(ref d, 2 * i), BinaryPrimitives.ReverseEndianness((ushort)v));
                    }
                    return all;
                case 4:
                    for (; i < values.Length; i++)
                    {
                        ulong v = values[i];
                        all |= v;
                        Unsafe.WriteUnaligned(ref Unsafe.Add(ref d, 4 * i), BinaryPrimitives.ReverseEndianness((uint)v));
                    }
                    return all;
                case 8:
                    for (; i < values.Length; i++)
                    {
                        ulong v = values[i];
                        all |= v;
                        Unsafe.WriteUnaligned(ref Unsafe.Add(ref d, 8 * i), BinaryPrimitives.ReverseEndianness(v));
                    }
                    return all;
            }
            // 3, 5, 6, 7 bytes: the value shifted to the top of an 8-byte word, stored whole (the bytes past it are the next
            // values', written over after); the last values, whose word would pass the run's end, byte by byte.
            int shift = 64 - 8 * size;
            int words = destination.Length >= 8 ? (destination.Length - 8) / size + 1 : 0;
            for (; i < Math.Min(words, values.Length); i++)
            {
                ulong v = values[i];
                all |= v;
                Unsafe.WriteUnaligned(ref Unsafe.Add(ref d, size * i), BinaryPrimitives.ReverseEndianness(v << shift));
            }
            for (; i < values.Length; i++)
            {
                ulong v = values[i];
                all |= v;
                for (int b = 0; b < size; b++) Unsafe.Add(ref d, size * i + b) = (byte)(v >> (8 * (size - 1 - b)));
            }
            return all;
        }

        // Widths up to 56 bits: fewer than 8 bits wait between values, so value and waiting bits fit 64.
        static ulong Accumulated(ReadOnlySpan<ulong> values, int bitWidth, Span<byte> destination)
        {
            ulong all = 0, pending = 0;
            int bits = 0, o = 0;
            foreach (ulong value in values)
            {
                all |= value;
                pending = pending << bitWidth | (value & ((1UL << bitWidth) - 1));
                bits += bitWidth;
                while (bits >= 8)
                {
                    bits -= 8;
                    destination[o++] = (byte)(pending >> bits);
                }
                pending &= (1UL << bits) - 1;
            }
            if (bits > 0) destination[o] = (byte)(pending << (8 - bits));
            return all;
        }

        // Widths of 57–63 bits (no whole bytes): a 128-bit accumulator.
        static ulong Wide(ReadOnlySpan<ulong> values, int bitWidth, Span<byte> destination)
        {
            ulong all = 0;
            UInt128 pending = 0;
            int bits = 0, o = 0;
            foreach (ulong value in values)
            {
                all |= value;
                pending = pending << bitWidth | (value & ((1UL << bitWidth) - 1));
                bits += bitWidth;
                while (bits >= 8)
                {
                    bits -= 8;
                    destination[o++] = (byte)(pending >> bits);
                }
                pending &= ((UInt128)1 << bits) - 1;
            }
            if (bits > 0) destination[o] = (byte)(pending << (8 - bits));
            return all;
        }
    }
}
