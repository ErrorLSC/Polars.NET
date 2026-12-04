using System.Buffers.Binary;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Kaminari.Sazanami.Encodings;

/// <summary>
/// Unpacking of values of 1–64 bits packed most significant bit first (ORC's run-length encodings: the first value in
/// the high bits of the first byte). Whole bytes and big-endian 16-, 32- and 64-bit values are swapped in bulk; other
/// widths read each value from one big-endian 8-byte load (and the byte after it where a value of more than 57 bits
/// starts mid-byte). The least-significant-first counterpart is <see cref="BitUnpacking"/>.
/// </summary>
internal static class BitUnpackingMsb
{
    /// <summary>The bytes <paramref name="count"/> values of <paramref name="bitWidth"/> bits take, packed.</summary>
    public static long PackedBytes(long count, int bitWidth) => (count * bitWidth + 7) >> 3;

    /// <summary>
    /// Unpacks <paramref name="destination"/>.Length values of <paramref name="bitWidth"/> bits (at most the width of
    /// <typeparamref name="T"/>), the first at value index <paramref name="first"/> of <paramref name="packed"/>, packed
    /// most significant bit first; values are zero-extended (sign them afterwards where the format asks).
    /// </summary>
    /// <exception cref="ArgumentException"><paramref name="packed"/> holds fewer bits than the values take.</exception>
    public static void Unpack<T>(ReadOnlySpan<byte> packed, long first, int bitWidth, Span<T> destination) where T : unmanaged, IBinaryInteger<T>
    {
        if (bitWidth == 0)
        {
            destination.Clear();
            return;
        }
        if ((uint)bitWidth > 8u * (uint)Unsafe.SizeOf<T>()) throw new ArgumentOutOfRangeException(nameof(bitWidth), $"{bitWidth}-bit values do not fit {typeof(T).Name}.");
        if (PackedBytes(first + destination.Length, bitWidth) > packed.Length)
            throw new ArgumentException($"{destination.Length} values of {bitWidth} bits from value {first} need more than the {packed.Length} bytes given.", nameof(packed));
        switch (bitWidth)
        {
            case 8:
                Widen(packed.Slice((int)first, destination.Length), destination);
                return;
            case 16 when typeof(T) == typeof(short) || typeof(T) == typeof(ushort):
                BinaryPrimitives.ReverseEndianness(Words<ushort>(packed, first * 2, destination.Length), Cast<T, ushort>(destination));
                return;
            case 32 when typeof(T) == typeof(int) || typeof(T) == typeof(uint):
                BinaryPrimitives.ReverseEndianness(Words<uint>(packed, first * 4, destination.Length), Cast<T, uint>(destination));
                return;
            case 64 when typeof(T) == typeof(long) || typeof(T) == typeof(ulong):
                BinaryPrimitives.ReverseEndianness(Words<ulong>(packed, first * 8, destination.Length), Cast<T, ulong>(destination));
                return;
        }
        UnpackGeneral(packed, first, bitWidth, destination);
    }

    /// <summary>Any width, value by value (and the reference the bulk paths are tested against).</summary>
    internal static void UnpackGeneral<T>(ReadOnlySpan<byte> packed, long first, int bitWidth, Span<T> destination) where T : unmanaged, IBinaryInteger<T>
    {
        int down = 64 - bitWidth;
        long bit = first * bitWidth;
        int i = 0;
        // While a value's 8-byte load (and the byte after it) stays inside the input.
        for (; i < destination.Length; i++, bit += bitWidth)
        {
            long at = bit >> 3;
            if (at + 9 > packed.Length) break;
            int shift = (int)(bit & 7);
            ulong word = BinaryPrimitives.ReadUInt64BigEndian(packed[(int)at..]) << shift;
            if (shift + bitWidth > 64) word |= (ulong)packed[(int)at + 8] >> (8 - shift);
            destination[i] = T.CreateTruncating(word >> down);
        }
        for (; i < destination.Length; i++, bit += bitWidth) destination[i] = T.CreateTruncating(Tail(packed, bit, bitWidth));
    }

    /// <summary>The value of <paramref name="bitWidth"/> bits at bit <paramref name="bit"/>, near the end of the input.</summary>
    private static ulong Tail(ReadOnlySpan<byte> packed, long bit, int bitWidth)
    {
        ulong value = 0;
        for (int b = 0; b < bitWidth; b++, bit++)
            value = (value << 1) | (uint)((packed[(int)(bit >> 3)] >> (7 - (int)(bit & 7))) & 1);
        return value;
    }

    private static void Widen<T>(ReadOnlySpan<byte> bytes, Span<T> destination) where T : unmanaged, IBinaryInteger<T>
    {
        if (typeof(T) == typeof(byte) || typeof(T) == typeof(sbyte))
        {
            bytes.CopyTo(MemoryMarshal.AsBytes(destination));
            return;
        }
        for (int i = 0; i < bytes.Length; i++) destination[i] = T.CreateTruncating(bytes[i]);
    }

    private static ReadOnlySpan<TTo> Words<TTo>(ReadOnlySpan<byte> packed, long start, int count) where TTo : unmanaged =>
        MemoryMarshal.Cast<byte, TTo>(packed.Slice((int)start, count * Unsafe.SizeOf<TTo>()));

    private static Span<TTo> Cast<TFrom, TTo>(Span<TFrom> destination) where TFrom : unmanaged where TTo : unmanaged =>
        MemoryMarshal.Cast<TFrom, TTo>(destination);
}
