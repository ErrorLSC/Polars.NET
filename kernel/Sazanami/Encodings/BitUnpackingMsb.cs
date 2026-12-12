using System.Buffers.Binary;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using static Kaminari.Sazanami.Encodings.BitWidths;

namespace Kaminari.Sazanami.Encodings;

/// <summary>
/// Unpacking of values of 1–64 bits packed most significant bit first (ORC's run-length encodings: the first value in
/// the high bits of the first byte). Into 64-bit integers, values of up to 56 bits go by whole groups of 8 through a
/// kernel per width (each value one big-endian 8-byte load and two constant shifts; a group needs 8 readable bytes past
/// its own, see <see cref="BitUnpack.SafeGroups"/>); whole bytes and big-endian 16-, 32- and 64-bit values are swapped
/// in bulk; the rest is read value by value (an 8-byte load each, and the byte after it where a value of more than 57
/// bits starts mid-byte). Portable scalar code. The least-significant-first counterpart is <see cref="BitUnpacking"/>.
/// </summary>
internal static unsafe class BitUnpackingMsb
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
        if (Unsafe.SizeOf<T>() == 8 && bitWidth <= 56 && (first & 7) == 0)
        {
            Span<long> longs = MemoryMarshal.Cast<T, long>(destination);
            int done = Groups<Plain>(packed, first, bitWidth, longs);
            if (done < longs.Length) UnpackGeneral(packed, first + done, bitWidth, longs[done..]);
            return;
        }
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

    /// <summary>
    /// <see cref="Unpack{T}"/> into longs, each value then zigzag-decoded (<see cref="Varint.ZigZag(ulong)"/>; in the
    /// same pass where the values go by groups).
    /// </summary>
    public static void UnpackZigZag(ReadOnlySpan<byte> packed, long first, int bitWidth, Span<long> destination)
    {
        int done = 0;
        if (bitWidth is > 0 and <= 56 && (first & 7) == 0)
        {
            if (PackedBytes(first + destination.Length, bitWidth) > packed.Length)
                throw new ArgumentException($"{destination.Length} values of {bitWidth} bits from value {first} need more than the {packed.Length} bytes given.", nameof(packed));
            done = Groups<ZigZagged>(packed, first, bitWidth, destination);
        }
        Span<long> rest = destination[done..];
        Unpack(packed, first + done, bitWidth, rest);
        foreach (ref long v in rest) v = Varint.ZigZag((ulong)v);
    }

    /// <summary>
    /// The whole groups of 8 values from value <paramref name="first"/> (a multiple of 8) that have 8 readable bytes
    /// past them, by the kernel of the width (1–56); returns the values done.
    /// </summary>
    private static int Groups<TOut>(ReadOnlySpan<byte> packed, long first, int bitWidth, Span<long> destination) where TOut : struct, IOutput
    {
        long startByte = first / 8 * bitWidth;
        int groups = (int)Math.Min(destination.Length / 8, BitUnpack.SafeGroups(packed.Length, startByte, bitWidth));
        if (groups <= 0) return 0;
        delegate*<byte*, long*, int, void> kernel = bitWidth switch
        {
            1 => &Groups<B1, TOut>,
            2 => &Groups<B2, TOut>,
            3 => &Groups<B3, TOut>,
            4 => &Groups<B4, TOut>,
            5 => &Groups<B5, TOut>,
            6 => &Groups<B6, TOut>,
            7 => &Groups<B7, TOut>,
            8 => &Groups<B8, TOut>,
            9 => &Groups<B9, TOut>,
            10 => &Groups<B10, TOut>,
            11 => &Groups<B11, TOut>,
            12 => &Groups<B12, TOut>,
            13 => &Groups<B13, TOut>,
            14 => &Groups<B14, TOut>,
            15 => &Groups<B15, TOut>,
            16 => &Groups<B16, TOut>,
            17 => &Groups<B17, TOut>,
            18 => &Groups<B18, TOut>,
            19 => &Groups<B19, TOut>,
            20 => &Groups<B20, TOut>,
            21 => &Groups<B21, TOut>,
            22 => &Groups<B22, TOut>,
            23 => &Groups<B23, TOut>,
            24 => &Groups<B24, TOut>,
            25 => &Groups<B25, TOut>,
            26 => &Groups<B26, TOut>,
            27 => &Groups<B27, TOut>,
            28 => &Groups<B28, TOut>,
            29 => &Groups<B29, TOut>,
            30 => &Groups<B30, TOut>,
            31 => &Groups<B31, TOut>,
            32 => &Groups<B32, TOut>,
            33 => &Groups<B33, TOut>,
            34 => &Groups<B34, TOut>,
            35 => &Groups<B35, TOut>,
            36 => &Groups<B36, TOut>,
            37 => &Groups<B37, TOut>,
            38 => &Groups<B38, TOut>,
            39 => &Groups<B39, TOut>,
            40 => &Groups<B40, TOut>,
            41 => &Groups<B41, TOut>,
            42 => &Groups<B42, TOut>,
            43 => &Groups<B43, TOut>,
            44 => &Groups<B44, TOut>,
            45 => &Groups<B45, TOut>,
            46 => &Groups<B46, TOut>,
            47 => &Groups<B47, TOut>,
            48 => &Groups<B48, TOut>,
            49 => &Groups<B49, TOut>,
            50 => &Groups<B50, TOut>,
            51 => &Groups<B51, TOut>,
            52 => &Groups<B52, TOut>,
            53 => &Groups<B53, TOut>,
            54 => &Groups<B54, TOut>,
            55 => &Groups<B55, TOut>,
            56 => &Groups<B56, TOut>,
            _ => throw new ArgumentOutOfRangeException(nameof(bitWidth)),
        };
        fixed (byte* source = packed)
        fixed (long* target = destination)
            kernel(source + startByte, target, groups);
        return groups * 8;
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static void Groups<TBits, TOut>(byte* src, long* dst, int groups) where TBits : IBits where TOut : struct, IOutput
    {
        int w = TBits.Value;
        for (int g = 0; g < groups; g++, src += w, dst += 8)
        {
            dst[0] = Value<TBits, TOut>(src, 0);
            dst[1] = Value<TBits, TOut>(src, 1);
            dst[2] = Value<TBits, TOut>(src, 2);
            dst[3] = Value<TBits, TOut>(src, 3);
            dst[4] = Value<TBits, TOut>(src, 4);
            dst[5] = Value<TBits, TOut>(src, 5);
            dst[6] = Value<TBits, TOut>(src, 6);
            dst[7] = Value<TBits, TOut>(src, 7);
        }
    }

    /// <summary>Value <paramref name="k"/> of a group (constants fold: one big-endian load and two shifts; at most 56 bits, so within the 8 bytes from its first).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static long Value<TBits, TOut>(byte* src, int k) where TBits : IBits where TOut : struct, IOutput
    {
        int w = TBits.Value, bit = k * w;
        ulong word = BinaryPrimitives.ReverseEndianness(Unsafe.ReadUnaligned<ulong>(src + (bit >> 3)));
        return TOut.Apply((word << (bit & 7)) >> (64 - w));
    }

    /// <summary>What a kernel stores of a value.</summary>
    private interface IOutput
    {
        static abstract long Apply(ulong value);
    }

    private readonly struct Plain : IOutput
    {
        public static long Apply(ulong value) => (long)value;
    }

    private readonly struct ZigZagged : IOutput
    {
        public static long Apply(ulong value) => Varint.ZigZag(value);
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
