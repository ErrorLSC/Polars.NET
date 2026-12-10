using System.Buffers.Binary;
using System.Numerics;
using System.Runtime.CompilerServices;

namespace Kaminari.Sazanami.Encodings;

/// <summary>
/// Base-128 varints (least significant group first, the high bit of a byte marking that another follows) as Protocol
/// Buffers, ORC, Avro and Thrift's compact protocol write them, and the zigzag mapping of signed values onto them.
/// One byte is the common case and is decoded inline; up to 8 bytes decode from one 8-byte load without a loop; the
/// rest (and the end of a buffer) byte by byte. A varint is at most 10 bytes, and its tenth byte holds the 64th bit
/// alone.
/// </summary>
internal static class Varint
{
    /// <summary>The longest varint of a 64-bit value.</summary>
    public const int MaxLength = 10;

    /// <summary>
    /// Reads the varint at <paramref name="position"/>, advancing past it; false (the position unchanged) when the data
    /// ends inside it or it is longer than 10 bytes or overflows 64 bits.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool TryRead(ReadOnlySpan<byte> data, ref int position, out ulong value)
    {
        if ((uint)position < (uint)data.Length)
        {
            byte b = data[position];
            if (b < 0x80)
            {
                position++;
                value = b;
                return true;
            }
        }
        return TryReadLong(data, ref position, out value);
    }

    /// <summary>
    /// Reads a varint of up to 128 bits (at most 19 bytes: ORC's unbounded decimals) at <paramref name="position"/>,
    /// advancing past it; false (the position unchanged) when the data ends inside it or it overflows 128 bits.
    /// </summary>
    public static bool TryRead128(ReadOnlySpan<byte> data, ref int position, out UInt128 value)
    {
        value = 0;
        int at = position;
        for (int shift = 0; shift < 128; shift += 7)
        {
            if ((uint)at >= (uint)data.Length) break;
            byte b = data[at++];
            // The nineteenth byte may only hold the top 2 bits.
            if (shift == 126 && b > 3) break;
            value |= (UInt128)(b & 0x7F) << shift;
            if (b < 0x80)
            {
                position = at;
                return true;
            }
        }
        value = 0;
        return false;
    }

    /// <summary>
    /// After <see cref="TryRead"/> failed at <paramref name="position"/>: whether the data ended inside the varint (else
    /// the varint is longer than 10 bytes or overflows 64 bits), for errors that tell the two apart.
    /// </summary>
    public static bool EndsInside(ReadOnlySpan<byte> data, int position)
    {
        ReadOnlySpan<byte> rest = data[position..];
        return rest.Length < MaxLength && !rest.ContainsAnyInRange((byte)0, (byte)0x7F);
    }

    /// <summary>The longest varint of a 128-bit value.</summary>
    public const int MaxLength128 = 19;

    /// <summary>The bytes the varint of <paramref name="value"/> takes (1–10).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int Length(ulong value) => (70 - BitOperations.LeadingZeroCount(value | 1)) / 7;

    /// <summary>
    /// Writes the varint of <paramref name="value"/> at the start of <paramref name="destination"/> (room for
    /// <see cref="Length"/> bytes, at most <see cref="MaxLength"/>); returns the bytes written.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int Write(Span<byte> destination, ulong value)
    {
        if (value < 0x80)
        {
            destination[0] = (byte)value;
            return 1;
        }
        int n = 0;
        do
        {
            destination[n++] = (byte)(value | 0x80);
            value >>= 7;
        } while (value >= 0x80);
        destination[n++] = (byte)value;
        return n;
    }

    /// <summary>Writes the varint of 128-bit <paramref name="value"/> (at most <see cref="MaxLength128"/> bytes); returns the bytes written.</summary>
    public static int Write128(Span<byte> destination, UInt128 value)
    {
        if (value >> 64 == 0) return Write(destination, (ulong)value);
        int n = 0;
        do
        {
            destination[n++] = (byte)((byte)value | 0x80);
            value >>= 7;
        } while (value >= 0x80);
        destination[n++] = (byte)value;
        return n;
    }

    /// <summary>The zigzag encoding of 128-bit <paramref name="value"/>.</summary>
    public static UInt128 ToZigZag(Int128 value) => (UInt128)((value << 1) ^ (value >> 127));

    /// <summary>The value of zigzag-encoded 128-bit <paramref name="value"/>.</summary>
    public static Int128 ZigZag(UInt128 value) => (Int128)(value >> 1) ^ -(Int128)(value & 1);

    /// <summary>The value of zigzag-encoded <paramref name="value"/> (0, -1, 1, -2, … for 0, 1, 2, 3, …).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static long ZigZag(ulong value) => (long)(value >> 1) ^ -(long)(value & 1);

    /// <summary>The zigzag encoding of <paramref name="value"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static ulong ToZigZag(long value) => (ulong)((value << 1) ^ (value >> 63));

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static bool TryReadLong(ReadOnlySpan<byte> data, ref int position, out ulong value)
    {
        // Up to 8 bytes (values below 2^56) branch-free from one load: find the terminating byte, mask the rest off,
        // compact the 7-bit groups.
        if ((uint)position <= (uint)data.Length && data.Length - position >= 8)
        {
            ulong word = BinaryPrimitives.ReadUInt64LittleEndian(data[position..]);
            ulong stops = ~word & 0x8080808080808080UL;
            if (stops != 0)
            {
                int length = (BitOperations.TrailingZeroCount(stops) >> 3) + 1;
                position += length;
                value = CompactSevenBitGroups(length == 8 ? word : word & ((1UL << (length * 8)) - 1));
                return true;
            }
        }
        return TryReadBytewise(data, ref position, out value);
    }

    private static bool TryReadBytewise(ReadOnlySpan<byte> data, ref int position, out ulong value)
    {
        value = 0;
        int at = position;
        for (int shift = 0; shift < 64; shift += 7)
        {
            if ((uint)at >= (uint)data.Length) break;
            byte b = data[at++];
            // The tenth byte may only hold the 64th bit.
            if (shift == 63 && b > 1) break;
            value |= (ulong)(b & 0x7F) << shift;
            if (b < 0x80)
            {
                position = at;
                return true;
            }
        }
        value = 0;
        return false;
    }

    /// <summary>Packs the low 7 bits of each of 8 little-endian bytes into 56 contiguous bits (SWAR).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static ulong CompactSevenBitGroups(ulong x)
    {
        x &= 0x7F7F7F7F7F7F7F7FUL;
        x = (x & 0x007F007F007F007FUL) | ((x & 0x7F007F007F007F00UL) >> 1);
        x = (x & 0x00003FFF00003FFFUL) | ((x & 0x3FFF00003FFF0000UL) >> 2);
        return (x & 0x000000000FFFFFFFUL) | ((x & 0x0FFFFFFF00000000UL) >> 4);
    }
}
