using System.Buffers.Binary;
using System.Numerics;
using System.Runtime.CompilerServices;

namespace Kaminari.Sazanami.Encodings;

/// <summary>
/// Base-128 varints (least significant group first, the high bit of a byte marking that another follows) as Protocol
/// Buffers, ORC, Avro and Thrift's compact protocol write them, and the zigzag mapping of signed values onto them.
/// One byte is the common case and is decoded inline; up to 8 bytes decode from one 8-byte load without a loop (and are
/// written with one 8-byte store); the rest (and the end of a buffer) byte by byte. A varint is at most 10 bytes, and
/// its tenth byte holds the 64th bit alone.
/// </summary>
/// <remarks>
/// Reads take the position by value and return the value with the position after it, no <c>ref</c> or <c>out</c>: a
/// caller's position passed by reference to the call that decodes the longer varints lives in memory instead of a
/// register for the whole caller (Avro reads through that shape were 11–12 % slower, inside the same assembly too).
/// </remarks>
internal static class Varint
{
    /// <summary>The longest varint of a 64-bit value.</summary>
    public const int MaxLength = 10;

    /// <summary>
    /// Reads the varint at <paramref name="position"/>: its value and the position after it; an <c>End</c> of -1 (and a
    /// value of 0) when the data ends inside it, it is longer than 10 bytes or it overflows 64 bits.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static (ulong Value, int End) Read(ReadOnlySpan<byte> data, int position)
    {
        if ((uint)position < (uint)data.Length)
        {
            byte b = data[position];
            if (b < 0x80) return (b, position + 1);
        }
        return ReadLong(data, position);
    }

    /// <summary>
    /// Reads a varint of up to 128 bits (at most 19 bytes: ORC's unbounded decimals) at <paramref name="position"/>: its
    /// value and the position after it; an <c>End</c> of -1 (and a value of 0) when the data ends inside it or it
    /// overflows 128 bits.
    /// </summary>
    public static (UInt128 Value, int End) Read128(ReadOnlySpan<byte> data, int position)
    {
        UInt128 value = 0;
        int at = position;
        for (int shift = 0; shift < 128; shift += 7)
        {
            if ((uint)at >= (uint)data.Length) break;
            byte b = data[at++];
            // The nineteenth byte may only hold the top 2 bits.
            if (shift == 126 && b > 3) break;
            value |= (UInt128)(b & 0x7F) << shift;
            if (b < 0x80) return (value, at);
        }
        return (0, -1);
    }

    /// <summary>
    /// After <see cref="Read"/> failed at <paramref name="position"/>: whether the data ended inside the varint (else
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
    /// <see cref="Length"/> bytes, at most <see cref="MaxLength"/>; bytes past them up to the eighth may be overwritten
    /// when there are 8); returns the bytes written.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int Write(Span<byte> destination, ulong value)
    {
        if (value < 0x80)
        {
            destination[0] = (byte)value;
            return 1;
        }
        if (value < 1UL << 56 && destination.Length >= 8)
        {
            // Up to 8 bytes in one store: the 7-bit groups spread into bytes, the continuation bits set but on the last.
            int length = Length(value);
            ulong continuation = 0x8080808080808080UL & ((1UL << ((length - 1) * 8)) - 1);
            BinaryPrimitives.WriteUInt64LittleEndian(destination, SpreadSevenBitGroups(value) | continuation);
            return length;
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
    private static (ulong Value, int End) ReadLong(ReadOnlySpan<byte> data, int position)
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
                return (CompactSevenBitGroups(length == 8 ? word : word & ((1UL << (length * 8)) - 1)), position + length);
            }
        }
        return ReadBytewise(data, position);
    }

    private static (ulong Value, int End) ReadBytewise(ReadOnlySpan<byte> data, int at)
    {
        ulong value = 0;
        for (int shift = 0; shift < 64; shift += 7)
        {
            if ((uint)at >= (uint)data.Length) break;
            byte b = data[at++];
            // The tenth byte may only hold the 64th bit.
            if (shift == 63 && b > 1) break;
            value |= (ulong)(b & 0x7F) << shift;
            if (b < 0x80) return (value, at);
        }
        return (0, -1);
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

    /// <summary>Spreads 56 bits into the low 7 bits of 8 little-endian bytes (the inverse of <see cref="CompactSevenBitGroups"/>).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static ulong SpreadSevenBitGroups(ulong x)
    {
        x = (x & 0x000000000FFFFFFFUL) | ((x & 0x00FFFFFFF0000000UL) << 4);
        x = (x & 0x00003FFF00003FFFUL) | ((x & 0x0FFFC0000FFFC000UL) << 2);
        return (x & 0x007F007F007F007FUL) | ((x & 0x3F803F803F803F80UL) << 1);
    }
}
