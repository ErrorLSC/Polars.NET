using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Arrow.Builders;

namespace Kaminari.Sazanami.Kernels;

/// <summary>
/// Two's complement integers as formats store decimals: big-endian bytes of any length (Parquet, Avro, Iceberg) read
/// into the little-endian values Arrow holds (a <see cref="long"/>, an <see cref="Int128"/>, <see cref="Int256Bits"/>),
/// and little-endian values of any width written back as big-endian bytes of any width; a value that does not fit the
/// width it is given is reported, never cut. Nothing is allocated but by <see cref="MinimalBigEndian"/>, which returns
/// an array.
/// </summary>
internal static class TwosComplement
{
    /// <summary>Big-endian two's complement of 1 to 8 bytes as a <see cref="long"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static long ReadLong(ReadOnlySpan<byte> bigEndian)
    {
        long value = (sbyte)bigEndian[0];
        for (int i = 1; i < bigEndian.Length; i++) value = value << 8 | bigEndian[i];
        return value;
    }

    /// <summary>
    /// Big-endian two's complement of any length as an <see cref="Int128"/> (an empty span is 0); false when it does not
    /// fit (bytes beyond the last 16 that are not sign extension).
    /// </summary>
    public static bool TryReadInt128(ReadOnlySpan<byte> bigEndian, out Int128 value)
    {
        value = 0;
        if (bigEndian.IsEmpty) return true;
        if (bigEndian.Length > 16)
        {
            if (!Narrows(bigEndian, 16)) return false;
            bigEndian = bigEndian[^16..];
        }
        value = bigEndian.Length <= 8 ? ReadLong(bigEndian) : new Int128((ulong)ReadLong(bigEndian[..^8]), BinaryPrimitives.ReadUInt64BigEndian(bigEndian[^8..]));
        return true;
    }

    /// <summary>
    /// Big-endian two's complement of any length as 256 bits (an empty span is 0); false when it does not fit (bytes
    /// beyond the last 32 that are not sign extension).
    /// </summary>
    public static bool TryReadInt256(ReadOnlySpan<byte> bigEndian, out Int256Bits value)
    {
        value = default;
        if (bigEndian.IsEmpty) return true;
        if (bigEndian.Length > 32)
        {
            if (!Narrows(bigEndian, 32)) return false;
            bigEndian = bigEndian[^32..];
        }
        ulong fill = (sbyte)bigEndian[0] < 0 ? ulong.MaxValue : 0;
        value.P0 = Word(bigEndian, 0, fill);
        value.P1 = Word(bigEndian, 1, fill);
        value.P2 = Word(bigEndian, 2, fill);
        value.P3 = Word(bigEndian, 3, fill);
        return true;

        // Little-endian word w of the value: the bytes it holds, from the end of the big-endian span, sign-filled above.
        static ulong Word(ReadOnlySpan<byte> bigEndian, int w, ulong fill)
        {
            ulong word = fill;
            for (int b = 0; b < 8; b++)
            {
                int at = bigEndian.Length - 1 - (8 * w + b);
                if (at < 0) break;
                word = word & ~(0xFFUL << (8 * b)) | (ulong)bigEndian[at] << (8 * b);
            }
            return word;
        }
    }

    /// <summary>
    /// Whether the little-endian value holds in its low <paramref name="bytes"/>: those above are the sign extension of
    /// the top one kept (always so when <paramref name="bytes"/> covers the whole value).
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="bytes"/> is below 1.</exception>
    public static bool FitsIn(ReadOnlySpan<byte> littleEndian, int bytes)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(bytes, 1);
        if (bytes >= littleEndian.Length) return true;
        return !littleEndian[bytes..].ContainsAnyExcept((sbyte)littleEndian[bytes - 1] < 0 ? (byte)0xFF : (byte)0);
    }

    /// <summary>
    /// Writes the little-endian value as big-endian bytes filling <paramref name="bigEndian"/>, sign-extended when it is
    /// wider; false, with nothing written, when the value does not hold in it (<see cref="FitsIn"/>).
    /// </summary>
    public static bool TryWriteBigEndian(ReadOnlySpan<byte> littleEndian, Span<byte> bigEndian)
    {
        int bytes = Math.Min(littleEndian.Length, bigEndian.Length);
        if (!FitsIn(littleEndian, bytes)) return false;
        bigEndian[..^bytes].Fill((sbyte)littleEndian[^1] < 0 ? (byte)0xFF : (byte)0);
        Span<byte> low = bigEndian[^bytes..];
        littleEndian[..bytes].CopyTo(low);
        low.Reverse();
        return true;
    }

    /// <summary>
    /// Writes big-endian <paramref name="bigEndian"/> again into <paramref name="into"/>, sign-extended when it is wider
    /// (an empty span is 0); false, with nothing written, when the value does not hold in it.
    /// </summary>
    public static bool TryResizeBigEndian(ReadOnlySpan<byte> bigEndian, Span<byte> into)
    {
        if (bigEndian.IsEmpty)
        {
            into.Clear();
            return true;
        }
        if (bigEndian.Length > into.Length)
        {
            if (into.IsEmpty || !Narrows(bigEndian, into.Length)) return false;
            bigEndian = bigEndian[^into.Length..];
        }
        into[..^bigEndian.Length].Fill((sbyte)bigEndian[0] < 0 ? (byte)0xFF : (byte)0);
        bigEndian.CopyTo(into[^bigEndian.Length..]);
        return true;
    }

    /// <summary>
    /// Orders two big-endian two's complement values of any lengths by value (an empty span is 0): negative, zero or
    /// positive as <paramref name="a"/> is below, equal to or above <paramref name="b"/>.
    /// </summary>
    public static int CompareBigEndian(ReadOnlySpan<byte> a, ReadOnlySpan<byte> b)
    {
        bool aNegative = !a.IsEmpty && (sbyte)a[0] < 0, bNegative = !b.IsEmpty && (sbyte)b[0] < 0;
        if (aNegative != bNegative) return aNegative ? -1 : 1;
        // Of one sign, the shorter extended with its sign byte compares unsigned byte by byte.
        byte fill = aNegative ? (byte)0xFF : (byte)0;
        int length = Math.Max(a.Length, b.Length);
        for (int i = 0; i < length; i++)
        {
            byte x = i < length - a.Length ? fill : a[i - (length - a.Length)];
            byte y = i < length - b.Length ? fill : b[i - (length - b.Length)];
            if (x != y) return x < y ? -1 : 1;
        }
        return 0;
    }

    /// <summary>
    /// <paramref name="value"/> in the fewest big-endian two's complement bytes that hold it (at least one), as a new
    /// array: the form Iceberg keeps a decimal's bound in. The one member here that allocates.
    /// </summary>
    public static byte[] MinimalBigEndian(Int128 value)
    {
        Span<byte> bytes = stackalloc byte[16];
        return bytes[..WriteMinimalBigEndian(value, bytes)].ToArray();
    }

    /// <summary>
    /// <paramref name="value"/> in the fewest big-endian two's complement bytes that hold it (at least one), at the start
    /// of <paramref name="destination"/> (16 bytes or more); returns how many.
    /// </summary>
    public static int WriteMinimalBigEndian(Int128 value, Span<byte> destination)
    {
        BinaryPrimitives.WriteInt128BigEndian(destination, value);
        int start = 0;
        // A leading byte goes when it only extends the sign of the next one.
        while (start < 15 && destination[start] == ((sbyte)destination[start + 1] < 0 ? 0xFF : 0x00)) start++;
        int length = 16 - start;
        destination.Slice(start, length).CopyTo(destination);
        return length;
    }

    // Whether big-endian bytes narrow to their last `bytes`: those ahead are sign extension of the first one kept.
    private static bool Narrows(ReadOnlySpan<byte> bigEndian, int bytes)
    {
        int extra = bigEndian.Length - bytes;
        return !bigEndian[..extra].ContainsAnyExcept((sbyte)bigEndian[extra] < 0 ? (byte)0xFF : (byte)0);
    }
}
