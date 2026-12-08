using System.Buffers;
using System.Numerics;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using Kaminari.Sazanami.Encodings;

namespace Kaminari.Seseragi.Files.Parquet.Encodings;

/// <summary>
/// Writes the RLE / bit-packing hybrid (Encodings.md): runs of 8 or more equal values as RLE runs, the rest as
/// bit-packed groups of 8 (the last group padded with zeros). The inverse of <see cref="RleBitPackedDecoder"/>.
/// </summary>
internal static class RleBitPackedEncoder
{
    /// <summary>
    /// Appends <paramref name="values"/> (each below 2^<paramref name="bitWidth"/>: at most 32 bits for <see cref="uint"/>,
    /// 8 for <see cref="byte"/>, such as levels) to <paramref name="output"/>.
    /// </summary>
    public static void Encode<T>(ReadOnlySpan<T> values, int bitWidth, IBufferWriter<byte> output) where T : unmanaged, IUnsignedNumber<T>, IBinaryInteger<T>
    {
        if (typeof(T) != typeof(uint) && typeof(T) != typeof(byte)) throw new NotSupportedException($"Values of {typeof(T)} are not encoded.");
        int n = values.Length, i = 0, literals = 0; // literals: values[literals..i] wait to be bit-packed
        // Only runs of 8 or more act (shorter ones join the literals): from a run's start (where i always is), on to the
        // first value that begins 8 equal ones, the start of its run (the run's earlier values would have begun 8 equal
        // ones before it), which is measured.
        while (i < n)
        {
            int next = RunOfEight(values, i);
            if (next == n) break;
            T value = values[next];
            i = next;
            int other = values[(i + 8)..].IndexOfAnyExcept(value);
            int run = other < 0 ? n - i : other + 8;
            // Bit-packed groups hold 8 values: fill the pending group from the run first.
            int fill = (8 - (i - literals) % 8) % 8;
            if (fill > 0)
            {
                if (run - fill < 8)
                {
                    i += run;
                    continue;
                }
                i += fill;
                run -= fill;
            }
            BitPacked(values[literals..i], bitWidth, output);
            Rle(uint.CreateTruncating(value), run, bitWidth, output);
            i += run;
            literals = i;
        }
        BitPacked(values[literals..n], bitWidth, output);
    }

    /// <summary>
    /// The first position from <paramref name="from"/> where 8 equal values begin, or the length when none does: 64
    /// positions at a time, a bit set where a value equals the next (vector compares), then where 7 such bits follow.
    /// </summary>
    private static int RunOfEight<T>(ReadOnlySpan<T> values, int from) where T : unmanaged, IBinaryInteger<T>
    {
        int n = values.Length, k = from;
        ref T first = ref MemoryMarshal.GetReference(values);
        for (; k + 65 <= n; k += 58)
        {
            ulong equal = 0;
            for (int c = 0; c < 64; c += Vector128<T>.Count)
            {
                Vector128<T> here = Vector128.LoadUnsafe(ref first, (nuint)(k + c)), after = Vector128.LoadUnsafe(ref first, (nuint)(k + c + 1));
                equal |= (ulong)Vector128.Equals(here, after).ExtractMostSignificantBits() << c;
            }
            ulong two = equal & (equal >> 1), four = two & (two >> 2), seven = four & (four >> 3);
            seven &= (1UL << 58) - 1; // bit t needs bits t .. t+6, all within the word
            if (seven != 0) return k + BitOperations.TrailingZeroCount(seven);
        }
        for (int run = 1; k + 1 < n; k++)
        {
            run = values[k + 1] == values[k] ? run + 1 : 1;
            if (run == 8) return k + 2 - 8;
        }
        return n;
    }

    /// <summary>The bytes <see cref="Encode"/> writes at most for <paramref name="count"/> values.</summary>
    public static int MaxBytes(int count, int bitWidth) => (int)(BitPacker.Bytes(count + 7, bitWidth) + (count / 8 + 1) * 5 + 8);

    private static void BitPacked<T>(ReadOnlySpan<T> values, int bitWidth, IBufferWriter<byte> output) where T : unmanaged
    {
        if (values.IsEmpty) return;
        int groups = (values.Length + 7) / 8;
        int bytes = groups * bitWidth;
        Span<byte> span = output.GetSpan(5 + bytes);
        int o = Varint(((uint)groups << 1) | 1, span);
        Span<byte> packed = span.Slice(o, bytes);
        packed.Clear();
        if (typeof(T) == typeof(byte)) BitPacker.Pack(MemoryMarshal.Cast<T, byte>(values), bitWidth, packed);
        else BitPacker.Pack(MemoryMarshal.Cast<T, uint>(values), bitWidth, packed);
        output.Advance(o + bytes);
    }

    private static void Rle(uint value, int run, int bitWidth, IBufferWriter<byte> output)
    {
        int valueBytes = (bitWidth + 7) / 8;
        Span<byte> span = output.GetSpan(5 + valueBytes);
        int o = Varint((uint)run << 1, span);
        for (int b = 0; b < valueBytes; b++) span[o++] = (byte)(value >> (8 * b));
        output.Advance(o);
    }

    private static int Varint(uint value, Span<byte> span)
    {
        int o = 0;
        while (value >= 0x80)
        {
            span[o++] = (byte)(value | 0x80);
            value >>= 7;
        }
        span[o++] = (byte)value;
        return o;
    }
}
