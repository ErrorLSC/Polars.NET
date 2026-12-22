using System.Runtime.CompilerServices;
using System.Runtime.Intrinsics;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Blocks;

/// <summary>Kernels over blocks of strings, held as views.</summary>
internal static unsafe class TextBlocks
{
    /// <summary>
    /// Of each string the <paramref name="count"/> characters (code points) after the first <paramref name="start"/>, or
    /// those there are: views of the same buffers, no byte is copied beside them.
    /// </summary>
    public static ColumnBlock Substring(in ColumnBlock texts, long start, long count, BlockScratch scratch)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(start);
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch);
        ColumnBlock result = flat;
        UInt128* target = scratch.RentPointer<UInt128>(flat.Length);
        result.Values = target;
        for (int row = 0; row < flat.Length; row++)
        {
            if (flat.Valid != null && (flat.Valid[row >> 6] >> (row & 63) & 1) == 0)
            {
                target[row] = default;
                continue;
            }
            ReadOnlySpan<byte> text = flat.Bytes(row);
            int from = Skip(text, start), length = Skip(text[from..], count);
            int* view = (int*)(target + row), whole = (int*)((UInt128*)flat.Values + row);
            view[0] = length;
            if (length > BytesTests.MaxInline)
            {
                view[1] = Unsafe.ReadUnaligned<int>(in text[from]);
                view[2] = whole[2];
                view[3] = whole[3] + from;
                continue;
            }
            (view[1], view[2], view[3]) = (0, 0, 0);
            text.Slice(from, length).CopyTo(new(view + 1, BytesTests.MaxInline));
        }
        return result;
    }

    /// <summary>The bytes of the first <paramref name="count"/> characters of <paramref name="text"/> (UTF-8), or of all there are.</summary>
    private static int Skip(ReadOnlySpan<byte> text, long count)
    {
        if (count >= text.Length) return text.Length; // a character is a byte or more
        int at = 0, left = (int)count;
        // Characters of one byte, 16 at a time.
        while (left >= Vector128<byte>.Count && text.Length - at >= Vector128<byte>.Count && Vector128.Create(text[at..]).ExtractMostSignificantBits() == 0)
        {
            at += Vector128<byte>.Count;
            left -= Vector128<byte>.Count;
        }
        for (; left > 0 && at < text.Length; left--)
        {
            for (at++; at < text.Length && (text[at] & 0xC0) == 0x80; at++) ;
        }
        return at;
    }
}
