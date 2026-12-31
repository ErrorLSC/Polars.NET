using System.Runtime.InteropServices;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Blocks;

/// <summary>A text (or bytes) of each row, written where it goes.</summary>
internal interface ITextValue
{
    bool IsNull(int row);

    /// <summary>No fewer bytes than it has.</summary>
    int MostBytes(int row);

    /// <summary>Writes it; how many bytes it has.</summary>
    int Write(int row, Span<byte> to);
}

// Texts of .NET's as a block.
internal static unsafe partial class TextBlocks
{
    /// <summary>
    /// The texts of <paramref name="rows"/>, the long ones in <paramref name="room"/>; null on the other rows, and where one is null, which is taken from
    /// <paramref name="rows"/> (memory of the scratch, which the block takes).
    /// </summary>
    public static ColumnBlock OfTexts<TText>(TText texts, Span<ulong> rows, int length, BlockScratch scratch, TextRoom room) where TText : struct, ITextValue
    {
        long most = 0;
        for (int row = Masks.NextSet(rows, 0, length); row < length; row = Masks.NextSet(rows, row + 1, length))
        {
            if (texts.IsNull(row)) rows[row >> 6] &= ~(1UL << (row & 63));
            else most += texts.MostBytes(row);
        }
        ColumnBlock result = Written(length, most, scratch, room, out int used);
        byte* bytes = result.Buffers[0].Pointer;
        int end = (int)result.Buffers[0].Length + BytesTests.MaxInline;
        for (int row = 0; row < length; row++)
        {
            int* view = (int*)((UInt128*)result.Values + row);
            *(UInt128*)view = 0; // (also of a null row: an empty one)
            if ((rows[row >> 6] >> (row & 63) & 1) == 0) continue;
            int written = texts.Write(row, new(bytes + used, end - used));
            if (written > BytesTests.MaxInline) SetLong(view, bytes, ref used, written);
            else
            {
                view[0] = written;
                new ReadOnlySpan<byte>(bytes + used, written).CopyTo(new(view + 1, BytesTests.MaxInline));
            }
        }
        result.Buffers[0] = room.End(used);
        if (!Masks.IsFull(rows, length))
        {
            fixed (ulong* valid = &MemoryMarshal.GetReference(rows)) result.Valid = valid; // scratch: native memory, whose address holds
        }
        return result;
    }
}
