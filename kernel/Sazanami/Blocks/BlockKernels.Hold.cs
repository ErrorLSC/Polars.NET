using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Blocks;

internal static unsafe partial class BlockKernels
{
    /// <summary>
    /// The <paramref name="count"/> rows from <paramref name="start"/> on of a block that is flat (<see cref="Flatten"/>), all of it in the memory of <paramref name="scratch"/>, their long strings too:
    /// for values that outlive what they were computed in.
    /// </summary>
    public static ColumnBlock Hold(in ColumnBlock block, int start, int count, BlockScratch scratch)
    {
        int* rows = scratch.RentPointer<int>(count);
        for (int i = 0; i < count; i++) rows[i] = start + i;
        ColumnBlock held = Take(block, rows, count, nullRows: false, scratch);
        HoldBytes(ref held, scratch);
        return held;
    }

    // The strings that lie outside of views the block owns (or its items, or its fields).
    private static void HoldBytes(ref ColumnBlock block, BlockScratch scratch)
    {
        if (block.Length == 0) return;
        switch (block.Storage)
        {
            case StorageType.List:
                *block.Entries = block.Items;
                HoldBytes(ref *block.Entries, scratch);
                break;
            case StorageType.Struct:
                for (int f = 0; f < block.Width; f++) HoldBytes(ref block.Entries[f], scratch);
                break;
            case StorageType.Views:
            {
                long bytes = LongBytes(block);
                if (bytes > int.MaxValue) throw new NotSupportedException($"Strings of {bytes} bytes in one block of {block.Length} rows: more than a column of strings holds.");
                byte* own = bytes == 0 ? null : scratch.RentPointer<byte>((int)bytes);
                int at = 0;
                for (int row = 0; row < block.Length; row++)
                {
                    int* view = (int*)block.Values + 4L * row;
                    if (*view <= BytesTests.MaxInline) continue;
                    if (!NestedBlocks.IsValid(block, row))
                    {
                        new Span<int>(view, 4).Clear(); // (what lies under a null may lead anywhere)
                        continue;
                    }
                    ReadOnlySpan<byte> text = block.Bytes(row);
                    text.CopyTo(new(own + at, text.Length));
                    (view[2], view[3]) = (0, at);
                    at += text.Length;
                }
                block.Buffers = scratch.RentPointer<BytesBuffer>(1);
                *block.Buffers = new(own, bytes);
                block.BufferCount = 1;
                break;
            }
        }
    }
}
