using Kaminari.Sazanami.Blocks;

namespace Kaminari.Sazanami.Windowing;

/// <summary>What is made of the list of each row's frame, as a block of rows is read: for frames of few rows, and for what is itself as large as the frames.</summary>
/// <param name="lists">The lists; this one's from now on.</param>
/// <param name="make">Makes a value of each list of a block.</param>
internal sealed class FrameKernelColumn(FrameLists lists, FrameKernelColumn.Kernel make) : WindowColumn
{
    public delegate ColumnBlock Kernel(in ColumnBlock lists, BlockScratch scratch);

    public override ColumnBlock Block(int start, int length, BlockScratch scratch) => make(lists.Block(start, length, scratch), scratch);

    public override void Dispose() => lists.Dispose();
}
