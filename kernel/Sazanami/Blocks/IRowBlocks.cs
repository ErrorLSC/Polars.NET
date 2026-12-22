namespace Kaminari.Sazanami.Blocks;

/// <summary>Rows in memory, read as blocks of their columns; reading (into a scratch of one's own) is safe from several threads.</summary>
internal interface IRowBlocks : IDisposable
{
    /// <summary>The rows.</summary>
    int Rows { get; }

    /// <summary><paramref name="length"/> rows of column <paramref name="column"/> from <paramref name="start"/> on, valid until the scratch is reset.</summary>
    ColumnBlock Block(int column, int start, int length, BlockScratch scratch);
}

/// <summary>What takes rows as blocks, a run after another; the memory of the blocks is not its own.</summary>
internal interface IBlockSink
{
    void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch);
}
