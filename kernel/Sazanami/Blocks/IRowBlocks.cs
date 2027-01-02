namespace Kaminari.Sazanami.Blocks;

/// <summary>Rows in memory, read as blocks of their columns; reading (into a scratch of one's own) is safe from several threads.</summary>
internal interface IRowBlocks : IDisposable
{
    /// <summary>The rows.</summary>
    int Rows { get; }

    /// <summary>The bytes that are given back once the rows are disposed, at least: of their numbers, as long strings may be held by others too. 0 where no one counted them.</summary>
    long LeastBytes => 0;

    /// <summary>The first row behind <paramref name="start"/> that no block has together with it, where rows lie in several pieces; else any number behind them all.</summary>
    int EndOfPiece(int start) => int.MaxValue;

    /// <summary>The items the lists (the entries the maps) of <paramref name="length"/> rows of column <paramref name="column"/> from <paramref name="start"/> on hold, those of lists among them too where the rows lie in a batch, of one piece (<see cref="EndOfPiece"/>): told by where they begin and end, or, of rows named one by one, about as many as so many rows of the batch have. 0 for other columns, and where it is not known so.</summary>
    long Items(int column, int start, int length) => 0;

    /// <summary><paramref name="length"/> rows of column <paramref name="column"/> from <paramref name="start"/> on, all of one piece (<see cref="EndOfPiece"/>), valid until the scratch is reset.</summary>
    ColumnBlock Block(int column, int start, int length, BlockScratch scratch);

    /// <summary>The same of several columns at once, into <paramref name="blocks"/>: less work where the values of a row lie together.</summary>
    void Blocks(ReadOnlySpan<int> columns, int start, int length, BlockScratch scratch, Span<ColumnBlock> blocks)
    {
        for (int c = 0; c < columns.Length; c++) blocks[c] = Block(columns[c], start, length, scratch);
    }
}

/// <summary>What takes rows as blocks, a run after another; the memory of the blocks is not its own.</summary>
internal interface IBlockSink
{
    /// <param name="columns">The blocks, side by side.</param>
    /// <param name="length">Their rows.</param>
    /// <param name="scratch">Memory for the sink's own work, taken back with the blocks.</param>
    /// <param name="share">Whether what is made of them may hold the batches they come from, whole, rather than copy long strings: not for a few rows of many.</param>
    void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true);
}

/// <summary>A sink that copies the rows it is given, and so can leave some out as it does.</summary>
internal interface ISelectingBlockSink : IBlockSink
{
    /// <summary>
    /// As <see cref="IBlockSink.Append"/>, but of the <paramref name="length"/> rows only the <paramref name="kept"/> (at
    /// least one) that <paramref name="keep"/> has the bits of: less work than compacting the blocks first.
    /// </summary>
    void Append(ReadOnlySpan<ColumnBlock> columns, int length, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share = true);
}
