using Kaminari.Sazanami.Blocks;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// What a stage gathered where it is not all in memory: rows read from the first to the last, some of them at a time, by whoever runs a stage that reads them, and by any number of those one after
/// another or at once. (Reading a block of them wherever it lies is what is asked of rows in memory alone.)
/// </summary>
internal abstract class SpilledRows : IRowBlocks
{
    /// <summary>How many there are at most.</summary>
    public abstract long Count { get; }

    /// <summary>The same as a number of rows in memory: no more than such a number says.</summary>
    public int Rows => (int)Math.Min(int.MaxValue, Count);

    /// <summary>One read of them all, with <paramref name="options"/> for its threads. They are to be there until it is over.</summary>
    public abstract IStageEntry Start(EngineOptions options);

    public ColumnBlock Block(int column, int start, int length, BlockScratch scratch) => throw new InvalidOperationException("Rows in a file are read from the first to the last, not block by block.");

    public abstract void Dispose();
}
