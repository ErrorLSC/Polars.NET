using Apache.Arrow;
using Kaminari.Sazanami.Blocks;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// A part of a compiled plan that runs from its input to its end before the next one starts: the pipeline, and what
/// gathers its rows for the next stage to read (null: they are the result).
/// </summary>
internal sealed record Stage(Pipeline Pipeline, StageSink? Sink);

/// <summary>Where a stage ends that must see all its rows: what it computes of them is the next stage's input. Immutable; <see cref="Start"/> begins a run.</summary>
internal abstract class StageSink
{
    /// <summary>The registers it takes of each row, each once.</summary>
    public abstract int[] Inputs { get; }

    /// <summary>The same with nothing but those of its columns that are read (their numbers stay).</summary>
    public abstract StageSink Pruned(IReadOnlySet<int> read);

    public abstract IGathering Start();

    /// <summary>Whether what it starts are <see cref="IPartialGathering"/>s; else they are <see cref="IOrderedSink"/>s.</summary>
    public abstract bool Merges { get; }

    /// <summary>Whether the rows must come to one gathering, block by block, in order.</summary>
    public virtual bool OneThread => false;
}

/// <summary>The rows of a stage as they come in, a block per input of its <see cref="StageSink"/>.</summary>
internal interface IGathering : IBlockSink, IDisposable
{
    /// <summary>What became of them. The gathering is over then: its memory is the result's, unless this throws.</summary>
    IRowBlocks Finish();
}

/// <summary>A gathering of some of a stage's rows, whichever they are, which takes in what another one gathered.</summary>
internal interface IPartialGathering : IGathering
{
    /// <summary>The rows it would give.</summary>
    int Rows { get; }

    /// <summary>Takes over what <paramref name="other"/>, of the same sink, gathered: that one starts again.</summary>
    void Merge(IPartialGathering other);
}

/// <summary>What takes rows in order, also as batches that others put together.</summary>
internal interface IOrderedSink : ISelectingBlockSink
{
    /// <summary>The columns of those batches.</summary>
    Schema Schema { get; }

    /// <summary>Appends the rows of <paramref name="piece"/>, which is the sink's from now on.</summary>
    void Append(RecordBatch piece);
}
