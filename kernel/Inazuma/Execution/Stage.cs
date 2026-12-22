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
}

/// <summary>The rows of a stage as they come in, a block per input of its <see cref="StageSink"/>.</summary>
internal interface IGathering : IBlockSink, IDisposable
{
    /// <summary>What became of them. The gathering is over then: its memory is the result's, unless this throws.</summary>
    IRowBlocks Finish();
}
