using Apache.Arrow;
using Kaminari.Sazanami.Blocks;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// A part of a compiled plan that runs from its inputs to its end before the next one starts: its pipelines, and what
/// gathers its rows for later stages to read (null: they are the result). Rows enter at the pipelines that have an input
/// (<see cref="Pipeline.Enters"/>), the first one's before the next one's, and go from each to its <see cref="Pipeline.Next"/>,
/// which comes behind it, down to the last.
/// </summary>
internal sealed record Stage(Pipeline[] Pipelines, StageSink? Sink)
{
    /// <summary>The stages whose rows it reads, or whose tables it probes: each as often as it does.</summary>
    public IEnumerable<int> Reads => Pipelines.Where(static p => p.Reads >= 0).Select(static p => p.Reads).Concat(Pipelines.SelectMany(static p => p.Tables));

    /// <summary>The pipelines the rows of <paramref name="entry"/> go through, itself the first.</summary>
    public IEnumerable<int> Route(int entry)
    {
        for (int p = entry; p >= 0; p = Pipelines[p].Next) yield return p;
    }
}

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
    /// <summary>What became of them, worked out by up to <paramref name="threads"/> threads. The gathering is over then: its memory is the result's, unless this throws.</summary>
    IRowBlocks Finish(int threads);
}

/// <summary>A gathering of some of a stage's rows, whichever they are, which takes in what another one gathered.</summary>
internal interface IPartialGathering : IGathering
{
    /// <summary>How many rows it holds the state of, about: those it would give, or more.</summary>
    int Rows { get; }

    /// <summary>The rows that come next, up to the next call, are those of morsel <paramref name="number"/>: what the order of all rows is told by.</summary>
    void Begin(long number) { }

    /// <summary>Takes over what <paramref name="other"/>, of the same sink, gathered: that one starts again.</summary>
    void Merge(IPartialGathering other);
}

/// <summary>What takes rows in order, also as batches that others put together.</summary>
internal interface IOrderedSink : ISelectingBlockSink
{
    /// <summary>The columns of those batches.</summary>
    Schema Schema { get; }

    /// <summary>The most rows it takes in all.</summary>
    long MostRows => long.MaxValue;

    /// <summary>Appends the rows of <paramref name="piece"/>, which is the sink's from now on.</summary>
    void Append(RecordBatch piece);
}
