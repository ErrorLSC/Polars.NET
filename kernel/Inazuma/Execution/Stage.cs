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
    /// <summary>
    /// Whether its rows are a source's (or an entry's that gives batches: <see cref="BatchEntry"/>) as they come, in columns of the source alone: nothing is computed, left out or numbered by the
    /// engine, and they are the result. (Rows the source leaves out itself are none of the engine's.) A batch of the source may then
    /// be handed on by pieces that share its memory (<see cref="SharedRows.Passed"/> says of each whether it can).
    /// </summary>
    public bool Passes => GivesSourceColumns && Pipelines[0].Steps.Length == 0;

    /// <summary>
    /// Whether its rows are rows of a source in columns of the source alone, some left out by its steps (filters and what those
    /// compute, which only ever leave rows out): a run of rows one thread takes (a morsel) of which none is left out may then be
    /// handed on as a piece that shares the source's memory, as every one is where there are no steps (<see cref="Passes"/>).
    /// </summary>
    public bool PassesKept => GivesSourceColumns && Pipelines[0].Steps.Length > 0;

    // Whether the result is columns of one source alone, whatever steps its rows go through on the way.
    private bool GivesSourceColumns => Sink is null
        && Pipelines is [{ GivesBatches: true, Reads: < 0, Enters: true, Next: < 0, Probe: null, Part: BuildRows.All, Counts: false } only]
        && only.Output.All(register => only.Columns.Any(c => c.Register == register && c.Ordinal != SourceColumn.RowNumber));

    /// <summary>The stages whose rows it reads, or whose tables it probes: each as often as it does.</summary>
    public IEnumerable<int> Reads => Pipelines.Where(static p => p.Reads >= 0).Select(static p => p.Reads).Concat(Pipelines.SelectMany(static p => p.Tables));

    /// <summary>The stages whose tables it needs, not their rows alone: each as often as it does.</summary>
    public IEnumerable<int> Probes => Pipelines.SelectMany(static p => p.Tables).Concat(Pipelines.Where(static p => p.Part != BuildRows.All).Select(static p => p.Reads));

    /// <summary>The pipelines the rows of <paramref name="entry"/> go through, itself the first.</summary>
    public IEnumerable<int> Route(int entry)
    {
        for (int p = entry; p >= 0; p = Pipelines[p].Next) yield return p;
    }
}

/// <summary>Where a stage ends that must see all its rows: what it computes of them is the next stage's input. Immutable; <see cref="Start()"/> begins a run.</summary>
internal abstract class StageSink : IDisposable
{
    /// <summary>The registers it takes of each row, each once.</summary>
    public abstract int[] Inputs { get; }

    /// <summary>The same with nothing but those of its columns that are read (their numbers stay).</summary>
    public abstract StageSink Pruned(IReadOnlySet<int> read);

    public abstract IGathering Start();

    /// <summary>The same for a run with <paramref name="options"/>, whose memory (<see cref="EngineOptions.Memory"/>) says when rows are to be written to a file, by a sink that can.</summary>
    public virtual IGathering Start(EngineOptions options) => Start();

    /// <summary>The same for one run, with what its gatherings share; the run disposes it.</summary>
    public virtual StageSink ForRun() => this;

    /// <summary>Lets go of what <see cref="ForRun"/> made, once no gathering is left.</summary>
    public virtual void Dispose() { }

    /// <summary>Whether what it starts are <see cref="IPartialGathering"/>s; else they are <see cref="IOrderedSink"/>s.</summary>
    public abstract bool Merges { get; }
}

/// <summary>The rows of a stage as they come in, a block per input of its <see cref="StageSink"/>.</summary>
internal interface IGathering : IBlockSink, IDisposable
{
    /// <summary>What became of them, worked out by up to <paramref name="threads"/> threads. The gathering is over then: its memory is the result's, unless this throws. Null once <paramref name="stop"/> is set: no one wants the rows, and it is only to be disposed.</summary>
    IRowBlocks? Finish(int threads, StopFlag stop);
}

/// <summary>A gathering of some of a stage's rows, whichever they are, which takes in what another one gathered.</summary>
internal interface IPartialGathering : IGathering
{
    /// <summary>How many rows it holds the state of, about: those it would give, or more.</summary>
    int Rows { get; }

    /// <summary>The same as a measure of its memory: more where long strings take more than rows of a common size (<see cref="BytesOfARow"/>).</summary>
    long Held => Rows;

    /// <summary>The bytes of long strings that count as one row held.</summary>
    const int BytesOfARow = 128;

    /// <summary>The rows that come next, up to the next call, are those of morsel <paramref name="number"/>: what the order of all rows is told by. With <paramref name="after"/>: the rest of them, behind those that one took.</summary>
    void Begin(long number, IPartialGathering? after = null) { }

    /// <summary>Whether many rows are better held in several gatherings, each partitioned once it is large, that are combined at the end.</summary>
    bool Partitions => false;

    /// <summary>Puts what it holds in order of partitions, to be combined with others: it takes no more rows.</summary>
    void Partition() => throw new NotSupportedException();

    /// <summary>Whether it holds much less than the rows it took: one thread then does best to go on with it.</summary>
    bool Shrinks => false;

    /// <summary>An empty gathering for the rows after those of this one, which is full.</summary>
    IPartialGathering Next() => throw new NotSupportedException();

    /// <summary>
    /// What <paramref name="parts"/>, partitioned all, hold together, a partition at a time by several threads; they are disposed then.
    /// Null once <paramref name="stop"/> is set: no one wants them, and they are only to be disposed. After a failure they hold what was not merged yet.
    /// </summary>
    IGathering? Combine(IReadOnlyList<IPartialGathering> parts, int threads, StopFlag stop) => throw new NotSupportedException();

    /// <summary>What share of <paramref name="parts"/>, partitioned all, is left once those of the same groups are one, by a few of the partitions: above 1 where they are held as less than they become.</summary>
    double ShareLeft(IReadOnlyList<IPartialGathering> parts, StopFlag stop) => 0;

    /// <summary>As <see cref="Combine"/>, but to be combined with others again: partitioned gatherings that have no row in common.</summary>
    /// <exception cref="Kaminari.Sazanami.Buffers.MemoryLimitException">There is no room for that: <paramref name="parts"/> are as they were, and still the caller's.</exception>
    IReadOnlyList<IPartialGathering>? Condense(IReadOnlyList<IPartialGathering> parts, int threads, StopFlag stop) => throw new NotSupportedException();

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

    /// <summary>Appends the rows of <paramref name="piece"/>, which is the sink's from now on, also when this fails.</summary>
    void Append(RecordBatch piece);

    /// <summary>The same of a piece that is the source's own memory, which cost nothing to make: worth handing on whole from fewer rows on.</summary>
    void AppendPassed(RecordBatch piece) => Append(piece);
}
