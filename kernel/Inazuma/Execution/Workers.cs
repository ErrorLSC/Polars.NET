using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Inazuma.Execution;

/// <summary>What one thread needs to run a <see cref="Stage"/>: a <see cref="Worker"/> per pipeline its rows go through, and what takes them in the end.</summary>
/// <param name="stage">The stage.</param>
/// <param name="gathered">What the stages before gathered, by number: the tables it probes are there.</param>
/// <param name="options">How to work.</param>
/// <param name="sink">Takes the rows kept; not its own.</param>
/// <param name="stop">Set when no one wants the rows any more.</param>
/// <param name="common">What the threads' steps have in common, not its own; null: there is one thread.</param>
internal sealed class Workers(Stage stage, SharedRows?[] gathered, EngineOptions options, IBlockSink sink, StopFlag stop, CommonStates? common = null) : IDisposable
{
    private readonly Worker?[] _workers = new Worker?[stage.Pipelines.Length];
    private readonly bool[] _selects = [.. stage.Pipelines.Select((_, p) => stage.Route(p).Any(at => stage.Pipelines[at].Selects))];
    private readonly int[][] _routes = [.. stage.Pipelines.Select((_, p) => (int[])[.. stage.Route(p)])]; // the pipelines the rows entering at each go through
    private readonly bool[] _mayEnd = [.. stage.Pipelines.Select((_, p) => options.MayEnd || stage.Route(p).Any(at => stage.Pipelines[at].Counts) || stage.Pipelines[p].Window is not null)]; // whether rows may be left before their end
    private bool _selected; // of the rows at hand some may be left out
    private SharedRows? _of; // the rows last read (what reads a batch reads another one after it: the rows tell them apart), only ever compared
    private IRowBlocks? _from; // their blocks, read up to _read: _kept of them were kept
    private int _read;
    private long _kept;

    private readonly bool _late = sink is KeptMorsel; // a morsel kept whole is handed on unread but for what the steps read

    public Worker this[int pipeline] => _workers[pipeline] ??= new(stage.Pipelines[pipeline], this, options, _late);

    /// <summary>What the threads' steps have in common; null: there is one thread.</summary>
    public CommonStates? Common => common;

    /// <summary>Takes the rows kept; not its own.</summary>
    public IBlockSink Sink { get; set; } = sink;

    /// <summary>The sink where it remembers the blocks kept whole (<see cref="Stage.PassesKept"/>); else null.</summary>
    public KeptMorsel? Kept => Sink as KeptMorsel;

    /// <summary>The sink where it gathers a part of the stage's rows, to be merged with the others'; else null.</summary>
    public IPartialGathering? Apart => Sink as IPartialGathering;

    /// <summary>What makes the rows pieces of their own, to be handed on in order: the sink, or what that hands them to; else null.</summary>
    public PieceGatherer? Pieces => (Kept?.Sink ?? Sink) as PieceGatherer;

    /// <summary>Where the rows of a grouping are set aside as they are: by way, the groups of keys that very many rows have (<see cref="PartitionedRows.Hot"/>); its own.</summary>
    public AggregateTable?[]? Hot { get; set; }

    /// <summary>The number of the morsel at hand.</summary>
    public long Morsel { get; set; }

    /// <summary>How many blocks like the one at hand the thread is sure to run, itself among them: those left of its morsel (of the whole batch, where there is no other thread), but where a limit may end that sooner (1).</summary>
    public double Ahead { get; private set; } = 1;

    /// <summary>Called when <see cref="Sink"/> took rows: of one block a join may make any number.</summary>
    public Action? Appended { get; set; }

    /// <summary>The build side of a join.</summary>
    public JoinRows Built(int number) => (JoinRows)gathered[number]!.Blocks;

    /// <summary>Whether rows on their way to pipeline <paramref name="next"/> are needed no more: a join may give many for one.</summary>
    /// <exception cref="Kaminari.Sazanami.Buffers.MemoryLimitException">What they made so far holds more than it may (<see cref="EngineOptions.MostHeld"/>).</exception>
    public bool IsOver(int next)
    {
        if (options.MostHeld > 0) CheckHeld();
        return stop.IsSet || IsFinished(next);
    }

    private void CheckHeld()
    {
        long held = NativeMemoryLedger.Bytes;
        if (held > options.MostHeld) throw new MemoryLimitException(held, options.MostHeld);
    }

    /// <summary>Whether a pipeline that the rows entering at <paramref name="entry"/> go through needs no more of them.</summary>
    public bool IsFinished(int entry)
    {
        foreach (int p in _routes[entry])
        {
            if (_workers[p] is { Finished: true }) return true;
        }
        return false;
    }

    /// <summary>As if no row had come to a limit yet.</summary>
    public void CountAnew()
    {
        foreach (Worker? worker in _workers) worker?.CountAnew();
    }

    /// <summary>Runs <paramref name="length"/> rows of a morsel, those from its row <paramref name="done"/> on, a block of them.</summary>
    public void Run(in Morsel morsel, int done, int length)
    {
        int start = morsel.Start + done;
        _selected = _selects[morsel.Pipeline];
        Ahead = _mayEnd[morsel.Pipeline] || length == 0 ? 1 : (double)(common is null ? morsel.Rows.Blocks.Rows - start : morsel.Length - done) / length;
        if (morsel.Rows != _of || start < _read) _kept = 0;
        (_of, _from, _read) = (morsel.Rows, morsel.Rows.Blocks, start + length);
        if (options.MostHeld == 0)
        {
            this[morsel.Pipeline].Run(_from, start, length, morsel.Number + done);
            return;
        }
        CheckHeld();
        long before = NativeMemoryLedger.ThreadLimit;
        NativeMemoryLedger.ThreadLimit = options.MostHeld;
        try
        {
            this[morsel.Pipeline].Run(_from, start, length, morsel.Number + done);
        }
        finally
        {
            NativeMemoryLedger.ThreadLimit = before;
        }
    }

    /// <summary>
    /// Whether strings may keep the batch they lie in alive, <paramref name="kept"/> more of its rows having come to the end.
    /// Who shares holds all of it, so enough of its rows must be kept, by the same measure as the file readers': the first
    /// ones are copied until that many have come. Of a batch longer than a morsel a thread sees only that much, and needs no more.
    /// </summary>
    public bool Shares(int kept)
    {
        if (!_selected) return true;
        _kept += kept;
        return _kept >= Math.Min(_from!.Rows, options.MorselRows) * ArrowFilter.ShareViewDataFrom;
    }

    public void Dispose()
    {
        foreach (Worker? worker in _workers) worker?.Dispose();
        foreach (AggregateTable? hot in Hot ?? []) hot?.Dispose();
        Hot = null;
    }
}

/// <summary>What the threads of one run keep together, by step.</summary>
internal sealed class CommonStates : IDisposable
{
    private readonly Lock _starting = new();
    private readonly Dictionary<Step, IDisposable> _states = [];

    /// <summary>The one of <paramref name="step"/>, started by the first thread that asks.</summary>
    public T Of<T>(Step step, Func<T> start) where T : class, IDisposable
    {
        lock (_starting)
        {
            if (_states.TryGetValue(step, out IDisposable? known)) return (T)known;
            T state = start();
            _states.Add(step, state);
            return state;
        }
    }

    /// <summary>Once no thread is at work.</summary>
    public void Dispose()
    {
        foreach (IDisposable state in _states.Values) state.Dispose();
        _states.Clear();
    }
}
