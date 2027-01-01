using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;

namespace Kaminari.Inazuma.Execution;

/// <summary>Rows that several threads read at once: whoever is the last to let go of them frees them.</summary>
internal sealed class SharedRows(IRowBlocks blocks, int count, IDisposable? owner = null)
{
    /// <summary>
    /// The arrays of the result's columns, where the rows are a source's batch whose pieces may be the result as they are
    /// (<see cref="Stage.Passes"/>, <see cref="Stage.PassesKept"/>): of the result's types but for the layout of strings
    /// (<see cref="PassedAsViews"/>), and with memory a shared slice keeps alive. Null: the rows are copied.
    /// </summary>
    public IArrowArray[]? Passed { get; init; }

    /// <summary>
    /// Which of <see cref="Passed"/> are strings or binaries with 32-bit offsets where the result has views: a piece gets views of
    /// its own over the same bytes, made by whoever makes the piece. Null: none is.
    /// </summary>
    public bool[]? PassedAsViews { get; init; }

    /// <summary>The <paramref name="length"/> rows from <paramref name="start"/> of <see cref="Passed"/> as a batch of the result (<paramref name="schema"/>) over the source's memory.</summary>
    public RecordBatch Piece(Schema schema, int start, int length)
    {
        IArrowArray[] passed = Passed!;
        if (PassedAsViews is not { } views) return ArrowBatches.SliceShared(schema, passed, start, length);
        var columns = new IArrowArray[passed.Length];
        try
        {
            for (int c = 0; c < columns.Length; c++)
            {
                columns[c] = views[c] ? ArrowBatches.ViewsShared(passed[c], schema.FieldsList[c].DataType, start, length) : ArrowBatches.SliceShared(passed[c], start, length);
            }
            return new(schema, columns, length);
        }
        catch
        {
            foreach (IArrowArray? column in columns) column?.Dispose();
            throw;
        }
    }

    /// <summary>Where <see cref="Blocks"/> go back to once no one holds the rows, to read another batch; null: they are disposed.</summary>
    public BatchReaders? Readers { get; init; }

    private int _holders = 1; // whoever made it

    public IRowBlocks Blocks => blocks;

    public int Count => count;

    public void Hold() => Interlocked.Increment(ref _holders);

    /// <summary>Holds them if someone still does: for whoever may come after the last one let go.</summary>
    public bool TryHold()
    {
        for (int holders = Volatile.Read(ref _holders); holders > 0;)
        {
            int seen = Interlocked.CompareExchange(ref _holders, holders + 1, holders);
            if (seen == holders) return true;
            holders = seen;
        }
        return false;
    }

    public void Release()
    {
        if (Interlocked.Decrement(ref _holders) > 0) return;
        if (Readers is { } readers) readers.Return((ArrowBlocks)blocks);
        else blocks.Dispose();
        owner?.Dispose();
    }
}

/// <summary>
/// The readers of a source's batches (<see cref="ArrowBlocks"/>), each used for one batch after another: a new one for every batch,
/// with memory of its own, costs a batch of few rows more than its rows do. Whoever is done with a batch gives its reader back, on
/// any thread, also after the input was closed (it is disposed then).
/// </summary>
internal sealed class BatchReaders : IDisposable
{
    private const int Most = 1024; // kept: about as many batches as the threads hold at once where a batch has a thousand rows

    private readonly Lock _lock = new();
    private readonly Stack<ArrowBlocks> _free = [];
    private bool _closed;

    public ArrowBlocks Rent()
    {
        lock (_lock)
        {
            if (_free.TryPop(out ArrowBlocks? free)) return free;
        }
        return new();
    }

    /// <summary>Takes <paramref name="blocks"/> back: the batch it read is let go of here.</summary>
    public void Return(ArrowBlocks blocks)
    {
        blocks.Close();
        lock (_lock)
        {
            if (!_closed && _free.Count < Most)
            {
                _free.Push(blocks);
                return;
            }
        }
        blocks.Dispose();
    }

    public void Dispose()
    {
        ArrowBlocks[] free;
        lock (_lock)
        {
            _closed = true;
            free = [.. _free];
            _free.Clear();
        }
        foreach (ArrowBlocks blocks in free) blocks.Dispose();
    }
}

/// <summary>
/// Where the rows a pipeline reads are made of other stages' rows as they are asked for, those stages run for it alone (the inputs of
/// a join merged, of a grouping done as the rows come; the rows up to a limit, or read from the end with their ties turned back). Immutable.
/// </summary>
internal abstract record StageEntry;

/// <summary>An entry whose rows are made as the blocks of them are read.</summary>
internal abstract record RowsEntry : StageEntry
{
    /// <summary>One run of it, with <paramref name="options"/> for the stages it runs.</summary>
    public abstract IStageEntry Start(EngineOptions options);
}

/// <summary>An entry that gives batches of the columns the reading pipeline has (<see cref="Pipeline.Given"/>), in its order: they are read, and pieces of them handed on, as a source's are.</summary>
internal abstract record BatchEntry : StageEntry
{
    /// <summary>One run of it, with <paramref name="options"/> for the stages it runs.</summary>
    public abstract IBatchStream Open(EngineOptions options);
}

/// <summary>One run of a <see cref="RowsEntry"/>. One thread's at a time.</summary>
internal interface IStageEntry : IDisposable
{
    /// <summary>The next rows, to read by blocks, held for the caller (<see cref="SharedRows.Release"/>); null at the end, and ever after.</summary>
    ValueTask<SharedRows?> NextAsync(bool async, CancellationToken cancellationToken);
}

/// <summary>A run of rows one thread works through, entering at a pipeline. It is held for that thread, which releases <see cref="Rows"/>.</summary>
/// <param name="Rows">The rows it is of.</param>
/// <param name="Start">Its first row.</param>
/// <param name="Length">Its rows.</param>
/// <param name="Pipeline">The pipeline they enter at.</param>
/// <param name="Number">The number of its first row among all that enter there.</param>
/// <param name="Weight">Its rows, or as many as its items are worth, where the steps look into lists of more (<see cref="EngineOptions.MorselItems"/>).</param>
internal readonly record struct Morsel(SharedRows Rows, int Start, int Length, int Pipeline, long Number, int Weight);

/// <summary>
/// The rows a stage reads, cut into runs: for each pipeline where rows enter, in turn, the batches of its source, what a
/// stage before gathered, or the rows of an entry (<see cref="StageEntry"/>). A source is opened when its first rows are asked for. One thread's at a time.
/// </summary>
/// <param name="stage">The stage.</param>
/// <param name="gathered">What the stages before gathered, by number (null: no longer there, or not yet).</param>
/// <param name="options">How the query works: its threads, for the sources; the rows a source has at least to be handed the tests of joins (<see cref="EngineOptions.KeyTestRows"/>); and all of it for the stages an entry runs.</param>
/// <param name="passed">The result's columns where pieces of a source's batch may be handed on as they are (<see cref="Stage.Passes"/>, <see cref="Stage.PassesKept"/>); null: none is.</param>
/// <param name="passFrom">The rows a batch has at least for that to be looked at: a piece of fewer would be copied anyway, by the one thread that reads: the threads copy such a batch, with its neighbours.</param>
internal sealed class StageInput(Stage stage, SharedRows?[] gathered, EngineOptions options, Schema? passed = null, int passFrom = 0) : IDisposable
{
    private readonly BatchReaders _readers = new();
    private SourceColumn[] _given = []; // the columns asked of the source at hand
    private IStageEntry? _entry; // where the rows read are an entry's: a merged join's, a grouping's
    private int[] _lists = []; // the columns of the rows at hand whose lists the steps look into
    private int _at = -1; // the pipeline whose rows are read
    private IBatchStream? _source; // where they come as batches: a source's, or an entry's
    private SharedRows? _rows;
    private int _next;
    private long _number;
    private long _skip, _take; // of the rows that would enter at the pipeline at hand, those left out first and those that then may (Pipeline.Window)

    /// <summary>The rows, counted as joins make them, that are worth a thread of their own where there are few of them in all.</summary>
    private const int ShareRows = 8192;

    /// <summary>The pieces a thread is given of the rows of a stage before or of an entry, about, where a method of the user's is called on several values of each.</summary>
    private const int PiecesOfCalls = 8;

    /// <summary>The same where a state is led through several values of each row (<see cref="FoldStep"/>): the lists of a piece go side by side, and what a step costs hardly hangs on how many they are.</summary>
    private const int PiecesOfFolds = 2;

    /// <summary>Whether a step calls a method of the user's on several values of a row, or leads a state through them: a row may be worth a thread.</summary>
    public bool CallsOnSeveral { get; } = stage.Pipelines.Any(static p => p.Steps.Any(static s => s is UserCallStep { TakesSeveral: true } or FoldStep));

    private readonly bool _calls = stage.Pipelines.Any(static p => p.Steps.Any(static s => s is UserCallStep { TakesSeveral: true }));

    private int _fanOut = 1; // how many rows a join makes of one that enters, about

    /// <summary>Where the result's columns lie in a batch of the source, where pieces of it may be handed on; null: none is.</summary>
    public int[]? PassedAt { get; } = passed is null ? null : stage.Pipelines[0].GivenAt();

    /// <summary>The most rows the last call of <see cref="NextAsync"/> would give: fewer than it was asked for where joins make many of each.</summary>
    public int Most { get; private set; }

    /// <summary>Whether rows are left that must wait for all those given to be done with.</summary>
    public bool Waits { get; private set; }

    /// <summary>The next rows, at most <paramref name="most"/>; null when there are none left, or they wait (<see cref="Waits"/>).</summary>
    /// <param name="most">The most rows to give: fewer where joins make many of each.</param>
    /// <param name="spread">How many times <paramref name="most"/> rows a join may make of them.</param>
    /// <param name="workers">Those who need no more of some pipelines' rows, which are then left out; null: all are needed.</param>
    /// <param name="idle">Whether all rows given are done with.</param>
    /// <param name="async">Whether to await the source.</param>
    /// <param name="shares">Into how many runs the rows of a stage before are cut at least, where there are enough of them (0: as <paramref name="most"/> says).</param>
    /// <param name="cancellationToken">Ends the wait for it.</param>
    public async ValueTask<Morsel?> NextAsync(int most, int spread, Workers? workers, bool idle, bool async, int shares, CancellationToken cancellationToken)
    {
        Waits = false;
        while (true)
        {
            if (_at >= 0 && _take > 0 && workers?.IsFinished(_at) != true)
            {
                if (_rows is not null && Skipped(_rows.Count) < _rows.Count) break;
                CloseRows();
                if (_entry is not null && await _entry.NextAsync(async, cancellationToken).ConfigureAwait(false) is { } pairs)
                {
                    _rows = pairs;
                    continue;
                }
                if (_source is not null && await _source.ReadAsync(async, cancellationToken).ConfigureAwait(false) is { } batch)
                {
                    _rows = Open(stage.Pipelines[_at], _given, batch, batch.Length < passFrom ? null : passed, PassedAt, _readers);
                    continue;
                }
            }
            Close();
            int next = Following(workers);
            if (next < 0) return null;
            if (stage.Pipelines[next].Part != BuildRows.All && !idle)
            {
                Waits = true;
                return null;
            }
            Enter(next);
        }
        most = Math.Max(1, most / Math.Max(1, _fanOut / spread));
        // Of what a stage before gathered it is known how many rows there are: few enough at a time that every thread has some, where they, or those joins
        // make of them, are worth it.
        if (shares > 1 && stage.Pipelines[_at].Reads >= 0)
        {
            long parts = Math.Clamp((long)_rows.Count * _fanOut / ShareRows, 1, shares);
            most = (int)Math.Min(most, Math.Max(1, (_rows.Count + parts - 1) / parts));
        }
        if (CallsOnSeveral && options.Workers > 1 && stage.Pipelines[_at].Source is null) most = Math.Min(most, Math.Max(1, _rows.Count / ((_calls ? PiecesOfCalls : PiecesOfFolds) * options.Workers)));
        Most = most;
        int length = (int)Math.Min(_take, Math.Min(most, Math.Min(_rows.Count, _rows.Blocks.EndOfPiece(_next)) - _next));
        long items = Items(_rows.Blocks, _lists, _next, length);
        if (items > options.MorselItems)
        {
            // The most rows whose lists hold no more, in whole words of a mask where they are so many; one row at least, whatever it holds.
            int fits = 1;
            for (int past = length; past - fits > 1;)
            {
                int middle = (fits + past) >>> 1;
                if (Items(_rows.Blocks, _lists, _next, middle) <= options.MorselItems) fits = middle;
                else past = middle;
            }
            length = fits >= 64 ? fits & ~63 : fits;
            items = Items(_rows.Blocks, _lists, _next, length);
        }
        Morsel morsel = new(_rows, _next, length, _at, _number, (int)Math.Clamp(items * options.MorselRows / options.MorselItems, length, Math.Max(length, options.MorselRows)));
        _next += morsel.Length;
        _number += morsel.Length;
        _take -= morsel.Length;
        _rows.Hold();
        return morsel;
    }

    // The next of `count` rows at hand, past those left out before any enters.
    private int Skipped(int count)
    {
        int skipped = (int)Math.Min(_skip, count - _next);
        _skip -= skipped;
        _number += skipped;
        return _next += skipped;
    }

    private static long Items(IRowBlocks rows, int[] lists, int start, int length)
    {
        long items = 0;
        foreach (int column in lists) items += rows.Items(column, start, length);
        return items;
    }

    /// <summary>The items in all the rows a stage before gathered for the pipeline <paramref name="entry"/>, of the lists its steps look into.</summary>
    public long ItemsRead(int entry)
    {
        SharedRows rows = gathered[stage.Pipelines[entry].Reads]!;
        int[] lists = Lists(entry);
        long items = 0;
        for (int start = 0, end; lists.Length > 0 && start < rows.Count; start = end)
        {
            end = Math.Min(rows.Count, rows.Blocks.EndOfPiece(start));
            items += Items(rows.Blocks, lists, start, end - start);
        }
        return items;
    }

    // The columns of the rows that enter at a pipeline, by their places there, that are lists or maps whose items a step reads: one of its own, or
    // (of those it hands on) any of the pipelines after it.
    private int[] Lists(int entry)
    {
        Pipeline pipeline = stage.Pipelines[entry];
        HashSet<int> read = [.. pipeline.Steps.Where(static s => s.ReadsItems).SelectMany(static s => s.Reads)];
        if (pipeline.Many is { } many) read.UnionWith(many.Reads);
        if (stage.Route(entry).Skip(1).Select(p => stage.Pipelines[p]).Any(static p => p.Many is not null || p.Steps.Any(static s => s.TakesSelection && s.ReadsItems))) read.UnionWith(pipeline.Output);
        return [.. pipeline.Given.Select((column, given) => (Column: column, At: pipeline.Reads >= 0 ? column.Ordinal : given))
            .Where(c => read.Contains(c.Column.Register) && StorageTypes.Carried(c.Column.Type) == StorageType.List).Select(static c => c.At)];
    }

    // The next pipeline where rows enter that are needed; -1: there is none.
    private int Following(Workers? workers)
    {
        for (int next = _at + 1; next < stage.Pipelines.Length; next++)
        {
            if (stage.Pipelines[next].Enters && workers?.IsFinished(next) != true && !MeetsNone(next)) return next;
        }
        return -1;
    }

    private void Enter(int next)
    {
        _at = next;
        Pipeline pipeline = stage.Pipelines[_at];
        _number = 0;
        (_skip, _take) = pipeline.Window ?? (0, long.MaxValue);
        _lists = Lists(next);
        _fanOut = (int)Math.Min(int.MaxValue, FanOut(_at));
        if (pipeline.Reads >= 0)
        {
            if (gathered[pipeline.Reads]!.Blocks is SpilledRows spilled)
            {
                _entry = spilled.Start(options);
                return;
            }
            _rows = gathered[pipeline.Reads]!;
            _rows.Hold();
            if (pipeline.Part != BuildRows.All) Built(pipeline.Reads).Choose(pipeline.Part);
        }
        else
        {
            _given = [.. pipeline.Given];
            _entry = (pipeline.Entry as RowsEntry)?.Start(options);
            _source = (pipeline.Entry as BatchEntry)?.Open(options);
            if (pipeline.Source is null) return;
            var (asked, tests) = SourceAsk.Of(stage, pipeline, gathered, options);
            // The rows a window leaves out first are not read, where the source can pass over them and none of them is to be looked at.
            long skipped = _skip > 0 && asked is null && tests.Count == 0 && !(pipeline.InOrder && pipeline.Source.ChecksOrder) ? pipeline.Source.Skips(_skip, pipeline.FromEnd) : 0;
            _source = pipeline.Source.Open(new SourceRead([.. _given.Select(static c => c.Ordinal)], asked, options.Workers) 
            {
                Tests = tests,
                InOrder = pipeline.InOrder,
                SkipRows = skipped,
                MostRows = pipeline.MostRows - skipped,
                MayEnd = options.MayEnd || stage.Route(_at).Any(p => stage.Pipelines[p].Counts),
                FromEnd = pipeline.FromEnd,
                NarrowDecimals = _given.Any(static c => c.Type is Decimal64Type) ? [.. _given.Select(static c => c.Type is Decimal64Type)] : null,
                Dictionaries = ReadByFunctions(pipeline) is { Count: > 0 } kept && _given.Any(c => kept.Contains(c.Register)) ? [.. _given.Select(c => kept.Contains(c.Register))] : null,
                Fields = _given.Any(static c => c.Fields is not null) ? [.. _given.Select(static c => c.Fields)] : null,
            });
            (_skip, _number) = (_skip - skipped, skipped); // the rows passed over have their numbers
        }
    }

    // The columns whose steps all compute a dictionary's entries once, and one of them asks for it. (It may go on besides, to be put out, grouped or sorted by: what
    // takes it there looks its rows up at little cost. A step that would lay it out again, as one that joins strings, may cost more than the others save.)
    private static HashSet<int> ReadByFunctions(Pipeline pipeline)
    {
        HashSet<int> asked = [.. pipeline.Steps.Where(static s => s.AsksEntries).SelectMany(static s => s.Reads)];
        if (asked.Count > 0) asked.ExceptWith(pipeline.Steps.Where(static s => !s.TakesEntries && s is not FilterStep).SelectMany(static s => s.Reads));
        return asked;
    }

    /// <summary>How many rows the joins on the way make of one that enters at <paramref name="entry"/>, about.</summary>
    public double FanOut(int entry)
    {
        double fanOut = 1;
        foreach (JoinProbe? probe in stage.Route(entry).Select(p => stage.Pipelines[p].Probe))
        {
            if (probe is { Joins: true }) fanOut *= Math.Max(1, Built(probe.Table).RowsFound);
        }
        return fanOut;
    }

    private JoinRows Built(int number) => (JoinRows)gathered[number]!.Blocks;

    // Whether a join on the way has no rows on its build side, and needs some: then no row gets through. The one row of a subquery is
    // looked at all the same where it is checked (SEMANTICS.md, No short-circuit).
    private bool MeetsNone(int entry) => !stage.Pipelines[entry].ChecksOneRow && stage.Route(entry).SelectMany(p => stage.Pipelines[p].Needs).Any(s => Built(s).RowsToFind == 0);

    /// <exception cref="InvalidDataException">The batch's columns are not those the source declared.</exception>
    private static SharedRows Open(Pipeline pipeline, SourceColumn[] columns, RecordBatch batch, Schema? passed, int[]? passedAt, BatchReaders readers)
    {
        ArrowBlocks blocks = readers.Rent();
        try
        {
            if (batch.ColumnCount != columns.Length) throw new InvalidDataException($"The source '{pipeline.Source!.Name}' gave {batch.ColumnCount} columns where {columns.Length} were asked for.");
            var arrays = new IArrowArray[columns.Length];
            for (int c = 0; c < arrays.Length; c++)
            {
                arrays[c] = batch.Column(c);
                IArrowType type = ValueTypes.ValueType(arrays[c].Data.DataType);
                if (type is not NullType && !ValueTypes.Same(type, columns[c].Type) && !(ValueTypes.IsBytes(type) && ValueTypes.IsBytes(columns[c].Type)))
                    throw new InvalidDataException($"The source '{pipeline.Source!.Name}' gave column '{columns[c].Name}' as {type.Name}, not {columns[c].Type.Name}.");
                // Digits the type promises not to have would go unchecked.
                if (type is Decimal64Type or Decimal128Type && ArrowTypes.DecimalParameters(type) is var given && ArrowTypes.DecimalParameters(columns[c].Type) is var declared && given.Precision > declared.Precision)
                    throw new InvalidDataException($"The source '{pipeline.Source!.Name}' gave column '{columns[c].Name}' as Decimal({given.Precision}, {given.Scale}), not Decimal({declared.Precision}, {declared.Scale}).");
            }
            blocks.Open(batch, views: true);
            bool[]? views = null;
            IArrowArray[]? whole = passed is null ? null : PassedArrays(passedAt!, arrays, batch.Length, passed, out views);
            return new(blocks, batch.Length, batch) { Passed = whole, PassedAsViews = whole is null ? null : views, Readers = readers };
        }
        catch
        {
            readers.Return(blocks);
            batch.Dispose();
            throw;
        }

        // The arrays of the result's columns, where pieces of them can be the result: each as the worker reads it (by its place among the
        // columns asked for), of the very type the result says (a null array, a decimal of fewer digits, strings with 64-bit offsets
        // or in a dictionary are read as that type, but are not of it), of the batch's rows, and with buffers that a slice holds.
        // Strings and binaries with 32-bit offsets where the result has views are told apart (`views`): their bytes can be a piece's.
        static IArrowArray[]? PassedArrays(int[] at, IArrowArray[] arrays, int rows, Schema result, out bool[]? views)
        {
            views = null;
            var passed = new IArrowArray[at.Length];
            for (int o = 0; o < passed.Length; o++)
            {
                IArrowArray array = arrays[at[o]];
                if (array.Length != rows || !ArrowBatches.HoldsItsMemory(array.Data)) return null;
                if (!ArrowTypes.SameType(array.Data.DataType, result.FieldsList[o].DataType))
                {
                    if ((array.Data.DataType, result.FieldsList[o].DataType) is not ((StringType, StringViewType) or (BinaryType, BinaryViewType))) return null;
                    (views ??= new bool[at.Length])[o] = true;
                }
                passed[o] = array;
            }
            return passed;
        }
    }

    private void CloseRows()
    {
        _rows?.Release();
        (_rows, _next) = (null, 0);
    }

    private void Close()
    {
        CloseRows();
        _source?.Dispose();
        _source = null;
        _entry?.Dispose();
        _entry = null;
    }

    /// <summary>Lets go of the source, and of the rows but for the runs still held.</summary>
    public void Dispose()
    {
        Close();
        _readers.Dispose();
    }
}
