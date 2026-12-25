using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Joining;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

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
/// a join merged, of a grouping done as the rows come). Immutable; <see cref="Start"/> begins a run.
/// </summary>
internal abstract record StageEntry
{
    /// <summary>One run of it, with <paramref name="options"/> for the stages it runs.</summary>
    public abstract IStageEntry Start(EngineOptions options);
}

/// <summary>One run of a <see cref="StageEntry"/>. One thread's at a time.</summary>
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
internal readonly record struct Morsel(SharedRows Rows, int Start, int Length, int Pipeline, long Number);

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
    private readonly int[]? _passedAt = passed is null ? null : [.. stage.Pipelines[0].Output.Select(stage.Pipelines[0].GivenAt)]; // where the result's columns lie in a batch of the source
    private readonly BatchReaders _readers = new();
    private SourceColumn[] _given = []; // the columns asked of the source at hand
    private IStageEntry? _entry; // where the rows read are an entry's: a merged join's, a grouping's
    private int _at = -1; // the pipeline whose rows are read
    private IBatchStream? _source;
    private SharedRows? _rows;
    private int _next;
    private long _number;

    private int _fanOut = 1; // how many rows a join makes of one that enters, about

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
    /// <param name="cancellationToken">Ends the wait for it.</param>
    public async ValueTask<Morsel?> NextAsync(int most, int spread, Workers? workers, bool idle, bool async, CancellationToken cancellationToken)
    {
        Waits = false;
        while (true)
        {
            if (_at >= 0 && workers?.IsFinished(_at) != true)
            {
                if (_rows is not null && _next < _rows.Count) break;
                CloseRows();
                if (_entry is not null && await _entry.NextAsync(async, cancellationToken).ConfigureAwait(false) is { } pairs)
                {
                    _rows = pairs;
                    continue;
                }
                if (_source is not null && await _source.ReadAsync(async, cancellationToken).ConfigureAwait(false) is { } batch)
                {
                    _rows = Open(stage.Pipelines[_at], _given, batch, batch.Length < passFrom ? null : passed, _passedAt, _readers);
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
        Most = most;
        Morsel morsel = new(_rows, _next, Math.Min(most, Math.Min(_rows.Count, _rows.Blocks.EndOfPiece(_next)) - _next), _at, _number);
        _next += morsel.Length;
        _number += morsel.Length;
        _rows.Hold();
        return morsel;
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
        _fanOut = (int)Math.Min(int.MaxValue, FanOut(_at));
        if (pipeline.Reads >= 0)
        {
            _rows = gathered[pipeline.Reads]!;
            _rows.Hold();
            if (pipeline.Part != BuildRows.All) Built(pipeline.Reads).Choose(pipeline.Part);
        }
        else
        {
            _entry = pipeline.Entry?.Start(options);
            if (pipeline.Source is null) return;
            _given = [.. pipeline.Given];
            var (asked, tests) = Asked(pipeline);
            _source = pipeline.Source.Open(new SourceRead([.. _given.Select(static c => c.Ordinal)], asked, options.Workers) { Tests = tests, InOrder = pipeline.InOrder });
        }
    }

    /// <summary>How many rows the joins on the way make of one that enters at <paramref name="entry"/>, about.</summary>
    public double FanOut(int entry)
    {
        double fanOut = 1;
        foreach (JoinProbe? probe in stage.Route(entry).Select(p => stage.Pipelines[p].Probe))
        {
            if (probe is { Joins: true } && Built(probe.Table).Table is { Rows: > 0 } table) fanOut *= Math.Max(1, (double)table.Rows / table.Distinct);
        }
        return fanOut;
    }

    // What the source is asked to filter by: the plan's filter, and the keys that joins on the way look for where they are few, or their
    // range (other rows match none); and the tests it is handed beside that, each a join's own table to ask for the keys of its rows.
    private (ScalarExpr? Filter, IReadOnlyList<IRowTest> Tests) Asked(Pipeline pipeline)
    {
        ScalarExpr? asked = pipeline.Filter;
        List<IRowTest> tests = [];
        // Down the way of its rows, as far as one left out here is not missed: which of the registers there are columns of the source.
        Dictionary<int, SourceColumn> known = pipeline.Columns.ToDictionary(static c => c.Register);
        if (!pipeline.Columns.Any(static c => c.Ordinal == SourceColumn.RowNumber)) Walk();
        // A source of few rows is read in fewer pieces with a test than without one. Beside a filter of the plan, or keys asked for one by
        // one, the tests are handed in too: a source reads their columns after those of its filter, for the rows that keeps.
        // (The rows are asked for only where there is a test: a source may have to read for them.)
        if (tests.Count > 0 && pipeline.Source is ISourceStatistics { EstimatedRows: { } rows } && OptionModule.IsSome(rows) && rows.Value < options.KeyTestRows) tests.Clear();
        return (asked, tests);

        void Walk()
        {
            for (Pipeline at = pipeline; ;)
            {
                foreach (Step step in at.Steps)
                {
                    // A limit takes the first of all rows; whatever else keeps rows by those it saw may keep others of fewer.
                    if (step is SelectingStep and not FilterStep and not JoinStep) return;
                    if (step is JoinStep { NeedsMatch: true } join) Add(join.Table, join.Keys);
                }
                if (at.Probe is { } probe)
                {
                    if (!probe.KeepsUnmatched) Add(probe.Table, probe.Keys);
                    if (probe.Marks) return; // a row that finds something tells of the build side's
                }
                if (at.Next < 0) return;
                Pipeline next = stage.Pipelines[at.Next];
                known = next.Columns.Where(c => c.Ordinal >= 0 && c.Ordinal < at.Output.Length && known.ContainsKey(at.Output[c.Ordinal])).ToDictionary(static c => c.Register, c => known[at.Output[c.Ordinal]]);
                at = next;
            }
        }

        // A join that leaves out the rows without a match: what the source can be told of its keys.
        void Add(int built, int[] keys)
        {
            if (Built(built).Table is not { Rows: > 0 } table) return;
            bool told = keys.Length == 1 && table.KeyRange is var (least, greatest) && known.TryGetValue(keys[0], out SourceColumn? column) && Told(table, least, greatest, column);
            if (!told && Test(built, keys) is { } test) tests.Add(test);
        }

        // Asks for the keys of one whole number one by one where they are few, else for their range; whether the source then leaves out
        // every row without a match, or has none.
        bool Told(JoinTable table, Int128 least, Int128 greatest, SourceColumn column)
        {
            ScalarExpr key = ScalarExpr.NewColumn(column.Name);
            // The values the source has, where it says so: what it has no others of is not worth asking.
            Int128 values = Int128.MaxValue;
            bool inRange = false;
            if (pipeline.Source is IColumnStatisticsSource source && source.TryGetColumnRange(column.Name)?.Value is var (low, high) && Whole(low) is { } from && Whole(high) is { } to)
            {
                values = to - from + 1;
                inRange = from >= least && to <= greatest;
            }
            // Every number between the least key and the greatest is one, and the source has no other: no row that has a key is left out by
            // it (those without one are, by the join alone), and there is nothing to say, nor a test to hand in.
            bool whole = table.Distinct == greatest - least + 1;
            if (inRange && whole) return true;
            // Beside a filter of the plan the key column would be decoded for every row, not for those the filter leaves: only worth it for
            // whole parts of the file left out.
            if (pipeline.Filter is { } own && !ScalarExprOps.collectColumns(own).Contains(column.Name) && 4 * (greatest - least) > values) return false;
            if (2 * (Int128)table.Distinct < values && table.FewKeys(MostKeys) is { } few && few.Select(k => Literal(k, column.Type)?.value).ToArray() is var list && !list.Contains(null))
            {
                return Ask(ScalarExpr.NewInList(key, InListSource.NewLiterals(ListModule.OfArray(list!)), false, false));
            }
            // Within the range, with gaps in it: the range says nothing.
            if (inRange) return false;
            // Every number between the least key and the greatest is one: the range says all there is to say.
            if (Literal(least, column.Type) is not { } first || Literal(greatest, column.Type) is not { } last) return false;
            return Ask(ScalarExpr.NewBinary(BinaryOp.And, ScalarExpr.NewBinary(BinaryOp.GtEq, key, first), ScalarExpr.NewBinary(BinaryOp.LtEq, key, last))) && whole;
        }

        // The join's table itself for the source to ask, where the keys are columns of the source as the join compares them.
        JoinKeyTest? Test(int built, int[] keys)
        {
            if (keys.Length == 0 || !keys.All(known.ContainsKey)) return null;
            SourceColumn[] of = [.. keys.Select(k => known[k])];
            IArrowType[] types = Built(built).KeyTypes;
            for (int k = 0; k < of.Length; k++)
            {
                if (!ArrowTypes.SameType(ValueTypes.ValueType(of[k].Type), ValueTypes.ValueType(types[k])) && !(ValueTypes.IsBytes(of[k].Type) && ValueTypes.IsBytes(types[k]))) return null;
            }
            return new(gathered[built]!, [.. of.Select(static c => c.Name)], [.. of.Select(static c => c.Type)]);
        }

        bool Ask(ScalarExpr more)
        {
            if (!pipeline.Source!.Filters(more)) return false;
            asked = asked is null ? more : ScalarExpr.NewBinary(BinaryOp.And, asked, more);
            return true;
        }

        static Int128? Whole(LiteralValue value) => value switch { LiteralValue.Int64 v => v.Item, LiteralValue.UInt64 v => v.Item, _ => null };

        static ScalarExpr.Literal? Literal(Int128 value, IArrowType type) => type switch
        {
            Date32Type => (long)value + s_epoch is >= 0L and var day && day <= DateOnly.MaxValue.DayNumber ? (ScalarExpr.Literal)ScalarExpr.NewLiteral(LiteralValue.NewDate(DateOnly.FromDayNumber((int)day))) : null,
            IntegerType => (ScalarExpr.Literal)(value > long.MaxValue ? ScalarExpr.NewLiteral(LiteralValue.NewUInt64((ulong)value)) : ScalarExpr.NewLiteral(LiteralValue.NewInt64((long)value))),
            _ => null, // times have units of their own
        };
    }

    /// <summary>The most keys a source is given one by one, rather than their range.</summary>
    private const int MostKeys = 4096;

    private static readonly int s_epoch = new DateOnly(1970, 1, 1).DayNumber;

    private JoinRows Built(int number) => (JoinRows)gathered[number]!.Blocks;

    // Whether a join on the way has no rows on its build side, and needs some: then no row gets through. The one row of a subquery is
    // looked at all the same where it is checked (SEMANTICS.md, No short-circuit).
    private bool MeetsNone(int entry) => !stage.Pipelines[entry].ChecksOneRow && stage.Route(entry).SelectMany(p => stage.Pipelines[p].Needs).Any(s => Built(s).Table!.Rows == 0);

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
                if (type is Decimal128Type given && columns[c].Type is Decimal128Type declared && given.Precision > declared.Precision)
                    throw new InvalidDataException($"The source '{pipeline.Source!.Name}' gave column '{columns[c].Name}' as Decimal({given.Precision}, {given.Scale}), not Decimal({declared.Precision}, {declared.Scale}).");
            }
            blocks.Open(arrays, views: true);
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
