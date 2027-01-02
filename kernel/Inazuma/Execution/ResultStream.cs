using System.Runtime.ExceptionServices;
using Apache.Arrow;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// One run of a query, pulled batch by batch: the rows in plan order; the first read runs every stage but the last. The
/// caller disposes the batches it is given. A read that failed or was cancelled ends the run: the rows it was at are
/// lost, so every later read fails as it did. (Where the rows feed an entry, those before the one that failed are given first: its reader
/// may need no more, and then nothing failed.)
/// </summary>
/// <param name="stages">The stages, each after those it reads.</param>
/// <param name="schema">The columns of the last one's rows.</param>
/// <param name="options">How to work.</param>
/// <param name="feeds">Whether the rows are an input of a stage's entry (<see cref="StageEntry"/>: a join that merges them, a grouping done as they come).</param>
/// <param name="lasting">What runs of the same stages one after another keep between them (<see cref="LastingStages"/>); null: this is the only one.</param>
/// <param name="ahead">Counts what the last stage's threads hold ahead of such an entry, and bounds it (<see cref="Ahead"/>); null: no one does.</param>
internal sealed class ResultStream(Stage[] stages, Schema schema, EngineOptions options, bool feeds = false, ByteBudget? ahead = null, LastingStages? lasting = null) : IBatchStream
{
    private readonly Stage[] _stages = SpilledJoin.Spilling(WindowSink.OrderAsked(stages, options), options);

    /// <summary>The part of the bytes an entry may hold ahead (<see cref="EngineOptions.AheadBytes"/>) that the stream of each of its inputs may hold besides.</summary>
    private const int AheadShare = 4;

    /// <summary>
    /// A count for what the stream of one input may hold ahead of an entry that counts what it holds itself in <paramref name="entry"/>:
    /// a quarter as much, apart from it (measured: with an eighth the inputs' threads wait for each other, a half holds more to no
    /// gain; counted in the entry's own bytes instead, they take them from the items, which then wait). Null without an entry's count.
    /// </summary>
    public static ByteBudget? Ahead(ByteBudget? entry) => entry is null ? null : new(Math.Max(1, entry.Max / AheadShare));

    private readonly ResultRows _result = new(schema, options, feeds);
    private int _stage;
    private StageRun? _run; // of the stage at hand
    private QueryMemory? _memory; // its own
    private readonly SharedRows?[] _gathered = new SharedRows?[stages.Length]; // by the stages before, those still to be read
    private readonly int[] _readers = Counted(stages, static s => s.Reads); // to come, of each stage
    private readonly int[] _probers = Counted(stages, static s => s.Probes); // to come, of each stage's table
    private ExceptionDispatchInfo? _failure;
    private bool _finished, _disposed;

    public Schema Schema => schema;

    /// <summary>How often each stage is among <paramref name="named"/> of all of them.</summary>
    private static int[] Counted(Stage[] stages, Func<Stage, IEnumerable<int>> named)
    {
        int[] counts = new int[stages.Length];
        foreach (int stage in stages.SelectMany(named)) counts[stage]++;
        return counts;
    }

    public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default) => DualMode.Sync(ReadAsync(async: false, cancellationToken));

    public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => ReadAsync(async: true, cancellationToken);

    private async ValueTask<RecordBatch?> ReadAsync(bool async, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (Before() is { } made) return made;
        _failure?.Throw();
        try
        {
            while (!_finished && !_result.IsReady)
            {
                if (_run is null && lasting?.Has(_stage, _gathered) == true)
                {
                    _stage++; // as a run before left it
                    continue;
                }
                if (_run is null) _memory = options.Memory?.Leaving(LeavingBytes());
                _run ??= new(SpilledJoin.Cut(_stages[_stage], _gathered), _gathered, _result, options with { Memory = _memory }, feeds && _stage == stages.Length - 1, _stage == stages.Length - 1 ? ahead : null);
                if (await _run.StepAsync(async, cancellationToken).ConfigureAwait(false)) continue;
                // The stage has read all it reads: what no later one does goes, before what it gathered is put together, which may take as much memory again.
                if (_stage == stages.Length - 1)
                {
                    _finished = true;
                    CloseRun();
                    LeaveInputs();
                }
                else
                {
                    LeaveInputs();
                    IRowBlocks rows = _run.Finish(cancellationToken);
                    _gathered[_stage] = new(rows, rows.Rows);
                    lasting?.Keep(_stage, _gathered[_stage]!);
                    CloseRun();
                }
                _stage++;
            }
            return _result.Take();
        }
        catch (Exception e)
        {
            // Said by the innermost stream alone: it knows which stage it was.
            if (e is MemoryLimitException { IsNamed: false } limit && options.Memory is not null)
            {
                e = new MemoryLimitException(limit.Held, limit.Most, $"{HeldBy(_stages[Math.Min(_stage, _stages.Length - 1)].Sink)} holds what it is given until its end, and has no way to write it to a file");
            }
            _failure = ExceptionDispatchInfo.Capture(e);
            Close();
            if (Before() is { } before) return before;
            _failure.Throw();
            throw; // (not reached)
        }

        static string HeldBy(StageSink? sink) => sink switch
        {
            WindowSink => "A window whose frames hold most rows of a large partition",
            WaysSink => "A grouping by several sets of keys, or what is kept beside distinct counts,",
            JoinSink => "The build side of a join",
            AggregateSink { Keys: [] } => "An aggregate over all rows that keeps their values (a median, a list)",
            AggregateSink => "A group",
            _ => "A part of the query",
        };

        // The rows before the one that failed, for an entry; null: none are left, nothing failed, or no one wants them.
        RecordBatch? Before() => feeds && _failure is { SourceException: not OperationCanceledException } ? _result.Take() : null;
    }

    // What goes with the stage at hand (LeaveInputs), where its rows are none of it.
    private long LeavingBytes() => lasting is not null || stages[_stage].PassesKept ? 0
        : stages[_stage].Reads.CountBy(static read => read).Where(read => _readers[read.Key] == read.Value).Sum(read => _gathered[read.Key]?.Blocks.LeastBytes ?? 0);

    // What the stage at hand read or looked up, and no later one will.
    private void LeaveInputs()
    {
        foreach (int probed in stages[_stage].Probes)
        {
            if (--_probers[probed] == 0 && lasting?.IsKept(probed) != true) (_gathered[probed]?.Blocks as JoinRows)?.CloseTable();
        }
        foreach (int read in stages[_stage].Reads)
        {
            if (--_readers[read] == 0) Release(read);
        }
        _memory?.Left();
    }

    private void CloseRun()
    {
        _run?.Dispose();
        _run = null;
    }

    private void Close()
    {
        CloseRun();
        for (int s = 0; s < _gathered.Length; s++) Release(s);
    }

    private void Release(int stage)
    {
        _gathered[stage]?.Release();
        _gathered[stage] = null;
    }

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        Close();
        _result.Dispose();
    }

    /// <summary>
    /// The rows of the result on their way into batches: what comes by blocks, and by small pieces, is put together up to
    /// <c>batchRows</c>; a piece of half as many is a batch as it is, and so is a piece of the source's own memory
    /// from <c>passRows</c> on (a copy of it would cost what it did not). What was put together before such a piece is
    /// a batch of its own then, however short: copying a large piece to fill it up would cost more than a short batch does.
    /// Where the rows feed a stage's entry (<c>feeds</c>), every piece is a batch as it is from <c>passRows</c>
    /// on (or from half of <c>batchRows</c>, where that is fewer): a merge or a grouping takes batches of any size, and a second copy would be made by the one thread that reads for all.
    /// A batch ends before <c>batchRows</c> too where the items of a column of lists would pass <c>itemBytes</c> in it.
    /// </summary>
    private sealed class ResultRows : IOrderedSink, IDisposable
    {
        private readonly Schema _schema;
        private readonly int _batchRows, _passRows;
        private readonly int _passItems;
        private readonly bool _feeds;
        private readonly BlockAppender _rows;
        private readonly Queue<RecordBatch> _whole = []; // before those in _rows

        public ResultRows(Schema schema, EngineOptions options, bool feeds)
        {
            (_schema, _batchRows, _passRows, _passItems, _feeds) = (schema, options.BatchRows, options.PassRows, options.PassItems, feeds);
            _rows = new(schema, _whole.Enqueue, options.ItemBytes);
        }

        public Schema Schema => _schema;

        /// <summary>Whether a batch is there to take.</summary>
        public bool IsReady => _whole.Count > 0;

        public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true)
        {
            _rows.Append(columns, length, scratch, share);
            Cut();
        }

        public void Append(ReadOnlySpan<ColumnBlock> columns, int length, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share = true)
        {
            _rows.Append(columns, length, keep, kept, scratch, share);
            Cut();
        }

        public void Append(RecordBatch piece) => Append(piece, _feeds ? Math.Min(_passRows, _batchRows / 2) : _batchRows / 2);

        public void AppendPassed(RecordBatch piece) => Append(piece, Math.Min(_passRows, _batchRows / 2));

        private void Append(RecordBatch piece, int whole)
        {
            // (Few rows whose lists hold many items are no less to copy.)
            using (RecordBatch? copied = piece.Length > 0 && (piece.Length >= whole || Items(piece) >= _passItems) ? null : piece)
            {
                if (copied is not null) _rows.Append(copied);
                else
                {
                    try
                    {
                        if (_rows.Rows > 0) _whole.Enqueue(_rows.Take());
                        _whole.Enqueue(piece);
                    }
                    catch
                    {
                        piece.Dispose();
                        throw;
                    }
                    return;
                }
            }
            Cut();
        }

        private static long Items(RecordBatch piece)
        {
            long items = 0;
            for (int c = 0; c < piece.ColumnCount; c++)
            {
                items += piece.Column(c) switch
                {
                    ListArray lists => lists.ValueOffsets[lists.Length] - lists.ValueOffsets[0],
                    LargeListArray lists => lists.ValueOffsets[lists.Length] - lists.ValueOffsets[0],
                    _ => 0,
                };
            }
            return items;
        }

        private void Cut()
        {
            if (_rows.Rows >= _batchRows) _whole.Enqueue(_rows.Take());
        }

        /// <summary>The next rows there are; null without any.</summary>
        public RecordBatch? Take() => _whole.TryDequeue(out RecordBatch? whole) ? whole : _rows.Rows > 0 ? _rows.Take() : null;

        public void Dispose()
        {
            foreach (RecordBatch whole in _whole) whole.Dispose();
            _whole.Clear();
            _rows.Dispose();
        }
    }
}
