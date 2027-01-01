using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.ExceptionServices;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// One run of a <see cref="Stage"/>, driven step by step by one consumer. With one thread the rows go block by block
/// into what takes them. With more, runs of rows are worked through side by side, ahead of the consumer, which is one of
/// the threads: each fills a batch of its own, handed on in order (<see cref="IOrderedSink"/>), or gathers apart, all
/// of it merged at the end (<see cref="IPartialGathering"/>). Where the rows are a source's as they come (<see cref="Stage.Passes"/>)
/// no thread works on them: the consumer hands pieces of the source's batches on, which share their memory (but where strings with
/// offsets become views over the same bytes: the threads make those). Where steps only leave
/// some of them out (<see cref="Stage.PassesKept"/>), a morsel of which none is left out is such a piece too (<see cref="KeptMorsel"/>).
/// Where a limit is the last step to leave rows out and the rows go on in order, the threads work ahead of it as well, each until what
/// it made alone would fill it: the consumer counts what it takes of their pieces (<see cref="Within"/>).
/// </summary>
internal sealed class StageRun : IDisposable
{
    private readonly Stage _stage;
    private readonly EngineOptions _options;
    private readonly StageInput _input;
    private readonly IOrderedSink? _ordered; // takes the rows in order; null: they are gathered apart
    private readonly Lock _merging = new();
    private IGathering? _gathering; // all of it when rows go there in order, else what was merged so far
    private readonly Workers? _workers; // the one thread's
    private readonly OrderedQueue<Pieces>? _ahead; // the threads'
    private readonly ConcurrentBag<Workers> _lanes = []; // the threads', those not at work: each into a PieceGatherer (behind a KeptMorsel where the stage PassesKept), or a gathering of its own
    private readonly ConcurrentBag<IPartialGathering> _full = []; // partitioned, to be combined
    private bool _more = true;
    private ExceptionDispatchInfo? _failedRead;
    private readonly StopFlag _stop = new();
    private readonly CommonStates _common = new(); // of the threads' steps
    private long _most; // the rows one thread's gathering holds before it is looked at
    private long _held, _mostHeld; // what is set aside, in rows (IPartialGathering.Held), and how much there may be before it is condensed
    private readonly QueryMemory? _memory; // of a grouping that can write rows to a file; null: nothing here is written
    private readonly IGroupingSink? _grouping; // the sink, where it groups the rows
    private PartitionedRuns[]? _spilled; // the rows of each way of a grouping in a file
    private volatile bool _rowsAlone; // there is no room for more groups: from now on rows are set aside as they are, and written
    private long _rowBytes; // of rows set aside so, in memory
    private long _morsels;
    private long _made; // rows in pieces of theirs, by all threads
    private readonly SharedRows?[] _gathered;
    private readonly bool _passes; // the rows are a source's as they come
    private readonly bool _passesKept; // the rows are a source's, some left out: a morsel kept whole is handed on as it lies
    private Morsel? _passed; // rows to hand on as they are, once those the threads are at work on, which come before, are
    private readonly ByteBudget? _side; // counts what the threads hold ahead of an entry these rows are an input of
    private readonly bool _counts; // the rows the threads make are counted here: those left out first, and those then taken
    private long _skip, _take;
    private bool _enough; // no more are wanted
    /// <summary>The part of the memory a run may have that its threads hold at most ahead of the rows gathered.</summary>
    private const int AheadShare = 8;

    /// <summary>The bytes a string or a list takes, about, as long as none was seen.</summary>
    private const int TextBytes = 48;

    private double _pieceBytes; // the bytes of a morsel's pieces for each of its rows, as the last one done had them

    private readonly List<Morsel> _group = []; // morsels of few rows read and not yet given to a thread: one item of work together
    private int _groupRows; // as they weigh (Morsel.Weight)

    // The most morsels of an item: each is a batch held with all its objects until the item is done, and what the threads hold
    // at once the collector walks through.
    private const int GroupMost = 32;

    // A morsel waits for others where it has fewer rows than this part of what a thread is given at a time.
    private const int GroupFrom = 8;

    // A morsel that took longer to read waits for no other: its source has no batches at hand (one read from memory takes a
    // hundredth of it), and the next would take as long.
    private static readonly TimeSpan GroupRead = TimeSpan.FromMicroseconds(100);

    /// <summary>What a thread made of the morsels it was given: its batches where they are handed on in order (null: gathered apart), which of them are a morsel as it lies in the source's memory (null: none), the bytes they are counted as while they wait, and what failed behind them, where it matters only if they are not enough.</summary>
    private readonly record struct Pieces(List<RecordBatch>? Batches, List<bool>? Passed, long Bytes, ExceptionDispatchInfo? Failure = null);

    /// <param name="stage">The stage.</param>
    /// <param name="gathered">What the stages before gathered, by number: those it reads are there.</param>
    /// <param name="result">Takes the rows of a stage that gathers none; null: this one does.</param>
    /// <param name="options">How to work.</param>
    /// <param name="feeds">Whether its rows are an input of a stage's entry (a join that merges them, a grouping done as they come): whoever reads them has work of its own: it runs the piece it waits for where no thread has begun it, and no later one.</param>
    /// <param name="ahead">
    /// Counts and bounds what the threads hold ahead of such an entry: a morsel is counted as its rows by what a row of the last one
    /// done came to from when it is begun, as its pieces once they are made, and no more once the entry has them (which then counts
    /// the batches it makes of them). None is begun while more is held than it allows, but for the one the reader waits for. Null:
    /// no one counts.
    /// </param>
    public StageRun(Stage stage, SharedRows?[] gathered, IOrderedSink? result, EngineOptions options, bool feeds = false, ByteBudget? ahead = null)
    {
        _side = ahead;
        stage = stage with { Sink = stage.Sink?.ForRun() };
        _passes = stage.Passes;
        _passesKept = stage.PassesKept;
        (_stage, _options, _gathered, _input) = (stage, options, gathered, new(stage, gathered, options, _passes || _passesKept ? result!.Schema : null, _passesKept ? options.PassRows : Math.Min(options.PassRows, options.BatchRows / 2)));
        var counted = Counted(stage);
        // A limit counts rows in order: where not behind the threads, it is one's to run. And a few rows, and what joins make of them, are not worth a thread.
        // (But for calls of the user's that take a whole group's values each: what one costs is not known, and it may be much.)
        bool alone = options.Workers == 1 || counted is null && stage.Pipelines.Any(static p => p.Counts)
            || stage.Pipelines.All(static p => p.Source is null && p.Entry is null) && stage.Pipelines.Index().Where(static p => p.Item.Reads >= 0).Sum(p => gathered[p.Item.Reads]!.Count * _input.FanOut(p.Index)) <= options.BlockRows
                && stage.Pipelines.Index().Where(static p => p.Item.Reads >= 0).Sum(p => _input.ItemsRead(p.Index)) <= (long)options.BlockRows * options.MorselItems / options.MorselRows
                && !(_input.CallsOnSeveral && stage.Pipelines.Any(p => p.Reads >= 0 && gathered[p.Reads]!.Count > 1));
        if (!alone && counted is var (threads, start)) (_stage, _counts, (_skip, _take)) = (threads, true, start);
        if (alone || stage.Sink is { Merges: false }) _gathering = stage.Sink?.Start(options);
        _ordered = stage.Sink is null ? result : _gathering as IOrderedSink;
        if (alone) (_gathering as IPartialGathering)?.Begin(0);
        else if (_side is null && options.Memory is { } room && _ordered is not null && stage.Sink is not null)
        {
            // What the threads hold ahead of rows that are kept has a part of the memory too: where there is little, fewer work ahead.
            _side = new(Math.Max(1, room.Most / AheadShare));
            _pieceBytes = _ordered.Schema.FieldsList.Sum(static f => StorageTypes.InBlocks(f.DataType) is var storage && (storage == StorageType.Views || StorageTypes.IsNested(storage)) ? TextBytes : StorageTypes.Size(storage));
        }
        _most = options.RowsApart;
        _mostHeld = options.MostApart;
        _grouping = stage.Sink as IGroupingSink;
        if (_grouping?.Ways.Any(static w => w.Keys.Length > 0) == true) _memory = options.Memory;
        if (alone)
        {
            _workers = new(stage, gathered, options, _passesKept ? Kept(_ordered!) : (IBlockSink?)_gathering ?? _ordered!, _stop);
            // (Groups that must come in order of first appearance are in it as one table numbers them: partitioned they would have to be put back.
            // Unless there is no room for it.)
            if (_gathering is IPartialGathering { Partitions: true } && (_memory is not null || !InOrder)) _workers.Appended = Look;
        }
        else _ahead = new(feeds ? options.Workers : 2 * options.Workers, options.Workers, help: !feeds, opened: (stage.Sink is not null || _input.CallsOnSeveral) && !_counts, dropped: Drop);
    }

    // Where one limit is all that counts rows, no row is left out behind it, and the stage's rows go on in their order: the stage with a limit
    // that each thread counts for itself, up to as many rows as are wanted of all; and what is skipped and taken of them together.
    private static (Stage Stage, (long Skip, long Take) Start)? Counted(Stage stage)
    {
        if (stage.Sink is { Merges: true } || stage.Pipelines[..^1].Any(static p => p.Counts) || stage.Pipelines[^1] is not { Next: < 0, Probe: null, Many: null } last) return null;
        LimitStep[] limits = [.. last.Steps.OfType<LimitStep>()];
        if (limits is not [var limit] || last.Steps.Last(static s => s is SelectingStep) != limit) return null;
        var (skip, take) = limit.Start;
        (long, long)[] each = [.. last.Limits];
        each[limit.Number] = (0, skip > long.MaxValue - take ? long.MaxValue : skip + take);
        return (stage with { Pipelines = [.. stage.Pipelines[..^1], last with { Limits = each }] }, (skip, take));
    }

    // Of the rows of a piece, which is this method's from now on, those wanted; null: none.
    private RecordBatch? Within(RecordBatch piece)
    {
        if (!_counts) return piece;
        int skipped = (int)Math.Min(_skip, piece.Length), taken = (int)Math.Min(_take, piece.Length - skipped);
        _skip -= skipped;
        _take -= taken;
        if (taken == piece.Length && taken > 0) return piece;
        using (piece) return taken == 0 ? null : ArrowBatches.SliceShared(piece.Schema, [.. piece.Arrays], skipped, taken);
    }

    /// <summary>Works on through the rows; false when there are none left, or no more are needed.</summary>
    /// <remarks>
    /// The token is looked at here, before and after a step, and by the source. While a step runs, it stops the threads
    /// where they are (of one row a join may make any number); the read that was cancelled ends the run, so no other one
    /// meets the rows left half done.
    /// </remarks>
    public async ValueTask<bool> StepAsync(bool async, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        bool more;
        using (_stop.On(cancellationToken)) more = await StepOnAsync(async, cancellationToken).ConfigureAwait(false);
        // Cancelled after the last look at it: this read may have all its rows, but those at work on the next ones have stopped.
        if (_stop.IsSet && (!_enough || cancellationToken.IsCancellationRequested)) throw new OperationCanceledException(cancellationToken);
        return more;
    }

    private ValueTask<bool> StepOnAsync(bool async, CancellationToken cancellationToken)
    {
        return _workers is null ? StepAheadAsync(async, cancellationToken) : StepAloneAsync(_workers, async, cancellationToken);
    }

    // One thread hands on what it makes as it goes: a block may become some more.
    private const int Spread = 32;

    private async ValueTask<bool> StepAloneAsync(Workers workers, bool async, CancellationToken cancellationToken)
    {
        // Rows to hand on are asked for a morsel at a time: a piece of the few rows of a block would only be copied again.
        if (await _input.NextAsync(_passes || _passesKept ? _options.MorselRows : _options.BlockRows, Spread, workers, idle: true, async, 0, cancellationToken).ConfigureAwait(false) is not { } block) return false;
        try
        {
            if (_passes && block.Rows.Passed is not null || Kept(workers, block)) Pass(block);
        }
        finally
        {
            block.Rows.Release();
        }
        cancellationToken.ThrowIfCancellationRequested();
        return true;
    }

    // Runs a morsel, block by block, until no one wants its rows. Whether all of them were kept, by a stage that then hands them on as
    // they lie in the source's memory: nothing of them was copied. (Of a morsel left before its end no one wants the rows remembered.)
    private bool Kept(Workers workers, in Morsel morsel)
    {
        KeptMorsel? kept = workers.Kept;
        kept?.Begin(morsel);
        for (int done = 0; done < morsel.Length && !_stop.IsSet && !workers.IsFinished(morsel.Pipeline); done += _options.BlockRows)
        {
            int rows = Math.Min(_options.BlockRows, morsel.Length - done);
            kept?.Block(morsel.Start + done, rows);
            workers.Run(morsel, done, rows);
        }
        return !_stop.IsSet && kept?.End() == true;
    }

    // Whether the stage's groups are to come in the order of their first rows.
    private bool InOrder => _grouping?.Ways.Any(static w => w.InOrder) == true;

    // One thread's gathering took rows. Once full it goes on with one that shrinks, for there is no other thread to work on another part.
    private void Look()
    {
        if (_gathering is not IPartialGathering full || full.Rows <= _most) return;
        if (!_rowsAlone && (full.Shrinks || InOrder) && _memory?.IsFull(BytesOf(full.Held), MoreOfGroups * _grouping!.Times) != true)
        {
            _most = 2L * full.Rows; // looked at again when it has twice as many
            return;
        }
        _most = _options.RowsApart;
        try
        {
            SetApart(_workers!, full); // all rows are one run, whose places go on
        }
        finally
        {
            _gathering = (IGathering)_workers!.Sink;
        }
    }

    // The rows of a morsel as a batch over the source's memory.
    private void Pass(in Morsel morsel) => _ordered!.AppendPassed(morsel.Rows.Piece(_ordered.Schema, morsel.Start, morsel.Length));

    private async ValueTask<bool> StepAheadAsync(bool async, CancellationToken cancellationToken)
    {
        if (_enough) return false;
        // (Whatever is held, the morsel the reader waits for is begun: with none at work the loop's end is the rows' end.)
        while (_more && _ahead!.HasRoom && _passed is null && (_side is null || _ahead.Count == 0 || _side.HasRoom))
        {
            Morsel? next = null;
            long asked = Stopwatch.GetTimestamp();
            try
            {
                // (Of few rows a stage before gathered every thread is given some, but where they are the result: this thread would copy small pieces into its batches.)
                next = await _input.NextAsync(_options.MorselRows, 1, null, idle: _ahead.Count == 0 && _group.Count == 0, async, _stage.Sink is null ? 0 : 2 * _options.Workers, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception e) when (!cancellationToken.IsCancellationRequested)
            {
                _failedRead = ExceptionDispatchInfo.Capture(e); // the rows before it come first, or their failure
            }
            bool slow = Stopwatch.GetElapsedTime(asked) > GroupRead;
            // No thread is given what costs less than giving it: a slice. (Views to make of strings with offsets are a thread's work.)
            if (_passes && next is { Rows.Passed: not null, Rows.PassedAsViews: null })
            {
                Fork();
                _passed = next; // behind what the threads are at work on: no more is read until it is handed on
            }
            else if (next is { } morsel)
            {
                // Morsels of few rows (the batches of a source that has small ones) are one item of work together, up to the rows a
                // thread is given at a time: giving each to a thread would cost more than its rows do. The first of all is given at
                // once, and so is one that took long to read (GroupRead): the rows of a source that is slow to give are not held back
                // for those to come.
                if (_group.Count > 0 && (_groupRows + morsel.Weight > _input.Most || morsel.Pipeline != _group[0].Pipeline)) Fork();
                _group.Add(morsel);
                _groupRows += morsel.Weight;
                // (What a stage before gathered, or an entry makes as it is asked, comes cut as it is to be worked on; and a morsel
                // of an eighth of the rows a thread is given or more is worth a thread of its own at once: a file's row groups are
                // such, and each takes the reader long enough that one held back for the next would lie idle.)
                if (_groupRows >= _input.Most || _group.Count >= GroupMost || _morsels == 0 || morsel.Weight >= _input.Most / GroupFrom
                    || _stage.Pipelines[morsel.Pipeline].Source is null || slow) Fork();
            }
            else
            {
                Fork();
                if (_input.Waits) break; // for those at work
                _more = false;
            }
        }
        // (Morsels read and not yet given wait for more only while threads are at work: a read comes back before long then.)
        if (_ahead!.Count == 0) Fork();
        if (_ahead.Count == 0)
        {
            if (_passed is { } whole)
            {
                _passed = null;
                try
                {
                    Pass(whole);
                }
                finally
                {
                    whole.Rows.Release();
                }
                return true;
            }
            _failedRead?.Throw();
            return false;
        }
        Pieces made = await _ahead.TakeAsync(async).ConfigureAwait(false);
        _side?.Give(made.Bytes); // the reader's from here: what it makes of them it counts itself
        List<RecordBatch>? pieces = made.Batches;
        if (cancellationToken.IsCancellationRequested)
        {
            pieces?.ForEach(static p => p.Dispose());
            cancellationToken.ThrowIfCancellationRequested();
        }
        if (pieces is not null)
        {
            for (int p = 0; p < pieces.Count; p++)
            {
                try
                {
                    if (Within(pieces[p]) is not { } piece) continue;
                    if (made.Passed?[p] == true) _ordered!.AppendPassed(piece);
                    else _ordered!.Append(piece);
                }
                catch
                {
                    foreach (RecordBatch left in pieces.Skip(p + 1)) left.Dispose();
                    throw;
                }
            }
        }
        if (_counts && _take == 0)
        {
            // Whatever the threads are at beyond is wanted by no one, nor what it fails with.
            _enough = true;
            _stop.Set();
            _ahead.Dispose();
        }
        else made.Failure?.Throw();
        return true;
    }

    // Pieces no one takes: counted no more, and freed.
    private void Drop(Pieces pieces)
    {
        _side?.Give(pieces.Bytes);
        pieces.Batches?.ForEach(static p => p.Dispose());
    }

    // The morsels read and not yet given to a thread become one item of work.
    private void Fork()
    {
        if (_group.Count == 0) return;
        Morsel[] morsels = [.. _group];
        long first = _morsels, rows = morsels.Sum(static m => (long)m.Length);
        _morsels += morsels.Length;
        if (_options.Work is { } watch)
        {
            // (One thread's at a time, as the input is; several stages of a query may run at once.)
            Interlocked.Increment(ref watch.Items);
            Interlocked.Add(ref watch.Morsels, morsels.Length);
            for (long most = Volatile.Read(ref watch.MostRows); rows > most; most = Volatile.Read(ref watch.MostRows)) Interlocked.CompareExchange(ref watch.MostRows, rows, most);
            for (long most = Volatile.Read(ref watch.MostMorsels); morsels.Length > most; most = Volatile.Read(ref watch.MostMorsels)) Interlocked.CompareExchange(ref watch.MostMorsels, morsels.Length, most);
        }
        _group.Clear();
        _groupRows = 0;
        // What its pieces will hold is not known before they are made: taken to be what the last item's held, a row.
        long expected = _side is null ? 0 : (long)(Volatile.Read(ref _pieceBytes) * rows);
        _side?.Take(expected);
        _ahead!.Fork(() => Run(morsels, first, expected));
    }

    // On any thread: the rows of some morsels, one after another (the first is morsel `first`), as batches when they are handed on in
    // order (null: they are gathered apart). `expected`: the bytes they were counted as when they were begun.
    private Pieces Run(Morsel[] morsels, long first, long expected)
    {
        bool counted = false;
        Workers? lane = null;
        List<RecordBatch>? pieces = _ordered is null ? null : [];
        List<bool>? passed = null;
        _options.Work?.Begins?.Invoke(first);
        try
        {
            long rows = 0;
            for (int m = 0; m < morsels.Length && !_stop.IsSet; m++)
            {
                Morsel morsel = morsels[m];
                rows += morsel.Length;
                if (_passes && morsel.Rows.Passed is not null)
                {
                    // The source's rows as they come, but for the layout of their strings: the piece is all there is to make.
                    Whole(morsel);
                    continue;
                }
                if (lane is null && !_lanes.TryTake(out lane)) lane = Lane();
                // (An item may be begun after some that come behind it: what a thread made of those says nothing of these rows.)
                if (_counts && lane.Morsel > first + m) lane.CountAnew();
                if (_counts && lane.IsFinished(morsel.Pipeline)) break; // what this thread made, all of it before these rows, is enough
                lane.Morsel = first + m;
                lane.Apart?.Begin(first + m);
                if (Kept(lane, morsel)) Whole(morsel);
                else if (lane.Apart is { Partitions: false } apart && apart.Rows > _options.RowsApart) Merge(lane);
            }
            Gathered();
            long bytes = 0;
            if (_side is not null && pieces is not null)
            {
                foreach (RecordBatch piece in pieces) bytes += ArrowSizes.AboutBytes(piece);
                if (rows > 0) Volatile.Write(ref _pieceBytes, (double)bytes / rows);
                // In one move from what was expected to what was made: never both at once.
                _side.Take(bytes - expected);
                counted = true;
            }
            if (lane is not null) _lanes.Add(lane);
            return new(pieces, passed, bytes);
        }
        catch (Exception e)
        {
            if (_counts && lane is not null && e is not OperationCanceledException && Reached(e) is { } reached) return reached;
            pieces?.ForEach(static p => p.Dispose()); // no one takes them
            if (lane is not null) Free(lane); // it holds a part of these rows
            throw;
        }
        finally
        {
            if (!counted) _side?.Give(expected);
            foreach (Morsel morsel in morsels) morsel.Rows.Release();
        }

        // The rows before the one that failed: where they are enough, nobody asks for that one. As one thread has it, which works no
        // further than the limit. Null: they cannot be had.
        Pieces? Reached(Exception e)
        {
            try
            {
                Gathered();
            }
            catch
            {
                return null;
            }
            Free(lane!);
            return new(pieces, passed, 0, ExceptionDispatchInfo.Capture(e));
        }

        // What the lane gathered of the morsels so far, as pieces of their own.
        void Gathered()
        {
            if (lane?.Pieces is not { } rows) return;
            foreach (RecordBatch piece in rows.Take())
            {
                pieces!.Add(piece);
                passed?.Add(false);
            }
        }

        // A morsel as a piece of its batch, behind what was copied of those before it.
        void Whole(in Morsel morsel)
        {
            Gathered();
            Made(morsel.Length);
            passed ??= [.. Enumerable.Repeat(false, pieces!.Count)];
            pieces!.Add(morsel.Rows.Piece(_ordered!.Schema, morsel.Start, morsel.Length));
            passed.Add(true);
        }
    }

    private static void Free(Workers lane)
    {
        lane.Dispose();
        (lane.Kept?.Sink as IDisposable)?.Dispose();
        (lane.Sink as IDisposable)?.Dispose();
    }

    // The threads' rows on their way to what gathers them all: refused as soon as there are too many, not once they are there.
    // (Not where a limit takes some of them only.)
    private void Made(long rows)
    {
        if (!_counts) RowGatherer.Check(Interlocked.Add(ref _made, rows), _ordered!.MostRows);
    }

    private IBlockSink Apart()
    {
        if (_ordered is null) return _stage.Sink!.Start(_options);
        PieceGatherer pieces = new(_ordered.Schema, Math.Max(_options.BatchRows, _options.MorselRows), Made, _options.ItemBytes);
        return _passesKept ? Kept(pieces) : pieces;
    }

    // Before a sink of the source's rows, some left out: remembers the blocks kept whole (the sink's columns as a block of the source has them).
    private KeptMorsel Kept(ISelectingBlockSink sink) => new(sink, _input.PassedAt!, _options);

    private Workers Lane()
    {
        Workers lane = new(_stage, _gathered, _options, Apart(), _stop, _common);
        if (lane.Apart is { Partitions: true })
        {
            lane.Appended = () =>
            {
                // Before it outgrows the thread's cache.
                if (lane.Apart is { } full && full.Rows > _options.RowsApart) SetApart(lane, full);
            };
        }
        return lane;
    }

    // A full gathering goes to those combined at the end, and the lane begins another one.
    private void SetApart(Workers lane, IPartialGathering full)
    {
        if (_rowsAlone) GroupHot(lane, full);
        full.Partition();
        IPartialGathering next = _rowsAlone ? _grouping!.RowsAlone() : full.Next();
        next.Begin(lane.Morsel, full);
        lane.Sink = next;
        long held = full.Held;
        Interlocked.Add(ref _rowBytes, RowBytes([full]));
        _full.Add(full);
        held = Interlocked.Add(ref _held, held);
        if (_memory is not null && NoRoom(_memory, held)) Spill(_memory);
        else if (!_rowsAlone && held > Volatile.Read(ref _mostHeld)) Condense();
    }

    // Rows are set aside as they are, but for those of keys that very many have: they go to tables of the lane, which are set aside once they are large.
    private void GroupHot(Workers lane, IPartialGathering full)
    {
        AggregateSink[] ways = _grouping!.Ways;
        lane.Hot ??= new AggregateTable?[ways.Length];
        for (int way = 0; way < ways.Length; way++)
        {
            if (_grouping.Of(full, way) is not PartitionedRows rows) continue;
            if (lane.Hot[way] is { } known && ((IPartialGathering)known).Rows > _options.RowsApart)
            {
                // (Where a partition is large for its many groups, not for one of many rows, these tables would come to hold all of them.)
                if (Volatile.Read(ref _heldHot) * IPartialGathering.BytesOfARow > _memory!.Most / HotShare) continue;
                long taken = TakeHot(lane, way);
                Interlocked.Add(ref _heldHot, taken);
                Interlocked.Add(ref _held, taken);
            }
            rows.Hot = lane.Hot[way] ??= new(ways[way]);
        }
    }

    /// <summary>The part of the memory such tables take at most, once set aside.</summary>
    private const int HotShare = 16;

    private long _heldHot; // by those set aside, in rows

    // Sets a table of these aside. Gives what it holds.
    private long TakeHot(Workers lane, int way)
    {
        AggregateTable table = lane.Hot![way]!;
        lane.Hot[way] = null;
        table.Partition();
        _full.Add(_grouping!.Alone(way, table));
        return table.Held;
    }

    /// <summary>How many times the memory of what is set aside the tables made of it at the end take beside it, all at once.</summary>
    private const double MoreOfGroups = 1.5;

    /// <summary>The same of rows that are to be written anyway: what the threads go on to set aside meanwhile.</summary>
    private const double MoreOfRows = 0.25;

    private long RowBytes(IReadOnlyList<IPartialGathering> parts)
    {
        long bytes = 0;
        for (int way = 0; _memory is not null && way < _grouping!.Ways.Length; way++)
        {
            foreach (IPartialGathering part in parts) bytes += (_grouping.Of(part, way) as PartitionedRows)?.Bytes ?? 0;
        }
        return bytes;
    }

    private bool NoRoom(QueryMemory memory, long held) => _rowsAlone
        ? memory.IsFull(Volatile.Read(ref _rowBytes), MoreOfRows)
        : memory.IsFull(BytesOf(held), MoreOfGroups * _grouping!.Times) || held > 0 && memory.IsFull(held * IPartialGathering.BytesOfARow, (TablesOf(held) * _grouping.Times + (double)memory.Most / MarginShare / IPartialGathering.BytesOfARow) / held);

    // What the tables made at the end of so much set aside hold, at most about: rows not grouped yet are held as less than the groups they may all become. Looked at in some partitions once that has no room.
    private double TablesOf(long held)
    {
        Sample known = _known;
        return known.Made + (double)Math.Max(0, held - known.Held) * PartitionedRows.RowsPerGroup;
    }

    private sealed record Sample(long Held, double Made);

    private volatile Sample _known = new(0, 0); // what was set aside when that was last looked at, and what the tables of it would hold

    /// <summary>The part of the memory left free by that estimate: with less of it, it would be made again for every few rows.</summary>
    private const int MarginShare = 16;

    // What so many groups take: as many bytes as a row of a common size each, or half of all that came to be held since the run began, where that is more: groups of many states, or with long strings, take more.
    private long BytesOf(long held) => Math.Max(held * IPartialGathering.BytesOfARow, (QueryMemory.Used() - _usedBefore) / 2);

    private readonly long _usedBefore = QueryMemory.Used();

    // There is no room for what is set aside and what is made of it: tables of the same groups become one where that helps, and else they are the last ones, and the rows set aside go to a file, and so
    // do all that come. The other threads go on meanwhile, as long as there is any room.
    private void Spill(QueryMemory memory)
    {
        if (!_merging.TryEnter())
        {
            if (!memory.IsFull(Volatile.Read(ref _rowBytes), 0)) return;
            _merging.Enter(); // for a thread that is at work
        }
        List<IPartialGathering> parts = [];
        try
        {
            if (!NoRoom(memory, Volatile.Read(ref _held))) return;
            while (_full.TryTake(out IPartialGathering? part)) parts.Add(part);
            if (parts.Count == 0) return;
            if (!_rowsAlone)
            {
                long before = parts.Sum(static p => p.Held), bytes = RowBytes(parts);
                double left = parts[0].ShareLeft(parts, _stop);
                _known = new(before, before * left);
                if (!NoRoom(memory, Volatile.Read(ref _held))) return;
                if (parts.Count > 1 && left <= MostLeft && Condensed(ref parts, memory) is var condensed and not false)
                {
                    if (condensed is null) return;
                    long after = parts.Sum(static p => p.Held);
                    _known = new(after, after);
                    Volatile.Write(ref _mostHeld, after + Math.Max(_options.MostApart, after));
                    Interlocked.Add(ref _held, after - before);
                    Interlocked.Add(ref _rowBytes, -bytes);
                    if (!NoRoom(memory, Volatile.Read(ref _held))) return;
                }
                _rowsAlone = true;
            }
            Write(parts, memory);
        }
        finally
        {
            foreach (IPartialGathering part in parts) _full.Add(part);
            _merging.Exit();
        }
    }

    // Makes one of what parts have of the same groups. Null: no one wants them; false: there is no room for that, and they are as they were (the threads that go on meanwhile keep some of it).
    private bool? Condensed(ref List<IPartialGathering> parts, QueryMemory? memory)
    {
        using var limited = NativeMemoryLedger.Limit(memory is null ? NativeMemoryLedger.ThreadLimit : memory.Most + (memory.End - memory.Most) / 2);
        try
        {
            if (parts[0].Condense(parts, _options.Workers, _stop) is not { } condensed) return null;
            parts = [.. condensed];
            return true;
        }
        catch (MemoryLimitException) when (memory is not null)
        {
            return false;
        }
    }

    // Writes the rows among some parts, and leaves the rest of those.
    private void Write(List<IPartialGathering> parts, QueryMemory memory)
    {
        AggregateSink[] ways = _grouping!.Ways;
        for (int way = 0; way < ways.Length; way++)
        {
            (IPartialGathering Part, PartitionedRows Rows)[] set = [.. parts.Select(p => (p, (_grouping.Of(p, way) as PartitionedRows)!)).Where(static p => p.Item2 is not null)];
            if (set.Length == 0) continue;
            _spilled ??= Files(memory);
            _spilled[way].Write([.. set.Select(static p => p.Rows)], _options.Workers);
            if (memory.Watch is { } watch)
            {
                Interlocked.Increment(ref watch.Grouped);
                Interlocked.Add(ref watch.GroupedRows, set.Sum(static p => (long)p.Rows.Starts[^1]));
            }
            foreach (var (part, written) in set)
            {
                if (!_grouping.Take(part, way)) parts.Remove(part);
                Interlocked.Add(ref _held, -written.Held);
                Interlocked.Add(ref _rowBytes, -written.Bytes);
                written.Dispose();
            }
        }
    }

    private PartitionedRuns[] Files(QueryMemory memory) => [.. _grouping!.Ways.Select(w => new PartitionedRuns(PartitionedRows.WrittenSchema(w), memory))];

    // The share left of what is set aside from which on it is not worth merging before the end.
    private const double MostLeft = 0.5;

    // Much is set aside: what of it is of the same groups becomes one, so that memory follows the groups and not the rows. The other
    // threads go on meanwhile, until they are far ahead.
    private void Condense()
    {
        if (!_merging.TryEnter())
        {
            if (Volatile.Read(ref _held) <= 2 * Volatile.Read(ref _mostHeld)) return;
            _merging.Enter(); // for a thread that is at work
        }
        List<IPartialGathering> parts = [];
        try
        {
            if (Volatile.Read(ref _held) <= _mostHeld) return;
            while (_full.TryTake(out IPartialGathering? part)) parts.Add(part);
            if (parts.Count == 0) return;
            long before = parts.Sum(static p => p.Held), bytes = RowBytes(parts);
            // Where that would leave most of it the rows are merged at the end alone; looked at again when as much again has come, for there may be no end of new groups' rows
            // and one of the groups.
            double left = parts[0].ShareLeft(parts, _stop);
            if (left > MostLeft)
            {
                _known = new(before, before * left);
                Volatile.Write(ref _mostHeld, 2 * before);
                return;
            }
            switch (Condensed(ref parts, _memory))
            {
                case null: return;
                case false:
                    Volatile.Write(ref _mostHeld, 2 * before);
                    return;
            }
            long after = parts.Sum(static p => p.Held);
            _known = new(after, after);
            // Next when as much again has come: each row is then merged a few times at most.
            Volatile.Write(ref _mostHeld, after + Math.Max(_options.MostApart, after));
            Interlocked.Add(ref _held, after - before);
            Interlocked.Add(ref _rowBytes, -bytes);
        }
        finally
        {
            foreach (IPartialGathering part in parts) _full.Add(part);
            _merging.Exit();
        }
    }

    // What a lane gathered goes to what is merged already, so that the threads together hold little more than one would.
    private void Merge(Workers lane)
    {
        lock (_merging)
        {
            if (_gathering is null)
            {
                _gathering = lane.Apart!;
                lane.Sink = Apart();
            }
            else
            {
                ((IPartialGathering)_gathering).Merge(lane.Apart!);
            }
        }
    }

    /// <summary>What the stage gathered, once <see cref="StepAsync"/> found its end.</summary>
    public IRowBlocks Finish(CancellationToken cancellationToken)
    {
        StopFlag stop = _enough ? new() : _stop; // (that the threads were stopped is no word on what they gathered)
        using CancellationTokenRegistration stopping = stop.On(cancellationToken);
        using var limited = NativeMemoryLedger.Limit(_options.MostHeld);
        if (_workers is null && _ordered is null)
        {
            if (!Combined(cancellationToken, [.. _lanes.Select(static l => l.Apart!)])) MergeLanes();
        }
        else if (!_full.IsEmpty || _spilled is not null) Combined(cancellationToken, [(IPartialGathering)_gathering!]);
        if (_groups is { } groups)
        {
            _groups = null;
            return groups.Given(InOrder, _options, stop);
        }
        _gathering ??= _stage.Sink!.Start(_options); // there was no row
        IRowBlocks rows = _gathering.Finish(_options.Workers, stop) ?? throw new OperationCanceledException(cancellationToken);
        _gathering = null;
        return rows;
    }

    private SpilledGroups? _groups; // where some rows are in a file: all there are

    // Many rows in all: by partitions.
    private bool Combined(CancellationToken cancellationToken, IPartialGathering[] rest)
    {
        foreach (Workers lane in _workers is null ? [.. _lanes] : (Workers[])[_workers])
        {
            for (int way = 0; way < lane.Hot?.Length; way++)
            {
                if (lane.Hot[way] is not null) TakeHot(lane, way);
            }
        }
        if (_rowsAlone) _spilled ??= Files(_memory!); // there is no room for all groups at once, whether or not a row was written
        if (rest is not [{ Partitions: true }, ..] || _spilled is null && _full.IsEmpty && rest.Sum(static r => (long)r.Rows) <= _options.RowsApart) return false;
        WorkGroup.For(0, rest.Length, _options.Workers, r => rest[r].Partition());
        if (_spilled is not null)
        {
            List<IPartialGathering> parts = [.. _full, .. rest];
            // The groups are made of half of the memory: rows still held may be in the way.
            if (_memory!.Room < _memory.Most / 2) Write(parts, _memory);
            _groups = _grouping!.Spilled(_spilled, parts, _memory, _options.Workers);
            _full.Clear();
            (_spilled, _gathering) = (null, null);
            while (_lanes.TryTake(out Workers? lane)) lane.Dispose(); // what they gathered is in it
            return true;
        }
        IGathering whole = rest[0].Combine([.. _full, .. rest], _options.Workers, _stop) ?? throw new OperationCanceledException(cancellationToken);
        _full.Clear();
        _gathering = whole;
        return true;
    }

    // Two and two side by side, then two and two of those: with many groups in each lane the merging is most of the work.
    private void MergeLanes()
    {
        if (_gathering is null && _lanes.TryPeek(out Workers? first)) Merge(first);
        IPartialGathering[] parts = [.. _gathering is IPartialGathering merged ? [merged] : (IPartialGathering[])[], .. _lanes.Select(static l => l.Apart!)];
        for (int apart = 1; apart < parts.Length; apart *= 2)
        {
            int pairs = (parts.Length - apart + 2 * apart - 1) / (2 * apart), distance = apart;
            WorkGroup.For(0, pairs, _options.Workers, p => parts[2 * distance * p].Merge(parts[2 * distance * p + distance]));
        }
    }

    public void Dispose()
    {
        _stop.Set();
        _ahead?.Dispose(); // no thread is at work after it
        _passed?.Rows.Release();
        _passed = null;
        foreach (Morsel morsel in _group) morsel.Rows.Release();
        _group.Clear();
        foreach (Workers lane in _lanes) Free(lane);
        _lanes.Clear();
        foreach (IPartialGathering full in _full) full.Dispose();
        _full.Clear();
        foreach (PartitionedRuns runs in _spilled ?? []) runs.Dispose();
        _groups?.Dispose();
        _common.Dispose();
        _workers?.Dispose();
        _workers?.Kept?.Dispose();
        _gathering?.Dispose();
        _gathering = null;
        _stage.Sink?.Dispose();
        _input.Dispose();
    }
}

/// <summary>Tells the threads at work that no one wants their rows any more.</summary>
internal sealed class StopFlag
{
    private volatile bool _set;

    public bool IsSet => _set;

    public void Set() => _set = true;

    /// <summary>Sets it when the token is cancelled, until what is returned is disposed.</summary>
    public CancellationTokenRegistration On(CancellationToken cancellationToken) => cancellationToken.UnsafeRegister(static stop => ((StopFlag)stop!).Set(), this);
}
