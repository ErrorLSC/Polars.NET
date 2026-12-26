using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.ExceptionServices;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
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
    private long _morsels;
    private long _made; // rows in pieces of theirs, by all threads
    private readonly SharedRows?[] _gathered;
    private readonly bool _passes; // the rows are a source's as they come
    private readonly bool _passesKept; // the rows are a source's, some left out: a morsel kept whole is handed on as it lies
    private readonly KeptMorsel? _kept; // the one thread's, before what takes its rows
    private Morsel? _passed; // rows to hand on as they are, once those the threads are at work on, which come before, are
    private readonly ByteBudget? _side; // counts what the threads hold ahead of an entry these rows are an input of
    private double _pieceBytes; // the bytes of a morsel's pieces for each of its rows, as the last one done had them

    private readonly List<Morsel> _group = []; // morsels of few rows read and not yet given to a thread: one item of work together
    private int _groupRows;

    // The most morsels of an item: each is a batch held with all its objects until the item is done, and what the threads hold
    // at once the collector walks through.
    private const int GroupMost = 32;

    // A morsel waits for others where it has fewer rows than this part of what a thread is given at a time.
    private const int GroupFrom = 8;

    // A morsel that took longer to read waits for no other: its source has no batches at hand (one read from memory takes a
    // hundredth of it), and the next would take as long.
    private static readonly TimeSpan GroupRead = TimeSpan.FromMicroseconds(100);

    /// <summary>What a thread made of the morsels it was given: its batches where they are handed on in order (null: gathered apart), which of them are a morsel as it lies in the source's memory (null: none), and the bytes they are counted as while they wait.</summary>
    private readonly record struct Pieces(List<RecordBatch>? Batches, List<bool>? Passed, long Bytes);

    /// <param name="stage">The stage.</param>
    /// <param name="gathered">What the stages before gathered, by number: those it reads are there.</param>
    /// <param name="result">Takes the rows of a stage that gathers none.</param>
    /// <param name="options">How to work.</param>
    /// <param name="feeds">Whether its rows are an input of a stage's entry (a join that merges them, a grouping done as they come): whoever reads them has work of its own: it runs the piece it waits for where no thread has begun it, and no later one.</param>
    /// <param name="ahead">
    /// Counts and bounds what the threads hold ahead of such an entry: a morsel is counted as its rows by what a row of the last one
    /// done came to from when it is begun, as its pieces once they are made, and no more once the entry has them (which then counts
    /// the batches it makes of them). None is begun while more is held than it allows, but for the one the reader waits for. Null:
    /// no one counts.
    /// </param>
    public StageRun(Stage stage, SharedRows?[] gathered, IOrderedSink result, EngineOptions options, bool feeds = false, ByteBudget? ahead = null)
    {
        _side = ahead;
        stage = stage with { Sink = stage.Sink?.ForRun() };
        _passes = stage.Passes;
        _passesKept = stage.PassesKept;
        (_stage, _options, _gathered, _input) = (stage, options, gathered, new(stage, gathered, options, _passes || _passesKept ? result.Schema : null, _passesKept ? options.PassRows : Math.Min(options.PassRows, options.BatchRows / 2)));
        // A limit counts rows in order, and a few rows, and what joins make of them, are not worth a thread.
        bool alone = options.Workers == 1 || stage.Sink is { OneThread: true } || stage.Pipelines.Any(static p => p.Limits.Length > 0)
            || stage.Pipelines.All(static p => p.Source is null && p.Entry is null) && stage.Pipelines.Index().Where(static p => p.Item.Reads >= 0).Sum(p => gathered[p.Item.Reads]!.Count * _input.FanOut(p.Index)) <= options.BlockRows;
        if (alone || stage.Sink is { Merges: false }) _gathering = stage.Sink?.Start();
        _ordered = stage.Sink is null ? result : _gathering as IOrderedSink;
        if (alone) (_gathering as IPartialGathering)?.Begin(0);
        _most = options.RowsApart;
        _mostHeld = options.MostApart;
        if (alone)
        {
            if (_passesKept) _kept = Kept(_ordered!);
            _workers = new(stage, gathered, options, (IBlockSink?)_kept ?? (IBlockSink?)_gathering ?? _ordered!, _stop);
            if (_gathering is IPartialGathering { Partitions: true }) _workers.Appended = Look;
        }
        else _ahead = new(feeds ? options.Workers : 2 * options.Workers, options.Workers, help: !feeds, opened: stage.Sink is not null, dropped: Drop);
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
        if (_stop.IsSet) throw new OperationCanceledException(cancellationToken);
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
        if (await _input.NextAsync(_passes || _passesKept ? _options.MorselRows : _options.BlockRows, Spread, workers, idle: true, async, cancellationToken).ConfigureAwait(false) is not { } block) return false;
        try
        {
            if (_passes && block.Rows.Passed is not null) Pass(block);
            else
            {
                _kept?.Begin(block);
                for (int done = 0; done < block.Length && !_stop.IsSet; done += _options.BlockRows)
                {
                    int rows = Math.Min(_options.BlockRows, block.Length - done);
                    _kept?.Block(block.Start + done, rows);
                    workers.Run(block, done, rows);
                }
                // Every row kept: the morsel as it lies. (Of one left before its end no one wants the rows remembered either.)
                if (!_stop.IsSet && _kept?.End() == true) Pass(block);
            }
        }
        finally
        {
            block.Rows.Release();
        }
        cancellationToken.ThrowIfCancellationRequested();
        return true;
    }

    // One thread's gathering took rows. Once full it goes on with one that shrinks, for there is no other thread to work on another part.
    private void Look()
    {
        if (_gathering is not IPartialGathering full || full.Rows <= _most) return;
        if (full.Shrinks)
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
        // (Whatever is held, the morsel the reader waits for is begun: with none at work the loop's end is the rows' end.)
        while (_more && _ahead!.HasRoom && _passed is null && (_side is null || _ahead.Count == 0 || _side.HasRoom))
        {
            Morsel? next = null;
            long asked = Stopwatch.GetTimestamp();
            try
            {
                next = await _input.NextAsync(_options.MorselRows, 1, null, idle: _ahead.Count == 0 && _group.Count == 0, async, cancellationToken).ConfigureAwait(false);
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
                if (_group.Count > 0 && (_groupRows + morsel.Length > _input.Most || morsel.Pipeline != _group[0].Pipeline)) Fork();
                _group.Add(morsel);
                _groupRows += morsel.Length;
                // (What a stage before gathered, or an entry makes as it is asked, comes cut as it is to be worked on; and a morsel
                // of an eighth of the rows a thread is given or more is worth a thread of its own at once: a file's row groups are
                // such, and each takes the reader long enough that one held back for the next would lie idle.)
                if (_groupRows >= _input.Most || _group.Count >= GroupMost || _morsels == 0 || morsel.Length >= _input.Most / GroupFrom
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
                    if (made.Passed?[p] == true) _ordered!.AppendPassed(pieces[p]);
                    else _ordered!.Append(pieces[p]);
                }
                catch
                {
                    foreach (RecordBatch left in pieces.Skip(p + 1)) left.Dispose();
                    throw;
                }
            }
        }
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
        long first = _morsels, rows = _groupRows;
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
                lane.Morsel = first + m;
                (lane.Sink as IPartialGathering)?.Begin(first + m);
                KeptMorsel? kept = lane.Sink as KeptMorsel;
                kept?.Begin(morsel);
                for (int done = 0; done < morsel.Length && !_stop.IsSet; done += _options.BlockRows)
                {
                    int length = Math.Min(_options.BlockRows, morsel.Length - done);
                    kept?.Block(morsel.Start + done, length);
                    lane.Run(morsel, done, length);
                }
                // Every row kept: the morsel as it lies in the source's memory, of which nothing was copied. (Of a morsel left before
                // its end no one wants the rows remembered.)
                if (!_stop.IsSet && kept?.End() == true) Whole(morsel);
                else if (lane.Sink is IPartialGathering { Partitions: false } apart && apart.Rows > _options.RowsApart) Merge(lane);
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
        catch
        {
            pieces?.ForEach(static p => p.Dispose()); // no one takes them
            if (lane is not null) Free(lane); // it holds a part of these rows
            throw;
        }
        finally
        {
            if (!counted) _side?.Give(expected);
            foreach (Morsel morsel in morsels) morsel.Rows.Release();
        }

        // What the lane gathered of the morsels so far, as pieces of their own.
        void Gathered()
        {
            if (lane is null || ((lane.Sink as KeptMorsel)?.Sink ?? lane.Sink) is not PieceGatherer rows) return;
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
        ((lane.Sink as KeptMorsel)?.Sink as IDisposable)?.Dispose();
        (lane.Sink as IDisposable)?.Dispose();
    }

    // The threads' rows on their way to what gathers them all: refused as soon as there are too many, not once they are there.
    private void Made(long rows) => RowGatherer.Check(Interlocked.Add(ref _made, rows), _ordered!.MostRows);

    private IBlockSink Apart()
    {
        if (_ordered is null) return _stage.Sink!.Start();
        PieceGatherer pieces = new(_ordered.Schema, Math.Max(_options.BatchRows, _options.MorselRows), Made, _options.ItemBytes);
        return _passesKept ? Kept(pieces) : pieces;
    }

    // Before a sink of the source's rows, some left out: remembers the blocks kept whole (the sink's columns as a block of the source has them).
    private KeptMorsel Kept(ISelectingBlockSink sink)
    {
        Pipeline only = _stage.Pipelines[0];
        return new(sink, [.. only.Output.Select(only.GivenAt)], _options.BlockRows, _options.PassRows);
    }

    private Workers Lane()
    {
        Workers lane = new(_stage, _gathered, _options, Apart(), _stop, _common);
        if (lane.Sink is IPartialGathering { Partitions: true })
        {
            lane.Appended = () =>
            {
                // Before it outgrows the thread's cache.
                if (lane.Sink is IPartialGathering full && full.Rows > _options.RowsApart) SetApart(lane, full);
            };
        }
        return lane;
    }

    // A full gathering goes to those combined at the end, and the lane begins another one.
    private void SetApart(Workers lane, IPartialGathering full)
    {
        full.Partition();
        IPartialGathering next = full.Next();
        next.Begin(lane.Morsel, full);
        lane.Sink = next;
        long held = full.Held;
        _full.Add(full);
        if (Interlocked.Add(ref _held, held) > Volatile.Read(ref _mostHeld)) Condense();
    }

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
            long before = parts.Sum(static p => p.Held);
            if (parts[0].Condense(parts, _options.Workers, _stop) is not { } condensed) return; // no one wants them
            parts = [.. condensed];
            long after = parts.Sum(static p => p.Held);
            // Next when as much again has come: each row is then merged a few times at most.
            Volatile.Write(ref _mostHeld, after + Math.Max(_options.MostApart, after));
            Interlocked.Add(ref _held, after - before);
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
                _gathering = (IGathering)lane.Sink;
                lane.Sink = Apart();
            }
            else
            {
                ((IPartialGathering)_gathering).Merge((IPartialGathering)lane.Sink);
            }
        }
    }

    /// <summary>What the stage gathered, once <see cref="StepAsync"/> found its end.</summary>
    public IRowBlocks Finish(CancellationToken cancellationToken)
    {
        using CancellationTokenRegistration stopping = _stop.On(cancellationToken);
        if (_workers is null && _ordered is null)
        {
            if (!Combined(cancellationToken, [.. _lanes.Select(static l => (IPartialGathering)l.Sink)])) MergeLanes();
        }
        else if (!_full.IsEmpty) Combined(cancellationToken, [(IPartialGathering)_gathering!]);
        _gathering ??= _stage.Sink!.Start(); // there was no row
        IRowBlocks rows = _gathering.Finish(_options.Workers, _stop) ?? throw new OperationCanceledException(cancellationToken);
        _gathering = null;
        return rows;
    }

    // Many rows in all: by partitions.
    private bool Combined(CancellationToken cancellationToken, IPartialGathering[] rest)
    {
        if (rest is not [{ Partitions: true }, ..] || _full.IsEmpty && rest.Sum(static r => (long)r.Rows) <= _options.RowsApart) return false;
        WorkGroup.For(0, rest.Length, _options.Workers, r => rest[r].Partition());
        IGathering whole = rest[0].Combine([.. _full, .. rest], _options.Workers, _stop) ?? throw new OperationCanceledException(cancellationToken);
        _full.Clear();
        _gathering = whole;
        return true;
    }

    // Two and two side by side, then two and two of those: with many groups in each lane the merging is most of the work.
    private void MergeLanes()
    {
        if (_gathering is null && _lanes.TryPeek(out Workers? first)) Merge(first);
        IPartialGathering[] parts = [.. _gathering is IPartialGathering merged ? [merged] : (IPartialGathering[])[], .. _lanes.Select(static l => (IPartialGathering)l.Sink)];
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
        _common.Dispose();
        _workers?.Dispose();
        _kept?.Dispose();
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
