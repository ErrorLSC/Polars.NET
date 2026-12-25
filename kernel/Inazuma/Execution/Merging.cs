using System.Numerics;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Joining;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// A join done by merging two inputs whose rows come in the order of its keys: each side is stages of its own, run as the merge
/// needs its rows and never held whole. The pipeline that reads the join enters its stage with the rows the merge pairs.
/// </summary>
/// <param name="Left">The stages that give the left side's rows.</param>
/// <param name="LeftSchema">Their columns: those read of the side and its keys, each once.</param>
/// <param name="Right">The same of the right side.</param>
/// <param name="RightSchema">Its columns.</param>
/// <param name="LeftKeys">Where the keys lie among the left side's columns, in the order merged by.</param>
/// <param name="RightKeys">The same of the right side.</param>
/// <param name="Names">The columns the keys are, as the plan names them on each side.</param>
/// <param name="Order">How each key is sorted, on both sides.</param>
/// <param name="Kind">Which rows the join gives.</param>
/// <param name="NullsEqual">Whether a null key matches a null one.</param>
/// <param name="Columns">For each column the reading pipeline has, in its order: the side it is of, and its place among that side's.</param>
/// <param name="ChecksLeft">The table whose said order the left side's leans on, where it has that checked (<see cref="IBatchSource.ChecksOrder"/>): the keys are then checked as they are read. Null: they are trusted.</param>
/// <param name="ChecksRight">The same of the right side.</param>
internal sealed record MergeJoin(Stage[] Left, Schema LeftSchema, Stage[] Right, Schema RightSchema, int[] LeftKeys, int[] RightKeys, (string Left, string Right)[] Names, SortKey[] Order, MergeKind Kind, bool NullsEqual,
    (bool Right, int Column)[] Columns, string? ChecksLeft, string? ChecksRight) : StageEntry
{
    public override IStageEntry Start(EngineOptions options) => new MergedRows(this, options);
}

/// <summary>
/// One run of a <see cref="MergeJoin"/>: the rows of the join, a run of pairs at a time (left row, right row), each of one batch
/// of the left side and one of the right (<c>Sazanami/Joining</c>'s <c>MergePairs</c>); whoever reads a run of pairs takes the
/// columns it needs by them, on its own thread.
/// </summary>
/// <remarks>
/// <para>
/// The thread that reads the pairs reads both sides too, and makes of each left batch an item: the batch and the right batches its
/// rows can have a match in, which the end rows of the batches tell (a right batch whose last row sorts before the first left row is
/// behind every left row to come; one whose last row sorts after the last left row is the last one needed). Any thread pairs an
/// item, forwards through the batches it holds, and the items' pairs are taken in the order of the left rows
/// (<see cref="OrderedQueue{T}"/>, <see cref="EngineOptions.MergeAhead"/> items ahead). Each left row is in one item, with every
/// right row of its key, so nothing of two threads is ever put together.
/// </para>
/// <para>
/// A left batch is no item where its right batches hold more than the bytes that may be held ahead
/// (<see cref="EngineOptions.AheadBytes"/>) before one ends behind it, or where rows of one key fill whole right batches after the
/// one they begin in that hold more than one thread's share of those bytes (an item would copy them together, and so would each
/// item beside it): the reading thread pairs it alone once the items before it are taken, reading the right side on as it goes, the
/// rows of one key copied together where they go on over the end of a batch, and items begin again once no such rows are at hand.
/// With one thread that is given no number of items ahead there are none at all. So what is held follows the threads and the bytes
/// ahead, and the rows of one key of the right side, never the rows of a table.
/// </para>
/// <para>
/// Where the order a side is said to have is false and trusted, the end rows tell wrong and a first right row is found wrong
/// (<see cref="MergeKeys.Reach"/>, the one search here): the pairs are then other wrong pairs than one thread alone makes, and no
/// more than that: no row outside a batch is read, and every item ends.
/// </para>
/// </remarks>
internal sealed class MergedRows : IStageEntry
{
    private readonly MergeJoin _join;
    private readonly EngineOptions _options;
    private readonly IBatchStream _left, _right;
    private readonly MergePairs _pairs;
    private readonly OrderCheck? _checkLeft, _checkRight;
    private readonly OrderedQueue<Paired?>? _ahead; // the items at work; null: one thread pairs, without any
    private readonly ByteBudget? _budget; // what the batches and pairs of the items may hold; null without items
    private readonly StopFlag _stop = new();
    private readonly List<Window> _window = []; // the right batches read that are not behind every left row to come, in their order: the reading thread's
    private readonly Queue<Chunk> _ready = new(); // pairs to hand on, before all others
    private readonly Pairing _live; // the reading thread's own: of the left batches that are no items
    private bool _living; // the left batch at hand is the reading thread's, and so are those after it until items begin again
    private Pairing? _rest; // an item that made as many pairs as it may ahead: the reading thread goes on with it, as they are read
    private Held? _wide; // a left batch that is no item, to be paired once the items before it are taken
    private bool _leftEnded, _rightEnded, _ended;
    private ExceptionDispatchInfo? _leftFailure, _rightFailure; // what a side's read failed with: every later read of it fails with that
    private ExceptionDispatchInfo? _failed; // met while reading ahead: thrown once the items of the rows before it are taken

    public MergedRows(MergeJoin join, EngineOptions options)
    {
        (_join, _options) = (join, options);
        _pairs = new(join.Order, join.Kind, join.NullsEqual);
        _live = new(this, new Live(this));
        _living = options.Workers == 1 && options.MergeAhead == 0;
        if (!_living)
        {
            _budget = new(options.AheadBytes);
            if (options.Merging is { } watch) watch.Bytes = _budget;
            // The reading thread has the sides to read and the pairs' reader to serve: it pairs the item it waits for where no thread
            // has begun it, and no later one.
            _ahead = new(options.MergeAhead > 0 ? options.MergeAhead : options.Workers, options.Workers, help: false, opened: false, dropped: static pairs => pairs?.Dispose());
        }
        try
        {
            // Each side's stream has a count of its own for what its threads hold ahead of the merge.
            ByteBudget? ofLeft = ResultStream.Ahead(_budget), ofRight = ResultStream.Ahead(_budget);
            if (options.Merging is { } sides) (sides.Left, sides.Right) = (ofLeft, ofRight);
            _left = new ResultStream(join.Left, join.LeftSchema, options, feeds: true, ofLeft);
            _right = new ResultStream(join.Right, join.RightSchema, options, feeds: true, ofRight);
            _checkLeft = join.ChecksLeft is null ? null : new(join.Order);
            _checkRight = join.ChecksRight is null ? null : new(join.Order);
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    /// <summary>The rows that left rows by right rows are handed on as at a time, about: more left rows of the key are the next ones.</summary>
    private const int MostRows = 1 << 30;

    /// <summary>
    /// How many of <paramref name="leftRows"/> left rows of a key are handed on at once with its <paramref name="run"/> right rows:
    /// as many as make about <see cref="MostRows"/> rows, one at least (a run of more rows than that is taken a left row at a time:
    /// the rows of a batch are numbered by an int, and so are a left row's with them).
    /// </summary>
    internal static int LeftRowsTaken(int leftRows, int run) => Math.Max(1, Math.Min(leftRows, MostRows / run));

    /// <summary>The next pairs, as rows to read by blocks, held for the caller (<see cref="SharedRows.Release"/>); null at the end.</summary>
    /// <exception cref="InvalidDataException">A side whose order is checked gave rows that do not come in it.</exception>
    public async ValueTask<SharedRows?> NextAsync(bool async, CancellationToken cancellationToken)
    {
        using CancellationTokenRegistration stopping = cancellationToken.UnsafeRegister(static stop => ((StopFlag)stop!).Set(), _stop);
        while (true)
        {
            if (_ready.TryDequeue(out Chunk? made)) return new(made, made.Rows);
            if (_ended)
            {
                _failed?.Throw();
                return null;
            }
            if (_rest is not null)
            {
                // Its batches are held: no read waits.
                if (await _rest.NextAsync(async, cancellationToken).ConfigureAwait(false) is { } more) return new(more, more.Rows);
                _rest.Dispose();
                _rest = null;
                continue;
            }
            if (_living)
            {
                if (_live.HasLeft && await _live.NextAsync(async, cancellationToken).ConfigureAwait(false) is { } chunk) return new(chunk, chunk.Rows);
                // The left batch is done (with the pairs given last, or with none more). Without right rows only rows that need no match are left.
                if (_live.Over) _ended = true;
                else if (_ahead is not null && _live.Clean)
                {
                    // No rows of one key are at hand: the right batch it stands in is the first of the window again, from that row on.
                    if (_live.GiveBack() is var (batch, from)) _window.Insert(0, new(batch, from, false));
                    _living = false;
                }
                else if (await ReadAsync(left: true, async, cancellationToken).ConfigureAwait(false) is { } next) _live.Begin(next);
                else _ended = true;
                continue;
            }
            // One item at least, whatever is held: the pairs' reader is whom the budget waits for.
            while (!_leftEnded && _wide is null && _ahead!.HasRoom && (_ahead.Count == 0 || _budget!.HasRoom)) await CutAsync(async, cancellationToken).ConfigureAwait(false);
            if (_ahead!.Count > 0)
            {
                Paired? pairs = await _ahead.TakeAsync(async).ConfigureAwait(false);
                if (pairs is null || _stop.IsSet)
                {
                    pairs?.Dispose();
                    throw new OperationCanceledException(cancellationToken);
                }
                foreach (Chunk chunk in pairs.Chunks) _ready.Enqueue(chunk);
                _rest = pairs.Rest;
                continue;
            }
            if (_wide is not null)
            {
                _live.Begin(_wide);
                (_wide, _living) = (null, true);
                continue;
            }
            _ended = true;
        }
    }

    // Reads a left batch and the right batches its rows can have a match in: an item, or the reading thread's own.
    private async ValueTask CutAsync(bool async, CancellationToken cancellationToken)
    {
        Held? left = null;
        try
        {
            if ((left = await ReadAsync(left: true, async, cancellationToken).ConfigureAwait(false)) is null)
            {
                _leftEnded = true;
                return;
            }
            // Behind every left row to come: the right batches whose last row sorts before the first of this one.
            while (_window.Count > 0 && Sign(_window[0].Batch, _window[0].Batch.Rows - 1, left, 0) < 0)
            {
                _window[0].Batch.Release();
                _window.RemoveAt(0);
            }
            // Up to the first one that ends behind the last left row: no row after it has a match here.
            bool closed = _window.Count > 0 && Sign(_window[^1].Batch, _window[^1].Batch.Rows - 1, left, left.Rows - 1) > 0, wide = false;
            while (!closed && !_rightEnded)
            {
                long held = 0;
                foreach (Window right in _window) held += right.Batch.Bytes;
                if (held >= _budget!.Max)
                {
                    wide = true;
                    break;
                }
                if (await ReadAsync(left: false, async, cancellationToken).ConfigureAwait(false) is not { } next)
                {
                    _rightEnded = true;
                    break;
                }
                if (_window.Count == 0 && Sign(next, next.Rows - 1, left, 0) < 0)
                {
                    next.Release();
                    continue;
                }
                // All of one key, that of the row above it: whoever pairs with these rows copies them all, and those above.
                bool goesOn = _window is [.., var above] && next.Keys.Ties(0, above.Batch.Keys, above.Batch.Rows - 1) && next.Keys.Ties(next.Rows - 1, next.Keys, 0);
                _window.Add(new(next, 0, goesOn));
                closed = Sign(next, next.Rows - 1, left, left.Rows - 1) > 0;
            }
            int count = _window.Count;
            // The one that ends behind the last left row may begin behind it too. (Its first row is one of its rows whatever a search
            // among rows out of order came to.)
            if (closed && _window[^1] is var last && Sign(last.Batch, Math.Min(last.From, last.Batch.Rows - 1), left, left.Rows - 1) > 0) count--;
            // Rows of one key over whole batches: an item copies them together with those above, as each one beside it does that meets
            // them (where the join gives right rows: else one right row of a key decides, and none is copied).
            long copied = 0;
            for (int w = 1; w < count && _pairs.HasRights; w++)
            {
                if (_window[w].GoesOn) copied += _window[w - 1].Batch.Bytes + _window[w].Batch.Bytes;
            }
            wide |= copied > _budget!.Max / _options.Workers;
            if (wide)
            {
                (_wide, left) = (left, null);
                if (_options.Merging is { } watched) Interlocked.Increment(ref watched.Alone);
                return;
            }
            if (count == 0 && _join.Kind is MergeKind.Inner or MergeKind.Semi)
            {
                // No right row for these: and for none to come, once that side has ended.
                if (_rightEnded && _window.Count == 0) _leftEnded = true;
                Release(ref left);
                return;
            }
            // The rows before the first that does not sort before the first left row are behind every left row to come as well.
            if (count > 0)
            {
                Window first = _window[0];
                _window[0] = first with { From = first.Batch.Keys.Reach(first.From, left.Keys, 0, _join.Order) };
            }
            Window[] rights = [.. _window.Take(count)];
            long most = left.Rows;
            foreach (Window right in rights)
            {
                right.Batch.Hold();
                most += right.Batch.Rows - right.From;
            }
            Pairing item = new(this, new Listed(rights));
            item.Begin(left);
            left = null;
            if (_options.Merging is { } watch) Interlocked.Increment(ref watch.Items);
            _ahead!.Fork(() => Run(item, most));
        }
        catch (Exception e) when (e is not OperationCanceledException && !cancellationToken.IsCancellationRequested)
        {
            // The rows before it come first, or their failure; the left batch at hand, whose right rows are not all read, never.
            Release(ref left);
            _failed = ExceptionDispatchInfo.Capture(e);
            _leftEnded = true;
        }
        catch
        {
            Release(ref left);
            throw;
        }

        int Sign(Held right, int row, Held ofLeft, int leftRow) => right.Keys.Compare(row, ofLeft.Keys, leftRow, _join.Order);
    }

    // On any thread: the pairs of an item, up to `most` of them and the run they end in; null when no one wants them any more.
    private Paired? Run(Pairing item, long most)
    {
        List<Chunk> chunks = [];
        bool kept = false;
        try
        {
            if (_stop.IsSet) return null;
            _options.Merging?.Item?.Invoke();
            long pairs = 0;
            // Its batches are held: no read waits.
            while (DualMode.Sync(item.NextAsync(async: false, CancellationToken.None)) is { } chunk)
            {
                chunks.Add(chunk);
                if (_stop.IsSet)
                {
                    Free(chunks);
                    return null;
                }
                // More pairs written than rows: of many left rows with many right ones each. The rest is made as it is read. (Rows by
                // rows whose pairs are not written hold nothing, and do not count.)
                if ((pairs += chunk.Written) >= most && item.HasLeft)
                {
                    if (_options.Merging is { } watch) Interlocked.Increment(ref watch.Continued);
                    kept = true;
                    return new(chunks, item);
                }
            }
            return new(chunks, null);
        }
        catch
        {
            Free(chunks);
            throw;
        }
        finally
        {
            if (!kept) item.Dispose();
        }

        static void Free(List<Chunk> chunks)
        {
            foreach (Chunk chunk in chunks) chunk.Dispose();
            chunks.Clear();
        }
    }

    // The next batch of a side that has rows, its keys checked to come in order where the side's source asks for that. A side that
    // failed fails ever after: no batch is read past one that was not given.
    private async ValueTask<Held?> ReadAsync(bool left, bool async, CancellationToken cancellationToken)
    {
        (left ? _leftFailure : _rightFailure)?.Throw();
        IBatchStream side = left ? _left : _right;
        int[] keys = left ? _join.LeftKeys : _join.RightKeys;
        OrderCheck? check = left ? _checkLeft : _checkRight;
        try
        {
            while (await side.ReadAsync(async, cancellationToken).ConfigureAwait(false) is { } batch)
            {
                if (batch.Length == 0)
                {
                    batch.Dispose();
                    continue;
                }
                if (check is not null)
                {
                    try
                    {
                        Check(batch, keys, check, left);
                    }
                    catch
                    {
                        batch.Dispose();
                        throw;
                    }
                }
                Held held = new(batch, keys, _budget); // its own from here, also where that fails
                if (_options.Merging is { } watch && !held.Keys.ByAddress) Interlocked.Increment(ref watch.ThroughArrays);
                return held;
            }
            return null;
        }
        catch (Exception e) when (e is not OperationCanceledException && !cancellationToken.IsCancellationRequested)
        {
            if (left) _leftFailure = ExceptionDispatchInfo.Capture(e);
            else _rightFailure = ExceptionDispatchInfo.Capture(e);
            throw;
        }
    }

    private void Check(RecordBatch batch, int[] keys, OrderCheck check, bool left)
    {
        var columns = new OrderColumn[keys.Length];
        for (int k = 0; k < keys.Length; k++) columns[k] = new(batch.Column(keys[k]));
        if (check.Check(columns, 0, batch.Length, out OrderBreak broken)) return;
        string table = (left ? _join.ChecksLeft : _join.ChecksRight)!, column = left ? _join.Names[broken.Key].Left : _join.Names[broken.Key].Right;
        SortKey key = _join.Order[broken.Key];
        throw new InvalidDataException(
            $"Row {broken.Row} of the {(left ? "left" : "right")} side of a join sorts before the row above it by '{column}' (key {broken.Key + 1} of the join): {broken.Value} after {broken.Previous}, while the rows "
            + $"were taken to come sorted by it {(key.Descending ? "descending" : "ascending")}, nulls {(key.NullsFirst ? "first" : "last")}, as the table '{table}' says, and the join merges its sides by that order. "
            + $"Give or open the table '{table}' with DeclaredOrder.Ignore to have the join done without it.");
    }

    private static void Release(ref Held? held)
    {
        held?.Release();
        held = null;
    }

    public void Dispose()
    {
        _stop.Set();
        _ahead?.Dispose(); // no thread is at work after it: an item not begun ends at its first look at the flag
        while (_ready.TryDequeue(out Chunk? chunk)) chunk.Dispose();
        _rest?.Dispose();
        _rest = null;
        Release(ref _wide);
        _live?.Dispose();
        foreach (Window right in _window) right.Batch.Release();
        _window.Clear();
        _left?.Dispose();
        _right?.Dispose();
        _checkLeft?.Dispose();
        _checkRight?.Dispose();
    }

    /// <summary>A right batch the reading thread holds for the left rows to come: its rows from <paramref name="From"/> on. <paramref name="GoesOn"/>: all its rows have the key of the last row of the batch before it.</summary>
    private readonly record struct Window(Held Batch, int From, bool GoesOn);

    /// <summary>The pairs an item made, in their order, and the item itself where it has more to make: whoever takes them goes on with it.</summary>
    private sealed record Paired(List<Chunk> Chunks, Pairing? Rest) : IDisposable
    {
        public void Dispose()
        {
            foreach (Chunk chunk in Chunks) chunk.Dispose();
            Chunks.Clear();
            Rest?.Dispose();
        }
    }

    /// <summary>Where the right batches of a <see cref="Pairing"/> come from, one after another. A batch given is held for whoever takes it.</summary>
    private interface IRights : IDisposable
    {
        /// <summary>Whether rows of the key of the last row of <paramref name="last"/>, the batch given last, may follow it: a run of them at its end is then not whole yet.</summary>
        bool GoesOn(Held last);

        /// <summary>The next batch and its first row to read; null: none is left.</summary>
        ValueTask<(Held Batch, int From)?> NextAsync(bool async, CancellationToken cancellationToken);
    }

    /// <summary>The right side as the reading thread reads it: the batches it holds for the left rows to come, then the side's stream.</summary>
    private sealed class Live(MergedRows merge) : IRights
    {
        public bool GoesOn(Held last) => merge._window.Count > 0 || !merge._rightEnded;

        public async ValueTask<(Held Batch, int From)?> NextAsync(bool async, CancellationToken cancellationToken)
        {
            if (merge._window is [var first, ..])
            {
                merge._window.RemoveAt(0);
                return (first.Batch, first.From);
            }
            if (merge._rightEnded) return null;
            if (await merge.ReadAsync(left: false, async, cancellationToken).ConfigureAwait(false) is { } batch) return (batch, 0);
            merge._rightEnded = true;
            return null;
        }

        public void Dispose()
        {
        }
    }

    /// <summary>The right batches of an item, each held for it: no right row but theirs has a match among its left rows.</summary>
    private sealed class Listed(Window[] rights) : IRights
    {
        private int _next;

        // The next one is held: a look at its first row tells.
        public bool GoesOn(Held last) => _next < rights.Length && rights[_next].Batch.Keys.Ties(0, last.Keys, last.Rows - 1);

        public ValueTask<(Held Batch, int From)?> NextAsync(bool async, CancellationToken cancellationToken) =>
            new(_next < rights.Length ? (rights[_next].Batch, rights[_next++].From) : null);

        public void Dispose()
        {
            for (; _next < rights.Length; _next++) rights[_next].Batch.Release();
        }
    }

    /// <summary>
    /// The merge of left batches, one after another (<see cref="Begin"/>), with the right batches of <paramref name="rights"/>: it
    /// stands where the last pairs ended, and holds the batches it stands in, and the rows of one key where they go on over the end
    /// of a right batch, copied together. One thread's at a time.
    /// </summary>
    private sealed class Pairing(MergedRows merge, IRights rights) : IDisposable
    {
        private MergeState _state;
        private Held? _l, _r; // the left batch at hand; the right one, or the rows of one key put together
        private Held? _behind; // the right batch a run of equal keys ended in, read on from _behindStart once the run is done with
        private int _behindStart;
        private bool _wholeRun; // _r is the rows of one key
        private bool _none; // no right batch is left
        private ExceptionDispatchInfo? _failure; // of the right side, met after rows that come before it were paired

        /// <summary>Whether a left batch is at hand that has rows to pair yet.</summary>
        public bool HasLeft => _l is not null;

        /// <summary>Whether no left row can have a match any more, in a join that gives only those that have: no right row is left.</summary>
        public bool Over { get; private set; }

        /// <summary>Whether it stands in a right batch as it was read, or in none: no rows of one key are held apart.</summary>
        public bool Clean => !_wholeRun && _behind is null;

        /// <summary>The next left batch, this one's from now on: its rows are paired from where the merge stands in the right ones.</summary>
        public void Begin(Held left)
        {
            _l = left;
            _state.NextLeft();
        }

        /// <summary>The right batch it stands in and the row it stands at, the caller's from now on; null: it stands in none, or at its end.</summary>
        public (Held Batch, int From)? GiveBack()
        {
            if (_r is not { } right) return null;
            _r = null;
            if (_state.Right < right.Rows) return (right, _state.Right);
            right.Release();
            return null;
        }

        /// <summary>The next pairs of the left batch at hand; null once it has no more (<see cref="HasLeft"/> is false then).</summary>
        public async ValueTask<Chunk?> NextAsync(bool async, CancellationToken cancellationToken)
        {
            _failure?.Throw();
            MergeJoin join = merge._join;
            while (_l is not null)
            {
                if (_r is null && !_none)
                {
                    if (await rights.NextAsync(async, cancellationToken).ConfigureAwait(false) is var (batch, from))
                    {
                        (_r, _wholeRun) = (batch, false);
                        _state.NextRight(from);
                    }
                    else _none = true;
                }
                // Without right rows only rows that need no match are left.
                if (_r is null && join.Kind is MergeKind.Inner or MergeKind.Semi)
                {
                    Over = true;
                    Release(ref _l);
                    break;
                }
                Chunk? chunk = Pair(out MergeStop stop);
                try
                {
                    switch (stop)
                    {
                        case MergeStop.LeftEnd:
                            Release(ref _l);
                            break;
                        case MergeStop.RightEnd:
                            Release(ref _r);
                            break;
                        case MergeStop.RunAtEnd:
                            await GatherRunAsync(async, cancellationToken).ConfigureAwait(false);
                            break;
                        case MergeStop.Product:
                            break; // the same batches, on from the left rows taken
                        case MergeStop.RunDone:
                            Release(ref _r);
                            // No rows of one key are at hand any more: also where none follow them (the right side ended in the run).
                            _wholeRun = false;
                            if (_behind is not null)
                            {
                                (_r, _behind) = (_behind, null);
                                _state.NextRight(_behindStart);
                            }
                            break;
                    }
                }
                catch (Exception e) when (chunk is not null)
                {
                    // The pairs made come before what failed: they are given first, unless no one wants them any more.
                    if (e is OperationCanceledException)
                    {
                        chunk.Dispose();
                        throw;
                    }
                    _failure = ExceptionDispatchInfo.Capture(e);
                }
                if (chunk is not null) return chunk;
            }
            return null;
        }

        // Pairs on from where the merge stands, until a batch ends or the pairs are as many as a thread takes; null: none were made.
        private unsafe Chunk? Pair(out MergeStop stop)
        {
            MergePairs pairs = merge._pairs;
            int capacity = merge._options.MorselRows;
            int* lefts = (int*)NativeMemoryPool.Alloc((long)capacity * sizeof(int)), rights1 = pairs.HasRights ? (int*)NativeMemoryPool.Alloc((long)capacity * sizeof(int)) : null;
            try
            {
                Span<int> ofLeft = new(lefts, capacity), ofRight = new(rights1, rights1 == null ? 0 : capacity);
                stop = _r is null
                    ? pairs.Rest(_l!.Rows, ref _state, ofLeft, ofRight, out int count)
                    : pairs.Next(_l!.Keys, _r.Keys, _wholeRun, moreRight: !_wholeRun && rights.GoesOn(_r), ref _state, ofLeft, ofRight, out count, merge._options.RunPairs);
                if (count == 0)
                {
                    NativeMemoryPool.Free(lefts);
                    NativeMemoryPool.Free(rights1);
                    lefts = rights1 = null;
                    if (stop != MergeStop.Product) return null;
                    // Many left rows of one key by its many right rows: as many of them as rows may be numbered, the rest at the next call.
                    int run = _wholeRun ? _r!.Rows : _state.RunEnd - _state.Right, first = _wholeRun ? 0 : _state.Right;
                    int taken = LeftRowsTaken(_state.LeftEnd - _state.Left, run);
                    Chunk rows = new(_l, _r!, _state.Left, taken, first, run, merge._join.Columns);
                    _state.Took(taken);
                    if (merge._options.Merging is { } watch) Interlocked.Increment(ref watch.Runs);
                    return rows;
                }
                // Few pairs, up to where a batch ends: they do not hold the room of many while they wait to be read.
                if (count <= capacity / TrimBelow)
                {
                    capacity = count;
                    Trim(ref lefts, count);
                    if (rights1 != null) Trim(ref rights1, count);
                }
                return new(_l, _r, lefts, rights1, count, capacity, merge._join.Columns, pairs.Kind == MergeKind.Left, merge._budget);
            }
            catch
            {
                NativeMemoryPool.Free(lefts);
                NativeMemoryPool.Free(rights1);
                throw;
            }

            static void Trim(ref int* rows, int count)
            {
                int* exact = (int*)NativeMemoryPool.Alloc((long)count * sizeof(int));
                new ReadOnlySpan<int>(rows, count).CopyTo(new Span<int>(exact, count));
                NativeMemoryPool.Free(rows);
                rows = exact;
            }
        }

        /// <summary>Pairs that fill less than one part in this many of the room a run of them has are moved into room of their own.</summary>
        private const int TrimBelow = 4;

        // The rows of the left row's key go on to the end of the right batch: they are put together with those that follow in the batches
        // behind it, and are the right side at hand until a left row of another key comes.
        private async ValueTask GatherRunAsync(bool async, CancellationToken cancellationToken)
        {
            MergeJoin join = merge._join;
            Held first = _r!;
            using BlockAppender run = new(join.RightSchema);
            using BlockScratch scratch = new();
            Append(first, _state.Right, first.Rows - _state.Right);
            while (true)
            {
                if (await rights.NextAsync(async, cancellationToken).ConfigureAwait(false) is not var (next, from))
                {
                    _none = true;
                    break;
                }
                int more;
                try
                {
                    // Only the first batch of all is read from a row of its own, and a run does not begin above it.
                    if (from != 0) throw new InvalidOperationException($"A right batch that follows another is read from its row {from}.");
                    more = next.Keys.EqualPrefix(first.Keys, _state.Right);
                    Append(next, 0, more);
                }
                catch
                {
                    next.Release();
                    throw;
                }
                if (more < next.Rows)
                {
                    (_behind, _behindStart) = (next, more);
                    break;
                }
                next.Release();
            }
            Held whole = new(run.Take(), join.RightKeys, merge._budget);
            Release(ref _r);
            (_r, _wholeRun) = (whole, true);
            _state.NextRight();

            // Copied whole: a run holds none of the batches it came from.
            void Append(Held from, int start, int length)
            {
                if (length == 0) return;
                scratch.Reset();
                Span<ColumnBlock> blocks = scratch.Rent<ColumnBlock>(join.RightSchema.FieldsList.Count);
                for (int c = 0; c < blocks.Length; c++) blocks[c] = from.Blocks.Block(c, start, length, scratch);
                run.Append(blocks, length, scratch, share: false);
            }
        }

        public void Dispose()
        {
            Release(ref _l);
            Release(ref _r);
            Release(ref _behind);
            rights.Dispose();
        }
    }

    /// <summary>A batch of a side while pairs of its rows are read: the last one to let go of it frees it. Read by any number of threads at once.</summary>
    private sealed class Held
    {
        private readonly RecordBatch _batch;
        private readonly ByteBudget? _budget;
        private readonly BlockScratch _lasting = new();
        private readonly ColumnBlock[] _columns; // each whole
        private readonly ColumnBlock[] _copied; // the same, their long strings held by no one: who takes them copies them
        private int _holders = 1;

        /// <param name="batch">The batch, this one's from now on.</param>
        /// <param name="keys">Where the keys lie in it.</param>
        /// <param name="budget">Counts the bytes of its rows while it is held; null: no one does.</param>
        public Held(RecordBatch batch, int[] keys, ByteBudget? budget)
        {
            _batch = batch;
            try
            {
                Blocks.Open([.. Enumerable.Range(0, batch.ColumnCount).Select(batch.Column)], views: true);
                _columns = [.. Enumerable.Range(0, batch.ColumnCount).Select(c => Blocks.Block(c, 0, batch.Length, _lasting))];
                _copied = [.. _columns.Select(c => JoinRows.Unheld(c, _lasting))];
                Keys = new([.. keys.Select(batch.Column)], pins: Blocks.Pins); // after the blocks are open: opening lets go of what was held in place
                if (budget is null) return;
                Bytes = ArrowSizes.AboutBytes(batch);
                (_budget = budget).Take(Bytes);
            }
            catch
            {
                Free();
                throw;
            }
        }

        /// <summary>The bytes of its rows, about, where they are counted.</summary>
        public long Bytes { get; }

        public ArrowBlocks Blocks { get; } = new();

        /// <summary>Compared by several threads at once (<see cref="MergeKeys.Compare"/>, <see cref="MergeKeys.Ties"/>, the runs' ends): nothing that writes to them.</summary>
        public MergeKeys Keys { get; }

        public int Rows => _batch.Length;

        /// <summary>All rows of a column; <paramref name="share"/>: what is made of them may hold the batch rather than copy long strings.</summary>
        public ColumnBlock Column(int column, bool share) => share ? _columns[column] : _copied[column];

        public void Hold() => Interlocked.Increment(ref _holders);

        public void Release()
        {
            if (Interlocked.Decrement(ref _holders) == 0) Free();
        }

        private void Free()
        {
            _budget?.Give(Bytes);
            _lasting.Dispose();
            Blocks.Dispose();
            _batch.Dispose();
        }
    }

    /// <summary>
    /// Pairs of rows as the rows of a join: a column is the left batch's or the right one's, taken by the pairs' numbers. Left rows
    /// that come one after another, each once, are read as they lie. Read by any number of threads at once.
    /// </summary>
    private sealed unsafe class Chunk : IRowBlocks
    {
        private readonly Held _left;
        private readonly Held? _right; // null: no row has a match
        private int* _lefts, _rights; // _rights null: no right column is read
        private readonly (bool Right, int Column)[] _columns;
        private readonly bool _inPlace; // the left rows are those from the first on, one each
        private readonly bool _unmatched; // some pairs have no right row
        private readonly bool _shareLeft, _shareRight;
        private readonly ByteBudget? _budget;
        private readonly long _bytes;
        private readonly int _firstLeft, _firstRight, _run; // _run > 0: the rows are those of so many right rows from _firstRight on with each left row from _firstLeft on, and no pair is written
        private int _freed;


        /// <summary>Left rows that each pair with every row of a run of right rows, left row after left row: no pair is written, and whoever reads a block numbers its rows.</summary>
        /// <param name="left">The left batch.</param>
        /// <param name="right">The right rows: a batch, or the rows of one key put together.</param>
        /// <param name="firstLeft">The first of the left rows.</param>
        /// <param name="leftRows">How many they are.</param>
        /// <param name="firstRight">The first right row of the run.</param>
        /// <param name="run">Its rows.</param>
        /// <param name="columns">Of each column the side and its place there.</param>
        public Chunk(Held left, Held right, int firstLeft, int leftRows, int firstRight, int run, (bool Right, int Column)[] columns)
        {
            // (No block read is checked against the batches: these numbers are.)
            if (firstLeft < 0 || leftRows < 1 || firstLeft > left.Rows - leftRows || firstRight < 0 || run < 1 || firstRight > right.Rows - run || (long)leftRows * run > int.MaxValue)
                throw new ArgumentOutOfRangeException(nameof(run), $"{leftRows} left rows from {firstLeft} of {left.Rows} by {run} right rows from {firstRight} of {right.Rows}.");
            (_left, _right, _columns) = (left, right, columns);
            (_firstLeft, _firstRight, _run) = (firstLeft, firstRight, run);
            Rows = leftRows * run;
            _shareLeft = Rows >= left.Rows * ArrowFilter.ShareViewDataFrom;
            _shareRight = Rows >= right.Rows * ArrowFilter.ShareViewDataFrom;
            left.Hold();
            right.Hold();
        }

        /// <param name="left">The left batch.</param>
        /// <param name="right">The right rows the pairs are of.</param>
        /// <param name="lefts">The left rows, this one's memory from now on.</param>
        /// <param name="rights">The right row of each, or -1; the same.</param>
        /// <param name="count">The pairs.</param>
        /// <param name="room">The pairs that memory has room for.</param>
        /// <param name="columns">Of each column the side and its place there.</param>
        /// <param name="unmatched">Whether a pair may be without a right row (a left join's).</param>
        /// <param name="budget">Counts that memory while the pairs are held; null: no one does.</param>
        public Chunk(Held left, Held? right, int* lefts, int* rights, int count, int room, (bool Right, int Column)[] columns, bool unmatched, ByteBudget? budget)
        {
            _bytes = (long)room * sizeof(int) * (rights == null ? 1 : 2);
            (_budget = budget)?.Take(_bytes);
            (_left, _right, Rows, _columns) = (left, right, count, columns);
            _lefts = lefts;
            _rights = rights;
            ReadOnlySpan<int> ofLeft = new(lefts, count), ofRight = new(rights, rights == null ? 0 : count);
            _inPlace = ofLeft[^1] - ofLeft[0] == count - 1 && Follow(ofLeft);
            _unmatched = unmatched && ofRight.Contains(-1);
            // Who shares strings holds the whole batch: not for a few rows of it (the measure of the readers and of filters).
            _shareLeft = count >= left.Rows * ArrowFilter.ShareViewDataFrom;
            _shareRight = right is not null && count >= right.Rows * ArrowFilter.ShareViewDataFrom;
            left.Hold();
            right?.Hold();

            // Whether each row is the one after the row before it (so many rows from the first to the last may also be some twice and some not at all).
            static bool Follow(ReadOnlySpan<int> rows)
            {
                ref int first = ref MemoryMarshal.GetReference(rows);
                int i = 1;
                if (Vector.IsHardwareAccelerated)
                {
                    for (; i + Vector<int>.Count <= rows.Length; i += Vector<int>.Count)
                    {
                        if (Vector.LoadUnsafe(ref first, (nuint)i) != Vector.LoadUnsafe(ref first, (nuint)(i - 1)) + Vector<int>.One) return false;
                    }
                }
                for (; i < rows.Length; i++)
                {
                    if (rows[i] != rows[i - 1] + 1) return false;
                }
                return true;
            }
        }

        public int Rows { get; }

        /// <summary>The pairs written, which hold memory: none where the rows are left rows by right rows.</summary>
        public int Written => _run > 0 ? 0 : Rows;

        public ColumnBlock Block(int column, int start, int length, BlockScratch scratch)
        {
            var (right, at) = _columns[column];
            if (_run > 0)
            {
                if (start < 0 || length < 0 || start > Rows - length) throw new ArgumentOutOfRangeException(nameof(start), $"Rows {start} to {(long)start + length} of {Rows}.");
                return right ? RunRight(at, start % _run, length, null, scratch) : RunLeft(at, start, length, null, scratch);
            }
            if (right)
            {
                return _right is null ? ColumnBlock.Nulls(length) : BlockKernels.Take(_right.Column(at, _shareRight), _rights + start, length, _unmatched, scratch);
            }
            if (!_inPlace) return BlockKernels.Take(_left.Column(at, _shareLeft), _lefts + start, length, nullRows: false, scratch);
            ColumnBlock block = _left.Blocks.Block(at, _lefts[0] + start, length, scratch);
            return _shareLeft ? block : JoinRows.Unheld(block, scratch);
        }

        public void Blocks(ReadOnlySpan<int> columns, int start, int length, BlockScratch scratch, Span<ColumnBlock> blocks)
        {
            if (_run == 0)
            {
                for (int c = 0; c < columns.Length; c++) blocks[c] = Block(columns[c], start, length, scratch);
                return;
            }
            if (start < 0 || length < 0 || start > Rows - length) throw new ArgumentOutOfRangeException(nameof(start), $"Rows {start} to {(long)start + length} of {Rows}.");
            // The rows of each side are numbered once for all its columns.
            int phase = start % _run;
            int* lefts = null, rights = null;
            for (int c = 0; c < columns.Length; c++)
            {
                var (right, at) = _columns[columns[c]];
                if (!right) blocks[c] = RunLeft(at, start, length, lefts is null ? lefts = LeftRows(start, length, scratch) : lefts, scratch);
                else if (phase + length <= _run) blocks[c] = RunRight(at, phase, length, null, scratch);
                else blocks[c] = RunRight(at, phase, length, rights is null ? rights = RightRows(phase, length, scratch) : rights, scratch);
            }
        }

        // The left row of each row from `start` on: each of them for as many rows as the run has.
        private int* LeftRows(int start, int length, BlockScratch scratch)
        {
            int* rows = scratch.RentPointer<int>(length);
            BlockKernels.Repeated(_firstLeft + start / _run, _run, start % _run, rows, length);
            return rows;
        }

        // The right row of each: the run's, again and again.
        private int* RightRows(int phase, int length, BlockScratch scratch)
        {
            int* rows = scratch.RentPointer<int>(length);
            BlockKernels.Cycled(_firstRight, _run, phase, rows, length);
            return rows;
        }

        private ColumnBlock RunLeft(int at, int start, int length, int* rows, BlockScratch scratch) =>
            BlockKernels.Take(_left.Column(at, _shareLeft), rows is null ? LeftRows(start, length, scratch) : rows, length, nullRows: false, scratch);

        private ColumnBlock RunRight(int at, int phase, int length, int* rows, BlockScratch scratch)
        {
            if (phase + length > _run) return BlockKernels.Take(_right!.Column(at, _shareRight), rows is null ? RightRows(phase, length, scratch) : rows, length, nullRows: false, scratch);
            // Inside one turn of the run: its rows as they lie.
            ColumnBlock block = _right!.Blocks.Block(at, _firstRight + phase, length, scratch);
            return _shareRight ? block : JoinRows.Unheld(block, scratch);
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _freed, 1) != 0) return;
            NativeMemoryPool.Free(_lefts);
            NativeMemoryPool.Free(_rights);
            _lefts = _rights = null;
            _budget?.Give(_bytes);
            _left.Release();
            _right?.Release();
        }
    }
}
