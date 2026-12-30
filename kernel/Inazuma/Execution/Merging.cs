using System.Numerics;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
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
/// <param name="Nearest">What makes it an as-of join by the last of its keys (<see cref="MergedNearest"/>); null: it is one of equal keys.</param>
internal sealed record MergeJoin(Stage[] Left, Schema LeftSchema, Stage[] Right, Schema RightSchema, int[] LeftKeys, int[] RightKeys, (string Left, string Right)[] Names, SortKey[] Order, MergeKind Kind, bool NullsEqual,
    (bool Right, int Column)[] Columns, string? ChecksLeft, string? ChecksRight, NearestKeys? Nearest) : RowsEntry
{
    public override IStageEntry Start(EngineOptions options) => Nearest is null ? new MergedRows(this, options) : new MergedNearest(this, Nearest, options);
}

/// <summary>
/// What an as-of join has besides the keys both sides come sorted by, which are some of its <c>by</c> keys, or none, and the <c>on</c> key behind them: each left row is given the last
/// right one that comes up to it, of those equal in the <c>by</c> keys, or the first one from it on.
/// </summary>
/// <param name="Left">Where all the <c>by</c> keys lie among the left side's columns; none: every right row counts.</param>
/// <param name="Right">The same of the right side.</param>
/// <param name="Types">The types they are compared as.</param>
/// <param name="Lead">How many of the keys sorted by come before the <c>on</c> key.</param>
/// <param name="Together">Whether those are all the <c>by</c> keys: the rows of each key then stand together.</param>
/// <param name="AllowEqual">Whether a right row with the left one's own <c>on</c> key is one to give.</param>
/// <param name="Next">Whether it is the first one from the left row on: only with <paramref name="Together"/>.</param>
internal sealed record NearestKeys(int[] Left, int[] Right, IArrowType[] Types, int Lead, bool Together, bool AllowEqual, bool Next)
{
    /// <summary>Whether a right row equal to a left one in the keys sorted by is behind it once all matches of the left rows up to that one are known.</summary>
    public bool PassesEqual => AllowEqual != Next;
}

/// <summary>One side of a join that merges, as the join reads it: the batches that have rows, their keys checked to come in order where the side's source asks for that. One thread's at a time.</summary>
/// <param name="join">The join.</param>
/// <param name="right">Which side.</param>
/// <param name="options">How to work.</param>
/// <param name="budget">Counts what the batches hold; the side's stream has a count of its own for what its threads hold ahead of the join. Null: no one does.</param>
internal sealed class MergeSide(MergeJoin join, bool right, EngineOptions options, ByteBudget? budget) : IDisposable
{
    private readonly ResultStream _stream = Started(join, right, options, ResultStream.Ahead(budget));
    private readonly int[] _keys = right ? join.RightKeys : join.LeftKeys;
    private readonly string? _checks = right ? join.ChecksRight : join.ChecksLeft;
    private readonly OrderCheck? _check = (right ? join.ChecksRight : join.ChecksLeft) is null ? null : new(join.Order);
    private ExceptionDispatchInfo? _failure; // what a read failed with: every later one fails with that

    private static ResultStream Started(MergeJoin join, bool right, EngineOptions options, ByteBudget? ahead)
    {
        if (options.Merging is { } watch) (right ? ref watch.Right : ref watch.Left) = ahead;
        return right ? new(join.Right, join.RightSchema, options, feeds: true, ahead) : new(join.Left, join.LeftSchema, options, feeds: true, ahead);
    }

    /// <summary>The next batch that has rows; null at the end. A side that failed fails ever after: no batch is read past one that was not given.</summary>
    /// <exception cref="InvalidDataException">The order is checked, and the rows do not come in it.</exception>
    public async ValueTask<HeldBatch?> ReadAsync(bool async, CancellationToken cancellationToken)
    {
        _failure?.Throw();
        try
        {
            HeldBatch? held = await HeldBatch.NextAsync(_stream, _keys, budget, wholeColumns: true, _check is null ? null : Check, async, cancellationToken, join.Nearest?.Lead ?? 0).ConfigureAwait(false);
            if (options.Merging is { } watch && held is { Keys.ByAddress: false }) Interlocked.Increment(ref watch.ThroughArrays);
            return held;
        }
        catch (Exception e) when (e is not OperationCanceledException && !cancellationToken.IsCancellationRequested)
        {
            _failure = ExceptionDispatchInfo.Capture(e);
            throw;
        }
    }

    private void Check(RecordBatch batch)
    {
        if (_check!.Check(batch, _keys, out OrderBreak broken)) return;
        string column = right ? join.Names[broken.Key].Right : join.Names[broken.Key].Left;
        SortKey key = join.Order[broken.Key];
        throw new InvalidDataException(
            $"Row {broken.Row} of the {(right ? "right" : "left")} side of a join sorts before the row above it by '{column}' (key {broken.Key + 1} of the join): {broken.Value} after {broken.Previous}, while the rows "
            + $"were taken to come sorted by it {(key.Descending ? "descending" : "ascending")}, nulls {(key.NullsFirst ? "first" : "last")}, as the table '{_checks}' says, and the join merges its sides by that order. "
            + $"Give or open the table '{_checks}' with DeclaredOrder.Ignore to have the join done without it.");
    }

    public void Dispose()
    {
        _stream.Dispose();
        _check?.Dispose();
    }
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
internal sealed partial class MergedRows : IStageEntry
{
    private readonly MergeJoin _join;
    private readonly EngineOptions _options;
    private readonly MergeSide _left, _right;
    private readonly MergePairs _pairs;
    private readonly OrderedQueue<Paired?>? _ahead; // the items at work; null: one thread pairs, without any
    private readonly ByteBudget? _budget; // what the batches and pairs of the items may hold; null without items
    private readonly StopFlag _stop = new();
    private readonly List<Window> _window = []; // the right batches read that are not behind every left row to come, in their order: the reading thread's
    private readonly Queue<Chunk> _ready = new(); // pairs to hand on, before all others
    private readonly Pairing _live; // the reading thread's own: of the left batches that are no items
    private bool _living; // the left batch at hand is the reading thread's, and so are those after it until items begin again
    private Pairing? _rest; // an item that made as many pairs as it may ahead: the reading thread goes on with it, as they are read
    private HeldBatch? _wide; // a left batch that is no item, to be paired once the items before it are taken
    private bool _leftEnded, _rightEnded, _ended;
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
            _left = new(join, right: false, options, _budget);
            _right = new(join, right: true, options, _budget);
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
        using CancellationTokenRegistration stopping = _stop.On(cancellationToken);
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
        HeldBatch? left = null;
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
                HeldBatch.Release(ref left);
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
            HeldBatch.Release(ref left);
            _failed = ExceptionDispatchInfo.Capture(e);
            _leftEnded = true;
        }
        catch
        {
            HeldBatch.Release(ref left);
            throw;
        }

        int Sign(HeldBatch right, int row, HeldBatch ofLeft, int leftRow) => right.Keys.Compare(row, ofLeft.Keys, leftRow, _join.Order);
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

    private ValueTask<HeldBatch?> ReadAsync(bool left, bool async, CancellationToken cancellationToken) => (left ? _left : _right).ReadAsync(async, cancellationToken);

    public void Dispose()
    {
        _stop.Set();
        _ahead?.Dispose(); // no thread is at work after it: an item not begun ends at its first look at the flag
        while (_ready.TryDequeue(out Chunk? chunk)) chunk.Dispose();
        _rest?.Dispose();
        _rest = null;
        HeldBatch.Release(ref _wide);
        _live?.Dispose();
        foreach (Window right in _window) right.Batch.Release();
        _window.Clear();
        _left?.Dispose();
        _right?.Dispose();
    }

    /// <summary>A right batch the reading thread holds for the left rows to come: its rows from <paramref name="From"/> on. <paramref name="GoesOn"/>: all its rows have the key of the last row of the batch before it.</summary>
    private readonly record struct Window(HeldBatch Batch, int From, bool GoesOn);
}
