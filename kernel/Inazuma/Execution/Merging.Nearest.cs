using System.Collections.Concurrent;
using System.Runtime.ExceptionServices;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Grouping;
using Kaminari.Sazanami.Joining;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// One run of an as-of join whose two sides come in the order of its <c>on</c> key, or of some of its <c>by</c> keys and then the <c>on</c> key: each left row with the last right
/// row of its <c>by</c> keys that comes up to it (<see cref="NearestKeys"/>), in the order of the left rows. Neither side is held: of the right rows read, the last one of
/// each key, or of all where every key leads the order.
/// </summary>
/// <remarks>
/// <para>
/// The thread that reads the rows of the join reads both sides too, and cuts them into stretches of their order (<see cref="Item"/>): some left rows, and the right
/// rows that come up to the last of them and are in no stretch before. A stretch ends where a left batch does, or where its right rows are many enough: then
/// before the value of its last one, on both sides. Any thread goes through a stretch (<see cref="LatestRows"/>): most left rows find their match in it.
/// </para>
/// <para>
/// The stretches are taken in their order. A left row that found none in its own is given the last row of its key from those before, which the
/// reading thread keeps (<see cref="Before"/>), and then the stretch's own last rows take the places of theirs there. That is the one thing done by one thread, so it looks no key up: all threads
/// number their rows by one table of the keys (<see cref="KeyGroups.Shared"/>). The batches those rows lie in are held, and once they hold too much the rows are copied out of those with few of them.
/// </para>
/// <para>
/// A join that asks for the first right row from the left one on (<see cref="NearestKeys.Next"/>: a day's demand by the next delivery) needs nothing of the stretches before: a stretch is given
/// the right row that follows its own besides, and a left row without a match in those has none.
/// </para>
/// <para>
/// Where the order a side is said to have is false and trusted, the stretches are cut wrongly and other rows are found, none that is not a right row of the
/// same key; and every stretch takes rows, so the join ends.
/// </para>
/// </remarks>
internal sealed class MergedNearest : IStageEntry
{
    /// <summary>The rows of a stretch's right side, in morsels: so many that its keys pay for themselves, and few enough to lie in a thread's cache with what is made of them.</summary>
    private const int RightMorsels = 4;

    /// <summary>The keys, about, above which such a join is hashed where they do not lead the order: as many as a stretch has right rows.</summary>
    public const int MostKeys = RightMorsels << 16;

    private readonly MergeJoin _join;
    private readonly NearestKeys _nearest;
    private readonly EngineOptions _options;
    private readonly MergeSide _left, _right;
    private readonly OrderedQueue<Item?>? _ahead; // the stretches at work; null: one thread goes through each as it is cut
    private readonly ByteBudget _budget; // what the batches held may hold
    private readonly StopFlag _stop = new();
    private readonly ConcurrentBag<LatestRows> _idle = []; // the memory of stretches that are done
    private readonly Before _before;
    private readonly List<Run> _window = []; // the right rows read that are in no stretch yet
    private readonly bool _readsRight; // whether a column of the right side is read
    private readonly StorageType _value;
    private HeldBatch? _lefts; // the left batch at hand, its rows from _from on in no stretch yet
    private int _from;
    private bool _leftEnded, _rightEnded, _anyRight;
    private ExceptionDispatchInfo? _failed; // met while reading ahead: thrown once the stretches before it are taken

    public MergedNearest(MergeJoin join, NearestKeys nearest, EngineOptions options)
    {
        (_join, _nearest, _options) = (join, nearest, options);
        _readsRight = join.Columns.Any(static c => c.Right);
        _value = StorageTypes.InBlocks(join.LeftSchema.FieldsList[join.LeftKeys[^1]].DataType);
        _budget = new(options.AheadBytes);
        if (options.Merging is { } watch) watch.Bytes = _budget;
        if (options.Workers > 1 || options.MergeAhead > 0)
            _ahead = new(options.MergeAhead > 0 ? options.MergeAhead : options.Workers, options.Workers, help: false, opened: false, dropped: item => item?.Dispose());
        _before = new(join, nearest, _readsRight, options);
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

    /// <summary>Rows <paramref name="From"/> to before <paramref name="To"/> of a right batch, held for whoever has this.</summary>
    private readonly record struct Run(HeldBatch Batch, int From, int To)
    {
        public int Rows => To - From;
    }

    /// <inheritdoc/>
    /// <exception cref="InvalidDataException">A side whose order is checked gave rows that do not come in it.</exception>
    public async ValueTask<SharedRows?> NextAsync(bool async, CancellationToken cancellationToken)
    {
        using CancellationTokenRegistration stopping = _stop.On(cancellationToken);
        while (true)
        {
            Item? item;
            if (_ahead is null)
            {
                item = _leftEnded ? null : await CutAsync(async, cancellationToken).ConfigureAwait(false);
                if (item is null)
                {
                    if (!_leftEnded) continue;
                    _failed?.Throw();
                    return null;
                }
                item = Went(item);
            }
            else
            {
                // One stretch at least, whatever is held: the reader is whom the budget waits for.
                while (!_leftEnded && _ahead.HasRoom && (_ahead.Count == 0 || _budget.HasRoom))
                {
                    if (await CutAsync(async, cancellationToken).ConfigureAwait(false) is not { } cut) continue;
                    if (_options.Merging is { } watch) Interlocked.Increment(ref watch.Items);
                    _ahead.Fork(() => Went(cut));
                }
                if (_ahead.Count == 0)
                {
                    _failed?.Throw();
                    return null;
                }
                item = await _ahead.TakeAsync(async).ConfigureAwait(false);
            }
            if (item is null) throw new OperationCanceledException(cancellationToken);
            using (item)
            {
                if (_stop.IsSet) throw new OperationCanceledException(cancellationToken);
                if (!_nearest.Next) _before.Complete(item);
                if (item.Matched(_join.Kind) is { } rows) return new(rows, rows.Rows);
            }
        }
    }

    // The next stretch; null: none was cut, for the left side is at its end, or no row of it can come out any more, or a read failed.
    private async ValueTask<Item?> CutAsync(bool async, CancellationToken cancellationToken)
    {
        List<Run> taken = [];
        try
        {
            if (_lefts is null)
            {
                _from = 0;
                if ((_lefts = await _left.ReadAsync(async, cancellationToken).ConfigureAwait(false)) is null)
                {
                    _leftEnded = true;
                    return null;
                }
            }
            HeldBatch left = _lefts;
            int end = (int)Math.Min(left.Rows, (long)_from + _options.MorselRows), rows = 0; // the left rows it may have; the right ones it has
            long limit = 0; // the right rows it may have: known with the first of them
            while (true)
            {
                if (_window.Count == 0)
                {
                    HeldBatch? next = _rightEnded ? null : await _right.ReadAsync(async, cancellationToken).ConfigureAwait(false);
                    if (next is null)
                    {
                        _rightEnded = true;
                        break;
                    }
                    _window.Add(new(next, 0, next.Rows));
                }
                Run run = _window[0];
                if (limit == 0) limit = MostRight(run.Batch);
                int most = (int)Math.Min(int.MaxValue - rows, limit - rows);
                int to = Reaches(run, run.To - 1) ? run.To : run.Batch.Keys.Reach(run.From, left.Keys, end - 1, _join.Order, behindTies: _nearest.PassesEqual);
                bool all = to == run.To, many = to - run.From >= most;
                if (many) to = run.From + most;
                if (to > run.From)
                {
                    // Behind the rows taken: what is left of the batch.
                    if (to < run.To)
                    {
                        run.Batch.Hold();
                        _window[0] = run with { From = to };
                    }
                    else _window.RemoveAt(0);
                    taken.Add(run with { To = to });
                    rows += to - run.From;
                }
                if (many)
                {
                    if (Shortened(taken, left, end) is { } fewer)
                    {
                        end = fewer;
                        break;
                    }
                    limit = 2L * rows; // looked at again once there are as many more
                }
                if (!all && !many) break;
            }
            _anyRight |= taken.Count > 0;
            if (_nearest.Next && _window is [var (behind, at, _), ..])
            {
                // The row that follows, which stays the next stretch's as well.
                behind.Hold();
                taken.Add(new(behind, at, at + 1));
            }
            if (_rightEnded && (_nearest.Next ? taken.Count == 0 : !_anyRight) && _window.Count == 0 && _join.Kind is MergeKind.Inner or MergeKind.Semi)
            {
                // No right row at all, or none from here on: no left one comes out.
                HeldBatch.Release(ref _lefts);
                _leftEnded = true;
                return null;
            }
            left.Hold();
            Item item = new(this, left, _from, end - _from, taken);
            _from = end;
            if (_from == left.Rows) HeldBatch.Release(ref _lefts);
            return item;

            // Whether a right row comes up to the last of the left ones.
            bool Reaches(Run run, int row) => run.Batch.Keys.Compare(row, left.Keys, end - 1, _join.Order) < (_nearest.PassesEqual ? 1 : 0);
        }
        catch (Exception e)
        {
            foreach (Run run in taken) run.Batch.Release();
            if (e is OperationCanceledException || cancellationToken.IsCancellationRequested) throw;
            // The rows before it come first, or their failure.
            _failed = ExceptionDispatchInfo.Capture(e);
            _leftEnded = true;
            return null;
        }
    }

    // How many right rows a stretch has at most, of batches like this one: as many as a thread's share of the bytes held ahead has room for.
    private int MostRight(HeldBatch batch) =>
        (int)Math.Clamp(_budget.Max / _options.Workers / Math.Max(1, batch.Bytes / batch.Rows), 1, (long)RightMorsels * _options.MorselRows);

    // A stretch with right rows enough ends before the value of the last of them: those from there on are given back to the window, and the left rows it has are
    // those before the one told. Null: all its right rows have that one value, and it goes on.
    private int? Shortened(List<Run> taken, HeldBatch left, int end)
    {
        var (batch, _, to) = taken[^1];
        int keeps = -1, first = 0; // the last run some rows of which stay, and how far
        for (int r = taken.Count - 1; r >= 0 && keeps < 0; r--)
        {
            if ((first = taken[r].Batch.Keys.Reach(taken[r].From, batch.Keys, to - 1, _join.Order)) > taken[r].From) keeps = r;
        }
        if (keeps < 0) return null;
        int before = left.Keys.Reach(_from, batch.Keys, to - 1, _join.Order);
        for (int r = taken.Count - 1; r > keeps; r--)
        {
            _window.Insert(0, taken[r]);
            taken.RemoveAt(r);
        }
        if (first < taken[keeps].To)
        {
            taken[keeps].Batch.Hold();
            _window.Insert(0, taken[keeps] with { From = first });
            taken[keeps] = taken[keeps] with { To = first };
        }
        return Math.Min(before, end);
    }

    // On any thread: the stretch gone through; null when no one wants it any more.
    private Item? Went(Item item)
    {
        try
        {
            if (!_stop.IsSet)
            {
                _options.Merging?.Item?.Invoke();
                item.Go();
                if (!_stop.IsSet) return item;
            }
        }
        catch
        {
            item.Dispose();
            throw;
        }
        item.Dispose();
        return null;
    }

    public void Dispose()
    {
        _stop.Set();
        _ahead?.Dispose(); // no thread is at work after it
        HeldBatch.Release(ref _lefts);
        foreach (Run run in _window) run.Batch.Release();
        _window.Clear();
        _before?.Dispose();
        while (_idle.TryTake(out LatestRows? idle)) idle.Dispose();
        _left?.Dispose();
        _right?.Dispose();
    }

    /// <summary>
    /// A stretch of time: <paramref name="rows"/> left rows from <paramref name="first"/> on, and the right rows between those of the stretch before and the last of them. All it is
    /// given is held for it.
    /// </summary>
    private sealed unsafe class Item(MergedNearest join, HeldBatch left, int first, int rows, List<Run> rights) : IDisposable, ILeftRows
    {
        /// <summary>The batches its matches lie in, by number from 1 on (0: no match), each held for it: its own, then those of stretches before.</summary>
        public List<HeldBatch> Pieces { get; } = [.. rights.Select(static r => r.Batch)];

        private NativeArray<int>? _which = new(), _rows = new(); // of each left row the piece of its match, and the row there; null: given to the rows of the join
        /// <summary>How many of them are its own.</summary>
        public int Runs => rights.Count;

        private int _matched; // the left rows with a match
        private bool _disposed;

        public LatestRows Latest { get; private set; } = null!; // from Go on

        /// <summary>Whether its first left row is equal in the keys that lead the order to a right row (where some do).</summary>
        public bool LeadsWith(HeldBatch right, int row) => left.Lead is not { } lead || rows > 0 && lead.Ties(first, right.Lead!, row);

        /// <summary>A right row as it is numbered: its piece, and its row there.</summary>
        public static (int Piece, int Row) At(long number) => ((int)(number >> 32), (int)number);

        /// <summary>Goes through both sides.</summary>
        public void Go()
        {
            NearestKeys nearest = join._nearest;
            Latest = join._idle.TryTake(out LatestRows? idle) ? idle : new(nearest.Types, join._value, nearest.AllowEqual, join._join.Order, nearest.Together, nearest.Next, join._before.Keys);
            _which!.Grow(rows, 0);
            _rows!.Grow(rows, 0);
            int block = join._options.BlockRows;
            Latest.Begin(this, rows, block, left.Lead, first);
            using BlockScratch scratch = new();
            ColumnBlock[] keys = new ColumnBlock[nearest.Types.Length];
            for (int r = 0; r < rights.Count; r++)
            {
                var (batch, from, to) = rights[r];
                for (int start = from; start < to; start += block)
                {
                    int length = Math.Min(block, to - start);
                    scratch.Reset();
                    Read(batch, start, length, nearest.Right, join._join.RightKeys[^1], keys, out ColumnBlock on, scratch);
                    Latest.AddRight(keys, on, length, (r + 1L << 32) + start, batch.Lead, start, scratch);
                }
            }
            Latest.Finish();
        }

        private static void Read(HeldBatch batch, int start, int length, int[] by, int on, ColumnBlock[] keys, out ColumnBlock value, BlockScratch scratch)
        {
            for (int k = 0; k < keys.Length; k++) keys[k] = batch.Blocks.Block(by[k], start, length, scratch);
            value = batch.Blocks.Block(on, start, length, scratch);
        }

        void ILeftRows.Read(int start, int length, ColumnBlock[] keys, out ColumnBlock on, BlockScratch scratch) =>
            Read(left, first + start, length, join._nearest.Left, join._join.LeftKeys[^1], keys, out on, scratch);

        void ILeftRows.Found(int start, int length, long* found)
        {
            int* which = _which!.Pointer + start, rowsOf = _rows!.Pointer + start;
            int matched = 0;
            for (int i = 0; i < length; i++)
            {
                long number = found[i] & ~(found[i] >> 63); // of none: 0
                (which[i], rowsOf[i]) = At(number);
                matched += JoinKeys.One(number != 0);
            }
            _matched += matched;
        }

        /// <summary>Gives a left row that found no match in the stretch one of those before it: row <paramref name="row"/> of its piece <paramref name="piece"/>.</summary>
        public void Give(int leftRow, int piece, int row)
        {
            (_which![leftRow], _rows![leftRow]) = (piece, row);
            _matched++;
        }

        /// <summary>The same for some of the left rows that are open, by the last row of each key: side by side with others.</summary>
        /// <param name="latest">What the stretch found.</param>
        /// <param name="start">The first of them.</param>
        /// <param name="length">How many.</param>
        /// <param name="last">The last row of each key, as <see cref="At"/> reads it; less than 0: it has none.</param>
        /// <param name="pieces">Its batch's piece, by the batch's number there; null: no row of it is read.</param>
        /// <param name="first">The number of the first of those.</param>
        public void Give(LatestRows latest, int start, int length, long* last, int[]? pieces, int first)
        {
            int* open = latest.OpenRows + start, groups = latest.OpenGroups + start, named = latest.KeysOfGroups, which = _which!.Pointer, rowsOf = _rows!.Pointer;
            int matched = 0;
            for (int i = 0; i < length; i++)
            {
                long number = last[named == null ? groups[i] : named[groups[i]]];
                if (number < 0) continue;
                var (batch, at) = At(number);
                (which[open[i]], rowsOf[open[i]]) = pieces is null ? (1, 0) : (pieces[batch - first], at);
                matched++;
            }
            Interlocked.Add(ref _matched, matched);
        }

        /// <summary>Another batch its matches lie in, held for it from now on: its number.</summary>
        public int Add(HeldBatch piece)
        {
            piece.Hold();
            Pieces.Add(piece);
            return Pieces.Count;
        }

        /// <summary>The rows of the join; null: there are none.</summary>
        public NearestChunk? Matched(MergeKind kind)
        {
            int count = kind switch
            {
                MergeKind.Left => rows,
                MergeKind.Anti => rows - _matched,
                _ => _matched,
            };
            if (count == 0) return null;
            NativeArray<int>? lefts = null;
            if (count < rows)
            {
                // Those with a match, or those without one.
                lefts = new(count);
                int* chosen = lefts.Pointer, which = _which!.Pointer, rowsOf = _rows!.Pointer;
                for (int i = 0, to = 0; to < count; i++)
                {
                    int piece = which[i];
                    (chosen[to], which[to], rowsOf[to]) = (first + i, piece, rowsOf[i]);
                    to += JoinKeys.One(piece == 0 == (kind == MergeKind.Anti));
                }
            }
            NearestChunk made = new(left, first, lefts, _which!, _rows!, count, join._readsRight ? [.. Pieces] : [], join._join);
            (_which, _rows) = (null, null);
            return made;
        }

        /// <summary>Lets go of all but what the rows given hold themselves (<see cref="Matched"/>).</summary>
        public void Dispose()
        {
            if (_disposed) return;
            _disposed = true;
            left.Release();
            foreach (HeldBatch piece in Pieces) piece.Release();
            if (Latest is { } latest) join._idle.Add(latest);
            _which?.Dispose();
            _rows?.Dispose();
        }
    }

    /// <summary>The last right row of each key in the stretches taken so far.</summary>
    private sealed unsafe class Before(MergeJoin join, NearestKeys nearest, bool readsRight, EngineOptions options) : IDisposable
    {
        /// <summary>The part of the bytes held ahead that the batches of these rows may hold before those with few of them are let go of.</summary>
        private const int HeldShare = 4;

        /// <summary>The rows a thread gives their rows here at a time.</summary>
        private const int OpenRows = 16384;

        private readonly NativeArray<long> _rows = new(); // of each key its row, as Item.At reads it, the batch by its number here; less than 0: it has none
        private readonly List<HeldBatch?> _held = []; // the batches, numbered as they came from _first on; null: let go of
        private int _first;
        private int _known; // the keys that have a place
        private long _bytes, _most = Math.Max(1, options.AheadBytes / HeldShare); // what the batches hold, about; and may, before they are looked through
        private HeldBatch? _last; // where all keys lead the order: the batch of the last row
        private int _lastRow;

        /// <summary>The keys of all stretches, which every thread numbers its rows by; null where all of them lead the order.</summary>
        public KeyGroups? Keys { get; } = nearest.Together ? null : KeyGroups.Shared(nearest.Types);

        /// <summary>Gives the rows of <paramref name="item"/> that found no match in it those here, then keeps its own last ones instead. Each stretch once, in their order.</summary>
        public void Complete(Item item)
        {
            LatestRows latest = item.Latest;
            if (Keys is null)
            {
                Follow(item, latest);
                return;
            }
            int keys = latest.Keys!.Count;
            if (_known < keys)
            {
                _rows.Grow(keys, _known);
                _rows.AsSpan(_known, keys - _known).Fill(-1);
                _known = keys;
            }
            long* rows = _rows.Pointer;
            if (!latest.Open.IsEmpty) Give(item, latest);
            if (item.Runs == 0) return;
            latest.PutLast(rows, readsRight ? (long)Hold(item) << 32 : 0);
            // (The last batch is being read: it is held anyway.)
            if (readsRight && _bytes - _held[^1]!.Bytes > _most) LetGo();
        }

        // The rows that are open given the rows here, by several threads where they are many: nothing here is written meanwhile.
        private void Give(Item item, LatestRows latest)
        {
            int[] given = new int[Math.Max(1, _held.Count)]; // the batches here as pieces of the stretch; without columns of theirs any will do
            if (readsRight)
            {
                for (int b = 0; b < _held.Count; b++)
                {
                    if (_held[b] is { } batch) given[b] = item.Add(batch);
                }
            }
            int rows = latest.Open.Length, chunks = (rows + OpenRows - 1) / OpenRows;
            if (chunks == 1) Some(0);
            else WorkGroup.For(0, chunks, options.Workers, Some);

            void Some(int chunk)
            {
                int start = chunk * OpenRows;
                item.Give(latest, start, Math.Min(OpenRows, rows - start), _rows.Pointer, readsRight ? given : null, _first);
            }
        }

        // Holds the batches of the stretch: what is added to the number of one there for its number here. The first may be the last one held.
        private int Hold(Item item)
        {
            int from = _held.Count > 0 && _held[^1] == item.Pieces[0] ? 1 : 0, before = _first + _held.Count - 1 - from;
            for (int p = from; p < item.Runs; p++)
            {
                HeldBatch batch = item.Pieces[p];
                batch.Hold();
                _held.Add(batch);
                _bytes += batch.Bytes;
            }
            return before;
        }

        // Where all keys lead the order only the first left rows can have their match before the stretch, and it is the last row that came.
        private void Follow(Item item, LatestRows latest)
        {
            if (_last is { } batch && !latest.Open.IsEmpty && item.LeadsWith(batch, _lastRow))
            {
                int piece = readsRight ? item.Add(batch) : 1, first = latest.FirstRun;
                foreach (int row in latest.Open)
                {
                    if (row >= first) break;
                    item.Give(row, piece, _lastRow);
                }
            }
            if (latest.Last[0] < 0) return;
            var (from, at) = Item.At(latest.Last[0]);
            item.Pieces[from - 1].Hold();
            HeldBatch.Release(ref _last);
            (_last, _lastRow) = (item.Pieces[from - 1], at);
        }

        // Lets go of the batches none of the rows lies in, and copies the rows out of those with few of them, those with the fewest first, until half of what may be held is: a batch is copied
        // where that frees half of it at least. What is held is looked at again once it is twice as much, so the work is a share of the reading.
        private void LetGo()
        {
            int batches = _held.Count;
            int[] count = new int[batches];
            Count(_rows.AsSpan(0, _known), count, _first);
            for (int b = 0; b < batches - 1; b++)
            {
                if (count[b] == 0 && _held[b] is not null) Free(b);
            }
            long read = _held[^1]!.Bytes, most = Math.Max(1, options.AheadBytes / HeldShare), held = _bytes - read;
            bool[] copied = new bool[batches];
            int rows = 0;
            foreach (int b in Enumerable.Range(0, batches - 1).Where(b => _held[b] is not null).OrderBy(Part))
            {
                if (held <= most / 2 || Part(b) > 0.5) break;
                copied[b] = true;
                rows += count[b];
                held -= (long)(_held[b]!.Bytes * (1 - Part(b)));
            }
            if (rows > 0) Copy(copied, rows);
            while (_held[0] is null)
            {
                _held.RemoveAt(0);
                _first++;
            }
            _most = Math.Max(most, 2 * (_bytes - read));

            double Part(int batch) => (double)count[batch] / _held[batch]!.Rows;

            void Free(int batch)
            {
                _bytes -= _held[batch]!.Bytes;
                _held[batch]!.Release();
                _held[batch] = null;
            }

            void Copy(bool[] of, int rows)
            {
                using NativeArray<int> which = new(rows + 1), at = new(rows + 1), keys = new(rows + 1); // one more, that a row not wanted is written to
                Choose(_rows.AsSpan(0, _known), of, _first, which.Pointer, at.Pointer, keys.Pointer);
                HeldBatch together = Together([.. _held.Select((b, i) => of[i] ? b : null)], which, at, rows);
                // In the place of one of them: the last batch stays the one being read.
                int place = System.Array.IndexOf(of, true);
                for (int b = 0; b < of.Length; b++)
                {
                    if (of[b]) Free(b);
                }
                _held[place] = together;
                _bytes += together.Bytes;
                for (int row = 0; row < rows; row++) _rows.At(keys[row]) = (long)(_first + place) << 32 | (uint)row;
            }
        }

        // How many of the rows each batch has.
        private static void Count(ReadOnlySpan<long> rows, int[] count, int first)
        {
            foreach (long number in rows)
            {
                if (number >= 0) count[(int)(number >> 32) - first]++;
            }
        }

        // The rows that lie in one of some batches: which one, where there, and of which key. (Few of many, in no order: without a branch.)
        private static void Choose(ReadOnlySpan<long> rows, bool[] of, int first, int* which, int* at, int* keys)
        {
            int count = 0;
            for (int key = 0; key < rows.Length; key++)
            {
                long number = rows[key];
                if (number < 0) continue;
                var (batch, row) = Item.At(number);
                (which[count], at[count], keys[count]) = (batch - first, row, key);
                count += JoinKeys.One(of[batch - first]);
            }
        }

        // Rows of several batches as one.
        private HeldBatch Together(HeldBatch?[] batches, NativeArray<int> which, NativeArray<int> rows, int count)
        {
            using BlockScratch lasting = new(), scratch = new();
            int columns = join.RightSchema.FieldsList.Count;
            PieceColumn[] from = [.. Enumerable.Range(0, columns).Select(c => new PieceColumn(batches, c, share: false, lasting))];
            using BlockAppender copied = new(join.RightSchema);
            ColumnBlock[] blocks = new ColumnBlock[columns];
            for (int start = 0; start < count; start += options.BlockRows)
            {
                int length = Math.Min(options.BlockRows, count - start);
                scratch.Reset();
                for (int c = 0; c < columns; c++) blocks[c] = from[c].Rows(which.Pointer + start, rows.Pointer + start, length, scratch);
                copied.Append(blocks, length, scratch, share: false);
            }
            if (options.Merging is { } watch) Interlocked.Increment(ref watch.Together);
            return new(copied.Take(), join.RightKeys, new ByteBudget(0), wholeColumns: true, nearest.Lead); // counted here alone
        }

        public void Dispose()
        {
            foreach (HeldBatch? batch in _held) batch?.Release();
            _held.Clear();
            HeldBatch.Release(ref _last);
            Keys?.Dispose();
            _rows.Dispose();
        }
    }

    /// <summary>A column of rows that lie in several batches, each named by the batch and the row there. Read by any number of threads.</summary>
    private sealed unsafe class PieceColumn
    {
        private readonly ColumnBlock[] _pieces; // whole; those of dictionaries as they are, the others as BlockKernels.Pick takes them
        private readonly StorageType _storage = StorageType.Null;
        private readonly bool _dictionaries;

        /// <param name="pieces">The batches; null: one row that is null, the first.</param>
        /// <param name="column">The column's place in them.</param>
        /// <param name="share">Whether what is made of it may hold the batches rather than copy long strings.</param>
        /// <param name="lasting">Memory that stays as long as this.</param>
        public PieceColumn(HeldBatch?[] pieces, int column, bool share, BlockScratch lasting)
        {
            _pieces = [.. pieces.Select(p => p?.Column(column, share) ?? ColumnBlock.Nulls(1))];
            foreach (ref readonly ColumnBlock piece in _pieces.AsSpan())
            {
                if (piece.Storage != StorageType.Null) _storage = piece.Storage;
                _dictionaries |= piece.Encoding == BlockEncoding.Dictionary;
            }
            foreach (ref ColumnBlock piece in _pieces.AsSpan())
            {
                if (piece.Encoding != BlockEncoding.Dictionary) piece = BlockKernels.Pickable(piece, _storage, lasting);
            }
        }

        /// <summary><paramref name="count"/> rows (one at least): each row <paramref name="rows"/>[i] of piece <paramref name="which"/>[i].</summary>
        public ColumnBlock Rows(int* which, int* rows, int count, BlockScratch scratch)
        {
            if (_storage == StorageType.Null) return ColumnBlock.Nulls(count);
            if (!new ReadOnlySpan<int>(which, count).ContainsAnyExcept(which[0])) return BlockKernels.Take(_pieces[which[0]], rows, count, nullRows: false, scratch);
            if (!_dictionaries) return BlockKernels.Pick(_pieces, which, rows, count, _storage, scratch);
            // Of a dictionary only the rows asked for are looked up.
            ColumnBlock[] taken = [.. _pieces];
            int* at = scratch.RentPointer<int>(count), own = scratch.RentPointer<int>(count);
            new ReadOnlySpan<int>(rows, count).CopyTo(new(at, count));
            for (int p = 0; p < taken.Length; p++)
            {
                if (taken[p].Encoding != BlockEncoding.Dictionary) continue;
                int some = 0;
                for (int i = 0; i < count; i++)
                {
                    if (which[i] != p) continue;
                    (own[some], at[i]) = (rows[i], some);
                    some++;
                }
                taken[p] = some == 0 ? BlockKernels.Flatten(ColumnBlock.Nulls(1), _storage, scratch) : BlockKernels.Flatten(BlockKernels.Take(taken[p], own, some, nullRows: false, scratch), _storage, scratch);
            }
            return BlockKernels.Pick(taken, which, at, count, _storage, scratch);
        }
    }

    /// <summary>Left rows with the right one of each, as rows of the join: some of one left batch, and rows of several right ones. Read by any number of threads at once.</summary>
    private sealed unsafe class NearestChunk : IRowBlocks
    {
        private readonly HeldBatch _left;
        private readonly int _first;
        private readonly NativeArray<int>? _lefts; // null: the left rows from the first on, as they lie
        private readonly NativeArray<int> _which, _rows;
        private readonly HeldBatch[] _pieces;
        private readonly (bool Right, int Column)[] _columns;
        private readonly PieceColumn?[] _rights; // by column; null: one of the left side
        private readonly BlockScratch _lasting = new();
        private readonly bool _shareLeft;
        private int _freed;

        /// <param name="left">The left batch.</param>
        /// <param name="first">The first left row, where all from there on are given.</param>
        /// <param name="lefts">Else those given, this one's from now on.</param>
        /// <param name="which">For each the number of its match's piece, from 1 on; 0: it has none. This one's from now on.</param>
        /// <param name="rows">The match's row there, the same.</param>
        /// <param name="count">The rows.</param>
        /// <param name="pieces">The right batches; none where no column of theirs is read.</param>
        /// <param name="join">The join.</param>
        public NearestChunk(HeldBatch left, int first, NativeArray<int>? lefts, NativeArray<int> which, NativeArray<int> rows, int count, HeldBatch[] pieces, MergeJoin join)
        {
            (_left, _first, _lefts, _which, _rows, Rows, _pieces, _columns) = (left, first, lefts, which, rows, count, pieces, join.Columns);
            left.Hold();
            foreach (HeldBatch piece in pieces) piece.Hold();
            // Who shares strings holds whole batches: not for a few rows of them (the measure of the readers and of filters).
            _shareLeft = count >= left.Rows * ArrowFilter.ShareViewDataFrom;
            bool shareRight = count >= pieces.Sum(static p => (long)p.Rows) * ArrowFilter.ShareViewDataFrom;
            HeldBatch?[] all = [null, .. pieces];
            _rights = [.. _columns.Select(c => c.Right ? new PieceColumn(all, c.Column, shareRight, _lasting) : null)];
        }

        public int Rows { get; }

        // As many as the lists of the batches have on average, but for left rows as they lie.
        public long Items(int column, int start, int length)
        {
            var (right, at) = _columns[column];
            if (right) return _pieces is [] ? 0 : (long)(_pieces.Sum(p => (double)p.Blocks.Items(at, 0, p.Rows)) * length / _pieces.Sum(static p => (long)p.Rows));
            return _lefts is null ? _left.Blocks.Items(at, _first + start, length) : (long)((double)_left.Blocks.Items(at, 0, _left.Rows) * length / _left.Rows);
        }

        public ColumnBlock Block(int column, int start, int length, BlockScratch scratch)
        {
            if (_rights[column] is { } right) return right.Rows(_which.Pointer + start, _rows.Pointer + start, length, scratch);
            int at = _columns[column].Column;
            if (_lefts is not null) return BlockKernels.Take(_left.Column(at, _shareLeft), _lefts.Pointer + start, length, nullRows: false, scratch);
            ColumnBlock block = _left.Blocks.Block(at, _first + start, length, scratch);
            return _shareLeft ? block : JoinRows.Unheld(block, scratch);
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _freed, 1) != 0) return;
            _lefts?.Dispose();
            _which.Dispose();
            _rows.Dispose();
            _lasting.Dispose();
            _left.Release();
            foreach (HeldBatch piece in _pieces) piece.Release();
        }
    }
}
