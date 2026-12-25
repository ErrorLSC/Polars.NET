using System.Collections.Concurrent;
using System.Numerics;
using System.Runtime.ExceptionServices;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Joining;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// A grouping done as its rows come, where they come group after group (in an order its keys lead): the input is stages of its
/// own, run as the groups are asked for and never held whole. The pipeline that reads the groups enters its stage with them, some
/// at a time, in the order of the rows.
/// </summary>
/// <param name="Input">The stages that give the rows to group.</param>
/// <param name="InputSchema">Their columns: the inputs of <paramref name="Sink"/>, in its order.</param>
/// <param name="Sink">What the groups are made of: the keys and the aggregates someone reads, the groups in no order asked for (they come in the rows').</param>
/// <param name="Columns">For each column the reading pipeline has, in its order: which of the grouping's it is (keys, then aggregates); -1: none of them (the numbers of its rows).</param>
/// <param name="Keys">Where the keys lie among the input's columns, in the order the rows are known to come sorted by them.</param>
/// <param name="Names">The columns those keys are, as the plan names them.</param>
/// <param name="Order">How each is sorted.</param>
/// <param name="Checks">The table whose said order the rows' leans on, where it has that checked (<see cref="IBatchSource.ChecksOrder"/>): the keys are then checked as they are read. Null: they are trusted.</param>
internal sealed record GroupedInput(Stage[] Input, Schema InputSchema, AggregateSink Sink, int[] Columns, int[] Keys, string[] Names, SortKey[] Order, string? Checks) : StageEntry
{
    public override IStageEntry Start(EngineOptions options) => new GroupedRows(this, options);
}

/// <summary>
/// One run of a <see cref="GroupedInput"/>: the groups, some at a time, each lot a table of its own that whoever reads it frees, in
/// the order of the rows. A group is never in two lots, so each aggregate is of all its rows.
/// </summary>
/// <remarks>
/// <para>
/// The thread that reads the groups reads the input too, and cuts it into items where a group ends: the rows of a batch from where the
/// item before ended, and the first rows of the next batch that go on with its last group (the last row of a batch tells where its
/// group ends in the next: a look ahead at neighbouring rows, which leans on no order). An item is grouped by any thread, into lots of
/// its own (<see cref="GroupFiller"/>), and the items' lots are taken in the order of the rows (<see cref="OrderedQueue{T}"/>,
/// <see cref="EngineOptions.GroupAhead"/> items ahead). No two items share a group, so nothing of two threads is ever put together.
/// </para>
/// <para>
/// Where the rows not cut off yet are twice <see cref="EngineOptions.MorselRows"/> or more, and the next batch goes on with their
/// last group whole, they are no item: the reading thread groups them alone, and that group batch by batch, once the items before
/// them are taken, and items begin again where it ends. So what is held follows the threads and the rows of a batch, never the rows
/// of a group or of the table: the batches of the items ahead and their lots, counted as they are taken and let go, and no item
/// begun while they hold more than <see cref="EngineOptions.AheadBytes"/> (but the one the reader waits for; what an item's lots
/// will hold is taken to be what the last one's held, a row). With one thread that is given no number of items ahead
/// there are none at all: it groups batch by batch, and holds the batch at hand and the one before it.
/// </para>
/// <para>
/// A group starts at each row that has not the key of the row above it (<see cref="MergeKeys.RunStarts"/>): no key is hashed or
/// looked up, the groups are numbered as they start and their keys listed (<see cref="AggregateTable.AppendRuns"/>). Rows of one key
/// that do not come together, in a table whose said order is false, are so many groups. Where the keys' kind has its rows
/// compared by a call for each pair (<see cref="MergeKeys.TiesAtOnce"/>), a table finds its groups by hashing the keys instead.
/// </para>
/// </remarks>
internal sealed class GroupedRows : IStageEntry
{
    private readonly GroupedInput _grouped;
    private readonly EngineOptions _options;
    private readonly IBatchStream _input;
    private readonly OrderCheck? _check;
    private readonly OrderedQueue<List<SharedRows>?>? _ahead; // the items at work; null: one thread groups, without any
    private readonly ByteBudget? _budget; // what the batches and lots of the items may hold; null without items
    private double _lotBytes; // the bytes of an item's lots for each of its rows, as the last one done had them
    private readonly ConcurrentBag<GroupFiller> _fillers = []; // the threads', those not at work
    private readonly StopFlag _stop = new();
    private readonly Queue<SharedRows> _ready = new(); // lots to hand on, before all others
    private readonly List<SharedRows> _made = []; // by the reading thread, on their way there
    private readonly List<Piece> _open = []; // the item that is not cut yet: its last group may go on
    private long _openRows;
    private GroupFiller? _mine; // the reading thread's own
    private Held? _before; // the batch read last
    private bool _alone; // the open rows end in a group too long for an item: the reading thread groups it
    private bool _ended;
    private ExceptionDispatchInfo? _failed; // what the input failed with, thrown once the items of the rows before it are taken

    public GroupedRows(GroupedInput grouped, EngineOptions options)
    {
        (_grouped, _options) = (grouped, options);
        bool items = options.Workers > 1 || options.GroupAhead > 0;
        if (items) _budget = new(options.AheadBytes);
        // The input's stream has a count of its own for what its threads hold ahead of the grouping.
        ByteBudget? ahead = ResultStream.Ahead(_budget);
        if (options.Watch is { } watch) (watch.Bytes, watch.Input) = (_budget, ahead);
        _input = new ResultStream(grouped.Input, grouped.InputSchema, options, feeds: true, ahead);
        _check = grouped.Checks is null ? null : new(grouped.Order);
        if (!items) return;
        // The reading thread has the input to read and the groups' reader to serve: it groups the item it waits for where no thread
        // has begun it, and no later one.
        _ahead = new(options.GroupAhead > 0 ? options.GroupAhead : options.Workers, options.Workers, help: false, opened: false, dropped: static lots => Free(lots));
    }

    /// <exception cref="InvalidDataException">The rows, whose order is checked, do not come in it.</exception>
    public async ValueTask<SharedRows?> NextAsync(bool async, CancellationToken cancellationToken)
    {
        using CancellationTokenRegistration stopping = cancellationToken.UnsafeRegister(static stop => ((StopFlag)stop!).Set(), _stop);
        while (true)
        {
            if (_ready.TryDequeue(out SharedRows? lot)) return lot;
            if (_ahead is not null)
            {
                // One item at least, whatever is held: the groups' reader is whom the budget waits for.
                while (!_ended && !_alone && _ahead.HasRoom && (_ahead.Count == 0 || _budget!.HasRoom)) await CutAsync(async, cancellationToken).ConfigureAwait(false);
                if (_ahead.Count > 0)
                {
                    List<SharedRows>? lots = await _ahead.TakeAsync(async).ConfigureAwait(false);
                    if (lots is null || _stop.IsSet)
                    {
                        Free(lots);
                        throw new OperationCanceledException(cancellationToken);
                    }
                    foreach (SharedRows made in lots) _ready.Enqueue(made);
                    continue;
                }
            }
            if (_ended)
            {
                _failed?.Throw();
                return null;
            }
            await FillAsync(async, cancellationToken).ConfigureAwait(false);
        }
    }

    // Reads a batch and cuts where the group of the last row before it ends: what is open up to there is an item.
    private async ValueTask CutAsync(bool async, CancellationToken cancellationToken)
    {
        Held? batch = null;
        int head = 0;
        try
        {
            batch = await ReadAsync(async, cancellationToken).ConfigureAwait(false);
            // How many of its first rows have the key of the last row before it.
            if (batch is not null && _before is not null) head = batch.Keys.EqualPrefix(_before.Keys, _before.Rows - 1);
        }
        catch (Exception e) when (!cancellationToken.IsCancellationRequested)
        {
            // The rows before it come first, or their failure; the open ones, whose last group is not whole, never.
            batch?.Release();
            _failed = ExceptionDispatchInfo.Capture(e);
            _ended = true;
            Close();
            return;
        }
        catch
        {
            batch?.Release();
            throw;
        }
        if (batch is null)
        {
            _ended = true;
            Fork();
            Release(ref _before);
            return;
        }
        if (head > 0) Open(batch, 0, head);
        if (head < batch.Rows)
        {
            Fork();
            Open(batch, head, batch.Rows);
        }
        else if (_openRows >= 2L * _options.MorselRows)
        {
            _alone = true;
            if (_options.Watch is { } watch) Interlocked.Increment(ref watch.Alone);
        }
        Release(ref _before);
        _before = batch;
    }

    private void Open(Held batch, int from, int to)
    {
        batch.Hold();
        _open.Add(new(batch, from, to));
        _openRows += to - from;
    }

    // The open rows are an item: grouped by whoever is free, in their place among the others.
    private void Fork()
    {
        if (_open.Count == 0) return;
        Piece[] pieces = [.. _open];
        // What its lots will hold is not known before they are made: taken to be what the last item's held, a row.
        long lots = (long)(Volatile.Read(ref _lotBytes) * _openRows);
        _budget!.Take(lots);
        _open.Clear();
        _openRows = 0;
        if (_options.Watch is { } watch) Interlocked.Increment(ref watch.Items);
        _ahead!.Fork(() => Run(pieces, lots));
    }

    private void Close()
    {
        foreach (Piece piece in _open) piece.Batch.Release();
        _open.Clear();
        _openRows = 0;
    }

    // On any thread: the groups of an item, as lots; null when no one wants them any more.
    private List<SharedRows>? Run(Piece[] pieces, long expected)
    {
        List<SharedRows> lots = [];
        GroupFiller? filler = null;
        try
        {
            if (_stop.IsSet) return null;
            _options.Watch?.Item?.Invoke();
            if (!_fillers.TryTake(out filler)) filler = new(_grouped, _options, _budget);
            for (int p = 0; p < pieces.Length; p++)
            {
                if (filler.Add(pieces[p].Batch, p > 0 ? pieces[p - 1].Batch : null, pieces[p].From, pieces[p].To, lots, _stop)) continue;
                Free(lots);
                filler.Reset();
                _fillers.Add(filler);
                return null;
            }
            filler.Finish(lots);
            _fillers.Add(filler);
            long rows = 0, bytes = 0;
            foreach (Piece piece in pieces) rows += piece.To - piece.From;
            foreach (SharedRows lot in lots) bytes += ((Groups)lot.Blocks).Bytes;
            Volatile.Write(ref _lotBytes, (double)bytes / rows);
            return lots;
        }
        catch
        {
            Free(lots);
            filler?.Dispose(); // it holds a part of these rows
            throw;
        }
        finally
        {
            _budget!.Give(expected); // the lots made are counted as they are
            foreach (Piece piece in pieces) piece.Batch.Release();
        }
    }

    // The reading thread groups: every batch where it is the one thread, else the open rows and the batches their last group goes on
    // over, up to its end.
    private async ValueTask FillAsync(bool async, CancellationToken cancellationToken)
    {
        _mine ??= new(_grouped, _options, _budget);
        try
        {
            if (_open.Count > 0)
            {
                for (int p = 0; p < _open.Count; p++) _mine.Add(_open[p].Batch, p > 0 ? _open[p - 1].Batch : null, _open[p].From, _open[p].To, _made, null);
                Close();
                return;
            }
            Held? batch = await ReadAsync(async, cancellationToken).ConfigureAwait(false);
            if (batch is null)
            {
                _ended = true;
                _mine.Finish(_made);
                Release(ref _before);
                return;
            }
            try
            {
                if (_ahead is null) _mine.Add(batch, _before, 0, batch.Rows, _made, null); // whatever the groups: there are no items
                else
                {
                    int head = _mine.AddRun(batch, _before!);
                    if (head < batch.Rows)
                    {
                        _mine.Finish(_made);
                        _alone = false;
                        Open(batch, head, batch.Rows);
                    }
                }
            }
            catch
            {
                batch.Release();
                throw;
            }
            Release(ref _before);
            _before = batch;
        }
        finally
        {
            foreach (SharedRows lot in _made) _ready.Enqueue(lot);
            _made.Clear();
        }
    }

    // The next batch that has rows, its keys checked to come in order where the source asks for that.
    private async ValueTask<Held?> ReadAsync(bool async, CancellationToken cancellationToken)
    {
        while (await _input.ReadAsync(async, cancellationToken).ConfigureAwait(false) is { } batch)
        {
            if (batch.Length == 0)
            {
                batch.Dispose();
                continue;
            }
            if (_check is not null)
            {
                try
                {
                    Check(batch, _check);
                }
                catch
                {
                    batch.Dispose();
                    throw;
                }
            }
            Held held = new(batch, _grouped.Keys, _budget); // its own from here, also where that fails
            if (_options.Watch is { } watch && !held.Keys.ByAddress) Interlocked.Increment(ref watch.ThroughArrays);
            return held;
        }
        return null;
    }

    private void Check(RecordBatch batch, OrderCheck check)
    {
        var columns = new OrderColumn[_grouped.Keys.Length];
        for (int k = 0; k < columns.Length; k++) columns[k] = new(batch.Column(_grouped.Keys[k]));
        if (check.Check(columns, 0, batch.Length, out OrderBreak broken)) return;
        SortKey key = _grouped.Order[broken.Key];
        throw new InvalidDataException(
            $"Row {broken.Row} of the rows a grouping reads sorts before the row above it by '{_grouped.Names[broken.Key]}' (key {broken.Key + 1} of the order): {broken.Value} after {broken.Previous}, while the rows "
            + $"were taken to come sorted by it {(key.Descending ? "descending" : "ascending")}, nulls {(key.NullsFirst ? "first" : "last")}, as the table '{_grouped.Checks}' says, and the groups are made as the rows come in that order. "
            + $"Give or open the table '{_grouped.Checks}' with DeclaredOrder.Ignore to have the grouping done without it.");
    }

    private static void Release(ref Held? held)
    {
        held?.Release();
        held = null;
    }

    private static void Free(List<SharedRows>? lots)
    {
        if (lots is null) return;
        foreach (SharedRows lot in lots) lot.Release();
        lots.Clear();
    }

    public void Dispose()
    {
        _stop.Set();
        _ahead?.Dispose(); // no thread is at work after it: an item not begun ends at its first look at the flag
        Free(_made);
        while (_ready.TryDequeue(out SharedRows? lot)) lot.Release();
        Close();
        Release(ref _before);
        _mine?.Dispose();
        _mine = null;
        while (_fillers.TryTake(out GroupFiller? filler)) filler.Dispose();
        _input.Dispose();
        _check?.Dispose();
    }

    /// <summary>Rows of a batch that are grouped together, with others or not: those from <paramref name="From"/> to before <paramref name="To"/>. Whoever has one holds its batch.</summary>
    private readonly record struct Piece(Held Batch, int From, int To);

    /// <summary>
    /// What one thread groups rows with: the table at hand, handed on where a group ends once it holds
    /// <see cref="EngineOptions.GroupRows"/>, and at the end of what it is given. Rows are added in their order, each piece after the
    /// one above it. One thread's at a time.
    /// </summary>
    private sealed class GroupFiller(GroupedInput grouped, EngineOptions options, ByteBudget? budget) : IDisposable
    {
        private readonly BlockScratch _scratch = new();
        private readonly NativeArray<ulong> _mask = new(); // of the block at hand: the rows that start a group
        private readonly NativeArray<int> _starts = new(); // and which they are
        private AggregateTable? _table; // the groups not handed on yet
        private bool _byRuns; // whether the table at hand takes its groups from where they start
        private int _handed; // the groups of the last table handed on

        /// <summary>
        /// Groups the rows of <paramref name="batch"/> from <paramref name="from"/> to before <paramref name="to"/>, the lots that get
        /// full on the way added to <paramref name="lots"/>. False: stopped on the way (<paramref name="stop"/>). <paramref name="above"/>:
        /// the batch whose last row lies above the first of this one, where rows of it are in the table at hand (it tells whether row
        /// 0 goes on with its group); else null.
        /// </summary>
        public bool Add(Held batch, Held? above, int from, int to, List<SharedRows> lots, StopFlag? stop)
        {
            int start = from;
            while (start < to)
            {
                if (stop is { IsSet: true }) return false;
                if (_table is { Groups: > 0 } full && full.Held >= options.GroupRows)
                {
                    // Up to where the group of the last row ends: here, where the next row is of another one.
                    var (last, row) = start > 0 ? (batch, start - 1) : (above!, above!.Rows - 1);
                    int end = Math.Min(to, batch.Keys.RunEnd(start, last.Keys, row));
                    for (; start < end; start += Math.Min(options.BlockRows, end - start)) Append(batch, above, start, Math.Min(options.BlockRows, end - start));
                    if (end < to) Finish(lots);
                }
                else
                {
                    int length = Math.Min(options.BlockRows, to - start);
                    Append(batch, above, start, length);
                    start += length;
                }
            }
            return true;
        }

        /// <summary>
        /// Adds the first rows of <paramref name="batch"/> that go on with the group of the last row of <paramref name="above"/>, the
        /// last one added: up to where that group ends, which is returned (the rows of the batch: it may go on). The keys are looked
        /// at once, a block at a time, as they are for the rows of any group.
        /// </summary>
        public int AddRun(Held batch, Held above)
        {
            if (!_byRuns)
            {
                int end = batch.Keys.EqualPrefix(above.Keys, above.Rows - 1);
                for (int start = 0; start < end; start += options.BlockRows) Append(batch, above, start, Math.Min(options.BlockRows, end - start));
                return end;
            }
            for (int start = 0; start < batch.Rows; start += options.BlockRows)
            {
                int length = Math.Min(options.BlockRows, batch.Rows - start), first = Append(batch, above, start, length, run: true);
                if (first < length) return start + first;
            }
            return batch.Rows;
        }

        // Rows of a batch into the table. With `run` only those before the first that starts a group: which that is, among them, is returned (`length` without one).
        private int Append(Held batch, Held? above, int start, int length, bool run = false)
        {
            if (_table is null)
            {
                _table = new(grouped.Sink);
                _table.Begin(0);
                // As many groups as the lot before had, and what one more block may bring.
                if (_handed > 0) _table.Expect(_handed + options.BlockRows);
                // For the table's life: its keys are listed as the groups begin, or found by their hashes.
                _byRuns = batch.Keys.TiesAtOnce;
            }
            if (!_byRuns)
            {
                Rows(0, length, default, hashed: true);
                return length;
            }
            // Where each group starts: at a row that has not the key of the row above it. The first row of a batch goes by the last of the
            // batch above, and the first of a table starts one whatever is above it.
            _mask.Reserve(Masks.Words(length));
            _starts.Reserve(length);
            Span<ulong> mask = _mask.AsSpan(0, Masks.Words(length));
            batch.Keys.RunStarts(start, length, mask);
            if (_table.Groups == 0 || start == 0 && (above is null || !batch.Keys.Ties(0, above.Keys, above.Rows - 1))) mask[0] |= 1;
            if (run)
            {
                int first = mask.IndexOfAnyExcept(0UL);
                first = first < 0 ? length : (first << 6) + BitOperations.TrailingZeroCount(mask[first]);
                if (first > 0) Rows(0, first, [], hashed: false);
                return first;
            }
            Span<int> starts = _starts.Span;
            int count = 0;
            for (int w = 0; w < mask.Length; w++)
            {
                for (ulong bits = mask[w]; bits != 0; bits &= bits - 1) starts[count++] = (w << 6) + BitOperations.TrailingZeroCount(bits);
            }
            starts = starts[..count];
            if ((long)count * options.RunRows > length) Rows(0, length, starts, hashed: false);
            else
            {
                // Long runs (EngineOptions.RunRows), each alone: an aggregate is then made of a run of values at once, not row by row.
                int from = 0;
                bool begins = false; // the rows above the first start go on with the last group
                foreach (int first in starts)
                {
                    if (first > from) Rows(from, first - from, begins ? [0] : [], hashed: false);
                    (from, begins) = (first, true);
                }
                Rows(from, length - from, begins ? [0] : [], hashed: false);
            }
            return length;

            // Some of them, from `from` on: the rows of `begin` each start a group, or the keys tell the groups (`hashed`).
            void Rows(int from, int rows, ReadOnlySpan<int> begin, bool hashed)
            {
                _scratch.Reset();
                Span<ColumnBlock> blocks = _scratch.Rent<ColumnBlock>(grouped.InputSchema.FieldsList.Count);
                for (int c = 0; c < blocks.Length; c++) blocks[c] = batch.Blocks.Block(c, start + from, rows, _scratch);
                if (hashed) _table!.Append(blocks, rows, _scratch);
                else _table!.AppendRuns(blocks, rows, begin, _scratch);
            }
        }

        /// <summary>The groups at hand as rows, theirs who reads them: none without any.</summary>
        public void Finish(List<SharedRows> lots)
        {
            if (_table is not { } table) return;
            _table = null;
            try
            {
                if (table.Groups == 0)
                {
                    table.Dispose();
                    return;
                }
                _handed = table.Groups;
                table.Settle(threads: 1);
                lots.Add(new(new Groups(table, grouped.Columns, budget), table.Groups));
            }
            catch
            {
                table.Dispose();
                throw;
            }
        }

        /// <summary>Drops the groups at hand: their rows were not all added.</summary>
        public void Reset()
        {
            _table?.Dispose();
            _table = null;
        }

        public void Dispose()
        {
            Reset();
            _scratch.Dispose();
            _mask.Dispose();
            _starts.Dispose();
        }
    }

    /// <summary>A batch of the input while its rows are grouped: the last one to let go of it frees it. Read by any number of threads at once.</summary>
    private sealed class Held
    {
        private readonly RecordBatch _batch;
        private readonly ByteBudget? _budget;
        private readonly long _bytes;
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
                Keys = new([.. keys.Select(batch.Column)], pins: Blocks.Pins); // after the blocks are open: opening lets go of what was held in place
                if (budget is null) return;
                _bytes = ArrowSizes.AboutBytes(batch);
                (_budget = budget).Take(_bytes);
            }
            catch
            {
                Free();
                throw;
            }
        }

        public ArrowBlocks Blocks { get; } = new();

        public MergeKeys Keys { get; }

        public int Rows => _batch.Length;

        public void Hold() => Interlocked.Increment(ref _holders);

        public void Release()
        {
            if (Interlocked.Decrement(ref _holders) == 0) Free();
        }

        private void Free()
        {
            _budget?.Give(_bytes);
            Blocks.Dispose();
            _batch.Dispose();
        }
    }

    /// <summary>The groups of a table as the rows a pipeline reads: its columns are those of the table it asked for. Read by any number of threads at once.</summary>
    private sealed class Groups : IRowBlocks
    {
        private readonly AggregateTable _table;
        private readonly int[] _columns;
        private readonly ByteBudget? _budget;
        private int _disposed;

        /// <param name="table">The groups, settled: this one's from now on.</param>
        /// <param name="columns">Which of the table's columns each column is.</param>
        /// <param name="budget">Counts the bytes of the table while it is held; null: no one does.</param>
        public Groups(AggregateTable table, int[] columns, ByteBudget? budget)
        {
            (_table, _columns) = (table, columns);
            if (budget is null) return;
            // As the tables put aside are counted: a row of a common size for each group, more where long strings take more.
            Bytes = table.Held * IPartialGathering.BytesOfARow;
            (_budget = budget).Take(Bytes);
        }

        /// <summary>The bytes of the table, about, where they are counted.</summary>
        public long Bytes { get; }

        public int Rows => _table.Groups;

        public ColumnBlock Block(int column, int start, int length, BlockScratch scratch) => _table.Block(_columns[column], start, length, scratch);

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
            _budget?.Give(Bytes);
            _table.Dispose();
        }
    }
}
