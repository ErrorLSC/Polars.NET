using System.Numerics;
using Apache.Arrow;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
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
/// One run of a <see cref="GroupedInput"/>: the groups, some at a time, each lot a table of its own that whoever reads it frees.
/// One thread groups. A table is handed on where a group ends, once it holds <see cref="EngineOptions.GroupRows"/>: a group is
/// never in two of them, so each aggregate is of all its rows. Nothing of the input is held but the batch at hand and the one
/// before it (the last row grouped tells where its group ends).
/// </summary>
/// <remarks>
/// A group starts at each row that has not the key of the row above it (<see cref="MergeKeys.RunStarts"/>): no key is hashed or
/// looked up, the groups are numbered as they start and their keys listed (<see cref="AggregateTable.AppendRuns"/>). Rows of one key
/// that do not come together, in a table whose said order is false, are so many groups. Where the keys' kind has its rows
/// compared by a call for each pair (<see cref="MergeKeys.TiesAtOnce"/>), the table finds the groups by hashing the keys instead.
/// </remarks>
internal sealed class GroupedRows(GroupedInput grouped, EngineOptions options) : IStageEntry
{
    private readonly IBatchStream _input = new ResultStream(grouped.Input, grouped.InputSchema, options, feeds: true);
    private readonly OrderCheck? _check = grouped.Checks is null ? null : new(grouped.Order);
    private readonly BlockScratch _scratch = new();
    private AggregateTable? _table; // the groups not handed on yet
    private Held? _batch, _before; // the batch at hand; the one before it, all of whose rows are in a table
    private int _start; // the first row of the batch at hand that is in no table yet
    private bool _ended;
    private int _handed; // the groups of the last table handed on

    /// <exception cref="InvalidDataException">The rows, whose order is checked, do not come in it.</exception>
    public async ValueTask<SharedRows?> NextAsync(bool async, CancellationToken cancellationToken)
    {
        while (true)
        {
            if (_batch is null)
            {
                if (_ended || (_batch = await ReadAsync(async, cancellationToken).ConfigureAwait(false)) is null)
                {
                    _ended = true;
                    Release(ref _before);
                    return Handed();
                }
                _start = 0;
            }
            while (_start < _batch.Rows)
            {
                if (_table is { Groups: > 0 } full && full.Held >= options.GroupRows)
                {
                    // Up to where the group of the last row ends: here, where the next row is of another one.
                    var (last, row) = _start > 0 ? (_batch, _start - 1) : (_before!, _before!.Rows - 1);
                    int end = _batch.Keys.RunEnd(_start, last.Keys, row);
                    while (_start < end) Append(Math.Min(options.BlockRows, end - _start));
                    if (end < _batch.Rows) return Handed();
                }
                else Append(Math.Min(options.BlockRows, _batch.Rows - _start));
            }
            Release(ref _before);
            (_before, _batch) = (_batch, null);
        }
    }

    // The next rows of the batch at hand into the table.
    private void Append(int length)
    {
        if (_table is null)
        {
            _table = new(grouped.Sink);
            _table.Begin(0);
            // As many groups as the lot before had, and what one more block may bring.
            if (_handed > 0) _table.Expect(_handed + options.BlockRows);
            // For the table's life: its keys are listed as the groups begin, or found by their hashes.
            _byRuns = _batch!.Keys.TiesAtOnce;
        }
        if (!_byRuns)
        {
            Rows(0, length, default, hashed: true);
            _start += length;
            return;
        }
        // Where each group starts: at a row that has not the key of the row above it. The first row of a batch goes by the last of the
        // batch before, and the first of a table starts one whatever is above it.
        _mask.Reserve(Masks.Words(length));
        _starts.Reserve(length);
        Span<ulong> mask = _mask.AsSpan(0, Masks.Words(length));
        _batch!.Keys.RunStarts(_start, length, mask);
        if (_table.Groups == 0 || _start == 0 && (_before is null || !_batch.Keys.Ties(0, _before.Keys, _before.Rows - 1))) mask[0] |= 1;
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
            foreach (int start in starts)
            {
                if (start > from) Rows(from, start - from, begins ? [0] : [], hashed: false);
                (from, begins) = (start, true);
            }
            Rows(from, length - from, begins ? [0] : [], hashed: false);
        }
        _start += length;

        // Some of them, from `from` on: the rows of `begin` each start a group, or the keys tell the groups (`hashed`).
        void Rows(int from, int rows, ReadOnlySpan<int> begin, bool hashed)
        {
            _scratch.Reset();
            Span<ColumnBlock> blocks = _scratch.Rent<ColumnBlock>(grouped.InputSchema.FieldsList.Count);
            for (int c = 0; c < blocks.Length; c++) blocks[c] = _batch!.Blocks.Block(c, _start + from, rows, _scratch);
            if (hashed) _table!.Append(blocks, rows, _scratch);
            else _table!.AppendRuns(blocks, rows, begin, _scratch);
        }
    }

    private readonly NativeArray<ulong> _mask = new(); // of the block at hand: the rows that start a group
    private readonly NativeArray<int> _starts = new(); // and which they are
    private bool _byRuns; // whether the table at hand takes its groups from where they start

    // The groups at hand as rows, theirs who reads them; null without any.
    private SharedRows? Handed()
    {
        if (_table is not { } table) return null;
        _table = null;
        try
        {
            if (table.Groups == 0)
            {
                table.Dispose();
                return null;
            }
            _handed = table.Groups;
            table.Settle(threads: 1);
            return new(new Groups(table, grouped.Columns), table.Groups);
        }
        catch
        {
            table.Dispose();
            throw;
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
            return new(batch, grouped.Keys); // its own from here, also where that fails
        }
        return null;
    }

    private void Check(RecordBatch batch, OrderCheck check)
    {
        var columns = new OrderColumn[grouped.Keys.Length];
        for (int k = 0; k < columns.Length; k++) columns[k] = new(batch.Column(grouped.Keys[k]));
        if (check.Check(columns, 0, batch.Length, out OrderBreak broken)) return;
        SortKey key = grouped.Order[broken.Key];
        throw new InvalidDataException(
            $"Row {broken.Row} of the rows a grouping reads sorts before the row above it by '{grouped.Names[broken.Key]}' (key {broken.Key + 1} of the order): {broken.Value} after {broken.Previous}, while the rows "
            + $"were taken to come sorted by it {(key.Descending ? "descending" : "ascending")}, nulls {(key.NullsFirst ? "first" : "last")}, as the table '{grouped.Checks}' says, and the groups are made as the rows come in that order. "
            + $"Give or open the table '{grouped.Checks}' with DeclaredOrder.Ignore to have the grouping done without it.");
    }

    private static void Release(ref Held? held)
    {
        held?.Dispose();
        held = null;
    }

    public void Dispose()
    {
        Release(ref _batch);
        Release(ref _before);
        _table?.Dispose();
        _table = null;
        _input.Dispose();
        _check?.Dispose();
        _scratch.Dispose();
        _mask.Dispose();
        _starts.Dispose();
    }

    /// <summary>A batch of the input while its rows are grouped.</summary>
    private sealed class Held : IDisposable
    {
        private readonly RecordBatch _batch;

        /// <param name="batch">The batch, this one's from now on.</param>
        /// <param name="keys">Where the keys lie in it.</param>
        public Held(RecordBatch batch, int[] keys)
        {
            _batch = batch;
            try
            {
                Blocks.Open([.. Enumerable.Range(0, batch.ColumnCount).Select(batch.Column)], views: true);
                Keys = new([.. keys.Select(batch.Column)]);
            }
            catch
            {
                Dispose();
                throw;
            }
        }

        public ArrowBlocks Blocks { get; } = new();

        public MergeKeys Keys { get; }

        public int Rows => _batch.Length;

        public void Dispose()
        {
            Blocks.Dispose();
            _batch.Dispose();
        }
    }

    /// <summary>The groups of a table as the rows a pipeline reads: its columns are those of the table it asked for. Read by any number of threads at once.</summary>
    private sealed class Groups(AggregateTable table, int[] columns) : IRowBlocks
    {
        public int Rows => table.Groups;

        public ColumnBlock Block(int column, int start, int length, BlockScratch scratch) => table.Block(columns[column], start, length, scratch);

        public void Dispose() => table.Dispose();
    }
}
