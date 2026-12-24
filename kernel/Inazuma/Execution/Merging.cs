using System.Runtime.ExceptionServices;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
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
/// of the left side and one of the right. One thread pairs (<c>Sazanami/Joining</c>'s <c>MergePairs</c>); whoever reads a run of
/// pairs takes the columns it needs by them, on its own thread. Of the right side the rows of one key are held where they go on
/// over the end of a batch, copied together; nothing else of either side but the batches at hand.
/// </summary>
internal sealed class MergedRows(MergeJoin join, EngineOptions options) : IStageEntry
{
    private readonly IBatchStream _left = new ResultStream(join.Left, join.LeftSchema, options, feeds: true), _right = new ResultStream(join.Right, join.RightSchema, options, feeds: true);
    private readonly MergePairs _pairs = new(join.Order, join.Kind, join.NullsEqual);
    private readonly OrderCheck? _checkLeft = join.ChecksLeft is null ? null : new(join.Order), _checkRight = join.ChecksRight is null ? null : new(join.Order);
    private MergeState _state;
    private Held? _l, _r; // the left batch at hand; the right one, or the rows of one key put together
    private Held? _behind; // the right batch a run of equal keys ended in, read on from _behindStart once the run is done with
    private int _behindStart;
    private bool _wholeRun; // _r is the rows of one key
    private bool _rightEnded;
    private ExceptionDispatchInfo? _failure; // of a side, met after rows that come before it were paired

    /// <summary>The next pairs, as rows to read by blocks, held for the caller (<see cref="SharedRows.Release"/>); null at the end.</summary>
    /// <exception cref="InvalidDataException">A side whose order is checked gave rows that do not come in it.</exception>
    public async ValueTask<SharedRows?> NextAsync(bool async, CancellationToken cancellationToken)
    {
        _failure?.Throw();
        while (true)
        {
            if (_l is null)
            {
                if ((_l = await ReadAsync(_left, join.LeftKeys, _checkLeft, async, cancellationToken).ConfigureAwait(false)) is null) return null;
                _state.NextLeft();
            }
            if (_r is null && !_rightEnded)
            {
                if ((_r = await ReadAsync(_right, join.RightKeys, _checkRight, async, cancellationToken).ConfigureAwait(false)) is null) _rightEnded = true;
                else
                {
                    _wholeRun = false;
                    _state.NextRight();
                }
            }
            // Without right rows only rows that need no match are left.
            if (_r is null && join.Kind is MergeKind.Inner or MergeKind.Semi) return null;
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
                    case MergeStop.RunDone:
                        Release(ref _r);
                        if (_behind is not null)
                        {
                            (_r, _behind, _wholeRun) = (_behind, null, false);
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
            if (chunk is not null) return new(chunk, chunk.Rows);
        }
    }

    // Pairs on from where the merge stands, until a batch ends or the pairs are as many as a thread takes; null: none were made.
    private unsafe Chunk? Pair(out MergeStop stop)
    {
        int capacity = options.MorselRows;
        int* lefts = (int*)NativeMemoryPool.Alloc((long)capacity * sizeof(int)), rights = _pairs.HasRights ? (int*)NativeMemoryPool.Alloc((long)capacity * sizeof(int)) : null;
        try
        {
            Span<int> ofLeft = new(lefts, capacity), ofRight = new(rights, rights == null ? 0 : capacity);
            stop = _r is null
                ? _pairs.Rest(_l!.Rows, ref _state, ofLeft, ofRight, out int count)
                : _pairs.Next(_l!.Keys, _r.Keys, _wholeRun, moreRight: !_rightEnded, ref _state, ofLeft, ofRight, out count);
            if (count == 0)
            {
                NativeMemoryPool.Free(lefts);
                NativeMemoryPool.Free(rights);
                return null;
            }
            return new(_l, _r, lefts, rights, count, join.Columns);
        }
        catch
        {
            NativeMemoryPool.Free(lefts);
            NativeMemoryPool.Free(rights);
            throw;
        }
    }

    // The rows of the left row's key go on to the end of the right batch: they are put together with those that follow in the batches
    // behind it, and are the right side at hand until a left row of another key comes.
    private async ValueTask GatherRunAsync(bool async, CancellationToken cancellationToken)
    {
        Held first = _r!;
        using BlockAppender run = new(join.RightSchema);
        using BlockScratch scratch = new();
        Append(first, _state.Right, first.Rows - _state.Right);
        while (true)
        {
            if (await ReadAsync(_right, join.RightKeys, _checkRight, async, cancellationToken).ConfigureAwait(false) is not { } next)
            {
                _rightEnded = true;
                break;
            }
            int more;
            try
            {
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
        Held whole = new(run.Take(), join.RightKeys);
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

    // The next batch of a side that has rows, its keys checked to come in order where the side's source asks for that.
    private async ValueTask<Held?> ReadAsync(IBatchStream side, int[] keys, OrderCheck? check, bool async, CancellationToken cancellationToken)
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
                    Check(batch, keys, check, side == _left);
                }
                catch
                {
                    batch.Dispose();
                    throw;
                }
            }
            return new(batch, keys); // its own from here, also where that fails
        }
        return null;
    }

    private void Check(RecordBatch batch, int[] keys, OrderCheck check, bool left)
    {
        var columns = new OrderColumn[keys.Length];
        for (int k = 0; k < keys.Length; k++) columns[k] = new(batch.Column(keys[k]));
        if (check.Check(columns, 0, batch.Length, out OrderBreak broken)) return;
        string table = (left ? join.ChecksLeft : join.ChecksRight)!, column = left ? join.Names[broken.Key].Left : join.Names[broken.Key].Right;
        SortKey key = join.Order[broken.Key];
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
        Release(ref _l);
        Release(ref _r);
        Release(ref _behind);
        _left.Dispose();
        _right.Dispose();
        _checkLeft?.Dispose();
        _checkRight?.Dispose();
    }

    /// <summary>A batch of a side while pairs of its rows are read: the last one to let go of it frees it.</summary>
    private sealed class Held
    {
        private readonly RecordBatch _batch;
        private readonly BlockScratch _lasting = new();
        private readonly ColumnBlock[] _columns; // each whole
        private readonly ColumnBlock[] _copied; // the same, their long strings held by no one: who takes them copies them
        private int _holders = 1;

        /// <param name="batch">The batch, this one's from now on.</param>
        /// <param name="keys">Where the keys lie in it.</param>
        public Held(RecordBatch batch, int[] keys)
        {
            _batch = batch;
            try
            {
                Blocks.Open([.. Enumerable.Range(0, batch.ColumnCount).Select(batch.Column)], views: true);
                _columns = [.. Enumerable.Range(0, batch.ColumnCount).Select(c => Blocks.Block(c, 0, batch.Length, _lasting))];
                _copied = [.. _columns.Select(c => JoinRows.Unheld(c, _lasting))];
                Keys = new([.. keys.Select(batch.Column)]);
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

        /// <summary>All rows of a column; <paramref name="share"/>: what is made of them may hold the batch rather than copy long strings.</summary>
        public ColumnBlock Column(int column, bool share) => share ? _columns[column] : _copied[column];

        public void Hold() => Interlocked.Increment(ref _holders);

        public void Release()
        {
            if (Interlocked.Decrement(ref _holders) == 0) Free();
        }

        private void Free()
        {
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

        /// <param name="left">The left batch.</param>
        /// <param name="right">The right rows the pairs are of.</param>
        /// <param name="lefts">The left rows, this one's memory from now on.</param>
        /// <param name="rights">The right row of each, or -1; the same.</param>
        /// <param name="count">The pairs.</param>
        /// <param name="columns">Of each column the side and its place there.</param>
        public Chunk(Held left, Held? right, int* lefts, int* rights, int count, (bool Right, int Column)[] columns)
        {
            (_left, _right, Rows, _columns) = (left, right, count, columns);
            _lefts = lefts;
            _rights = rights;
            ReadOnlySpan<int> ofLeft = new(lefts, count), ofRight = new(rights, rights == null ? 0 : count);
            _inPlace = ofLeft[^1] - ofLeft[0] == count - 1 && !Repeats(ofLeft);
            _unmatched = ofRight.Contains(-1);
            // Who shares strings holds the whole batch: not for a few rows of it (the measure of the readers and of filters).
            _shareLeft = count >= left.Rows * ArrowFilter.ShareViewDataFrom;
            _shareRight = right is not null && count >= right.Rows * ArrowFilter.ShareViewDataFrom;
            left.Hold();
            right?.Hold();

            static bool Repeats(ReadOnlySpan<int> rows)
            {
                for (int i = 1; i < rows.Length; i++)
                {
                    if (rows[i] == rows[i - 1]) return true;
                }
                return false;
            }
        }

        public int Rows { get; }

        public ColumnBlock Block(int column, int start, int length, BlockScratch scratch)
        {
            var (right, at) = _columns[column];
            if (right)
            {
                return _right is null ? ColumnBlock.Nulls(length) : BlockKernels.Take(_right.Column(at, _shareRight), _rights + start, length, _unmatched, scratch);
            }
            if (!_inPlace) return BlockKernels.Take(_left.Column(at, _shareLeft), _lefts + start, length, nullRows: false, scratch);
            ColumnBlock block = _left.Blocks.Block(at, _lefts[0] + start, length, scratch);
            return _shareLeft ? block : JoinRows.Unheld(block, scratch);
        }

        public void Dispose()
        {
            NativeMemoryPool.Free(_lefts);
            NativeMemoryPool.Free(_rights);
            _lefts = _rights = null;
            _left.Release();
            _right?.Release();
        }
    }
}
