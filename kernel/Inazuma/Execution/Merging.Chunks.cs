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

// A batch held with its key columns, and the pairs made as rows.
internal sealed partial class MergedRows
{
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
