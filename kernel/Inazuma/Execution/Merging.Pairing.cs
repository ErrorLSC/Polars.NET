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

// The pairs of a left batch's rows and the right rows of their keys, made by the reading thread or as an item of work.
internal sealed partial class MergedRows
{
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
        bool GoesOn(HeldBatch last);

        /// <summary>The next batch and its first row to read; null: none is left.</summary>
        ValueTask<(HeldBatch Batch, int From)?> NextAsync(bool async, CancellationToken cancellationToken);
    }

    /// <summary>The right side as the reading thread reads it: the batches it holds for the left rows to come, then the side's stream.</summary>
    private sealed class Live(MergedRows merge) : IRights
    {
        public bool GoesOn(HeldBatch last) => merge._window.Count > 0 || !merge._rightEnded;

        public async ValueTask<(HeldBatch Batch, int From)?> NextAsync(bool async, CancellationToken cancellationToken)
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
        public bool GoesOn(HeldBatch last) => _next < rights.Length && rights[_next].Batch.Keys.Ties(0, last.Keys, last.Rows - 1);

        public ValueTask<(HeldBatch Batch, int From)?> NextAsync(bool async, CancellationToken cancellationToken) =>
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
        private HeldBatch? _l, _r; // the left batch at hand; the right one, or the rows of one key put together
        private HeldBatch? _behind; // the right batch a run of equal keys ended in, read on from _behindStart once the run is done with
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
        public void Begin(HeldBatch left)
        {
            _l = left;
            _state.NextLeft();
        }

        /// <summary>The right batch it stands in and the row it stands at, the caller's from now on; null: it stands in none, or at its end.</summary>
        public (HeldBatch Batch, int From)? GiveBack()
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
                    HeldBatch.Release(ref _l);
                    break;
                }
                Chunk? chunk = Pair(out MergeStop stop);
                try
                {
                    switch (stop)
                    {
                        case MergeStop.LeftEnd:
                            HeldBatch.Release(ref _l);
                            break;
                        case MergeStop.RightEnd:
                            HeldBatch.Release(ref _r);
                            break;
                        case MergeStop.RunAtEnd:
                            await GatherRunAsync(async, cancellationToken).ConfigureAwait(false);
                            break;
                        case MergeStop.Product:
                            break; // the same batches, on from the left rows taken
                        case MergeStop.RunDone:
                            HeldBatch.Release(ref _r);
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
            HeldBatch first = _r!;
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
            HeldBatch whole = new(run.Take(), join.RightKeys, merge._budget, wholeColumns: true);
            HeldBatch.Release(ref _r);
            (_r, _wholeRun) = (whole, true);
            _state.NextRight();

            // Copied whole: a run holds none of the batches it came from.
            void Append(HeldBatch from, int start, int length)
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
            HeldBatch.Release(ref _l);
            HeldBatch.Release(ref _r);
            HeldBatch.Release(ref _behind);
            rights.Dispose();
        }
    }
}
