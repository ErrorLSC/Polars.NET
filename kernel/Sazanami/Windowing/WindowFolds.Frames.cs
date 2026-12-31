using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Sazanami.Windowing;

// Folds over frames that begin and end at distances from the row. Nothing is taken out of a state again: what a sum of floating values,
// or a greatest value, was without its first row cannot be told from it. A frame is put together of two parts: the states from each
// of its first rows up to a middle, worked out backwards once, and the state of the rows from there on, which grows. Where the frame's start
// has passed the middle, its end is the next one.
internal static unsafe partial class WindowFolds
{
    /// <summary>
    /// The rows before the middle of a frame at most. Behind those of a wider one the state is put together of a <see cref="FoldTree{TFold, TState, TValue}"/>,
    /// so that neither memory nor time follow the frame's size.
    /// </summary>
    private const int Apart = 1024;

    /// <summary>
    /// The rows whose values are read at once, ahead of where they are needed. They lie anywhere in memory: a loop that does nothing else
    /// waits for many of them at a time.
    /// </summary>
    private const int Taken = 512;

    /// <summary>Writes the value of each row, over its frame, as <see cref="Run{TFold, TState, TValue}(RowPartitions, WindowSpan, TFold, TValue*, byte*, int, StrongBox{TState})"/> does. It does not depend on the number of threads.</summary>
    public static void Run<TFold, TState, TValue>(RowPartitions partitions, RowFrames frames, TFold fold, TValue* values, byte* valid, int threads)
        where TFold : struct, IFold<TState, TValue> where TState : unmanaged where TValue : unmanaged
    {
        int rows = partitions.Rows;
        if (rows == 0) return;
        if (frames.Excluded != ExcludedRows.None)
        {
            RunParts<TFold, TState, TValue>(partitions, frames, fold, values, valid, threads);
            return;
        }
        using FoldTree<TFold, TState, TValue>? tree = frames.Widest > Apart ? new(fold, partitions.Order, rows, threads) : null;
        WorkGroup.For(0, RowPartitions.Chunks(rows), threads, () => new FrameScratch<TState, TValue>(Math.Clamp(frames.Widest, 1, Apart)), (c, scratch) =>
        {
            int first = frames.UnitFrom(c * RowPartitions.ChunkRows), end = frames.UnitFrom((int)Math.Min(rows, (c + 1L) * RowPartitions.ChunkRows));
            Write(partitions.Order, rows, frames, tree, fold, first, end, scratch, values, valid);
        }, static scratch => scratch.Dispose());
    }

    /// <summary>The state itself as the value of a fold: for frames put together of several.</summary>
    private readonly struct StateOf<TFold, TState, TValue>(TFold fold) : IFold<TState, TState> where TFold : struct, IFold<TState, TValue> where TState : unmanaged where TValue : unmanaged
    {
        public TState None => fold.None;

        public void Add(ref TState state, int row) => fold.Add(ref state, row);

        public void Merge(ref TState state, in TState next) => fold.Merge(ref state, next);

        public bool Read(in TState state, out TState value)
        {
            value = state;
            return true;
        }
    }

    // Frames that rows are left out of: what is before those and what is behind them are frames of their own, whose ends never move back either.
    private static void RunParts<TFold, TState, TValue>(RowPartitions partitions, RowFrames frames, TFold fold, TValue* values, byte* valid, int threads)
        where TFold : struct, IFold<TState, TValue> where TState : unmanaged where TValue : unmanaged
    {
        int rows = partitions.Rows;
        StateOf<TFold, TState, TValue> states = new(fold);
        using FoldTree<StateOf<TFold, TState, TValue>, TState, TState>? tree = frames.Widest > Apart ? new(states, partitions.Order, rows, threads) : null;
        int most = Math.Clamp(frames.Widest, 1, Apart);
        WorkGroup.For(0, RowPartitions.Chunks(rows), threads, () => (Before: new FrameScratch<TState, TState>(most), Behind: new FrameScratch<TState, TState>(most)), (c, scratch) =>
        {
            int* order = partitions.Order, own = stackalloc int[2 * RowFrames.Step]; // once for many rows, as the parts: that they are zeroed does not matter
            int* lows = own, highs = own + RowFrames.Step;
            FrameParts* parts = stackalloc FrameParts[RowFrames.Step];
            Parts<TState> before = new(scratch.Before.Before.Pointer, scratch.Before.Read.Pointer, fold.None), behind = new(scratch.Behind.Before.Pointer, scratch.Behind.Read.Pointer, fold.None);
            TState* first = scratch.Before.Values.Pointer, second = scratch.Behind.Values.Pointer;
            for (int place = c * RowPartitions.ChunkRows, end = (int)Math.Min(rows, (c + 1L) * RowPartitions.ChunkRows), count; place < end; place += count)
            {
                count = Math.Min(RowFrames.Step, end - place);
                frames.PartsOf(place, count, parts);
                for (int k = 0; k < count; k++) (lows[k], highs[k]) = (parts[k].Low, parts[k].Cut);
                States(count, ref before, frames.FromStart, scratch.Before);
                for (int k = 0; k < count; k++) (lows[k], highs[k]) = (parts[k].Next, parts[k].High);
                States(count, ref behind, false, scratch.Behind);
                for (int k = 0; k < count; k++)
                {
                    int row = order[place + k];
                    TState state = first[k];
                    if (parts[k].Own >= 0) fold.Add(ref state, row);
                    fold.Merge(ref state, second[k]);
                    bool there = fold.Read(state, out values[row]);
                    if (valid != null) valid[row] = there ? (byte)1 : (byte)0;
                }
            }

            void States(int count, ref Parts<TState> parts, bool fromStart, FrameScratch<TState, TState> scratch)
            {
                for (int k = 0; k < count;)
                {
                    k = Slide<StateOf<TFold, TState, TValue>, TState, TState>(order, rows, lows, highs, k, count, states, ref parts, scratch.Values.Pointer, scratch.Valid.Pointer);
                    if (k < count) Begin(order, lows[k], highs[k], fromStart, tree, states, ref parts);
                }
            }
        }, static scratch =>
        {
            scratch.Before.Dispose();
            scratch.Behind.Dispose();
        });
    }

    /// <summary>A thread's: the states of the first rows of a frame, and what some units' frames come to.</summary>
    private sealed class FrameScratch<TState, TValue>(int states) : IDisposable where TState : unmanaged where TValue : unmanaged
    {
        public NativeArray<TState> Before { get; } = new(states);

        public NativeArray<TState> Read { get; } = new(Taken);

        public NativeArray<TValue> Values { get; } = new(RowFrames.Step);

        public NativeArray<byte> Valid { get; } = new(RowFrames.Step);

        public void Dispose()
        {
            Before.Dispose();
            Read.Dispose();
            Values.Dispose();
            Valid.Dispose();
        }
    }

    /// <summary>The parts of the frame at hand: <paramref name="before"/> has the states of the rows from the place <see cref="Low"/> on, each up to <see cref="Middle"/>, and <see cref="Behind"/> is that of the rows from there up to <see cref="Top"/>.</summary>
    private struct Parts<TState>(TState* before, TState* read, TState none) where TState : unmanaged
    {
        public readonly TState* Before = before;

        /// <summary>The state of each row alone, for the places from <see cref="ReadFrom"/> up to <see cref="ReadTo"/>.</summary>
        public readonly TState* Read = read;

        public int Low = 0, Middle = -1, Top = 0, ReadFrom = 0, ReadTo = 0;
        public TState Behind = none;
    }

    // The units first..end.
    private static void Write<TFold, TState, TValue>(int* order, int rows, RowFrames frames, FoldTree<TFold, TState, TValue>? tree, TFold fold, int first, int end, FrameScratch<TState, TValue> scratch, TValue* values, byte* valid)
        where TFold : struct, IFold<TState, TValue> where TState : unmanaged where TValue : unmanaged
    {
        int* own = stackalloc int[2 * RowFrames.Step]; // once for many rows: that it is zeroed does not matter
        TValue* results = scratch.Values.Pointer;
        byte* there = scratch.Valid.Pointer;
        Parts<TState> parts = new(scratch.Before.Pointer, scratch.Read.Pointer, fold.None);
        for (int unit = first, count; unit < end; unit += count) // never past the end: that may be the last number there is
        {
            int* lows = own, highs = own + RowFrames.Step;
            count = Math.Min(RowFrames.Step, end - unit);
            frames.Ends(unit, count, ref lows, ref highs);
            for (int k = 0; k < count;)
            {
                k = Slide<TFold, TState, TValue>(order, rows, lows, highs, k, count, fold, ref parts, results, there);
                if (k < count) Begin(order, lows[k], highs[k], frames.FromStart, tree, fold, ref parts);
            }
            Spread(order, unit, count, frames.UnitStarts, results, values);
            if (valid != null) Spread(order, unit, count, frames.UnitStarts, there, valid);
        }
    }

    // The frames from k on, up to the one that begins behind the middle: its number.
    [MethodImpl(MethodImplOptions.NoInlining)] // a loop of its own, whose values stay in registers
    private static int Slide<TFold, TState, TValue>(int* order, int rows, int* lows, int* highs, int k, int count, TFold fold, ref Parts<TState> parts, TValue* results, byte* there)
        where TFold : struct, IFold<TState, TValue> where TState : unmanaged where TValue : unmanaged
    {
        int middle = parts.Middle, top = parts.Top;
        TState* before = parts.Before - parts.Low;
        TState* read = parts.Read - parts.ReadFrom;
        int readTo = parts.ReadTo;
        TState behind = parts.Behind;
        for (; k < count; k++)
        {
            int start = lows[k], finish = highs[k];
            if (start >= finish)
            {
                there[k] = fold.Read(fold.None, out results[k]) ? (byte)1 : (byte)0;
                continue;
            }
            if (start > middle) break;
            for (; top < finish; top++)
            {
                if (top == readTo)
                {
                    Read<TFold, TState, TValue>(order, top, readTo = top + Math.Min(rows - top, Taken), fold, parts.Read);
                    (parts.ReadFrom, parts.ReadTo) = (top, readTo);
                    read = parts.Read - top;
                }
                fold.Merge(ref behind, read[top]);
            }
            if (start < middle)
            {
                TState state = before[start];
                fold.Merge(ref state, behind);
                there[k] = fold.Read(state, out results[k]) ? (byte)1 : (byte)0;
            }
            else there[k] = fold.Read(behind, out results[k]) ? (byte)1 : (byte)0;
        }
        (parts.Top, parts.Behind) = (top, behind);
        return k;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void Read<TFold, TState, TValue>(int* order, int from, int to, TFold fold, TState* read) where TFold : struct, IFold<TState, TValue> where TState : unmanaged where TValue : unmanaged
    {
        for (int i = from; i < to; i++)
        {
            TState row = fold.None;
            fold.Add(ref row, order[i]);
            read[i - from] = row;
        }
    }

    // A middle for a frame that begins behind the last one.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void Begin<TFold, TState, TValue>(int* order, int start, int finish, bool stays, FoldTree<TFold, TState, TValue>? tree, TFold fold, ref Parts<TState> parts)
        where TFold : struct, IFold<TState, TValue> where TState : unmanaged where TValue : unmanaged
    {
        // A start that stays needs no states before the middle.
        int middle = stays ? start : start + Math.Min(finish - start, Apart);
        TState* before = parts.Before;
        TState next = fold.None;
        for (int i = middle - 1; i >= start; i--)
        {
            TState row = fold.None;
            fold.Add(ref row, order[i]);
            fold.Merge(ref row, next);
            before[i - start] = next = row;
        }
        bool wide = tree is not null && finish - middle > Apart;
        (parts.Low, parts.Middle, parts.Top) = (start, middle, wide ? finish : middle);
        parts.Behind = wide ? tree!.Of(middle, finish) : fold.None;
        if (parts.Top < parts.ReadFrom || parts.Top > parts.ReadTo) parts.ReadFrom = parts.ReadTo = parts.Top;
    }

    /// <summary>Writes what each of some units comes to at the places of its rows.</summary>
    internal static void Spread<T>(int* order, int unit, int count, int* units, T* results, T* values) where T : unmanaged
    {
        if (units == null)
        {
            for (int k = 0; k < count; k++) values[order[unit + k]] = results[k];
            return;
        }
        for (int k = 0; k < count; k++)
        {
            T value = results[k];
            for (int i = units[unit + k], next = units[unit + k + 1]; i < next; i++) values[order[i]] = value;
        }
    }

    /// <summary>The states of runs of places, and of runs of those: that of any run of places is put together of few.</summary>
    private sealed class FoldTree<TFold, TState, TValue> : IDisposable where TFold : struct, IFold<TState, TValue> where TState : unmanaged where TValue : unmanaged
    {
        private const int Shift = 5, Fan = 1 << Shift, Taken = RowPartitions.ChunkRows >> Shift; // by a thread at a time

        private readonly TFold _fold;
        private readonly int* _order;
        private readonly List<NativeArray<TState>> _levels = []; // the first one's states are of Fan places each, the next one's of Fan of those

        public FoldTree(TFold fold, int* order, int rows, int threads)
        {
            _fold = fold;
            _order = order;
            try
            {
                for (int count = rows >> Shift; count > 0; count >>= Shift)
                {
                    TState* below = _levels.Count == 0 ? null : _levels[^1].Pointer;
                    NativeArray<TState> level = new(count);
                    _levels.Add(level);
                    TState* states = level.Pointer;
                    WorkGroup.For(0, (count + Taken - 1) / Taken, threads, c =>
                    {
                        for (int n = c * Taken, to = Math.Min(count, n + Taken); n < to; n++)
                        {
                            TState state = fold.None;
                            for (int i = n << Shift, end = i + Fan; i < end; i++)
                            {
                                if (below == null) fold.Add(ref state, order[i]);
                                else fold.Merge(ref state, below[i]);
                            }
                            states[n] = state;
                        }
                    });
                }
            }
            catch
            {
                Dispose();
                throw;
            }
        }

        /// <summary>The state of the rows at the places from <paramref name="low"/> up to <paramref name="high"/>.</summary>
        public TState Of(int low, int high)
        {
            TState state = _fold.None;
            int first = (int)(((long)low + Fan - 1) >> Shift), end = high >> Shift;
            if (first >= end)
            {
                for (int i = low; i < high; i++) _fold.Add(ref state, _order[i]);
                return state;
            }
            for (int i = low; i < first << Shift; i++) _fold.Add(ref state, _order[i]);
            Take(ref state, 0, first, end);
            for (int i = end << Shift; i < high; i++) _fold.Add(ref state, _order[i]);
            return state;
        }

        private void Take(ref TState state, int level, int low, int high)
        {
            TState* states = _levels[level].Pointer;
            int first = (low + Fan - 1) >> Shift, end = high >> Shift;
            if (first >= end) (first, end) = (high, high);
            else (first, end) = (first << Shift, end << Shift);
            for (int n = low; n < first; n++) _fold.Merge(ref state, states[n]);
            if (first < end) Take(ref state, level + 1, first >> Shift, end >> Shift);
            for (int n = end; n < high; n++) _fold.Merge(ref state, states[n]);
        }

        public void Dispose()
        {
            foreach (NativeArray<TState> level in _levels) level.Dispose();
        }
    }
}
