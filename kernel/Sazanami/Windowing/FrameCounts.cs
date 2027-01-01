using System.Numerics;
using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Sazanami.Windowing;

/// <summary>
/// What is known of the values of a frame by their numbers (<see cref="ValueNumbers"/>): they enter and leave one by one, and nothing but whole numbers is kept of them, so that what has left leaves no trace. Empty again,
/// it is as it was at first.
/// </summary>
internal interface IFrameState<TValue> : IDisposable where TValue : unmanaged
{
    /// <summary>Goes on with frames of other values. It is empty before.</summary>
    void Begin(in FrameNumbers numbers);

    void Add(int number);

    void Remove(int number);

    /// <summary>What the values there come to; false: null. <paramref name="parts"/>: the places they are from.</summary>
    bool Read(in FrameParts parts, out TValue value);
}

/// <summary>The numbers of the values at hand, those below <paramref name="Count"/>: of a partition's, or of some of them alone, numbered anew.</summary>
/// <param name="Count">How many there are.</param>
/// <param name="First">The partition's first one among those of all.</param>
/// <param name="Names">What each is among the partition's; null: the same.</param>
internal readonly unsafe record struct FrameNumbers(int Count, int First, nint Names)
{
    /// <summary>What a number is among those of all partitions.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int Of(int number) => First + (Names == 0 ? number : ((int*)Names)[number]);
}

/// <summary>
/// Values worked out over frames by what enters and what leaves from one row to the next: the time follows the rows, not the frames' sizes. Each thread begins a piece of a partition with its first frame counted from nothing, so
/// pieces are as long as their frames are wide.
/// </summary>
internal static unsafe class FrameCounts
{
    /// <summary>What the states of all threads may take together before fewer of them work, where that is more than some bytes a row.</summary>
    private const long MostBytes = 256L << 20, MostBytesARow = 32;

    /// <summary>The pieces a thread has of a partition whose frames are wide: each counts a frame anew.</summary>
    private const int PiecesAThread = 2;

    /// <summary>How many times as many values as places at hand a partition has for those at hand to be numbered anew.</summary>
    private const int Fewer = 4;

    /// <summary>Writes the value of each row over its frame, and, unless <paramref name="valid"/> is null, whether it has one (1 or 0).</summary>
    /// <param name="partitions">The partitions.</param>
    /// <param name="frames">Their frames.</param>
    /// <param name="numbers">The values of the rows.</param>
    /// <param name="make">Makes a thread's state.</param>
    /// <param name="bytes">What a state takes for each number.</param>
    /// <param name="values">Takes the values, by row.</param>
    /// <param name="valid">Takes whether they are there.</param>
    /// <param name="threads">The threads at work.</param>
    public static void Run<TState, TValue>(RowPartitions partitions, RowFrames frames, ValueNumbers numbers, Func<TState> make, int bytes, TValue* values, byte* valid, int threads)
        where TState : struct, IFrameState<TValue> where TValue : unmanaged
    {
        if (partitions.Rows == 0) return;
        var (pieces, most) = Pieces(partitions, frames, numbers, threads);
        int workers = (int)Math.Clamp(Math.Max(MostBytes, MostBytesARow * partitions.Rows) / (bytes * most + 1), 1, threads);
        WorkGroup.For(0, pieces.Count, workers, () => new Lane<TState, TValue>(make()), (p, lane) =>
        {
            var (from, end) = pieces[p];
            int* starts = partitions.Starts;
            for (int partition = partitions.PartitionAt(from), place = from; place < end; partition++)
            {
                int next = Math.Min(end, starts[partition + 1]);
                Write(partitions, frames, numbers, partition, place, next, lane, values, valid);
                place = next;
            }
        }, static lane => lane.Dispose());
    }

    // Runs of places, and the most numbers a state is asked to hold.
    private static (List<(int From, int End)> Pieces, long Most) Pieces(RowPartitions partitions, RowFrames frames, ValueNumbers numbers, int threads)
    {
        List<(int, int)> pieces = [];
        int* starts = partitions.Starts;
        int begun = 0;
        long most = 0;
        for (int p = 0; p < partitions.Count; p++)
        {
            int from = starts[p], end = starts[p + 1], rows = end - from;
            if (rows <= RowPartitions.ChunkRows)
            {
                most = Math.Max(most, numbers.Of(p).Count);
                if (end - begun < RowPartitions.ChunkRows) continue;
                pieces.Add((begun, end));
                begun = end;
                continue;
            }
            if (begun < from) pieces.Add((begun, from));
            int length = Math.Max(RowPartitions.ChunkRows, Math.Min(rows / (PiecesAThread * threads) + 1, Math.Max(frames.Widest, numbers.Of(p).Count / 16)));
            most = Math.Max(most, Math.Min(numbers.Of(p).Count, Fewer * ((long)length + frames.Widest))); // (more are numbered anew)
            for (long at = from; at < end; at += length) pieces.Add(((int)at, (int)Math.Min(end, at + length)));
            begun = end;
        }
        if (begun < partitions.Rows) pieces.Add((begun, partitions.Rows));
        return (pieces, most);
    }

    private sealed class Lane<TState, TValue>(TState state) : IDisposable where TState : struct, IFrameState<TValue> where TValue : unmanaged
    {
        public TState State = state;

        public NativeArray<TValue> Values { get; } = new(RowFrames.Step);

        public NativeArray<byte> Valid { get; } = new(RowFrames.Step);

        /// <summary>The values at hand as they are numbered anew, place by place, and what each of these numbers was.</summary>
        public NativeArray<int> Own { get; } = new();

        public NativeArray<int> Names { get; } = new();

        /// <summary>The numbers of the partition that are at hand, as bits, and how many come before each word of those.</summary>
        public NativeArray<ulong> There { get; } = new();

        public NativeArray<int> Before { get; } = new();

        public void Dispose()
        {
            State.Dispose();
            Values.Dispose();
            Valid.Dispose();
            Own.Dispose();
            Names.Dispose();
            There.Dispose();
            Before.Dispose();
        }
    }

    // The units that begin at the places from..end of a partition.
    [SkipLocalsInit] // for a partition of few rows too: what is read of the stack's room is written before
    private static void Write<TState, TValue>(RowPartitions partitions, RowFrames frames, ValueNumbers numbers, int partition, int from, int end, Lane<TState, TValue> lane, TValue* values, byte* valid)
        where TState : struct, IFrameState<TValue> where TValue : unmanaged
    {
        bool parted = frames.Excluded != ExcludedRows.None; // each row is a unit then
        int unit = parted ? from : frames.UnitFrom(from), last = parted ? end : frames.UnitFrom(end);
        if (unit == last) return;
        int* units = parted ? null : frames.UnitStarts, order = partitions.Order, own = stackalloc int[2 * RowFrames.Step];
        FrameParts* parts = stackalloc FrameParts[RowFrames.Step];
        int lowest = frames.LowAt(units == null ? unit : units[unit]), highest = frames.HighAt(units == null ? last - 1 : units[last - 1]);
        var (first, count) = numbers.Of(partition);
        int* at = numbers.At;
        FrameNumbers named = new(count, first, 0);
        if (count / Fewer > highest - lowest)
        {
            named = Anew(at, lowest, highest, named, lane);
            at = lane.Own.Pointer - lowest;
        }
        TValue* results = lane.Values.Pointer;
        byte* there = lane.Valid.Pointer;
        ref TState state = ref lane.State;
        state.Begin(named);
        FrameParts now = new(lowest, lowest, -1, lowest, lowest);
        bool known = false;
        for (int steps; unit < last; unit += steps) // never past the end: that may be the last number there is
        {
            steps = Math.Min(RowFrames.Step, last - unit);
            if (parted) frames.PartsOf(unit, steps, parts);
            else
            {
                int* lows = own, highs = own + RowFrames.Step;
                frames.Ends(unit, steps, ref lows, ref highs);
                for (int k = 0; k < steps; k++) parts[k] = new(lows[k], highs[k], -1, highs[k], highs[k]);
            }
            for (int k = 0; k < steps; k++)
            {
                if (known && parts[k] == now)
                {
                    (results[k], there[k]) = k > 0 ? (results[k - 1], there[k - 1]) : (results[RowFrames.Step - 1], there[RowFrames.Step - 1]);
                    continue;
                }
                Move<TState, TValue>(at, ref now, parts[k], ref state);
                there[k] = state.Read(now, out results[k]) ? (byte)1 : (byte)0;
                known = true;
            }
            WindowFolds.Spread(order, unit, steps, units, results, values);
            if (valid != null) WindowFolds.Spread(order, unit, steps, units, there, valid);
        }
        Move<TState, TValue>(at, ref now, new(now.Cut, now.Cut, -1, now.High, now.High), ref state);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void Move<TState, TValue>(int* at, ref FrameParts now, in FrameParts next, ref TState state) where TState : struct, IFrameState<TValue> where TValue : unmanaged
    {
        if (now.Own >= 0) Leave<TState, TValue>(at, now.Own, now.Own + 1, ref state);
        Shift<TState, TValue>(at, now.Low, now.Cut, next.Low, next.Cut, ref state);
        Shift<TState, TValue>(at, now.Next, now.High, next.Next, next.High, ref state);
        if (next.Own >= 0) Enter<TState, TValue>(at, next.Own, next.Own + 1, ref state);
        now = next;
    }

    // From the places low..high to those from..to: neither end moves back.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void Shift<TState, TValue>(int* at, int low, int high, int from, int to, ref TState state) where TState : struct, IFrameState<TValue> where TValue : unmanaged
    {
        if (from >= high || from < low || to < high)
        {
            Leave<TState, TValue>(at, low, high, ref state);
            Enter<TState, TValue>(at, from, to, ref state);
            return;
        }
        Enter<TState, TValue>(at, high, to, ref state);
        Leave<TState, TValue>(at, low, from, ref state);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void Enter<TState, TValue>(int* at, int from, int to, ref TState state) where TState : struct, IFrameState<TValue> where TValue : unmanaged
    {
        for (; from < to; from++)
        {
            if (at[from] >= 0) state.Add(at[from]);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void Leave<TState, TValue>(int* at, int from, int to, ref TState state) where TState : struct, IFrameState<TValue> where TValue : unmanaged
    {
        for (; from < to; from++)
        {
            if (at[from] >= 0) state.Remove(at[from]);
        }
    }

    // The values at the places from..end numbered among themselves (the first one's at the start of `Own`), where they are few of their partition's: a state has no more numbers than there are places then.
    private static FrameNumbers Anew<TState, TValue>(int* at, int from, int end, in FrameNumbers numbers, Lane<TState, TValue> lane) where TState : struct, IFrameState<TValue> where TValue : unmanaged
    {
        int words = (numbers.Count + 63) >> 6, length = end - from, count = 0;
        lane.There.Reserve(words);
        lane.Before.Reserve(words);
        lane.Own.Reserve(Math.Max(1, length));
        lane.Names.Reserve(Math.Max(1, length));
        ulong* there = lane.There.Pointer;
        int* before = lane.Before.Pointer, own = lane.Own.Pointer, names = lane.Names.Pointer;
        new Span<ulong>(there, words).Clear();
        for (int i = from; i < end; i++)
        {
            if (at[i] >= 0) there[at[i] >> 6] |= 1UL << at[i];
        }
        for (int w = 0; w < words; w++)
        {
            before[w] = count;
            for (ulong left = there[w]; left != 0; left &= left - 1) names[count++] = (w << 6) + BitOperations.TrailingZeroCount(left);
        }
        for (int i = 0; i < length; i++)
        {
            int number = at[from + i];
            own[i] = number < 0 ? -1 : before[number >> 6] + BitOperations.PopCount(there[number >> 6] & ~(ulong.MaxValue << number));
        }
        return new(count, numbers.First, (nint)names);
    }
}
