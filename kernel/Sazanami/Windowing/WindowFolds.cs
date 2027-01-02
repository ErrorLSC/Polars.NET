using System.Numerics;
using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Sazanami.Windowing;

/// <summary>The rows of its partition that a row's value is worked out over.</summary>
internal enum WindowSpan
{
    /// <summary>All of them.</summary>
    Partition,

    /// <summary>Those from the first up to the row.</summary>
    ToRow,

    /// <summary>Those from the first up to the last one tied with the row.</summary>
    ToPeers,
}

/// <summary>
/// What becomes of rows taken in one after another. A run of them may be worked through in pieces side by side, whose states are
/// put together in order.
/// </summary>
internal interface IFold<TState, TValue> where TState : unmanaged where TValue : unmanaged
{
    /// <summary>The state of no rows.</summary>
    TState None { get; }

    void Add(ref TState state, int row);

    /// <summary>Takes in the rows of <paramref name="next"/>, which come behind those of <paramref name="state"/>.</summary>
    void Merge(ref TState state, in TState next);

    /// <summary>The value; false: it is null, and <paramref name="value"/> anything.</summary>
    bool Read(in TState state, out TValue value);
}

/// <summary>Folds over the rows of partitions: a value for each row, written at the row's own place.</summary>
internal static unsafe partial class WindowFolds
{
    /// <summary>
    /// Writes the value of each row, over the <paramref name="span"/> it reads. Partitions may be of any size: one that several threads
    /// work on is added up before its values are written, or begins in each piece with what came before.
    /// </summary>
    /// <param name="partitions">The rows in order.</param>
    /// <param name="span">The rows each one reads.</param>
    /// <param name="fold">What becomes of them.</param>
    /// <param name="values">By row.</param>
    /// <param name="valid">By row, whether it has a value; null: nobody asks.</param>
    /// <param name="threads">The threads at work.</param>
    /// <param name="open">What the rows before the first one come to, of a partition it goes on with (<see cref="RowPartitions.Before"/>), and after this those of the last partition; null: no rows come before these or behind them.</param>
    public static void Run<TFold, TState, TValue>(RowPartitions partitions, WindowSpan span, TFold fold, TValue* values, byte* valid, int threads, StrongBox<TState>? open = null)
        where TFold : struct, IFold<TState, TValue> where TState : unmanaged where TValue : unmanaged
    {
        int rows = partitions.Rows;
        if (rows == 0) return;
        // One thread goes through all of them at once.
        int chunks = threads == 1 ? 1 : RowPartitions.Chunks(rows);
        int[] bounds = new int[chunks + 1];
        for (int c = 1; c < chunks; c++)
        {
            int place = c * RowPartitions.ChunkRows;
            // Tied rows have one value: they stay together.
            bounds[c] = span == WindowSpan.ToPeers ? partitions.PeersFrom(place) : place;
        }
        bounds[chunks] = rows;
        int* starts = partitions.Starts, order = partitions.Order;
        // Of the partition that goes on from the chunk before: what its rows here come to, up to its end or the chunk's; of the one that
        // goes on in the next chunk (maybe the same): the same.
        TState[] heads = new TState[chunks], tails = new TState[chunks];
        if (chunks > 1 || open is not null) WorkGroup.For(0, chunks, threads, c =>
        {
            (int low, int high) = (bounds[c], bounds[c + 1]);
            heads[c] = tails[c] = fold.None;
            if (low == high) return;
            int first = partitions.PartitionAt(low), last = partitions.PartitionAt(high - 1);
            if (starts[last + 1] > high || open is not null && high == rows) Add<TFold, TState, TValue>(fold, ref tails[c], order, Math.Max(low, starts[last]), high);
            if (span == WindowSpan.Partition && starts[first] < low && starts[first + 1] <= high) Add<TFold, TState, TValue>(fold, ref heads[c], order, low, starts[first + 1]);
        });
        // What came before each chunk, of the partition open there; and all of that one.
        TState[] before = new TState[chunks], whole = new TState[chunks + 1];
        TState state = open is not null && partitions.Before.Rows > 0 ? open.Value : fold.None;
        for (int c = 0; c < chunks; c++)
        {
            before[c] = state;
            (int low, int high) = (bounds[c], bounds[c + 1]);
            if (low == high) continue;
            int last = partitions.PartitionAt(high - 1);
            if (starts[last + 1] == high && (open is null || high < rows)) state = fold.None;
            else if (starts[last] < low || last == 0 && low == 0) fold.Merge(ref state, tails[c]);
            else state = tails[c];
        }
        if (open is not null) open.Value = state;
        for (int c = chunks - 1; c >= 0; c--)
        {
            (int low, int high) = (bounds[c], bounds[c + 1]);
            if (low < high && starts[partitions.PartitionAt(low) + 1] <= high)
            {
                whole[c] = before[c];
                fold.Merge(ref whole[c], heads[c]);
            }
            else whole[c] = whole[c + 1];
        }
        WorkGroup.For(0, chunks, threads, c =>
        {
            if (bounds[c] < bounds[c + 1]) Write(partitions, span, fold, bounds[c], bounds[c + 1], before[c], whole[c], whole[c + 1], values, valid);
        });
    }

    // The rows of a chunk, one partition after another: `before` is what came before the chunk of the one open at its start, `first` all of
    // that one, `last` all of the one that goes on behind the chunk.
    private static void Write<TFold, TState, TValue>(RowPartitions partitions, WindowSpan span, TFold fold, int low, int high, in TState before, in TState first, in TState last, TValue* values, byte* valid)
        where TFold : struct, IFold<TState, TValue> where TState : unmanaged where TValue : unmanaged
    {
        int* starts = partitions.Starts, order = partitions.Order, peers = partitions.PeerStarts;
        int peer = span == WindowSpan.ToPeers ? RowPartitions.At(peers, partitions.PeerCount, low) : 0;
        for (int p = partitions.PartitionAt(low); p < partitions.Count && starts[p] < high; p++)
        {
            int from = Math.Max(low, starts[p]), end = Math.Min(high, starts[p + 1]);
            bool isOpen = starts[p] < low || p == 0 && partitions.Before.Rows > 0;
            TState state = isOpen ? before : fold.None;
            switch (span)
            {
                case WindowSpan.Partition:
                    if (isOpen) state = first;
                    else if (end < starts[p + 1]) state = last;
                    else Add<TFold, TState, TValue>(fold, ref state, order, from, end);
                    Fill(fold, state, order, from, end, values, valid);
                    break;
                case WindowSpan.ToRow:
                    Running(fold, ref state, order, from, end, values, valid);
                    break;
                default:
                    for (; peer < partitions.PeerCount && peers[peer] < end; peer++)
                    {
                        Add<TFold, TState, TValue>(fold, ref state, order, peers[peer], peers[peer + 1]);
                        Fill(fold, state, order, peers[peer], peers[peer + 1], values, valid);
                    }
                    break;
            }
        }
    }

    private static void Add<TFold, TState, TValue>(TFold fold, ref TState state, int* order, int from, int end)
        where TFold : struct, IFold<TState, TValue> where TState : unmanaged where TValue : unmanaged
    {
        TState own = state; // in registers
        for (int i = from; i < end; i++) fold.Add(ref own, order[i]);
        state = own;
    }

    private static void Fill<TFold, TState, TValue>(TFold fold, in TState state, int* order, int from, int end, TValue* values, byte* valid)
        where TFold : struct, IFold<TState, TValue> where TState : unmanaged where TValue : unmanaged
    {
        bool there = fold.Read(state, out TValue value);
        for (int i = from; i < end; i++) values[order[i]] = value;
        if (valid == null) return;
        for (int i = from; i < end; i++) valid[order[i]] = there ? (byte)1 : (byte)0;
    }

    private static void Running<TFold, TState, TValue>(TFold fold, ref TState state, int* order, int from, int end, TValue* values, byte* valid)
        where TFold : struct, IFold<TState, TValue> where TState : unmanaged where TValue : unmanaged
    {
        TState own = state;
        for (int i = from; i < end; i++)
        {
            int row = order[i];
            fold.Add(ref own, row);
            bool there = fold.Read(own, out TValue value);
            values[row] = value;
            if (valid != null) valid[row] = there ? (byte)1 : (byte)0;
        }
    }
}

/// <summary>A total and how many values it is of.</summary>
internal struct Total<T> where T : unmanaged
{
    public T Sum;
    public long Values;
}

/// <summary>A total of 128 bits, and how often it left them.</summary>
internal struct WideTotal
{
    public Int128 Sum;
    public long Carries;
    public long Values;
}

/// <summary>A value, if there was one.</summary>
internal struct Found<T> where T : unmanaged
{
    public T Value;
    public bool Any;
}

/// <summary>Which rows of a column have a value (null: all).</summary>
internal readonly unsafe struct ValidRows(ulong* valid)
{
    public bool this[int row]
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => valid == null || (valid[row >> 6] >> (row & 63) & 1) != 0;
    }
}

/// <summary>Sums of integers (booleans as bytes), which wrap in the type they are given in; over no values 0, or null.</summary>
internal readonly unsafe struct IntegerSum<TFrom, TValue>(TFrom* values, ValidRows valid, bool orNull) : IFold<Total<long>, TValue> where TFrom : unmanaged, INumber<TFrom> where TValue : unmanaged, INumber<TValue>
{
    public Total<long> None => default;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Add(ref Total<long> state, int row)
    {
        if (!valid[row]) return;
        state.Sum += long.CreateTruncating(values[row]);
        state.Values++;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Merge(ref Total<long> state, in Total<long> next) => (state.Sum, state.Values) = (state.Sum + next.Sum, state.Values + next.Values);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool Read(in Total<long> state, out TValue value)
    {
        value = TValue.CreateTruncating(state.Sum);
        return !orNull || state.Values > 0;
    }
}

/// <summary>Sums, or means, worked out in doubles.</summary>
internal readonly unsafe struct RealSum<TFrom, TValue>(TFrom* values, ValidRows valid, bool orNull, bool mean) : IFold<Total<double>, TValue> where TFrom : unmanaged, INumber<TFrom> where TValue : unmanaged, INumber<TValue>
{
    public Total<double> None => default;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Add(ref Total<double> state, int row)
    {
        if (!valid[row]) return;
        state.Sum += double.CreateTruncating(values[row]);
        state.Values++;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Merge(ref Total<double> state, in Total<double> next) => (state.Sum, state.Values) = (state.Sum + next.Sum, state.Values + next.Values);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool Read(in Total<double> state, out TValue value)
    {
        value = TValue.CreateTruncating(mean ? state.Sum / state.Values : state.Sum);
        return !orNull || state.Values > 0;
    }
}

/// <summary>Sums of decimals, exact: a total counts, not the sums on the way to it.</summary>
/// <typeparam name="T">How they are held: in 64 bits or 128.</typeparam>
/// <param name="values">Their unscaled values.</param>
/// <param name="valid">The rows with one.</param>
/// <param name="orNull">Whether a sum of no values is null.</param>
/// <param name="tooLarge">Makes the error of a total of more than 38 digits.</param>
internal readonly unsafe struct DecimalSum<T>(T* values, ValidRows valid, bool orNull, Func<Exception> tooLarge) : IFold<WideTotal, Int128> where T : unmanaged, INumber<T>
{
    public WideTotal None => default;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Add(ref WideTotal state, int row)
    {
        if (!valid[row]) return;
        AggregateKernels.AddCarrying(ref state.Sum, ref state.Carries, Int128.CreateTruncating(values[row]));
        state.Values++;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Merge(ref WideTotal state, in WideTotal next)
    {
        AggregateKernels.AddCarrying(ref state.Sum, ref state.Carries, next.Sum);
        state.Carries += next.Carries;
        state.Values += next.Values;
    }

    public bool Read(in WideTotal state, out Int128 value)
    {
        value = state.Sum;
        if (state.Carries != 0 || !DecimalMath.Fits(value, DecimalMath.MaxDigits)) throw tooLarge();
        return !orNull || state.Values > 0;
    }
}

/// <summary>The least or the greatest value.</summary>
internal readonly unsafe struct Extreme<T, TPick>(T* values, ValidRows valid) : IFold<Found<T>, T> where T : unmanaged, INumber<T> where TPick : struct, IExtremum
{
    public Found<T> None => default;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Add(ref Found<T> state, int row)
    {
        if (!valid[row]) return;
        state.Value = state.Any ? TPick.Pick(state.Value, values[row]) : values[row];
        state.Any = true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Merge(ref Found<T> state, in Found<T> next)
    {
        if (next.Any) (state.Value, state.Any) = (state.Any ? TPick.Pick(state.Value, next.Value) : next.Value, true);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool Read(in Found<T> state, out T value)
    {
        value = state.Value;
        return state.Any;
    }
}

/// <summary>How many rows have a value.</summary>
internal readonly struct ValueCount(ValidRows valid) : IFold<uint, uint>
{
    public uint None => 0;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Add(ref uint state, int row) => state += valid[row] ? 1u : 0;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Merge(ref uint state, in uint next) => state += next;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool Read(in uint state, out uint value)
    {
        value = state;
        return true;
    }
}

/// <summary>The first or the last row, of those with a value: its number, and -1 for none.</summary>
internal readonly struct RowOf(ValidRows valid, bool last) : IFold<int, int>
{
    public int None => -1;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Add(ref int state, int row) => state = (last || state < 0) && valid[row] ? row : state;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Merge(ref int state, in int next) => state = next >= 0 && (last || state < 0) ? next : state;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool Read(in int state, out int value)
    {
        value = state;
        return true;
    }
}

/// <summary>The row of the lowest of <paramref name="ranks"/> (by row) among the <paramref name="valid"/> ones, of several the first, or with <paramref name="last"/> the last; -1 for none.</summary>
internal readonly unsafe struct RankedRow(int* ranks, ValidRows valid, bool last) : IFold<int, int>
{
    public int None => -1;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Add(ref int state, int row)
    {
        if (valid[row]) Merge(ref state, row);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Merge(ref int state, in int next)
    {
        if (next >= 0 && (state < 0 || ranks[next] < ranks[state] || last && ranks[next] == ranks[state])) state = next;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool Read(in int state, out int value)
    {
        value = state;
        return true;
    }
}

/// <summary>The row of the least or the greatest string, by its bytes; -1 for none.</summary>
/// <param name="texts">Strings or binaries as views, one of each row.</param>
/// <param name="valid">The rows with one.</param>
/// <param name="greatest">Whether the greatest is asked for.</param>
internal readonly struct TextExtreme(ColumnBlock texts, ValidRows valid, bool greatest) : IFold<int, int>
{
    public int None => -1;

    public void Add(ref int state, int row)
    {
        if (valid[row]) Merge(ref state, row);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Merge(ref int state, in int next)
    {
        if (next < 0) return;
        if (state >= 0)
        {
            int order = texts.Bytes(next).SequenceCompareTo(texts.Bytes(state));
            if (greatest ? order <= 0 : order >= 0) return;
        }
        state = next;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool Read(in int state, out int value)
    {
        value = state;
        return true;
    }
}

/// <summary>Variances of numbers, or their roots (standard deviations); null over no more than <paramref name="ddof"/> values.</summary>
internal readonly unsafe struct Spread<TFrom>(TFrom* values, ValidRows valid, int ddof, bool root) : IFold<Deviation, double> where TFrom : unmanaged, INumber<TFrom>
{
    public Deviation None => default;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Add(ref Deviation state, int row)
    {
        if (valid[row]) state.Add(double.CreateTruncating(values[row]));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Merge(ref Deviation state, in Deviation next) => state.Merge(next);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool Read(in Deviation state, out double value) => state.Read(ddof, root, out value);
}

/// <summary>What <paramref name="statistic"/> says of doubles.</summary>
internal readonly unsafe struct Measured<TState>(double* values, ValidRows valid, NumberStatistic statistic) : IFold<TState, double> where TState : unmanaged, INumberState<TState>
{
    public TState None => default;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Add(ref TState state, int row)
    {
        if (valid[row]) state.Add(values[row]);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Merge(ref TState state, in TState next) => state.Merge(next);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool Read(in TState state, out double value) => state.Read(statistic, out value);
}

/// <summary>What <paramref name="measure"/> says of pairs of numbers; rows without either are none.</summary>
internal readonly unsafe struct Related(double* y, double* x, ValidRows valid, RegressionMeasure measure) : IFold<Regression, double>
{
    public Regression None => default;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Add(ref Regression state, int row)
    {
        if (valid[row]) state.Add(y[row], x[row]);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Merge(ref Regression state, in Regression next) => state.Merge(next);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool Read(in Regression state, out double value) => state.Read(measure, out value);
}
