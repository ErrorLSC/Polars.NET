using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Windowing;

/// <summary>The median of the distances of a frame's values from their median (<see cref="AggregateKernels.MedianDistance"/>).</summary>
/// <param name="doubles">The value of each number.</param>
/// <param name="once">Whether each value counts once.</param>
internal unsafe struct FrameDeviation(double* doubles, bool once) : IFrameState<double>
{
    public const int Bytes = PlaceCursor.Bytes + PlaceTree.Bytes;

    private PlaceCursor _places = new(once);
    private PlaceTree _tree = new();
    private FrameNumbers _numbers;
    private int _below; // how many of the distances up to the median of them, or to the last row's, were of values below the median

    public void Begin(in FrameNumbers numbers)
    {
        _numbers = numbers;
        _places.Begin(numbers.Count);
        _tree.Begin(numbers.Count);
    }

    public void Add(int number)
    {
        if (_places.Add(number) != 0) _tree.Add(number, 1);
    }

    public void Remove(int number)
    {
        if (_places.Remove(number) != 0) _tree.Add(number, -1);
    }

    public bool Read(in FrameParts parts, out double value)
    {
        value = double.NaN;
        int total = _places.Total;
        if (total == 0) return false;
        var (place, part) = AggregateKernels.PlaceBetween(0.5, total);
        double at = doubles[_numbers.Of(_places.Go(place))], median = AggregateKernels.Between(at, part > 0 ? doubles[_numbers.Of(_places.Next(place))] : at, part);
        if (!double.IsFinite(median)) return true; // (at least half of the distances are NaN)
        var (below, equal) = _places.Around;
        // The values below the median and the others: distances go up from it on both sides. The least place + 1 of them are `first` of those below, once found, and the rest above.
        int above = median <= at ? below : below + equal, first = Math.Max(0, place + 1 - (total - above)), last = Math.Min(place + 1, above);
        // (Mostly near where it was for the row before: looked for from there, in steps that grow until it is passed, and then between.)
        int guess = Math.Clamp(_below, first, last), step = 1, side = 0;
        while (first < last)
        {
            int middle = step == 0 ? (first + last) >>> 1 : Math.Clamp(guess, first, last - 1);
            bool isHere = median - ValueAt(above - 1 - middle) >= ValueAt(above + place - middle) - median; // or before; false for a NaN, which is the largest
            if (isHere) last = middle;
            else first = middle + 1;
            if (step == 0) continue;
            int way = isHere ? -1 : 1;
            if (side == -way) step = 0;
            else (side, guess, step) = (way, middle + way * step, 2 * step);
        }
        _below = first;
        double here = Math.Max(first > 0 ? median - ValueAt(above - first) : 0, first <= place ? ValueAt(above + place - first) - median : 0);
        if (part > 0)
        {
            double next = first < above ? median - ValueAt(above - 1 - first) : double.NaN;
            if (place + 1 - first < total - above && ValueAt(above + place + 1 - first) - median is var right && (right < next || double.IsNaN(next))) next = right;
            here = AggregateKernels.Between(here, next, part);
        }
        value = here;
        return true;
    }

    private readonly double ValueAt(int place) => doubles[_numbers.Of(_tree.At(place))];

    public readonly void Dispose()
    {
        _places.Dispose();
        _tree.Dispose();
    }
}

/// <summary>The value of a frame that comes most often, as a row that has it: of several the least, or with <paramref name="greatest"/> the greatest.</summary>
internal struct FrameMode(ValueNumbers values, bool greatest) : IFrameState<int>
{
    public const int Bytes = 5;

    private GreatestTree<int> _counts = new();
    private FrameNumbers _numbers;

    public void Begin(in FrameNumbers numbers) => _counts.Begin((_numbers = numbers).Count);

    public void Add(int number) => _counts.Set(number, _counts[number] + 1);

    public void Remove(int number) => _counts.Set(number, _counts[number] - 1);

    public readonly bool Read(in FrameParts parts, out int value)
    {
        int number = _counts.Greatest(greatest).Number;
        value = number < 0 ? -1 : values.RowOf(_numbers.Of(number));
        return number >= 0;
    }

    public readonly void Dispose() => _counts.Dispose();
}

/// <summary>How often each number comes; none has any at first.</summary>
internal unsafe struct NumberCounts() : IDisposable
{
    public const int Bytes = 4;

    private readonly NativeArray<int> _counts = new();

    /// <summary>Takes the numbers below <paramref name="numbers"/>. No count is left before.</summary>
    public void Begin(int numbers)
    {
        if (numbers <= _counts.Capacity) return;
        _counts.Reserve(numbers);
        _counts.Clear();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public readonly ref int Of(int number) => ref _counts.At(number);

    public readonly void Dispose() => _counts.Dispose();
}

/// <summary>The entropy of a frame's values (<see cref="ValueCounts.Entropy(Int128, long)"/>).</summary>
/// <param name="once">Whether each value counts once.</param>
internal struct FrameEntropy(bool once) : IFrameState<double>
{
    private NumberCounts _counts = new();
    private Int128 _weights;
    private long _total;

    public void Begin(in FrameNumbers numbers)
    {
        _counts.Begin(numbers.Count);
        (_weights, _total) = (0, 0);
    }

    public void Add(int number)
    {
        int had = _counts.Of(number)++;
        if (once && had > 0) return;
        _total++;
        if (had > 0) _weights += ValueCounts.Weight(had + 1) - ValueCounts.Weight(had);
    }

    public void Remove(int number)
    {
        int left = --_counts.Of(number);
        if (once && left > 0) return;
        _total--;
        if (left > 0) _weights -= ValueCounts.Weight(left + 1) - ValueCounts.Weight(left);
    }

    public readonly bool Read(in FrameParts parts, out double value)
    {
        value = _total == 0 ? 0 : ValueCounts.Entropy(_weights, _total);
        return _total != 0;
    }

    public readonly void Dispose() => _counts.Dispose();
}

/// <summary>How many different values a frame has.</summary>
internal struct FrameDistinct() : IFrameState<uint>
{
    private NumberCounts _counts = new();
    private uint _total;

    public void Begin(in FrameNumbers numbers)
    {
        _counts.Begin(numbers.Count);
        _total = 0;
    }

    public void Add(int number) => _total += _counts.Of(number)++ == 0 ? 1u : 0;

    public void Remove(int number) => _total -= --_counts.Of(number) == 0 ? 1u : 0;

    public readonly bool Read(in FrameParts parts, out uint value)
    {
        value = _total;
        return true;
    }

    public readonly void Dispose() => _counts.Dispose();
}

/// <summary>
/// A fold over each value of a frame once, in the order of the values: a tree of states over their numbers, of which those above a value that comes or goes are put together anew. So nothing is taken out of a state.
/// </summary>
internal unsafe struct FrameFold<TFold, TState, TValue>(TFold fold, ValueNumbers values) : IFrameState<TValue> where TFold : struct, IFold<TState, TValue> where TState : unmanaged where TValue : unmanaged
{
    private readonly NativeArray<TState> _tree = new(); // the one of all is 1, those of n are 2n and 2n + 1
    private NumberCounts _counts = new();
    private FrameNumbers _numbers;
    private int _leaves;

    /// <summary>What a state takes for each number.</summary>
    public static int Bytes => NumberCounts.Bytes + 3 * sizeof(TState);

    public void Begin(in FrameNumbers numbers)
    {
        _numbers = numbers;
        _counts.Begin(numbers.Count);
        _leaves = (int)System.Numerics.BitOperations.RoundUpToPowerOf2((uint)Math.Max(1, numbers.Count));
        if (2L * _leaves > _tree.Capacity) _tree.Reserve(checked(2 * _leaves));
        // (What is left of states without rows need not be the one that none went into.)
        _tree.AsSpan(0, 2 * _leaves).Fill(fold.None);
    }

    public void Add(int number)
    {
        if (_counts.Of(number)++ > 0) return;
        TState state = fold.None;
        fold.Add(ref state, values.RowOf(_numbers.Of(number)));
        Set(number, state);
    }

    public void Remove(int number)
    {
        if (--_counts.Of(number) == 0) Set(number, fold.None);
    }

    private void Set(int number, in TState state)
    {
        TState* tree = _tree.Pointer;
        int at = _leaves + number;
        tree[at] = state;
        for (at >>= 1; at > 0; at >>= 1)
        {
            TState both = tree[2 * at];
            fold.Merge(ref both, tree[2 * at + 1]);
            tree[at] = both;
        }
    }

    public readonly bool Read(in FrameParts parts, out TValue value) => fold.Read(_tree.At(1), out value);

    public readonly void Dispose()
    {
        _tree.Dispose();
        _counts.Dispose();
    }
}
