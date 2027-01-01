using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Windowing;

/// <summary>
/// The value at a place among those of a frame in order, for places that change little from one row to the next: one of the numbers is kept with how many values lie below it, and the next place is looked for from there, over
/// about as many values as have entered and left since.
/// </summary>
/// <param name="once">Whether each value counts once, however often it comes.</param>
internal unsafe struct PlaceCursor(bool once) : IDisposable
{
    private readonly NativeArray<int> _counts = new();
    private NumberSet _there = new();
    private int* _count;
    private int _at, _below;

    /// <summary>What a cursor takes for each number.</summary>
    public const int Bytes = 5;

    /// <summary>How many values there are.</summary>
    public int Total { get; private set; }

    /// <summary>How many of them lie below the one <see cref="Go"/> went to last, and how many are equal to it.</summary>
    public readonly (int Below, int Equal) Around => (_below, Count(_at));

    public void Begin(int numbers)
    {
        _there.Begin(numbers);
        if (numbers > _counts.Capacity || _count == null)
        {
            _counts.Reserve(Math.Max(1, numbers));
            _counts.Clear(); // (empty, it has no counts: what is there from before is zero)
            _count = _counts.Pointer;
        }
        (_at, _below, Total) = (0, 0, 0);
    }

    /// <summary>How many more there are with it: 1, or 0 for one that does not count again.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int Add(int number)
    {
        bool isNew = _count[number]++ == 0;
        if (isNew) _there.Add(number);
        int more = once && !isNew ? 0 : 1;
        Total += more;
        _below += number < _at ? more : 0;
        return more;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int Remove(int number)
    {
        bool isLast = --_count[number] == 0;
        if (isLast) _there.Remove(number);
        int fewer = once && !isLast ? 0 : 1;
        Total -= fewer;
        _below -= number < _at ? fewer : 0;
        return fewer;
    }

    private readonly int Count(int number) => once ? Math.Min(1, _count[number]) : _count[number];

    /// <summary>The number of the value at a place, from 0 to before <see cref="Total"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int Go(int place)
    {
        while (place < _below)
        {
            _at = _there.Previous(_at);
            _below -= Count(_at);
        }
        for (int count; place >= _below + (count = Count(_at));)
        {
            _below += count;
            _at = _there.Next(_at);
        }
        return _at;
    }

    /// <summary>The number of the value behind the place <see cref="Go"/> went to last: there is one.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public readonly int Next(int place) => place + 1 < _below + Count(_at) ? _at : _there.Next(_at);

    public readonly void Dispose()
    {
        _counts.Dispose();
        _there.Dispose();
    }
}

/// <summary>What lies a part of the way through the values of a frame, between two of them (<see cref="QuantileRule.Between"/>).</summary>
/// <param name="doubles">The value of each number (<see cref="ValueNumbers.Doubles"/>).</param>
/// <param name="rule">Which.</param>
/// <param name="once">Whether each value counts once.</param>
internal unsafe struct FrameQuantile(double* doubles, QuantileRule rule, bool once) : IFrameState<double>
{
    private PlaceCursor _places = new(once);
    private FrameNumbers _numbers;
    private readonly double _fraction = rule.Fraction;

    public void Begin(in FrameNumbers numbers) => _places.Begin((_numbers = numbers).Count);

    public void Add(int number) => _places.Add(number);

    public void Remove(int number) => _places.Remove(number);

    public bool Read(in FrameParts parts, out double value)
    {
        value = 0;
        if (_places.Total == 0) return false;
        var (place, part) = AggregateKernels.PlaceBetween(_fraction, _places.Total);
        double at = doubles[_numbers.Of(_places.Go(place))];
        value = AggregateKernels.Between(at, part > 0 ? doubles[_numbers.Of(_places.Next(place))] : at, part);
        return true;
    }

    public readonly void Dispose() => _places.Dispose();
}

/// <summary>The value of a frame whose share of its values reaches a fraction, as a row that has it.</summary>
internal struct FramePlaced(ValueNumbers values, QuantileRule rule, bool once) : IFrameState<int>
{
    private PlaceCursor _places = new(once);
    private FrameNumbers _numbers;
    private int _total = -1, _place; // (places are worked out in decimals: once for frames of as many values)

    public void Begin(in FrameNumbers numbers) => _places.Begin((_numbers = numbers).Count);

    public void Add(int number) => _places.Add(number);

    public void Remove(int number) => _places.Remove(number);

    public bool Read(in FrameParts parts, out int value)
    {
        value = -1;
        if (_places.Total == 0) return false;
        if (_total != _places.Total) (_total, _place) = (_places.Total, rule.At(_places.Total).Place);
        value = values.RowOf(_numbers.Of(_places.Go(_place)));
        return true;
    }

    public readonly void Dispose() => _places.Dispose();
}
