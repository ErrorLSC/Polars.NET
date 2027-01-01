using System.Runtime.CompilerServices;

namespace Kaminari.Sazanami.Blocks;

/// <summary>What is read from a <see cref="Shape"/> (the first three) or a <see cref="Tally"/> (the others).</summary>
internal enum NumberStatistic : byte
{
    /// <summary>How far the numbers lean to one side, corrected for a sample; null over fewer than three, or where all are equal.</summary>
    Skewness,

    /// <summary>How heavy their ends are beside those of a normal distribution (0), corrected for a sample; null over fewer than four, or where all are equal.</summary>
    Kurtosis,

    /// <summary>The same as it is, not corrected; null over one, or where all are equal.</summary>
    PopulationKurtosis,

    /// <summary>The sum, what each addition rounds away being added up beside it.</summary>
    Sum,

    /// <summary>That sum by how many there are.</summary>
    Mean,

    Product,
}

/// <summary>A state that numbers go into one by one, and from which several statistics are read.</summary>
internal interface INumberState<TSelf> : IMoments<TSelf> where TSelf : unmanaged, INumberState<TSelf>
{
    void Add(double value);

    /// <summary>The statistic, which is one of this state's; false where there is none: no numbers, or too few or too equal ones for it.</summary>
    bool Read(NumberStatistic statistic, out double value);
}

/// <summary>The mean of some numbers and the second, third and fourth powers of their distances from it, added up (Welford, Pébay).</summary>
internal struct Shape : INumberState<Shape>
{
    private double _values, _mean, _squares, _cubes, _fourths;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Add(double value)
    {
        double before = _values, count = before + 1, apart = value - _mean, part = apart / count, part2 = part * part, square = apart * part * before;
        _mean += part;
        _fourths += square * part2 * (count * count - 3 * count + 3) + 6 * part2 * _squares - 4 * part * _cubes;
        _cubes += square * part * (count - 2) - 3 * part * _squares;
        _squares += square;
        _values = count;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Merge(in Shape other)
    {
        if (other._values == 0) return;
        if (_values == 0)
        {
            this = other;
            return;
        }
        double a = _values, b = other._values, count = a + b, apart = other._mean - _mean, part = apart / count, part2 = part * part, square = apart * part * a * b;
        _fourths += other._fourths + square * part2 * (a * a - a * b + b * b) + 6 * part2 * (a * a * other._squares + b * b * _squares) + 4 * part * (a * other._cubes - b * _cubes);
        _cubes += other._cubes + square * part * (a - b) + 3 * part * (a * other._squares - b * _squares);
        _squares += other._squares + square;
        _mean += part * b;
        _values = count;
    }

    public readonly bool Read(NumberStatistic statistic, out double value)
    {
        double n = _values;
        value = statistic switch
        {
            NumberStatistic.Skewness => Math.Sqrt(n / _squares) * (_cubes / _squares) * (Math.Sqrt(n * (n - 1)) / (n - 2)),
            NumberStatistic.Kurtosis => (n - 1) / ((n - 2) * (n - 3)) * ((n + 1) * (n * (_fourths / _squares / _squares)) - 3 * (n - 1)),
            NumberStatistic.PopulationKurtosis => n * (_fourths / _squares / _squares) - 3,
            _ => throw new ArgumentOutOfRangeException(nameof(statistic)),
        };
        return _squares != 0 && n > statistic switch { NumberStatistic.Skewness => 2, NumberStatistic.Kurtosis => 3, _ => 1 };
    }
}

/// <summary>The sum of some numbers with what its additions rounded away beside it (Knuth's two-sum), and their product.</summary>
internal struct Tally : INumberState<Tally>
{
    private double _values, _sum, _rest, _product;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Add(double value)
    {
        Take(value);
        _product = _values == 0 ? value : _product * value;
        _values++;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Merge(in Tally other)
    {
        if (other._values == 0) return;
        Take(other._sum);
        _rest += other._rest;
        _product = _values == 0 ? other._product : _product * other._product;
        _values += other._values;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void Take(double value)
    {
        double sum = _sum + value, taken = sum - _sum;
        _rest += _sum - (sum - taken) + (value - taken);
        _sum = sum;
    }

    public readonly bool Read(NumberStatistic statistic, out double value)
    {
        // (Beyond a double, or not a number, the sum says so itself: what it rounded away is NaN then.)
        double sum = double.IsFinite(_sum) ? _sum + _rest : _sum;
        value = statistic switch
        {
            NumberStatistic.Sum => sum,
            NumberStatistic.Mean => sum / _values,
            NumberStatistic.Product => _product,
            _ => throw new ArgumentOutOfRangeException(nameof(statistic)),
        };
        return _values > 0;
    }
}
