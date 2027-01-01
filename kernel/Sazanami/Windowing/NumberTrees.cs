using System.Numerics;
using System.Numerics.Tensors;
using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Windowing;

/// <summary>The levels of a tree over the numbers from 0 up to a count: a value for each, and above every 64 of a level one of the next, up to one of no more than 64. All are zero where nothing was added.</summary>
internal unsafe struct NumberLevels<T>() : IDisposable where T : unmanaged
{
    public const int Shift = 6, Fan = 1 << Shift;

    private readonly NativeArray<T> _values = new();
    private fixed int _begins[6];

    /// <summary>How many levels there are; the numbers' own is the first.</summary>
    public int Count { get; private set; }

    /// <summary>Takes the numbers below <paramref name="count"/>. All values are zero before.</summary>
    public void Begin(int count)
    {
        int values = 0;
        Count = 0;
        for (int of = Math.Max(1, count); Count == 0 || of > 1; of = (of + Fan - 1) >> Shift)
        {
            _begins[Count++] = values;
            values += (of + Fan - 1) & -Fan; // whole runs: what is behind the last one is zero
        }
        if (values <= _values.Capacity) return;
        _values.Reserve(values);
        _values.Clear();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public readonly T* Level(int level) => _values.Pointer + _begins[level];

    public readonly void Dispose() => _values.Dispose();
}

/// <summary>How many values each number has, and the number of the value at any place among them in order.</summary>
internal unsafe struct PlaceTree() : IDisposable
{
    /// <summary>What a tree takes for each number.</summary>
    public const int Bytes = 5;

    private NumberLevels<int> _levels = new();

    public void Begin(int numbers) => _levels.Begin(numbers);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Add(int number, int more)
    {
        for (int level = 0; level < _levels.Count; level++, number >>= NumberLevels<int>.Shift) _levels.Level(level)[number] += more;
    }

    /// <summary>The number of the value at <paramref name="place"/>, counted from 0: there is one.</summary>
    public readonly int At(int place)
    {
        int at = 0;
        for (int level = _levels.Count - 1; level >= 0; level--)
        {
            int* values = _levels.Level(level);
            for (at <<= NumberLevels<int>.Shift; place >= values[at]; at++) place -= values[at];
        }
        return at;
    }

    public readonly void Dispose() => _levels.Dispose();
}

/// <summary>A value of each number, zero at first, and the numbers that have the greatest.</summary>
internal unsafe struct GreatestTree<T>() : IDisposable where T : unmanaged, INumber<T>
{
    private NumberLevels<T> _levels = new();

    public void Begin(int numbers) => _levels.Begin(numbers);

    public readonly T this[int number] => _levels.Level(0)[number];

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Set(int number, T value)
    {
        for (int level = 0; level < _levels.Count; level++)
        {
            T* values = _levels.Level(level);
            T had = values[number];
            if (had == value) return;
            values[number] = value;
            if (level + 1 == _levels.Count) return;
            int above = number >> NumberLevels<T>.Shift;
            T most = _levels.Level(level + 1)[above];
            if (value < most)
            {
                if (had != most) return;
                value = TensorPrimitives.Max(new ReadOnlySpan<T>(values + (above << NumberLevels<T>.Shift), NumberLevels<T>.Fan)); // it was the greatest, or one of them
            }
            number = above;
        }
    }

    /// <summary>The greatest value and the first number that has it, or with <paramref name="last"/> the last one; zero: none has any.</summary>
    public readonly (T Value, int Number) Greatest(bool last = false)
    {
        T most = TensorPrimitives.Max(new ReadOnlySpan<T>(_levels.Level(_levels.Count - 1), NumberLevels<T>.Fan));
        if (T.IsZero(most)) return (most, -1);
        int at = 0;
        for (int level = _levels.Count - 1; level >= 0; level--)
        {
            ReadOnlySpan<T> values = new(_levels.Level(level) + (at <<= NumberLevels<T>.Shift), NumberLevels<T>.Fan);
            at += last ? values.LastIndexOf(most) : values.IndexOf(most);
        }
        return (most, at);
    }

    public readonly void Dispose() => _levels.Dispose();
}
