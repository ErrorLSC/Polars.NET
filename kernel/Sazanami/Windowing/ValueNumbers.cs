using System.Collections.Concurrent;
using System.Numerics;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Windowing;

/// <summary>
/// The values of a column as numbers: in each partition from 0 on in the order of the values (as sorts have it: NaN last), equal ones alike, so that what goes by the order of the values of a frame, or by how often
/// each comes, looks at no value. Nulls may have a number too, which no row is given.
/// </summary>
internal sealed unsafe class ValueNumbers : IDisposable
{
    private readonly RowPartitions _ordered;
    private readonly NativeArray<int> _starts = new(), _at = new(), _firsts = new(), _places = new();
    private readonly NativeArray<double> _doubles = new();
    private int* _begins; // where the rows of each number begin, of all partitions' one after another

    /// <param name="ordered">The rows in the same partitions, each in the order of the values: this one's from now on, also when it throws.</param>
    /// <param name="partitions">The partitions whose places are numbered, of those rows or some of them.</param>
    /// <param name="values">The values, by row; their memory outlives this.</param>
    /// <param name="valid">The rows with a value; null: all.</param>
    /// <param name="rows">How many rows there are.</param>
    /// <param name="zerosApart">Whether -0 is a value of its own before 0, as picking a value by its place has it; else they are one.</param>
    /// <param name="threads">The threads at work.</param>
    public ValueNumbers(RowPartitions ordered, RowPartitions partitions, in ColumnBlock values, ulong* valid, int rows, bool zerosApart, int threads)
    {
        _ordered = ordered;
        try
        {
            Count = ordered.PeerCount;
            _begins = ordered.PeerStarts;
            if (zerosApart && values.Storage is StorageType.Float16 or StorageType.Float32 or StorageType.Float64) Split(values, new(valid), threads);
            int* order = ordered.Order, begins = _begins, own = partitions.Order, starts = partitions.Starts;
            int numbers = Count;
            using NativeArray<int> numberOf = new(Math.Max(1, rows));
            int* of = numberOf.Pointer;
            RowPartitions.Each(numbers, threads, (from, to) =>
            {
                for (int n = from; n < to; n++)
                {
                    for (int place = begins[n]; place < begins[n + 1]; place++) of[order[place]] = n;
                }
            });
            _at.Reserve(Math.Max(1, partitions.Rows));
            _firsts.Reserve(2 * Math.Max(1, partitions.Count));
            int* at = _at.Pointer, firsts = _firsts.Pointer;
            ValidRows has = new(valid);
            RowPartitions.Each(partitions.Count, threads, (from, to) =>
            {
                for (int p = from; p < to; p++)
                {
                    int there = ordered.PartitionAt(begins[of[own[starts[p]]]]), end = ordered.Starts[there + 1];
                    firsts[2 * p] = RowPartitions.At(begins, numbers, ordered.Starts[there]);
                    firsts[2 * p + 1] = end == ordered.Rows ? numbers : RowPartitions.At(begins, numbers, end);
                }
            });
            RowPartitions.Each(partitions.Rows, threads, (from, to) =>
            {
                for (int p = partitions.PartitionAt(from), i = from; i < to; p++)
                {
                    for (int end = Math.Min(to, starts[p + 1]), first = firsts[2 * p]; i < end; i++) at[i] = has[own[i]] ? of[own[i]] - first : -1;
                }
            });
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    /// <summary>The numbers of all partitions.</summary>
    public int Count { get; private set; }

    /// <summary>The number of the value at each place of the partitions, among those of its partition; -1: it is null.</summary>
    public int* At => _at.Pointer;

    /// <summary>The first number of a partition among those of all, and how many it has.</summary>
    public (int First, int Count) Of(int partition) => (_firsts.At(2 * partition), _firsts.At(2 * partition + 1) - _firsts.At(2 * partition));

    /// <summary>A row with the value of a number among those of all.</summary>
    public int RowOf(int number) => _ordered.Order[_begins[number]];

    /// <summary>
    /// The places of the values of each number, ascending, those of a number after another's: from <see cref="Begins"/> of it on. (-1 first, for rows that are in no partition, or null.) Made once.
    /// </summary>
    public int* Places(RowPartitions partitions, int rows, int threads)
    {
        if (_places.Capacity > 0) return _places.Pointer;
        using NativeArray<int> placeOf = new(Math.Max(1, rows));
        int* of = placeOf.Pointer, order = partitions.Order, ordered = _ordered.Order, begins = _begins, at = _at.Pointer;
        new Span<int>(of, rows).Fill(-1);
        RowPartitions.Each(partitions.Rows, threads, (from, to) =>
        {
            for (int i = from; i < to; i++) of[order[i]] = at[i] < 0 ? -1 : i;
        });
        _places.Reserve(Math.Max(1, _ordered.Rows));
        int* places = _places.Pointer;
        RowPartitions.Each(_ordered.Rows, threads, (from, to) =>
        {
            for (int i = from; i < to; i++) places[i] = of[ordered[i]];
        });
        RowPartitions.Each(Count, threads, (from, to) =>
        {
            for (int n = from; n < to; n++)
            {
                // (Equal values lie as their rows came: mostly that is the partitions' order.)
                Span<int> own = new(places + begins[n], begins[n + 1] - begins[n]);
                for (int i = 1; i < own.Length; i++)
                {
                    if (own[i - 1] < own[i]) continue;
                    own.Sort();
                    break;
                }
            }
        });
        return places;
    }

    /// <summary>Where the rows of each number, among those of all, begin, and behind the last one how many rows there are.</summary>
    public int* Begins => _begins;

    /// <summary>The value of each number, among those of all, as a double. Made once.</summary>
    public double* Doubles<T>(T* values, int threads) where T : unmanaged, INumber<T>
    {
        if (_doubles.Capacity > 0) return _doubles.Pointer;
        _doubles.Reserve(Math.Max(1, Count));
        double* doubles = _doubles.Pointer;
        RowPartitions.Each(Count, threads, (from, to) =>
        {
            for (int n = from; n < to; n++) doubles[n] = double.CreateSaturating(values[RowOf(n)]);
        });
        return doubles;
    }

    // Gives the negative zeros of each partition that has both kinds a number before the others'.
    private void Split(in ColumnBlock values, ValidRows valid, int threads)
    {
        ConcurrentBag<(int Number, int Negative)> mixed = [];
        int* order = _ordered.Order, begins = _begins;
        void* of = values.Values;
        StorageType storage = values.Storage;
        RowPartitions.Each(Count, threads, (from, to) =>
        {
            for (int n = from; n < to; n++)
            {
                int first = begins[n], count = begins[n + 1] - first;
                if (Value(order[first]) != 0 || !valid[order[first]]) continue;
                int negative = 0;
                for (int i = first; i < first + count; i++) negative += double.IsNegative(Value(order[i])) ? 1 : 0;
                if (negative == 0 || negative == count) continue;
                mixed.Add((n, negative));
                new Span<int>(order + first, count).Sort((x, y) => double.IsNegative(Value(x)) == double.IsNegative(Value(y)) ? x.CompareTo(y) : double.IsNegative(Value(x)) ? -1 : 1);
            }
        });
        if (mixed.IsEmpty) return;
        _starts.Reserve(Count + mixed.Count + 1);
        int* starts = _starts.Pointer;
        int next = 0, done = 0;
        foreach (var (number, negative) in mixed.OrderBy(static m => m.Number))
        {
            for (; done <= number; done++) starts[next++] = begins[done];
            starts[next++] = begins[number] + negative;
        }
        for (; done <= Count; done++) starts[next++] = begins[done];
        _begins = starts;
        Count = next - 1;

        double Value(int row) => storage switch
        {
            StorageType.Float64 => ((double*)of)[row],
            StorageType.Float32 => ((float*)of)[row],
            _ => (double)((Half*)of)[row],
        };
    }

    public void Dispose()
    {
        _ordered.Dispose();
        _starts.Dispose();
        _at.Dispose();
        _firsts.Dispose();
        _doubles.Dispose();
        _places.Dispose();
    }
}
