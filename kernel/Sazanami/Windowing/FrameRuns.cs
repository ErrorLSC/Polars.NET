using System.Collections.Concurrent;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Windowing;

/// <summary>
/// Lists of values of other rows, a list for each row: runs of row numbers, each written once for the rows after one another that have the same. A row without a run has no list.
/// </summary>
/// <param name="source">The whole column; its memory outlives this one.</param>
/// <param name="rows">The rows.</param>
internal sealed unsafe class RunsColumn(ColumnBlock source, int rows) : WindowColumn
{
    private readonly NativeArray<nint> _runs = new(Math.Max(1, rows));
    private readonly ConcurrentBag<NativeArray<int>> _held = [];

    /// <summary>For each row where its run lies (<see cref="Writer"/>); 0: nowhere.</summary>
    public nint* Runs => _runs.Pointer;

    /// <summary>Writes runs, for one thread.</summary>
    internal sealed class Writer(RunsColumn column)
    {
        private const int Block = 1 << 14;

        private int* _free, _last;
        private int _left;

        /// <summary>Room for a run of up to <paramref name="most"/> rows.</summary>
        public Span<int> Room(int most)
        {
            if (_left < most + 1)
            {
                NativeArray<int> block = new(Math.Max(Block, most + 1));
                column._held.Add(block);
                _left = block.Capacity;
                _free = block.Pointer;
            }
            return new(_free + 1, most);
        }

        /// <summary>The run that the first <paramref name="count"/> rows in the room are: the one before, if it is the same.</summary>
        public nint Written(int count)
        {
            if (_last != null && new ReadOnlySpan<int>(_last, *_last + 1)[1..].SequenceEqual(new(_free + 1, count))) return (nint)_last;
            _last = _free;
            *_last = count;
            _free += count + 1;
            _left -= count + 1;
            return (nint)_last;
        }
    }

    public override long Items(int start, int length)
    {
        long items = 0;
        for (int row = start; row < start + length; row++) items += Runs[row] == 0 ? 0 : *(int*)Runs[row];
        return items;
    }

    public override ColumnBlock Block(int start, int length, BlockScratch scratch)
    {
        long items = Items(start, length);
        if (items > Array.MaxLength) throw new NotSupportedException($"The lists of {length} rows have {items} items, more than a block holds");
        int* offsets = scratch.RentPointer<int>(length + 1), taken = scratch.RentPointer<int>((int)items);
        Span<ulong> valid = scratch.RentMask(length);
        valid.Clear();
        int count = 0;
        for (int i = 0; i < length; i++)
        {
            offsets[i] = count;
            if (Runs[start + i] == 0) continue;
            int* run = (int*)Runs[start + i];
            valid[i >> 6] |= 1UL << i;
            new ReadOnlySpan<int>(run + 1, *run).CopyTo(new(taken + count, *run));
            count += *run;
        }
        offsets[length] = count;
        ColumnBlock* entries = scratch.RentPointer<ColumnBlock>(1);
        *entries = BlockKernels.Take(source, taken, count, nullRows: false, scratch);
        if (entries->Encoding != BlockEncoding.Flat) *entries = BlockKernels.Flatten(*entries, entries->Storage, scratch); // (a list's items are flat)
        fixed (ulong* bits = valid) return new ColumnBlock { Storage = StorageType.List, Values = offsets, Valid = bits, Length = length, Entries = entries }; // scratch: native memory, whose address holds
    }

    public override void Dispose()
    {
        _runs.Dispose();
        foreach (NativeArray<int> block in _held) block.Dispose();
    }
}

/// <summary>The least values of a frame, or with <paramref name="greatest"/> the greatest, <paramref name="most"/> of them at most, in that order, as a run of rows that have them.</summary>
/// <param name="values">The numbers of all values.</param>
/// <param name="greatest">Which end they are from.</param>
/// <param name="most">How many.</param>
/// <param name="once">Whether each value is there once.</param>
/// <param name="writer">Takes the runs.</param>
internal struct FrameEnds(ValueNumbers values, bool greatest, int most, bool once, RunsColumn.Writer writer) : IFrameState<nint>
{
    public const int Bytes = 5;

    private NumberCounts _counts = new();
    private NumberSet _there = new();
    private FrameNumbers _numbers;
    private int _total;

    public void Begin(in FrameNumbers numbers)
    {
        _numbers = numbers;
        _counts.Begin(numbers.Count);
        _there.Begin(numbers.Count);
        _total = 0;
    }

    public void Add(int number)
    {
        _total++;
        if (_counts.Of(number)++ == 0) _there.Add(number);
    }

    public void Remove(int number)
    {
        _total--;
        if (--_counts.Of(number) == 0) _there.Remove(number);
    }

    public readonly bool Read(in FrameParts parts, out nint value)
    {
        value = 0;
        if (_total == 0) return false;
        Span<int> room = writer.Room(Math.Min(most, _total));
        int count = 0;
        for (int number = greatest ? _there.Last() : _there.Next(-1); number >= 0 && count < room.Length; number = greatest ? _there.Previous(number) : _there.Next(number))
        {
            int times = once ? 1 : Math.Min(_counts.Of(number), room.Length - count);
            room.Slice(count, times).Fill(values.RowOf(_numbers.Of(number)));
            count += times;
        }
        value = writer.Written(count);
        return true;
    }

    public readonly void Dispose()
    {
        _counts.Dispose();
        _there.Dispose();
    }
}

/// <summary>The values that come most often in a frame, <paramref name="most"/> of them at most, of those as often the one first that comes first, as a run of rows.</summary>
/// <param name="values">The numbers of all values.</param>
/// <param name="places">The places of each (<see cref="ValueNumbers.Places"/>).</param>
/// <param name="order">The row at each place.</param>
/// <param name="most">How many.</param>
/// <param name="once">Whether each value counts once.</param>
/// <param name="writer">Takes the runs.</param>
internal unsafe struct FrameFrequent(ValueNumbers values, int* places, int* order, int most, bool once, RunsColumn.Writer writer) : IFrameState<nint>
{
    public const int Bytes = 14;

    private NumberCounts _counts = new();
    private GreatestTree<ulong> _ranks = new(); // of each value there its count, and below that the place it first has: the less, the more
    private readonly NativeArray<int> _touched = new(), _taken = new();
    private readonly NativeArray<ulong> _rankOf = new();
    private FrameNumbers _numbers;
    private int _changed, _distinct;

    public void Begin(in FrameNumbers numbers)
    {
        // (None is there any more.)
        for (int i = 0; i < _changed; i++) _ranks.Set(_touched.At(i), 0);
        _numbers = numbers;
        _counts.Begin(numbers.Count);
        _ranks.Begin(numbers.Count);
        (_changed, _distinct) = (0, 0);
    }

    public void Add(int number)
    {
        _distinct += _counts.Of(number)++ == 0 ? 1 : 0;
        Touch(number);
    }

    public void Remove(int number)
    {
        _distinct -= --_counts.Of(number) == 0 ? 1 : 0;
        Touch(number);
    }

    private void Touch(int number)
    {
        _touched.Grow(_changed + 1, _changed);
        _touched.At(_changed++) = number;
    }

    public bool Read(in FrameParts parts, out nint value)
    {
        value = 0;
        for (int i = 0; i < _changed; i++)
        {
            int number = _touched.At(i), count = _counts.Of(number);
            _ranks.Set(number, count == 0 ? 0 : (ulong)(once ? 1 : count) << 32 | ~(uint)First(_numbers.Of(number), parts));
        }
        _changed = 0;
        if (_distinct == 0) return false;
        Span<int> room = writer.Room(Math.Min(most, _distinct));
        _taken.Reserve(room.Length);
        _rankOf.Reserve(room.Length);
        // (Each is set aside, so that the next one is the greatest, and put back.)
        for (int i = 0; i < room.Length; i++)
        {
            var (rank, number) = _ranks.Greatest();
            (_taken.At(i), _rankOf.At(i), room[i]) = (number, rank, order[(int)~(uint)rank]);
            if (room.Length > 1) _ranks.Set(number, 0);
        }
        for (int i = 0; room.Length > 1 && i < room.Length; i++) _ranks.Set(_taken.At(i), _rankOf.At(i));
        value = writer.Written(room.Length);
        return true;
    }

    // The first place of a value, which is there, in a frame.
    private readonly int First(int number, in FrameParts parts)
    {
        ReadOnlySpan<int> own = new(places + values.Begins[number], values.Begins[number + 1] - values.Begins[number]);
        int place = From(own, parts.Low);
        if (place < parts.Cut) return place;
        return parts.Own >= 0 && From(own, parts.Own) == parts.Own ? parts.Own : From(own, parts.Next);

        static int From(ReadOnlySpan<int> places, int least)
        {
            int at = places.BinarySearch(least);
            return at >= 0 ? least : ~at < places.Length ? places[~at] : int.MaxValue;
        }
    }

    public readonly void Dispose()
    {
        _counts.Dispose();
        _ranks.Dispose();
        _touched.Dispose();
        _taken.Dispose();
        _rankOf.Dispose();
    }
}
