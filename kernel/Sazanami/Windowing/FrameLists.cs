using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Windowing;

/// <summary>
/// The values of the rows of each row's frame as a list, nulls among them, in the order of the partition. Where each frame lies is kept, not its values: a block's lists are made as it is read, so that together
/// they are never there (over the rows up to each one they are as many as the square of the rows).
/// </summary>
internal sealed unsafe class FrameLists : WindowColumn
{
    private readonly ColumnBlock _source;
    private readonly string _shown;
    private readonly NativeArray<int> _order; // the rows that are taken, place by place
    private readonly NativeArray<int>? _lows, _highs; // by row, its frame among those places
    private readonly NativeArray<FrameParts>? _parts; // the same where rows are left out of the frames

    /// <param name="source">The whole column; its memory outlives this one.</param>
    /// <param name="rows">Its rows.</param>
    /// <param name="partitions">The rows in order, or some of them: the others have no list and are in none.</param>
    /// <param name="frames">Their frames.</param>
    /// <param name="kept">The rows that are taken, as bits; null: all.</param>
    /// <param name="shown">What the lists are, for messages.</param>
    /// <param name="threads">The threads at work.</param>
    public FrameLists(ColumnBlock source, int rows, RowPartitions partitions, RowFrames frames, ulong* kept, string shown, int threads)
    {
        (_source, _shown) = (source, shown);
        int places = partitions.Rows;
        _order = new(Math.Max(1, places));
        try
        {
            if (frames.Excluded == ExcludedRows.None)
            {
                (_lows, _highs) = (new(Math.Max(1, rows)), new(Math.Max(1, rows)));
                frames.AllEnds(_lows.Pointer, _highs.Pointer, threads);
            }
            else frames.Parts((_parts = new(Math.Max(1, rows))).Pointer, threads);
            int* order = partitions.Order, taken = _order.Pointer;
            if (kept == null)
            {
                new ReadOnlySpan<int>(order, places).CopyTo(new(taken, places));
                return;
            }
            // The frames among the rows taken alone: each end is where as many of those come before it.
            using NativeArray<int> before = new(places + 1);
            int* of = before.Pointer;
            int count = 0;
            ValidRows isTaken = new(kept);
            for (int place = 0; place < places; place++)
            {
                of[place] = count;
                taken[count] = order[place];
                count += isTaken[order[place]] ? 1 : 0;
            }
            of[places] = count;
            RowPartitions.Each(places, threads, (from, to) =>
            {
                for (int place = from; place < to; place++)
                {
                    int row = order[place];
                    if (_parts is null) (_lows!.At(row), _highs!.At(row)) = (of[_lows.At(row)], of[_highs.At(row)]);
                    else
                    {
                        var (low, cut, own, next, high) = _parts.At(row);
                        _parts.At(row) = new(of[low], of[cut], own >= 0 && of[own] < of[own + 1] ? of[own] : -1, of[next], of[high]);
                    }
                }
            });
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    private FrameParts PartsOf(int row) => _parts is not null ? _parts.At(row) : new(_lows!.At(row), _highs!.At(row), -1, 0, 0);

    public override long Items(int start, int length)
    {
        long items = 0;
        for (int row = start; row < start + length; row++)
        {
            var (low, cut, own, next, high) = PartsOf(row);
            items += Math.Max(0, cut - low) + (own >= 0 ? 1 : 0) + high - next;
        }
        return items;
    }

    public override ColumnBlock Block(int start, int length, BlockScratch scratch)
    {
        long items = Items(start, length);
        if (items > Array.MaxLength) throw new NotSupportedException($"The frames of {length} rows have {items} items, more than lists hold at once: {_shown}");
        int* offsets = scratch.RentPointer<int>(length + 1), taken = scratch.RentPointer<int>((int)items), order = _order.Pointer;
        int count = 0;
        for (int i = 0; i < length; i++)
        {
            offsets[i] = count;
            var (low, cut, own, next, high) = PartsOf(start + i);
            Copy(low, cut);
            if (own >= 0) taken[count++] = order[own];
            Copy(next, high);
        }
        offsets[length] = count;
        ColumnBlock* entries = scratch.RentPointer<ColumnBlock>(1);
        *entries = BlockKernels.Take(_source, taken, count, nullRows: false, scratch);
        if (entries->Encoding != BlockEncoding.Flat) *entries = BlockKernels.Flatten(*entries, entries->Storage, scratch); // (a list's items are flat)
        return new ColumnBlock { Storage = StorageType.List, Values = offsets, Length = length, Entries = entries };

        void Copy(int from, int to)
        {
            if (to <= from) return;
            new ReadOnlySpan<int>(order + from, to - from).CopyTo(new(taken + count, to - from));
            count += to - from;
        }
    }

    public override void Dispose()
    {
        _order.Dispose();
        _lows?.Dispose();
        _highs?.Dispose();
        _parts?.Dispose();
    }
}
