using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Windowing;

/// <summary>
/// How often each value of a row's frame comes, as a map in the order of the values, null for a frame without any: made as a block is read, as together they may be far more than there are rows.
/// From a row to the next one of a block only what enters and leaves is counted, where that is less than counting a frame anew; anew a frame is counted by its rows, or each value by where its places lie.
/// </summary>
internal sealed unsafe class FrameHistograms : WindowColumn
{
    private readonly ColumnBlock _source;
    private readonly ValueNumbers _numbers; // another's
    private readonly int* _places;
    private readonly bool _once;
    private readonly NativeArray<FrameParts> _parts; // by row
    private readonly NativeArray<int> _partitionOf; // by row

    /// <param name="source">The whole column; its memory outlives this one.</param>
    /// <param name="rows">Its rows.</param>
    /// <param name="partitions">The partitions.</param>
    /// <param name="frames">The frames of their rows.</param>
    /// <param name="numbers">The numbers of the values, which outlive this one.</param>
    /// <param name="once">Whether each value counts once.</param>
    /// <param name="threads">The threads at work.</param>
    public FrameHistograms(ColumnBlock source, int rows, RowPartitions partitions, RowFrames frames, ValueNumbers numbers, bool once, int threads)
    {
        (_source, _numbers, _once) = (source, numbers, once);
        _places = numbers.Places(partitions, rows, threads);
        _parts = new(Math.Max(1, rows));
        _partitionOf = new(Math.Max(1, rows));
        try
        {
            int* order = partitions.Order, starts = partitions.Starts, of = _partitionOf.Pointer;
            frames.AllParts(_parts.Pointer, threads);
            RowPartitions.Each(partitions.Rows, threads, (from, to) =>
            {
                for (int p = partitions.PartitionAt(from), i = from; i < to; p++)
                {
                    for (int end = Math.Min(to, starts[p + 1]); i < end; i++) of[order[i]] = p;
                }
            });
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    private static int SizeOf(in FrameParts parts) => parts.Cut - parts.Low + (parts.Own >= 0 ? 1 : 0) + parts.High - parts.Next;

    public override long Items(int start, int length)
    {
        long items = 0;
        for (int row = start; row < start + length; row++) items += Math.Min(SizeOf(_parts.At(row)), _numbers.Of(_partitionOf.At(row)).Count);
        return items;
    }

    public override ColumnBlock Block(int start, int length, BlockScratch scratch)
    {
        long most = Items(start, length);
        if (most > Array.MaxLength) throw new NotSupportedException($"The histograms of {length} rows may have {most} entries, more than a block holds");
        int* offsets = scratch.RentPointer<int>(length + 1), rows = scratch.RentPointer<int>((int)most), at = _numbers.At, begins = _numbers.Begins;
        ulong* often = scratch.RentPointer<ulong>((int)most);
        Span<ulong> valid = scratch.RentMask(length);
        valid.Clear();
        using NativeArray<int> counts = new(), listed = new();
        int counted = -1, taken = 0; // the partition whose numbers are counted
        FrameParts now = default;
        for (int i = 0; i < length; i++)
        {
            offsets[i] = taken;
            FrameParts parts = _parts.At(start + i);
            int partition = _partitionOf.At(start + i), size = SizeOf(parts), begun = taken;
            var (first, count) = _numbers.Of(partition);
            if (size < count)
            {
                // Few rows: their numbers in order.
                listed.Reserve(Math.Max(1, size));
                Span<int> own = listed.AsSpan(0, size);
                int before = parts.Cut - parts.Low;
                new ReadOnlySpan<int>(at + parts.Low, before).CopyTo(own);
                if (parts.Own >= 0) own[before++] = at[parts.Own];
                new ReadOnlySpan<int>(at + parts.Next, parts.High - parts.Next).CopyTo(own[before..]);
                own.Sort();
                for (int k = 0, next; k < size; k = next)
                {
                    int number = own[k];
                    for (next = k + 1; next < size && own[next] == number; next++) { }
                    if (number >= 0) Entry(number, next - k);
                }
            }
            else
            {
                int search = 2 * (32 - int.LeadingZeroCount(size)) * count;
                if (counted != partition || Moves(now, parts) > Math.Min(size, search))
                {
                    counts.Reserve(count);
                    if (size <= search)
                    {
                        counts.AsSpan(0, count).Clear();
                        Shift(0, 0, parts.Low, parts.Cut);
                        Shift(0, 0, parts.Next, parts.High);
                    }
                    else
                    {
                        for (int n = 0; n < count; n++)
                        {
                            ReadOnlySpan<int> own = new(_places + begins[first + n], begins[first + n + 1] - begins[first + n]);
                            counts.At(n) = Before(own, parts.Cut) - Before(own, parts.Low) + Before(own, parts.High) - Before(own, parts.Next);
                        }
                    }
                    counted = partition;
                }
                else
                {
                    if (now.Own >= 0) Count(now.Own, -1);
                    Shift(now.Low, now.Cut, parts.Low, parts.Cut);
                    Shift(now.Next, now.High, parts.Next, parts.High);
                }
                if (parts.Own >= 0) Count(parts.Own, 1);
                now = parts;
                for (int n = 0; n < count; n++)
                {
                    if (counts.At(n) > 0) Entry(n, counts.At(n));
                }
            }
            if (taken > begun) valid[i >> 6] |= 1UL << i;

            void Entry(int number, int times)
            {
                rows[taken] = _numbers.RowOf(first + number);
                often[taken++] = _once ? 1 : (ulong)times;
            }
        }
        offsets[length] = taken;
        ColumnBlock* entries = scratch.RentPointer<ColumnBlock>(1), both = scratch.RentPointer<ColumnBlock>(2);
        both[0] = BlockKernels.Take(_source, rows, taken, nullRows: false, scratch);
        if (both[0].Encoding != BlockEncoding.Flat) both[0] = BlockKernels.Flatten(both[0], both[0].Storage, scratch); // (a list's items are flat)
        both[1] = ColumnBlock.Flat(StorageType.UInt64, often, null, taken);
        *entries = new ColumnBlock { Storage = StorageType.Struct, Width = 2, Length = taken, Entries = both };
        fixed (ulong* bits = valid) return new ColumnBlock { Storage = StorageType.List, Values = offsets, Valid = bits, Length = length, Entries = entries }; // scratch: native memory, whose address holds

        void Count(int place, int more)
        {
            if (at[place] >= 0) counts.At(at[place]) += more;
        }

        void Shift(int low, int high, int from, int to)
        {
            if (from >= high || to <= low)
            {
                for (int place = low; place < high; place++) Count(place, -1);
                for (int place = from; place < to; place++) Count(place, 1);
                return;
            }
            for (int place = low; place < from; place++) Count(place, -1);
            for (int place = from; place < low; place++) Count(place, 1);
            for (int place = high; place < to; place++) Count(place, 1);
            for (int place = to; place < high; place++) Count(place, -1);
        }
    }

    // How many places enter or leave.
    private static long Moves(in FrameParts from, in FrameParts to)
    {
        return Of(from.Low, from.Cut, to.Low, to.Cut) + Of(from.Next, from.High, to.Next, to.High) + 2;

        static long Of(int low, int high, int from, int to) => from >= high || to <= low ? (long)high - low + to - from : (long)Math.Abs(from - low) + Math.Abs(to - high);
    }

    private static int Before(ReadOnlySpan<int> places, int place) => places.BinarySearch(place) is var at && at >= 0 ? at : ~at;

    public override void Dispose()
    {
        _parts.Dispose();
        _partitionOf.Dispose();
    }
}
