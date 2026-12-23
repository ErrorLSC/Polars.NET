using System.Numerics;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Grouping;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Sazanami.Windowing;

/// <summary>
/// Tells which rows, block after block, may still be among the first ones of their partition: one is left out where as many as are asked
/// for were seen that come before it. Ranks up to that number are then those of all rows. One thread's: several see some rows each,
/// and leave out fewer.
/// </summary>
/// <remarks>
/// Rows go by the first key of their order alone, as numbers (<see cref="OrderedPrefix"/>), or without one by the order they come in; rows with
/// one number stay. Of each partition the least numbers are held, in a heap whose top is the bound of those to come.
/// </remarks>
/// <param name="partitionBy">The types of the partitions' keys; none: all rows are one.</param>
/// <param name="most">How many rows of each partition are asked for, at least one.</param>
internal sealed unsafe class LeadingRows(IArrowType[] partitionBy, int most) : IDisposable
{
    /// <summary>The numbers held at most: what a thread's cache holds.</summary>
    private const int MostHeld = 1 << 18;

    /// <summary>The rows after which it is asked again whether this pays.</summary>
    private const int LookedAfter = 16384;

    private readonly KeyGroups? _groups = partitionBy.Length == 0 ? null : new(partitionBy.Length);
    private readonly NativeArray<ulong> _bounds = new(), _held = new(); // of each partition: the top of its heap once that is full; the heap
    private readonly NativeArray<int> _counts = new(); // the numbers in it
    private int _partitions;
    private long _seen;
    private int _rows, _kept, _new; // since last asked
    private long _run = -1;
    private uint _place;

    /// <summary>Whether it is worth asking for more rows: not where there are many partitions of few rows. Its memory is gone then.</summary>
    public bool Pays { get; private set; } = true;

    /// <summary>Clears the bits of <paramref name="keep"/> whose rows are not among the first; rows without a bit do not count.</summary>
    /// <param name="keys">The partitions' keys.</param>
    /// <param name="key">The first key of the order; null: the rows' own order.</param>
    /// <param name="order">Its order.</param>
    /// <param name="run">The number of the run of rows this block is of: those of a greater one come behind it, and the blocks of one in turn.</param>
    /// <param name="length">The rows of the block.</param>
    /// <param name="keep">The rows asked about.</param>
    /// <param name="scratch">Memory for the block.</param>
    public void Keep(ReadOnlySpan<ColumnBlock> keys, ColumnBlock? key, SortKey order, long run, int length, Span<ulong> keep, BlockScratch scratch)
    {
        ulong* images = scratch.RentPointer<ulong>(length);
        if (key is { } first) OrderedPrefix.Write(BlockKernels.Flatten(first, first.Storage, scratch), order, new(images, length));
        else Places(run, length, images);
        int* partitions = null;
        if (_groups is not null)
        {
            partitions = scratch.RentPointer<int>(length);
            _groups.Assign(keys, partitionBy, new(partitions, length), scratch);
        }
        if (!Room(_groups?.Count ?? 1))
        {
            End();
            return;
        }
        ulong* bounds = _bounds.Pointer;
        for (int w = 0; w < keep.Length; w++)
        {
            ulong rows = keep[w], beyond = 0;
            _rows += BitOperations.PopCount(rows);
            for (ulong left = rows; left != 0; left &= left - 1)
            {
                int bit = BitOperations.TrailingZeroCount(left), row = (w << 6) + bit, partition = partitions == null ? 0 : partitions[row];
                ulong image = images[row], bound = bounds[partition];
                if (image > bound) beyond |= 1UL << bit;
                else if (image < bound || bound == ulong.MaxValue) Hold(partition, image);
            }
            keep[w] = rows & ~beyond;
            _kept += BitOperations.PopCount(keep[w]);
        }
        if (_rows >= LookedAfter) Look();
    }

    // Rows as they come: their run, then their place in it. Beyond 32 bits they are taken for tied, and stay.
    private void Places(long run, int length, ulong* images)
    {
        if (run != _run) (_run, _place) = (run, 0);
        for (int i = 0; i < length; i++)
        {
            images[i] = (ulong)run << 32 | _place;
            if (_place < uint.MaxValue) _place++;
        }
    }

    // One more number of a partition, or one in place of its greatest.
    private void Hold(int partition, ulong image)
    {
        ulong* heap = _held.Pointer + (long)partition * most;
        ref int count = ref _counts.At(partition);
        if (count < most)
        {
            int at = count++;
            for (int above; at > 0 && heap[above = (at - 1) / 2] < image; at = above) heap[at] = heap[above];
            heap[at] = image;
        }
        else
        {
            int at = 0;
            for (int below; (below = 2 * at + 1) < most; at = below)
            {
                if (below + 1 < most && heap[below + 1] > heap[below]) below++;
                if (heap[below] <= image) break;
                heap[at] = heap[below];
            }
            heap[at] = image;
        }
        if (count == most) _bounds.At(partition) = heap[0];
    }

    // Room for the partitions there are; false: they would take too much.
    private bool Room(int partitions)
    {
        if ((long)partitions * most > MostHeld) return false;
        if (partitions == _partitions) return true;
        _held.Grow(partitions * most, _partitions * most);
        _bounds.Grow(partitions, _partitions);
        _counts.Grow(partitions, _partitions);
        _bounds.AsSpan(_partitions, partitions - _partitions).Fill(ulong.MaxValue);
        _counts.AsSpan(_partitions, partitions - _partitions).Clear();
        _new += partitions - _partitions;
        _partitions = partitions;
        return true;
    }

    private void Look()
    {
        _seen += _rows;
        // Most rows open a partition; or most stay, though as many were seen as should have filled the partitions.
        bool ends = _new > _rows / 4 * 3 || _seen > 4L * _partitions * most && _kept > _rows / 4 * 3;
        (_rows, _kept, _new) = (0, 0, 0);
        if (ends) End();
    }

    private void End()
    {
        Pays = false;
        Dispose();
    }

    public void Dispose()
    {
        _groups?.Dispose();
        _bounds.Dispose();
        _held.Dispose();
        _counts.Dispose();
    }
}
