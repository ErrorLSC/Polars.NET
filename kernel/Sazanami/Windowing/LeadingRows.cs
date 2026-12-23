using System.Numerics;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Grouping;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Sazanami.Windowing;

/// <summary>
/// Tells which rows, block after block, may still be among the first ones of their partition: one is left out where as many as are asked
/// for were seen that come before it. Ranks up to that number are then those of all rows. One thread's; several that see some rows each
/// share what they know (<see cref="LeadingBounds"/>), or leave out fewer.
/// </summary>
/// <remarks>
/// Rows go by the first key of their order alone, as numbers (<see cref="OrderedPrefix"/>), or without one by the order they come in; rows with
/// one number stay. The numbers of the rows that stay are told to the bounds some at a time, each once: what is not told yet only leaves out less.
/// </remarks>
/// <param name="partitionBy">The types of the partitions' keys; none: all rows are one.</param>
/// <param name="most">How many rows of each partition are asked for, at least one.</param>
/// <param name="shared">The bounds of all threads, made for as many rows; not its own. Null: it is alone.</param>
internal sealed unsafe class LeadingRows(IArrowType[] partitionBy, int most, LeadingBounds? shared = null) : IDisposable
{
    /// <summary>The rows after which it is asked again whether this pays.</summary>
    private const int LookedAfter = 16384;

    /// <summary>The numbers not told yet for which it waits until no other thread tells its own.</summary>
    private const int MostUntold = 512;

    /// <summary>The rows, in words of their mask, after which it tells: soon, for at the start no bound is known and every row stays.</summary>
    private const int StepWords = 4;

    private readonly KeyGroups? _groups = partitionBy.Length == 0 ? null : new(partitionBy.Length);
    private LeadingBounds? _shared = shared; // null: alone, or there are too many partitions in all
    private LeadingBounds? _own;
    private readonly NativeArray<int> _numbers = new(); // of each partition, the one the bounds know it by
    private int _numbered; // the partitions they know
    private readonly NativeArray<LeadingImage> _untold = new();
    private int _untoldCount;
    private long _seen, _passed;
    private int _rows, _kept, _partitions, _new; // since last asked, but for the partitions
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
        int count = _groups?.Count ?? 1;
        _new += count - _partitions;
        _partitions = count;
        _untold.Grow(_untoldCount + length, _untoldCount);
        _passed += length;
        for (int w = 0; w < keep.Length; w += StepWords)
        {
            LeadingBounds bounds = _shared ?? (_own ??= new(most));
            Leave(images + 64L * w, partitions == null ? null : partitions + 64L * w, bounds.Bounds, keep.Slice(w, Math.Min(StepWords, keep.Length - w)));
            // Where nearly every row has a partition of its own there is nothing to tell the others.
            if (_partitions > _passed / 16 * 15 || Tell(bounds)) continue;
            End();
            return;
        }
        if (_rows >= LookedAfter) Look();
    }

    // The rows beyond their bounds; the numbers of the others are to be told where they may lower one.
    private void Leave(ulong* images, int* partitions, ulong* bounds, Span<ulong> keep)
    {
        int* numbers = _numbers.Pointer;
        LeadingImage* untold = _untold.Pointer;
        int numbered = _numbered, count = _untoldCount;
        for (int w = 0; w < keep.Length; w++)
        {
            ulong rows = keep[w], beyond = 0;
            for (ulong left = rows; left != 0; left &= left - 1)
            {
                int bit = BitOperations.TrailingZeroCount(left), row = (w << 6) + bit, partition = partitions == null ? 0 : partitions[row];
                // Another thread may lower a bound meanwhile: an older one leaves out less.
                ulong image = images[row], bound = partition < numbered ? bounds[numbers[partition]] : ulong.MaxValue;
                if (image > bound) beyond |= 1UL << bit;
                else if (image < bound) untold[count++] = new(partition, image);
            }
            keep[w] = rows & ~beyond;
            _rows += BitOperations.PopCount(rows);
            _kept += BitOperations.PopCount(keep[w]);
        }
        _untoldCount = count;
    }

    // False: there are too many partitions to hold numbers of.
    private bool Tell(LeadingBounds bounds)
    {
        if (_untoldCount == 0 && _numbered == _partitions) return true;
        _numbers.Grow(_partitions, _numbered);
        switch (bounds.TryTell(_groups, _numbered, _numbers.AsSpan(0, _partitions), _untold.AsSpan(0, _untoldCount), wait: _untoldCount > MostUntold, alone: bounds == _own))
        {
            case false: return true; // another thread is at it: with the next block
            case true:
                (_numbered, _untoldCount) = (_partitions, 0);
                return true;
            case null when bounds == _own: return false;
            default:
                // Of its own partitions there may be few enough. What it told is not known here: a row counts once.
                (_shared, _numbered, _untoldCount) = (null, 0, 0);
                return true;
        }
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
        _own?.Dispose();
        _numbers.Dispose();
        _untold.Dispose();
    }
}
