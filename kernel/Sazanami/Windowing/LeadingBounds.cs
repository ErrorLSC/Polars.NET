using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Grouping;

namespace Kaminari.Sazanami.Windowing;

/// <summary>The number of a row, by which it comes before others of its partition.</summary>
internal readonly record struct LeadingImage(int Partition, ulong Image);

/// <summary>
/// The least numbers of each partition, as many as rows are asked for, of the rows that one or several threads saw (<see cref="LeadingRows"/>): a row above
/// the greatest of them is not among the first, whoever saw it.
/// </summary>
/// <remarks>
/// Threads read <see cref="Bounds"/> whenever they like: a bound only ever falls, and the memory is there from the start and never moves. All else is under a lock.
/// </remarks>
/// <param name="most">How many rows of each partition are asked for, at least one.</param>
internal sealed unsafe class LeadingBounds(int most) : IDisposable
{
    /// <summary>The numbers held at most: what a thread's cache holds.</summary>
    private const int MostHeld = 1 << 18;

    private readonly object _telling = new();
    private readonly int _room = MostHeld / most; // partitions
    private readonly NativeArray<ulong> _bounds = new(MostHeld / most + 1), _held = new(MostHeld); // of each partition: the top of its heap once that is full; the heap
    private readonly NativeArray<int> _counts = new(MostHeld / most + 1); // the numbers in it
    private int _partitions;
    private KeyGroups? _groups; // the partitions of all threads

    /// <summary>By the number of a partition: what is above is not among its first rows. The greatest number there is while too few are known.</summary>
    public ulong* Bounds => _bounds.Pointer;

    /// <summary>
    /// Takes in what a thread saw. False when another one is at it, and this one does not <paramref name="wait"/>: nothing happened. Null when there are more partitions than
    /// it has room for: it takes nothing more of this thread, but what it knows still holds.
    /// </summary>
    /// <param name="own">The thread's partitions; null: all rows are one.</param>
    /// <param name="numbered">How many of them have a number here.</param>
    /// <param name="numbers">Their numbers: those behind the ones that are known are written.</param>
    /// <param name="told">Numbers of rows by the thread's partitions, each told once. One that is the greatest there is bounds nothing, and is not to be told.</param>
    /// <param name="wait">Whether to wait for another thread.</param>
    /// <param name="alone">Whether no other thread ever tells: the partitions keep the numbers they have.</param>
    public bool? TryTell(KeyGroups? own, int numbered, Span<int> numbers, ReadOnlySpan<LeadingImage> told, bool wait, bool alone)
    {
        bool taken = false;
        try
        {
            // Who waits does so for a thread at work.
            if (wait) Monitor.Enter(_telling, ref taken);
            else Monitor.TryEnter(_telling, ref taken);
            if (!taken) return false;
            Span<int> added = numbers[numbered..];
            if (own is null || alone)
            {
                if (numbers.Length > _room) return null;
                for (int i = 0; i < added.Length; i++) added[i] = numbered + i;
            }
            else
            {
                // All of the new ones may be new here.
                if ((_groups?.Count ?? 0) + (long)added.Length > _room) return null;
                (_groups ??= new(own.KeyCount)).Merge(own, numbered, added);
            }
            Open(own is null || alone ? numbers.Length : _groups!.Count);
            foreach (var (partition, image) in told) Hold(numbers[partition], image);
            return true;
        }
        finally
        {
            if (taken) Monitor.Exit(_telling);
        }
    }

    private void Open(int partitions)
    {
        if (partitions <= _partitions) return;
        _bounds.AsSpan(_partitions, partitions - _partitions).Fill(ulong.MaxValue);
        _counts.AsSpan(_partitions, partitions - _partitions).Clear();
        _partitions = partitions;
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
            if (image >= heap[0]) return; // the bound fell since
            int at = 0;
            for (int below; (below = 2 * at + 1) < most; at = below)
            {
                if (below + 1 < most && heap[below + 1] > heap[below]) below++;
                if (heap[below] <= image) break;
                heap[at] = heap[below];
            }
            heap[at] = image;
        }
        if (count == most) Volatile.Write(ref _bounds.At(partition), heap[0]);
    }

    public void Dispose()
    {
        _groups?.Dispose();
        _bounds.Dispose();
        _held.Dispose();
        _counts.Dispose();
    }
}
