using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Ordering;

/// <summary>
/// The least of the numbers that several threads tell, as many as rows are asked for: what is above the last of them (<see cref="Bound"/>) is not
/// among the first rows, whoever saw it. The threads tell what they keep, some at a time.
/// </summary>
/// <param name="most">How many rows are asked for, at least one.</param>
internal sealed unsafe class FirstImages(int most) : IDisposable
{
    private readonly object _merging = new();
    private NativeArray<ulong> _least = new(most), _next = new(most); // ascending
    private int _count;
    private ulong _bound = ulong.MaxValue;

    /// <summary>No row above it is among the first; the greatest number there is while too few are known.</summary>
    public ulong Bound => Volatile.Read(ref _bound);

    /// <summary>How many numbers are worth telling at a time: all that are held are gone through for them.</summary>
    public int Worth { get; } = most / 16 + 1;

    /// <summary>Takes the numbers of some rows in, each told once; they are sorted where they lie.</summary>
    public void Add(Span<ulong> images)
    {
        images.Sort();
        lock (_merging)
        {
            ulong* least = _least.Pointer, next = _next.Pointer;
            int count = (int)Math.Min(most, (long)_count + images.Length);
            for (int i = 0, a = 0, b = 0; i < count; i++) next[i] = b == images.Length || a < _count && least[a] <= images[b] ? least[a++] : images[b++];
            (_least, _next, _count) = (_next, _least, count);
            if (count == most) Volatile.Write(ref _bound, next[most - 1]);
        }
    }

    /// <summary>The numbers held go; what is known of the last of them stays, for whoever still asks.</summary>
    public void Dispose()
    {
        _least.Dispose();
        _next.Dispose();
    }
}
