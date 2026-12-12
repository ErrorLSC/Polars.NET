namespace Kaminari.Sazanami.Buffers;

/// <summary>
/// Bytes of a file held in memory from an offset (its end, read when it was opened; the whole file, when a server sent
/// it), read by several threads at once and released once. A copy out of them and their release exclude each other,
/// so no reader copies memory already freed: once released, <see cref="TryCopy"/> says no and the reader reads the file
/// (or another hold) instead.
/// </summary>
/// <param name="start">The offset in the file of the first byte held.</param>
/// <param name="bytes">The bytes (native memory, as a rule).</param>
/// <param name="owner">What holds <paramref name="bytes"/>, disposed on release; none for memory that needs no release.</param>
internal sealed class HeldBytes(long start, ReadOnlyMemory<byte> bytes, IDisposable? owner) : IDisposable
{
    private readonly object _lock = new();
    private bool _released;

    /// <summary>The offset in the file of the first byte held.</summary>
    public long Start => start;

    /// <summary>How many bytes are held.</summary>
    public int Length => bytes.Length;

    /// <summary>Whether the bytes from <paramref name="offset"/> on, <paramref name="count"/> of them, are all held.</summary>
    public bool Holds(long offset, int count) => offset >= start && offset + count <= start + bytes.Length;

    /// <summary>
    /// Copies the held bytes from <paramref name="offset"/> into <paramref name="destination"/> (as many as it holds);
    /// false, nothing copied, when they are not all held or were released.
    /// </summary>
    public bool TryCopy(long offset, Span<byte> destination)
    {
        if (!Holds(offset, destination.Length)) return false;
        lock (_lock)
        {
            if (_released) return false;
            bytes.Span.Slice((int)(offset - start), destination.Length).CopyTo(destination);
        }
        return true;
    }

    /// <summary>Releases the bytes (once): later copies say no.</summary>
    public void Dispose()
    {
        lock (_lock)
        {
            if (_released) return;
            _released = true;
        }
        owner?.Dispose();
    }
}
