namespace Kaminari.Seseragi.Files.IO;

/// <summary>
/// Reads of an <see cref="IRandomAccess"/> for code that runs blocking or asynchronously (<c>useAsync</c>): one read at
/// an offset, or exactly a span's length, data that ends sooner refused as the caller's format words it.
/// </summary>
internal static class RandomAccessReads
{
    /// <summary>
    /// One read at <paramref name="offset"/> into <paramref name="destination"/>: awaited, or on this thread; the bytes
    /// read (fewer only where the source ends).
    /// </summary>
    public static ValueTask<int> ReadAsync(IRandomAccess source, long offset, Memory<byte> destination, bool useAsync, CancellationToken ct) =>
        useAsync ? source.ReadAtAsync(offset, destination, ct) : new(source.ReadAt(offset, destination.Span));

    /// <summary>
    /// Reads exactly <paramref name="destination"/>.Length bytes at <paramref name="offset"/>; fewer throws what
    /// <paramref name="endedEarly"/> makes of (offset, bytes read, bytes wanted).
    /// </summary>
    public static async ValueTask ReadExactlyAsync(IRandomAccess source, long offset, Memory<byte> destination, bool useAsync,
        Func<long, int, int, Exception> endedEarly, CancellationToken ct)
    {
        int read = await ReadAsync(source, offset, destination, useAsync, ct).ConfigureAwait(false);
        if (read != destination.Length) throw endedEarly(offset, read, destination.Length);
    }
}
