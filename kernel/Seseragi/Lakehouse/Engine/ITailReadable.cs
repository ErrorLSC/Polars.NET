namespace Kaminari.Seseragi.Lakehouse.Engine;

/// <summary>
/// The end of a file and the file's size, as one read gives them. The bytes are memory the tail owns (native, as file
/// systems read them): valid until it is disposed, which its one owner does once, after its last read.
/// </summary>
public sealed class FileTail : IDisposable
{
    private readonly ReadOnlyMemory<byte> _bytes;
    private IDisposable? _owner;
    private int _disposed;

    /// <param name="bytes">The last bytes of the file (all of it when it is shorter than asked).</param>
    /// <param name="size">The file's size.</param>
    /// <param name="version">The file's version (an object store's ETag or generation), when the read tells it.</param>
    /// <param name="owner">
    /// What holds <paramref name="bytes"/>, disposed with the tail; none for memory that needs no release (an array).
    /// </param>
    public FileTail(ReadOnlyMemory<byte> bytes, long size, string? version = null, IDisposable? owner = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(size);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(bytes.Length, size, nameof(bytes));
        _bytes = bytes;
        _owner = owner;
        Size = size;
        Version = version;
    }

    /// <summary>The last bytes of the file.</summary>
    /// <exception cref="ObjectDisposedException">The tail was disposed.</exception>
    public ReadOnlySpan<byte> Span => Memory.Span;

    /// <summary>The last bytes of the file, as memory (valid until the tail is disposed).</summary>
    /// <exception cref="ObjectDisposedException">The tail was disposed.</exception>
    public ReadOnlyMemory<byte> Memory => Volatile.Read(ref _disposed) == 0 ? _bytes : throw new ObjectDisposedException(nameof(FileTail));

    /// <summary>How many of the file's last bytes the tail holds.</summary>
    public int Length => _bytes.Length;

    /// <summary>The file's size.</summary>
    public long Size { get; }

    /// <summary>The file's version (an object store's ETag or generation), when the read tells it.</summary>
    public string? Version { get; }

    /// <summary>Releases the bytes (once; later calls do nothing).</summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0) Interlocked.Exchange(ref _owner, null)?.Dispose();
    }
}

/// <summary>
/// A file system that reads the end of a file without knowing its size: Parquet footers of freshly written files
/// are read so, without listing their directories for sizes.
/// </summary>
public interface ITailReadable
{
    /// <summary>
    /// Whether <see cref="ReadTailAsync"/> can be used (a wrapper or a dispatching file system may say no; callers then
    /// list for sizes and read ranges).
    /// </summary>
    bool CanReadTails { get; }

    /// <summary>
    /// The last <paramref name="length"/> bytes of a file (all of them when it is shorter) with its size and version
    /// (when the storage tells it), or null when it does not exist; the caller disposes the tail. Safe to call from
    /// several threads at once.
    /// </summary>
    /// <inheritdoc cref="IFileSystem.ListAsync" path="/param[@name='async']"/>
    ValueTask<FileTail?> ReadTailAsync(string path, int length, bool async, CancellationToken cancellationToken);
}
