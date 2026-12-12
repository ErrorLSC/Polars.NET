using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Lakehouse.Engine;

/// <summary>
/// A file of a table's storage read at offsets, each read one <see cref="IFileSystem.ReadRangeAsync"/> of the version
/// first seen (given, or told by the first read that tells one): a file replaced while it is read fails with the file
/// system's error (<see cref="IOException"/>) rather than mixing bytes of two files. The file's last bytes, when read
/// already (<see cref="ITailReadable.ReadTailAsync"/>), are held and served from memory; disposing the source releases
/// them (a read of them after that fails).
/// </summary>
/// <param name="fileSystem">The storage.</param>
/// <param name="path">The file, relative to the table root or an absolute URI.</param>
/// <param name="length">The file's size, as a listing, the log or a tail read gives it.</param>
/// <param name="version">The version to read (an ETag, a generation), when known.</param>
/// <param name="tail">The file's last bytes, owned by the source from now on.</param>
internal class FileSystemRandomAccess(IFileSystem fileSystem, string path, long length, string? version = null, FileTail? tail = null)
    : IRandomAccess, IDisposable
{
    private string? _version = version;

    // The held tail: copies out of it and its release exclude each other (no read of freed memory).
    private readonly HeldBytes? _held = tail is null ? null : new HeldBytes(length - tail.Length, tail.Memory, tail);

    /// <inheritdoc/>
    public long Length => length;

    /// <summary>The version reads require (null until one is known).</summary>
    protected string? Version => Volatile.Read(ref _version);

    /// <summary>The file as messages name it.</summary>
    protected virtual string Name => path;

    /// <summary>What a failure of the file system (not an <see cref="IOException"/> or a cancellation) is thrown as.</summary>
    protected virtual Exception Failure(Exception e) => e;

    /// <inheritdoc/>
    /// <exception cref="FileNotFoundException">The file is gone.</exception>
    public unsafe int ReadAt(long offset, Span<byte> destination)
    {
        int count = (int)Math.Clamp(length - offset, 0, destination.Length);
        if (count == 0 || Held(offset, destination[..count])) return count;
        // The span as memory for the one blocking read: it completes before the span is unpinned.
        fixed (byte* pointer = destination)
            return DualMode.Sync(ReadAsync(offset, new PointerMemory(pointer, count).Memory, async: false, CancellationToken.None));
    }

    /// <inheritdoc/>
    /// <exception cref="FileNotFoundException">The file is gone.</exception>
    public ValueTask<int> ReadAtAsync(long offset, Memory<byte> destination, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        int count = (int)Math.Clamp(length - offset, 0, destination.Length);
        if (count == 0 || Held(offset, destination.Span[..count])) return ValueTask.FromResult(count);
        return ReadAsync(offset, destination[..count], async: true, cancellationToken);
    }

    /// <summary>Releases the held tail.</summary>
    public void Dispose() => _held?.Dispose();

    /// <summary>Whether the bytes were served from the held tail; a read of it once released fails.</summary>
    private bool Held(long offset, Span<byte> destination)
    {
        if (_held is null || !_held.Holds(offset, destination.Length)) return false;
        return _held.TryCopy(offset, destination) ? true : throw new ObjectDisposedException(GetType().Name, "The source was disposed: its held end is released.");
    }

    private async ValueTask<int> ReadAsync(long offset, Memory<byte> destination, bool async, CancellationToken cancellationToken)
    {
        try
        {
            FileRead read = await fileSystem.ReadRangeAsync(path, offset, destination, Version, async, cancellationToken).ConfigureAwait(false)
                            ?? throw new FileNotFoundException($"'{Name}' no longer exists.", Name);
            if (read.Version is not null) Interlocked.CompareExchange(ref _version, read.Version, null); // required from now on
            return read.Count;
        }
        catch (Exception e) when (e is not (IOException or OperationCanceledException))
        {
            Exception failure = Failure(e);
            if (ReferenceEquals(failure, e)) throw;
            throw failure;
        }
    }
}
