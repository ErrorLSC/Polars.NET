using System.Buffers;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Lakehouse.Engine;

/// <summary>A file read whole into native memory (<see cref="FileSystemReads.ReadFile"/>): valid until disposed.</summary>
public sealed class FileBytes : IDisposable
{
    private NativeBufferWriter? _bytes = new();

    internal IBufferWriter<byte> Writer => _bytes ?? throw new ObjectDisposedException(nameof(FileBytes));

    /// <summary>The file's bytes.</summary>
    public ReadOnlySpan<byte> Span => (_bytes ?? throw new ObjectDisposedException(nameof(FileBytes))).WrittenSpan;

    /// <summary>The file's bytes, as memory (valid until disposed).</summary>
    public ReadOnlyMemory<byte> Memory => (_bytes ?? throw new ObjectDisposedException(nameof(FileBytes))).WrittenMemory;

    /// <summary>The file's size.</summary>
    public int Length => _bytes?.WrittenCount ?? 0;

    /// <summary>Returns the memory to the pool.</summary>
    public void Dispose() => Interlocked.Exchange(ref _bytes, null)?.Dispose();
}

/// <summary>
/// Reads and writes on the file systems beyond their members: whole files into buffers of their own, existence, and
/// the blocking forms of the dual-mode members (each one the member called with <c>async: false</c>, complete when it
/// returns).
/// </summary>
public static class FileSystemReads
{
    /// <summary>A whole file in native memory (dispose it), or null when it does not exist.</summary>
    public static FileBytes? ReadFile(this IFileSystem fileSystem, string path) => DualMode.Sync(fileSystem.ReadFileAsync(path, async: false, default));

    /// <inheritdoc cref="ReadFile"/>
    public static async ValueTask<FileBytes?> ReadFileAsync(this IFileSystem fileSystem, string path, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        var bytes = new FileBytes();
        try
        {
            if (await fileSystem.TryReadAllAsync(path, bytes.Writer, async, cancellationToken).ConfigureAwait(false)) return bytes;
        }
        catch
        {
            bytes.Dispose();
            throw;
        }
        bytes.Dispose();
        return null;
    }

    /// <summary>Whether a file exists (a read of no bytes).</summary>
    public static bool Exists(this IFileSystem fileSystem, string path) => DualMode.Sync(fileSystem.ExistsAsync(path, async: false, default));

    /// <inheritdoc cref="Exists"/>
    public static async ValueTask<bool> ExistsAsync(this IFileSystem fileSystem, string path, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        return await fileSystem.ReadRangeAsync(path, 0, Memory<byte>.Empty, null, async, cancellationToken).ConfigureAwait(false) is not null;
    }

    /// <inheritdoc cref="IFileSystem.ListAsync"/>
    public static IReadOnlyList<FileEntry> List(this IFileSystem fileSystem, string directory, string? startFrom = null) =>
        DualMode.Sync(fileSystem.ListAsync(directory, startFrom, async: false, default));

    /// <inheritdoc cref="IFileSystem.TryReadAllAsync"/>
    public static bool TryReadAll(this IFileSystem fileSystem, string path, IBufferWriter<byte> into) =>
        DualMode.Sync(fileSystem.TryReadAllAsync(path, into, async: false, default));

    /// <summary>
    /// Reads the bytes of a file from <paramref name="offset"/> into <paramref name="destination"/>: all it holds, fewer
    /// only when the file ends first. Returns the bytes read, or -1 when the file does not exist.
    /// </summary>
    public static unsafe int ReadRange(this IFileSystem fileSystem, string path, long offset, Span<byte> destination)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        // The span as memory for the one call: it completes before the span is unpinned.
        fixed (byte* pointer = destination)
        {
            Memory<byte> memory = destination.IsEmpty ? Memory<byte>.Empty : new PointerMemory(pointer, destination.Length).Memory;
            return DualMode.Sync(fileSystem.ReadRangeAsync(path, offset, memory, null, async: false, default)) is { } read ? read.Count : -1;
        }
    }

    /// <inheritdoc cref="ITailReadable.ReadTailAsync"/>
    public static FileTail? ReadTail(this ITailReadable fileSystem, string path, int length) =>
        DualMode.Sync(fileSystem.ReadTailAsync(path, length, async: false, default));

    /// <inheritdoc cref="IWritableFileSystem.TryCreateAsync"/>
    public static bool TryCreate(this IWritableFileSystem fileSystem, string path, ReadOnlyMemory<byte> content) =>
        DualMode.Sync(fileSystem.TryCreateAsync(path, content, async: false, default));

    /// <inheritdoc cref="IWritableFileSystem.OverwriteAsync"/>
    public static void Overwrite(this IWritableFileSystem fileSystem, string path, ReadOnlyMemory<byte> content) =>
        DualMode.Sync(fileSystem.OverwriteAsync(path, content, async: false, default));

    /// <inheritdoc cref="IWritableFileSystem.DeleteAsync"/>
    public static bool Delete(this IWritableFileSystem fileSystem, string path) => DualMode.Sync(fileSystem.DeleteAsync(path, async: false, default));

    /// <inheritdoc cref="IWritableFileSystem.ListAllAsync"/>
    public static IReadOnlyList<FileEntry> ListAll(this IWritableFileSystem fileSystem, string directory) =>
        DualMode.Sync(fileSystem.ListAllAsync(directory, async: false, default));
}
