using System.Buffers;

namespace Kaminari.Seseragi.Lakehouse.Engine;

/// <summary>A file as a listing reports it.</summary>
/// <param name="Path">The path relative to the table root, with <c>/</c> separators.</param>
/// <param name="Size">The size in bytes.</param>
/// <param name="LastModified">The modification time.</param>
public readonly record struct FileEntry(string Path, long Size, DateTimeOffset LastModified);

/// <summary>
/// The storage a table lives on, rooted at the table directory. Paths are relative to that root and use
/// <c>/</c> separators. This is what an engine implements to let the kernel read a table.
/// </summary>
/// <remarks>
/// Paths are plain text, never percent-decoded: a file named <c>a%41 b.parquet</c> is that name (a Delta log's
/// encoded paths are decoded where they are read from it; <see cref="Storage.StorageLocations"/>). A path given to
/// <see cref="TryReadAllAsync"/> or <see cref="ReadRangeAsync"/> (or <see cref="ITailReadable.ReadTailAsync"/>) may
/// also be absolute (such as <c>s3://bucket/dir/file</c>, <c>file:/dir/file</c> or <c>file:///dir/file</c>), because
/// the log may point outside the table: data files of a shallow clone, deletion vectors of storage type <c>p</c>,
/// sidecars of a V2 checkpoint, an Iceberg table's locations. A file system reads such a file when it can reach it and
/// throws otherwise.
/// </remarks>
public interface IFileSystem
{
    /// <summary>
    /// Lists the files directly inside <paramref name="directory"/> (not its subdirectories), in ordinal order
    /// of their names. With <paramref name="startFrom"/> only files whose name is not less than it are returned.
    /// A directory that does not exist lists as empty.
    /// </summary>
    /// <param name="directory">The directory, relative to the root.</param>
    /// <param name="startFrom">The least name listed; null for all.</param>
    /// <param name="async">
    /// Whether to run asynchronously. With false the call does its work on the calling thread and the task is complete
    /// when it returns (blocking callers rely on it); a file system whose storage has no asynchronous access (a local
    /// disk) completes at once in both modes.
    /// </param>
    /// <param name="cancellationToken">Cancels the call.</param>
    ValueTask<IReadOnlyList<FileEntry>> ListAsync(string directory, string? startFrom, bool async, CancellationToken cancellationToken);

    /// <summary>
    /// Appends a whole file to <paramref name="into"/> (the caller's buffer: native memory, as a rule); false, nothing
    /// written, when it does not exist. <see cref="FileSystemReads.ReadFile"/> reads into a buffer of its own.
    /// </summary>
    /// <inheritdoc cref="ListAsync" path="/param[@name='async']"/>
    ValueTask<bool> TryReadAllAsync(string path, IBufferWriter<byte> into, bool async, CancellationToken cancellationToken);

    /// <summary>
    /// Reads the bytes of a file from <paramref name="offset"/> into <paramref name="destination"/>: all it holds, fewer
    /// only when the file ends first; null when the file does not exist. With <paramref name="version"/> the file must
    /// be at that version (one a read told before), so that a file replaced while it is read is noticed rather than
    /// mixed; storage without versions ignores it and tells none.
    /// </summary>
    /// <exception cref="IOException">The file is not at <paramref name="version"/> (it changed), or the read failed.</exception>
    /// <inheritdoc cref="ListAsync" path="/param[@name='async']"/>
    ValueTask<FileRead?> ReadRangeAsync(string path, long offset, Memory<byte> destination, string? version, bool async, CancellationToken cancellationToken);
}

/// <summary>A read of part of a file: the bytes read, and the file's version when the read tells it.</summary>
/// <param name="Count">The bytes read (fewer than asked when the file ends first; none past its end).</param>
/// <param name="Version">The file's version (an object store's ETag or generation), when the read tells it.</param>
public readonly record struct FileRead(int Count, string? Version);
