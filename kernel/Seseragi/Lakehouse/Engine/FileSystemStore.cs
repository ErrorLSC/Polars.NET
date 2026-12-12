using System.Runtime.CompilerServices;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Lakehouse.Engine;

/// <summary>
/// A file system as a store of files datasets read (an <see cref="IFileStore"/>): paths are URLs below
/// <see cref="Root"/> (such as <c>s3://bucket/dir/x.parquet</c> below <c>s3://bucket</c>), handed to the file system
/// relative to its root. A file is opened by one read of its last bytes (its size, footer and version); later reads
/// require that version, so a file replaced while it is read fails (<see cref="IOException"/>). The store's
/// asynchronous calls are the file system's asynchronous ones; a read of the blocking <see cref="IRandomAccess.ReadAt"/>
/// is the file system's blocking one. Listing needs a file system that lists at any depth
/// (<see cref="IWritableFileSystem"/>) for recursive listings. A path not ending with
/// '/' names a file (the convention of object stores: nothing is asked to tell directories apart). Files are written
/// (<see cref="IWritableFileStore"/>) through a writable file system (<see cref="IWritableFileSystem.OpenWrite"/>: a
/// cloud upload, a local file renamed into place); a read-only one refuses writes.
/// </summary>
public sealed class FileSystemStore : IWritableFileStore
{
    /// <summary>How many of a file's last bytes are read when it is opened (its footer, usually).</summary>
    internal const int TailRead = 64 * 1024;

    private readonly IFileSystem _fileSystem;

    /// <param name="fileSystem">The file system.</param>
    /// <param name="root">The URL of the file system's root: the prefix of every path of the store.</param>
    public FileSystemStore(IFileSystem fileSystem, string root)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        ArgumentException.ThrowIfNullOrEmpty(root);
        _fileSystem = fileSystem;
        Root = root.TrimEnd('/');
    }

    /// <summary>
    /// A failure's message; when the store refused the credentials (HTTP 401 or 403), with what to do: a file in another
    /// bucket than the others (a table's files may lie in several) needs credentials that reach that bucket too.
    /// </summary>
    private static string Explained(Exception e) => e is Storage.StorageException { Status: System.Net.HttpStatusCode.Forbidden or System.Net.HttpStatusCode.Unauthorized }
        ? $"{e.Message}. The credentials given do not reach this file: give cloudOptions whose credentials reach its bucket (one set of options reads all the buckets of a table)."
        : e.Message;

    /// <summary>The URL of the file system's root.</summary>
    public string Root { get; }

    /// <inheritdoc/>
    public bool CanList => true;

    /// <summary>A path of the store relative to the file system's root (empty for the root).</summary>
    /// <exception cref="ArgumentException">The path is not below the root.</exception>
    private string Relative(string path)
    {
        if (path.TrimEnd('/') == Root) return "";
        if (!path.StartsWith(Root + "/", StringComparison.Ordinal))
            throw new ArgumentException($"'{path}' is not below the store's root '{Root}'.", nameof(path));
        return path[(Root.Length + 1)..];
    }

    /// <inheritdoc/>
    public async IAsyncEnumerable<StoredFile> ListAsync(string prefix, bool recursive, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        string directory = Relative(prefix).TrimEnd('/');
        IReadOnlyList<FileEntry> entries;
        try
        {
            entries = recursive
                ? _fileSystem is IWritableFileSystem writable
                    ? await writable.ListAllAsync(directory, async: true, cancellationToken).ConfigureAwait(false)
                    : throw new NotSupportedException($"The file system of '{Root}' lists one directory at a time: give a glob without '**', or the files.")
                : await _fileSystem.ListAsync(directory, null, async: true, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e) when (e is not (IOException or NotSupportedException or OperationCanceledException))
        {
            throw new IOException($"{prefix}: listing failed: {Explained(e)}", e);
        }
        foreach (FileEntry entry in entries) yield return new StoredFile($"{Root}/{entry.Path}", entry.Size, entry.LastModified);
    }

    private IWritableFileSystem Writable => _fileSystem as IWritableFileSystem
        ?? throw new NotSupportedException($"The file system of '{Root}' cannot be written to.");

    /// <inheritdoc/>
    /// <exception cref="NotSupportedException">The file system is read-only.</exception>
    public FileWriteStream OpenWrite(string path, bool createOnly) => Writable.OpenWrite(Relative(path), createOnly);

    /// <inheritdoc/>
    /// <exception cref="NotSupportedException">The file system is read-only.</exception>
    public async ValueTask<bool> DeleteAsync(string path, CancellationToken cancellationToken = default)
    {
        IWritableFileSystem writable = Writable;
        return await writable.DeleteAsync(Relative(path), async: true, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>The file at a path, from a read of its last byte; null when there is none.</summary>
    public async ValueTask<StoredFile?> StatAsync(string path, CancellationToken cancellationToken = default)
    {
        using FileTail? tail = await TailAsync(path, 1, cancellationToken).ConfigureAwait(false);
        return tail is null ? null : new StoredFile(path, tail.Size, null, tail.Version);
    }

    /// <summary>Opens a file whose size is known: nothing is read until it is.</summary>
    public ValueTask<IRandomAccess> OpenAsync(StoredFile file, CancellationToken cancellationToken = default) =>
        ValueTask.FromResult<IRandomAccess>(new Source(this, file.Path, Relative(file.Path), file.Size, file.ETag, null));

    /// <summary>
    /// Opens a file with one read of its last bytes (its size, footer and version), held by the source until it is
    /// disposed; null when there is none.
    /// </summary>
    public async ValueTask<IRandomAccess?> OpenAsync(string path, CancellationToken cancellationToken = default)
    {
        if (await TailAsync(path, TailRead, cancellationToken).ConfigureAwait(false) is not { } tail) return null;
        return new Source(this, path, Relative(path), tail.Size, tail.Version, tail);
    }

    private async ValueTask<FileTail?> TailAsync(string path, int length, CancellationToken cancellationToken)
    {
        string relative = Relative(path);
        try
        {
            return _fileSystem is ITailReadable { CanReadTails: true } tails
                ? await tails.ReadTailAsync(relative, length, async: true, cancellationToken).ConfigureAwait(false)
                : throw new NotSupportedException($"The file system of '{Root}' cannot read a file's end without its size: list its files first.");
        }
        catch (Exception e) when (e is not (IOException or NotSupportedException or OperationCanceledException))
        {
            throw new IOException($"{path}: {Explained(e)}", e);
        }
    }

    /// <summary>
    /// A file of the store read by ranges at the version first seen, its last bytes held when they were read on opening
    /// (<see cref="FileSystemRandomAccess"/>); failures name its URL and explain refused credentials.
    /// </summary>
    private sealed class Source(FileSystemStore store, string path, string relative, long length, string? version, FileTail? tail)
        : FileSystemRandomAccess(store._fileSystem, relative, length, version, tail), IStoredSource
    {
        public StoredFile Stored => new(path, Length, null, Version);

        protected override string Name => path;

        protected override Exception Failure(Exception e) => new IOException($"{path}: {Explained(e)}", e);
    }
}
