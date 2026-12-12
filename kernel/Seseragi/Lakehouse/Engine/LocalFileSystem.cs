using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Lakehouse.Storage;
using System.Buffers;
using Kaminari.Sazanami.Buffers;
using Microsoft.Win32.SafeHandles;

namespace Kaminari.Seseragi.Lakehouse.Engine;

/// <summary>
/// A table on the local disk; a file outside it is read by its absolute path (never listed, written or deleted). Reads
/// and writes are done on the calling thread in both modes (the runtime's asynchronous file access on Linux is the
/// thread pool's blocking calls, and local reads do not wait on a network).
/// </summary>
public sealed class LocalFileSystem : IWritableFileSystem, ITailReadable
{
    private readonly string _root;

    /// <summary>Creates a file system rooted at the table directory.</summary>
    public LocalFileSystem(string tableDirectory)
    {
        if (string.IsNullOrEmpty(tableDirectory)) throw new ArgumentException("The table directory is required.", nameof(tableDirectory));
        _root = Path.GetFullPath(tableDirectory);
    }

    /// <summary>The absolute table directory.</summary>
    public string Root => _root;

    /// <summary>
    /// A path's local file: relative to the root, or absolute (a rooted path, a <c>file:</c> URI); plain text, nothing
    /// decoded (<see cref="StorageLocations"/>).
    /// </summary>
    private string Resolve(string relative)
    {
        if (relative.Length == 0) return _root;
        if (StorageLocations.IsFileUri(relative)) return StorageLocations.LocalPathOf(relative);
        if (relative.Contains("://", StringComparison.Ordinal))
            throw new NotSupportedException($"The local file system cannot read '{relative}'.");
        return Path.IsPathRooted(relative) ? relative : Path.Combine(_root, relative.Replace('/', Path.DirectorySeparatorChar));
    }

    /// <summary>The local file of a path relative to the root.</summary>
    /// <exception cref="ArgumentException">The path is absolute: a file outside the root is read by it, nothing more.</exception>
    private string Under(string path) => StorageLocations.IsAbsolute(path)
        ? throw new ArgumentException($"The file system of '{_root}' reads a file by its absolute path, but lists, writes and deletes files by "
                                      + $"their paths under it: '{path}' is not one.", nameof(path))
        : Resolve(path);

    /// <inheritdoc/>
    public ValueTask<IReadOnlyList<FileEntry>> ListAsync(string directory, string? startFrom, bool async, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return ValueTask.FromResult(List(directory, startFrom));
    }

    private IReadOnlyList<FileEntry> List(string directory, string? startFrom)
    {
        var dir = new DirectoryInfo(Under(directory));
        if (!dir.Exists) return [];

        string prefix = directory.Length == 0 ? "" : directory.TrimEnd('/') + "/";
        List<FileEntry> result = [];
        foreach (FileInfo file in dir.EnumerateFiles())
        {
            if (startFrom is not null && string.CompareOrdinal(file.Name, startFrom) < 0) continue;
            try
            {
                result.Add(new FileEntry(prefix + file.Name, file.Length, file.LastWriteTimeUtc));
            }
            catch (FileNotFoundException)
            {
                // Gone since it was listed, such as another writer's temporary file: not part of the listing.
            }
        }
        result.Sort(static (a, b) => string.CompareOrdinal(a.Path, b.Path));
        return result;
    }

    /// <inheritdoc/>
    public ValueTask<bool> TryReadAllAsync(string path, IBufferWriter<byte> into, bool async, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return ValueTask.FromResult(TryReadAll(path, into));
    }

    private bool TryReadAll(string path, IBufferWriter<byte> into)
    {
        ArgumentNullException.ThrowIfNull(into);
        SafeFileHandle file;
        try
        {
            file = File.OpenHandle(Resolve(path));
        }
        catch (Exception e) when (e is FileNotFoundException or DirectoryNotFoundException)
        {
            return false;
        }
        using (file)
        {
            // Straight into the caller's buffer, as much as the file holds (it may grow while read).
            long offset = 0;
            int hint = (int)Math.Clamp(RandomAccess.GetLength(file), 1, 1 << 20);
            while (true)
            {
                Span<byte> span = into.GetSpan(hint);
                int read = RandomAccess.Read(file, span, offset);
                if (read == 0) return true;
                into.Advance(read);
                offset += read;
                hint = 1 << 16;
            }
        }
    }

    /// <inheritdoc/>
    public bool CanReadTails => true;

    /// <inheritdoc/>
    public ValueTask<FileTail?> ReadTailAsync(string path, int length, bool async, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return ValueTask.FromResult(ReadTail(path, length));
    }

    private FileTail? ReadTail(string path, int length)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        SafeFileHandle file;
        try
        {
            file = File.OpenHandle(Resolve(path));
        }
        catch (Exception e) when (e is FileNotFoundException or DirectoryNotFoundException)
        {
            return null;
        }
        using (file)
        {
            long size = RandomAccess.GetLength(file);
            int count = (int)Math.Min(length, size);
            if (count == 0) return new FileTail(default, size);
            // Read into before it is looked at (all of it, or refused): taken as it is.
            var tail = new NativeByteBuffer(count, pooled: true);
            try
            {
                int total = 0;
                while (total < count && RandomAccess.Read(file, tail.Span[total..count], size - count + total) is var read and > 0) total += read;
                // A tail is the file's last bytes: one cut short (the file shrank while read) would lie at the wrong offsets.
                if (total != count) throw new IOException($"{path} changed while its end was read ({total} of its last {count} bytes).");
                return new FileTail(tail.Memory[..count], size, owner: tail);
            }
            catch
            {
                tail.Release();
                throw;
            }
        }
    }

    /// <inheritdoc/>
    public ValueTask<FileRead?> ReadRangeAsync(string path, long offset, Memory<byte> destination, string? version, bool async,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return ValueTask.FromResult(ReadRange(path, offset, destination.Span) is var read and >= 0 ? new FileRead(read, null) : (FileRead?)null);
    }

    private int ReadRange(string path, long offset, Span<byte> destination)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        SafeFileHandle file;
        try
        {
            file = File.OpenHandle(Resolve(path));
        }
        catch (Exception e) when (e is FileNotFoundException or DirectoryNotFoundException)
        {
            return -1;
        }
        using (file)
        {
            int total = 0;
            while (total < destination.Length)
            {
                int read = RandomAccess.Read(file, destination[total..], offset + total);
                if (read == 0) break;
                total += read;
            }
            return total;
        }
    }

    /// <inheritdoc/>
    public ValueTask<bool> TryCreateAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        string target = Under(path);
        return ValueTask.FromResult(LocalFileWrites.Publish(LocalFileWrites.WriteTemp(target, content), target, createOnly: true));
    }

    /// <inheritdoc/>
    /// <remarks>The bytes go to a hidden temporary file beside the target, flushed to disk and renamed at commit.</remarks>
    public FileWriteStream OpenWrite(string path, bool createOnly) => LocalFileWrites.OpenWrite(Under(path), createOnly);

    /// <inheritdoc/>
    public ValueTask<IReadOnlyList<FileEntry>> ListAllAsync(string directory, bool async, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return ValueTask.FromResult(ListAll(directory));
    }

    private IReadOnlyList<FileEntry> ListAll(string directory)
    {
        var dir = new DirectoryInfo(Under(directory));
        if (!dir.Exists) return [];
        List<FileEntry> result = [];
        foreach (FileInfo file in dir.EnumerateFiles("*", SearchOption.AllDirectories))
        {
            try
            {
                string relative = Path.GetRelativePath(Root, file.FullName).Replace(Path.DirectorySeparatorChar, '/');
                result.Add(new FileEntry(relative, file.Length, file.LastWriteTimeUtc));
            }
            catch (FileNotFoundException)
            {
                // Gone since it was listed.
            }
        }
        result.Sort(static (a, b) => string.CompareOrdinal(a.Path, b.Path));
        return result;
    }

    /// <inheritdoc/>
    public IReadOnlyList<string> ListDirectories(string directory)
    {
        var dir = new DirectoryInfo(Under(directory));
        if (!dir.Exists) return [];
        List<string> result = [];
        foreach (DirectoryInfo sub in dir.EnumerateDirectories("*", SearchOption.AllDirectories))
            result.Add(Path.GetRelativePath(Root, sub.FullName).Replace(Path.DirectorySeparatorChar, '/'));
        result.Sort(StringComparer.Ordinal);
        return result;
    }

    /// <inheritdoc/>
    public void CreateDirectory(string directory) => Directory.CreateDirectory(Under(directory));

    /// <inheritdoc/>
    public bool DeleteDirectoryIfEmpty(string directory)
    {
        string target = Under(directory);
        if (directory.Length == 0 || !Directory.Exists(target) || Directory.EnumerateFileSystemEntries(target).Any()) return false;
        try
        {
            Directory.Delete(target, recursive: false);
            return true;
        }
        catch (IOException)
        {
            return false; // something was written into it meanwhile
        }
    }

    /// <inheritdoc/>
    public ValueTask<bool> DeleteAsync(string path, bool async, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        string target = Under(path);
        if (!File.Exists(target)) return ValueTask.FromResult(false);
        File.Delete(target);
        return ValueTask.FromResult(true);
    }

    /// <inheritdoc/>
    public ValueTask OverwriteAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        string target = Under(path);
        LocalFileWrites.Publish(LocalFileWrites.WriteTemp(target, content), target, createOnly: false);
        return ValueTask.CompletedTask;
    }

}

