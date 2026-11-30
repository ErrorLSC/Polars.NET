using System.Buffers;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Lakehouse.Engine;

/// <summary>
/// The file systems of several buckets as one, rooted nowhere: paths are URLs (<c>s3://bucket/dir/x.avro</c>), each
/// handed to the file system of its scheme and authority relative to it; <c>open</c> makes that file system (rooted at
/// <c>scheme://authority</c>) when a path of the bucket first comes, kept until this one is disposed. Listings name
/// their files by URL. A table whose files go to several buckets (Iceberg's <c>write.data.path</c> and
/// <c>write.metadata.path</c> elsewhere than its location) is written through one.
/// </summary>
/// <param name="open">Makes the file system of a bucket (given as <c>scheme://authority</c>).</param>
public sealed class RoutingFileSystem(Func<string, IWritableFileSystem> open) : IWritableFileSystem, IDisposable
{
    private readonly object _lock = new();
    private readonly Dictionary<string, IWritableFileSystem> _systems = new(StringComparer.Ordinal);
    private bool _disposed;

    /// <summary>The file system of <paramref name="path"/>'s bucket and the path relative to it.</summary>
    private (IWritableFileSystem System, string Bucket, string Key) Route(string path)
    {
        string bucket = RoutingFileStore.BucketOf(path);
        string key = path.Length > bucket.Length ? path[(bucket.Length + 1)..] : "";
        lock (_lock)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (!_systems.TryGetValue(bucket, out IWritableFileSystem? system)) _systems[bucket] = system = open(bucket);
            return (system, bucket, key);
        }
    }

    private static IReadOnlyList<FileEntry> Named(string bucket, IReadOnlyList<FileEntry> entries) =>
        [.. entries.Select(e => e with { Path = $"{bucket}/{e.Path}" })];

    /// <inheritdoc/>
    public IReadOnlyList<FileEntry> List(string directory, string? startFrom = null)
    {
        var (system, bucket, key) = Route(directory);
        return Named(bucket, system.List(key, startFrom));
    }

    /// <inheritdoc/>
    public bool TryReadAll(string path, IBufferWriter<byte> into)
    {
        var (system, _, key) = Route(path);
        return system.TryReadAll(key, into);
    }

    /// <inheritdoc/>
    public int ReadRange(string path, long offset, Span<byte> destination)
    {
        var (system, _, key) = Route(path);
        return system.ReadRange(key, offset, destination);
    }

    /// <inheritdoc/>
    public bool TryCreate(string path, ReadOnlyMemory<byte> content)
    {
        var (system, _, key) = Route(path);
        return system.TryCreate(key, content);
    }

    /// <inheritdoc/>
    public void Overwrite(string path, ReadOnlyMemory<byte> content)
    {
        var (system, _, key) = Route(path);
        system.Overwrite(key, content);
    }

    /// <inheritdoc/>
    public FileWriteStream OpenWrite(string path, bool createOnly)
    {
        var (system, _, key) = Route(path);
        return system.OpenWrite(key, createOnly);
    }

    /// <inheritdoc/>
    public bool Delete(string path)
    {
        var (system, _, key) = Route(path);
        return system.Delete(key);
    }

    /// <inheritdoc/>
    public IReadOnlyList<FileEntry> ListAll(string directory)
    {
        var (system, bucket, key) = Route(directory);
        return Named(bucket, system.ListAll(key));
    }

    /// <inheritdoc/>
    public IReadOnlyList<string> ListDirectories(string directory)
    {
        var (system, bucket, key) = Route(directory);
        return [.. system.ListDirectories(key).Select(d => $"{bucket}/{d}")];
    }

    /// <inheritdoc/>
    public bool DeleteDirectoryIfEmpty(string directory)
    {
        var (system, _, key) = Route(directory);
        return system.DeleteDirectoryIfEmpty(key);
    }

    /// <inheritdoc/>
    public void CreateDirectory(string directory)
    {
        var (system, _, key) = Route(directory);
        system.CreateDirectory(key);
    }

    /// <summary>Disposes the buckets' file systems.</summary>
    public void Dispose()
    {
        IWritableFileSystem[] opened;
        lock (_lock)
        {
            if (_disposed) return;
            _disposed = true;
            opened = [.. _systems.Values];
            _systems.Clear();
        }
        List<Exception> errors = [];
        foreach (IWritableFileSystem system in opened)
        {
            try
            {
                (system as IDisposable)?.Dispose();
            }
            catch (Exception e)
            {
                errors.Add(e);
            }
        }
        if (errors.Count > 0) throw new AggregateException(errors);
    }
}
