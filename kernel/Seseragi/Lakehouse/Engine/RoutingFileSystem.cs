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
    private readonly OpenedOnce<IWritableFileSystem> _systems = new(open);

    /// <summary>The file system of <paramref name="path"/>'s bucket and the path relative to it.</summary>
    private (IWritableFileSystem System, string Bucket, string Key) Route(string path)
    {
        string bucket = RoutingFileStore.BucketOf(path);
        string key = path.Length > bucket.Length ? path[(bucket.Length + 1)..] : "";
        return (_systems.Get(bucket), bucket, key);
    }

    private static IReadOnlyList<FileEntry> Named(string bucket, IReadOnlyList<FileEntry> entries) =>
        [.. entries.Select(e => e with { Path = $"{bucket}/{e.Path}" })];

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<FileEntry>> ListAsync(string directory, string? startFrom, bool async, CancellationToken cancellationToken)
    {
        var (system, bucket, key) = Route(directory);
        return Named(bucket, await system.ListAsync(key, startFrom, async, cancellationToken).ConfigureAwait(false));
    }

    /// <inheritdoc/>
    public ValueTask<bool> TryReadAllAsync(string path, IBufferWriter<byte> into, bool async, CancellationToken cancellationToken)
    {
        var (system, _, key) = Route(path);
        return system.TryReadAllAsync(key, into, async, cancellationToken);
    }

    /// <inheritdoc/>
    public ValueTask<FileRead?> ReadRangeAsync(string path, long offset, Memory<byte> destination, string? version, bool async,
        CancellationToken cancellationToken)
    {
        var (system, _, key) = Route(path);
        return system.ReadRangeAsync(key, offset, destination, version, async, cancellationToken);
    }

    /// <inheritdoc/>
    public ValueTask<bool> TryCreateAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
    {
        var (system, _, key) = Route(path);
        return system.TryCreateAsync(key, content, async, cancellationToken);
    }

    /// <inheritdoc/>
    public ValueTask OverwriteAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
    {
        var (system, _, key) = Route(path);
        return system.OverwriteAsync(key, content, async, cancellationToken);
    }

    /// <inheritdoc/>
    public FileWriteStream OpenWrite(string path, bool createOnly)
    {
        var (system, _, key) = Route(path);
        return system.OpenWrite(key, createOnly);
    }

    /// <inheritdoc/>
    public ValueTask<bool> DeleteAsync(string path, bool async, CancellationToken cancellationToken)
    {
        var (system, _, key) = Route(path);
        return system.DeleteAsync(key, async, cancellationToken);
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<FileEntry>> ListAllAsync(string directory, bool async, CancellationToken cancellationToken)
    {
        var (system, bucket, key) = Route(directory);
        return Named(bucket, await system.ListAllAsync(key, async, cancellationToken).ConfigureAwait(false));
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
    public void Dispose() => _systems.Dispose();
}
