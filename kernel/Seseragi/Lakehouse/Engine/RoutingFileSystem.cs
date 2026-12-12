using Kaminari.Sazanami.Concurrency;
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
/// <param name="open">
/// Makes the file system of a bucket (given as <c>scheme://authority</c>), asynchronously or (false) on the calling
/// thread: in the mode of the call that first comes to the bucket (opening may ask where the bucket is).
/// </param>
public sealed class RoutingFileSystem(Func<string, bool, CancellationToken, ValueTask<IWritableFileSystem>> open) : IWritableFileSystem, IDisposable
{
    private readonly OpenedOnce<IWritableFileSystem> _systems = new(open);

    /// <param name="open">Makes the file system of a bucket (given as <c>scheme://authority</c>) on the calling thread.</param>
    public RoutingFileSystem(Func<string, IWritableFileSystem> open)
        : this((bucket, _, _) => ValueTask.FromResult(open(bucket)))
    {
    }

    /// <summary>The file system of <paramref name="path"/>'s bucket (opened on the calling thread) and the path relative to it.</summary>
    private (IWritableFileSystem System, string Bucket, string Key) Route(string path) => DualMode.Sync(RouteAsync(path, async: false, default));

    /// <summary>The file system of <paramref name="path"/>'s bucket (opened in the mode given) and the path relative to it.</summary>
    private async ValueTask<(IWritableFileSystem System, string Bucket, string Key)> RouteAsync(string path, bool async, CancellationToken cancellationToken)
    {
        string bucket = RoutingFileStore.BucketOf(path);
        string key = path.Length > bucket.Length ? path[(bucket.Length + 1)..] : "";
        return (await _systems.GetAsync(bucket, async, cancellationToken).ConfigureAwait(false), bucket, key);
    }

    private static IReadOnlyList<FileEntry> Named(string bucket, IReadOnlyList<FileEntry> entries) =>
        [.. entries.Select(e => e with { Path = $"{bucket}/{e.Path}" })];

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<FileEntry>> ListAsync(string directory, string? startFrom, bool async, CancellationToken cancellationToken)
    {
        var (system, bucket, key) = await RouteAsync(directory, async, cancellationToken).ConfigureAwait(false);
        return Named(bucket, await system.ListAsync(key, startFrom, async, cancellationToken).ConfigureAwait(false));
    }

    /// <inheritdoc/>
    public async ValueTask<bool> TryReadAllAsync(string path, IBufferWriter<byte> into, bool async, CancellationToken cancellationToken)
    {
        var (system, _, key) = await RouteAsync(path, async, cancellationToken).ConfigureAwait(false);
        return await system.TryReadAllAsync(key, into, async, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<FileRead?> ReadRangeAsync(string path, long offset, Memory<byte> destination, string? version, bool async,
        CancellationToken cancellationToken)
    {
        var (system, _, key) = await RouteAsync(path, async, cancellationToken).ConfigureAwait(false);
        return await system.ReadRangeAsync(key, offset, destination, version, async, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<bool> TryCreateAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
    {
        var (system, _, key) = await RouteAsync(path, async, cancellationToken).ConfigureAwait(false);
        return await system.TryCreateAsync(key, content, async, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask OverwriteAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
    {
        var (system, _, key) = await RouteAsync(path, async, cancellationToken).ConfigureAwait(false);
        await system.OverwriteAsync(key, content, async, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public FileWriteStream OpenWrite(string path, bool createOnly)
    {
        var (system, _, key) = Route(path);
        return system.OpenWrite(key, createOnly);
    }

    /// <inheritdoc/>
    public async ValueTask<bool> DeleteAsync(string path, bool async, CancellationToken cancellationToken)
    {
        var (system, _, key) = await RouteAsync(path, async, cancellationToken).ConfigureAwait(false);
        return await system.DeleteAsync(key, async, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<FileEntry>> ListAllAsync(string directory, bool async, CancellationToken cancellationToken)
    {
        var (system, bucket, key) = await RouteAsync(directory, async, cancellationToken).ConfigureAwait(false);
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
