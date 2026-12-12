namespace Kaminari.Seseragi.Files.IO;

/// <summary>
/// The files of several stores as one: each path goes to the store of its URL's scheme and authority
/// (<c>s3://bucket</c>, <c>abfss://container@account.dfs.core.windows.net</c>), which <c>open</c> makes when a path of it
/// first comes; the stores are kept until this one is disposed. A dataset whose files lie in several buckets reads them
/// through one (its files keep their order); paths are URLs, as the stores it routes to spell them.
/// </summary>
/// <param name="open">Makes the store of a bucket (given as <c>scheme://authority</c>) and what to dispose with it.</param>
public sealed class RoutingFileStore(Func<string, (IWritableFileStore Store, IDisposable? Owner)> open) : IWritableFileStore, IDisposable
{
    private readonly object _lock = new();
    private readonly Dictionary<string, (IWritableFileStore Store, IDisposable? Owner)> _stores = new(StringComparer.Ordinal);
    private bool _disposed;

    /// <summary>The scheme and authority of a URL (<c>s3://bucket</c> of <c>s3://bucket/dir/x.parquet</c>).</summary>
    /// <exception cref="ArgumentException">The path is not a URL.</exception>
    public static string BucketOf(string path)
    {
        ArgumentNullException.ThrowIfNull(path);
        int scheme = path.IndexOf("://", StringComparison.Ordinal);
        if (scheme <= 0 || path.Length == scheme + 3)
            throw new ArgumentException($"'{path}' is not a URL (scheme://bucket/…): files of several stores are named by URLs.", nameof(path));
        int slash = path.IndexOf('/', scheme + 3);
        return slash < 0 ? path : path[..slash];
    }

    /// <summary>The store of <paramref name="path"/>'s bucket, made when first asked for.</summary>
    private IWritableFileStore StoreOf(string path)
    {
        string bucket = BucketOf(path);
        lock (_lock)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_stores.TryGetValue(bucket, out var known)) return known.Store;
        }
        // Made outside the lock: making a store may ask where its bucket is (an S3 region lookup), which holds up no
        // other bucket's files. Two first paths of one bucket may both make it: the first kept is used, the other's
        // owner disposed.
        (IWritableFileStore Store, IDisposable? Owner) made = open(bucket);
        IWritableFileStore? kept = null;
        lock (_lock)
        {
            if (!_disposed)
            {
                if (!_stores.TryGetValue(bucket, out var existing)) _stores[bucket] = existing = made;
                kept = existing.Store;
            }
        }
        if (!ReferenceEquals(kept, made.Store)) made.Owner?.Dispose();
        return kept ?? throw new ObjectDisposedException(nameof(RoutingFileStore));
    }

    /// <inheritdoc/>
    public bool CanList => true;

    /// <inheritdoc/>
    public IAsyncEnumerable<StoredFile> ListAsync(string prefix, bool recursive, CancellationToken cancellationToken = default) =>
        StoreOf(prefix).ListAsync(prefix, recursive, cancellationToken);

    /// <inheritdoc/>
    public ValueTask<StoredFile?> StatAsync(string path, CancellationToken cancellationToken = default) => StoreOf(path).StatAsync(path, cancellationToken);

    /// <inheritdoc/>
    public ValueTask<IRandomAccess> OpenAsync(StoredFile file, CancellationToken cancellationToken = default) => StoreOf(file.Path).OpenAsync(file, cancellationToken);

    /// <inheritdoc/>
    public ValueTask<IRandomAccess?> OpenAsync(string path, CancellationToken cancellationToken = default) => StoreOf(path).OpenAsync(path, cancellationToken);

    /// <inheritdoc/>
    public FileWriteStream OpenWrite(string path, bool createOnly) => StoreOf(path).OpenWrite(path, createOnly);

    /// <inheritdoc/>
    public ValueTask<bool> DeleteAsync(string path, CancellationToken cancellationToken = default) => StoreOf(path).DeleteAsync(path, cancellationToken);

    /// <summary>Disposes what the stores opened came with.</summary>
    public void Dispose()
    {
        (IWritableFileStore Store, IDisposable? Owner)[] opened;
        lock (_lock)
        {
            if (_disposed) return;
            _disposed = true;
            opened = [.. _stores.Values];
            _stores.Clear();
        }
        List<Exception> errors = [];
        foreach (var (_, owner) in opened)
        {
            try
            {
                owner?.Dispose();
            }
            catch (Exception e)
            {
                errors.Add(e);
            }
        }
        if (errors.Count > 0) throw new AggregateException(errors);
    }
}
