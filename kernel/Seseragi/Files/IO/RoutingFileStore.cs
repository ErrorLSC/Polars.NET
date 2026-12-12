namespace Kaminari.Seseragi.Files.IO;

/// <summary>
/// The files of several stores as one: each path goes to the store of its URL's scheme and authority
/// (<c>s3://bucket</c>, <c>abfss://container@account.dfs.core.windows.net</c>), which <c>open</c> makes when a path of it
/// first comes; the stores are kept until this one is disposed. A dataset whose files lie in several buckets reads them
/// through one (its files keep their order); paths are URLs, as the stores it routes to spell them.
/// </summary>
/// <param name="open">
/// Makes the store of a bucket (given as <c>scheme://authority</c>) and what to dispose with it, asynchronously or
/// (false) on the calling thread: asynchronously for the store's calls (all asynchronous), but <see cref="OpenWrite"/>.
/// </param>
public sealed class RoutingFileStore(Func<string, bool, CancellationToken, ValueTask<(IWritableFileStore Store, IDisposable? Owner)>> open)
    : IWritableFileStore, IDisposable
{
    private readonly OpenedOnce<(IWritableFileStore Store, IDisposable? Owner)> _stores = new(open, static made => made.Owner?.Dispose());

    /// <param name="open">Makes the store of a bucket (given as <c>scheme://authority</c>) on the calling thread, and what to dispose with it.</param>
    public RoutingFileStore(Func<string, (IWritableFileStore Store, IDisposable? Owner)> open)
        : this((bucket, _, _) => ValueTask.FromResult(open(bucket)))
    {
    }

    /// <summary>The scheme and authority of a URL (<c>s3://bucket</c> of <c>s3://bucket/dir/x.parquet</c>).</summary>
    /// <exception cref="ArgumentException">The path is not a URL.</exception>
    public static string BucketOf(string path)
    {
        ArgumentNullException.ThrowIfNull(path);
        if (!UrlParts.TryParse(path, out UrlParts url) || url.Authority.IsEmpty && url.Path.IsEmpty)
            throw new ArgumentException($"'{path}' is not a URL (scheme://bucket/…): files of several stores are named by URLs.", nameof(path));
        return url.Path.IsEmpty ? path : url.Root.ToString();
    }

    /// <summary>The store of <paramref name="path"/>'s bucket, made (on the calling thread) when first asked for.</summary>
    private IWritableFileStore StoreOf(string path) => _stores.Get(BucketOf(path)).Store;

    /// <summary>The store of <paramref name="path"/>'s bucket, made (asynchronously) when first asked for.</summary>
    private async ValueTask<IWritableFileStore> StoreOfAsync(string path, CancellationToken cancellationToken) =>
        (await _stores.GetAsync(BucketOf(path), async: true, cancellationToken).ConfigureAwait(false)).Store;

    /// <inheritdoc/>
    public bool CanList => true;

    /// <inheritdoc/>
    public async IAsyncEnumerable<StoredFile> ListAsync(string prefix, bool recursive,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        IWritableFileStore store = await StoreOfAsync(prefix, cancellationToken).ConfigureAwait(false);
        await foreach (StoredFile file in store.ListAsync(prefix, recursive, cancellationToken).ConfigureAwait(false)) yield return file;
    }

    /// <inheritdoc/>
    public async ValueTask<StoredFile?> StatAsync(string path, CancellationToken cancellationToken = default) =>
        await (await StoreOfAsync(path, cancellationToken).ConfigureAwait(false)).StatAsync(path, cancellationToken).ConfigureAwait(false);

    /// <inheritdoc/>
    public async ValueTask<IRandomAccess> OpenAsync(StoredFile file, CancellationToken cancellationToken = default) =>
        await (await StoreOfAsync(file.Path, cancellationToken).ConfigureAwait(false)).OpenAsync(file, cancellationToken).ConfigureAwait(false);

    /// <inheritdoc/>
    public async ValueTask<IRandomAccess?> OpenAsync(string path, CancellationToken cancellationToken = default) =>
        await (await StoreOfAsync(path, cancellationToken).ConfigureAwait(false)).OpenAsync(path, cancellationToken).ConfigureAwait(false);

    /// <inheritdoc/>
    public FileWriteStream OpenWrite(string path, bool createOnly) => StoreOf(path).OpenWrite(path, createOnly);

    /// <inheritdoc/>
    public async ValueTask<bool> DeleteAsync(string path, CancellationToken cancellationToken = default) =>
        await (await StoreOfAsync(path, cancellationToken).ConfigureAwait(false)).DeleteAsync(path, cancellationToken).ConfigureAwait(false);

    /// <summary>Disposes what the stores opened came with.</summary>
    public void Dispose() => _stores.Dispose();
}
