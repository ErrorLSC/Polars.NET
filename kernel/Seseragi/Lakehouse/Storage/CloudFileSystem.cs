using System.Buffers;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Lakehouse.Storage;

/// <summary>
/// A table on an object store, rooted at a location such as <c>s3://bucket/dir/table</c>. Paths are relative to the
/// root; a file is also read by its absolute URL, inside or outside the root (not listed, written or deleted there).
/// Paths are plain text, never percent-decoded (<see cref="StorageLocations"/>).
/// </summary>
public sealed class CloudFileSystem : IWritableFileSystem, ITailReadable
{
    private readonly string _rootUrl;
    private readonly string _bucket;
    private readonly string _prefix; // the root's key, without a trailing slash; empty at the bucket's top
    private readonly ObjectStoreClient _client;
    private readonly IReadOnlySet<string> _schemes;
    private readonly OpenedOnce<ObjectStoreClient> _others; // the clients of the other buckets files are read in

    /// <param name="rootUrl">The root location.</param>
    /// <param name="bucket">The root's bucket (or container).</param>
    /// <param name="prefix">The root's key in it.</param>
    /// <param name="client">The client of the root's bucket.</param>
    /// <param name="schemes">The schemes of the store, by which other buckets' URLs are read.</param>
    /// <param name="openBucket">Opens the client of another bucket, asynchronously or (false) on the calling thread.</param>
    internal CloudFileSystem(
        string rootUrl, string bucket, string prefix, ObjectStoreClient client, IReadOnlySet<string> schemes,
        Func<string, bool, CancellationToken, ValueTask<ObjectStoreClient>> openBucket)
    {
        _rootUrl = rootUrl.TrimEnd('/');
        _bucket = bucket;
        _prefix = prefix.Trim('/');
        _client = client;
        _schemes = schemes;
        _others = new(openBucket);
    }

    /// <summary>The root location.</summary>
    public string Root => _rootUrl;

    /// <summary>The client of the root's bucket.</summary>
    internal ObjectStoreClient Client => _client;

    /// <summary>The key of a path relative to the root.</summary>
    /// <exception cref="ArgumentException">The path is absolute: a file outside the root is read by its URL, nothing more.</exception>
    private string Key(string relative)
    {
        if (relative.Contains("://", StringComparison.Ordinal) || StorageLocations.IsFileUri(relative))
            throw new ArgumentException($"The file system of '{_rootUrl}' reads a file by its URL, but lists, writes and deletes files by their paths "
                                        + $"under it: '{relative}' is not one.", nameof(relative));
        relative = relative.Trim('/');
        if (_prefix.Length == 0) return relative;
        return relative.Length == 0 ? _prefix : _prefix + "/" + relative;
    }

    /// <summary>
    /// The client and key of a path: relative to the root, or an absolute URL (plain, nothing decoded). Another bucket's
    /// client is opened in the mode of the read (S3 may ask where the bucket is).
    /// </summary>
    private ValueTask<(ObjectStoreClient Client, string Key)> ResolveAsync(string path, bool async, CancellationToken cancellationToken)
    {
        if (StorageLocations.IsFileUri(path)) throw new NotSupportedException($"The file system of '{_rootUrl}' cannot read '{path}'.");
        if (!UrlParts.TryParse(path, out UrlParts url)) return new((_client, Key(path)));
        if (path.StartsWith(_rootUrl + "/", StringComparison.Ordinal))
            return new((_client, Key(path[(_rootUrl.Length + 1)..])));

        if (!_schemes.Contains(url.LowerScheme))
            throw new NotSupportedException($"The file system of '{_rootUrl}' cannot read '{path}'.");
        string bucket = url.Authority.ToString();
        string key = url.Key.ToString();
        return bucket == _bucket ? new((_client, key)) : Other(bucket, key);

        async ValueTask<(ObjectStoreClient, string)> Other(string bucket, string key) =>
            (await _others.GetAsync(bucket, async, cancellationToken).ConfigureAwait(false), key);
    }

    private static string DirectoryPrefix(string key) => key.Length == 0 ? "" : key + "/";

    private static string EntryPrefix(string directory)
    {
        directory = directory.Trim('/');
        return directory.Length == 0 ? "" : directory + "/";
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<FileEntry>> ListAsync(string directory, string? startFrom, bool async, CancellationToken cancellationToken)
    {
        string prefix = DirectoryPrefix(Key(directory));
        string entryPrefix = EntryPrefix(directory);
        var names = new Dictionary<string, FileEntry>(StringComparer.Ordinal);

        void Add(ObjectInfo info)
        {
            if (!info.Key.StartsWith(prefix, StringComparison.Ordinal)) return;
            string name = info.Key[prefix.Length..];
            if (name.Length == 0 || name.Contains('/')) return; // directory markers and deeper keys
            if (startFrom is not null && string.CompareOrdinal(name, startFrom) < 0) return;
            names[name] = new FileEntry(entryPrefix + name, info.Size, info.LastModified);
        }

        // Listing after the offset skips the start of a long log; the offset itself is excluded by the store, so the
        // file named exactly that is asked for on its own.
        foreach (ObjectInfo info in await _client.ListAsync(prefix, delimited: true, startFrom is null ? null : prefix + startFrom, async, cancellationToken)
                     .ConfigureAwait(false))
            Add(info);
        if (!string.IsNullOrEmpty(startFrom) && await _client.HeadAsync(prefix + startFrom, async, cancellationToken).ConfigureAwait(false) is { } exact)
            Add(exact);

        return Sorted([.. names.Values]);
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<FileEntry>> ListAllAsync(string directory, bool async, CancellationToken cancellationToken)
    {
        string prefix = DirectoryPrefix(Key(directory));
        string entryPrefix = EntryPrefix(directory);
        List<FileEntry> entries = [];
        foreach (ObjectInfo info in await _client.ListAsync(prefix, delimited: false, startAfter: null, async, cancellationToken).ConfigureAwait(false))
        {
            if (!info.Key.StartsWith(prefix, StringComparison.Ordinal) || info.Key.EndsWith('/')) continue;
            string relative = info.Key[prefix.Length..];
            if (relative.Length > 0) entries.Add(new FileEntry(entryPrefix + relative, info.Size, info.LastModified));
        }
        return Sorted(entries);
    }

    // In place: a vacuum lists every file of a table.
    private static List<FileEntry> Sorted(List<FileEntry> entries)
    {
        entries.Sort(static (a, b) => string.CompareOrdinal(a.Path, b.Path));
        return entries;
    }

    /// <inheritdoc/>
    public async ValueTask<bool> TryReadAllAsync(string path, IBufferWriter<byte> into, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(into);
        var (client, key) = await ResolveAsync(path, async, cancellationToken).ConfigureAwait(false);
        return await client.GetAsync(key, into, async, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    /// <remarks>
    /// A read at a version the object no longer has fails with an <see cref="IOException"/>; other failures of the
    /// store keep their <see cref="StorageException"/> (callers tell credentials problems by its status).
    /// </remarks>
    public async ValueTask<FileRead?> ReadRangeAsync(string path, long offset, Memory<byte> destination, string? version, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        var (client, key) = await ResolveAsync(path, async, cancellationToken).ConfigureAwait(false);
        try
        {
            return await client.ReadRangeAsync(key, offset, destination, version, async, cancellationToken).ConfigureAwait(false) is { } read
                ? new FileRead(read.Count, read.Version)
                : null;
        }
        catch (StorageException e) when (e.Status == System.Net.HttpStatusCode.PreconditionFailed && version is not null)
        {
            throw new IOException($"the file changed while it was read (it is no longer at version {version})", e);
        }
    }

    /// <inheritdoc/>
    public bool CanReadTails => true;

    /// <inheritdoc/>
    public async ValueTask<FileTail?> ReadTailAsync(string path, int length, bool async, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        var (client, key) = await ResolveAsync(path, async, cancellationToken).ConfigureAwait(false);
        return await client.GetTailAsync(key, length, async, cancellationToken).ConfigureAwait(false) is { } tail
            ? new FileTail(tail.Tail, tail.Size, tail.Version)
            : null;
    }

    /// <inheritdoc/>
    public ValueTask<bool> TryCreateAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken) =>
        _client.PutIfAbsentAsync(Key(path), content, async, cancellationToken);

    /// <inheritdoc/>
    public ValueTask OverwriteAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken) =>
        _client.PutAsync(Key(path), content, async, cancellationToken);

    /// <summary>The size of the parts of streamed writes (stores take 5 MiB at least, but the last part).</summary>
    internal int UploadPartSize { get; set; } = 10 * 1024 * 1024;

    /// <summary>The parts of one streamed write uploaded at once (fewer where the store takes them in order).</summary>
    internal int UploadConcurrency { get; set; } = 8;

    /// <summary>The parts one streamed write may have (S3 and GCS take 10 000); larger files are refused.</summary>
    internal int MaxUploadParts { get; set; } = 10_000;

    /// <inheritdoc/>
    /// <remarks>
    /// A file of one part at most (<see cref="UploadPartSize"/>) is written with one request at commit; a larger one in
    /// parts, <see cref="UploadConcurrency"/> at a time (see <see cref="CloudWriteStream"/>).
    /// </remarks>
    public FileWriteStream OpenWrite(string path, bool createOnly) =>
        new CloudWriteStream(_client, Key(path), createOnly, UploadPartSize, UploadConcurrency, MaxUploadParts);

    /// <inheritdoc/>
    public async ValueTask<bool> DeleteAsync(string path, bool async, CancellationToken cancellationToken)
    {
        // Stores answer a delete of a missing object as a success; ask first so the answer means the same everywhere.
        string key = Key(path);
        if (await _client.HeadAsync(key, async, cancellationToken).ConfigureAwait(false) is null) return false;
        await _client.DeleteAsync(key, async, cancellationToken).ConfigureAwait(false);
        return true;
    }
}
