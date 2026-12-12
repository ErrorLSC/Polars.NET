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
    private readonly Func<string, ObjectStoreClient> _openBucket;
    private readonly Dictionary<string, ObjectStoreClient> _others = new(StringComparer.Ordinal);

    internal CloudFileSystem(
        string rootUrl, string bucket, string prefix, ObjectStoreClient client, IReadOnlySet<string> schemes,
        Func<string, ObjectStoreClient> openBucket)
    {
        _rootUrl = rootUrl.TrimEnd('/');
        _bucket = bucket;
        _prefix = prefix.Trim('/');
        _client = client;
        _schemes = schemes;
        _openBucket = openBucket;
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

    /// <summary>The client and key of a path: relative to the root, or an absolute URL (plain, nothing decoded).</summary>
    private (ObjectStoreClient Client, string Key) Resolve(string path)
    {
        if (StorageLocations.IsFileUri(path)) throw new NotSupportedException($"The file system of '{_rootUrl}' cannot read '{path}'.");
        int schemeEnd = path.IndexOf("://", StringComparison.Ordinal);
        if (schemeEnd < 0) return (_client, Key(path));
        if (path.StartsWith(_rootUrl + "/", StringComparison.Ordinal))
            return (_client, Key(path[(_rootUrl.Length + 1)..]));

        string scheme = path[..schemeEnd].ToLowerInvariant();
        if (!_schemes.Contains(scheme))
            throw new NotSupportedException($"The file system of '{_rootUrl}' cannot read '{path}'.");
        string rest = path[(schemeEnd + 3)..];
        int slash = rest.IndexOf('/');
        string bucket = slash < 0 ? rest : rest[..slash];
        string key = slash < 0 ? "" : rest[(slash + 1)..];
        if (bucket == _bucket) return (_client, key);
        lock (_others)
        {
            if (_others.TryGetValue(bucket, out ObjectStoreClient? known)) return (known, key);
        }
        // Opened outside the lock: opening may ask the store where the bucket is (an S3 region lookup), which holds up
        // no other bucket's reads. Two first reads of one bucket may both open it: the first kept is used.
        ObjectStoreClient opened = _openBucket(bucket);
        lock (_others)
        {
            if (!_others.TryGetValue(bucket, out ObjectStoreClient? other)) _others[bucket] = other = opened;
            return (other, key);
        }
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

        return Sorted(names.Values);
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

    private static List<FileEntry> Sorted(IEnumerable<FileEntry> entries)
    {
        var list = entries.ToList();
        list.Sort(static (a, b) => string.CompareOrdinal(a.Path, b.Path));
        return list;
    }

    /// <inheritdoc/>
    public ValueTask<bool> TryReadAllAsync(string path, IBufferWriter<byte> into, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(into);
        var (client, key) = Resolve(path);
        return client.GetAsync(key, into, async, cancellationToken);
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
        var (client, key) = Resolve(path);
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
        var (client, key) = Resolve(path);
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
