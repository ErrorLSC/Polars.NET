using System.Buffers;
using System.Globalization;
using System.Text;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Storage;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.Native;
using Kaminari.Seseragi.Files.IO;

namespace Polars.NET.Core.Storage;

/// <summary>The cloud settings a scan and a file system share.</summary>
/// <param name="Provider">The cloud provider, or None for a local path.</param>
/// <param name="Retries">How often a failed request is retried.</param>
/// <param name="RetryTimeoutMs">The time limit of one request with its retries.</param>
/// <param name="RetryInitBackoffMs">The first wait between retries.</param>
/// <param name="RetryMaxBackoffMs">The longest wait between retries.</param>
/// <param name="CacheTtl">How long cached files are kept.</param>
/// <param name="Keys">Configuration keys, such as credentials.</param>
/// <param name="Values">The values of <paramref name="Keys"/>.</param>
public sealed record CloudArgs(
    PlCloudProvider Provider = PlCloudProvider.None,
    nuint Retries = 2,
    ulong RetryTimeoutMs = 10_000,
    ulong RetryInitBackoffMs = 100,
    ulong RetryMaxBackoffMs = 15_000,
    ulong CacheTtl = 0,
    string[]? Keys = null,
    string[]? Values = null)
{
    /// <summary>No cloud: a local path.</summary>
    public static CloudArgs Local { get; } = new();

    /// <summary>
    /// Settings for a location given only configuration keys: the provider follows from the URL's scheme (s3, az /
    /// abfs, gs, http, hf); a local path gets none.
    /// </summary>
    public static CloudArgs ForLocation(string location, string[]? keys, string[]? values) =>
        new CloudArgs(Keys: keys, Values: values).WithProviderFrom(location);

    /// <summary>The configuration keys with their values.</summary>
    internal Dictionary<string, string> Options()
    {
        var options = new Dictionary<string, string>(StringComparer.Ordinal);
        if (Keys is { } keys && Values is { } values)
            for (int i = 0; i < Math.Min(keys.Length, values.Length); i++) options[keys[i]] = values[i];
        return options;
    }

    /// <summary>
    /// These settings with a catalog's over them: a key takes the place of one of exactly the same spelling.
    /// </summary>
    /// <param name="options">What the catalog sends: settings, and the credentials it vends.</param>
    /// <param name="renewable">The source that renews the credentials (<see cref="HostCredentials"/>); null for those that do not expire.</param>
    internal CloudArgs Under(IEnumerable<KeyValuePair<string, string>> options, ulong? renewable)
    {
        Dictionary<string, string> merged = Options();
        foreach (var (key, value) in options) merged[key] = value;
        if (renewable is ulong source) merged[HostCredentials.Key] = source.ToString(CultureInfo.InvariantCulture);
        return this with { Keys = [.. merged.Keys], Values = [.. merged.Values] };
    }

    /// <summary>These settings, with the provider taken from the location's URL scheme when none is set.</summary>
    /// <exception cref="PolarsException">The location's scheme is one the engine's object store does not read (<c>gcs://</c>).</exception>
    public CloudArgs WithProviderFrom(string location)
    {
        ArgumentNullException.ThrowIfNull(location);
        if (CloudSchemes.MisspelledScheme(location) is { } why) throw new PolarsException(why + ".");
        if (Provider != PlCloudProvider.None) return this;
        PlCloudProvider provider = CloudSchemes.KindOf(location) switch
        {
            CloudKind.S3 => PlCloudProvider.Aws,
            CloudKind.Azure => PlCloudProvider.Azure,
            CloudKind.Gcs => PlCloudProvider.Gcp,
            CloudKind.Http => PlCloudProvider.Http,
            CloudKind.HuggingFace => PlCloudProvider.HuggingFace,
            _ => PlCloudProvider.None,
        };
        return this with { Provider = provider };
    }
}

/// <summary>Which object store implementation serves the Delta kernel's file access.</summary>
public enum ObjectStoreBackend
{
    /// <summary>The managed clients where they serve the location and settings, else the native store.</summary>
    Auto,

    /// <summary>The managed clients only; a location they cannot serve is an error (the reason is in the message).</summary>
    Managed,

    /// <summary>The native store only.</summary>
    Native,
}

/// <summary>
/// A table on an object store (or a local path). S3, Azure and GCS locations are served by the managed clients
/// (<see cref="CloudStorage"/>) when they implement the given settings; anything else goes through the native store
/// the engine itself uses, with the same credentials and retry settings. The native store has blocking calls only:
/// through it, asynchronous calls complete on the calling thread too.
/// </summary>
public sealed class ObjectStoreFileSystem : IWritableFileSystem, ITailReadable, IDisposable
{
    /// <summary>The environment variable choosing the backend: <c>auto</c> (default), <c>managed</c> or <c>native</c>.</summary>
    public const string BackendVariable = "POLARS_NET_OBJECT_STORE";

    private readonly CloudFileSystem? _managed;
    private readonly StorageHandle? _handle;
    private readonly string _root;
    private readonly CloudArgs _cloud;
    // Native stores opened for absolute URIs outside the table, by the directory of the file.
    private readonly Dictionary<string, ObjectStoreFileSystem> _outside = new(StringComparer.Ordinal);
    private readonly object _outsideLock = new();

    /// <summary>The backend <see cref="BackendVariable"/> selects.</summary>
    public static ObjectStoreBackend ConfiguredBackend =>
        Environment.GetEnvironmentVariable(BackendVariable)?.Trim().ToLowerInvariant() switch
        {
            "managed" => ObjectStoreBackend.Managed,
            "native" => ObjectStoreBackend.Native,
            _ => ObjectStoreBackend.Auto,
        };

    /// <summary>Opens the store behind a table location (blocking: see <see cref="OpenAsync(string, CloudArgs?, ObjectStoreBackend?, CancellationToken)"/>).</summary>
    /// <param name="tableUrl">The table location: a cloud URL or a local path.</param>
    /// <param name="cloud">Cloud settings; null for none.</param>
    /// <param name="backend">The implementation to use; null for <see cref="ConfiguredBackend"/>.</param>
    /// <exception cref="PolarsException">The location's scheme is one the engine's object store does not read (<c>gcs://</c>).</exception>
    public ObjectStoreFileSystem(string tableUrl, CloudArgs? cloud = null, ObjectStoreBackend? backend = null)
        : this(DualMode.Sync(OpenPartsAsync(tableUrl, cloud, backend, async: false, default)))
    {
    }

    private ObjectStoreFileSystem(Parts parts)
    {
        (_root, _cloud, _managed, _handle) = parts;
    }

    /// <summary>
    /// Opens the store behind a table location without blocking: an S3 bucket named without a region or an endpoint has
    /// its region asked for asynchronously. The native store opens on the calling thread (it has blocking calls only).
    /// </summary>
    /// <inheritdoc cref="ObjectStoreFileSystem(string, CloudArgs?, ObjectStoreBackend?)"/>
    public static ValueTask<ObjectStoreFileSystem> OpenAsync(string tableUrl, CloudArgs? cloud = null, ObjectStoreBackend? backend = null,
        CancellationToken cancellationToken = default) =>
        OpenCoreAsync(tableUrl, cloud, backend, async: true, cancellationToken);

    /// <summary>Opens the store behind a table location, asynchronously or (false) on the calling thread.</summary>
    internal static async ValueTask<ObjectStoreFileSystem> OpenCoreAsync(string tableUrl, CloudArgs? cloud, ObjectStoreBackend? backend, bool async,
        CancellationToken cancellationToken) =>
        new(await OpenPartsAsync(tableUrl, cloud, backend, async, cancellationToken).ConfigureAwait(false));

    private readonly record struct Parts(string Root, CloudArgs Cloud, CloudFileSystem? Managed, StorageHandle? Handle);

    private static async ValueTask<Parts> OpenPartsAsync(string tableUrl, CloudArgs? cloud, ObjectStoreBackend? backend, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(tableUrl);
        if (CloudSchemes.MisspelledScheme(tableUrl) is { } why) throw new PolarsException(why + ".");
        cloud ??= CloudArgs.Local;
        string root = tableUrl.TrimEnd('/');
        backend ??= ConfiguredBackend;

        if (backend != ObjectStoreBackend.Native)
        {
            Dictionary<string, string> options = cloud.Options();
            RenewableCredentials? renewable = HostCredentials.Find(options);
            options.Remove(HostCredentials.Key);
            var (managed, reason) = await CloudStorage.TryOpenAsync(root, options, Retry(cloud), renewable, async, cancellationToken).ConfigureAwait(false);
            if (managed is not null) return new Parts(root, cloud, managed, null);
            if (backend == ObjectStoreBackend.Managed)
                throw new NotSupportedException($"The managed object store cannot open '{root}': {reason}.");
        }

        StorageHandle handle = ErrorHelper.Check(NativeBindings.pl_storage_open(
            tableUrl,
            cloud.Provider,
            cloud.Retries,
            cloud.RetryTimeoutMs,
            cloud.RetryInitBackoffMs,
            cloud.RetryMaxBackoffMs,
            cloud.CacheTtl,
            cloud.Keys,
            cloud.Values,
            (nuint)(cloud.Keys?.Length ?? 0)));
        return new Parts(root, cloud, null, handle);

        static RetrySettings Retry(CloudArgs cloud) => new(
            (int)Math.Min(cloud.Retries, int.MaxValue),
            TimeSpan.FromMilliseconds(cloud.RetryTimeoutMs),
            TimeSpan.FromMilliseconds(cloud.RetryInitBackoffMs),
            TimeSpan.FromMilliseconds(cloud.RetryMaxBackoffMs));
    }

    /// <summary>The implementation serving this location: <c>managed</c> or <c>native</c>.</summary>
    public string Implementation => _managed is null ? "native" : "managed";

    /// <inheritdoc/>
    public ValueTask<IReadOnlyList<FileEntry>> ListAsync(string directory, string? startFrom, bool async, CancellationToken cancellationToken)
    {
        if (_managed is not null) return _managed.ListAsync(directory, startFrom, async, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        NativeBindings.pl_storage_list(_handle!, Under(directory), startFrom, out FfiBuffer raw);
        using NativeBuffer bytes = NativeBuffer.Take(raw);
        ErrorHelper.CheckVoid();
        return ValueTask.FromResult<IReadOnlyList<FileEntry>>(Parse(bytes.GetSpan(), directory));
    }

    /// <summary>Entries from the native listing text: <c>path TAB size TAB milliseconds</c> per line, paths relative to <paramref name="directory"/>.</summary>
    private static List<FileEntry> Parse(ReadOnlySpan<byte> bytes, string directory)
    {
        string prefix = directory.Length == 0 ? "" : directory.TrimEnd('/') + "/";
        List<FileEntry> entries = [];
        while (!bytes.IsEmpty)
        {
            int end = bytes.IndexOf((byte)'\n');
            ReadOnlySpan<byte> line = end < 0 ? bytes : bytes[..end];
            bytes = end < 0 ? [] : bytes[(end + 1)..];
            if (line.IsEmpty) continue;
            int tab = line.IndexOf((byte)'\t'), second = tab + 1 + line[(tab + 1)..].IndexOf((byte)'\t');
            entries.Add(new FileEntry(
                prefix + Encoding.UTF8.GetString(line[..tab]),
                long.Parse(line[(tab + 1)..second], CultureInfo.InvariantCulture),
                DateTimeOffset.FromUnixTimeMilliseconds(long.Parse(line[(second + 1)..], CultureInfo.InvariantCulture))));
        }
        entries.Sort(static (a, b) => string.CompareOrdinal(a.Path, b.Path));
        // Listing from an offset fetches the file named exactly the offset on its own; Azure's offset listing
        // (startFrom) already includes it, so it would be reported twice.
        int kept = 0;
        for (int i = 0; i < entries.Count; i++)
            if (kept == 0 || entries[i].Path != entries[kept - 1].Path) entries[kept++] = entries[i];
        entries.RemoveRange(kept, entries.Count - kept);
        return entries;
    }

    /// <inheritdoc/>
    public ValueTask<IReadOnlyList<FileEntry>> ListAllAsync(string directory, bool async, CancellationToken cancellationToken)
    {
        if (_managed is not null) return _managed.ListAllAsync(directory, async, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        NativeBindings.pl_storage_list_all(_handle!, Under(directory), out FfiBuffer raw);
        using NativeBuffer bytes = NativeBuffer.Take(raw);
        ErrorHelper.CheckVoid();
        return ValueTask.FromResult<IReadOnlyList<FileEntry>>(Parse(bytes.GetSpan(), directory));
    }

    /// <inheritdoc/>
    public ValueTask<bool> TryReadAllAsync(string path, IBufferWriter<byte> into, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(into);
        if (_managed is not null) return _managed.TryReadAllAsync(path, into, async, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        return ValueTask.FromResult(Read(path, 0, -1, static (bytes, writer) =>
        {
            writer.Write(bytes);
            return bytes.Length;
        }, into) >= 0);
    }

    /// <inheritdoc/>
    public bool CanReadTails => true;

    /// <inheritdoc/>
    public ValueTask<FileTail?> ReadTailAsync(string path, int length, bool async, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        if (_managed is not null) return _managed.ReadTailAsync(path, length, async, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        if (Outside(ref path) is { } store) return store.ReadTailAsync(path, length, async, cancellationToken);
        NativeBindings.pl_storage_read_tail(_handle!, path, (ulong)length, out FfiBuffer raw, out ulong size, out bool found);
        // The native buffer is the tail's (no copy); freed here when there is no tail to give it to.
        NativeBuffer bytes = NativeBuffer.Take(raw);
        try
        {
            ErrorHelper.CheckVoid();
        }
        catch
        {
            ((IDisposable)bytes).Dispose();
            throw;
        }
        if (found) return ValueTask.FromResult<FileTail?>(new FileTail(bytes.Memory, (long)size, owner: bytes));
        ((IDisposable)bytes).Dispose();
        return ValueTask.FromResult<FileTail?>(null);
    }

    /// <summary>
    /// For an absolute path outside the table (a URL; a <c>file:</c> URI as a <c>file://</c> URL), the store opened at
    /// the file's directory (with the same settings) and the file's name; inside the table, null with the path made
    /// relative. Paths are plain text, never decoded (<see cref="StorageLocations"/>). Safe from several threads
    /// (footers are read in parallel).
    /// </summary>
    private ObjectStoreFileSystem? Outside(ref string path)
    {
        if (StorageLocations.IsFileUri(path))
        {
            string local = StorageLocations.LocalPathOf(path);
            path = "file://" + (local.StartsWith('/') ? local : "/" + local);
        }
        if (!StorageLocations.IsUrl(path)) return null;
        if (path.StartsWith(_root + "/", StringComparison.Ordinal))
        {
            path = path[(_root.Length + 1)..];
            return null;
        }
        int slash = path.LastIndexOf('/');
        string directory = path[..slash];
        path = path[(slash + 1)..];
        lock (_outsideLock)
        {
            if (!_outside.TryGetValue(directory, out ObjectStoreFileSystem? store))
                _outside[directory] = store = new ObjectStoreFileSystem(directory, _cloud, ObjectStoreBackend.Native);
            return store;
        }
    }

    /// <summary>A path relative to the root, as the native store lists, writes and deletes by.</summary>
    /// <exception cref="ArgumentException">The path is absolute: a file outside the root is read by its URL, nothing more.</exception>
    private string Under(string path) => StorageLocations.IsUrl(path) || StorageLocations.IsFileUri(path)
        ? throw new ArgumentException($"The store of '{_root}' reads a file by its URL, but lists, writes and deletes files by their paths under it: "
                                      + $"'{path}' is not one.", nameof(path))
        : path;

    /// <inheritdoc/>
    /// <remarks>The native store tells no versions (<paramref name="version"/> is not checked there).</remarks>
    public ValueTask<FileRead?> ReadRangeAsync(string path, long offset, Memory<byte> destination, string? version, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        if (_managed is not null) return _managed.ReadRangeAsync(path, offset, destination, version, async, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        int read;
        if (destination.IsEmpty)
        {
            // Whether the file exists: one byte read, none reported.
            Span<byte> one = stackalloc byte[1];
            read = NativeRange(path, offset, one) < 0 ? -1 : 0;
        }
        else
        {
            read = NativeRange(path, offset, destination.Span);
        }
        return ValueTask.FromResult(read >= 0 ? new FileRead(read, null) : (FileRead?)null);
    }

    private unsafe int NativeRange(string path, long offset, Span<byte> destination)
    {
        fixed (byte* into = destination)
        {
            // The span cannot cross into the callback: its fixed address and length can.
            var target = (Pointer: (nint)into, Length: destination.Length);
            return Read(path, (ulong)offset, destination.Length, static (bytes, t) =>
            {
                int count = Math.Min(bytes.Length, t.Length);
                bytes[..count].CopyTo(new Span<byte>((void*)t.Pointer, t.Length));
                return count;
            }, target);
        }
    }

    /// <summary>
    /// Reads through the engine's store: its native buffer handed to <paramref name="take"/> (which copies what it
    /// needs), then freed. Returns what <paramref name="take"/> returns, or -1 when the file does not exist.
    /// </summary>
    private int Read<TState>(string path, ulong offset, long length, ReadOnlySpanFunc<byte, TState, int> take, TState state)
    {
        // An absolute URI: inside the table it is read as a relative path; elsewhere through its own store.
        if (Outside(ref path) is { } store) return store.Read(path, offset, length, take, state);

        NativeBindings.pl_storage_read(_handle!, path, offset, length, out FfiBuffer raw, out bool found);
        using NativeBuffer bytes = NativeBuffer.Take(raw);
        ErrorHelper.CheckVoid();
        return found ? take(bytes.GetSpan(), state) : -1;
    }

    private delegate TResult ReadOnlySpanFunc<T, in TState, out TResult>(ReadOnlySpan<T> span, TState state);

    /// <inheritdoc/>
    /// <remarks>Only local storage reached by a <c>file://</c> URL has directories.</remarks>
    public void CreateDirectory(string directory)
    {
        if (_root.StartsWith("file://", StringComparison.OrdinalIgnoreCase))
            Directory.CreateDirectory(Path.Combine(StorageLocations.LocalPathOf(_root), directory));
    }

    /// <inheritdoc/>
    public ValueTask<bool> TryCreateAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
    {
        if (_managed is not null) return _managed.TryCreateAsync(path, content, async, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        return ValueTask.FromResult(Put(path, content, createOnly: true));
    }

    /// <inheritdoc/>
    public ValueTask OverwriteAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
    {
        if (_managed is not null) return _managed.OverwriteAsync(path, content, async, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        Put(path, content, createOnly: false);
        return ValueTask.CompletedTask;
    }

    /// <inheritdoc/>
    /// <remarks>The managed store writes in parts; the native one holds the bytes and writes them at commit.</remarks>
    public FileWriteStream OpenWrite(string path, bool createOnly) =>
        _managed is not null ? _managed.OpenWrite(path, createOnly) : IWritableFileSystem.Buffered(this, path, createOnly);

    /// <inheritdoc/>
    public ValueTask<bool> DeleteAsync(string path, bool async, CancellationToken cancellationToken)
    {
        if (_managed is not null) return _managed.DeleteAsync(path, async, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        NativeBindings.pl_storage_delete(_handle!, Under(path), out bool deleted);
        ErrorHelper.CheckVoid();
        return ValueTask.FromResult(deleted);
    }

    private unsafe bool Put(string path, ReadOnlyMemory<byte> content, bool createOnly)
    {
        bool created;
        fixed (byte* data = content.Span)
        {
            NativeBindings.pl_storage_put(_handle!, Under(path), data, (nuint)content.Length, createOnly, out created);
        }
        ErrorHelper.CheckVoid();
        return created;
    }

    /// <summary>Closes the store.</summary>
    public void Dispose()
    {
        foreach (ObjectStoreFileSystem store in _outside.Values) store.Dispose();
        _outside.Clear();
        _handle?.Dispose();
    }
}
