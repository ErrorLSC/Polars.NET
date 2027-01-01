using System.Buffers;
using System.Net;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Kaminari.Seseragi.Lakehouse.Storage;

/// <summary>An object as a store reports it.</summary>
/// <param name="Key">The full key inside the bucket or container.</param>
/// <param name="Size">The size in bytes.</param>
/// <param name="LastModified">The modification time.</param>
internal readonly record struct ObjectInfo(string Key, long Size, DateTimeOffset LastModified);

/// <summary>A ranged read: the bytes copied, and what the answer told of the object (its size, its version).</summary>
internal readonly record struct RangeRead(int Count, long? Size, string? Version);

/// <summary>
/// The requests a file system needs from one bucket (or container) of an object store. Keys are plain text, never
/// percent-encoded; a client encodes them for its protocol. Every request has one implementation for both modes: with
/// <c>async: false</c> it is sent and read on the calling thread and the task is complete when the call returns.
/// </summary>
internal abstract class ObjectStoreClient
{
    /// <summary>The start of an answer's body as text (its first line, 300 bytes at most), for messages; null when empty.</summary>
    internal static string? BodyText(ReadOnlySpan<byte> body)
    {
        int line = body.IndexOfAny((byte)'\r', (byte)'\n');
        ReadOnlySpan<byte> first = body[..(line < 0 ? body.Length : line)];
        first = first[..Kaminari.Sazanami.Text.Utf8Text.CharacterEnd(first, 300)];
        string text = System.Text.Encoding.UTF8.GetString(first).Trim();
        return text.Length == 0 ? null : text;
    }

    /// <summary>The error of a refused request: the store, its status and what it said, <paramref name="what"/> was asked.</summary>
    protected abstract StorageException Failure(HttpAnswer response, string what);

    /// <summary>
    /// Whether the object (or upload) asked for is there: false for 404; any other answer that is no success is the
    /// <see cref="Failure"/> to do <paramref name="what"/>.
    /// </summary>
    protected bool Found(HttpAnswer response, string what)
    {
        if (response.Status == HttpStatusCode.NotFound) return false;
        if (!response.IsSuccess) throw Failure(response, what);
        return true;
    }

    /// <summary>What <paramref name="read"/> reads of a store's answer; an answer not of the form it reads is a <see cref="StorageException"/> naming it.</summary>
    protected static T Parsed<T>(Func<T> read, string what)
    {
        try
        {
            return read();
        }
        catch (Exception e) when (e is Kaminari.Sazanami.Json.JsonSyntaxException or FormatException or OverflowException)
        {
            throw new StorageException($"The store's answer to {what} cannot be read: {e.Message}", inner: e);
        }
    }

    /// <summary>
    /// For an answer 401 or 403: a sentence naming what the credentials came from (<paramref name="origin"/>; empty:
    /// given as they are) and the settings that give them; else empty.
    /// </summary>
    protected static string CredentialHint(HttpStatusCode status, string origin, string settings) =>
        status is HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden
            ? $". The store refused the credentials ({(origin.Length == 0 ? "as given" : origin)}): check that they are valid and allowed this; "
              + $"they come from {settings}"
            : "";

    /// <summary>The object's size and time, or null when there is none.</summary>
    public abstract ValueTask<ObjectInfo?> HeadAsync(string key, bool async, CancellationToken cancellationToken);

    /// <summary>Appends the whole object to <paramref name="into"/>; false, nothing written, when there is none.</summary>
    public abstract ValueTask<bool> GetAsync(string key, IBufferWriter<byte> into, bool async, CancellationToken cancellationToken);

    /// <summary>
    /// Reads the bytes of the object from <paramref name="offset"/> into <paramref name="destination"/> (fewer when it
    /// ends first, none when it ends before the offset), requiring its version to be <paramref name="version"/> when
    /// given; null when there is no object. The answer tells the object's size and version when the store sends them.
    /// </summary>
    /// <exception cref="StorageException">The store failed; with status 412 when the object is not of that version.</exception>
    public abstract ValueTask<RangeRead?> ReadRangeAsync(string key, long offset, Memory<byte> destination, string? version, bool async,
        CancellationToken cancellationToken);

    /// <summary>A read of no bytes: whether the object exists (null when it does not).</summary>
    protected async ValueTask<RangeRead?> EmptyRangeAsync(string key, bool async, CancellationToken cancellationToken) =>
        await HeadAsync(key, async, cancellationToken).ConfigureAwait(false) is { } info ? new RangeRead(0, info.Size, null) : null;

    /// <summary>
    /// The last <paramref name="length"/> bytes of the object (all of it when shorter), its size and version (when the
    /// store tells it), or null when there is none. By default its properties, then a ranged read; stores with suffix
    /// ranges do it in one request.
    /// </summary>
    public virtual ValueTask<FileTail?> GetTailAsync(string key, int length, bool async, CancellationToken cancellationToken) =>
        PropertiesTailAsync(key, length, async, cancellationToken);

    /// <summary>The end of an object by its properties, then a ranged read.</summary>
    protected async ValueTask<FileTail?> PropertiesTailAsync(string key, int length, bool async, CancellationToken cancellationToken)
    {
        if (await HeadAsync(key, async, cancellationToken).ConfigureAwait(false) is not { } info) return null;
        return await RangeTailAsync(key, info.Size, length, null, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// The last <paramref name="length"/> bytes of an object of <paramref name="size"/> bytes by a ranged read (of
    /// <paramref name="version"/> when given), into native memory the tail owns; null when there is no object. A read
    /// that ends early fails (412: the object changed; a tail cut short would lie at the wrong offsets).
    /// </summary>
    protected async ValueTask<FileTail?> RangeTailAsync(string key, long size, int length, string? version, bool async,
        CancellationToken cancellationToken)
    {
        int count = (int)Math.Min(length, size);
        if (count == 0) return new FileTail(default, size, version);
        // Read into before it is looked at (all of it, or refused): taken as it is.
        var tail = new NativeByteBuffer(count, pooled: true);
        try
        {
            if (await ReadRangeAsync(key, size - count, tail.Memory[..count], version, async, cancellationToken).ConfigureAwait(false) is not { } read)
            {
                tail.Release();
                return null;
            }
            if (read.Count != count)
                throw new StorageException($"Failed to read the end of '{key}': the object changed while it was read.", HttpStatusCode.PreconditionFailed);
            return new FileTail(tail.Memory[..count], size, read.Version ?? version, owner: tail);
        }
        catch
        {
            tail.Release();
            throw;
        }
    }

    /// <summary>
    /// Whether the object a store refused to create is our own: after a retry it may be that of an earlier attempt,
    /// whose answer was lost. It is ours when it holds exactly <paramref name="content"/> (read into native memory).
    /// </summary>
    protected async ValueTask<bool> OursAfterRetryAsync(
        HttpAnswer refused, string key, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
    {
        if (!refused.Retried) return false;
        using var stored = new NativeBufferWriter(content.Length + 1);
        return await GetAsync(key, stored, async, cancellationToken).ConfigureAwait(false) && content.Span.SequenceEqual(stored.WrittenSpan);
    }

    /// <summary>
    /// The end of an object from the answer to a suffix range request (<c>bytes=-N</c>), which this disposes: null for
    /// 404, its properties and a ranged read when the answer does not give the size (an empty object's 416, a
    /// <c>Content-Range</c> the store writes in another form).
    /// </summary>
    protected async ValueTask<FileTail?> SuffixTailAsync(
        HttpAnswer answer, string? version, string key, int length, bool async, CancellationToken cancellationToken)
    {
        using (HttpAnswer response = answer)
        {
            if (response.Status == System.Net.HttpStatusCode.NotFound) return null;
            if (response.Status != System.Net.HttpStatusCode.RequestedRangeNotSatisfiable)
            {
                if (!response.IsSuccess) throw Failure(response, $"read the end of '{key}'");
                // Read raw: stores write an empty object's range in forms the header parser refuses ("bytes 0--1/0").
                string? contentRange = response.ContentHeaders.NonValidated.TryGetValues("Content-Range", out var values) ? values.ToString() : null;
                if (SuffixAnswer(response.Status, contentRange, response.Body.Length, length) is var (tail, size)) return Tail(response, tail, size, version);
            }
        }
        return await PropertiesTailAsync(key, length, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Where the tail lies in the body of an answer to a suffix range request (<c>bytes=-N</c>), of
    /// <paramref name="body"/> bytes, and the object's size: 206 with <c>Content-Range: bytes first-last/size</c> (the
    /// whole body, which must end the object), or 200 with the whole object (its last <paramref name="length"/> bytes);
    /// null when the answer is neither.
    /// </summary>
    internal static (Range Tail, long Size)? SuffixAnswer(System.Net.HttpStatusCode status, string? contentRange, int body, int length)
    {
        if (status == System.Net.HttpStatusCode.OK) return (body <= length ? Range.All : (body - length).., body);
        if (status != System.Net.HttpStatusCode.PartialContent || contentRange is null) return null;
        int slash = contentRange.LastIndexOf('/');
        if (slash < 0 || !long.TryParse(contentRange.AsSpan(slash + 1), System.Globalization.NumberStyles.None,
                System.Globalization.CultureInfo.InvariantCulture, out long size) || size < body)
            return null;
        // An empty object's range is written in several forms ("bytes */0", "bytes 0--1/0"): its size says it all. Else
        // the body must be the object's end, as the range says: a tail placed at the wrong offsets would be read as such.
        if (body == 0) return size == 0 ? (Range.All, 0) : null;
        ReadOnlySpan<char> range = contentRange.AsSpan(0, slash);
        int space = range.LastIndexOf(' '), dash = range.IndexOf('-');
        return dash > space
               && long.TryParse(range[(space + 1)..dash], System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out long first)
               && long.TryParse(range[(dash + 1)..], System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out long last)
               && last == size - 1 && last - first + 1 == body
            ? (Range.All, size)
            : null;
    }

    /// <summary>
    /// The tail in an answer's body: the body itself, taken from the answer (no copy), when the tail is all of it; else
    /// (the whole object sent) a copy of the tail, the body left to the answer.
    /// </summary>
    private static FileTail Tail(HttpAnswer response, Range tail, long size, string? version)
    {
        var (start, count) = tail.GetOffsetAndLength(response.Body.Length);
        if (count == 0) return new FileTail(default, size, version);
        if (start == 0 && count == response.Body.Length)
        {
            NativeBufferWriter body = response.TakeBody()!;
            return new FileTail(body.WrittenMemory, size, version, owner: body);
        }
        // Every byte is copied into before it is read: taken as it is.
        var copy = new NativeByteBuffer(count, pooled: true);
        response.Body.Slice(start, count).CopyTo(copy.Span);
        return new FileTail(copy.Memory[..count], size, version, owner: copy);
    }

    /// <summary>
    /// Reads the answer to a ranged read of <paramref name="key"/> into <paramref name="destination"/>: 206 (its bytes), 200 (the whole object sent: the range
    /// cut from it), 416 (the object ends before the offset: none); null for 404; else <see cref="Failure"/>.
    /// An answer of another version (<paramref name="version"/>) than <paramref name="required"/> fails with 412 too:
    /// a store (or an emulator) that does not check the condition is checked here.
    /// </summary>
    protected async ValueTask<RangeRead?> ReadRangeAnswer(HttpResponseMessage response, string key, long offset, Memory<byte> destination,
        string? version, string? required, bool async, CancellationToken ct)
    {
        if (required is not null && version is not null && version != required && response.IsSuccessStatusCode)
            throw new StorageException($"Failed to read: the object is at version {version}, not {required}.", System.Net.HttpStatusCode.PreconditionFailed);
        switch (response.StatusCode)
        {
            case System.Net.HttpStatusCode.NotFound:
                return null;
            case System.Net.HttpStatusCode.RequestedRangeNotSatisfiable:
                return new RangeRead(0, response.Content.Headers.ContentRange?.Length, version);
            case System.Net.HttpStatusCode.PartialContent:
            {
                int count = (int)Math.Min(destination.Length, response.Content.Headers.ContentLength ?? destination.Length);
                Stream body = async ? await response.Content.ReadAsStreamAsync(ct).ConfigureAwait(false) : response.Content.ReadAsStream(ct);
                await using (body.ConfigureAwait(false))
                {
                    count = async
                        ? await body.ReadAtLeastAsync(destination[..count], count, throwOnEndOfStream: true, ct).ConfigureAwait(false)
                        : body.ReadAtLeast(destination.Span[..count], count, throwOnEndOfStream: true);
                }
                return new RangeRead(count, response.Content.Headers.ContentRange?.Length, version);
            }
            case System.Net.HttpStatusCode.OK:
            {
                // The store ignored the range and sends everything: skip to the offset.
                Stream body = async ? await response.Content.ReadAsStreamAsync(ct).ConfigureAwait(false) : response.Content.ReadAsStream(ct);
                await using (body.ConfigureAwait(false))
                {
                    using var scratch = new NativeBufferWriter((int)Math.Min(offset, 81920) + 1);
                    Memory<byte> skip = scratch.GetMemory((int)Math.Min(offset, 81920) + 1);
                    for (long left = offset; left > 0;)
                    {
                        Memory<byte> piece = skip[..(int)Math.Min(left, skip.Length)];
                        int n = async ? await body.ReadAsync(piece, ct).ConfigureAwait(false) : body.Read(piece.Span);
                        if (n == 0) return new RangeRead(0, response.Content.Headers.ContentLength, version);
                        left -= n;
                    }
                    int count = async
                        ? await body.ReadAtLeastAsync(destination, destination.Length, throwOnEndOfStream: false, ct).ConfigureAwait(false)
                        : body.ReadAtLeast(destination.Span, destination.Length, throwOnEndOfStream: false);
                    return new RangeRead(count, response.Content.Headers.ContentLength, version);
                }
            }
            default:
            {
                using HttpAnswer answer = await HttpSender.BufferAsync(response, retried: false, async, ct).ConfigureAwait(false);
                throw Failure(answer, $"read '{key}'");
            }
        }
    }

    /// <summary>Creates the object only when none exists, atomically; false when one exists.</summary>
    public abstract ValueTask<bool> PutIfAbsentAsync(string key, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken);

    /// <summary>Writes the object, replacing any existing one.</summary>
    public abstract ValueTask PutAsync(string key, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken);

    /// <summary>
    /// Starts writing an object in parts (see <see cref="ObjectUpload"/>); with <paramref name="create"/>, completing
    /// it only creates the object when none exists.
    /// </summary>
    /// <exception cref="StorageException">The store refused to start the upload.</exception>
    public abstract ValueTask<ObjectUpload> StartUploadAsync(string key, bool create, bool async, CancellationToken cancellationToken);

    /// <summary>
    /// Deletes the object; false when there was none. An object missing once the request was sent again counts as
    /// deleted: the first attempt may have deleted it, its answer lost.
    /// </summary>
    public abstract ValueTask<bool> DeleteAsync(string key, bool async, CancellationToken cancellationToken);

    /// <summary>
    /// One page of a listing (see <see cref="ListAsync"/>), from <paramref name="token"/> (null: the first page): its
    /// objects and the token of the next page (null after the last).
    /// </summary>
    protected abstract ValueTask<(List<ObjectInfo> Objects, string? Next)> ListPageAsync(
        string prefix, bool delimited, string? startFrom, string? token, bool async, CancellationToken cancellationToken);

    /// <summary>
    /// Objects whose key starts with <paramref name="prefix"/>, in the store's order. <paramref name="delimited"/>
    /// keeps only those without a further <c>/</c> after the prefix; <paramref name="startFrom"/> (a key under the
    /// prefix) keeps only that key and those after it (a store that ignores it lists those before it too: they are
    /// dropped here).
    /// </summary>
    public virtual async ValueTask<List<ObjectInfo>> ListAsync(string prefix, bool delimited, string? startFrom, bool async, CancellationToken cancellationToken)
    {
        List<ObjectInfo> all = [];
        string? token = null;
        do
        {
            (List<ObjectInfo> objects, token) = await ListPageAsync(prefix, delimited, startFrom, token, async, cancellationToken).ConfigureAwait(false);
            // Pages come in key order: only a page that starts before the key holds keys to drop.
            if (startFrom is not null && objects.Count > 0 && string.CompareOrdinal(objects[0].Key, startFrom) < 0)
                objects.RemoveAll(info => string.CompareOrdinal(info.Key, startFrom) < 0);
            all.AddRange(objects);
        }
        while (token is not null);
        return all;
    }

    // Blocking forms, for callers that are synchronous throughout.

    /// <inheritdoc cref="HeadAsync"/>
    public ObjectInfo? Head(string key) => DualMode.Sync(HeadAsync(key, async: false, default));

    /// <inheritdoc cref="GetAsync"/>
    public bool Get(string key, IBufferWriter<byte> into) => DualMode.Sync(GetAsync(key, into, async: false, default));

    /// <inheritdoc cref="PutIfAbsentAsync"/>
    public bool PutIfAbsent(string key, ReadOnlyMemory<byte> content) => DualMode.Sync(PutIfAbsentAsync(key, content, async: false, default));

    /// <inheritdoc cref="PutAsync"/>
    public void Put(string key, ReadOnlyMemory<byte> content) => DualMode.Sync(PutAsync(key, content, async: false, default));

    /// <inheritdoc cref="DeleteAsync"/>
    public bool Delete(string key) => DualMode.Sync(DeleteAsync(key, async: false, default));

    /// <inheritdoc cref="ListAsync"/>
    public List<ObjectInfo> List(string prefix, bool delimited, string? startFrom) =>
        DualMode.Sync(ListAsync(prefix, delimited, startFrom, async: false, default));
}
