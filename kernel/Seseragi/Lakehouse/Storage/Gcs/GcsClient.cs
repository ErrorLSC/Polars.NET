using Kaminari.Seseragi.Lakehouse.Engine;
using System.Buffers;
using System.Globalization;
using System.Net;
using System.Text.Json;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Storage.Http;

namespace Kaminari.Seseragi.Lakehouse.Storage.Gcs;

/// <summary>
/// One Google Cloud Storage bucket through the JSON API (the XML API's host serves it too, so a base URL means the
/// same for both), authorized with OAuth bearer tokens.
/// </summary>
internal sealed class GcsClient : ObjectStoreClient
{
    private static readonly byte[][] ErrorField = JsonFields.Names("error");
    private static readonly byte[][] ErrorFields = JsonFields.Names("message", "errors");
    private static readonly byte[][] ReasonField = JsonFields.Names("reason");
    private static readonly byte[][] PageFields = JsonFields.Names("items", "nextPageToken");
    private static readonly byte[][] ObjectFields = JsonFields.Names("name", "size", "updated");
    private const int ObjectFieldCount = 3;

    private static readonly UriCreationOptions Verbatim = new() { DangerousDisablePathAndQueryCanonicalization = true };

    private readonly string _baseUrl;
    private readonly string _bucket;
    private readonly CredentialSource<string>? _token;
    private readonly bool _unsignedReads;
    private readonly RetrySettings _retry;
    private readonly HttpOptions? _http;

    /// <param name="settings">The service and the credentials.</param>
    /// <param name="bucket">The bucket.</param>
    /// <param name="retry">Retry settings.</param>
    public GcsClient(GcsSettings settings, string bucket, RetrySettings retry)
    {
        _baseUrl = settings.BaseUrl;
        _bucket = bucket;
        _token = settings.Token;
        _unsignedReads = settings.SkipSignature;
        _retry = retry;
        _http = settings.Http;
    }

    /// <summary>Objects per listing page; small values let tests cross page boundaries.</summary>
    internal int PageSize { get; set; } = 1000;

    private static string Encode(string value) => PercentEncoding.Encode(value, encodeSlash: true);

    /// <summary>The JSON API path of an object: its whole name is one path segment, slashes included.</summary>
    internal static string ObjectPath(string bucket, string key) => $"/storage/v1/b/{Encode(bucket)}/o/{Encode(key)}";

    /// <summary>The token a request goes with (fetched once per request, outside the retried part); none for unsigned reads.</summary>
    private async ValueTask<string?> TokenAsync(HttpMethod method, bool async, CancellationToken cancellationToken)
    {
        bool read = method == HttpMethod.Get || method == HttpMethod.Head;
        return _token is not null && !(read && _unsignedReads) ? await _token.GetAsync(async, cancellationToken).ConfigureAwait(false) : null;
    }

    /// <summary>Sends a request to <paramref name="url"/> and reads its whole answer.</summary>
    private async ValueTask<StoreResponse> SendToAsync(
        HttpMethod method, string url, Dictionary<string, string>? headers, ReadOnlyMemory<byte>? body, bool async, CancellationToken cancellationToken)
    {
        string? token = await TokenAsync(method, async, cancellationToken).ConfigureAwait(false);
        return await HttpTransport.SendAsync(RequestTo(method, url, headers, body, token), _retry, alsoRetry: null, metadata: false, _http,
            async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Sends a request to the JSON API (<paramref name="pathAndQuery"/> below the base URL) and reads its whole answer.</summary>
    private ValueTask<StoreResponse> SendAsync(
        HttpMethod method, string pathAndQuery, Dictionary<string, string>? headers, ReadOnlyMemory<byte>? body, bool async, CancellationToken cancellationToken) =>
        SendToAsync(method, _baseUrl + pathAndQuery, headers, body, async, cancellationToken);

    /// <summary>Sends a read and hands its answer (body not read) to <paramref name="read"/>.</summary>
    private async ValueTask<T> SendAsync<T>(string pathAndQuery, Dictionary<string, string>? headers,
        Func<HttpResponseMessage, bool, CancellationToken, ValueTask<T>> read, bool async, CancellationToken cancellationToken)
    {
        string? token = await TokenAsync(HttpMethod.Get, async, cancellationToken).ConfigureAwait(false);
        return await HttpTransport.SendAsync(Request(HttpMethod.Get, pathAndQuery, headers, null, token), (response, _, a, ct) => read(response, a, ct),
            _retry, alsoRetry: null, _http, async, cancellationToken).ConfigureAwait(false);
    }

    private Func<HttpRequestMessage> Request(HttpMethod method, string pathAndQuery, Dictionary<string, string>? headers, ReadOnlyMemory<byte>? body, string? token) =>
        RequestTo(method, _baseUrl + pathAndQuery, headers, body, token);

    /// <summary>
    /// Makes a request to <paramref name="url"/>. Headers of the content (<c>Content-*</c>) go with the body; a body is
    /// <c>application/octet-stream</c> unless the headers name another type (an empty one: none).
    /// </summary>
    private static Func<HttpRequestMessage> RequestTo(HttpMethod method, string url, Dictionary<string, string>? headers, ReadOnlyMemory<byte>? body, string? token) =>
        () =>
        {
            var request = new HttpRequestMessage(method, new Uri(url, Verbatim));
            if (token is not null) request.Headers.TryAddWithoutValidation("Authorization", "Bearer " + token);
            if (body is { } bytes)
            {
                request.Content = new ReadOnlyMemoryContent(bytes);
                if (headers?.ContainsKey("Content-Type") != true)
                    request.Content.Headers.TryAddWithoutValidation("Content-Type", "application/octet-stream");
            }
            if (headers is not null)
            {
                foreach (var (name, value) in headers)
                {
                    if (!name.StartsWith("Content-", StringComparison.OrdinalIgnoreCase)) request.Headers.TryAddWithoutValidation(name, value);
                    else if (request.Content is not null && value.Length > 0) request.Content.Headers.TryAddWithoutValidation(name, value);
                }
            }
            return request;
        };

    /// <summary>An object's version: its generation (sent with its content).</summary>
    private static string? Generation(HttpResponseMessage response) =>
        response.Headers.TryGetValues("x-goog-generation", out var values) ? values.FirstOrDefault() : null;

    /// <summary>The settings that give GCS credentials, for messages.</summary>
    private const string CredentialSettings =
        "google_service_account (a key file), google_service_account_key, google_application_credentials, gcloud's user, or the machine's service account";

    /// <summary>What the requests' credentials come from, for messages.</summary>
    private string CredentialOrigin => _token is null ? "none: the requests go unsigned (skip_signature)" : _token.Origin;

    protected override StorageException Failure(StoreResponse response, string what)
    {
        string? reason = null, message = null;
        ReadOnlySpan<byte> body = response.Body;
        if (body.Length > 0)
        {
            // JSON from the JSON API: {"error": {"message": ..., "errors": [{"reason": ...}]}}; some answers (ranges) come as XML.
            try
            {
                JsonSlot root = JsonFields.Root(body);
                Span<JsonSlot> f = stackalloc JsonSlot[2];
                if (root.Type == JsonTokenType.StartObject)
                {
                    JsonFields.Collect(body, root, ErrorField, f[..1], "The error");
                    if (f[0] is { Type: JsonTokenType.StartObject } error)
                    {
                        JsonFields.Collect(body, error, ErrorFields, f, "The error");
                        message = StoreJson.Str(body, f[0]);
                        if (f[1].Type == JsonTokenType.StartArray && JsonFields.Items(body, f[1], "The errors") is [{ Type: JsonTokenType.StartObject } first, ..])
                        {
                            JsonFields.Collect(body, first, ReasonField, f[..1], "An error");
                            reason = StoreJson.Str(body, f[0]);
                        }
                    }
                }
            }
            catch (JsonSyntaxException)
            {
                // The XML API answers S3's error documents (neither: the status says enough).
                (reason, message) = StoreXml.Error(body);
            }
        }
        string detail = reason is null && message is null ? "" : $": {reason ?? "error"}" + (message is null ? "" : $" ({message})");
        return new StorageException($"Failed to {what} in gs://{_bucket}: HTTP {(int)response.Status}{detail}"
                                    + CredentialHint(response.Status, CredentialOrigin, CredentialSettings), response.Status, reason);
    }

    /// <inheritdoc/>
    public override async ValueTask<ObjectInfo?> HeadAsync(string key, bool async, CancellationToken cancellationToken)
    {
        using StoreResponse response = await SendAsync(HttpMethod.Get, ObjectPath(_bucket, key), null, null, async, cancellationToken).ConfigureAwait(false);
        if (response.Status == HttpStatusCode.NotFound) return null;
        if (!response.IsSuccess) throw Failure(response, $"read the properties of '{key}'");
        return Parsed(() => ReadObject(response.Body, JsonFields.Root(response.Body)), $"reading the properties of '{key}' in gs://{_bucket}");
    }

    /// <inheritdoc/>
    public override async ValueTask<bool> GetAsync(string key, IBufferWriter<byte> into, bool async, CancellationToken cancellationToken)
    {
        using StoreResponse response = await SendAsync(HttpMethod.Get, ObjectPath(_bucket, key) + "?alt=media", null, null, async, cancellationToken)
            .ConfigureAwait(false);
        if (response.Status == HttpStatusCode.NotFound) return false;
        if (!response.IsSuccess) throw Failure(response, $"read '{key}'");
        into.Write(response.Body);
        return true;
    }

    /// <inheritdoc/>
    public override ValueTask<RangeRead?> ReadRangeAsync(string key, long offset, Memory<byte> destination, string? version, bool async,
        CancellationToken cancellationToken)
    {
        if (destination.IsEmpty) return EmptyRangeAsync(key, async, cancellationToken);
        var range = new Dictionary<string, string> { ["Range"] = $"bytes={offset}-{offset + destination.Length - 1}" };
        string path = ObjectPath(_bucket, key) + "?alt=media" + (version is null ? "" : "&ifGenerationMatch=" + Encode(version));
        return SendAsync(path, range, (response, a, ct) =>
            ReadRangeAnswer(response, offset, destination, Generation(response) ?? version, version, r => Failure(r, $"read '{key}'"), a, ct),
            async, cancellationToken);
    }

    /// <inheritdoc/>
    public override async ValueTask<FileTail?> GetTailAsync(string key, int length, bool async, CancellationToken cancellationToken)
    {
        if (length == 0) return await PropertiesTailAsync(key, length, async, cancellationToken).ConfigureAwait(false);
        // A suffix range: the end of the object and, in Content-Range, its size, in one request.
        var range = new Dictionary<string, string> { ["Range"] = $"bytes=-{length}" };
        var (answer, generation) = await SendAsync(ObjectPath(_bucket, key) + "?alt=media", range,
            static async (r, a, ct) => (await HttpTransport.BufferAsync(r, retried: false, a, ct).ConfigureAwait(false), Generation(r)),
            async, cancellationToken).ConfigureAwait(false);
        return await SuffixTailAsync(answer, generation, key, length, async, cancellationToken).ConfigureAwait(false);
    }

    private string UploadPath(string key, bool ifAbsent)
    {
        var query = new List<KeyValuePair<string, string>> { new("uploadType", "media"), new("name", key) };
        if (ifAbsent) query.Add(new("ifGenerationMatch", "0"));
        return $"/upload/storage/v1/b/{Encode(_bucket)}/o?{PercentEncoding.Query(query)}";
    }

    /// <inheritdoc/>
    public override async ValueTask<bool> PutIfAbsentAsync(string key, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
    {
        using StoreResponse response = await SendAsync(HttpMethod.Post, UploadPath(key, ifAbsent: true), null, content, async, cancellationToken)
            .ConfigureAwait(false);
        if (response.IsSuccess) return true;
        if (response.Status == HttpStatusCode.PreconditionFailed)
        {
            // After a retry the object may be our own earlier attempt, whose answer was lost: it is ours when it
            // holds exactly what we wrote.
            return response.Retried && await HoldsAsync(key, content, async, cancellationToken).ConfigureAwait(false);
        }
        throw Failure(response, $"create '{key}'");
    }

    /// <inheritdoc/>
    public override async ValueTask PutAsync(string key, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
    {
        using StoreResponse response = await SendAsync(HttpMethod.Post, UploadPath(key, ifAbsent: false), null, content, async, cancellationToken)
            .ConfigureAwait(false);
        if (!response.IsSuccess) throw Failure(response, $"write '{key}'");
    }

    /// <summary>The XML API address of an object (its name a path below the bucket).</summary>
    private string XmlObjectUrl(string key) => $"{_baseUrl}/{Encode(_bucket)}/{PercentEncoding.Encode(key, encodeSlash: false)}";

    /// <inheritdoc/>
    /// <remarks>
    /// Replacing uploads use the XML API's multipart uploads (parts in parallel, as the object_store library does).
    /// Creating uploads use a resumable upload of the JSON API: multipart uploads take no preconditions (refused when
    /// they start, ignored when they complete), resumable ones check <c>ifGenerationMatch=0</c> when they finish.
    /// </remarks>
    public override async ValueTask<ObjectUpload> StartUploadAsync(string key, bool create, bool async, CancellationToken cancellationToken)
    {
        if (create)
        {
            List<KeyValuePair<string, string>> query = [new("uploadType", "resumable"), new("name", key), new("ifGenerationMatch", "0")];
            using StoreResponse started = await SendToAsync(HttpMethod.Post, $"{_baseUrl}/upload/storage/v1/b/{Encode(_bucket)}/o?{PercentEncoding.Query(query)}",
                new() { ["Content-Type"] = "", ["X-Upload-Content-Type"] = "application/octet-stream" }, ReadOnlyMemory<byte>.Empty,
                async, cancellationToken).ConfigureAwait(false);
            if (!started.IsSuccess) throw Failure(started, $"start an upload of '{key}'");
            string session = started.Header("Location")
                ?? throw new StorageException($"Failed to start an upload of '{key}': the answer names no upload session.", started.Status);
            return new GcsResumableUpload(this, key, session);
        }

        using StoreResponse response = await SendToAsync(HttpMethod.Post, XmlObjectUrl(key) + "?uploads", null, ReadOnlyMemory<byte>.Empty,
            async, cancellationToken).ConfigureAwait(false);
        if (!response.IsSuccess) throw Failure(response, $"start an upload of '{key}'");
        string uploadId = StoreXml.FirstText(response.Body, "UploadId")
            ?? throw new StorageException($"Failed to start an upload of '{key}': the answer names no upload.", response.Status);
        return new GcsMultipartUpload(this, key, uploadId);
    }

    /// <summary>A multipart upload of the XML API (S3's protocol): parts numbered from 1, completed by their ETags.</summary>
    private sealed class GcsMultipartUpload(GcsClient client, string key, string uploadId) : ObjectUpload(key, create: false)
    {
        private string Url(int? index = null) => client.XmlObjectUrl(Key) + (index is { } i
            ? $"?partNumber={(i + 1).ToString(CultureInfo.InvariantCulture)}&uploadId={Encode(uploadId)}"
            : $"?uploadId={Encode(uploadId)}");

        public override async ValueTask<UploadedPart> PutPartAsync(int index, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(index);
            using StoreResponse response = await client.SendToAsync(HttpMethod.Put, Url(index), null, content, async, cancellationToken).ConfigureAwait(false);
            if (!response.IsSuccess) throw client.Failure(response, $"upload part {index + 1} of '{Key}'");
            string etag = response.Header("ETag")
                ?? throw new StorageException($"Failed to upload part {index + 1} of '{Key}': the answer has no ETag.", response.Status);
            return new UploadedPart(index, etag);
        }

        public override async ValueTask<bool> CompleteAsync(IReadOnlyList<UploadedPart> parts, ReadOnlyMemory<byte> last, bool async,
            CancellationToken cancellationToken)
        {
            CheckOrder(parts);
            if (!last.IsEmpty) parts = [.. parts, await PutPartAsync(parts.Count, last, async, cancellationToken).ConfigureAwait(false)];
            if (parts.Count == 0)
            {
                // The service refuses a completion without parts: an empty object is written plainly.
                await AbortAsync(async, cancellationToken).ConfigureAwait(false);
                await client.PutAsync(Key, ReadOnlyMemory<byte>.Empty, async, cancellationToken).ConfigureAwait(false);
                return true;
            }

            // ETags go in as they came, quotes and all (the service does not take them escaped).
            var body = new System.Text.StringBuilder("<CompleteMultipartUpload>");
            foreach (UploadedPart part in parts)
            {
                body.Append("<Part><PartNumber>").Append(part.Index + 1).Append("</PartNumber><ETag>").Append(part.Id).Append("</ETag></Part>");
            }
            body.Append("</CompleteMultipartUpload>");
            // A completion sent again after its answer was lost is answered as the first one was.
            using StoreResponse response = await client.SendToAsync(HttpMethod.Post, Url(), new() { ["Content-Type"] = "application/xml" },
                System.Text.Encoding.UTF8.GetBytes(body.ToString()), async, cancellationToken).ConfigureAwait(false);
            if (response.IsSuccess) return true;
            throw client.Failure(response, $"complete the upload of '{Key}'");
        }

        public override async ValueTask AbortAsync(bool async, CancellationToken cancellationToken)
        {
            using StoreResponse response = await client.SendToAsync(HttpMethod.Delete, Url(), null, null, async, cancellationToken).ConfigureAwait(false);
            if (!response.IsSuccess && response.Status != HttpStatusCode.NotFound) throw client.Failure(response, $"abort the upload of '{Key}'");
        }
    }

    /// <summary>
    /// A resumable upload of the JSON API, created only when no object exists: chunks go in order to the session's
    /// address (every one but the last a multiple of 256 KiB), the last one with the total size, where the service
    /// checks the precondition. The service says how much it kept after each chunk; the rest is sent again.
    /// </summary>
    private sealed class GcsResumableUpload(GcsClient client, string key, string session) : ObjectUpload(key, create: true)
    {
        /// <summary>Answers in a row that keep nothing more (or do not finish) before giving up.</summary>
        private const int MaxStalls = 3;

        private long _offset; // bytes the service has kept
        private int _next;    // the index of the next part

        public override int MaxConcurrency => 1;

        public override async ValueTask<UploadedPart> PutPartAsync(int index, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
        {
            if (index != _next) throw new InvalidOperationException($"A resumable upload takes its parts in order: part {_next} is next, not {index}.");
            await SendAsync(content, total: null, async, cancellationToken).ConfigureAwait(false);
            _next++;
            return new UploadedPart(index, "");
        }

        public override async ValueTask<bool> CompleteAsync(IReadOnlyList<UploadedPart> parts, ReadOnlyMemory<byte> last, bool async,
            CancellationToken cancellationToken)
        {
            CheckOrder(parts);
            if (parts.Count != _next) throw new ArgumentException($"The upload has {_next} parts, not {parts.Count}.", nameof(parts));
            return await SendAsync(last, _offset + last.Length, async, cancellationToken).ConfigureAwait(false);
        }

        /// <summary>
        /// Sends bytes from the current offset, and with <paramref name="total"/> finishes the object: true when it was
        /// created, false when the precondition failed (an object exists).
        /// </summary>
        private async ValueTask<bool> SendAsync(ReadOnlyMemory<byte> data, long? total, bool async, CancellationToken cancellationToken)
        {
            string size = total?.ToString(CultureInfo.InvariantCulture) ?? "*";
            for (int stalls = 0; ;)
            {
                string range = data.IsEmpty ? $"bytes */{size}" : $"bytes {_offset}-{_offset + data.Length - 1}/{size}";
                using StoreResponse response = await client.SendToAsync(HttpMethod.Put, session, new() { ["Content-Range"] = range }, data,
                    async, cancellationToken).ConfigureAwait(false);
                switch ((int)response.Status)
                {
                    case 200 or 201 when total is not null:
                        return true;
                    case 412 when total is not null:
                        await AbortQuietlyAsync(async).ConfigureAwait(false);
                        return false;
                    case 308:
                    {
                        long kept = Kept(response.Header("Range"));
                        if (kept < _offset || kept > _offset + data.Length)
                            throw new StorageException($"Failed to upload '{Key}': the service kept {kept} bytes, {_offset + data.Length} were sent.", response.Status);
                        stalls = kept == _offset ? stalls + 1 : 0; // a finish answered 308 makes no progress either
                        if (stalls > MaxStalls) throw new StorageException($"Failed to upload '{Key}': the service keeps no more bytes past {kept}.", response.Status);
                        data = data[(int)(kept - _offset)..];
                        _offset = kept;
                        if (total is null && data.IsEmpty) return true;
                        break;
                    }
                    default:
                        throw client.Failure(response, $"upload '{Key}'");
                }
            }
        }

        /// <summary>Ends the session after a refused finish (best effort: the service ends it too).</summary>
        private async ValueTask AbortQuietlyAsync(bool async)
        {
            try
            {
                await AbortAsync(async, CancellationToken.None).ConfigureAwait(false);
            }
            catch (StorageException)
            {
                // The object exists; the session is the service's to drop.
            }
        }

        /// <summary>The bytes kept, from a 308's <c>Range: bytes=0-N</c> (none without the header).</summary>
        private static long Kept(string? range)
        {
            if (range is null) return 0;
            int dash = range.LastIndexOf('-');
            return dash > 0 && long.TryParse(range.AsSpan(dash + 1), NumberStyles.None, CultureInfo.InvariantCulture, out long end)
                ? end + 1
                : throw new StorageException($"The upload service answered with an unreadable range '{range}'.");
        }

        public override async ValueTask AbortAsync(bool async, CancellationToken cancellationToken)
        {
            // A cancelled session answers 499; one that finished or expired, 404 or 410.
            using StoreResponse response = await client.SendToAsync(HttpMethod.Delete, session, null, null, async, cancellationToken).ConfigureAwait(false);
            if (!response.IsSuccess && (int)response.Status is not (499 or 404 or 410)) throw client.Failure(response, $"abort the upload of '{Key}'");
        }
    }

    /// <inheritdoc/>
    public override async ValueTask DeleteAsync(string key, bool async, CancellationToken cancellationToken)
    {
        using StoreResponse response = await SendAsync(HttpMethod.Delete, ObjectPath(_bucket, key), null, null, async, cancellationToken).ConfigureAwait(false);
        if (!response.IsSuccess && response.Status != HttpStatusCode.NotFound) throw Failure(response, $"delete '{key}'");
    }

    /// <inheritdoc/>
    protected override async ValueTask<(List<ObjectInfo> Objects, string? Next)> ListPageAsync(
        string prefix, bool delimited, string? startAfter, string? token, bool async, CancellationToken cancellationToken)
    {
        List<KeyValuePair<string, string>> query = [new("maxResults", PageSize.ToString(CultureInfo.InvariantCulture))];
        if (prefix.Length > 0) query.Add(new("prefix", prefix));
        if (delimited) query.Add(new("delimiter", "/"));
        // startOffset is inclusive: the base drops the offset's own key.
        if (startAfter is not null) query.Add(new("startOffset", startAfter));
        if (token is not null) query.Add(new("pageToken", token));

        using StoreResponse response = await SendAsync(HttpMethod.Get, $"/storage/v1/b/{Encode(_bucket)}/o?{PercentEncoding.Query(query)}", null, null,
            async, cancellationToken).ConfigureAwait(false);
        if (!response.IsSuccess) throw Failure(response, $"list '{prefix}'");
        return Parsed(() => ParseListing(response.Body), $"listing '{prefix}' in gs://{_bucket}");
    }

    /// <summary>The objects of a listing page (prefixes left out) and the token of the next page, if any.</summary>
    /// <remarks>One pass of a token reader over the page: each item's fields are collected as the reader walks it.</remarks>
    internal static (List<ObjectInfo> Objects, string? NextPageToken) ParseListing(ReadOnlySpan<byte> json)
    {
        List<ObjectInfo> objects = [];
        string? next = null;
        Span<JsonSlot> f = stackalloc JsonSlot[ObjectFieldCount];
        var reader = JsonTokenReader.Value(json);
        if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject) throw new FormatException("The listing page is not a JSON object.");
        // Every read must find a token: a page cut short (between items too) would lose objects.
        while (Next(ref reader) != JsonTokenType.EndObject)
        {
            int field = JsonFields.IndexOfName(in reader, PageFields);
            Next(ref reader);
            if (field == 0 && reader.TokenType == JsonTokenType.StartArray)
            {
                while (Next(ref reader) != JsonTokenType.EndArray)
                {
                    if (reader.TokenType != JsonTokenType.StartObject) throw new FormatException("A listed item is not a JSON object.");
                    f.Clear();
                    JsonFields.Collect(ref reader, ObjectFields, f);
                    if (reader.TokenType != JsonTokenType.EndObject) throw CutShort();
                    objects.Add(Object(json, f));
                }
            }
            else if (field == 1 && reader.TokenType == JsonTokenType.String) next = reader.GetString();
            else reader.Skip();
        }
        if (json[reader.BytesConsumed..].IndexOfAnyExcept(" \t\r\n"u8) >= 0) throw new FormatException("The listing page is followed by more than whitespace.");
        return (objects, string.IsNullOrEmpty(next) ? null : next);

        static JsonTokenType Next(ref JsonTokenReader reader) => reader.Read() ? reader.TokenType : throw CutShort();

        static FormatException CutShort() => new("The listing page ends before its JSON does: it was cut short.");
    }

    // An object resource of a JSON answer.
    private static ObjectInfo ReadObject(ReadOnlySpan<byte> json, JsonSlot item)
    {
        Span<JsonSlot> f = stackalloc JsonSlot[ObjectFieldCount];
        JsonFields.Collect(json, item, ObjectFields, f, "An object");
        return Object(json, f);
    }

    // An object resource's fields: its name (required), size (a string of a number) and update time.
    private static ObjectInfo Object(ReadOnlySpan<byte> json, ReadOnlySpan<JsonSlot> f) =>
        new(StoreJson.Required(json, f[0], "name"), f[1].HasValue ? StoreJson.Integer(json, f[1], "size") : 0,
            StoreJson.Time(json, f[2], DateTimeOffset.UnixEpoch));
}
