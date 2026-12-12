using System.Buffers;
using System.Globalization;
using System.Net;
using System.Xml;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Storage.Http;

namespace Kaminari.Seseragi.Lakehouse.Storage.Azure;

/// <summary>One container of Azure Blob Storage (or of Azurite) through the blob REST API.</summary>
internal sealed class AzureClient : ObjectStoreClient
{
    /// <summary>The service version requests ask for (as the object_store library does).</summary>
    internal const string ServiceVersion = "2023-11-03";

    private static readonly UriCreationOptions Verbatim = new() { DangerousDisablePathAndQueryCanonicalization = true };

    private readonly string _origin;        // scheme://host[:port]
    private readonly string _containerPath; // "/container", or "/account/container" on the emulator
    private readonly string _account;
    private readonly AzureAuth? _auth;
    private readonly RetrySettings _retry;
    private readonly HttpOptions? _http;

    /// <param name="settings">The service, account and credentials.</param>
    /// <param name="container">The container.</param>
    /// <param name="retry">Retry settings.</param>
    public AzureClient(AzureSettings settings, string container, RetrySettings retry)
    {
        var uri = new Uri(settings.ServiceUrl + "/" + container);
        _origin = uri.GetLeftPart(UriPartial.Authority);
        _containerPath = uri.AbsolutePath.TrimEnd('/');
        _account = settings.Account;
        _auth = settings.Auth;
        _retry = retry;
        _http = settings.Http;
    }

    /// <summary>Blobs per listing page; small values let tests cross page boundaries.</summary>
    internal int PageSize { get; set; } = 5000;

    private string BlobPath(string key) => _containerPath + "/" + PercentEncoding.Encode(key, encodeSlash: false);

    /// <summary>The renewed SAS pairs or bearer token a request goes with (fetched once per request, outside the retried part).</summary>
    private async ValueTask<(IReadOnlyList<KeyValuePair<string, string>>? Sas, string? Token)> AuthAsync(bool async, CancellationToken cancellationToken) =>
        (_auth is AzureAuth.RenewedSas renewed ? await renewed.Pairs.GetAsync(async, cancellationToken).ConfigureAwait(false) : null,
         _auth is AzureAuth.Bearer bearer ? await bearer.Token.GetAsync(async, cancellationToken).ConfigureAwait(false) : null);

    /// <summary>Sends a request and reads its whole answer.</summary>
    private async ValueTask<StoreResponse> SendAsync(
        HttpMethod method, string path, List<KeyValuePair<string, string>>? query, Dictionary<string, string>? extraHeaders,
        ReadOnlyMemory<byte>? body, bool async, CancellationToken cancellationToken)
    {
        var (sas, bearerToken) = await AuthAsync(async, cancellationToken).ConfigureAwait(false);
        return await HttpTransport.SendAsync(Request(method, path, query ?? [], extraHeaders, body, sas, bearerToken), _retry, alsoRetry: null,
            metadata: false, _http, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Sends a request and hands its answer (body not read) to <paramref name="read"/>.</summary>
    private async ValueTask<T> SendAsync<T>(
        HttpMethod method, string path, Dictionary<string, string>? extraHeaders, Func<HttpResponseMessage, bool, CancellationToken, ValueTask<T>> read,
        bool async, CancellationToken cancellationToken)
    {
        var (sas, bearerToken) = await AuthAsync(async, cancellationToken).ConfigureAwait(false);
        return await HttpTransport.SendAsync(Request(method, path, [], extraHeaders, null, sas, bearerToken), (response, _, a, ct) => read(response, a, ct),
            _retry, alsoRetry: null, _http, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Makes the request (afresh for every attempt: each is dated and signed at its own time).</summary>
    private Func<HttpRequestMessage> Request(
        HttpMethod method, string path, List<KeyValuePair<string, string>> query, Dictionary<string, string>? extraHeaders,
        ReadOnlyMemory<byte>? body, IReadOnlyList<KeyValuePair<string, string>>? renewedSas, string? bearerToken)
    {
        IEnumerable<KeyValuePair<string, string>> sent = _auth switch
        {
            AzureAuth.Sas sas => query.Concat(sas.Pairs),
            AzureAuth.RenewedSas => query.Concat(renewedSas!),
            _ => query,
        };
        string queryText = string.Join('&', sent.Select(p =>
            PercentEncoding.Encode(p.Key, encodeSlash: true) + "=" + PercentEncoding.Encode(p.Value, encodeSlash: true)));
        string url = _origin + path + (queryText.Length == 0 ? "" : "?" + queryText);
        return () =>
        {
            var request = new HttpRequestMessage(method, new Uri(url, Verbatim));
            var headers = new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["x-ms-date"] = DateTimeOffset.UtcNow.ToString("R", CultureInfo.InvariantCulture),
                ["x-ms-version"] = ServiceVersion,
            };
            if (extraHeaders is not null)
                foreach (var (name, value) in extraHeaders) headers[name] = value;
            foreach (var (name, value) in headers) request.Headers.TryAddWithoutValidation(name, value);

            switch (_auth)
            {
                case AzureAuth.SharedKey key:
                {
                    var signed = new Dictionary<string, string>(headers, StringComparer.Ordinal);
                    if (body is { } content) signed["content-length"] = content.Length.ToString(CultureInfo.InvariantCulture);
                    string toSign = SharedKey.StringToSign(method.Method, _account, path, query, signed);
                    request.Headers.TryAddWithoutValidation("Authorization", SharedKey.Authorization(_account, key.Key, toSign));
                    break;
                }
                case AzureAuth.Bearer:
                    request.Headers.TryAddWithoutValidation("Authorization", "Bearer " + bearerToken);
                    break;
            }
            if (body is { } bytes) request.Content = new ReadOnlyMemoryContent(bytes);
            return request;
        };
    }

    private static string? ErrorCode(StoreResponse response) => response.Header("x-ms-error-code");

    /// <summary>The settings that give Azure credentials, for messages.</summary>
    private const string CredentialSettings =
        "azure_storage_account_key, azure_storage_sas_token, a service principal (azure_client_id, azure_client_secret, azure_tenant_id), a workload or "
        + "managed identity, or the Azure CLI (azure_use_azure_cli); a token's identity needs a Storage Blob Data role on the account";

    /// <summary>What the requests' credentials come from, for messages.</summary>
    private string CredentialOrigin => _auth switch
    {
        null => "none: the requests go unsigned (skip_signature)",
        AzureAuth.SharedKey => "the account key",
        AzureAuth.Sas => "the SAS token given",
        AzureAuth.RenewedSas renewed => renewed.Pairs.Origin.Length == 0 ? "a SAS token" : renewed.Pairs.Origin,
        AzureAuth.Bearer bearer => bearer.Token.Origin,
        _ => "",
    };

    private StorageException Failure(StoreResponse response, string what)
    {
        string? code = ErrorCode(response), message = null;
        if (response.Body.Length > 0)
        {
            try
            {
                using var reader = XmlReader.Create(response.OpenBody(), new XmlReaderSettings { DtdProcessing = DtdProcessing.Prohibit });
                while (!reader.EOF)
                {
                    if (reader.NodeType == XmlNodeType.Element && reader.LocalName == "Code")
                    {
                        string inBody = reader.ReadElementContentAsString(); // always read: it advances the reader
                        code ??= inBody;
                    }
                    else if (reader.NodeType == XmlNodeType.Element && reader.LocalName == "Message") message = reader.ReadElementContentAsString();
                    else reader.Read();
                }
            }
            catch (XmlException)
            {
                // Not an error document; the status says enough.
            }
        }
        string detail = code is null ? "" : $": {code}" + (message is null ? "" : $" ({message.Split('\n')[0].Trim()})");
        return new StorageException($"Failed to {what} in {_origin}{_containerPath}: HTTP {(int)response.Status}{detail}"
                                    + CredentialHint(response.Status, CredentialOrigin, CredentialSettings), response.Status, code);
    }

    // With a hierarchical namespace, directories are blobs too; they are not files.
    private static bool IsDirectory(StoreResponse response) =>
        response.Header("x-ms-resource-type") is { } type && type != "file";

    /// <inheritdoc/>
    public override async ValueTask<ObjectInfo?> HeadAsync(string key, bool async, CancellationToken cancellationToken)
    {
        using StoreResponse response = await SendAsync(HttpMethod.Head, BlobPath(key), null, null, null, async, cancellationToken).ConfigureAwait(false);
        if (response.Status == HttpStatusCode.NotFound) return null;
        if (!response.IsSuccess) throw Failure(response, $"read the properties of '{key}'");
        if (IsDirectory(response)) return null;
        return new ObjectInfo(key, response.ContentHeaders.ContentLength ?? 0, response.ContentHeaders.LastModified ?? DateTimeOffset.UnixEpoch);
    }

    /// <inheritdoc/>
    public override async ValueTask<bool> GetAsync(string key, IBufferWriter<byte> into, bool async, CancellationToken cancellationToken)
    {
        using StoreResponse response = await SendAsync(HttpMethod.Get, BlobPath(key), null, null, null, async, cancellationToken).ConfigureAwait(false);
        if (response.Status == HttpStatusCode.NotFound) return false;
        if (!response.IsSuccess) throw Failure(response, $"read '{key}'");
        if (IsDirectory(response)) return false;
        into.Write(response.Body);
        return true;
    }

    /// <inheritdoc/>
    public override ValueTask<RangeRead?> ReadRangeAsync(string key, long offset, Memory<byte> destination, string? version, bool async,
        CancellationToken cancellationToken)
    {
        if (destination.IsEmpty) return EmptyRangeAsync(key, async, cancellationToken);
        var headers = new Dictionary<string, string> { ["range"] = $"bytes={offset}-{offset + destination.Length - 1}" };
        if (version is not null) headers["if-match"] = version;
        return SendAsync(HttpMethod.Get, BlobPath(key), headers, async (response, a, ct) =>
        {
            // A directory (hierarchical namespace) is no file; Azure answers its range with 416 and no resource type,
            // so only a HEAD tells it from a blob that ends before the offset.
            if (response.Headers.TryGetValues("x-ms-resource-type", out var type) && type.First() != "file") return null;
            if (response.StatusCode == HttpStatusCode.RequestedRangeNotSatisfiable && await HeadAsync(key, a, ct).ConfigureAwait(false) is null) return null;
            return await ReadRangeAnswer(response, offset, destination, response.Headers.ETag?.ToString() ?? version, version, r => Failure(r, $"read '{key}'"),
                a, ct).ConfigureAwait(false);
        }, async, cancellationToken);
    }

    /// <summary>
    /// The end of a blob: its properties (Azure has no suffix ranges), then a ranged read of that version (the size
    /// and version both from the first request).
    /// </summary>
    public override async ValueTask<ObjectTail?> GetTailAsync(string key, int length, bool async, CancellationToken cancellationToken)
    {
        ObjectInfo? info = null;
        string? etag = await SendAsync(HttpMethod.Head, BlobPath(key), null, (response, _, _) =>
        {
            using var answer = new StoreResponse(response.StatusCode, response.Headers, response.Content.Headers, null, retried: false);
            if (answer.Status == HttpStatusCode.NotFound || answer.IsSuccess && IsDirectory(answer)) return ValueTask.FromResult<string?>(null);
            if (!answer.IsSuccess) throw Failure(answer, $"read the properties of '{key}'");
            info = new ObjectInfo(key, response.Content.Headers.ContentLength ?? 0, response.Content.Headers.LastModified ?? DateTimeOffset.UnixEpoch);
            return ValueTask.FromResult(response.Headers.ETag?.ToString());
        }, async, cancellationToken).ConfigureAwait(false);
        if (info is not { } blob) return null;
        int count = (int)Math.Min(length, blob.Size);
        byte[] tail = new byte[count];
        if (count > 0)
        {
            if (await ReadRangeAsync(key, blob.Size - count, tail, etag, async, cancellationToken).ConfigureAwait(false) is not { } read) return null;
            if (read.Count != count)
                throw new StorageException($"Failed to read the end of '{key}': the blob changed while it was read.", HttpStatusCode.PreconditionFailed);
        }
        return new ObjectTail(tail, blob.Size, etag);
    }

    /// <inheritdoc/>
    public override async ValueTask<bool> PutIfAbsentAsync(string key, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
    {
        using StoreResponse response = await SendAsync(HttpMethod.Put, BlobPath(key), null, CreateHeaders(), content, async, cancellationToken)
            .ConfigureAwait(false);
        if (response.IsSuccess) return true;
        // 409 (BlobAlreadyExists) and 412 both mean the blob is there, as the engine's object store reads them.
        if (response.Status is HttpStatusCode.Conflict or HttpStatusCode.PreconditionFailed)
        {
            // After a retry the blob may be our own earlier attempt, whose answer was lost: it is ours when it holds
            // exactly what we wrote.
            return response.Retried && await HoldsAsync(key, content, async, cancellationToken).ConfigureAwait(false);
        }
        throw Failure(response, $"create '{key}'");
    }

    private static Dictionary<string, string> CreateHeaders() => new() { ["if-none-match"] = "*", ["x-ms-blob-type"] = "BlockBlob" };

    /// <inheritdoc/>
    public override async ValueTask PutAsync(string key, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
    {
        using StoreResponse response = await SendAsync(HttpMethod.Put, BlobPath(key), null, new() { ["x-ms-blob-type"] = "BlockBlob" }, content,
            async, cancellationToken).ConfigureAwait(false);
        if (!response.IsSuccess) throw Failure(response, $"write '{key}'");
    }

    /// <inheritdoc/>
    /// <remarks>Blocks need no request to start; the blob appears when its block list is committed.</remarks>
    public override ValueTask<ObjectUpload> StartUploadAsync(string key, bool create, bool async, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return ValueTask.FromResult<ObjectUpload>(new AzureUpload(this, key, create));
    }

    /// <summary>
    /// A block blob written block by block: every block gets a random id (all of one length, as the service requires),
    /// and committing the block list makes the blob. With create, the commit carries <c>If-None-Match: *</c>.
    /// </summary>
    private sealed class AzureUpload(AzureClient client, string key, bool create) : ObjectUpload(key, create)
    {
        private string Path => client.BlobPath(Key);

        private static string NewBlockId() => Convert.ToBase64String(System.Text.Encoding.ASCII.GetBytes(Guid.NewGuid().ToString("N")));

        public override async ValueTask<UploadedPart> PutPartAsync(int index, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(index);
            string id = NewBlockId(); // one id for every attempt: a retry rewrites the same block
            using StoreResponse response = await client.SendAsync(HttpMethod.Put, Path, [new("comp", "block"), new("blockid", id)], null, content,
                async, cancellationToken).ConfigureAwait(false);
            if (!response.IsSuccess) throw client.Failure(response, $"upload block {index} of '{Key}'");
            return new UploadedPart(index, id);
        }

        public override async ValueTask<bool> CompleteAsync(IReadOnlyList<UploadedPart> parts, ReadOnlyMemory<byte> last, bool async,
            CancellationToken cancellationToken)
        {
            CheckOrder(parts);
            if (!last.IsEmpty) parts = [.. parts, await PutPartAsync(parts.Count, last, async, cancellationToken).ConfigureAwait(false)];

            // "Latest" takes the uncommitted block, or the committed one of that id: a commit sent again after its
            // answer was lost commits the same blocks again instead of failing.
            var body = new System.Text.StringBuilder("""<?xml version="1.0" encoding="utf-8"?><BlockList>""");
            foreach (UploadedPart part in parts) body.Append("<Latest>").Append(part.Id).Append("</Latest>");
            body.Append("</BlockList>");
            Dictionary<string, string>? headers = Create ? new() { ["if-none-match"] = "*" } : null;
            using StoreResponse response = await client.SendAsync(HttpMethod.Put, Path, [new("comp", "blocklist")], headers,
                System.Text.Encoding.UTF8.GetBytes(body.ToString()), async, cancellationToken).ConfigureAwait(false);
            if (response.IsSuccess) return true;

            if (Create && response.Status is HttpStatusCode.Conflict or HttpStatusCode.PreconditionFailed)
            {
                // After a retry the blob may be our own commit, whose answer was lost: it is ours when it is made
                // of exactly our blocks (their ids are random).
                return response.Retried && await CommittedAsync(async, cancellationToken).ConfigureAwait(false) is { } committed
                    && committed.SequenceEqual(parts.Select(static p => p.Id));
            }
            if (Create && response.Status == HttpStatusCode.BadRequest && ErrorCode(response) == "InvalidBlockList"
                && await client.HeadAsync(Key, async, cancellationToken).ConfigureAwait(false) is not null)
            {
                // Another writer committed the blob first, which discards every uncommitted block, ours included.
                return false;
            }
            throw client.Failure(response, $"commit the blocks of '{Key}'");
        }

        /// <summary>The ids of the blob's committed blocks, or null when there is no blob.</summary>
        private async ValueTask<List<string>?> CommittedAsync(bool async, CancellationToken cancellationToken)
        {
            using StoreResponse response = await client.SendAsync(HttpMethod.Get, Path, [new("comp", "blocklist"), new("blocklisttype", "committed")],
                null, null, async, cancellationToken).ConfigureAwait(false);
            if (response.Status == HttpStatusCode.NotFound) return null;
            if (!response.IsSuccess) throw client.Failure(response, $"read the blocks of '{Key}'");
            return Parsed(() =>
            {
                List<string> ids = [];
                using var reader = XmlReader.Create(response.OpenBody(), new XmlReaderSettings { DtdProcessing = DtdProcessing.Prohibit });
                while (!reader.EOF)
                {
                    if (reader.NodeType == XmlNodeType.Element && reader.LocalName == "Name") ids.Add(reader.ReadElementContentAsString());
                    else reader.Read();
                }
                return ids;
            }, $"reading the blocks of '{Key}' in {client._origin}{client._containerPath}");
        }

        /// <summary>Uncommitted blocks cannot be deleted; the service drops them after a week, or at the blob's next commit.</summary>
        public override ValueTask AbortAsync(bool async, CancellationToken cancellationToken) => ValueTask.CompletedTask;
    }

    /// <inheritdoc/>
    public override async ValueTask DeleteAsync(string key, bool async, CancellationToken cancellationToken)
    {
        using StoreResponse response = await SendAsync(HttpMethod.Delete, BlobPath(key), null, null, null, async, cancellationToken).ConfigureAwait(false);
        if (!response.IsSuccess && response.Status != HttpStatusCode.NotFound) throw Failure(response, $"delete '{key}'");
    }

    /// <inheritdoc/>
    protected override async ValueTask<(List<ObjectInfo> Objects, string? Next)> ListPageAsync(
        string prefix, bool delimited, string? startAfter, string? token, bool async, CancellationToken cancellationToken)
    {
        List<KeyValuePair<string, string>> query =
        [
            new("restype", "container"),
            new("comp", "list"),
            new("maxresults", PageSize.ToString(CultureInfo.InvariantCulture)),
        ];
        if (prefix.Length > 0) query.Add(new("prefix", prefix));
        if (delimited) query.Add(new("delimiter", "/"));
        if (token is not null) query.Add(new("marker", token));
        // startFrom is inclusive, and a service that does not know it lists from the start: keys up to the offset
        // are dropped below either way.
        else if (startAfter is not null) query.Add(new("startFrom", startAfter));

        List<ObjectInfo> blobs;
        string? next;
        using (StoreResponse response = await SendAsync(HttpMethod.Get, _containerPath, query, null, null, async, cancellationToken).ConfigureAwait(false))
        {
            if (!response.IsSuccess) throw Failure(response, $"list '{prefix}'");
            (blobs, next) = Parsed(() => ParseListing(response.OpenBody()), $"listing '{prefix}' in {_origin}{_containerPath}");
        }
        if (startAfter is not null) blobs.RemoveAll(info => string.CompareOrdinal(info.Key, startAfter) <= 0);
        return (blobs, next);
    }

    /// <summary>The files of a List Blobs page (directories left out) and the marker of the next page, if any.</summary>
    internal static (List<ObjectInfo> Blobs, string? NextMarker) ParseListing(Stream xml)
    {
        List<ObjectInfo> blobs = [];
        string? next = null;
        using var reader = XmlReader.Create(xml, new XmlReaderSettings { DtdProcessing = DtdProcessing.Prohibit, IgnoreWhitespace = true });
        reader.MoveToContent();
        while (!reader.EOF)
        {
            if (reader.NodeType != XmlNodeType.Element)
            {
                reader.Read();
                continue;
            }
            switch (reader.LocalName)
            {
                case "EnumerationResults" or "Blobs":
                    reader.Read(); // into it
                    break;
                case "Blob":
                    using (XmlReader item = reader.ReadSubtree())
                        if (ReadBlob(item) is { } blob) blobs.Add(blob);
                    reader.Read(); // past </Blob>
                    break;
                case "NextMarker":
                    next = reader.ReadElementContentAsString();
                    break;
                default:
                    reader.Skip();
                    break;
            }
        }
        return (blobs, string.IsNullOrEmpty(next) ? null : next);
    }

    private static ObjectInfo? ReadBlob(XmlReader item)
    {
        string name = "";
        long size = 0;
        DateTimeOffset modified = DateTimeOffset.UnixEpoch;
        bool directory = false;
        item.Read(); // <Blob>
        item.Read();
        while (!item.EOF)
        {
            if (item.NodeType != XmlNodeType.Element)
            {
                item.Read();
                continue;
            }
            switch (item.LocalName)
            {
                case "Name":
                    // Names that XML cannot carry come percent-encoded.
                    bool encoded = item.GetAttribute("Encoded") == "true";
                    name = item.ReadElementContentAsString();
                    if (encoded) name = Uri.UnescapeDataString(name);
                    break;
                case "Properties":
                    item.Read(); // into it
                    break;
                case "Content-Length":
                    size = long.Parse(item.ReadElementContentAsString(), CultureInfo.InvariantCulture);
                    break;
                case "Last-Modified":
                    modified = DateTimeOffset.Parse(item.ReadElementContentAsString(), CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal);
                    break;
                case "ResourceType":
                    directory = item.ReadElementContentAsString() == "directory";
                    break;
                default:
                    item.Skip();
                    break;
            }
        }
        return directory ? null : new ObjectInfo(name, size, modified);
    }
}
