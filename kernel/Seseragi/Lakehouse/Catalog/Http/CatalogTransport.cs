using System.Net;
using System.Net.Http.Headers;
using System.Text;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Network;

namespace Kaminari.Seseragi.Lakehouse.Catalog.Http;

/// <summary>How the requests of a catalog are authorized: each attempt of a request is authorized afresh.</summary>
internal interface ICatalogAuth
{
    /// <summary>
    /// Gets ready to authorize the next request (fetches or renews a token, credentials), in the mode of the request:
    /// called before it is sent, so <see cref="Authorize"/> then only adds what is held. By default nothing to do.
    /// </summary>
    ValueTask PrepareAsync(bool async, CancellationToken cancellationToken) => ValueTask.CompletedTask;

    /// <summary>Adds the authorization of <paramref name="request"/>, whose body is <paramref name="body"/> (empty for none).</summary>
    void Authorize(HttpRequestMessage request, ReadOnlySpan<byte> body);

    /// <summary>
    /// The server refused the authorization (401): forgets what it holds, so the next one is fresh. True when the
    /// request is worth sending again (a token it can ask for anew), false for a fixed one.
    /// </summary>
    bool Refused() => false;
}

/// <summary>
/// What an error answer's body says, in a few words (the service's error type and message), or null to show the body
/// itself.
/// </summary>
internal delegate string? ErrorExplainer(ReadOnlySpan<byte> body);

/// <summary>A fixed bearer token.</summary>
internal sealed class BearerAuth(string token) : ICatalogAuth
{
    private readonly AuthenticationHeaderValue _header = new("Bearer", token);

    public void Authorize(HttpRequestMessage request, ReadOnlySpan<byte> body) => request.Headers.Authorization = _header;
}

/// <summary>
/// Sends the JSON requests of a catalog client and returns the answers with their bodies in native memory. Requests
/// that are safe to send again (GET and HEAD, and those the caller marks idempotent) are retried on network failures
/// and answers 408, 429 and 5xx (see <see cref="HttpSender"/>); others are sent once, as a second attempt could do
/// their work twice (a POST that creates, a DELETE whose second answer is 404). Each call runs either asynchronously
/// or fully synchronously (<c>async: false</c>), so blocking callers never wait on the thread pool.
/// </summary>
/// <remarks>
/// Every failure is a <see cref="CatalogException"/>: an error answer with its status and body, a request that got
/// no answer without a status. A caller's cancellation is thrown as it is.
/// </remarks>
internal sealed class CatalogTransport
{
    internal const string UserAgent = "Kaminari-Seseragi";
    private const int MaxErrorBodyBytes = 4096;

    /// <summary>
    /// The client of catalogs not given one: one for all, so connections are pooled across them; connections are made
    /// afresh now and then, so a change of the service's address is seen.
    /// </summary>
    private static readonly Lazy<HttpClient> SharedClient =
        new(() => new HttpClient(new SocketsHttpHandler { PooledConnectionLifetime = TimeSpan.FromMinutes(5) }));

    private static readonly RetrySettings Once = new(0, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero);

    /// <summary>
    /// URLs are sent as written: callers escape each part themselves, and canonicalization would undo escapes that
    /// carry meaning (an Iceberg namespace separator <c>%2E</c> would become a plain dot, which the server does not split
    /// on).
    /// </summary>
    private static readonly UriCreationOptions AsWritten = new() { DangerousDisablePathAndQueryCanonicalization = true };

    private readonly ICatalogAuth? _auth;
    private readonly ErrorExplainer? _explain;
    private readonly string? _unauthorized; // told after a 401
    private readonly HttpSender _retrying;
    private readonly HttpSender _once;

    /// <param name="auth">How requests are authorized; null for none.</param>
    /// <param name="httpClient">The client to send through (the caller keeps ownership); null for the shared one.</param>
    /// <param name="retry">How safe requests are retried; null for <see cref="RetrySettings.Default"/>.</param>
    /// <param name="explain">Tells what an error answer says, for the exception's message; null shows the body.</param>
    /// <param name="unauthorized">What to check after an answer 401 (the credentials given), told after the message; null for nothing.</param>
    public CatalogTransport(ICatalogAuth? auth, HttpClient? httpClient, RetrySettings? retry = null, ErrorExplainer? explain = null, string? unauthorized = null)
    {
        HttpClient client = httpClient ?? SharedClient.Value;
        _auth = auth;
        _explain = explain;
        _unauthorized = unauthorized;
        _retrying = new HttpSender(client, retry ?? RetrySettings.Default);
        _once = new HttpSender(client, Once);
    }

    /// <summary>
    /// Sends a request and returns its successful answer (the caller disposes it); an error answer throws.
    /// </summary>
    /// <param name="method">The method.</param>
    /// <param name="url">The absolute URL.</param>
    /// <param name="body">The body (JSON unless <paramref name="contentType"/> says otherwise); null for none. It must
    /// stay unchanged until the call returns.</param>
    /// <param name="async">Whether to run asynchronously.</param>
    /// <param name="cancellationToken">Cancels an asynchronous call.</param>
    /// <param name="idempotent">Whether sending the request again is safe although its method is not (the server
    /// deduplicates it, by an idempotency key).</param>
    /// <param name="headers">Further headers.</param>
    /// <param name="contentType">The body's media type; null for JSON (UTF-8).</param>
    /// <exception cref="CatalogException">The answer is an error, or no answer came.</exception>
    /// <remarks>A request refused as unauthorized (401) is sent once more when the authorization can be renewed.</remarks>
    public async ValueTask<HttpAnswer> SendAsync(
        HttpMethod method, string url, ReadOnlyMemory<byte>? body, bool async, CancellationToken cancellationToken,
        bool idempotent = false, IReadOnlyList<KeyValuePair<string, string>>? headers = null, string? contentType = null)
    {
        try
        {
            return await SendOnceAsync(method, url, body, async, cancellationToken, idempotent, headers, contentType).ConfigureAwait(false);
        }
        catch (CatalogException e) when (e is not CatalogAuthorizationException && e.StatusCode == HttpStatusCode.Unauthorized && _auth is { } auth && auth.Refused())
        {
            // Refused before it was worked on: safe to send again, with a fresh authorization.
            return await SendOnceAsync(method, url, body, async, cancellationToken, idempotent, headers, contentType).ConfigureAwait(false);
        }
    }

    private async ValueTask<HttpAnswer> SendOnceAsync(
        HttpMethod method, string url, ReadOnlyMemory<byte>? body, bool async, CancellationToken cancellationToken,
        bool idempotent, IReadOnlyList<KeyValuePair<string, string>>? headers, string? contentType)
    {
        HttpSender sender = idempotent || method == HttpMethod.Get || method == HttpMethod.Head ? _retrying : _once;
        if (_auth is { } auth) await auth.PrepareAsync(async, cancellationToken).ConfigureAwait(false);
        try
        {
            return await sender.SendAsync(Build, ReadAsync, alsoRetry: null, async, cancellationToken).ConfigureAwait(false);
        }
        catch (HttpRetriesExhaustedException e) when (e.InnerException is OperationCanceledException)
        {
            throw new CatalogException($"{method} {Path(url)} timed out.", e.InnerException);
        }
        catch (HttpRetriesExhaustedException e)
        {
            throw new CatalogException($"{method} {Path(url)} failed: {e.InnerException!.Message}", e.InnerException);
        }

        async ValueTask<HttpAnswer> ReadAsync(HttpResponseMessage response, bool retried, bool a, CancellationToken ct) =>
            Answer(response, await HttpSender.ReadBodyAsync(response, a, ct).ConfigureAwait(false), retried);

        HttpAnswer Answer(HttpResponseMessage response, NativeBufferWriter? received, bool retried)
        {
            var answer = new HttpAnswer(response.StatusCode, response.Headers, response.Content.Headers, received, retried);
            if (answer.IsSuccess) return answer;
            using (answer)
            {
                // The body cut before it is decoded (an error page may be large), at a whole character.
                ReadOnlySpan<byte> body = answer.Body;
                int cut = Kaminari.Sazanami.Text.Utf8Text.CharacterEnd(body, MaxErrorBodyBytes);
                string text = Encoding.UTF8.GetString(body[..cut]) + (cut < body.Length ? "..." : "");
                string failed = $"{method} {Path(url)} failed with status {(int)response.StatusCode} ({response.ReasonPhrase})";
                string? said = _explain?.Invoke(body);
                string message = said is not null ? $"{failed}: {said}" : $"{failed}, response body: {text}";
                if (response.StatusCode == HttpStatusCode.Unauthorized && _unauthorized is not null) message += ". " + _unauthorized;
                throw new CatalogException(message, response.StatusCode, text)
                {
                    Said = said,
                };
            }
        }

        HttpRequestMessage Build()
        {
            var request = new HttpRequestMessage(method, new Uri(url, AsWritten));
            request.Headers.UserAgent.ParseAdd(UserAgent);
            request.Headers.Accept.ParseAdd("application/json");
            if (headers is not null)
            {
                foreach (var (name, value) in headers) request.Headers.TryAddWithoutValidation(name, value);
            }
            if (body is { } content)
            {
                request.Content = new ReadOnlyMemoryContent(content);
                request.Content.Headers.ContentType = contentType is null
                    ? new MediaTypeHeaderValue("application/json") { CharSet = "utf-8" }
                    : MediaTypeHeaderValue.Parse(contentType);
            }
            _auth?.Authorize(request, body is { } b ? b.Span : []);
            return request;
        }
    }

    private static string Path(string url) => Uri.TryCreate(url, UriKind.Absolute, out Uri? uri) ? uri.AbsolutePath : url;
}
