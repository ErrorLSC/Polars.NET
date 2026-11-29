using System.Net.Http.Headers;
using System.Text;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Network;

namespace Kaminari.Seseragi.Lakehouse.Catalog.Http;

/// <summary>How the requests of a catalog are authorized: each attempt of a request is authorized afresh.</summary>
internal interface ICatalogAuth
{
    /// <summary>Adds the authorization of <paramref name="request"/>, whose body is <paramref name="body"/> (empty for none).</summary>
    void Authorize(HttpRequestMessage request, ReadOnlySpan<byte> body);
}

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
    private const int MaxErrorBodyChars = 4096;

    /// <summary>
    /// The client of catalogs not given one: one for all, so connections are pooled across them; connections are made
    /// afresh now and then, so a change of the service's address is seen.
    /// </summary>
    private static readonly Lazy<HttpClient> SharedClient =
        new(() => new HttpClient(new SocketsHttpHandler { PooledConnectionLifetime = TimeSpan.FromMinutes(5) }));

    private static readonly RetrySettings Once = new(0, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero);

    private readonly ICatalogAuth? _auth;
    private readonly HttpSender _retrying;
    private readonly HttpSender _once;

    /// <param name="auth">How requests are authorized; null for none.</param>
    /// <param name="httpClient">The client to send through (the caller keeps ownership); null for the shared one.</param>
    /// <param name="retry">How safe requests are retried; null for <see cref="RetrySettings.Default"/>.</param>
    public CatalogTransport(ICatalogAuth? auth, HttpClient? httpClient, RetrySettings? retry = null)
    {
        HttpClient client = httpClient ?? SharedClient.Value;
        _auth = auth;
        _retrying = new HttpSender(client, retry ?? RetrySettings.Default);
        _once = new HttpSender(client, Once);
    }

    /// <summary>
    /// Sends a request and returns its successful answer (the caller disposes it); an error answer throws.
    /// </summary>
    /// <param name="method">The method.</param>
    /// <param name="url">The absolute URL.</param>
    /// <param name="body">The JSON body; null for none. It must stay unchanged until the call returns.</param>
    /// <param name="async">Whether to run asynchronously.</param>
    /// <param name="cancellationToken">Cancels an asynchronous call.</param>
    /// <param name="idempotent">Whether sending the request again is safe although its method is not (the server
    /// deduplicates it, by an idempotency key).</param>
    /// <param name="headers">Further headers.</param>
    /// <exception cref="CatalogException">The answer is an error, or no answer came.</exception>
    public async ValueTask<HttpAnswer> SendAsync(
        HttpMethod method, string url, ReadOnlyMemory<byte>? body, bool async, CancellationToken cancellationToken,
        bool idempotent = false, IReadOnlyList<KeyValuePair<string, string>>? headers = null)
    {
        HttpSender sender = idempotent || method == HttpMethod.Get || method == HttpMethod.Head ? _retrying : _once;
        try
        {
            return async
                ? await sender.SendAsync(Build, ReadAsync, cancellationToken: cancellationToken).ConfigureAwait(false)
                : sender.Send(Build, Read);
        }
        catch (HttpRetriesExhaustedException e) when (e.InnerException is OperationCanceledException)
        {
            throw new CatalogException($"{method} {Path(url)} timed out.", e.InnerException);
        }
        catch (HttpRetriesExhaustedException e)
        {
            throw new CatalogException($"{method} {Path(url)} failed: {e.InnerException!.Message}", e.InnerException);
        }

        HttpAnswer Read(HttpResponseMessage response, bool retried) => Answer(response, HttpSender.ReadBody(response), retried);

        async Task<HttpAnswer> ReadAsync(HttpResponseMessage response, bool retried, CancellationToken ct) =>
            Answer(response, await HttpSender.ReadBodyAsync(response, ct).ConfigureAwait(false), retried);

        HttpAnswer Answer(HttpResponseMessage response, NativeBufferWriter? received, bool retried)
        {
            var answer = new HttpAnswer(response.StatusCode, response.Headers, response.Content.Headers, received, retried);
            if (answer.IsSuccess) return answer;
            using (answer)
            {
                string text = Encoding.UTF8.GetString(answer.Body);
                if (text.Length > MaxErrorBodyChars) text = text[..MaxErrorBodyChars] + "...";
                throw new CatalogException(
                    $"{method} {Path(url)} failed with status {(int)response.StatusCode} ({response.ReasonPhrase}), response body: {text}",
                    response.StatusCode,
                    text);
            }
        }

        HttpRequestMessage Build()
        {
            var request = new HttpRequestMessage(method, url);
            request.Headers.UserAgent.ParseAdd(UserAgent);
            request.Headers.Accept.ParseAdd("application/json");
            if (headers is not null)
            {
                foreach (var (name, value) in headers) request.Headers.TryAddWithoutValidation(name, value);
            }
            if (body is { } content)
            {
                request.Content = new ReadOnlyMemoryContent(content);
                request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json") { CharSet = "utf-8" };
            }
            _auth?.Authorize(request, body is { } b ? b.Span : []);
            return request;
        }
    }

    private static string Path(string url) => Uri.TryCreate(url, UriKind.Absolute, out Uri? uri) ? uri.AbsolutePath : url;
}
