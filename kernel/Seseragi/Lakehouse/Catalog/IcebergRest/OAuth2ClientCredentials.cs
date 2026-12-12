using System.Net.Http.Headers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Catalog.Http;

namespace Kaminari.Seseragi.Lakehouse.Catalog.IcebergRest;

/// <summary>
/// OAuth2 client credentials (RFC 6749 §4.4) for an Iceberg REST catalog: a token is asked for at the first request
/// and asked for again before it expires (once less than a margin of its life is left: half of it, at most five
/// minutes); when asking fails while the token held is still valid, that one is used until it expires (asking again at
/// most once a second). A token without <c>expires_in</c> is kept until the server refuses it (401). Thread-safe: one
/// token is fetched at a time.
/// </summary>
internal sealed class OAuth2ClientCredentials : ICatalogAuth
{
    /// <summary>The scope Iceberg's clients ask for when none is given.</summary>
    public const string DefaultScope = "catalog";

    private static readonly TimeSpan MaxMargin = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan RetryAfterFailure = TimeSpan.FromSeconds(1);
    private static readonly byte[][] TokenNames = JsonFields.Names("access_token", "token_type", "expires_in");
    private static readonly byte[][] ErrorNames = JsonFields.Names("error", "error_description");

    private readonly CatalogTransport _transport;
    private readonly string _tokenUrl;
    private readonly string _form;
    private readonly string _scope;
    private readonly Func<DateTimeOffset> _clock;
    private readonly object _lock = new();
    private readonly SemaphoreSlim _fetching = new(1, 1); // one token fetch at a time
    private AuthenticationHeaderValue? _header;
    private DateTimeOffset? _renewAt;
    private DateTimeOffset? _expires;

    /// <param name="tokenUrl">The token endpoint.</param>
    /// <param name="clientId">The client id.</param>
    /// <param name="clientSecret">The client secret.</param>
    /// <param name="scope">The scope; null for <see cref="DefaultScope"/>.</param>
    /// <param name="httpClient">The client to send through; null for the shared one.</param>
    /// <param name="clock">The current time (tests move it).</param>
    /// <param name="retry">How token requests are retried (tests make it fast).</param>
    public OAuth2ClientCredentials(string tokenUrl, string clientId, string clientSecret, string? scope, HttpClient? httpClient,
        Func<DateTimeOffset>? clock = null, RetrySettings? retry = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(tokenUrl);
        ArgumentException.ThrowIfNullOrEmpty(clientId);
        ArgumentNullException.ThrowIfNull(clientSecret);
        _tokenUrl = tokenUrl;
        _scope = scope ?? DefaultScope;
        _form = $"grant_type=client_credentials&client_id={Uri.EscapeDataString(clientId)}&client_secret={Uri.EscapeDataString(clientSecret)}"
            + $"&scope={Uri.EscapeDataString(_scope)}";
        _clock = clock ?? (() => DateTimeOffset.UtcNow);
        _transport = new CatalogTransport(null, httpClient, retry, Explain);
    }

    /// <inheritdoc/>
    /// <remarks>A token is fetched (or renewed) here, in the mode of the request.</remarks>
    public async ValueTask PrepareAsync(bool async, CancellationToken cancellationToken)
    {
        if (!Due()) return;
        if (async) await _fetching.WaitAsync(cancellationToken).ConfigureAwait(false);
        else _fetching.Wait(cancellationToken);
        try
        {
            if (!Due()) return; // another caller fetched it meanwhile
            try
            {
                await FetchAsync(async, cancellationToken).ConfigureAwait(false);
            }
            catch (CatalogAuthorizationException)
            {
                lock (_lock)
                {
                    if (_header is null || _expires is not { } expires || _clock() >= expires) throw;
                    _renewAt = _clock() + RetryAfterFailure; // the token held still works
                }
            }
        }
        finally
        {
            _fetching.Release();
        }
    }

    /// <inheritdoc/>
    public void Authorize(HttpRequestMessage request, ReadOnlySpan<byte> body) => request.Headers.Authorization = Current();

    /// <inheritdoc/>
    public bool Refused()
    {
        lock (_lock)
        {
            _header = null;
        }
        return true;
    }

    /// <summary>Whether a token is to be fetched: there is none, or it is due for renewal.</summary>
    private bool Due()
    {
        lock (_lock) return _header is null || (_renewAt is { } due && _clock() >= due);
    }

    /// <summary>The token to send now (fetched first, blocking, when a request comes without <see cref="PrepareAsync"/>).</summary>
    /// <exception cref="CatalogAuthorizationException">The token endpoint refused the credentials or could not be reached.</exception>
    private AuthenticationHeaderValue Current()
    {
        lock (_lock)
        {
            if (_header is { } held) return held;
        }
        DualMode.Sync(PrepareAsync(async: false, default));
        lock (_lock) return _header!;
    }

    private async ValueTask FetchAsync(bool async, CancellationToken cancellationToken)
    {
        DateTimeOffset asked = _clock();
        using var form = new NativeBufferWriter(_form.Length * 3);
        form.WriteUtf8(_form);
        HttpAnswer answer;
        try
        {
            // Asking again for a token is harmless: the request is safe to retry.
            answer = await _transport.SendAsync(HttpMethod.Post, _tokenUrl, form.WrittenMemory, async, cancellationToken, idempotent: true,
                contentType: "application/x-www-form-urlencoded").ConfigureAwait(false);
        }
        catch (CatalogException e)
        {
            throw new CatalogAuthorizationException($"The catalog's OAuth2 token endpoint ({_tokenUrl}) gave no token for the client credentials: {e.Message}", e);
        }
        using (answer)
        {
            try
            {
                Take(answer.Body, asked);
            }
            catch (CatalogException e) when (e is not CatalogAuthorizationException)
            {
                // Not JSON, or not an object: no token (a held one stays in use while it is good).
                throw new CatalogAuthorizationException($"The catalog's OAuth2 token endpoint ({_tokenUrl}) answered no token: {e.Message}", e);
            }
        }
    }

    /// <summary>Takes the token of the endpoint's answer.</summary>
    private void Take(ReadOnlySpan<byte> s, DateTimeOffset asked)
    {
        Span<JsonSlot> f = stackalloc JsonSlot[TokenNames.Length];
        CatalogJson.Fields(s, CatalogJson.Root(s), TokenNames, f);
        string token = CatalogJson.Str(s, f[0]) is { Length: > 0 } t
            ? t
            : throw new CatalogAuthorizationException($"The catalog's OAuth2 token endpoint ({_tokenUrl}) answered without an access_token.");
        string type = CatalogJson.Str(s, f[1]) ?? "Bearer";
        if (!type.Equals("Bearer", StringComparison.OrdinalIgnoreCase))
            throw new CatalogAuthorizationException($"The catalog's OAuth2 token endpoint ({_tokenUrl}) gave a token of type '{type}'; only Bearer tokens are sent.");
        DateTimeOffset? expires = CatalogJson.Long(s, f[2]) is long seconds and > 0 ? asked + TimeSpan.FromSeconds(seconds) : null;
        lock (_lock)
        {
            _header = new AuthenticationHeaderValue("Bearer", token);
            _expires = expires;
            _renewAt = expires is { } at ? at - Min((at - asked) / 2, MaxMargin) : null;
        }

        static TimeSpan Min(TimeSpan a, TimeSpan b) => a < b ? a : b;
    }

    /// <summary>
    /// An OAuth2 error answer (<c>error</c>, <c>error_description</c>) in a few words; a scope the server does not grant
    /// is told with the one asked for and what to ask for instead.
    /// </summary>
    private string? Explain(ReadOnlySpan<byte> body)
    {
        JsonSlot root;
        try
        {
            root = CatalogJson.Root(body);
        }
        catch (CatalogException)
        {
            return null;
        }
        Span<JsonSlot> f = stackalloc JsonSlot[ErrorNames.Length];
        CatalogJson.Fields(body, root, ErrorNames, f);
        string? said = (CatalogJson.Str(body, f[0]), CatalogJson.Str(body, f[1])) switch
        {
            ({ } error, { } description) => $"{error}: {description}",
            ({ } error, null) => error,
            _ => null,
        };
        return CatalogJson.Str(body, f[0]) == "invalid_scope"
            ? $"{said} (the scope asked for is '{_scope}': pass the scope the catalog grants; Apache Polaris grants PRINCIPAL_ROLE:ALL "
              + "or PRINCIPAL_ROLE:<role>)"
            : said;
    }
}
