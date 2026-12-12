using System.Net.Http.Headers;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Catalog.Http;
using Kaminari.Seseragi.Lakehouse.Storage;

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

    private readonly CatalogTransport _transport;
    private readonly string _tokenUrl;
    private readonly string _form;
    private readonly string _scope;
    private readonly Func<DateTimeOffset> _clock;
    private readonly Renewing<Token> _token; // the storage credentials' renewal rule

    /// <summary>A token and when it expires (null: kept until the server refuses it).</summary>
    private sealed record Token(AuthenticationHeaderValue Header, DateTimeOffset? Expires);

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
        _token = new(FetchAsync, static t => t.Expires, _clock);
    }

    /// <inheritdoc/>
    /// <remarks>A token is fetched (or renewed) here, in the mode of the request.</remarks>
    public async ValueTask PrepareAsync(bool async, CancellationToken cancellationToken)
    {
        if (async) await _token.CurrentAsync(cancellationToken).ConfigureAwait(false);
        else _token.Current(out _);
    }

    /// <inheritdoc/>
    /// <remarks>The token held is sent (fetched first, blocking, when a request comes without <see cref="PrepareAsync"/>).</remarks>
    public void Authorize(HttpRequestMessage request, ReadOnlySpan<byte> body) =>
        request.Headers.Authorization = (_token.Held ?? _token.Current(out _)).Header;

    /// <inheritdoc/>
    public bool Refused()
    {
        _token.Drop();
        return true;
    }

    private async ValueTask<Token> FetchAsync(bool async, CancellationToken cancellationToken)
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
        using (answer) return Take(answer.Body, asked);
    }

    /// <summary>The token of the endpoint's answer.</summary>
    private Token Take(ReadOnlySpan<byte> body, DateTimeOffset asked)
    {
        (string? token, string? type, long? seconds) answer;
        try
        {
            answer = TokenSources.OAuthToken(body);
        }
        catch (Exception e) when (e is JsonSyntaxException or FormatException)
        {
            // Not JSON, or not an object: no token (a held one stays in use while it is good).
            throw new CatalogAuthorizationException($"The catalog's OAuth2 token endpoint ({_tokenUrl}) answered no token: {e.Message}", e);
        }
        if (answer.token is not { Length: > 0 } token)
            throw new CatalogAuthorizationException($"The catalog's OAuth2 token endpoint ({_tokenUrl}) answered without an access_token.");
        string type = answer.type ?? "Bearer";
        if (!type.Equals("Bearer", StringComparison.OrdinalIgnoreCase))
            throw new CatalogAuthorizationException($"The catalog's OAuth2 token endpoint ({_tokenUrl}) gave a token of type '{type}'; only Bearer tokens are sent.");
        return new Token(new AuthenticationHeaderValue("Bearer", token), answer.seconds is long s and > 0 ? asked + TimeSpan.FromSeconds(s) : null);
    }

    /// <summary>
    /// An OAuth2 error answer (<c>error</c>, <c>error_description</c>) in a few words; a scope the server does not grant
    /// is told with the one asked for and what to ask for instead.
    /// </summary>
    private string? Explain(ReadOnlySpan<byte> body)
    {
        var (error, description) = TokenSources.OAuthError(body);
        string? said = (error, description) switch
        {
            ({ } e, { } d) => $"{e}: {d}",
            ({ } e, null) => e,
            _ => null,
        };
        return error == "invalid_scope"
            ? $"{said} (the scope asked for is '{_scope}': pass the scope the catalog grants; Apache Polaris grants PRINCIPAL_ROLE:ALL "
              + "or PRINCIPAL_ROLE:<role>)"
            : said;
    }
}
