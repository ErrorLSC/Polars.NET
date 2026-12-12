using System.Text.Json;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Storage.Http;

namespace Kaminari.Seseragi.Lakehouse.Storage.Gcs;

/// <summary>
/// OAuth tokens for Google Cloud Storage as the object_store library fetches them: from the metadata server (GCE,
/// GKE, Cloud Run) or with a gcloud user's refresh token. Tokens are fetched when first needed.
/// </summary>
internal static class GcsCredentialSources
{
    /// <summary>The metadata server's host name.</summary>
    internal const string DefaultMetadataHost = "metadata.google.internal";

    /// <summary>The metadata server's address, tried when the host name does not answer.</summary>
    internal const string DefaultMetadataIp = "169.254.169.254";

    /// <summary>Google's token endpoint for refresh tokens.</summary>
    internal const string DefaultTokenUri = "https://accounts.google.com/o/oauth2/token";

    // The engine's object store renews these tokens when less than four minutes are left.
    private static readonly TimeSpan MinTtl = TimeSpan.FromMinutes(4);

    /// <summary>The metadata server: its host name first, then its address.</summary>
    public static CachedCredential<string> MetadataServer(string host, string ip, RetrySettings retry, Func<DateTimeOffset>? clock = null, HttpOptions? http = null) =>
        new(async (async, ct) =>
        {
            StoreResponse? answer = null;
            StorageException? failure = null;
            string[] servers = [host, ip];
            foreach (string server in servers)
            {
                try
                {
                    answer = await HttpTransport.SendAsync(() =>
                    {
                        var request = new HttpRequestMessage(HttpMethod.Get,
                            $"http://{server}/computeMetadata/v1/instance/service-accounts/default/token?audience=https%3A%2F%2Fwww.googleapis.com%2Foauth2%2Fv4%2Ftoken");
                        request.Headers.TryAddWithoutValidation("Metadata-Flavor", "Google");
                        return request;
                    }, retry, alsoRetry: null, metadata: true, http, async, ct).ConfigureAwait(false);
                    if (answer.IsSuccess) break;
                    failure = new StorageException($"The metadata server {server} answered HTTP {(int)answer.Status}.", answer.Status);
                    answer.Dispose();
                    answer = null;
                }
                catch (StorageException e)
                {
                    failure = e;
                }
            }
            if (answer is null)
            {
                throw new StorageException(
                    $"No Google Cloud credentials are configured, and the metadata server ({host}, {ip}) gives no token " +
                    $"(not on Google Cloud?): {failure?.Message}", failure?.Status, inner: failure);
            }
            using (answer) return Token(answer.BodyMemory, "the metadata server", clock);
        }, MinTtl, clock)
        {
            Origin = $"metadata server {host} / {ip}",
        };

    /// <summary>A gcloud user (<c>authorized_user</c> credentials): the refresh token is exchanged for access tokens.</summary>
    /// <param name="clientId">The OAuth client.</param>
    /// <param name="clientSecret">The OAuth client's secret.</param>
    /// <param name="refreshToken">The user's refresh token.</param>
    /// <param name="retry">Retry settings.</param>
    /// <param name="tokenUri">The token endpoint (tests use a stand-in).</param>
    /// <param name="clock">The current time.</param>
    /// <param name="http">Connection options.</param>
    public static CachedCredential<string> AuthorizedUser(
        string clientId, string clientSecret, string refreshToken, RetrySettings retry, string? tokenUri = null,
        Func<DateTimeOffset>? clock = null, HttpOptions? http = null) =>
        new(async (async, ct) =>
        {
            using StoreResponse response = await HttpTransport.SendAsync(() => new HttpRequestMessage(HttpMethod.Post, tokenUri ?? DefaultTokenUri)
            {
                Content = new FormUrlEncodedContent(
                [
                    new("grant_type", "refresh_token"),
                    new("client_id", clientId),
                    new("client_secret", clientSecret),
                    new("refresh_token", refreshToken),
                ]),
            }, retry, alsoRetry: null, metadata: false, http, async, ct).ConfigureAwait(false);
            if (!response.IsSuccess) throw Failure(response, "refresh the gcloud user's token");
            return Token(response.BodyMemory, "Google's token endpoint", clock);
        }, MinTtl, clock)
        {
            Origin = $"gcloud user of client {clientId}",
        };

    private static Temporary<string> Token(ReadOnlyMemory<byte> body, string source, Func<DateTimeOffset>? clock)
    {
        try
        {
            using var document = JsonDocument.Parse(body);
            JsonElement root = document.RootElement;
            DateTimeOffset now = clock?.Invoke() ?? DateTimeOffset.UtcNow;
            return new Temporary<string>(root.GetProperty("access_token").GetString()!,
                now.AddSeconds(root.GetProperty("expires_in").GetInt64()));
        }
        catch (Exception e) when (e is JsonException or KeyNotFoundException or InvalidOperationException or FormatException)
        {
            throw new StorageException($"The answer of {source} is not a valid token.", inner: e);
        }
    }

    /// <summary>A refused token request: its status and the OAuth error (<c>error_description</c>, else <c>error</c>) or the answer's text.</summary>
    private static StorageException Failure(StoreResponse response, string what)
    {
        string? said = null;
        try
        {
            using var document = JsonDocument.Parse(response.BodyMemory);
            JsonElement root = document.RootElement;
            if (root.ValueKind == JsonValueKind.Object)
                said = (root.TryGetProperty("error_description", out JsonElement d) && d.ValueKind == JsonValueKind.String ? d.GetString() : null)
                       ?? (root.TryGetProperty("error", out JsonElement e) && e.ValueKind == JsonValueKind.String ? e.GetString() : null);
        }
        catch (JsonException)
        {
            said = ObjectStoreClient.BodyText(response.Body);
        }
        return new StorageException($"Failed to {what}: HTTP {(int)response.Status}" + (said is null ? "." : $": {said}"), response.Status);
    }
}
