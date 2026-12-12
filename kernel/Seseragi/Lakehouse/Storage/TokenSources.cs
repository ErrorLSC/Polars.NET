using System.Globalization;
using System.Text.Json;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Storage.Http;

namespace Kaminari.Seseragi.Lakehouse.Storage;

/// <summary>Reads a token and its expiry from the fields of an answer (<paramref name="fields"/>: slots of <paramref name="body"/>, in the order asked).</summary>
internal delegate (string Token, DateTimeOffset Expires) TokenReader(ReadOnlySpan<byte> body, ReadOnlySpan<JsonSlot> fields);

/// <summary>
/// What the credential sources of every store share: OAuth token answers and errors (read by field with Sazanami's
/// <see cref="JsonFields"/>, nothing copied but the token), the token and credentials files they read, and the
/// request to a machine's credential service (instance metadata, managed identity).
/// </summary>
internal static class TokenSources
{
    private static readonly byte[][] ExpiresIn = JsonFields.Names("access_token", "expires_in");
    private static readonly byte[][] ErrorNames = JsonFields.Names("error_description", "error");

    /// <summary>
    /// The token of an OAuth answer: <c>access_token</c>, expiring <c>expires_in</c> seconds after
    /// <paramref name="now"/>. An answer of another form is a <see cref="StorageException"/> naming <paramref name="source"/>.
    /// </summary>
    public static Temporary<string> Token(ReadOnlySpan<byte> body, string source, DateTimeOffset now) =>
        Token(body, source, ExpiresIn, (b, f) => (Text(b, f[0]), now.AddSeconds(Seconds(b, f[1]))));

    /// <summary>
    /// A token read by <paramref name="read"/> from the fields <paramref name="names"/> of a JSON answer; an answer of
    /// another form (not a JSON object, a field missing or of another kind) is a <see cref="StorageException"/>.
    /// </summary>
    public static Temporary<string> Token(ReadOnlySpan<byte> body, string source, byte[][] names, TokenReader read)
    {
        Span<JsonSlot> fields = stackalloc JsonSlot[names.Length];
        try
        {
            JsonFields.Collect(body, JsonFields.Root(body), names, fields, $"The answer of {source}");
            var (token, expires) = read(body, fields);
            return new Temporary<string>(token, expires);
        }
        catch (Exception e) when (e is JsonSyntaxException or FormatException or OverflowException or ArgumentOutOfRangeException)
        {
            throw new StorageException($"The answer of {source} is not a valid token.", inner: e);
        }
    }

    /// <summary>A string field that must be there.</summary>
    /// <exception cref="FormatException">It is missing, <c>null</c> or not a string.</exception>
    public static string Text(ReadOnlySpan<byte> body, JsonSlot field) =>
        JsonFields.String(body, field, "A token field") ?? throw new FormatException("A token field is missing.");

    /// <summary>A whole number of seconds (or a Unix time), written as a number or as a string of one (Microsoft Entra ID writes either).</summary>
    /// <exception cref="FormatException">It is missing or not such a number.</exception>
    public static long Seconds(ReadOnlySpan<byte> body, JsonSlot field) => field.Type == JsonTokenType.String
        ? long.Parse(Text(body, field), NumberStyles.Integer, CultureInfo.InvariantCulture)
        : JsonFields.Int64(body, field, "A token's expiry") ?? throw new FormatException("A token's expiry is missing.");

    /// <summary>
    /// A refused token request: its status and the OAuth error (the first line of <c>error_description</c>, else
    /// <c>error</c>), or the start of the answer's text when it is not JSON.
    /// </summary>
    public static StorageException OAuthFailure(StoreResponse response, string what)
    {
        ReadOnlySpan<byte> body = response.Body;
        string? said = null;
        try
        {
            JsonSlot root = JsonFields.Root(body);
            if (root.Type == JsonTokenType.StartObject)
            {
                Span<JsonSlot> fields = stackalloc JsonSlot[2];
                JsonFields.Collect(body, root, ErrorNames, fields, "The error");
                said = (fields[0].Type == JsonTokenType.String ? JsonFields.String(body, fields[0], "")!.Split('\n')[0].Trim() : null)
                       ?? (fields[1].Type == JsonTokenType.String ? JsonFields.String(body, fields[1], "") : null);
            }
        }
        catch (JsonSyntaxException)
        {
            said = ObjectStoreClient.BodyText(body);
        }
        return new StorageException($"Failed to {what}: HTTP {(int)response.Status}" + (said is null ? "." : $": {said}"), response.Status);
    }

    /// <summary>The text of a token file (a web identity or federated token), read for every fetch; one that cannot be read is a <see cref="StorageException"/>.</summary>
    public static string ReadTokenFile(string path, string what)
    {
        try
        {
            return File.ReadAllText(path);
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            throw new StorageException($"Cannot read the {what} file '{path}': {e.Message}", inner: e);
        }
    }

    /// <summary>The text of an optional credentials or configuration file; null when there is none or it cannot be read.</summary>
    public static string? ReadOptionalFile(string path)
    {
        try
        {
            return File.Exists(path) ? File.ReadAllText(path) : null;
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            return null;
        }
    }

    /// <summary>
    /// Sends a request to a machine's credential service (short connect timeout, see <see cref="HttpTransport"/>); one
    /// that cannot be reached is a <see cref="StorageException"/> that says <paramref name="unreachable"/> (no
    /// credentials are configured, and the machine is not on that cloud).
    /// </summary>
    public static async ValueTask<StoreResponse> SendToMachineAsync(
        Func<HttpRequestMessage> request, string unreachable, RetrySettings retry, HttpOptions? http, bool async, CancellationToken cancellationToken)
    {
        try
        {
            return await HttpTransport.SendAsync(request, retry, alsoRetry: null, metadata: true, http, async, cancellationToken).ConfigureAwait(false);
        }
        catch (StorageException e) when (e.Status is null)
        {
            throw new StorageException($"{unreachable}: {e.Message}", inner: e);
        }
    }
}
