using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Json;
using Kaminari.Seseragi.Lakehouse.Storage.Http;

namespace Kaminari.Seseragi.Lakehouse.Storage.Gcs;

/// <summary>A service account key, as a <c>service-account.json</c> file holds it.</summary>
/// <param name="PrivateKeyPem">The RSA private key (PEM).</param>
/// <param name="PrivateKeyId">The key's id.</param>
/// <param name="ClientEmail">The service account.</param>
/// <param name="BaseUrl">A storage URL the file names (emulators), or null.</param>
/// <param name="DisableOAuth">Whether requests go without a token (emulators).</param>
internal sealed record ServiceAccountKey(string PrivateKeyPem, string PrivateKeyId, string ClientEmail, string? BaseUrl, bool DisableOAuth)
{
    private static readonly byte[][] Fields = JsonFields.Names("private_key", "private_key_id", "client_email", "gcs_base_url", "disable_oauth");

    /// <summary>The key in a service account JSON document, or null with the reason.</summary>
    public static ServiceAccountKey? Parse(string json, out string? reason)
    {
        ServiceAccountKey? key;
        try
        {
            key = JsonFields.ReadText(json, static utf8 =>
            {
                Span<JsonSlot> f = stackalloc JsonSlot[5];
                StoreJson.Root(utf8, Fields, f);
                return StoreJson.Str(utf8, f[0]) is { } pem && StoreJson.Str(utf8, f[1]) is { } id && StoreJson.Str(utf8, f[2]) is { } email
                    ? new ServiceAccountKey(pem, id, email, StoreJson.Str(utf8, f[3]), f[4].Type == JsonTokenType.True)
                    : null;
            });
        }
        catch (Exception e) when (e is JsonSyntaxException or FormatException)
        {
            reason = "the service account key is not JSON";
            return null;
        }
        reason = key is null ? "the service account key lacks private_key, private_key_id or client_email" : null;
        return key;
    }
}

/// <summary>
/// OAuth tokens of a service account without a token server: self-signed JWTs (RS256) with the cloud-platform
/// scope, as Google accepts them in place of access tokens. A token is reused until five minutes before it expires.
/// </summary>
internal static class ServiceAccountToken
{
    internal const string Scope = "https://www.googleapis.com/auth/cloud-platform";
    private static readonly TimeSpan Lifetime = TimeSpan.FromHours(1);

    /// <summary>The process's one token source of a key, or null with the reason when its private key cannot be read.</summary>
    public static CachedCredential<string>? Shared(ServiceAccountKey key, out string? reason)
    {
        try
        {
            reason = null;
            return SharedCredentials<string>.Get(["gcp-account", key.PrivateKeyId, key.ClientEmail, key.PrivateKeyPem], () => Of(key));
        }
        catch (Exception e) when (e is ArgumentException or CryptographicException)
        {
            reason = "the service account's private key is not an RSA key in PEM";
            return null;
        }
    }

    /// <summary>A token source of its own for a key.</summary>
    /// <param name="key">The key.</param>
    /// <param name="clock">The current time (tests move it).</param>
    /// <exception cref="ArgumentException">The private key is not in PEM.</exception>
    /// <exception cref="CryptographicException">It is not an RSA key.</exception>
    internal static CachedCredential<string> Of(ServiceAccountKey key, Func<DateTimeOffset>? clock = null)
    {
        clock ??= static () => DateTimeOffset.UtcNow;
        var rsa = RSA.Create();
        try
        {
            rsa.ImportFromPem(key.PrivateKeyPem);
        }
        catch
        {
            rsa.Dispose();
            throw;
        }
        return new(() =>
        {
            DateTimeOffset now = clock();
            return new Temporary<string>(Jwt(key, rsa, now), now + Lifetime);
        }, clock: clock);
    }

    private static string Jwt(ServiceAccountKey key, RSA rsa, DateTimeOffset now)
    {
        string header = Segment(writer =>
        {
            writer.WriteString("alg", "RS256");
            writer.WriteString("typ", "JWT");
            writer.WriteString("kid", key.PrivateKeyId);
        });
        string claims = Segment(writer =>
        {
            writer.WriteString("iss", key.ClientEmail);
            writer.WriteString("sub", key.ClientEmail);
            writer.WriteString("scope", Scope);
            writer.WriteNumber("iat", now.ToUnixTimeSeconds());
            writer.WriteNumber("exp", (now + Lifetime).ToUnixTimeSeconds());
        });
        string message = header + "." + claims;
        byte[] signature = rsa.SignData(Encoding.ASCII.GetBytes(message), HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        return message + "." + Base64Url(signature);
    }

    private static string Segment(Action<Utf8JsonWriter> write)
    {
        using var buffer = new MemoryStream();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            write(writer);
            writer.WriteEndObject();
        }
        return Base64Url(buffer.ToArray());
    }

    private static string Base64Url(byte[] bytes) =>
        Convert.ToBase64String(bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_');
}
