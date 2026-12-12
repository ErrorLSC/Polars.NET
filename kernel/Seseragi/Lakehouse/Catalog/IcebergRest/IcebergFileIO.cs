using System.Collections.Frozen;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Storage;

namespace Kaminari.Seseragi.Lakehouse.Catalog.IcebergRest;

/// <summary>
/// A table's storage settings from what the catalog sent with it, as object-store configuration keys: the table's
/// <c>config</c>, then (taking precedence, as the REST spec says) the vended credential whose prefix is the longest one
/// covering the table's metadata location (as pyiceberg chooses). The FileIO property names are Iceberg's (pyiceberg
/// 0.12 <c>pyiceberg.io</c>, Java's <c>S3FileIOProperties</c> for the expiry): S3 <c>s3.*</c> and <c>client.*</c>,
/// ADLS <c>adls.*</c> (a SAS token per account, <c>adls.sas-token.&lt;account&gt;…</c>), GCS <c>gcs.oauth2.*</c>.
/// Properties of other kinds are left out.
/// </summary>
internal static class IcebergFileIO
{
    /// <summary>The object-store keys that are credentials (renewed when they expire); the others are settings.</summary>
    private static readonly FrozenSet<string> CredentialKeys = FrozenSet.ToFrozenSet<string>(
        [StorageOptionKeys.AwsAccessKeyId, StorageOptionKeys.AwsSecretAccessKey, StorageOptionKeys.AwsSessionToken, StorageOptionKeys.AzureSasToken, StorageOptionKeys.GoogleOAuthToken],
        StringComparer.Ordinal);

    private const string SasPrefix = "adls.sas-token.";
    private const string SasExpiryPrefix = "adls.sas-token-expires-at-ms.";

    /// <summary>The storage settings and credentials of a loaded table.</summary>
    /// <param name="Settings">Settings that do not expire (region, endpoint, addressing, account).</param>
    /// <param name="Credentials">The credentials, with when they stop working; null when none were vended.</param>
    internal sealed record Storage(Dictionary<string, string> Settings, VendedCredentials? Credentials);

    /// <summary>The storage of a table from its settings and vended credentials.</summary>
    /// <param name="config">The table's settings (<c>config</c>).</param>
    /// <param name="credentials">The vended credentials (<c>storage-credentials</c>).</param>
    /// <param name="table">The table's name, for messages.</param>
    /// <param name="location">The location the credential is chosen for (the metadata location, else the table's).</param>
    /// <exception cref="IcebergException">The catalog asks for remote signing of S3 requests and vended no credentials.</exception>
    public static Storage For(IReadOnlyDictionary<string, string> config, IReadOnlyList<IcebergStorageCredential> credentials, string location, string table)
    {
        var properties = new Dictionary<string, string>(config, StringComparer.Ordinal);
        IcebergStorageCredential? best = null;
        foreach (IcebergStorageCredential credential in credentials)
        {
            if (CredentialPrefixes.Better(location, credential.Prefix, best?.Prefix.Length ?? -1)) best = credential;
        }
        if (best is not null)
        {
            foreach (var (key, value) in best.Config) properties[key] = value;
        }

        var options = new Dictionary<string, string>(StringComparer.Ordinal);
        DateTimeOffset? expires = null;
        string? account = Account(location);
        foreach (var (key, value) in properties)
        {
            switch (key)
            {
                case "s3.access-key-id" or "client.access-key-id": Set(StorageOptionKeys.AwsAccessKeyId, key, value); break;
                case "s3.secret-access-key" or "client.secret-access-key": Set(StorageOptionKeys.AwsSecretAccessKey, key, value); break;
                case "s3.session-token" or "client.session-token": Set(StorageOptionKeys.AwsSessionToken, key, value); break;
                case "s3.region" or "client.region": Set(StorageOptionKeys.AwsRegion, key, value); break;
                case "s3.endpoint":
                    options[StorageOptionKeys.AwsEndpoint] = value;
                    if (value.StartsWith("http://", StringComparison.OrdinalIgnoreCase)) options[StorageOptionKeys.AwsAllowHttp] = "true";
                    break;
                case "s3.path-style-access" when Bool(value) is { } pathStyle: options[StorageOptionKeys.AwsVirtualHostedStyle] = pathStyle ? "false" : "true"; break;
                case "s3.force-virtual-addressing" when Bool(value) is { } virtualHosted: options[StorageOptionKeys.AwsVirtualHostedStyle] = virtualHosted ? "true" : "false"; break;
                case "s3.session-token-expires-at-ms": expires = Earlier(expires, Millis(value)); break;
                case "adls.sas-token": options.TryAdd(StorageOptionKeys.AzureSasToken, value); break;
                case "adls.account-name": options[StorageOptionKeys.AzureAccountName] = value; break;
                case "adls.account-key": options[StorageOptionKeys.AzureAccountKey] = value; break;
                case "gcs.oauth2.token": options[StorageOptionKeys.GoogleOAuthToken] = value; break;
                case "gcs.oauth2.token-expires-at": expires = Earlier(expires, Millis(value)); break;
                case "gcs.project-id": break;
                default:
                    // A SAS token of one account (adls.sas-token.<account>[.dfs.core.windows.net]): the table's account's,
                    // or the only one; it replaces a token without an account.
                    if (key.StartsWith(SasPrefix, StringComparison.Ordinal) && key[SasPrefix.Length..].Split('.')[0] is { Length: > 0 } of
                        && (account is null || of == account))
                    {
                        options[StorageOptionKeys.AzureSasToken] = value;
                        options.TryAdd(StorageOptionKeys.AzureAccountName, of);
                    }
                    else if (key.StartsWith(SasExpiryPrefix, StringComparison.Ordinal) && key[SasExpiryPrefix.Length..].Split('.')[0] is { } expiresOf
                             && (account is null || expiresOf == account))
                    {
                        expires = Earlier(expires, Millis(value));
                    }
                    break;
            }
        }

        bool vended = options.Keys.Any(CredentialKeys.Contains);
        if (!vended && properties.TryGetValue("s3.remote-signing-enabled", out string? signing) && Bool(signing) == true)
            throw new IcebergException($"The catalog asks for its S3 requests of {table} to be signed by it (s3.remote-signing-enabled), which "
                                       + "this client does not do, and vended no credentials: ask the catalog for vended credentials, or give "
                                       + "cloud options with credentials for the table's bucket.");
        var settings = options.Where(o => !CredentialKeys.Contains(o.Key)).ToDictionary(StringComparer.Ordinal);
        return new Storage(settings, vended
            ? new VendedCredentials(options.Where(o => CredentialKeys.Contains(o.Key)).ToDictionary(StringComparer.Ordinal), expires)
            : null);

        // s3.* takes the place of client.* (the S3 FileIO's own settings over the AWS client's).
        void Set(string option, string key, string value)
        {
            if (key.StartsWith("s3.", StringComparison.Ordinal) || !options.ContainsKey(option)) options[option] = value;
        }
    }

    /// <summary>The storage account of an Azure location (<c>abfss://container@account.dfs.core.windows.net/…</c>), if it is one.</summary>
    private static string? Account(string location)
    {
        if (!UrlParts.TryParse(location, out UrlParts url)) return null;
        ReadOnlySpan<char> authority = url.Authority;
        int at = authority.IndexOf('@');
        if (at < 0) return null;
        int dot = authority[at..].IndexOf('.');
        return dot > 1 ? authority.Slice(at + 1, dot - 1).ToString() : null;
    }

    private static bool? Bool(string value) => value.Trim().ToLowerInvariant() switch
    {
        "true" => true,
        "false" => false,
        _ => null,
    };

    private static DateTimeOffset? Millis(string value) =>
        long.TryParse(value, out long ms) && ms > 0 ? DateTimeOffset.FromUnixTimeMilliseconds(ms) : null;

    private static DateTimeOffset? Earlier(DateTimeOffset? a, DateTimeOffset? b) => (a, b) switch
    {
        (null, _) => b,
        (_, null) => a,
        _ => a < b ? a : b,
    };
}
