using System.Collections;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Storage.Azure;
using Kaminari.Seseragi.Lakehouse.Storage.Http;
using Kaminari.Seseragi.Lakehouse.Storage.Gcs;
using Kaminari.Seseragi.Lakehouse.Storage.S3;

namespace Kaminari.Seseragi.Lakehouse.Storage;

/// <summary>Opens tables on object stores with the managed clients.</summary>
public static class CloudStorage
{
    /// <summary>
    /// A file system rooted at <paramref name="url"/>, or null with the reason when the managed clients cannot serve
    /// the location with these settings (a scheme or a setting they do not implement); the caller then uses another
    /// implementation. Configuration keys are those of the Rust <c>object_store</c> library, such as
    /// <c>aws_access_key_id</c>, <c>azure_storage_account_name</c> or <c>azure_storage_sas_token</c> or <c>google_service_account_key</c>;
    /// environment variables (<c>AWS_*</c>, <c>AZURE_*</c>, <c>GOOGLE_*</c>) apply below them.
    /// </summary>
    /// <param name="url">The table location.</param>
    /// <param name="options">Configuration keys.</param>
    /// <param name="retry">Retry settings; null for the defaults.</param>
    /// <param name="reason">Why the managed clients cannot serve the location, when they cannot.</param>
    /// <param name="renewable">Credentials that are fetched again before they expire (vended by a catalog); they
    /// take the place of the credentials the options give.</param>
    public static CloudFileSystem? TryOpen(
        string url, IReadOnlyDictionary<string, string> options, RetrySettings? retry, out string? reason,
        RenewableCredentials? renewable = null)
    {
        (CloudFileSystem? fileSystem, reason) = DualMode.Sync(TryOpenAsync(url, options, retry, renewable, async: false, default));
        return fileSystem;
    }

    /// <summary>
    /// <see cref="TryOpen(string, IReadOnlyDictionary{string, string}, RetrySettings?, out string?, RenewableCredentials?)"/>
    /// in either mode: a bucket's region, when it must be looked up (S3, nothing naming it or an endpoint), is asked for
    /// asynchronously or (false) on the calling thread, also for the other buckets the file system reads a file of.
    /// </summary>
    internal static ValueTask<(CloudFileSystem? FileSystem, string? Reason)> TryOpenAsync(
        string url, IReadOnlyDictionary<string, string> options, RetrySettings? retry, RenewableCredentials? renewable, bool async,
        CancellationToken cancellationToken)
    {
        RetrySettings settings = retry ?? RetrySettings.Default;
        if (DefaultsForTests.Value is { } test)
            return TryOpenAsync(url, options, settings, test.Environment, null, test.RegionLookup, null, renewable, async, cancellationToken);
        return TryOpenAsync(url, options, settings, ProcessEnvironment(), AwsFile("config"),
            (bucket, http, a, ct) => BucketRegions.FindAsync(bucket, settings, http, a, ct), AwsFile("credentials"), renewable, async, cancellationToken);
    }

    /// <summary>What an open takes from the process (its environment, no AWS files) and the region lookup, for tests.</summary>
    internal sealed record TestDefaults(IReadOnlyDictionary<string, string> Environment, S3Settings.RegionLookup RegionLookup);

    /// <summary>
    /// Tests only: the environment and region lookup used in place of the process's (and of <see cref="BucketRegions"/>)
    /// on the flow of execution that sets them, to see the mode a lookup is asked in without a network or the machine's
    /// AWS settings.
    /// </summary>
    internal static readonly AsyncLocal<TestDefaults?> DefaultsForTests = new();

    /// <summary>The full <c>TryOpenAsync</c> (environment, files and region lookup given) on the calling thread.</summary>
    internal static CloudFileSystem? TryOpen(
        string url, IReadOnlyDictionary<string, string> options, RetrySettings retry,
        IReadOnlyDictionary<string, string> environment, string? awsConfigFile, out string? reason,
        S3Settings.RegionLookup? regionLookup = null, string? awsCredentialsFile = null,
        RenewableCredentials? renewable = null)
    {
        (CloudFileSystem? fileSystem, reason) = DualMode.Sync(TryOpenAsync(url, options, retry, environment, awsConfigFile, regionLookup,
            awsCredentialsFile, renewable, async: false, default));
        return fileSystem;
    }

    /// <summary>
    /// A file system rooted at <paramref name="url"/>, or null with the reason (see <see cref="TryOpen(string, IReadOnlyDictionary{string, string}, RetrySettings?, out string?, RenewableCredentials?)"/>);
    /// a bucket's region is looked up (S3, when nothing names it) asynchronously or (false) on the calling thread, also
    /// for the other buckets the file system reads a file of.
    /// </summary>
    internal static async ValueTask<(CloudFileSystem? FileSystem, string? Reason)> TryOpenAsync(
        string url, IReadOnlyDictionary<string, string> options, RetrySettings retry,
        IReadOnlyDictionary<string, string> environment, string? awsConfigFile, S3Settings.RegionLookup? regionLookup,
        string? awsCredentialsFile, RenewableCredentials? renewable, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(url);
        string scheme = CloudSchemes.SchemeOf(url);
        CloudKind kind = CloudSchemes.KindOfScheme(scheme);
        string rest = scheme.Length == 0 ? "" : url[(scheme.Length + 3)..].TrimEnd('/');
        int slash = rest.IndexOf('/');
        string authority = slash < 0 ? rest : rest[..slash];
        string prefix = slash < 0 ? "" : rest[(slash + 1)..];
        if (authority.Length == 0 && kind is CloudKind.S3 or CloudKind.Azure or CloudKind.Gcs)
            return (null, $"'{url}' names no bucket or container");

        if (kind == CloudKind.S3)
        {
            async ValueTask<(ObjectStoreClient? Client, string? Why)> OpenS3(string bucket, bool a, CancellationToken ct)
            {
                var (settings, why) = await S3Settings.ResolveAsync(bucket, options, environment, awsConfigFile, regionLookup, awsCredentialsFile, retry,
                    a, ct).ConfigureAwait(false);
                return settings is null
                    ? (null, why)
                    : (new S3Client(settings.BucketEndpoint, settings.Region, renewable?.ForS3() ?? settings.Credential, retry, settings.Headers,
                        settings.Http, settings.UnsignedPayload), null);
            }

            return await Opened(OpenS3, "bucket").ConfigureAwait(false);
        }

        if (kind == CloudKind.Azure)
        {
            ValueTask<(ObjectStoreClient? Client, string? Why)> OpenAzure(string location, bool a, CancellationToken ct)
            {
                if (ParseAzureAuthority(scheme, location, out string? why) is not { } parsed) return new((null, why));
                return new(AzureSettings.Resolve(parsed.Account, options, environment, out why, retry) is { } settings
                    ? (new AzureClient(renewable is null ? settings : settings with { Auth = new AzureAuth.RenewedSas(renewable.ForAzureSas()) },
                        parsed.Container, retry), null)
                    : (null, why));
            }

            return await Opened(OpenAzure, "container").ConfigureAwait(false);
        }

        if (kind == CloudKind.Gcs)
        {
            // One settings for every bucket: the credentials do not depend on it.
            if (GcsSettings.Resolve(options, environment, TokenSources.ReadOptionalFile, GcloudCredentials(environment), out string? reason, retry) is not { } settings)
                return (null, reason);
            if (renewable is not null) settings = settings with { Token = renewable.ForGcs() };
            return (new CloudFileSystem(url, authority, prefix, new GcsClient(settings, authority, retry), CloudSchemes.SchemesOf(kind),
                (other, _, _) => new(new GcsClient(settings, other, retry))), null);
        }

        return (null, CloudSchemes.MisspelledScheme(url) ?? $"the scheme of '{url}' is not served by a managed client");

        // The file system of the root's bucket (or container), other ones opened in the mode of the read that needs them.
        async ValueTask<(CloudFileSystem?, string?)> Opened(Func<string, bool, CancellationToken, ValueTask<(ObjectStoreClient? Client, string? Why)>> open, string what)
        {
            var (client, why) = await open(authority, async, cancellationToken).ConfigureAwait(false);
            if (client is null) return (null, why);
            return (new CloudFileSystem(url, authority, prefix, client, CloudSchemes.SchemesOf(kind), async (other, a, ct) =>
            {
                var (opened, reason) = await open(other, a, ct).ConfigureAwait(false);
                return opened ?? throw new StorageException($"Cannot open {what} '{other}': {reason}.");
            }), null);
        }
    }

    /// <summary>
    /// The container and account (null: from the settings) of an Azure location's authority, as the engine's object
    /// store reads them: <c>container</c>, or <c>container@account.dfs.core.windows.net</c> (or <c>blob.</c>) for
    /// <c>abfs[s]</c> and <c>az</c>.
    /// </summary>
    internal static (string Container, string? Account)? ParseAzureAuthority(string scheme, string authority, out string? reason)
    {
        reason = null;
        int at = authority.IndexOf('@');
        if (at >= 0 && scheme is "az" or "abfs" or "abfss")
        {
            string container = authority[..at];
            string host = authority[(at + 1)..].ToLowerInvariant();
            int dot = host.IndexOf('.');
            string account = dot < 0 ? host : host[..dot];
            string domain = dot < 0 ? "" : host[(dot + 1)..];
            if (domain is "dfs.core.windows.net" or "blob.core.windows.net" && !container.Contains('.') && account.Length > 0)
                return (container, account);
            reason = domain is "dfs.fabric.microsoft.com" or "blob.fabric.microsoft.com"
                ? "Microsoft Fabric locations are not supported by the managed Azure client"
                : $"the Azure location '{authority}' is not recognised";
            return null;
        }
        if (at >= 0 || authority.Contains('.'))
        {
            reason = $"the Azure location '{authority}' is not recognised";
            return null;
        }
        return (authority, null);
    }

    /// <summary>gcloud's application default credentials below the home directory the environment names.</summary>
    private static string? GcloudCredentials(IReadOnlyDictionary<string, string> environment)
    {
        if (OperatingSystem.IsWindows())
            return environment.GetValueOrDefault("APPDATA") is { Length: > 0 } appData
                ? Path.Combine(appData, "gcloud", "application_default_credentials.json")
                : null;
        return environment.GetValueOrDefault("HOME") is { Length: > 0 } home ? Path.Combine(home, GcsSettings.WellKnownCredentials) : null;
    }

    internal static Dictionary<string, string> ProcessEnvironment()
    {
        var variables = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (DictionaryEntry entry in Environment.GetEnvironmentVariables())
            if (entry.Key is string name && entry.Value is string value) variables[name] = value;
        return variables;
    }

    /// <summary>The text of a file in <c>~/.aws</c>, if there is one.</summary>
    internal static string? AwsFile(string name) =>
        Environment.GetFolderPath(Environment.SpecialFolder.UserProfile) is { Length: > 0 } home
            ? TokenSources.ReadOptionalFile(Path.Combine(home, ".aws", name))
            : null;
}
