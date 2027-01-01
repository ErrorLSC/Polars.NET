using System.Collections.Frozen;
using System.Text.RegularExpressions;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Storage.Http;

namespace Kaminari.Seseragi.Lakehouse.Storage.S3;

/// <summary>
/// The S3 settings of a set of configuration keys, read as the widely used Rust <c>object_store</c> reads them (same
/// key names and aliases, case-insensitive, <c>AWS_*</c> environment variables below explicit keys), so one set of
/// keys means the same here as in an engine built on that library. Settings this client does not implement leave
/// the location to another implementation (see <see cref="ResolveAsync"/>).
/// </summary>
internal sealed partial record S3Settings(
    string BucketEndpoint, string Region, CredentialSource<AwsCredential>? Credential, S3Headers? Headers = null, HttpOptions? Http = null,
    bool? UnsignedPayload = null)
{
    /// <summary>Canonical names by every spelling object_store accepts (case ignored).</summary>
    private static readonly FrozenDictionary<string, string> Aliases = ConfigValues.Aliases("aws_",
        ("access_key_id", ["aws_access_key_id", "access_key_id"]),
        ("secret_access_key", ["aws_secret_access_key", "secret_access_key"]),
        ("default_region", ["aws_default_region", "default_region"]),
        ("region", ["aws_region", "region"]),
        ("bucket", ["aws_bucket", "aws_bucket_name", "bucket_name", "bucket"]),
        ("endpoint", ["aws_endpoint_url", "aws_endpoint", "endpoint_url", "endpoint"]),
        ("s3_endpoint", ["aws_endpoint_url_s3"]),
        ("token", ["aws_session_token", "aws_token", "session_token", "token"]),
        ("virtual_hosted_style_request", ["aws_virtual_hosted_style_request", "virtual_hosted_style_request"]),
        ("s3_express", ["aws_s3_express", "s3_express"]),
        ("imdsv1_fallback", ["aws_imdsv1_fallback", "imdsv1_fallback"]),
        ("metadata_endpoint", ["aws_metadata_endpoint", "metadata_endpoint"]),
        ("unsigned_payload", ["aws_unsigned_payload", "unsigned_payload"]),
        ("checksum", ["aws_checksum_algorithm", "checksum_algorithm"]),
        ("container_credentials_relative_uri", ["aws_container_credentials_relative_uri", "container_credentials_relative_uri"]),
        ("container_credentials_full_uri", ["aws_container_credentials_full_uri", "container_credentials_full_uri"]),
        ("container_authorization_token_file", ["aws_container_authorization_token_file", "container_authorization_token_file"]),
        ("web_identity_token_file", ["aws_web_identity_token_file", "web_identity_token_file"]),
        ("role_arn", ["aws_role_arn", "role_arn"]),
        ("role_session_name", ["aws_role_session_name", "role_session_name"]),
        ("sts_endpoint", ["aws_endpoint_url_sts", "endpoint_url_sts"]),
        ("skip_signature", ["aws_skip_signature", "skip_signature"]),
        ("copy_if_not_exists", ["aws_copy_if_not_exists", "copy_if_not_exists"]),
        ("conditional_put", ["aws_conditional_put", "conditional_put"]),
        ("disable_tagging", ["aws_disable_tagging", "disable_tagging"]),
        ("request_payer", ["aws_request_payer", "request_payer"]),
        ("allow_http", ["aws_allow_http"]),
        ("sse", ["aws_server_side_encryption", "server_side_encryption"]),
        ("sse_kms_key_id", ["aws_sse_kms_key_id", "sse_kms_key_id"]),
        ("sse_bucket_key_enabled", ["aws_sse_bucket_key_enabled", "sse_bucket_key_enabled"]),
        ("sse_customer_key", ["aws_sse_customer_key_base64", "sse_customer_key_base64"]));

    // Keys that change nothing for the requests this client makes (unsigned_payload: read below).
    private static readonly FrozenSet<string> Ignored = FrozenSet.ToFrozenSet(
        [.. ConfigValues.HarmlessClientKeys, "bucket", "unsigned_payload", "copy_if_not_exists", "disable_tagging"]);

    // Keys that choose and configure where credentials come from.
    private static readonly FrozenSet<string> CredentialKeys = FrozenSet.ToFrozenSet(
    [
        "access_key_id", "secret_access_key", "token", "skip_signature", "web_identity_token_file", "role_arn",
        "role_session_name", "sts_endpoint", "container_credentials_relative_uri", "container_credentials_full_uri",
        "container_authorization_token_file", "metadata_endpoint", "imdsv1_fallback",
    ]);

    /// <summary>Finds a bucket's region (null: unknown), asynchronously or (false) on the calling thread.</summary>
    internal delegate ValueTask<string?> RegionLookup(string bucket, HttpOptions http, bool async, CancellationToken cancellationToken);

    /// <summary>
    /// The settings for bucket <paramref name="bucket"/>, or null with the reason when they need something this
    /// client does not implement (S3 Express, https:// proxies, checksums, conditional puts other than ETags, ...).
    /// </summary>
    /// <param name="bucket">The bucket.</param>
    /// <param name="options">Explicit configuration keys.</param>
    /// <param name="environment">Environment variables (the process environment in production).</param>
    /// <param name="awsConfigFile">The text of <c>~/.aws/config</c>, if there is one.</param>
    /// <param name="lookupRegion">
    /// Finds a bucket's region when nothing names one and no endpoint is given (null: the location is not served).
    /// </param>
    /// <param name="awsCredentialsFile">The text of <c>~/.aws/credentials</c>, if there is one.</param>
    /// <param name="retry">Retry settings for fetching temporary credentials.</param>
    /// <param name="async">Whether the region is looked up asynchronously (false: on the calling thread).</param>
    /// <param name="cancellationToken">Cancels the lookup.</param>
    internal static async ValueTask<(S3Settings? Settings, string? Reason)> ResolveAsync(
        string bucket, IReadOnlyDictionary<string, string> options, IReadOnlyDictionary<string, string> environment, string? awsConfigFile,
        RegionLookup? lookupRegion, string? awsCredentialsFile, RetrySettings? retry, bool async, CancellationToken cancellationToken)
    {
        if (Merge(options, environment, awsCredentialsFile, out string? reason) is not { } config) return (null, reason);
        string? region = config.Region(awsConfigFile);
        if (region is null && lookupRegion is not null) region = await lookupRegion(bucket, config.Http, async, cancellationToken).ConfigureAwait(false);
        if (region is null) return (null, "no region is given (aws_region or AWS_REGION) and the bucket's region could not be looked up");
        return (Of(bucket, region, config, retry ?? RetrySettings.Default, out reason), reason);
    }

    /// <summary><see cref="ResolveAsync"/>, blocking.</summary>
    internal static S3Settings? Resolve(
        string bucket, IReadOnlyDictionary<string, string> options, IReadOnlyDictionary<string, string> environment,
        string? awsConfigFile, out string? reason, RegionLookup? lookupRegion = null, string? awsCredentialsFile = null, RetrySettings? retry = null)
    {
        (S3Settings? settings, reason) = DualMode.Sync(
            ResolveAsync(bucket, options, environment, awsConfigFile, lookupRegion, awsCredentialsFile, retry, async: false, default));
        return settings;
    }

    /// <summary>
    /// The credentials the environment and <c>~/.aws/credentials</c> give a client without settings of its own, for
    /// requests in <paramref name="region"/> (to any service). Null: requests go unsigned, or with a reason, the
    /// environment's settings are not usable.
    /// </summary>
    internal static CredentialSource<AwsCredential>? EnvironmentCredentials(
        string region, IReadOnlyDictionary<string, string> environment, string? awsCredentialsFile, out string? reason) =>
        Merge(FrozenDictionary<string, string>.Empty, environment, awsCredentialsFile, out reason) is { } config
            ? Credentials(config, region, RetrySettings.Default, out reason)
            : null;

    /// <summary>
    /// A configuration by canonical keys: the environment first, then the engine's reading of <c>~/.aws/credentials</c>
    /// (keys the environment lacks), explicit keys over both.
    /// </summary>
    /// <param name="Explicit">The explicit keys alone.</param>
    /// <param name="Environment">The environment's keys alone.</param>
    /// <param name="All">The keys of all sources.</param>
    /// <param name="Http">The connection options among them.</param>
    private sealed record Configuration(
        Dictionary<string, string> Explicit, Dictionary<string, string> Environment, Dictionary<string, string> All, HttpOptions Http)
    {
        public string? Value(string key) => All.GetValueOrDefault(key);

        public bool IsTrue(string key) => ConfigValues.IsTrue(Value(key));

        public string? Endpoint => Value("s3_endpoint") ?? Value("endpoint");

        /// <summary>
        /// The region the configuration names, null for none: a default region never replaces a region set before it, the
        /// config file (its text) fills in after the environment, and an endpoint without a region means <c>us-east-1</c>.
        /// </summary>
        public string? Region(string? awsConfigFile) =>
            Explicit.GetValueOrDefault("region")
            ?? Environment.GetValueOrDefault("region")
            ?? Environment.GetValueOrDefault("default_region")
            ?? (awsConfigFile is not null && RegionEntry().Match(awsConfigFile) is { Success: true } match ? match.Groups[1].Value : null)
            ?? Explicit.GetValueOrDefault("default_region")
            ?? (Endpoint is null ? null : "us-east-1");
    }

    /// <summary>The configuration of all sources, or null with the reason when a setting is not served or not readable.</summary>
    private static Configuration? Merge(
        IReadOnlyDictionary<string, string> options, IReadOnlyDictionary<string, string> environment, string? awsCredentialsFile, out string? reason)
    {
        var fromEnvironment = new Dictionary<string, string>(StringComparer.Ordinal);
        ConfigValues.Add(fromEnvironment, environment, Aliases, "AWS_");
        var explicitKeys = new Dictionary<string, string>(StringComparer.Ordinal);
        ConfigValues.Add(explicitKeys, options, Aliases);
        var config = new Dictionary<string, string>(fromEnvironment, StringComparer.Ordinal);
        foreach (var (key, value) in CredentialsFile(awsCredentialsFile, fromEnvironment)) config[key] = value;
        foreach (var (key, value) in explicitKeys) config[key] = value;

        if (ConfigValues.FirstUnserved(config, Served) is { } unserved)
        {
            reason = $"the setting '{unserved}' is not supported by the managed S3 client";
            return null;
        }
        string[] flags = ["skip_signature", "imdsv1_fallback", "unsigned_payload", "virtual_hosted_style_request"];
        foreach (string flag in flags)
        {
            if (config.TryGetValue(flag, out string? text) && ConfigValues.Bool(text) is null)
            {
                reason = $"the setting '{flag}' is not a boolean";
                return null;
            }
        }
        return HttpOptions.From(config, out reason) is { } http ? new Configuration(explicitKeys, fromEnvironment, config, http) : null;

        static bool Served(string key, string value) => key switch
        {
            "region" or "default_region" or "endpoint" or "s3_endpoint" or "virtual_hosted_style_request" or "request_payer"
                or "sse" or "sse_kms_key_id" or "sse_bucket_key_enabled" or "sse_customer_key" => true,
            "s3_express" => ConfigValues.IsFalse(value),
            "conditional_put" => value.Equals("etag", StringComparison.OrdinalIgnoreCase),
            _ => Ignored.Contains(key) || CredentialKeys.Contains(key) || HttpOptions.Keys.Contains(key),
        };
    }

    /// <summary>The settings of a bucket in <paramref name="region"/>, or null with the reason.</summary>
    private static S3Settings? Of(string bucket, string region, Configuration config, RetrySettings retry, out string? reason)
    {
        CredentialSource<AwsCredential>? credential = Credentials(config, region, retry, out reason);
        if (reason is not null) return null;
        if (S3Headers.From(config.All, out reason) is not { } headers) return null;

        string bucketEndpoint = (config.Endpoint, config.IsTrue("virtual_hosted_style_request")) switch
        {
            ({ } e, true) => e,
            ({ } e, false) => e.TrimEnd('/') + "/" + bucket,
            (null, true) => $"https://{bucket}.s3.{region}.amazonaws.com",
            (null, false) => $"https://s3.{region}.amazonaws.com/{bucket}",
        };
        // Uploaded data unsigned: as the key says, else over HTTPS only (object_store's default is never; the AWS SDKs'
        // is over HTTPS).
        bool? unsigned = config.Value("unsigned_payload") is { } text ? ConfigValues.Bool(text) : null;
        return new S3Settings(bucketEndpoint, region, credential, headers, config.Http, unsigned);
    }

    /// <summary>
    /// The keys the engine takes from <c>~/.aws/credentials</c>: access key, secret and token in this order, each
    /// the first match anywhere in the file, unless the environment has it; the first one missing ends the reading.
    /// </summary>
    internal static Dictionary<string, string> CredentialsFile(string? text, IReadOnlyDictionary<string, string> fromEnvironment)
    {
        var found = new Dictionary<string, string>(StringComparer.Ordinal);
        (string Key, Regex Entry)[] entries =
            [("access_key_id", AccessKeyEntry()), ("secret_access_key", SecretEntry()), ("token", TokenEntry())];
        if (text is null || entries.All(e => fromEnvironment.ContainsKey(e.Key))) return found;
        foreach (var (key, entry) in entries)
        {
            if (fromEnvironment.ContainsKey(key)) continue;
            Match match = entry.Match(text);
            if (!match.Success) break;
            found[key] = match.Groups[1].Value;
        }
        return found;
    }

    [GeneratedRegex(@"region\s*=\s*([^\r\n]*)")]
    private static partial Regex RegionEntry();

    [GeneratedRegex(@"aws_access_key_id\s*=\s*([^\r\n]*)")]
    private static partial Regex AccessKeyEntry();

    [GeneratedRegex(@"aws_secret_access_key\s*=\s*([^\r\n]*)")]
    private static partial Regex SecretEntry();

    [GeneratedRegex(@"aws_session_token\s*=\s*([^\r\n]*)")]
    private static partial Regex TokenEntry();

    /// <summary>
    /// The credentials, chosen as the object_store library chooses them: static keys; a web identity token with a
    /// role; an ECS task's relative URI; a full URI with a token file (EKS Pod Identity); else the instance
    /// metadata service. Null with no reason: unsigned requests.
    /// </summary>
    private static CredentialSource<AwsCredential>? Credentials(
        Configuration config, string region, RetrySettings retry, out string? reason)
    {
        reason = null;
        HttpOptions http = config.Http;
        bool hasKey = config.All.ContainsKey("access_key_id"), hasSecret = config.All.ContainsKey("secret_access_key");
        if (hasKey != hasSecret)
        {
            reason = hasKey ? "an access key is given without its secret (aws_secret_access_key)" : "a secret is given without its access key (aws_access_key_id)";
            return null;
        }
        if (config.IsTrue("skip_signature")) return null;

        if (hasKey)
        {
            string? token = config.Value("token") is { Length: > 0 } t ? t : null;
            return new StaticCredential<AwsCredential>(new AwsCredential(config.Value("access_key_id")!, config.Value("secret_access_key")!, token));
        }
        if (config.Value("web_identity_token_file") is { } tokenFile && config.Value("role_arn") is { } roleArn)
        {
            string session = config.Value("role_session_name") ?? "WebIdentitySession";
            string sts = config.Value("sts_endpoint") ?? $"https://sts.{region}.amazonaws.com";
            return SharedCredentials<AwsCredential>.Get(["web", tokenFile, roleArn, session, sts, http.Key],
                () => AwsCredentialSources.WebIdentity(tokenFile, roleArn, session, sts, retry, http: http));
        }
        if (config.Value("container_credentials_relative_uri") is { } relative)
        {
            string url = AwsCredentialSources.TaskEndpoint + relative;
            return SharedCredentials<AwsCredential>.Get(["task", url, http.Key], () => AwsCredentialSources.Task(url, retry, http: http));
        }
        if (config.Value("container_credentials_full_uri") is { } full && config.Value("container_authorization_token_file") is { } podToken)
            return SharedCredentials<AwsCredential>.Get(["pod", full, podToken, http.Key], () => AwsCredentialSources.Pod(full, podToken, retry, http: http));
        string metadata = config.Value("metadata_endpoint") ?? AwsCredentialSources.DefaultMetadataEndpoint;
        bool v1 = config.IsTrue("imdsv1_fallback");
        return SharedCredentials<AwsCredential>.Get(["instance", metadata, v1 ? "v1" : "v2", http.Key],
            () => AwsCredentialSources.Instance(metadata, v1, retry, http: http));
    }
}
