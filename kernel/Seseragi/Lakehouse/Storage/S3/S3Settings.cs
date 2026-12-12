using System.Text.RegularExpressions;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Storage.Http;

namespace Kaminari.Seseragi.Lakehouse.Storage.S3;

/// <summary>
/// The S3 settings of a set of configuration keys, read as the widely used Rust <c>object_store</c> reads them (same
/// key names and aliases, case-insensitive, <c>AWS_*</c> environment variables below explicit keys), so one set of
/// keys means the same here as in an engine built on that library. Settings this client does not implement leave
/// the location to another implementation (see <see cref="Resolve"/>).
/// </summary>
internal sealed record S3Settings(
    string BucketEndpoint, string Region, CredentialSource<AwsCredential>? Credential, S3Headers? Headers = null, HttpOptions? Http = null,
    bool? UnsignedPayload = null)
{
    /// <summary>Canonical names by every spelling object_store accepts (after lower-casing).</summary>
    private static readonly Dictionary<string, string> Aliases = BuildAliases();

    // Keys that change nothing for the requests this client makes.
    private static readonly HashSet<string> Ignored =
    [
.. ConfigValues.HarmlessClientKeys,         "bucket", "unsigned_payload", "copy_if_not_exists", "disable_tagging", // unsigned_payload: read below
    ];

    // Keys that choose and configure where credentials come from.
    private static readonly HashSet<string> CredentialKeys =
    [
        "access_key_id", "secret_access_key", "token", "skip_signature", "web_identity_token_file", "role_arn",
        "role_session_name", "sts_endpoint", "container_credentials_relative_uri", "container_credentials_full_uri",
        "container_authorization_token_file", "metadata_endpoint", "imdsv1_fallback",
    ];

    private static Dictionary<string, string> BuildAliases()
    {
        var map = new Dictionary<string, string>(StringComparer.Ordinal);
        void Add(string canonical, params string[] names)
        {
            foreach (string name in names) map[name] = canonical;
        }
        Add("access_key_id", "aws_access_key_id", "access_key_id");
        Add("secret_access_key", "aws_secret_access_key", "secret_access_key");
        Add("default_region", "aws_default_region", "default_region");
        Add("region", "aws_region", "region");
        Add("bucket", "aws_bucket", "aws_bucket_name", "bucket_name", "bucket");
        Add("endpoint", "aws_endpoint_url", "aws_endpoint", "endpoint_url", "endpoint");
        Add("s3_endpoint", "aws_endpoint_url_s3");
        Add("token", "aws_session_token", "aws_token", "session_token", "token");
        Add("virtual_hosted_style_request", "aws_virtual_hosted_style_request", "virtual_hosted_style_request");
        Add("s3_express", "aws_s3_express", "s3_express");
        Add("imdsv1_fallback", "aws_imdsv1_fallback", "imdsv1_fallback");
        Add("metadata_endpoint", "aws_metadata_endpoint", "metadata_endpoint");
        Add("unsigned_payload", "aws_unsigned_payload", "unsigned_payload");
        Add("checksum", "aws_checksum_algorithm", "checksum_algorithm");
        Add("container_credentials_relative_uri", "aws_container_credentials_relative_uri", "container_credentials_relative_uri");
        Add("container_credentials_full_uri", "aws_container_credentials_full_uri", "container_credentials_full_uri");
        Add("container_authorization_token_file", "aws_container_authorization_token_file", "container_authorization_token_file");
        Add("web_identity_token_file", "aws_web_identity_token_file", "web_identity_token_file");
        Add("role_arn", "aws_role_arn", "role_arn");
        Add("role_session_name", "aws_role_session_name", "role_session_name");
        Add("sts_endpoint", "aws_endpoint_url_sts", "endpoint_url_sts");
        Add("skip_signature", "aws_skip_signature", "skip_signature");
        Add("copy_if_not_exists", "aws_copy_if_not_exists", "copy_if_not_exists");
        Add("conditional_put", "aws_conditional_put", "conditional_put");
        Add("disable_tagging", "aws_disable_tagging", "disable_tagging");
        Add("request_payer", "aws_request_payer", "request_payer");
        Add("allow_http", "aws_allow_http");
        Add("sse", "aws_server_side_encryption", "server_side_encryption");
        Add("sse_kms_key_id", "aws_sse_kms_key_id", "sse_kms_key_id");
        Add("sse_bucket_key_enabled", "aws_sse_bucket_key_enabled", "sse_bucket_key_enabled");
        Add("sse_customer_key", "aws_sse_customer_key_base64", "sse_customer_key_base64");
        foreach (string client in ConfigValues.ClientKeys)
        {
            map.TryAdd(client, client);
            map.TryAdd("aws_" + client, client);
        }
        return map;
    }

    /// <summary>The canonical S3 key of a configuration key, or null when object_store would ignore it.</summary>
    internal static string? Canonical(string key) => Aliases.GetValueOrDefault(key.ToLowerInvariant());

    /// <summary>
    /// The settings for bucket <paramref name="bucket"/>, or null with the reason when they need something this
    /// client does not implement (S3 Express, https:// proxies, checksums, conditional puts other than ETags, ...).
    /// </summary>
    /// <param name="bucket">The bucket.</param>
    /// <param name="options">Explicit configuration keys.</param>
    /// <param name="environment">Environment variables (the process environment in production).</param>
    /// <param name="awsConfigFile">The text of <c>~/.aws/config</c>, if there is one.</param>
    /// <param name="reason">Why the settings cannot be served, when null is returned.</param>
    /// <param name="lookupRegion">
    /// Finds a bucket's region when nothing names one and no endpoint is given (null: the location is not served).
    /// </param>
    /// <param name="awsCredentialsFile">The text of <c>~/.aws/credentials</c>, if there is one.</param>
    /// <param name="retry">Retry settings for fetching temporary credentials.</param>
    internal static S3Settings? Resolve(
        string bucket, IReadOnlyDictionary<string, string> options, IReadOnlyDictionary<string, string> environment,
        string? awsConfigFile, out string? reason, Func<string, HttpOptions, string?>? lookupRegion = null,
        string? awsCredentialsFile = null, RetrySettings? retry = null)
    {
        // The environment first, then the engine's reading of ~/.aws/credentials (keys the environment lacks),
        // explicit keys over both.
        var fromEnvironment = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (name, value) in environment)
            if (name.StartsWith("AWS_", StringComparison.Ordinal) && Canonical(name) is { } key) fromEnvironment[key] = value;
        var explicitKeys = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (name, value) in options)
            if (Canonical(name) is { } key) explicitKeys[key] = value;
        var config = new Dictionary<string, string>(fromEnvironment, StringComparer.Ordinal);
        foreach (var (key, value) in CredentialsFile(awsCredentialsFile, fromEnvironment)) config[key] = value;
        foreach (var (key, value) in explicitKeys) config[key] = value;

        foreach (var (key, value) in config)
        {
            if (Ignored.Contains(key) || CredentialKeys.Contains(key) || key is "region" or "default_region" or "endpoint"
                or "s3_endpoint" or "virtual_hosted_style_request")
                continue;
            if (key is "request_payer" or "sse" or "sse_kms_key_id" or "sse_bucket_key_enabled" or "sse_customer_key"
                || HttpOptions.Keys.Contains(key))
                continue;
            bool harmless = key switch
            {
                "s3_express" => IsFalse(value),
                "conditional_put" => value.Equals("etag", StringComparison.OrdinalIgnoreCase),
                _ => false,
            };
            if (!harmless)
            {
                reason = $"the setting '{key}' is not supported by the managed S3 client";
                return null;
            }
        }
        string[] flags = ["skip_signature", "imdsv1_fallback", "unsigned_payload"];
        foreach (string flag in flags)
        {
            if (config.TryGetValue(flag, out string? text) && ConfigValues.Bool(text) is null)
            {
                reason = $"the setting '{flag}' is not a boolean";
                return null;
            }
        }

        if (HttpOptions.From(config, out reason) is not { } http) return null;

        string? endpoint = config.GetValueOrDefault("s3_endpoint") ?? config.GetValueOrDefault("endpoint");
        // A default region never replaces a region set before it; the config file fills in after the environment.
        string? region = explicitKeys.GetValueOrDefault("region")
            ?? fromEnvironment.GetValueOrDefault("region")
            ?? fromEnvironment.GetValueOrDefault("default_region");
        if (region is null && awsConfigFile is not null)
        {
            Match match = Regex.Match(awsConfigFile, @"region\s*=\s*([^\r\n]*)");
            if (match.Success) region = match.Groups[1].Value;
        }
        region ??= explicitKeys.GetValueOrDefault("default_region");
        if (region is null)
        {
            if (endpoint is null)
            {
                region = lookupRegion?.Invoke(bucket, http);
                if (region is null)
                {
                    reason = "no region is given (aws_region or AWS_REGION) and the bucket's region could not be looked up";
                    return null;
                }
            }
            else
            {
                region = "us-east-1";
            }
        }

        CredentialSource<AwsCredential>? credential = Credentials(config, region, retry ?? RetrySettings.Default, http, out reason);
        if (reason is not null) return null;
        if (S3Headers.From(config, out reason) is not { } headers) return null;

        bool virtualHosted = config.TryGetValue("virtual_hosted_style_request", out string? hosted) && IsTrue(hosted);
        string bucketEndpoint = (endpoint, virtualHosted) switch
        {
            ({ } e, true) => e,
            ({ } e, false) => e.TrimEnd('/') + "/" + bucket,
            (null, true) => $"https://{bucket}.s3.{region}.amazonaws.com",
            (null, false) => $"https://s3.{region}.amazonaws.com/{bucket}",
        };
        // Uploaded data unsigned: as the key says, else over HTTPS only (object_store's default is never; the AWS SDKs'
        // is over HTTPS).
        bool? unsigned = config.TryGetValue("unsigned_payload", out string? unsignedText) ? ConfigValues.Bool(unsignedText) : null;
        return new S3Settings(bucketEndpoint, region, credential, headers, http, unsigned);
    }

    /// <summary>
    /// The keys the engine takes from <c>~/.aws/credentials</c>: access key, secret and token in this order, each
    /// the first match anywhere in the file, unless the environment has it; the first one missing ends the reading.
    /// </summary>
    internal static Dictionary<string, string> CredentialsFile(string? text, IReadOnlyDictionary<string, string> fromEnvironment)
    {
        var found = new Dictionary<string, string>(StringComparer.Ordinal);
        (string Key, string Pattern)[] entries =
        [
            ("access_key_id", @"aws_access_key_id\s*=\s*([^\r\n]*)"),
            ("secret_access_key", @"aws_secret_access_key\s*=\s*([^\r\n]*)"),
            ("token", @"aws_session_token\s*=\s*([^\r\n]*)"),
        ];
        if (text is null || entries.All(e => fromEnvironment.ContainsKey(e.Key))) return found;
        foreach (var (key, pattern) in entries)
        {
            if (fromEnvironment.ContainsKey(key)) continue;
            Match match = Regex.Match(text, pattern);
            if (!match.Success) break;
            found[key] = match.Groups[1].Value;
        }
        return found;
    }

    /// <summary>
    /// The credentials, chosen as the object_store library chooses them: static keys; a web identity token with a
    /// role; an ECS task's relative URI; a full URI with a token file (EKS Pod Identity); else the instance
    /// metadata service. Null with no reason: unsigned requests.
    /// </summary>
    private static CredentialSource<AwsCredential>? Credentials(
        Dictionary<string, string> config, string region, RetrySettings retry, HttpOptions http, out string? reason)
    {
        reason = null;
        string? Value(string key) => config.GetValueOrDefault(key);
        bool hasKey = config.ContainsKey("access_key_id"), hasSecret = config.ContainsKey("secret_access_key");
        if (hasKey != hasSecret)
        {
            reason = hasKey ? "an access key is given without its secret (aws_secret_access_key)" : "a secret is given without its access key (aws_access_key_id)";
            return null;
        }
        if (IsTrue(Value("skip_signature") ?? "false")) return null;

        if (hasKey)
        {
            string? token = Value("token") is { Length: > 0 } t ? t : null;
            return new StaticCredential<AwsCredential>(new AwsCredential(Value("access_key_id")!, Value("secret_access_key")!, token));
        }
        if (Value("web_identity_token_file") is { } tokenFile && Value("role_arn") is { } roleArn)
        {
            string session = Value("role_session_name") ?? "WebIdentitySession";
            string sts = Value("sts_endpoint") ?? $"https://sts.{region}.amazonaws.com";
            return AwsCredentialSources.Shared(["web", tokenFile, roleArn, session, sts, http.Key],
                () => AwsCredentialSources.WebIdentity(tokenFile, roleArn, session, sts, retry, http: http));
        }
        if (Value("container_credentials_relative_uri") is { } relative)
        {
            string url = AwsCredentialSources.TaskEndpoint + relative;
            return AwsCredentialSources.Shared(["task", url, http.Key], () => AwsCredentialSources.Task(url, retry, http: http));
        }
        if (Value("container_credentials_full_uri") is { } full && Value("container_authorization_token_file") is { } podToken)
            return AwsCredentialSources.Shared(["pod", full, podToken, http.Key], () => AwsCredentialSources.Pod(full, podToken, retry, http: http));
        string metadata = Value("metadata_endpoint") ?? AwsCredentialSources.DefaultMetadataEndpoint;
        bool v1 = IsTrue(Value("imdsv1_fallback") ?? "false");
        return AwsCredentialSources.Shared(["instance", metadata, v1 ? "v1" : "v2", http.Key],
            () => AwsCredentialSources.Instance(metadata, v1, retry, http: http));
    }

    private static bool IsTrue(string value) => ConfigValues.IsTrue(value);

    private static bool IsFalse(string value) => ConfigValues.IsFalse(value);
}
