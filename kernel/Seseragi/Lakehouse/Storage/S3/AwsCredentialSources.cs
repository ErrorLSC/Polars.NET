using System.Globalization;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Xml;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Storage.Http;

namespace Kaminari.Seseragi.Lakehouse.Storage.S3;

/// <summary>
/// Temporary AWS credentials as the object_store library fetches them: from the instance metadata service (EC2),
/// a container credentials endpoint (ECS tasks, EKS Pod Identity) or STS with a web identity token (EKS IRSA).
/// Credentials are fetched when first needed, never when a store is opened.
/// </summary>
internal static class AwsCredentialSources
{
    /// <summary>The instance metadata service's address.</summary>
    internal const string DefaultMetadataEndpoint = "http://169.254.169.254";

    /// <summary>The ECS container credentials host, to which a relative URI is appended.</summary>
    internal const string TaskEndpoint = "http://169.254.170.2";

    private const string CredentialsPath = "latest/meta-data/iam/security-credentials";

    /// <summary>The process-wide source for a configuration (see <see cref="SharedCredentials{T}"/>).</summary>
    public static CachedCredential<AwsCredential> Shared(string[] parts, Func<CachedCredential<AwsCredential>> create) =>
        SharedCredentials<AwsCredential>.Get(parts, create);

    /// <summary>
    /// The instance metadata service: an IMDSv2 session token, then the role and its credentials. With
    /// <paramref name="imdsv1Fallback"/> a refused token request (403) goes on without one (IMDSv1).
    /// </summary>
    public static CachedCredential<AwsCredential> Instance(string endpoint, bool imdsv1Fallback, RetrySettings retry, Func<DateTimeOffset>? clock = null, HttpOptions? http = null)
    {
        endpoint = endpoint.TrimEnd('/');
        return new(async (async, ct) =>
        {
            StoreResponse tokenResponse;
            try
            {
                tokenResponse = await HttpTransport.SendAsync(() =>
                {
                    var request = new HttpRequestMessage(HttpMethod.Put, $"{endpoint}/latest/api/token");
                    request.Headers.TryAddWithoutValidation("X-aws-ec2-metadata-token-ttl-seconds", "600");
                    return request;
                }, retry, alsoRetry: null, metadata: true, http, async, ct).ConfigureAwait(false);
            }
            catch (StorageException e) when (e.Status is null)
            {
                throw new StorageException(
                    $"No AWS credentials are configured, and the instance metadata service at {endpoint} cannot be reached " +
                    $"(not on EC2?): {e.Message}", inner: e);
            }
            using StoreResponse tokenAnswer = tokenResponse;
            string? token = null;
            if (tokenResponse.IsSuccess) token = Encoding.UTF8.GetString(tokenResponse.Body);
            else if (!(imdsv1Fallback && tokenResponse.Status == HttpStatusCode.Forbidden))
                throw Failure(tokenResponse, "get a session token from the instance metadata service");

            HttpRequestMessage Get(string url)
            {
                var request = new HttpRequestMessage(HttpMethod.Get, url);
                if (token is not null) request.Headers.TryAddWithoutValidation("X-aws-ec2-metadata-token", token);
                return request;
            }
            using StoreResponse roleResponse = await HttpTransport.SendAsync(() => Get($"{endpoint}/{CredentialsPath}/"), retry, alsoRetry: null,
                metadata: true, http, async, ct).ConfigureAwait(false);
            if (!roleResponse.IsSuccess) throw Failure(roleResponse, "find the instance's role in the instance metadata service");
            string role = Encoding.UTF8.GetString(roleResponse.Body);
            using StoreResponse credentials = await HttpTransport.SendAsync(() => Get($"{endpoint}/{CredentialsPath}/{role}"), retry, alsoRetry: null,
                metadata: true, http, async, ct).ConfigureAwait(false);
            if (!credentials.IsSuccess) throw Failure(credentials, "get the instance role's credentials");
            return FromJson(credentials.BodyMemory, "the instance metadata service");
        }, clock: clock) { Origin = $"instance metadata {endpoint}" + (imdsv1Fallback ? " (IMDSv1 fallback)" : "") };
    }

    /// <summary>An ECS task role: the credentials endpoint plus the task's relative URI.</summary>
    public static CachedCredential<AwsCredential> Task(string url, RetrySettings retry, Func<DateTimeOffset>? clock = null, HttpOptions? http = null) =>
        new(async (async, ct) =>
        {
            using StoreResponse response = await HttpTransport.SendAsync(() => new HttpRequestMessage(HttpMethod.Get, url), retry, alsoRetry: null,
                metadata: false, http, async, ct).ConfigureAwait(false);
            if (!response.IsSuccess) throw Failure(response, "get the task role's credentials");
            return FromJson(response.BodyMemory, "the container credentials endpoint");
        }, clock: clock) { Origin = $"task role {url}" };

    /// <summary>EKS Pod Identity: the full URI, authorized with the token the file holds (read for every fetch).</summary>
    public static CachedCredential<AwsCredential> Pod(string url, string tokenFile, RetrySettings retry, Func<DateTimeOffset>? clock = null, HttpOptions? http = null) =>
        new(async (async, ct) =>
        {
            string token = ReadTokenFile(tokenFile, "EKS Pod Identity token").TrimEnd('\r', '\n');
            using StoreResponse response = await HttpTransport.SendAsync(() =>
            {
                var request = new HttpRequestMessage(HttpMethod.Get, url);
                request.Headers.TryAddWithoutValidation("Authorization", token);
                return request;
            }, retry, alsoRetry: null, metadata: false, http, async, ct).ConfigureAwait(false);
            if (!response.IsSuccess) throw Failure(response, "get the pod's credentials");
            return FromJson(response.BodyMemory, "the container credentials endpoint");
        }, clock: clock) { Origin = $"pod identity {url}" };

    /// <summary>
    /// STS <c>AssumeRoleWithWebIdentity</c> with the token the file holds (read for every fetch), unsigned.
    /// </summary>
    /// <param name="tokenFile">The web identity token file.</param>
    /// <param name="roleArn">The role to assume.</param>
    /// <param name="sessionName">The role session's name.</param>
    /// <param name="endpoint">The STS endpoint.</param>
    /// <param name="retry">Retry settings.</param>
    /// <param name="allowHttp">Whether an <c>http</c> endpoint is accepted (tests only: the token must not travel in clear).</param>
    /// <param name="clock">The current time.</param>
    /// <param name="http">Connection options.</param>
    public static CachedCredential<AwsCredential> WebIdentity(
        string tokenFile, string roleArn, string sessionName, string endpoint, RetrySettings retry, bool allowHttp = false,
        Func<DateTimeOffset>? clock = null, HttpOptions? http = null) =>
        new(async (async, ct) =>
        {
            if (!allowHttp && !endpoint.StartsWith("https://", StringComparison.OrdinalIgnoreCase))
                throw new StorageException("The STS endpoint for web identity credentials must use https.");
            string token = ReadTokenFile(tokenFile, "web identity token");
            var query = new List<KeyValuePair<string, string>>
            {
                new("Action", "AssumeRoleWithWebIdentity"),
                new("DurationSeconds", "3600"),
                new("RoleArn", roleArn),
                new("RoleSessionName", sessionName),
                new("Version", "2011-06-15"),
                new("WebIdentityToken", token),
            };
            string url = endpoint + (endpoint.Contains('?') ? "&" : "?") + string.Join('&', query.Select(p =>
                PercentEncoding.Encode(p.Key, encodeSlash: true) + "=" + PercentEncoding.Encode(p.Value, encodeSlash: true)));
            using StoreResponse response = await HttpTransport.SendAsync(() => new HttpRequestMessage(HttpMethod.Post, url), retry, alsoRetry: null,
                metadata: false, http, async, ct).ConfigureAwait(false);
            if (!response.IsSuccess) throw Failure(response, "assume the role with the web identity token");
            return FromStsXml(response.OpenBody());
        }, clock: clock) { Origin = $"web identity {roleArn} at {endpoint}" };

    private static string ReadTokenFile(string path, string what)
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

    /// <summary>A refused credential request: its status and what the service said (STS: the error's Code and Message; the metadata services: their text).</summary>
    private static StorageException Failure(StoreResponse response, string what)
    {
        string? said = null;
        try
        {
            string? code = null, message = null;
            using var reader = XmlReader.Create(response.OpenBody(), new XmlReaderSettings { DtdProcessing = DtdProcessing.Prohibit });
            while (!reader.EOF)
            {
                if (reader.NodeType == XmlNodeType.Element && reader.LocalName == "Code") code = reader.ReadElementContentAsString();
                else if (reader.NodeType == XmlNodeType.Element && reader.LocalName == "Message") message = reader.ReadElementContentAsString();
                else reader.Read();
            }
            if (code is not null) said = message is null ? code : $"{code} ({message})";
        }
        catch (XmlException)
        {
            // Not XML: the metadata services answer text.
        }
        said ??= ObjectStoreClient.BodyText(response.Body);
        return new StorageException($"Failed to {what}: HTTP {(int)response.Status}" + (said is null ? "." : $": {said}"), response.Status);
    }

    /// <summary>The credentials of an instance metadata or container credentials answer.</summary>
    internal static Temporary<AwsCredential> FromJson(ReadOnlyMemory<byte> body, string source)
    {
        try
        {
            using var document = JsonDocument.Parse(body);
            JsonElement root = document.RootElement;
            string Text(string name) => root.GetProperty(name).GetString()
                ?? throw new StorageException($"The answer of {source} has no {name}.");
            return new Temporary<AwsCredential>(
                new AwsCredential(Text("AccessKeyId"), Text("SecretAccessKey"), Text("Token")),
                DateTimeOffset.Parse(Text("Expiration"), CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal));
        }
        catch (Exception e) when (e is JsonException or KeyNotFoundException or InvalidOperationException or FormatException)
        {
            throw new StorageException($"The answer of {source} is not valid credentials.", inner: e);
        }
    }

    /// <summary>The credentials of an <c>AssumeRoleWithWebIdentity</c> answer.</summary>
    internal static Temporary<AwsCredential> FromStsXml(Stream xml)
    {
        string? keyId = null, secret = null, token = null, expiration = null;
        try
        {
            using var reader = XmlReader.Create(xml, new XmlReaderSettings { DtdProcessing = DtdProcessing.Prohibit });
            while (!reader.EOF)
            {
                if (reader.NodeType != XmlNodeType.Element)
                {
                    reader.Read();
                    continue;
                }
                switch (reader.LocalName)
                {
                    case "AccessKeyId": keyId = reader.ReadElementContentAsString(); break;
                    case "SecretAccessKey": secret = reader.ReadElementContentAsString(); break;
                    case "SessionToken": token = reader.ReadElementContentAsString(); break;
                    case "Expiration": expiration = reader.ReadElementContentAsString(); break;
                    default: reader.Read(); break;
                }
            }
        }
        catch (XmlException e)
        {
            throw new StorageException("The STS answer is not XML.", inner: e);
        }
        if (keyId is null || secret is null || token is null || expiration is null)
            throw new StorageException("The STS answer holds no credentials.");
        if (!DateTimeOffset.TryParse(expiration, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out DateTimeOffset expires))
            throw new StorageException($"The STS answer's Expiration '{expiration}' is not a time.");
        return new Temporary<AwsCredential>(new AwsCredential(keyId, secret, token), expires);
    }
}
