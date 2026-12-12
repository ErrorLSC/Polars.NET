using System.Collections.Frozen;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Catalog.Http;
using Kaminari.Seseragi.Lakehouse.Storage;
using Kaminari.Seseragi.Lakehouse.Storage.S3;

namespace Kaminari.Seseragi.Lakehouse.Catalog.IcebergRest;

/// <summary>
/// AWS Signature Version 4 for the requests of an Iceberg REST catalog served by AWS (Glue's Iceberg endpoint, S3
/// Tables, an API Gateway), as pyiceberg's SigV4Adapter signs them with botocore's <c>SigV4Auth</c>: every header but
/// those botocore leaves out (<c>user-agent</c>, <c>expect</c>, <c>transfer-encoding</c>, <c>x-amzn-trace-id</c>), with
/// <c>host</c>, <c>x-amz-date</c>, <c>x-amz-content-sha256</c> (the body's hash, as Iceberg's Java signer sends it) and
/// <c>x-amz-security-token</c> for temporary credentials; the path encoded once more (SigV4 for services other than
/// S3); the query's parameters decoded, encoded and sorted.
/// </summary>
/// <param name="region">The region to sign for.</param>
/// <param name="service">The signing name, as the service's documentation names it (<c>execute-api</c>, API Gateway's,
/// as Iceberg's clients default to).</param>
/// <param name="credentials">The AWS credentials, fetched again as they expire.</param>
/// <param name="clock">The current time (tests fix it).</param>
internal sealed class RestSigV4Auth(string region, string service, CredentialSource<AwsCredential> credentials, Func<DateTimeOffset>? clock = null)
    : ICatalogAuth
{
    /// <summary>The signing name Iceberg's clients use when none is given (pyiceberg, Java 1.12's RESTSigV4AuthSession).</summary>
    public const string DefaultService = "execute-api";

    /// <summary>Headers botocore does not sign.</summary>
    private static readonly FrozenSet<string> Unsigned = FrozenSet.ToFrozenSet(
        ["user-agent", "expect", "transfer-encoding", "x-amzn-trace-id", "authorization"], StringComparer.Ordinal);

    /// <summary>
    /// Signing with the AWS credentials the S3 clients would use without settings: the environment
    /// (<c>AWS_ACCESS_KEY_ID</c>, …), <c>~/.aws</c>, a web identity, a container's or the instance's credentials.
    /// </summary>
    /// <exception cref="ArgumentException">The environment's AWS settings are not usable (as for an S3 store).</exception>
    public static RestSigV4Auth FromEnvironment(string region, string service) =>
        From(region, service, CloudStorage.ProcessEnvironment(), CloudStorage.AwsFile("config"), CloudStorage.AwsFile("credentials"));

    /// <summary>As <see cref="FromEnvironment"/>, from the given environment variables and <c>~/.aws</c> files (tests).</summary>
    internal static RestSigV4Auth From(string region, string service, IReadOnlyDictionary<string, string> environment, string? awsConfig, string? awsCredentials)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(region);
        ArgumentException.ThrowIfNullOrWhiteSpace(service);
        // A bucket and an endpoint the settings need and the signer does not use: no region lookup is made.
        var options = new Dictionary<string, string>(StringComparer.Ordinal) { [StorageOptionKeys.AwsRegion] = region, [StorageOptionKeys.AwsEndpoint] = "https://signing.invalid" };
        S3Settings settings = S3Settings.Resolve("iceberg-rest", options, environment, awsConfig, out string? reason, awsCredentialsFile: awsCredentials)
                              ?? throw new ArgumentException($"The AWS settings of this environment cannot sign catalog requests: {reason}.");
        return new RestSigV4Auth(region, service, settings.Credential
            ?? throw new ArgumentException("The AWS settings of this environment skip signing (AWS_SKIP_SIGNATURE), so they cannot sign catalog requests."));
    }

    /// <inheritdoc/>
    /// <remarks>The credentials are fetched (or renewed) here, in the mode of the request; signing then finds them held.</remarks>
    public async ValueTask PrepareAsync(bool async, CancellationToken cancellationToken)
    {
        try
        {
            await credentials.GetAsync(async, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            throw NoCredentials(e);
        }
    }

    private static CatalogAuthorizationException NoCredentials(Exception e) => new(
        "No AWS credentials to sign the catalog's requests with (looked for in AWS_ACCESS_KEY_ID and the other AWS_* variables, "
        + $"~/.aws, a web identity, a container's and the instance's credentials): {e.Message}", e);

    /// <inheritdoc/>
    public void Authorize(HttpRequestMessage request, ReadOnlySpan<byte> body)
    {
        DateTimeOffset time = (clock ?? (() => DateTimeOffset.UtcNow))();
        AwsCredential credential;
        try
        {
            credential = credentials.Get();
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            // Not a network failure of the catalog's request: told as what it is, and not retried as one.
            throw NoCredentials(e);
        }
        string payloadHash = body.IsEmpty ? SigV4.EmptyPayloadHash : SigV4.Hash(body);
        Uri uri = request.RequestUri!;

        request.Headers.Remove("X-Amz-Date");
        request.Headers.Remove("X-Amz-Content-SHA256");
        request.Headers.Remove("X-Amz-Security-Token");
        request.Headers.TryAddWithoutValidation("X-Amz-Date", SigV4.AmzDate(time));
        request.Headers.TryAddWithoutValidation("X-Amz-Content-SHA256", payloadHash);
        if (credential.Token is { } token) request.Headers.TryAddWithoutValidation("X-Amz-Security-Token", token);

        var signed = new Dictionary<string, string>(StringComparer.Ordinal) { ["host"] = uri.Authority };
        foreach (var (name, values) in request.Headers.NonValidated) Sign(name, string.Join(',', values));
        if (request.Content?.Headers.ContentType is { } contentType) Sign("content-type", contentType.ToString());

        // The path as sent, encoded once more; the query's parameters decoded, then encoded and sorted.
        string path = PercentEncoding.Encode(uri.AbsolutePath.Length == 0 ? "/" : uri.AbsolutePath, encodeSlash: false);
        string query = SigV4.CanonicalQuery(Parameters(uri.Query));
        request.Headers.TryAddWithoutValidation("Authorization",
            SigV4.Authorization(request.Method.Method, path, query, signed, payloadHash, credential, region, service, time));

        void Sign(string name, string value)
        {
            string lower = name.ToLowerInvariant();
            if (!Unsigned.Contains(lower)) signed[lower] = value;
        }
    }

    private static IEnumerable<KeyValuePair<string, string>> Parameters(string query)
    {
        foreach (string pair in query.TrimStart('?').Split('&', StringSplitOptions.RemoveEmptyEntries))
        {
            int equals = pair.IndexOf('=');
            yield return equals < 0
                ? new(Uri.UnescapeDataString(pair), "")
                : new(Uri.UnescapeDataString(pair[..equals]), Uri.UnescapeDataString(pair[(equals + 1)..]));
        }
    }
}
