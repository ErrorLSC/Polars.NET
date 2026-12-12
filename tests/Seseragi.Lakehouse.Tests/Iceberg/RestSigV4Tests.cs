using System.Net.Http.Headers;
using System.Text;
using Kaminari.Seseragi.Lakehouse.Catalog.IcebergRest;
using Kaminari.Seseragi.Lakehouse.Storage;
using Kaminari.Seseragi.Lakehouse.Storage.S3;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// SigV4 of Iceberg REST requests against botocore 1.40's SigV4Auth as pyiceberg's SigV4Adapter signs them: the
/// Authorization headers TestData/sigv4/gen_rest_sigv4.py printed for the same requests, credentials and time.
/// </summary>
public class RestSigV4Tests
{
    private static readonly DateTimeOffset Time = new(2026, 11, 29, 12, 34, 56, TimeSpan.Zero);

    private static readonly UriCreationOptions AsWritten = new() { DangerousDisablePathAndQueryCanonicalization = true };

    /// <summary>A request as the catalog transport builds it, signed.</summary>
    private static string Sign(string method, string url, (string Name, string Value)[] headers, string body, string service, string region, string? token)
    {
        using var request = new HttpRequestMessage(new HttpMethod(method), new Uri(url, AsWritten));
        request.Headers.UserAgent.ParseAdd("Kaminari-Seseragi"); // not signed, as botocore leaves it out
        request.Headers.Accept.ParseAdd("application/json");
        foreach (var (name, value) in headers) request.Headers.TryAddWithoutValidation(name, value);
        byte[] bytes = Encoding.UTF8.GetBytes(body);
        if (bytes.Length > 0)
        {
            request.Content = new ReadOnlyMemoryContent(bytes);
            request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json") { CharSet = "utf-8" };
        }
        var credential = new StaticCredential<AwsCredential>(new AwsCredential("AKIDEXAMPLE", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", token));
        new RestSigV4Auth(region, service, credential, () => Time).Authorize(request, bytes);
        return Assert.Single(request.Headers.GetValues("Authorization"));
    }

    [Fact]
    public void A_get_with_a_query_is_signed_as_botocore_signs_it() =>
        Assert.Equal(
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20261129/us-east-1/glue/aws4_request, SignedHeaders=accept;host;x-amz-content-sha256;x-amz-date, "
            + "Signature=a4c6153261489ccdbc0291a707b089a9bdfb27fbbd723c770e162b673a13e9ce",
            Sign("GET", "https://glue.us-east-1.amazonaws.com/iceberg/v1/config?warehouse=s3%3A%2F%2Fwh%2Fa%20b", [], "", "glue", "us-east-1", null));

    [Fact]
    public void A_post_with_a_body_a_session_token_and_a_port_is_signed_as_botocore_signs_it() =>
        Assert.Equal(
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20261129/eu-west-1/execute-api/aws4_request, "
            + "SignedHeaders=accept;content-type;host;idempotency-key;x-amz-content-sha256;x-amz-date;x-amz-security-token, "
            + "Signature=8006d212a9a75840a5dbf004609c3179bbd7ad9effbe92209cc7b0d1266190aa",
            Sign("POST", "http://rest.test:8181/v1/namespaces", [("Idempotency-Key", "0190f1e2-79b0-7cc3-98c4-dc0c0c07398f")],
                """{"namespace":["sales","eu"],"properties":{"owner":"x"}}""", "execute-api", "eu-west-1", "SESSIONTOKEN/abc+def="));

    [Fact]
    public void An_escaped_path_is_encoded_again_and_the_query_sorted_as_botocore_does() =>
        Assert.Equal(
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20261129/us-west-2/s3tables/aws4_request, SignedHeaders=accept;host;x-amz-content-sha256;x-amz-date, "
            + "Signature=c40a48494ebb9eb1613a15de204d4ee79d6fed77f5fbd808f3cdf9dff99ff648",
            Sign("GET", "https://rest.example.com/v1/cat%2Fone/namespaces/a%1Fb/tables?pageToken=p%2F2&parent=x%1Fy&a=%7E", [], "", "s3tables", "us-west-2", null));

    [Fact]
    public void A_delete_with_extra_headers_and_a_token_is_signed_as_botocore_signs_it() =>
        Assert.Equal(
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20261129/ap-northeast-1/glue/aws4_request, "
            + "SignedHeaders=accept;host;x-amz-content-sha256;x-amz-date;x-amz-security-token;x-iceberg-access-delegation, "
            + "Signature=34f0dcd5956fd99d6b6175a0d0e3494d830fda40cfead89428e952918917b644",
            Sign("DELETE", "https://rest.example.com/v1/namespaces/sales/tables/t%20u?purgeRequested=true",
                [("X-Iceberg-Access-Delegation", "vended-credentials")], "", "glue", "ap-northeast-1", "T"));

    [Fact]
    public void A_retry_is_signed_afresh_without_doubled_headers()
    {
        using var request = new HttpRequestMessage(HttpMethod.Get, new Uri("https://rest.example.com/v1/config", AsWritten));
        var credential = new StaticCredential<AwsCredential>(new AwsCredential("AKIDEXAMPLE", "secret", "T"));
        var auth = new RestSigV4Auth("us-east-1", RestSigV4Auth.DefaultService, credential, () => Time);

        auth.Authorize(request, []);
        request.Headers.Remove("Authorization");
        auth.Authorize(request, []);

        Assert.Single(request.Headers.GetValues("X-Amz-Date"));
        Assert.Single(request.Headers.GetValues("X-Amz-Security-Token"));
        Assert.Contains("/execute-api/aws4_request", Assert.Single(request.Headers.GetValues("Authorization")));
    }

    private sealed class Unreachable : CredentialSource<AwsCredential>
    {
        public override AwsCredential Get() => throw new StorageException("The instance metadata service did not answer.");
    }

    [Fact]
    public void Credentials_that_cannot_be_had_are_told_as_such_and_nothing_is_sent()
    {
        int requests = 0;
        var server = new HttpClient(new CountingHandler(() => requests++));
        var client = new IcebergRestClient("http://rest.test", new RestSigV4Auth("us-east-1", "glue", new Unreachable()), null, server);

        var e = Assert.Throws<Kaminari.Seseragi.Lakehouse.Catalog.CatalogAuthorizationException>(() => client.ListNamespaces());

        Assert.StartsWith("No AWS credentials to sign the catalog's requests with", e.Message);
        Assert.EndsWith("The instance metadata service did not answer.", e.Message);
        Assert.Equal(0, requests);
    }

    [Fact]
    public void The_environments_keys_sign_and_unusable_ones_are_refused()
    {
        RestSigV4Auth auth = RestSigV4Auth.From("eu-west-1", "glue",
            new Dictionary<string, string> { ["AWS_ACCESS_KEY_ID"] = "AKENV", ["AWS_SECRET_ACCESS_KEY"] = "SK", ["AWS_SESSION_TOKEN"] = "TOK" }, null, null);
        using var request = new HttpRequestMessage(HttpMethod.Get, new Uri("https://rest.example.com/v1/config", AsWritten));
        auth.Authorize(request, []);
        Assert.StartsWith("AWS4-HMAC-SHA256 Credential=AKENV/", Assert.Single(request.Headers.GetValues("Authorization")));
        Assert.Equal("TOK", Assert.Single(request.Headers.GetValues("X-Amz-Security-Token")));

        var e = Assert.Throws<ArgumentException>(() => RestSigV4Auth.From("eu-west-1", "glue",
            new Dictionary<string, string> { ["AWS_ACCESS_KEY_ID"] = "AK" }, null, null));
        Assert.Contains("an access key is given without its secret", e.Message);
    }

    private sealed class CountingHandler(Action count) : HttpMessageHandler
    {
        protected override HttpResponseMessage Send(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            count();
            return new HttpResponseMessage(System.Net.HttpStatusCode.OK) { Content = new StringContent("{}") };
        }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(Send(request, cancellationToken));
    }
}
