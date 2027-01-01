using System.Security.Cryptography.X509Certificates;
using Kaminari.Seseragi.Lakehouse.Storage.Http;
using Polars.TestSupport;

namespace Seseragi.Lakehouse.Tests;

/// <summary>A proxy's CA certificate: which servers it vouches for (the proxy itself is bypassed for the local host).</summary>
public sealed class ProxyCaTests : IDisposable
{
    private readonly TestCertificates _certificates = new();
    private readonly TestCertificates _others = new();

    public void Dispose()
    {
        _certificates.Dispose();
        _others.Dispose();
    }

    /// <summary>Whether a client that trusts <paramref name="caPem"/> takes the certificate of <paramref name="server"/>.</summary>
    private static bool Trusted(FakeHttpServer server, string caPem)
    {
        HttpOptions options = HttpOptions.From(new Dictionary<string, string>
        {
            ["proxy_url"] = "http://127.0.0.1:1", ["proxy_excludes"] = "127.0.0.1", ["proxy_ca_certificate"] = caPem,
        }, out _)!;
        using var client = new HttpClient(options.Handler(TimeSpan.FromSeconds(5)));
        try
        {
            using HttpResponseMessage response = client.Send(new HttpRequestMessage(HttpMethod.Get, server.Url));
            return response.IsSuccessStatusCode;
        }
        catch (HttpRequestException e) when (e.HttpRequestError == HttpRequestError.SecureConnectionError)
        {
            return false;
        }
    }

    [Fact]
    public void A_certificate_issued_through_an_intermediate_is_trusted_by_its_root_alone()
    {
        using X509Certificate2 intermediate = _certificates.Intermediate();
        using X509Certificate2 leaf = TestCertificates.ServerBy(intermediate);
        using var server = new FakeHttpServer(static _ => (200, ""), leaf) { Intermediates = [intermediate] };
        Assert.True(Trusted(server, _certificates.AuthorityPem));
        // The intermediate the server sends helps to find the root, and is no root itself.
        Assert.False(Trusted(server, _others.AuthorityPem));

        using X509Certificate2 misnamed = TestCertificates.ServerBy(intermediate, "other.invalid");
        using var other = new FakeHttpServer(static _ => (200, ""), misnamed) { Intermediates = [intermediate] };
        Assert.False(Trusted(other, _certificates.AuthorityPem));
    }

    [Fact]
    public void Every_certificate_of_a_bundle_is_read()
    {
        using X509Certificate2 leaf = _certificates.Server();
        using var server = new FakeHttpServer(static _ => (200, ""), leaf);
        Assert.True(Trusted(server, _others.AuthorityPem + "\n" + _certificates.AuthorityPem));
    }
}
