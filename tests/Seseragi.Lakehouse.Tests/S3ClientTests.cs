using System.Globalization;
using System.Text;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Storage;
using Kaminari.Seseragi.Lakehouse.Storage.Http;
using Kaminari.Seseragi.Lakehouse.Storage.S3;

namespace Seseragi.Lakehouse.Tests;

public class S3ClientTests
{
    private static DateTimeOffset Time(string amzDate) =>
        DateTimeOffset.ParseExact(amzDate, "yyyyMMdd'T'HHmmss'Z'", CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal);

    private static string Signature(string authorization) => authorization[(authorization.IndexOf("Signature=", StringComparison.Ordinal) + 10)..];

    [Fact]
    public void SigV4_MatchesTheTestSuite_GetVanilla()
    {
        // aws-sig-v4-test-suite, get-vanilla.
        var credential = new AwsCredential("AKIDEXAMPLE", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", null);
        var headers = new Dictionary<string, string> { ["host"] = "example.amazonaws.com", ["x-amz-date"] = "20150830T123600Z" };
        string authorization = SigV4.Authorization("GET", "/", "", headers, SigV4.EmptyPayloadHash, credential, "us-east-1", "service", Time("20150830T123600Z"));
        Assert.Equal(
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, SignedHeaders=host;x-amz-date, " +
            "Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31",
            authorization);
    }

    private static readonly AwsCredential S3Example = new("AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", null);

    [Fact]
    public void SigV4_MatchesTheS3Examples()
    {
        // The examples of the S3 documentation ("Signature calculations for the Authorization header").
        var get = new Dictionary<string, string>
        {
            ["host"] = "examplebucket.s3.amazonaws.com",
            ["range"] = "bytes=0-9",
            ["x-amz-content-sha256"] = SigV4.EmptyPayloadHash,
            ["x-amz-date"] = "20130524T000000Z",
        };
        Assert.Equal("f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41", Signature(SigV4.Authorization(
            "GET", "/test.txt", "", get, SigV4.EmptyPayloadHash, S3Example, "us-east-1", "s3", Time("20130524T000000Z"))));

        byte[] body = Encoding.UTF8.GetBytes("Welcome to Amazon S3.");
        string bodyHash = SigV4.Hash(body);
        Assert.Equal("44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072", bodyHash);
        var put = new Dictionary<string, string>
        {
            ["date"] = "Fri, 24 May 2013 00:00:00 GMT",
            ["host"] = "examplebucket.s3.amazonaws.com",
            ["x-amz-content-sha256"] = bodyHash,
            ["x-amz-date"] = "20130524T000000Z",
            ["x-amz-storage-class"] = "REDUCED_REDUNDANCY",
        };
        Assert.Equal("/test%24file.text", "/" + PercentEncoding.Encode("test$file.text", encodeSlash: false));
        Assert.Equal("98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd", Signature(SigV4.Authorization(
            "PUT", "/test%24file.text", "", put, bodyHash, S3Example, "us-east-1", "s3", Time("20130524T000000Z"))));

        var list = new Dictionary<string, string>
        {
            ["host"] = "examplebucket.s3.amazonaws.com",
            ["x-amz-content-sha256"] = SigV4.EmptyPayloadHash,
            ["x-amz-date"] = "20130524T000000Z",
        };
        string query = SigV4.CanonicalQuery([new("prefix", "J"), new("max-keys", "2")]);
        Assert.Equal("max-keys=2&prefix=J", query);
        Assert.Equal("34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7", Signature(SigV4.Authorization(
            "GET", "/", query, list, SigV4.EmptyPayloadHash, S3Example, "us-east-1", "s3", Time("20130524T000000Z"))));
    }

    [Fact]
    public void SigV4_SignsTheSessionToken()
    {
        var headers = new Dictionary<string, string> { ["host"] = "h", ["x-amz-date"] = "20130524T000000Z" };
        string plain = SigV4.Authorization("GET", "/", "", headers, SigV4.EmptyPayloadHash, S3Example, "us-east-1", "s3", Time("20130524T000000Z"));
        headers["x-amz-security-token"] = "token";
        string withToken = SigV4.Authorization("GET", "/", "", headers, SigV4.EmptyPayloadHash, S3Example with { Token = "token" }, "us-east-1", "s3", Time("20130524T000000Z"));
        Assert.Contains("SignedHeaders=host;x-amz-date;x-amz-security-token,", withToken);
        Assert.NotEqual(Signature(plain), Signature(withToken));
    }

    [Theory]
    [InlineData("p=a b/x.parquet", "p%3Da%20b/x.parquet")]
    [InlineData("p=x%2Fy/x.parquet", "p%3Dx%252Fy/x.parquet")]
    [InlineData("p=東京 50%/x", "p%3D%E6%9D%B1%E4%BA%AC%2050%25/x")]
    [InlineData("p=1+1=2/a&b@c;d~_.-", "p%3D1%2B1%3D2/a%26b%40c%3Bd~_.-")]
    public void Paths_AreEncodedOnce_AndSentVerbatim(string key, string encoded)
    {
        Assert.Equal(encoded, PercentEncoding.Encode(key, encodeSlash: false));
        // What is signed is what goes on the wire: the URI must not re-escape or unescape anything.
        var uri = PercentEncoding.AsWritten("http://localhost:9000/bucket/" + encoded);
        Assert.Equal("/bucket/" + encoded, uri.AbsolutePath);
        Assert.Equal("/bucket/" + encoded, uri.PathAndQuery);
    }

    [Fact]
    public void Listing_IsParsed_WithPagesAndEscapes()
    {
        string xml = """
            <?xml version="1.0" encoding="UTF-8"?>
            <ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
              <Name>b</Name><Prefix>t/</Prefix><KeyCount>2</KeyCount><MaxKeys>2</MaxKeys><IsTruncated>true</IsTruncated>
              <Contents><Key>t/a&amp;b.json</Key><LastModified>2026-11-11T10:00:00.000Z</LastModified><ETag>"x"</ETag><Size>12</Size><StorageClass>STANDARD</StorageClass></Contents>
              <Contents><Key>t/p=東京 50%/c.json</Key><LastModified>2026-11-11T10:00:01.500Z</LastModified><Size>0</Size></Contents>
              <CommonPrefixes><Prefix>t/dir/</Prefix></CommonPrefixes>
              <NextContinuationToken>abc==</NextContinuationToken>
            </ListBucketResult>
            """;
        var (objects, next) = S3Client.ParseListing(Encoding.UTF8.GetBytes(xml), "t/");
        Assert.Equal(["t/a&b.json", "t/p=東京 50%/c.json"], objects.Select(o => o.Key));
        Assert.Equal([12L, 0L], objects.Select(o => o.Size));
        Assert.Equal(new DateTimeOffset(2026, 11, 11, 10, 0, 1, 500, TimeSpan.Zero), objects[1].LastModified);
        Assert.Equal("abc==", next);

        var (_, last) = S3Client.ParseListing(Encoding.UTF8.GetBytes(xml.Replace("<IsTruncated>true", "<IsTruncated>false")), "t/");
        Assert.Null(last);
    }

    private static (List<ObjectInfo> Objects, string? Next) Listing(byte[] xml) => S3Client.ParseListing(xml, "t/");

    [Fact]
    public void Listing_reads_keys_as_XML_gives_them()
    {
        // A byte order mark, a key split by a comment and a CDATA section (read as one text), OOXML-looking escapes and
        // entities left as the key's own text, a Prefix inside CommonPrefixes that is not the page's, empty elements.
        string xml = """
            <?xml version="1.0" encoding="UTF-8"?>
            <ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
              <Name>b</Name><Prefix>t/</Prefix><IsTruncated>false</IsTruncated><NextContinuationToken/>
              <Contents><Key>t/a<!-- c -->b<![CDATA[<&>]]>c</Key><Size> 7 </Size></Contents>
              <Contents><Key>t/_x0041_&#x4E1C;&lt;.json</Key><Owner><ID>o</ID><Key>not this</Key></Owner></Contents>
              <Contents><Key></Key></Contents>
              <CommonPrefixes><Prefix>t/dir/</Prefix></CommonPrefixes>
            </ListBucketResult>
            """;
        var (objects, next) = Listing([.. Encoding.UTF8.Preamble, .. Encoding.UTF8.GetBytes(xml)]);
        Assert.Equal(["t/ab<&>c", "t/_x0041_东<.json", ""], objects.Select(o => o.Key));
        Assert.Equal([7L, 0L, 0L], objects.Select(o => o.Size));
        Assert.Equal(DateTimeOffset.UnixEpoch, objects[0].LastModified);
        Assert.Null(next);
    }

    [Theory]
    [InlineData("2026-11-11T10:00:01.500Z", "2026-11-11T10:00:01.5000000+00:00")]
    [InlineData("2026-11-11T12:00:01+02:00", "2026-11-11T10:00:01.0000000+00:00")]
    [InlineData("2026-11-11T10:00:01.123456789Z", "2026-11-11T10:00:01.1234567+00:00")]
    [InlineData(" 2026-11-11T10:00:01 ", "2026-11-11T10:00:01.0000000+00:00")]
    [InlineData("Wed, 11 Nov 2026 10:00:01 GMT", "2026-11-11T10:00:01.0000000+00:00")]
    [InlineData("11/11/2026 10:00:01", "2026-11-11T10:00:01.0000000+00:00")]
    public void Listing_times_are_read_as_instants(string text, string expected)
    {
        var (objects, _) = Listing(Encoding.UTF8.GetBytes($"<ListBucketResult><Contents><Key>k</Key><LastModified>{text}</LastModified></Contents></ListBucketResult>"));
        Assert.Equal(expected, objects[0].LastModified.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture));
    }

    [Fact]
    public void Keys_before_the_first_wanted_are_dropped_when_a_store_ignores_start_after()
    {
        using var server = new FakeHttpServer(_ => (200, """
            <ListBucketResult><IsTruncated>false</IsTruncated>
              <Contents><Key>t/a</Key></Contents><Contents><Key>t/b</Key></Contents><Contents><Key>t/c</Key></Contents>
            </ListBucketResult>
            """));
        var client = new S3Client(server.Url + "/bucket", "us-east-1", null, new RetrySettings(0, TimeSpan.FromSeconds(1), TimeSpan.FromMilliseconds(10), TimeSpan.FromMilliseconds(10)));
        Assert.Equal(["t/b", "t/c"], client.List("t/", delimited: false, startFrom: "t/b").Select(o => o.Key));
        Assert.Contains("start-after=t%2Fb", Assert.Single(server.Requests, r => r.PathAndQuery.Contains("start-after=t%2Fb", StringComparison.Ordinal)).PathAndQuery);
    }

    [Fact]
    public void A_truncated_listing_without_a_continuation_token_is_refused()
    {
        // A store that serves only ListObjectsV1 answers list-type=2 with a V1 page: truncated, a NextMarker, no token.
        string xml = """
            <?xml version="1.0" encoding="UTF-8"?>
            <ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
              <Name>b</Name><Prefix>t/_delta_log/</Prefix><Marker></Marker><NextMarker>t/_delta_log/01.json</NextMarker><MaxKeys>1</MaxKeys><IsTruncated>true</IsTruncated>
              <Contents><Key>t/_delta_log/01.json</Key><LastModified>2026-11-11T10:00:00.000Z</LastModified><Size>12</Size></Contents>
            </ListBucketResult>
            """;
        var e = Assert.Throws<StorageException>(() => S3Client.ParseListing(Encoding.UTF8.GetBytes(xml), "t/_delta_log/"));
        Assert.Contains("listing of 't/_delta_log/' is cut short and names no NextContinuationToken", e.Message);
        Assert.Throws<StorageException>(() => S3Client.ParseListing(Encoding.UTF8.GetBytes(
            xml.Replace("<NextMarker>t/_delta_log/01.json</NextMarker>", "<NextContinuationToken></NextContinuationToken>")), "t/_delta_log/"));
    }

    private static readonly Dictionary<string, string> NoEnvironment = [];

    [Fact]
    public void UnsignedPayload_IsReadAsObjectStoreNamesIt_AndChecked()
    {
        Dictionary<string, string> keys = new() { ["aws_region"] = "r", ["aws_access_key_id"] = "id", ["aws_secret_access_key"] = "s" };
        Assert.Null(Resolve(keys)!.UnsignedPayload);
        Assert.True(Resolve(new(keys) { ["aws_unsigned_payload"] = "true" })!.UnsignedPayload);
        Assert.False(Resolve(new(keys) { ["unsigned_payload"] = "false" })!.UnsignedPayload);
        Assert.True(Resolve(keys, new() { ["AWS_UNSIGNED_PAYLOAD"] = "true" })!.UnsignedPayload);
        Assert.Null(S3Settings.Resolve("bucket", new Dictionary<string, string>(keys) { ["aws_unsigned_payload"] = "maybe" }, NoEnvironment, null, out string? reason));
        Assert.Contains("unsigned_payload", reason);
    }

    [Fact]
    public void Virtual_hosting_that_is_no_boolean_is_refused_not_taken_for_false()
    {
        Dictionary<string, string> keys = new()
        {
            ["aws_region"] = "r", ["aws_access_key_id"] = "id", ["aws_secret_access_key"] = "s", ["aws_virtual_hosted_style_request"] = "ture",
        };
        Assert.Null(S3Settings.Resolve("bucket", keys, NoEnvironment, null, out string? reason));
        Assert.Equal("the setting 'virtual_hosted_style_request' is not a boolean", reason);
    }

    private static S3Settings? Resolve(Dictionary<string, string> options, Dictionary<string, string>? environment = null, string? configFile = null) =>
        S3Settings.Resolve("bucket", options, environment ?? NoEnvironment, configFile, out _);

    [Fact]
    public async Task A_bucket_named_without_a_region_has_it_looked_up_in_the_callers_mode()
    {
        var keys = new Dictionary<string, string> { ["aws_access_key_id"] = "id", ["aws_secret_access_key"] = "s" };
        List<(string Bucket, bool Async)> asked = [];
        S3Settings.RegionLookup lookup = (bucket, _, async, _) =>
        {
            asked.Add((bucket, async));
            return ValueTask.FromResult<string?>(bucket == "found" ? "eu-west-3" : null);
        };
        var (found, _) = await S3Settings.ResolveAsync("found", keys, NoEnvironment, null, lookup, null, null, async: true, default);
        Assert.Equal("eu-west-3", found!.Region);
        Assert.Equal("https://s3.eu-west-3.amazonaws.com/found", found.BucketEndpoint);
        var (lost, reason) = await S3Settings.ResolveAsync("lost", keys, NoEnvironment, null, lookup, null, null, async: false, default);
        Assert.Null(lost);
        Assert.Contains("could not be looked up", reason);
        // A region or an endpoint named: nothing is asked.
        Assert.NotNull((await S3Settings.ResolveAsync("named", new Dictionary<string, string>(keys) { ["aws_region"] = "us-west-2" }, NoEnvironment, null, lookup, null, null, true, default)).Settings);
        Assert.NotNull((await S3Settings.ResolveAsync("named", new Dictionary<string, string>(keys) { ["aws_endpoint"] = "http://minio:9000" }, NoEnvironment, null, lookup, null, null, true, default)).Settings);
        Assert.Equal([("found", true), ("lost", false)], asked);
    }

    [Fact]
    public void Settings_FollowTheKeyNamesAndPrecedence()
    {
        var keys = new Dictionary<string, string> { ["AWS_ACCESS_KEY_ID"] = "id", ["Secret_Access_Key"] = "secret" };

        // Explicit keys over the environment; a default region never replaces a region.
        S3Settings s = Resolve(new(keys) { ["aws_region"] = "eu-west-1" }, new() { ["AWS_REGION"] = "us-west-2" })!;
        Assert.Equal("eu-west-1", s.Region);
        Assert.Equal("https://s3.eu-west-1.amazonaws.com/bucket", s.BucketEndpoint);
        Assert.Equal("us-west-2", Resolve(new(keys) { ["default_region"] = "eu-west-1" }, new() { ["AWS_REGION"] = "us-west-2" })!.Region);
        Assert.Equal("us-west-2", Resolve(new(keys) { ["default_region"] = "eu-west-1" }, new() { ["AWS_DEFAULT_REGION"] = "us-west-2" })!.Region);
        Assert.Equal("ap-east-1", Resolve(new(keys) { ["default_region"] = "eu-west-1" }, configFile: "[default]\nregion = ap-east-1\n")!.Region);
        Assert.Equal("eu-west-1", Resolve(new(keys) { ["default_region"] = "eu-west-1" })!.Region);
        // Variables count by their upper-case AWS_ prefix only (as the library reads the environment).
        Assert.Equal("eu-west-1", Resolve(new(keys) { ["default_region"] = "eu-west-1" }, new() { ["aws_region"] = "us-west-2", ["REGION"] = "us-west-2" })!.Region);

        // Credentials from the environment, a session token, path style vs virtual-hosted, an endpoint.
        S3Settings fromEnv = Resolve(new() { ["region"] = "r" }, new() { ["AWS_ACCESS_KEY_ID"] = "e", ["AWS_SECRET_ACCESS_KEY"] = "s", ["AWS_SESSION_TOKEN"] = "t" })!;
        Assert.Equal(new AwsCredential("e", "s", "t"), fromEnv.Credential!.Get());
        Assert.Equal("https://bucket.s3.r.amazonaws.com", Resolve(new(keys) { ["region"] = "r", ["aws_virtual_hosted_style_request"] = "true" })!.BucketEndpoint);
        S3Settings minio = Resolve(new(keys) { ["aws_endpoint"] = "http://localhost:9000/", ["aws_allow_http"] = "true", ["aws_s3_force_path_style"] = "true", ["AWS_S3_ALLOW_UNSAFE_RENAME"] = "true" })!;
        Assert.Equal("http://localhost:9000/bucket", minio.BucketEndpoint);
        Assert.Equal("us-east-1", minio.Region); // an endpoint without a region
        Assert.Equal("http://other:1/bucket", Resolve(new(keys) { ["endpoint"] = "http://localhost:9000", ["aws_endpoint_url_s3"] = "http://other:1" })!.BucketEndpoint);
        Assert.Null(Resolve(new() { ["region"] = "r", ["aws_skip_signature"] = "true" })!.Credential);
    }

    [Fact]
    public void Settings_LeaveUnsupportedSetups_ToAnotherImplementation()
    {
        var keys = new Dictionary<string, string> { ["aws_access_key_id"] = "id", ["aws_secret_access_key"] = "secret", ["aws_region"] = "r" };
        Assert.NotNull(Resolve(keys));

        string? reason;
        Assert.Null(S3Settings.Resolve("bucket", new Dictionary<string, string> { ["aws_region"] = "r", ["aws_access_key_id"] = "id" }, NoEnvironment, null, out reason));
        Assert.Contains("without its secret", reason);
        Assert.Null(Resolve(new(keys) { ["aws_imdsv1_fallback"] = "sometimes" }));
        Assert.Null(S3Settings.Resolve("bucket", new Dictionary<string, string> { ["aws_access_key_id"] = "id", ["aws_secret_access_key"] = "s" }, NoEnvironment, null, out reason));
        Assert.Contains("region", reason);
        Assert.Null(Resolve(new(keys) { ["aws_server_side_encryption"] = "rot13" }));
        Assert.Null(Resolve(new(keys) { ["aws_server_side_encryption"] = "sse-c" })); // without its key
        Assert.Null(Resolve(new(keys) { ["aws_request_payer"] = "sometimes" }));
        Assert.Null(Resolve(new(keys) { ["aws_s3_express"] = "true" }));
        Assert.Null(Resolve(new(keys) { ["proxy_url"] = "socks5://proxy" }));
        Assert.Null(Resolve(new(keys) { ["proxy_url"] = "http://proxy", ["proxy_ca_certificate"] = "not a certificate" }));
        Assert.Null(Resolve(new(keys) { ["aws_allow_invalid_certificates"] = "maybe" }));
        Assert.Equal(new HttpOptions("http://proxy:3128", null, "localhost", true),
            Resolve(new(keys) { ["aws_proxy_url"] = "http://proxy:3128", ["proxy_excludes"] = "localhost", ["allow_invalid_certificates"] = "1" })!.Http);
        Assert.Null(Resolve(new(keys) { ["aws_conditional_put"] = "dynamo:table" }));
        S3Headers kms = Resolve(new(keys) { ["aws_server_side_encryption"] = "aws:kms", ["aws_sse_bucket_key_enabled"] = "yes" },
            new() { ["AWS_SSE_KMS_KEY_ID"] = "k" })!.Headers!;
        Assert.Equal(new Dictionary<string, string>
        {
            ["x-amz-server-side-encryption"] = "aws:kms", ["x-amz-server-side-encryption-aws-kms-key-id"] = "k",
            ["x-amz-server-side-encryption-bucket-key-enabled"] = "true",
        }, kms.Put);
        Assert.Empty(kms.Read);
        Assert.True(Resolve(new(keys) { ["aws_request_payer"] = "true" })!.Headers!.RequesterPays);
        // A key id without an encryption type changes nothing (as in the engine).
        Assert.Same(S3Headers.None, Resolve(new(keys) { ["aws_sse_kms_key_id"] = "k" })!.Headers);

        // Harmless keys, and credential-chain keys once static credentials are given, change nothing.
        Assert.NotNull(Resolve(new(keys) { ["aws_request_payer"] = "false", ["aws_conditional_put"] = "etag", ["aws_role_arn"] = "arn" }));
        Assert.NotNull(Resolve(keys, new() { ["AWS_WEB_IDENTITY_TOKEN_FILE"] = "/t", ["AWS_PROFILE"] = "p", ["AWS_CONFIG_FILE"] = "/c" }));
    }

    [Fact]
    public void AMissingRegion_IsLookedUp_OnlyWithoutAnEndpoint()
    {
        // Vended credentials name no region: the bucket's region is asked for, as the engine's own store does.
        var keys = new Dictionary<string, string> { ["aws_access_key_id"] = "id", ["aws_secret_access_key"] = "secret" };
        var asked = new List<string>();
        S3Settings found = S3Settings.Resolve("bucket", keys, NoEnvironment, null, out _, (b, _, _, _) => { asked.Add(b); return new("eu-central-1"); })!;
        Assert.Equal("eu-central-1", found.Region);
        Assert.Equal("https://s3.eu-central-1.amazonaws.com/bucket", found.BucketEndpoint);
        Assert.Equal(["bucket"], asked);

        Assert.Null(S3Settings.Resolve("bucket", keys, NoEnvironment, null, out string? reason, (_, _, _, _) => new((string?)null)));
        Assert.Contains("region", reason);
        Assert.Equal("us-east-1", S3Settings.Resolve("bucket", new Dictionary<string, string>(keys) { ["aws_endpoint"] = "http://h:1" }, NoEnvironment, null, out _,
            (_, _, _, _) => throw new InvalidOperationException("no lookup with an endpoint"))!.Region);
        // Without credentials the instance's are used, in the bucket's region.
        S3Settings instance = S3Settings.Resolve("bucket", new Dictionary<string, string>(), NoEnvironment, null, out _, (_, _, _, _) => new("eu-north-1"))!;
        Assert.Equal("eu-north-1", instance.Region);
        Assert.StartsWith("instance metadata", Assert.IsType<CachedCredential<AwsCredential>>(instance.Credential).Origin);
    }

    [Fact]
    public void OnlyServedSchemes_AreOpened()
    {
        var keys = new Dictionary<string, string> { ["aws_access_key_id"] = "id", ["aws_secret_access_key"] = "secret", ["aws_region"] = "r" };
        Assert.NotNull(CloudStorage.TryOpen("s3://bucket/t", keys, RetrySettings.Default, NoEnvironment, null, out _));
        Assert.NotNull(CloudStorage.TryOpen("S3A://bucket", keys, RetrySettings.Default, NoEnvironment, null, out _));
        Assert.Null(CloudStorage.TryOpen("hdfs://bucket/t", keys, RetrySettings.Default, NoEnvironment, null, out string? reason));
        Assert.Contains("scheme", reason);
        Assert.Null(CloudStorage.TryOpen("/local/path", keys, RetrySettings.Default, NoEnvironment, null, out _));
    }
}
