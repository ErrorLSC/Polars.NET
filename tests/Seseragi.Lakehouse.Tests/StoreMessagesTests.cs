using System.Buffers;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Storage;
using Kaminari.Seseragi.Lakehouse.Storage.Azure;
using Kaminari.Seseragi.Lakehouse.Storage.Gcs;
using Kaminari.Seseragi.Lakehouse.Storage.S3;

namespace Seseragi.Lakehouse.Tests;

/// <summary>
/// What the object store clients say when a store refuses or answers what they cannot read: the bucket or container,
/// on 401/403 where the credentials came from and the settings that give them, a store's or credential service's own
/// error text; an answer of another form is a <see cref="StorageException"/>, never a parser's exception.
/// </summary>
public class StoreMessagesTests
{
    private static readonly RetrySettings NoRetry = new(0, TimeSpan.FromSeconds(1), TimeSpan.FromMilliseconds(10), TimeSpan.FromMilliseconds(10));

    [Fact]
    public void A_refused_S3_request_names_the_bucket_and_where_the_credentials_came_from()
    {
        using var server = new FakeHttpServer(_ => (403, "<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>"));
        var signed = new S3Client(server.Url + "/bucket", "us-east-1", new StaticCredential<AwsCredential>(new("AKID", "secret", null)) { Origin = "the test's keys" }, NoRetry);
        var e = Assert.Throws<StorageException>(() => signed.Get("k", new ArrayBufferWriter<byte>()));
        Assert.StartsWith($"Failed to read 'k' in {server.Url}/bucket: HTTP 403: AccessDenied (Access Denied). The store refused the credentials (the test's keys)", e.Message);
        Assert.Contains("aws_access_key_id", e.Message);

        var unsigned = new S3Client(server.Url + "/bucket", "us-east-1", null, NoRetry);
        Assert.Contains("(none: the requests go unsigned (skip_signature))", Assert.Throws<StorageException>(() => unsigned.Head("k")).Message);
    }

    [Fact]
    public void Refused_Azure_and_GCS_requests_name_their_container_or_bucket_and_credentials()
    {
        using var azure = new FakeHttpServer(_ => (403, "<Error><Code>AuthorizationFailure</Code><Message>No.\nRequestId:1</Message></Error>"));
        var container = new AzureClient(new AzureSettings(azure.Url + "/acct", "acct", new AzureAuth.Sas([new("sig", "x")])), "c", NoRetry);
        var a = Assert.Throws<StorageException>(() => container.Get("k", new ArrayBufferWriter<byte>()));
        Assert.StartsWith($"Failed to read 'k' in {azure.Url}/acct/c: HTTP 403: AuthorizationFailure (No.). The store refused the credentials (the SAS token given)", a.Message);
        Assert.Contains("azure_storage_sas_token", a.Message);

        using var gcs = new FakeHttpServer(_ => (401, """{"error": {"code": 401, "message": "Invalid Credentials", "errors": [{"reason": "authError"}]}}"""));
        var bucket = new GcsClient(new GcsSettings(gcs.Url, new StaticCredential<string>("t") { Origin = "a test token" }), "b", NoRetry);
        var g = Assert.Throws<StorageException>(() => bucket.Head("k"));
        Assert.StartsWith("Failed to read the properties of 'k' in gs://b: HTTP 401: authError (Invalid Credentials). The store refused the credentials (a test token)", g.Message);
        Assert.Contains("google_service_account", g.Message);

        // Not a refusal of the credentials: no hint.
        using var missing = new FakeHttpServer(_ => (500, "<Error><Code>InternalError</Code></Error>"));
        var other = new S3Client(missing.Url + "/bucket", "us-east-1", null, NoRetry);
        Assert.DoesNotContain("credentials", Assert.Throws<StorageException>(() => other.Head("k")).Message);
    }

    [Theory]
    [InlineData("s3", "not xml")]
    [InlineData("s3", "<ListBucketResult><Contents><Key>t/a</Key><Size>many</Size></Contents></ListBucketResult>")]
    [InlineData("azure", "<EnumerationResults><Blobs><Blob><Name>t/a</Name><Properties><Content-Length>x</Content-Length></Properties></Blob></Blobs>")]
    // Cut short between elements: the page's last keys would be missing without a word.
    [InlineData("s3", "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>t/a</Key><Size>1</Size></Contents>")]
    [InlineData("s3", "<ListBucketResult><Contents><Key>t/a</Key><Size>1</Size></Contents><Contents><Key>t/b</Key>")]
    // Another document than a listing (a proxy's page, an error answered with 200).
    [InlineData("s3", "<html><body><Contents><Key>t/a</Key></Contents></body></html>")]
    [InlineData("s3", "<Error><Code>InternalError</Code></Error>")]
    [InlineData("s3", "<ListBucketResult><Contents><Size>1</Size></Contents></ListBucketResult>")]
    [InlineData("s3", "<ListBucketResult><Contents><Key>t/<b>a</b></Key></Contents></ListBucketResult>")]
    [InlineData("s3", "<ListBucketResult><Contents><Key>t/&bogus;</Key></Contents></ListBucketResult>")]
    [InlineData("azure", "<EnumerationResults><Blobs><Blob><Name>t/a</Name><Properties><Content-Length>1</Content-Length></Properties></Blob>")]
    [InlineData("azure", "<EnumerationResults><Blobs><Blob><Name>t/a</Name></Blob></Blobs>")]
    [InlineData("azure", "<Error><Code>InternalError</Code></Error>")]
    [InlineData("azure", "<EnumerationResults><Blobs><Blob><Properties><Content-Length>1</Content-Length></Properties></Blob></Blobs></EnumerationResults>")]
    [InlineData("gcs", """{"items": [{"size": "1"}]}""")]
    [InlineData("gcs", "[")]
    // Cut short: after an item, inside the array, after the array.
    [InlineData("gcs", """{"items": [{"name": "t/a", "size": "1"}""")]
    [InlineData("gcs", """{"items": [{"name": "t/a", "size": "1"}, {"name": """)]
    [InlineData("gcs", """{"items": [{"name": "t/a", "size": "1"}]""")]
    [InlineData("gcs", """{"items": [{"name": "t/a", "size": "1"}]} trailing""")]
    public void A_listing_answer_that_cannot_be_read_is_a_storage_error(string store, string answer)
    {
        using var server = new FakeHttpServer(_ => (200, answer));
        ObjectStoreClient client = store switch
        {
            "s3" => new S3Client(server.Url + "/bucket", "us-east-1", null, NoRetry),
            "azure" => new AzureClient(new AzureSettings(server.Url + "/acct", "acct", null), "c", NoRetry),
            _ => new GcsClient(new GcsSettings(server.Url, null), "b", NoRetry),
        };
        var e = Assert.Throws<StorageException>(() => client.ListAsync("t/", delimited: false, startAfter: null, async: false, default).AsTask().GetAwaiter().GetResult());
        Assert.Contains("The store's answer to listing 't/' in ", e.Message);
        Assert.Contains(" cannot be read: ", e.Message);
        Assert.NotNull(e.InnerException);
    }

    [Fact]
    public void A_GCS_objects_properties_that_cannot_be_read_are_a_storage_error()
    {
        using var server = new FakeHttpServer(_ => (200, """{"size": "1"}"""));
        var e = Assert.Throws<StorageException>(() => new GcsClient(new GcsSettings(server.Url, null), "b", NoRetry).Head("k"));
        Assert.StartsWith("The store's answer to reading the properties of 'k' in gs://b cannot be read: ", e.Message);
    }

    [Fact]
    public void Credential_services_refusals_tell_what_the_service_said()
    {
        string tokenFile = Path.GetTempFileName();
        try
        {
            File.WriteAllText(tokenFile, "jwt");
            using var sts = new FakeHttpServer(_ => (403, """
                <ErrorResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
                  <Error><Type>Sender</Type><Code>AccessDenied</Code><Message>Not authorized to perform sts:AssumeRoleWithWebIdentity</Message></Error>
                </ErrorResponse>
                """));
            var role = AwsCredentialSources.WebIdentity(tokenFile, "arn:aws:iam::1:role/r", "s", sts.Url + "/", NoRetry, allowHttp: true);
            Assert.Equal("Failed to assume the role with the web identity token: HTTP 403: AccessDenied (Not authorized to perform sts:AssumeRoleWithWebIdentity)",
                Assert.Throws<StorageException>(role.Get).Message);
        }
        finally
        {
            File.Delete(tokenFile);
        }

        using var task = new FakeHttpServer(_ => (500, "role not found\nmore"));
        Assert.Equal("Failed to get the task role's credentials: HTTP 500: role not found",
            Assert.Throws<StorageException>(AwsCredentialSources.Task(task.Url + "/creds", NoRetry).Get).Message);

        using var google = new FakeHttpServer(_ => (400, """{"error": "invalid_grant", "error_description": "Token has been expired or revoked."}"""));
        Assert.Equal("Failed to refresh the gcloud user's token: HTTP 400: Token has been expired or revoked.",
            Assert.Throws<StorageException>(GcsCredentialSources.AuthorizedUser("cid", "cs", "rt", NoRetry, google.Url + "/token").Get).Message);
    }
}
