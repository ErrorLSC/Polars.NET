using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Storage;
using Kaminari.Seseragi.Lakehouse.Storage.Azure;
using Kaminari.Seseragi.Lakehouse.Storage.Gcs;
using Kaminari.Seseragi.Lakehouse.Storage.S3;

namespace Seseragi.Lakehouse.Tests;

/// <summary>How many requests a file system sends to each store: what only S3 needs is asked of S3 alone.</summary>
public class StoreRequestTests
{
    private static readonly RetrySettings Fast = new(3, TimeSpan.FromSeconds(10), TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(5));

    private static (FakeUploadStore Store, CloudFileSystem Files) Open(string scheme)
    {
        FakeUploadStore store = scheme switch { "s3" => new FakeS3(), "az" => new FakeAzureBlocks(), _ => new FakeGcs() };
        ObjectStoreClient client = scheme switch
        {
            "s3" => new S3Client(store.Url + "/bucket", "us-east-1", new StaticCredential<AwsCredential>(new("AKID", "secret", null)), Fast),
            "az" => new AzureClient(new AzureSettings(store.Url, "acct", Auth: null), "c", Fast),
            _ => new GcsClient(new GcsSettings(store.Url, new StaticCredential<string>("token")), "bucket", Fast),
        };
        HashSet<string> schemes = [scheme];
        return (store, new CloudFileSystem($"{scheme}://bucket/t", "bucket", "t", client, schemes, (_, _, _) => throw new NotSupportedException()));
    }

    [Theory]
    [InlineData("s3", 2)]
    [InlineData("az", 1)]
    [InlineData("gs", 1)]
    public void A_delete_tells_whether_the_file_was_there(string scheme, int requests)
    {
        var (store, files) = Open(scheme);
        using (store)
        {
            store.Objects["t/a"] = [1];
            Assert.True(files.Delete("a"));
            Assert.Empty(store.Objects);
            Assert.Equal(requests, store.Seen.Count);
            Assert.False(files.Delete("a"));
            Assert.Equal(requests + 1, store.Seen.Count);

            // Deleted by the first attempt, its answer lost: the second finds nothing, and the file counts as deleted.
            store.Objects["t/a"] = [1];
            store.Lose(static r => r.Method == "DELETE");
            Assert.True(files.Delete("a"));
            Assert.Empty(store.Objects);
        }
    }

    [Theory]
    [InlineData("s3", 2)]
    [InlineData("az", 1)]
    [InlineData("gs", 1)]
    public void A_listing_from_a_name_holds_the_file_of_that_name(string scheme, int requests)
    {
        var (store, files) = Open(scheme);
        using (store)
        {
            foreach (string name in (string[])["1", "2", "3"]) store.Objects["t/" + name] = [0, 0];
            Assert.Equal(["2", "3"], files.List("", "2").Select(static f => f.Path));
            Assert.Equal(requests, store.Seen.Count);

            // From no name: everything, in one request on every store.
            Assert.Equal(3, files.List("", "").Count);
            Assert.Equal(requests + 1, store.Seen.Count);
        }
    }
}
