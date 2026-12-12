using Kaminari.Seseragi.Files.IO;

namespace Seseragi.Files.Tests;

/// <summary><see cref="UrlParts"/>: scheme, authority and path of the URLs the stores name files by; what is no URL.</summary>
public class UrlPartsTests
{
    [Theory]
    [InlineData("s3://bucket/dir/x.parquet", "s3", "bucket", "s3://bucket", "/dir/x.parquet", "dir/x.parquet")]
    [InlineData("S3A://Bucket", "S3A", "Bucket", "S3A://Bucket", "", "")]
    [InlineData("s3://", "s3", "", "s3://", "", "")]
    [InlineData("s3:///k", "s3", "", "s3://", "/k", "k")]
    [InlineData("file:///tmp/t", "file", "", "file://", "/tmp/t", "tmp/t")]
    [InlineData("abfss://c@acct.dfs.core.windows.net/a/b@c", "abfss", "c@acct.dfs.core.windows.net", "abfss://c@acct.dfs.core.windows.net", "/a/b@c", "a/b@c")]
    [InlineData("gs://b/p=a://b", "gs", "b", "gs://b", "/p=a://b", "p=a://b")]
    public void A_URL_splits_into_scheme_authority_and_path(string url, string scheme, string authority, string root, string path, string key)
    {
        Assert.True(UrlParts.TryParse(url, out UrlParts parts));
        Assert.Equal(scheme, parts.Scheme.ToString());
        Assert.Equal(scheme.ToLowerInvariant(), parts.LowerScheme);
        Assert.Equal(authority, parts.Authority.ToString());
        Assert.Equal(root, parts.Root.ToString());
        Assert.Equal(path, parts.Path.ToString());
        Assert.Equal(key, parts.Key.ToString());
    }

    [Theory]
    [InlineData("")]
    [InlineData("/data/t")]
    [InlineData("dir/x.parquet")]
    [InlineData("://bucket/x")]
    [InlineData(@"C:\data\t")]
    [InlineData("file:/tmp/t")]
    public void A_text_without_a_scheme_is_no_URL(string text) => Assert.False(UrlParts.TryParse(text, out _));
}
