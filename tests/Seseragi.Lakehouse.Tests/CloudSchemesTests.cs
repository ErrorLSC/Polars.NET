using Kaminari.Seseragi.Lakehouse.Storage;

namespace Seseragi.Lakehouse.Tests;

/// <summary>The URL schemes of object stores: the engine's (Polars' <c>CloudScheme</c>, polars-utils <c>pl_path.rs</c>), in any case.</summary>
public class CloudSchemesTests
{
    [Theory]
    [InlineData("s3://b/t", CloudKind.S3)]
    [InlineData("S3A://b/t", CloudKind.S3)]
    [InlineData("az://c/t", CloudKind.Azure)]
    [InlineData("azure://c/t", CloudKind.Azure)]
    [InlineData("adl://c/t", CloudKind.Azure)]
    [InlineData("abfs://c@a.dfs.core.windows.net/t", CloudKind.Azure)]
    [InlineData("abfss://c@a.dfs.core.windows.net/t", CloudKind.Azure)]
    [InlineData("gs://b/t", CloudKind.Gcs)]
    [InlineData("gcs://b/t", CloudKind.None)]
    [InlineData("http://h/t", CloudKind.Http)]
    [InlineData("https://h/t", CloudKind.Http)]
    [InlineData("hf://datasets/x", CloudKind.HuggingFace)]
    [InlineData("gcp://b/t", CloudKind.None)]
    [InlineData("file:///tmp/t", CloudKind.None)]
    [InlineData("/tmp/t", CloudKind.None)]
    [InlineData("://b/t", CloudKind.None)]
    public void A_scheme_names_the_store_the_engine_takes_it_for(string url, CloudKind kind)
    {
        Assert.Equal(kind, CloudSchemes.KindOf(url));
        if (kind != CloudKind.None) Assert.Contains(CloudSchemes.SchemeOf(url), (IReadOnlySet<string>)CloudSchemes.SchemesOf(kind));
    }

    [Fact]
    public void Each_kind_has_its_schemes()
    {
        Assert.Equal(["gs"], CloudSchemes.SchemesOf(CloudKind.Gcs));
        Assert.Equal(["abfs", "abfss", "adl", "az", "azure"], CloudSchemes.SchemesOf(CloudKind.Azure).Order(StringComparer.Ordinal));
        Assert.Empty(CloudSchemes.SchemesOf(CloudKind.None));
    }

    [Fact]
    public void Gcs_is_refused_with_the_gs_spelling()
    {
        Assert.Equal("'GCS://b/t' names Google Cloud Storage as gcs://, which the engine's object store does not read: write it as gs://b/t",
            CloudSchemes.MisspelledScheme("GCS://b/t"));
        Assert.Null(CloudSchemes.MisspelledScheme("gs://b/t"));
        Assert.Null(CloudSchemes.MisspelledScheme("/tmp/gcs://x"));
    }
}
