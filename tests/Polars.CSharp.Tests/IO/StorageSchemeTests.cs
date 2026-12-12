using Polars.NET.Core.Enums;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.Storage;

namespace Polars.CSharp.Tests;

/// <summary>Locations whose scheme the engine's object store does not read are refused, with the spelling it reads.</summary>
public class StorageSchemeTests
{
    [Fact]
    public void A_gcs_location_is_refused_with_the_gs_spelling()
    {
        // Google Cloud Storage is gs:// to the engine's object store (as to Google's tools and Spark).
        static string Refusal(string location, Action read) =>
            Assert.Throws<PolarsException>(read).Message.Replace(location, "<location>");
        const string Message = "'<location>' names Google Cloud Storage as gcs://, which the engine's object store does not read: write it as gs://bucket/t.";
        Assert.Equal(Message, Refusal("gcs://bucket/t", static () => DataFrame.ReadDelta("gcs://bucket/t").Dispose()));
        Assert.Equal(Message, Refusal("gcs://bucket/t", static () => DataFrame.ReadIceberg("gcs://bucket/t").Dispose()));
        Assert.Equal(Message.Replace("gs://bucket/t.", "gs://bucket/t.csv."),
            Refusal("gcs://bucket/t.csv", static () => DataFrame.ReadCsv("gcs://bucket/t.csv").Dispose()));
        // Opened directly with the provider given, too.
        Assert.Equal(Message, Refusal("gcs://bucket/t",
            static () => new ObjectStoreFileSystem("gcs://bucket/t", CloudArgs.Local with { Provider = PlCloudProvider.Gcp }).Dispose()));
    }
}
