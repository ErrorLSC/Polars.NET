using System.Collections.Frozen;

namespace Kaminari.Seseragi.Lakehouse.Storage;

/// <summary>The kind of store a location's URL scheme names.</summary>
public enum CloudKind
{
    /// <summary>No object store: a local path, or a scheme no store takes.</summary>
    None,
    /// <summary>Amazon S3 and S3-compatible stores.</summary>
    S3,
    /// <summary>Azure Blob Storage and Data Lake Storage.</summary>
    Azure,
    /// <summary>Google Cloud Storage.</summary>
    Gcs,
    /// <summary>A plain HTTP(S) server.</summary>
    Http,
    /// <summary>Hugging Face.</summary>
    HuggingFace,
}

/// <summary>
/// The URL schemes of object stores the engine reads (its object store's: the engine's own scheme table also names
/// <c>gcs</c>, which the object store refuses), one table for the managed clients and for the engine's cloud settings.
/// </summary>
public static class CloudSchemes
{
    private static readonly FrozenDictionary<string, CloudKind> Kinds = new Dictionary<string, CloudKind>(StringComparer.Ordinal)
    {
        ["s3"] = CloudKind.S3, ["s3a"] = CloudKind.S3,
        ["az"] = CloudKind.Azure, ["azure"] = CloudKind.Azure, ["adl"] = CloudKind.Azure, ["abfs"] = CloudKind.Azure, ["abfss"] = CloudKind.Azure,
        ["gs"] = CloudKind.Gcs,
        ["http"] = CloudKind.Http, ["https"] = CloudKind.Http,
        ["hf"] = CloudKind.HuggingFace,
    }.ToFrozenDictionary(StringComparer.Ordinal);

    private static readonly FrozenDictionary<CloudKind, FrozenSet<string>> SchemesByKind =
        Kinds.GroupBy(static p => p.Value).ToFrozenDictionary(static g => g.Key, static g => g.Select(static p => p.Key).ToFrozenSet(StringComparer.Ordinal));

    /// <summary>The scheme of <paramref name="url"/> in lower case (before <c>://</c>); empty when it has none.</summary>
    public static string SchemeOf(string url)
    {
        ArgumentNullException.ThrowIfNull(url);
        int end = url.IndexOf("://", StringComparison.Ordinal);
        return end <= 0 ? "" : url[..end].ToLowerInvariant();
    }

    /// <summary>The kind of store <paramref name="scheme"/> (in lower case) names; <see cref="CloudKind.None"/> for another.</summary>
    public static CloudKind KindOfScheme(string scheme) => Kinds.GetValueOrDefault(scheme);

    /// <summary>The kind of store the scheme of <paramref name="url"/> names; <see cref="CloudKind.None"/> for a local path or another scheme.</summary>
    public static CloudKind KindOf(string url) => KindOfScheme(SchemeOf(url));

    /// <summary>
    /// Why <paramref name="url"/> cannot be read when its scheme is another spelling of a store's (Google Cloud Storage is
    /// <c>gs://</c> to the engine's object store, as to Google's tools and Spark, not <c>gcs://</c>); null for any other.
    /// </summary>
    public static string? MisspelledScheme(string url) => SchemeOf(url) == "gcs"
        ? $"'{url}' names Google Cloud Storage as gcs://, which the engine's object store does not read: write it as gs://{url["gcs://".Length..]}"
        : null;

    /// <summary>The schemes of <paramref name="kind"/> (none for <see cref="CloudKind.None"/>).</summary>
    public static FrozenSet<string> SchemesOf(CloudKind kind) => SchemesByKind.GetValueOrDefault(kind) ?? FrozenSet<string>.Empty;
}
