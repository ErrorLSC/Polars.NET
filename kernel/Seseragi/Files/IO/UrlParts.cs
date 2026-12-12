namespace Kaminari.Seseragi.Files.IO;

/// <summary>
/// The parts of a URL as the stores name files, <c>scheme://authority/path</c> (<c>s3://bucket/dir/x.parquet</c>):
/// where each ends, nothing decoded and nothing copied. A text without a scheme before <c>://</c> is no URL.
/// </summary>
internal readonly ref struct UrlParts
{
    private readonly ReadOnlySpan<char> _url;
    private readonly int _schemeEnd, _authorityEnd;

    private UrlParts(ReadOnlySpan<char> url, int schemeEnd)
    {
        _url = url;
        _schemeEnd = schemeEnd;
        int slash = url[(schemeEnd + 3)..].IndexOf('/');
        _authorityEnd = slash < 0 ? url.Length : schemeEnd + 3 + slash;
    }

    /// <summary>The parts of <paramref name="url"/>; false when it has no scheme (a local path, a relative one).</summary>
    public static bool TryParse(ReadOnlySpan<char> url, out UrlParts parts)
    {
        int end = url.IndexOf("://", StringComparison.Ordinal);
        parts = end > 0 ? new UrlParts(url, end) : default;
        return end > 0;
    }

    /// <summary>The scheme as written (<c>s3</c>, <c>S3A</c>).</summary>
    public ReadOnlySpan<char> Scheme => _url[.._schemeEnd];

    /// <summary>The scheme in lower case.</summary>
    public string LowerScheme => Scheme.ToString().ToLowerInvariant();

    /// <summary>The authority: a bucket, a container (with its account), a host; may be empty.</summary>
    public ReadOnlySpan<char> Authority => _url[(_schemeEnd + 3).._authorityEnd];

    /// <summary>The scheme and authority (<c>s3://bucket</c>).</summary>
    public ReadOnlySpan<char> Root => _url[.._authorityEnd];

    /// <summary>The path after the authority, from its <c>/</c> (empty when there is none).</summary>
    public ReadOnlySpan<char> Path => _url[_authorityEnd..];

    /// <summary>The path without its leading <c>/</c>: an object's key.</summary>
    public ReadOnlySpan<char> Key => Path.IsEmpty ? Path : Path[1..];
}
