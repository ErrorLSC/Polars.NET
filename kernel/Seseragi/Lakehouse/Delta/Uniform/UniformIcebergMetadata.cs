namespace Kaminari.Seseragi.Lakehouse.Delta.Uniform;

/// <summary>
/// Where a Delta table with UniForm Iceberg keeps its Iceberg metadata, as its catalog records it with each commit
/// (Unity Catalog's <c>uniform.iceberg</c>): the metadata file, the Delta version it was converted from, and when.
/// </summary>
/// <param name="MetadataLocation">The Iceberg metadata file (a URI, as Delta's converter writes it: <c>file:/…</c>, <c>s3://…</c>).</param>
/// <param name="ConvertedDeltaVersion">The Delta version the metadata holds.</param>
/// <param name="ConvertedDeltaTimestamp">When the conversion was made, in milliseconds since the epoch.</param>
/// <param name="BaseConvertedDeltaVersion">The Delta version of the Iceberg metadata it was made on; null for the first.</param>
public sealed record UniformIcebergMetadata(
    string MetadataLocation, long ConvertedDeltaVersion, long ConvertedDeltaTimestamp, long? BaseConvertedDeltaVersion = null);

/// <summary>
/// Locations as Hadoop's <c>Path.toString</c> writes them, which is how Delta's Iceberg converter names a table's files
/// in Iceberg metadata: the path decoded (no percent escapes), runs of slashes collapsed, no trailing slash, and an
/// empty authority left out (<c>file:///tmp/t</c> is <c>file:/tmp/t</c>). Iceberg removes a file from a table by the
/// exact text of its location, so a file named otherwise than Delta's converter names it would not be found again.
/// </summary>
internal static class HadoopPaths
{
    /// <summary>An absolute location (a URI, or a local path; percent-encoded as a URI) as Hadoop writes it.</summary>
    public static string Of(string location)
    {
        var (prefix, path) = Split(location);
        return prefix + Normalize(path);
    }

    /// <summary>
    /// The location of a file of a Delta table, as Delta's converter resolves it: an absolute URI as it is, a path
    /// relative to the table (as the log writes it, percent-encoded) under <paramref name="table"/> (the table's
    /// location as its catalog gives it, a URI).
    /// </summary>
    public static string Resolve(string table, string logPath)
    {
        if (IsAbsolute(logPath)) return Of(logPath);
        var (prefix, path) = Split(table);
        return prefix + Normalize(path + "/" + Uri.UnescapeDataString(logPath));
    }

    /// <summary>Whether a location names its scheme (<c>s3://…</c>, <c>file:/…</c>).</summary>
    private static bool IsAbsolute(string location)
    {
        int colon = location.IndexOf(':'), slash = location.IndexOf('/');
        return colon > 0 && (slash < 0 || colon < slash);
    }

    /// <summary>A location's scheme and authority as Hadoop writes them (<c>s3://bucket</c>, <c>file:</c>), and its path decoded.</summary>
    private static (string Prefix, string Path) Split(string location)
    {
        string l = location.Trim();
        if (!IsAbsolute(l)) return ("file:", Uri.UnescapeDataString(l));
        int colon = l.IndexOf(':');
        string scheme = l[..colon], rest = l[(colon + 1)..];
        if (!rest.StartsWith("//", StringComparison.Ordinal)) return (scheme + ":", Uri.UnescapeDataString(rest));
        int pathStart = rest.IndexOf('/', 2);
        string authority = pathStart < 0 ? rest[2..] : rest[2..pathStart];
        string path = pathStart < 0 ? "/" : Uri.UnescapeDataString(rest[pathStart..]);
        return (authority.Length == 0 ? scheme + ":" : $"{scheme}://{authority}", path);
    }

    /// <summary>A decoded path with its runs of slashes collapsed and its trailing slash dropped (but the root's).</summary>
    private static string Normalize(string path)
    {
        string joined = string.Join('/', path.Split('/', StringSplitOptions.RemoveEmptyEntries));
        return path.StartsWith('/') ? "/" + joined : joined;
    }
}
