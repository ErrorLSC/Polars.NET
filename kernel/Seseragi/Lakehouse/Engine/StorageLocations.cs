using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Lakehouse.Engine;

/// <summary>
/// The paths of a table's files in the two forms they come in. A file system (<see cref="IFileSystem"/>), the
/// engine and Iceberg's metadata take them as plain text: a path relative to the table, a URL
/// (<c>s3://bucket/dir/a b%.parquet</c>), a <c>file:</c> URI or a rooted local path, never percent-decoded. A Delta log
/// writes them percent-encoded (URI paths): they are decoded once where they are read from it, and encoded where they
/// are written to it.
/// </summary>
internal static class StorageLocations
{
    /// <summary>Whether a path is a local file's <c>file:</c> URI (<c>file:/dir/f</c> as Spark writes it, <c>file:///dir/f</c>).</summary>
    public static bool IsFileUri(string path) => path.StartsWith("file:", StringComparison.OrdinalIgnoreCase);

    /// <summary>Whether a path is absolute (a URL, a <c>file:</c> URI or a rooted local path) rather than relative to a table.</summary>
    public static bool IsAbsolute(string path) => path.Contains("://", StringComparison.Ordinal) || IsFileUri(path) || Path.IsPathRooted(path);

    /// <summary>The local path of a plain <c>file:</c> URI: its host dropped, nothing decoded (<c>file:/C:/dir</c> is <c>C:/dir</c>).</summary>
    public static string LocalPathOf(string fileUri)
    {
        string rest = fileUri["file:".Length..];
        if (rest.StartsWith("//", StringComparison.Ordinal))
        {
            int slash = rest.IndexOf('/', 2);
            rest = slash < 0 ? "/" : rest[slash..];
        }
        return rest.Length > 2 && rest[0] == '/' && rest[2] == ':' ? rest[1..] : rest;
    }

    /// <summary>
    /// A location as locations compare: a <c>file:</c> URI as its local path (<see cref="LocalPathOf"/>), without a
    /// trailing slash (the root stays <c>/</c>); any other location as it is, trimmed.
    /// </summary>
    public static string Comparable(string location)
    {
        string l = location.Trim();
        if (IsFileUri(l)) l = LocalPathOf(l);
        string trimmed = l.TrimEnd('/');
        return trimmed.Length == 0 && l.Length > 0 ? "/" : trimmed;
    }

    /// <summary>
    /// A plain relative path as a Delta log writes it: each segment percent-encoded (UTF-8), but <c>=</c> (a partition
    /// directory's, which Spark writes so).
    /// </summary>
    public static string Encode(string relative) => PercentEncoding.Encode(relative, encodeSlash: false, encodeEquals: false);

    /// <summary>
    /// A plain absolute location as Spark (Hadoop's <c>Path.toUri</c>) names it in a Delta log: a URL with its path
    /// quoted, a local path or <c>file:</c> URI as <c>file:/dir</c> with its path quoted, as <c>java.net.URI</c>
    /// quotes a path (<see cref="PercentEncoding.JavaUriPath"/>).
    /// </summary>
    public static string EncodeAbsolute(string location)
    {
        if (!IsFileUri(location) && UrlParts.TryParse(location, out UrlParts url))
            return url.Path.IsEmpty ? location : string.Concat(url.Root, PercentEncoding.JavaUriPath(url.Path.ToString()));
        string local = (IsFileUri(location) ? LocalPathOf(location) : location).Replace('\\', '/');
        return "file:" + PercentEncoding.JavaUriPath(local.StartsWith('/') ? local : "/" + local);
    }

    /// <summary>Whether <paramref name="path"/> is a URL (a cloud location) rather than a local path.</summary>
    public static bool IsUrl(string path) => path.Contains("://", StringComparison.Ordinal);

    /// <summary>
    /// A table's location as its storage is opened: a <c>file:</c> URI as the local path its plain text names (as
    /// Hadoop's <c>Path</c> reads one: <c>file:///tmp/a%41</c> is the directory <c>a%41</c>), any other as it is.
    /// </summary>
    public static string TableLocation(string location) =>
        IsFileUri(location) ? LocalPathOf(location) : location;

    /// <summary>A table's location as an absolute root: a URL without its trailing slash, a local directory (or its <c>file:</c> URI) by its full path.</summary>
    public static string Root(string location) => TableLocation(location) is var at && IsUrl(at)
        ? at.TrimEnd('/')
        : Path.GetFullPath(at).TrimEnd(Path.DirectorySeparatorChar);

    /// <summary>
    /// A file's location from a table's root and a plain path: an absolute URL or local
    /// path as it is, a <c>file:</c> URI as its local path, a relative path joined to the root.
    /// </summary>
    public static string Combine(string root, string relative)
    {
        // A local file by its URI (a shallow clone's, a deletion vector's): file:/dir/f as Spark writes it, file:///dir/f.
        if (IsFileUri(relative)) return LocalPathOf(relative);
        if (IsUrl(relative) || Path.IsPathRooted(relative)) return relative;
        return IsUrl(root)
            ? root.TrimEnd('/') + "/" + relative
            : Path.Combine(root, relative.Replace('/', Path.DirectorySeparatorChar));
    }
}
