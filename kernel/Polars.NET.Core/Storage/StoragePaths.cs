namespace Polars.NET.Core.Storage;

/// <summary>Locations of tables and their files: URLs (cloud locations) and local paths.</summary>
internal static class StoragePaths
{
    /// <summary>Whether <paramref name="path"/> is a URL (a cloud location) rather than a local path.</summary>
    public static bool IsUrl(string path) => path.Contains("://", StringComparison.Ordinal);

    /// <summary>
    /// A file's location from a table's root and a path the table's metadata gives: an absolute URL or local path as it
    /// is, a (decoded) <c>file:</c> URI as its local path, a relative path joined to the root.
    /// </summary>
    public static string Combine(string root, string relative)
    {
        // A local file by its URI (a shallow clone's, a deletion vector's): file:/dir/f as Spark writes it, file:///dir/f.
        if (relative.StartsWith("file:", StringComparison.Ordinal)) return LocalPathOf(relative);
        if (IsUrl(relative) || Path.IsPathRooted(relative)) return relative;
        return IsUrl(root)
            ? root.TrimEnd('/') + "/" + relative
            : Path.Combine(root, relative.Replace('/', Path.DirectorySeparatorChar));

        // The local path of a (decoded) file: URI, its host dropped.
        static string LocalPathOf(string uri)
        {
            string rest = uri["file:".Length..];
            if (rest.StartsWith("//", StringComparison.Ordinal))
            {
                int slash = rest.IndexOf('/', 2);
                rest = slash < 0 ? "/" : rest[slash..];
            }
            // file:/C:/dir on Windows.
            return rest.Length > 2 && rest[0] == '/' && rest[2] == ':' ? rest[1..] : rest;
        }
    }
}
