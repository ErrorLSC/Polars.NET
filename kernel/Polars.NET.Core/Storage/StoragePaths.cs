using Kaminari.Seseragi.Lakehouse.Storage;

namespace Polars.NET.Core.Storage;

/// <summary>Locations of tables and their files: URLs (cloud locations) and local paths.</summary>
internal static class StoragePaths
{
    /// <summary>Whether <paramref name="path"/> is a URL (a cloud location) rather than a local path.</summary>
    public static bool IsUrl(string path) => path.Contains("://", StringComparison.Ordinal);

    /// <summary>
    /// A table's location as its storage is opened: a <c>file:</c> URI as the local path its plain text names (as
    /// Hadoop's <c>Path</c> reads one: <c>file:///tmp/a%41</c> is the directory <c>a%41</c>), any other as it is.
    /// </summary>
    public static string TableLocation(string location) =>
        StorageLocations.IsFileUri(location) ? StorageLocations.LocalPathOf(location) : location;

    /// <summary>
    /// A file's location from a table's root and a plain path (<see cref="StorageLocations"/>): an absolute URL or local
    /// path as it is, a <c>file:</c> URI as its local path, a relative path joined to the root.
    /// </summary>
    public static string Combine(string root, string relative)
    {
        // A local file by its URI (a shallow clone's, a deletion vector's): file:/dir/f as Spark writes it, file:///dir/f.
        if (StorageLocations.IsFileUri(relative)) return StorageLocations.LocalPathOf(relative);
        if (IsUrl(relative) || Path.IsPathRooted(relative)) return relative;
        return IsUrl(root)
            ? root.TrimEnd('/') + "/" + relative
            : Path.Combine(root, relative.Replace('/', Path.DirectorySeparatorChar));
    }
}
