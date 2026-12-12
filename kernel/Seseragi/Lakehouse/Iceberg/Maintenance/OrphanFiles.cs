using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Kaminari.Seseragi.Lakehouse.Storage;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance;

/// <summary>
/// Finds a table's orphan files, as Iceberg's Java library does (<c>DeleteOrphanFiles</c>, 1.12, the
/// <c>remove_orphan_files</c> procedure): the files under the table's location that no metadata reaches and that are
/// older than a cutoff (files of writes still running are young).
/// </summary>
/// <remarks>
/// Reached: the current metadata file and those its metadata log names, <c>metadata/version-hint.text</c>, and of every
/// snapshot its manifest list, its manifests, the data and delete files they name (deleted entries too) and its
/// statistics files. Only the table's location is listed (a <c>write.data.path</c> elsewhere may be shared by other
/// tables); hidden files and directories (a name starting with <c>_</c> or <c>.</c>, but a partition directory of a
/// partition field so named) are passed over. Locations are compared without their scheme where Java's library deems
/// schemes equal (<c>s3</c>, <c>s3a</c>, <c>s3n</c>); a file reached under another bucket or account than the one
/// listed, at the same path, is refused (Java's default prefix-mismatch mode). A table whose <c>gc.enabled</c> is not true is refused.
/// </remarks>
internal static class OrphanFiles
{
    /// <summary>The age a file must pass to be an orphan when the call does not say (three days, as Java's).</summary>
    public static readonly TimeSpan DefaultOlderThan = TimeSpan.FromDays(3);

    /// <summary>The least age accepted: younger files may be those of a write still running (Spark refuses less too).</summary>
    public static readonly TimeSpan LeastOlderThan = TimeSpan.FromHours(24);

    /// <summary>Refuses an age that is too short.</summary>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="olderThan"/> is less than <see cref="LeastOlderThan"/>.</exception>
    public static TimeSpan Checked(TimeSpan? olderThan) => olderThan is { } age && age < LeastOlderThan
        ? throw new ArgumentOutOfRangeException(nameof(olderThan), age,
            "Orphan files are files older than 24 hours at least: a younger file may be one a write still running has made, and removing it would break "
            + "the table that write commits to. Give olderThan of 24 hours or more.")
        : olderThan ?? DefaultOlderThan;

    /// <summary>The orphan files of a table, by their locations (the table's location and their path under it), in order.</summary>
    /// <param name="m">The table's metadata.</param>
    /// <param name="table">The table, as messages name it.</param>
    /// <param name="metadataFile">The current metadata file's location.</param>
    /// <param name="listing">The table's storage, rooted at its location (listed).</param>
    /// <param name="reader">Reads the table's manifest lists and manifests (by their locations).</param>
    /// <param name="cutoffMs">Files modified at or after it are not orphans (milliseconds since the epoch).</param>
    /// <param name="async">Whether to run asynchronously.</param>
    /// <param name="cancellationToken">Cancels the search.</param>
    /// <exception cref="IcebergException">The table's <c>gc.enabled</c> is not true, or a file is reached under another
    /// bucket or account than its location's at the same path.</exception>
    public static async ValueTask<List<string>> FindAsync(TableMetadata m, string table, string metadataFile, IWritableFileSystem listing, IFileSystem reader,
        long cutoffMs, bool async, CancellationToken cancellationToken)
    {
        ExpireSnapshots.RefuseWithoutGc(m, table, "Orphan files of");
        string location = m.Location.TrimEnd('/');
        HashSet<string> hiddenPartitions = new(m.Specs.SelectMany(static s => s.Fields).Select(static f => f.Name).Where(static n => n.StartsWith('_')), StringComparer.Ordinal);
        List<FileEntry> old = [];
        foreach (FileEntry f in await listing.ListAllAsync("", async, cancellationToken).ConfigureAwait(false))
        {
            if (f.LastModified.ToUnixTimeMilliseconds() < cutoffMs && !Hidden(f.Path, hiddenPartitions)) old.Add(f);
        }
        if (old.Count == 0) return [];

        Reached reached = new();
        reached.Add(metadataFile);
        reached.Add($"{location}/metadata/version-hint.text");
        foreach (MetadataLogEntry e in m.MetadataLog) reached.Add(e.MetadataFile);
        foreach (StatisticsFile s in m.Statistics) reached.Add(s.Path);
        HashSet<string> manifests = new(StringComparer.Ordinal);
        foreach (Snapshot s in m.Snapshots)
        {
            if (s.ManifestList is { } list) reached.Add(list);
            foreach (ManifestFile manifest in await ManifestReader.OfSnapshotAsync(reader, s, async, cancellationToken).ConfigureAwait(false))
            {
                if (!manifests.Add(manifest.Path)) continue;
                reached.Add(manifest.Path);
                foreach (ContentFile f in await ManifestReader.ReadEntriesAsync(reader, manifest, null, async, cancellationToken).ConfigureAwait(false)) reached.Add(f.FilePath);
            }
        }

        List<string> orphans = [];
        foreach (FileEntry f in old)
        {
            string at = $"{location}/{f.Path}";
            if (!reached.Holds(at, table)) orphans.Add(at);
        }
        return orphans;
    }

    /// <summary>
    /// Whether a path (relative to the table's location) is hidden: a directory or file whose name starts with
    /// <c>_</c> or <c>.</c>, but a partition directory (<c>name=value</c>) of a partition field whose name starts with <c>_</c>.
    /// </summary>
    internal static bool Hidden(string path, IReadOnlySet<string> hiddenPartitions)
    {
        foreach (string part in path.Split('/'))
        {
            if (part.Length == 0 || part[0] is not ('_' or '.')) continue;
            int equals = part.IndexOf('=');
            if (part[0] == '_' && equals > 0 && hiddenPartitions.Contains(part[..equals])) continue;
            return true;
        }
        return false;
    }

    /// <summary>The locations metadata reaches, keyed as Java compares them.</summary>
    private sealed class Reached
    {
        // By path (scheme and authority left out) the (scheme, authority) prefixes reached at it.
        private readonly Dictionary<string, List<(string Scheme, string Authority)>> _byPath = new(StringComparer.Ordinal);

        public void Add(string location)
        {
            var (scheme, authority, path) = Parts(location);
            if (!_byPath.TryGetValue(path, out var prefixes)) _byPath[path] = prefixes = [];
            if (!prefixes.Contains((scheme, authority))) prefixes.Add((scheme, authority));
        }

        /// <exception cref="IcebergException">The path is reached, but under another bucket or account.</exception>
        public bool Holds(string location, string table)
        {
            var (scheme, authority, path) = Parts(location);
            if (!_byPath.TryGetValue(path, out var prefixes)) return false;
            if (prefixes.Contains((scheme, authority))) return true;
            var (otherScheme, otherAuthority) = prefixes[0];
            throw new IcebergException($"The file '{location}' of the table {table} is listed under '{scheme}://{authority}', but its metadata reaches the "
                                       + $"same path under '{otherScheme}://{otherAuthority}': whether it is an orphan is not known, so no orphan file is "
                                       + "removed. Check where the table's files are.");
        }

        /// <summary>
        /// A location's scheme (Java's equal schemes as one: <c>s3a</c> and <c>s3n</c> as <c>s3</c>; a local path none),
        /// its authority (bucket, account) and its path.
        /// </summary>
        private static (string Scheme, string Authority, string Path) Parts(string location)
        {
            string l = location.Trim();
            int sep = l.IndexOf("://", StringComparison.Ordinal);
            if (sep < 0 || StorageLocations.IsFileUri(l)) return ("", "", StorageLocations.Comparable(l));
            string scheme = l[..sep].ToLowerInvariant() switch
            {
                "s3a" or "s3n" => "s3",
                var s => s,
            };
            string rest = l[(sep + 3)..];
            int slash = rest.IndexOf('/');
            return slash < 0 ? (scheme, rest, "/") : (scheme, rest[..slash], rest[slash..]);
        }
    }
}
