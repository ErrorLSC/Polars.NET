using System.Text;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;
using Kaminari.Seseragi.Lakehouse.Storage;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>
/// Where a table's new files go, as Iceberg's Java library places them (<c>LocationProviders</c>, 1.12): data files
/// under <c>write.data.path</c> (else <c>{location}/data</c>), in their partition's directory; with
/// <c>write.object-storage.enabled</c> under 20 bits of a murmur3 hash of their name first (four directories, so
/// that object stores spread them), the table's namespace and name after the hash when the data path lies outside the
/// table's location; manifests and manifest lists under <c>write.metadata.path</c> (else <c>{location}/metadata</c>).
/// The files are written through a store rooted at the deepest directory holding all three (<see cref="Root"/>).
/// </summary>
internal sealed class TableLocations
{
    private readonly bool _objectStore, _partitionPaths;
    private readonly string? _context;

    private TableLocations(string table, string data, string metadata, bool objectStore, bool partitionPaths)
    {
        (Table, Data, Metadata, _objectStore, _partitionPaths) = (table, data, metadata, objectStore, partitionPaths);
        // Outside the table's location, a hash alone would mix the files of tables: its namespace and name follow it.
        if (objectStore && !Under(StorageLocations.Comparable(data), StorageLocations.Comparable(table)))
        {
            string[] parts = StorageLocations.Comparable(table).Split('/', StringSplitOptions.RemoveEmptyEntries);
            _context = parts.Length >= 2 ? $"{parts[^2]}/{parts[^1]}" : parts.LastOrDefault();
        }
        Root = CommonRoot(table, [data, metadata]);
    }

    /// <summary>The table's location (no trailing slash), as its metadata names it.</summary>
    public string Table { get; }

    /// <summary>The directory data files go under.</summary>
    public string Data { get; }

    /// <summary>The directory manifests and manifest lists go under.</summary>
    public string Metadata { get; }

    /// <summary>
    /// The deepest directory holding the table's location, its data and its metadata: the store's root. Empty when they
    /// lie in several buckets: the store then routes each URL to its bucket (<see cref="Engine.RoutingFileSystem"/>).
    /// </summary>
    public string Root { get; }

    /// <summary>Whether the table's files go to several buckets (<see cref="Root"/> is empty, locations are named by URL).</summary>
    public bool SpansBuckets => Root.Length == 0;

    /// <summary>The locations of a table's new files, from its location and properties.</summary>
    /// <exception cref="IcebergException">A property names a place this writer does not write to (a deprecated one, or a
    /// local directory for a table in a bucket, or the other way round).</exception>
    public static TableLocations Of(TableMetadata m)
    {
        IReadOnlyDictionary<string, string> p = m.Properties;
        string table = m.Location.TrimEnd('/');
        foreach (string deprecated in (string[])["write.object-storage.path", "write.folder-storage.path"])
        {
            if (p.ContainsKey(deprecated))
                throw new IcebergException($"The table's property {deprecated} is deprecated (Iceberg's Java library refuses it too): set write.data.path instead.");
        }
        string data = p.TryGetValue("write.data.path", out string? d) && !string.IsNullOrWhiteSpace(d) ? d.Trim().TrimEnd('/') : table + "/data";
        string metadata = p.TryGetValue("write.metadata.path", out string? md) && !string.IsNullOrWhiteSpace(md) ? md.Trim().TrimEnd('/') : table + "/metadata";
        bool objectStore = p.TryGetValue("write.object-storage.enabled", out string? o) && o.Trim().Equals("true", StringComparison.OrdinalIgnoreCase);
        bool partitionPaths = !(p.TryGetValue("write.object-storage.partitioned-paths", out string? pp) && pp.Trim().Equals("false", StringComparison.OrdinalIgnoreCase));
        return new TableLocations(table, data, metadata, objectStore, partitionPaths);
    }

    /// <summary>
    /// The location of a new data file: <paramref name="partitionPath"/> (the partition's directory, as
    /// <c>PartitionSpec.partitionToPath</c> names it; null for an unpartitioned table) and <paramref name="fileName"/>.
    /// </summary>
    public string DataFile(string? partitionPath, string fileName)
    {
        if (!_objectStore) return partitionPath is null ? $"{Data}/{fileName}" : $"{Data}/{partitionPath}/{fileName}";
        string name = partitionPath is not null && _partitionPaths ? $"{partitionPath}/{fileName}" : fileName;
        string hash = Hash(name);
        if (_context is not null) return $"{Data}/{hash}/{_context}/{name}";
        return _partitionPaths ? $"{Data}/{hash}/{name}" : $"{Data}/{hash}-{name}";
    }

    /// <summary>The location of a new manifest or manifest list.</summary>
    public string MetadataFile(string fileName) => $"{Metadata}/{fileName}";

    /// <summary>A location under <see cref="Root"/>, relative to it (as the store names it; the URL itself when the
    /// table's files go to several buckets).</summary>
    /// <exception cref="IcebergException">The location is not under the root.</exception>
    public string Relative(string location)
    {
        if (SpansBuckets)
        {
            return location.Contains("://", StringComparison.Ordinal) && !location.StartsWith("file:", StringComparison.Ordinal) ? location.Trim()
                : throw new IcebergException($"The file '{location}' is not in a bucket, where this table's files are written.");
        }
        string plain = StorageLocations.Comparable(location), root = StorageLocations.Comparable(Root);
        return Under(plain, root) ? plain[(root == "/" ? 1 : root.Length + 1)..]
            : throw new IcebergException($"The file '{location}' lies outside {Root}, where this table's files are written.");
    }

    /// <summary>A manifest as a store rooted at <see cref="Root"/> names it (<see cref="Relative(string)"/>), to read its entries.</summary>
    public ManifestFile Relative(ManifestFile manifest) => manifest with { Path = Relative(manifest.Path) };

    /// <summary>A name's directories of entropy: 20 bits of its murmur3 hash (UTF-8), as <c>0101/0110/1001/10110001</c>.</summary>
    internal static string Hash(string name)
    {
        int hash = IcebergBuckets.Hash(Encoding.UTF8.GetBytes(name));
        string bits = Convert.ToString(hash | int.MinValue, 2)[12..];
        return $"{bits[..4]}/{bits[4..8]}/{bits[8..12]}/{bits[12..]}";
    }

    private static bool Under(string path, string directory) => directory == "/"
        ? path.Length > 1 && path[0] == '/'
        : path.Length > directory.Length && path.StartsWith(directory, StringComparison.Ordinal) && path[directory.Length] == '/';

    /// <summary>
    /// The deepest directory of <paramref name="table"/> holding <paramref name="others"/> too, in the table's form;
    /// empty when they lie in several buckets.
    /// </summary>
    /// <exception cref="IcebergException">Local directories and buckets are mixed.</exception>
    private static string CommonRoot(string table, string[] others)
    {
        string root = StorageLocations.Comparable(table);
        foreach (string other in others.Select(StorageLocations.Comparable))
        {
            while (root.Length > 0 && other != root && !Under(other, root))
            {
                int slash = root.LastIndexOf('/');
                root = slash <= 0 ? "" : root[..slash];
            }
        }
        // A bucket at least (scheme://bucket), or a local directory; files in several buckets are named by URL.
        static bool InBucket(string location) => StorageLocations.Comparable(location).Contains("://", StringComparison.Ordinal);
        if (others.Any(o => InBucket(o) != InBucket(table)))
            throw new IcebergException($"The table at {table} writes its files to {string.Join(" and ", others)}: local directories and buckets cannot be mixed.");
        if (InBucket(table))
        {
            if (!UrlParts.TryParse(root, out UrlParts url) || url.Authority.IsEmpty && url.Path.IsEmpty) return "";
        }
        else if (root.Length == 0)
        {
            root = "/";
        }
        return table.StartsWith("file:", StringComparison.Ordinal) && root.StartsWith('/') ? "file:" + root : root;
    }
}
