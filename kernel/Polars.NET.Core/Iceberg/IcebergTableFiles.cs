using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Storage;

namespace Polars.NET.Core.Iceberg;

/// <summary>
/// A table's storage as writes use it: rooted at its location, that location as the metadata names it, the settings to
/// read and write its files with, and the location as the caller named it (for messages); a store rooted elsewhere, for
/// files the table's properties place outside its location, is opened when first asked for and disposed with it.
/// Thread-safe: a compaction writes several groups of files at once.
/// </summary>
internal sealed class IcebergTableFiles(IWritableFileSystem store, string root, CloudArgs cloud, string location) : IDisposable
{
    private readonly object _lock = new();
    private readonly Dictionary<string, IWritableFileSystem> _others = new(StringComparer.Ordinal);

    public IWritableFileSystem Store => store;

    public string Root => root;

    public CloudArgs Cloud => cloud;

    public string Location => location;

    /// <summary>The catalog that plans the table's scans (server-side planning); null when they are planned from the manifests.</summary>
    public IRemotePlanner? Planner { get; init; }

    /// <summary>
    /// The storage the table's new files are written through: rooted at <see cref="TableLocations.Root"/>, or routing
    /// each URL to its bucket when the files go to several (one provider's, read and written with the table's settings).
    /// </summary>
    public IWritableFileSystem Files(TableLocations locations)
    {
        if (locations.SpansBuckets) return Routing();
        if (PathTables.SameLocation(locations.Root, root)) return store;
        lock (_lock)
        {
            if (_others.TryGetValue(locations.Root, out IWritableFileSystem? known)) return known;
        }
        // Opened outside the lock: opening may ask where the bucket is (an S3 region lookup), which holds up no other
        // file's storage. Two first writes there may both open it: the first kept is used, the other disposed.
        IWritableFileSystem opened = TableStorage.Open(StoragePaths.Combine("", locations.Root), cloud).Store;
        IWritableFileSystem? other;
        lock (_lock)
        {
            if (!_others.TryGetValue(locations.Root, out other)) _others[locations.Root] = other = opened;
        }
        if (!ReferenceEquals(other, opened)) (opened as IDisposable)?.Dispose();
        return other;
    }

    /// <summary>
    /// Where a file of the table (by its location as the metadata names it) is read: through the store of its bucket
    /// when it is in one (wherever the table's other files are), else through the table's storage below its location.
    /// </summary>
    public (IFileSystem FileSystem, string Path) Reading(string location, TableLocations locations)
    {
        string resolved = StoragePaths.Combine(root, location);
        return StoragePaths.IsUrl(resolved) ? (Routing(), resolved) : (Files(locations), locations.Relative(location));
    }

    /// <summary>
    /// Where a file of the table (by its location as the metadata names it) is written or deleted: through the store of
    /// its bucket when it is in one, else through the table's storage below its root; null for a local file outside it.
    /// </summary>
    public (IWritableFileSystem FileSystem, string Path)? Placing(string location, TableLocations locations)
    {
        string resolved = StoragePaths.Combine(root, location);
        if (StoragePaths.IsUrl(resolved)) return (Routing(), resolved);
        return locations.SpansBuckets || PathTables.Relative(location, locations.Root) is not { } relative ? null : (Files(locations), relative);
    }

    private RoutingFileSystem Routing()
    {
        lock (_lock)
        {
            if (!_others.TryGetValue("", out IWritableFileSystem? routing))
                _others[""] = routing = new RoutingFileSystem(bucket => TableStorage.Open(bucket, ManagedStores.ForBucket(bucket, cloud)).Store);
            return (RoutingFileSystem)routing;
        }
    }

    public void Dispose()
    {
        lock (_lock)
        {
            foreach (IWritableFileSystem other in _others.Values) (other as IDisposable)?.Dispose();
        }
        (store as IDisposable)?.Dispose();
    }
}
