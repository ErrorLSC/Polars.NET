using Kaminari.Seseragi.Lakehouse.Storage;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Files.IO;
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
    // The stores rooted elsewhere by their root, and under RoutingKey (no root) the one of files in several buckets.
    private const string RoutingKey = "\0";
    // Opened in the mode of the call that first needs them (an S3 region asked for asynchronously).
    private readonly OpenedOnce<IWritableFileSystem> _others = new(async (other, async, cancellationToken) => other == RoutingKey
        ? new RoutingFileSystem(async (bucket, a, ct) => (await TableStorage.OpenAsync(bucket, ManagedStores.ForBucket(bucket, cloud), a, ct).ConfigureAwait(false)).Store)
        : (await TableStorage.OpenAsync(StorageLocations.Combine("", other), cloud, async, cancellationToken).ConfigureAwait(false)).Store);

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
    public IWritableFileSystem Files(TableLocations locations) => DualMode.Sync(FilesAsync(locations, async: false, default));

    /// <inheritdoc cref="Files"/>
    /// <remarks>A store rooted elsewhere is opened in the mode given, when first needed.</remarks>
    public async ValueTask<IWritableFileSystem> FilesAsync(TableLocations locations, bool async, CancellationToken cancellationToken)
    {
        if (locations.SpansBuckets) return Routing();
        return PathTables.SameLocation(locations.Root, root) ? store : await _others.GetAsync(locations.Root, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Where a file of the table (by its location as the metadata names it) is read: through the store of its bucket
    /// when it is in one (wherever the table's other files are), else through the table's storage below its location.
    /// </summary>
    public (IFileSystem FileSystem, string Path) Reading(string location, TableLocations locations) =>
        DualMode.Sync(ReadingAsync(location, locations, async: false, default));

    /// <inheritdoc cref="Reading"/>
    public async ValueTask<(IFileSystem FileSystem, string Path)> ReadingAsync(string location, TableLocations locations, bool async, CancellationToken cancellationToken)
    {
        string resolved = StorageLocations.Combine(root, location);
        return StorageLocations.IsUrl(resolved)
            ? (Routing(), resolved)
            : (await FilesAsync(locations, async, cancellationToken).ConfigureAwait(false), locations.Relative(location));
    }

    /// <summary>
    /// Where a file of the table (by its location as the metadata names it) is written or deleted: through the store of
    /// its bucket when it is in one, else through the table's storage below its root; null for a local file outside it.
    /// </summary>
    public (IWritableFileSystem FileSystem, string Path)? Placing(string location, TableLocations locations)
    {
        string resolved = StorageLocations.Combine(root, location);
        if (StorageLocations.IsUrl(resolved)) return (Routing(), resolved);
        return locations.SpansBuckets || PathTables.Relative(location, locations.Root) is not { } relative ? null : (Files(locations), relative);
    }

    private IWritableFileSystem Routing() => _others.Get(RoutingKey);

    public void Dispose()
    {
        try
        {
            _others.Dispose();
        }
        finally
        {
            (store as IDisposable)?.Dispose();
        }
    }
}
