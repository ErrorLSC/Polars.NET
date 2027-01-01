using Kaminari.Seseragi.Lakehouse.Storage;
using System.Globalization;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Polars.NET.Core.Arrow;
using Polars.NET.Core.Delta;
using Kaminari.Sazanami.Concurrency;
using Polars.NET.Core.Storage;

namespace Polars.NET.Core.Iceberg;

/// <summary>A field of a table's partition spec.</summary>
/// <param name="Column">The source column, dotted for a nested one (several joined by commas for a multi-argument transform;
/// <c>&lt;field N&gt;</c> for a column the current schema no longer has).</param>
/// <param name="Transform">The transform's kind: identity, bucket, truncate, year, month, day, hour, void, or unknown.</param>
/// <param name="Parameter">A bucket's count or a truncation's width; null for the other transforms.</param>
/// <param name="Name">The partition field's name.</param>
public sealed record IcebergPartitionInfo(string Column, string Transform, int? Parameter, string Name);

/// <summary>A field of a table's sort order.</summary>
/// <param name="Column">The source column, dotted for a nested one (<c>&lt;field N&gt;</c> for a column the current schema no longer has).</param>
/// <param name="Transform">The transform's kind: identity, bucket, truncate, year, month, day, hour, void, or unknown.</param>
/// <param name="Parameter">A bucket's count or a truncation's width; null for the other transforms.</param>
/// <param name="Descending">Whether the values sort in descending order.</param>
/// <param name="NullsFirst">Whether nulls come first.</param>
public sealed record IcebergSortInfo(string Column, string Transform, int? Parameter, bool Descending, bool NullsFirst);

/// <summary>What a table's metadata tells about it (see the APIs' <c>IcebergTableDetail</c>).</summary>
public sealed record IcebergDetailInfo(
    string? Id, string Location, string? MetadataLocation, int FormatVersion, DateTimeOffset LastModified, long? CurrentSnapshotId,
    int SnapshotCount, IReadOnlyList<IcebergPartitionInfo> PartitionBy, IReadOnlyList<IcebergSortInfo> SortOrder, long? NumFiles, long? SizeInBytes, long? NumRecords,
    IReadOnlyDictionary<string, string> Properties, IReadOnlyList<string> Branches, IReadOnlyList<string> Tags);

/// <summary>The detail of an Iceberg table: at a path, or as a catalog loads it.</summary>
public static class IcebergKernelDetail
{
    /// <summary>The detail of the table at <paramref name="location"/> (its directory or a metadata file), at its current metadata.</summary>
    /// <exception cref="IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="IcebergException">Its metadata cannot be read.</exception>
    public static IcebergDetailInfo Detail(string location, CloudArgs? cloud = null) => DualMode.Sync(DetailAsync(location, cloud, async: false, default));

    /// <inheritdoc cref="Detail"/>
    /// <param name="async">Whether the metadata is read asynchronously.</param>
    public static async ValueTask<IcebergDetailInfo> DetailAsync(string location, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(location);
        cloud = (cloud ?? CloudArgs.Local).WithProviderFrom(location);
        (string root, string? metadataFile) = IcebergKernelScan.Split(location.Trim());
        IFileSystem fileSystem = StorageLocations.IsUrl(root)
            ? await ObjectStoreFileSystem.OpenCoreAsync(root, cloud, null, async, cancellationToken).ConfigureAwait(false)
            : new LocalFileSystem(root);
        try
        {
            (TableMetadata metadata, string path) = await MetadataFiles.LoadAsync(fileSystem, metadataFile, async, cancellationToken).ConfigureAwait(false);
            // The file as a reader (or a catalog registering the table) opens it: the loader names it under the root.
            return Of(metadata, StorageLocations.Combine(root, path));
        }
        finally
        {
            (fileSystem as IDisposable)?.Dispose();
        }
    }

    /// <summary>
    /// The snapshots of the table at <paramref name="location"/>, as Spark's <c>snapshots</c> metadata table lists them
    /// (in the metadata's order): <c>committed_at</c> (UTC, microseconds), <c>snapshot_id</c>, <c>parent_id</c>,
    /// <c>operation</c>, <c>manifest_list</c> and <c>summary</c> (a map of the rest of the summary).
    /// </summary>
    /// <exception cref="IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="IcebergException">Its metadata cannot be read.</exception>
    public static DataFrameHandle Snapshots(string location, CloudArgs? cloud = null) => DualMode.Sync(SnapshotsAsync(location, cloud, async: false, default));

    /// <inheritdoc cref="Snapshots(string, CloudArgs?)"/>
    /// <param name="async">Whether the metadata is read asynchronously.</param>
    public static async ValueTask<DataFrameHandle> SnapshotsAsync(string location, CloudArgs? cloud, bool async, CancellationToken cancellationToken) =>
        Snapshots(await MetadataAsync(location, cloud, async, cancellationToken).ConfigureAwait(false));

    /// <summary>
    /// The branches and tags of the table at <paramref name="location"/>, as Spark's <c>refs</c> metadata table lists them
    /// (sorted by name): <c>name</c>, <c>type</c> (<c>BRANCH</c> or <c>TAG</c>), <c>snapshot_id</c>,
    /// <c>max_reference_age_in_ms</c>, <c>min_snapshots_to_keep</c> and <c>max_snapshot_age_in_ms</c> (null: not set).
    /// </summary>
    /// <exception cref="IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="IcebergException">Its metadata cannot be read.</exception>
    public static DataFrameHandle Refs(string location, CloudArgs? cloud = null) => DualMode.Sync(RefsAsync(location, cloud, async: false, default));

    /// <inheritdoc cref="Refs(string, CloudArgs?)"/>
    /// <param name="async">Whether the metadata is read asynchronously.</param>
    public static async ValueTask<DataFrameHandle> RefsAsync(string location, CloudArgs? cloud, bool async, CancellationToken cancellationToken) =>
        Refs(await MetadataAsync(location, cloud, async, cancellationToken).ConfigureAwait(false));

    /// <summary>
    /// When each snapshot became the table's current one, as Spark's <c>history</c> metadata table lists the snapshot log:
    /// <c>made_current_at</c> (UTC, microseconds), <c>snapshot_id</c>, <c>parent_id</c> and <c>is_current_ancestor</c>
    /// (whether it is the current snapshot or an ancestor of it: false for one a rollback left).
    /// </summary>
    /// <exception cref="IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="IcebergException">Its metadata cannot be read.</exception>
    public static DataFrameHandle History(string location, CloudArgs? cloud = null) => DualMode.Sync(HistoryAsync(location, cloud, async: false, default));

    /// <inheritdoc cref="History(string, CloudArgs?)"/>
    /// <param name="async">Whether the metadata is read asynchronously.</param>
    public static async ValueTask<DataFrameHandle> HistoryAsync(string location, CloudArgs? cloud, bool async, CancellationToken cancellationToken) =>
        History(await MetadataAsync(location, cloud, async, cancellationToken).ConfigureAwait(false));

    /// <summary>The metadata of the table at a location (its directory, or one of its metadata files).</summary>
    private static async ValueTask<TableMetadata> MetadataAsync(string location, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(location);
        cloud = (cloud ?? CloudArgs.Local).WithProviderFrom(location);
        (string root, string? metadataFile) = IcebergKernelScan.Split(location.Trim());
        IFileSystem fileSystem = StorageLocations.IsUrl(root)
            ? await ObjectStoreFileSystem.OpenCoreAsync(root, cloud, null, async, cancellationToken).ConfigureAwait(false)
            : new LocalFileSystem(root);
        try
        {
            return (await MetadataFiles.LoadAsync(fileSystem, metadataFile, async, cancellationToken).ConfigureAwait(false)).Metadata;
        }
        finally
        {
            (fileSystem as IDisposable)?.Dispose();
        }
    }

    internal static DataFrameHandle Refs(TableMetadata metadata) => Frame(MetadataTables.Refs(metadata));

    internal static DataFrameHandle History(TableMetadata metadata) => Frame(MetadataTables.History(metadata));

    internal static DataFrameHandle Snapshots(TableMetadata metadata) => Frame(MetadataTables.Snapshots(metadata));

    // (The batch is let go.)
    private static DataFrameHandle Frame(Apache.Arrow.RecordBatch batch)
    {
        using (batch) return ArrowStreamInterop.ImportEagerStrict([batch], batch.Schema);
    }

    /// <summary>The detail of a table from its metadata.</summary>
    internal static IcebergDetailInfo Of(TableMetadata metadata, string? metadataLocation)
    {
        IcebergSchema schema = metadata.CurrentSchema;
        PartitionSpec spec = metadata.Specs.FirstOrDefault(s => s.SpecId == metadata.DefaultSpecId) ?? new PartitionSpec(metadata.DefaultSpecId, []);
        IcebergPartitionInfo[] partitionBy = [.. spec.Fields.Select(f => new IcebergPartitionInfo(
            string.Join(',', f.SourceIds.Select(id => schema.PathOf(id) ?? $"<field {id}>")),
            f.Transform.Kind.ToString().ToLowerInvariant(),
            f.Transform.Kind is TransformKind.Bucket or TransformKind.Truncate ? f.Transform.Parameter : null,
            f.Name))];
        IcebergSortInfo[] sortOrder = [.. Kaminari.Seseragi.Lakehouse.Iceberg.Writing.SortOrders.Default(metadata).Fields.Select(f => new IcebergSortInfo(
            string.Join(',', f.SourceIds.Select(id => schema.PathOf(id) ?? $"<field {id}>")),
            f.Transform.Kind.ToString().ToLowerInvariant(),
            f.Transform.Kind is TransformKind.Bucket or TransformKind.Truncate ? f.Transform.Parameter : null,
            f.Descending, f.NullsFirst))];
        Snapshot? current = metadata.CurrentSnapshotId is long id ? metadata.Snapshots.FirstOrDefault(s => s.SnapshotId == id) : null;
        string[] branches = [.. metadata.Refs.Values.Where(r => !r.IsTag).Select(r => r.Name).Order(StringComparer.Ordinal)];
        string[] tags = [.. metadata.Refs.Values.Where(r => r.IsTag).Select(r => r.Name).Order(StringComparer.Ordinal)];
        return new IcebergDetailInfo(
            metadata.TableUuid, metadata.Location, metadataLocation, metadata.FormatVersion, DateTimeOffset.FromUnixTimeMilliseconds(metadata.LastUpdatedMs),
            metadata.CurrentSnapshotId, metadata.Snapshots.Count, partitionBy, sortOrder,
            Total(current, "total-data-files"), Total(current, "total-files-size"), Total(current, "total-records"),
            metadata.Properties, branches, tags);

        // A total of the current snapshot's summary; null when there is none or it does not say.
        static long? Total(Snapshot? snapshot, string key) =>
            snapshot is not null && snapshot.Summary.TryGetValue(key, out string? text)
                                 && long.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out long value)
                ? value
                : null;
    }
}
