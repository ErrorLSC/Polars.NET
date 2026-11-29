using System.Globalization;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Polars.NET.Core.Delta;

namespace Polars.NET.Core.Iceberg;

/// <summary>A field of a table's partition spec.</summary>
/// <param name="Column">The source column, dotted for a nested one (several joined by commas for a multi-argument transform;
/// <c>&lt;field N&gt;</c> for a column the current schema no longer has).</param>
/// <param name="Transform">The transform's kind: identity, bucket, truncate, year, month, day, hour, void, or unknown.</param>
/// <param name="Parameter">A bucket's count or a truncation's width; null for the other transforms.</param>
/// <param name="Name">The partition field's name.</param>
public sealed record IcebergPartitionInfo(string Column, string Transform, int? Parameter, string Name);

/// <summary>What a table's metadata tells about it (see the APIs' <c>IcebergTableDetail</c>).</summary>
public sealed record IcebergDetailInfo(
    string? Id, string Location, string? MetadataLocation, int FormatVersion, DateTimeOffset LastModified, long? CurrentSnapshotId,
    int SnapshotCount, IReadOnlyList<IcebergPartitionInfo> PartitionBy, long? NumFiles, long? SizeInBytes, long? NumRecords,
    IReadOnlyDictionary<string, string> Properties, IReadOnlyList<string> Branches, IReadOnlyList<string> Tags);

/// <summary>The detail of an Iceberg table: at a path, or as a catalog loads it.</summary>
public static class IcebergKernelDetail
{
    /// <summary>The detail of the table at <paramref name="location"/> (its directory or a metadata file), at its current metadata.</summary>
    /// <exception cref="IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="IcebergException">Its metadata cannot be read.</exception>
    public static IcebergDetailInfo Detail(string location, CloudArgs? cloud = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(location);
        cloud = (cloud ?? CloudArgs.Local).WithProviderFrom(location);
        (string root, string? metadataFile) = IcebergKernelScan.Split(location.Trim());
        IFileSystem fileSystem = root.Contains("://", StringComparison.Ordinal) ? new ObjectStoreFileSystem(root, cloud) : new LocalFileSystem(root);
        try
        {
            (TableMetadata metadata, string path) = MetadataFiles.Load(fileSystem, metadataFile);
            // The file as a reader (or a catalog registering the table) opens it: the loader names it under the root.
            return Of(metadata, DeltaKernelScan.Combine(root, path));
        }
        finally
        {
            (fileSystem as IDisposable)?.Dispose();
        }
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
        Snapshot? current = metadata.CurrentSnapshotId is long id ? metadata.Snapshots.FirstOrDefault(s => s.SnapshotId == id) : null;
        string[] branches = [.. metadata.Refs.Values.Where(r => !r.IsTag).Select(r => r.Name).Order(StringComparer.Ordinal)];
        string[] tags = [.. metadata.Refs.Values.Where(r => r.IsTag).Select(r => r.Name).Order(StringComparer.Ordinal)];
        return new IcebergDetailInfo(
            metadata.TableUuid, metadata.Location, metadataLocation, metadata.FormatVersion, DateTimeOffset.FromUnixTimeMilliseconds(metadata.LastUpdatedMs),
            metadata.CurrentSnapshotId, metadata.Snapshots.Count, partitionBy,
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
