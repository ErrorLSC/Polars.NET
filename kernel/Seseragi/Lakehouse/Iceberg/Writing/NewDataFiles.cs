using Kaminari.Seseragi.Files.Orc;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>
/// The data files one write makes, named as Spark names them (<c>00000-0-UUID-00001.parquet</c>): where each goes, and its
/// entry once it is written. Not thread-safe: files are named one at a time.
/// </summary>
/// <param name="locations">Where the table's new files go.</param>
/// <param name="spec">The partition spec they are written by.</param>
/// <param name="format">Their format.</param>
internal sealed class NewDataFiles(TableLocations locations, PartitionSpec spec, TableFileFormat format)
{
    private readonly string _writeId = Guid.NewGuid().ToString();
    private readonly Dictionary<string, (string Location, object?[] Partition)> _named = new(StringComparer.Ordinal);

    /// <summary>A new file's path in the storage rooted at <see cref="TableLocations.Root"/>.</summary>
    /// <param name="partitionPath">The directories of its partition; null for an unpartitioned table.</param>
    /// <param name="partition">Its partition values (none for an unpartitioned table).</param>
    /// <param name="index">Its number in its partition.</param>
    public string Name(string? partitionPath, object?[] partition, long index)
    {
        string at = locations.DataFile(partitionPath, $"{index:D5}-0-{_writeId}-00001{format.Extension()}"), relative = locations.Relative(at);
        _named[relative] = (at, partition);
        return relative;
    }

    /// <summary>The entry of a file written, with the metrics its format gives.</summary>
    /// <param name="relative">Its path, as <see cref="Name"/> gave it.</param>
    /// <param name="size">Its size.</param>
    /// <param name="rows">Its rows.</param>
    /// <param name="footer">What its writer knows of it: a <see cref="ParquetFooter"/>, an <see cref="OrcWriteResult"/>; null for Avro.</param>
    /// <param name="config">Which columns get metrics.</param>
    /// <param name="sortOrderId">The sort order its rows are in; 0: none.</param>
    public ContentFile Entry(string relative, long size, long rows, object? footer, MetricsConfig config, int sortOrderId)
    {
        var (location, partition) = _named[relative];
        ContentFile entry = footer switch
        {
            ParquetFooter parquet => DataFileMetrics.Of(location, size, parquet.Metadata.Thrift!, config, partition, spec.SpecId, parquet.Exact),
            OrcWriteResult orc => OrcDataFiles.Of(location, size, orc, config, partition, spec.SpecId),
            _ => AvroDataFiles.Of(location, size, rows, partition, spec.SpecId),
        };
        return entry with { SortOrderId = sortOrderId };
    }
}
