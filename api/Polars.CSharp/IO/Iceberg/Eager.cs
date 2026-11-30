using Polars.NET.Core;

namespace Polars.CSharp;

public partial class DataFrame : IDisposable, IEnumerable<Series>, IPolarsDataFrame
{
    /// <summary>
    /// Read an Apache Iceberg table into a new DataFrame.
    /// </summary>
    /// <inheritdoc cref="LazyFrame.ScanIceberg(string, long?, string?, DateTimeOffset?, string?, CloudOptions?)"/>
    public static DataFrame ReadIceberg(
        string location,
        long? snapshotId = null,
        string? reference = null,
        DateTimeOffset? asOf = null,
        string? includePathColumn = null,
        CloudOptions? cloudOptions = null)
    {
        using var lf = LazyFrame.ScanIceberg(location, snapshotId, reference, asOf, includePathColumn, cloudOptions);
        return lf.CollectEagerRead();
    }

    /// <summary>Writes the frame's rows to an Apache Iceberg table at a path, as <see cref="LazyFrame.SinkIceberg"/> writes them.</summary>
    /// <inheritdoc cref="LazyFrame.SinkIceberg"/>
    public void WriteIceberg(
        string location,
        IcebergSaveMode mode = IcebergSaveMode.Append,
        Expr? overwriteWhere = null,
        IEnumerable<IcebergPartitionField>? partitionBy = null,
        IReadOnlyDictionary<string, string>? properties = null,
        CloudOptions? cloudOptions = null)
    {
        using LazyFrame lf = Lazy();
        lf.SinkIceberg(location, mode, overwriteWhere, partitionBy, properties, cloudOptions);
    }
}
