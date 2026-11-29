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
}
