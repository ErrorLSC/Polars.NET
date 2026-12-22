using Polars.NET.Core;
using Kaminari.Sazanami.Concurrency;

namespace Polars.CSharp;

public partial class DataFrame : IDisposable, IEnumerable<Series>, IPolarsDataFrame
{
    /// <summary>
    /// Read an Apache Iceberg table into a new DataFrame.
    /// </summary>
    /// <inheritdoc cref="LazyFrame.ScanIceberg(string, long?, string?, DateTimeOffset?, string?, bool, CloudOptions?, bool)"/>
    public static DataFrame ReadIceberg(
        string location,
        long? snapshotId = null,
        string? reference = null,
        DateTimeOffset? asOf = null,
        string? includePathColumn = null,
        bool includeRowLineage = false,
        CloudOptions? cloudOptions = null,
        bool useCurrentSchema = false)
    {
        using var lf = LazyFrame.ScanIceberg(location, snapshotId, reference, asOf, includePathColumn, includeRowLineage, cloudOptions, useCurrentSchema);
        return lf.CollectEagerRead();
    }

    /// <summary>Writes the frame's rows to an Apache Iceberg table at a path, as <see cref="LazyFrame.SinkIceberg"/> writes them.</summary>
    /// <inheritdoc cref="LazyFrame.SinkIceberg"/>
    public void WriteIceberg(string location, IcebergSaveMode mode = IcebergSaveMode.Append, Expr? overwriteWhere = null,
        IEnumerable<IcebergPartitionField>? partitionBy = null, IReadOnlyDictionary<string, string>? properties = null,
        bool canEvolve = false, string? branch = null, string? wapId = null, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(WriteIcebergCore(location, mode, overwriteWhere, partitionBy, properties, canEvolve, branch, wapId, cloudOptions, async: false, default));

    /// <inheritdoc cref="WriteIceberg(string, IcebergSaveMode, Expr?, IEnumerable{IcebergPartitionField}, IReadOnlyDictionary{string, string}, bool, string?, string?, CloudOptions?)"/>
    public Task WriteIcebergAsync(string location, IcebergSaveMode mode = IcebergSaveMode.Append, Expr? overwriteWhere = null,
        IEnumerable<IcebergPartitionField>? partitionBy = null, IReadOnlyDictionary<string, string>? properties = null,
        bool canEvolve = false, string? branch = null, string? wapId = null, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        WriteIcebergCore(location, mode, overwriteWhere, partitionBy, properties, canEvolve, branch, wapId, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask WriteIcebergCore(string location, IcebergSaveMode mode, Expr? overwriteWhere,
        IEnumerable<IcebergPartitionField>? partitionBy, IReadOnlyDictionary<string, string>? properties, bool canEvolve, string? branch, string? wapId, CloudOptions? cloudOptions,
        bool async, CancellationToken cancellationToken)
    {
        using LazyFrame lf = Lazy();
        await lf.SinkIcebergCore(location, mode, overwriteWhere, partitionBy, properties, canEvolve, branch, wapId, cloudOptions, async,
            cancellationToken).ConfigureAwait(false);
    }
}
