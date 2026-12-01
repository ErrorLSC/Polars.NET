using Polars.NET.Core;
using Kaminari.Sazanami.Concurrency;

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
    public void WriteIceberg(string location, IcebergSaveMode mode = IcebergSaveMode.Append, Expr? overwriteWhere = null,
        IEnumerable<IcebergPartitionField>? partitionBy = null, IReadOnlyDictionary<string, string>? properties = null,
        bool canEvolve = false, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(WriteIcebergCore(location, mode, overwriteWhere, partitionBy, properties, canEvolve, cloudOptions, async: false, default));

    /// <inheritdoc cref="WriteIceberg(string, IcebergSaveMode, Expr?, IEnumerable{IcebergPartitionField}, IReadOnlyDictionary{string, string}, bool, CloudOptions?)"/>
    public Task WriteIcebergAsync(string location, IcebergSaveMode mode = IcebergSaveMode.Append, Expr? overwriteWhere = null,
        IEnumerable<IcebergPartitionField>? partitionBy = null, IReadOnlyDictionary<string, string>? properties = null,
        bool canEvolve = false, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        WriteIcebergCore(location, mode, overwriteWhere, partitionBy, properties, canEvolve, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask WriteIcebergCore(string location, IcebergSaveMode mode, Expr? overwriteWhere,
        IEnumerable<IcebergPartitionField>? partitionBy, IReadOnlyDictionary<string, string>? properties, bool canEvolve, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken)
    {
        using LazyFrame lf = Lazy();
        await lf.SinkIcebergCore(location, mode, overwriteWhere, partitionBy, properties, canEvolve, cloudOptions, async,
            cancellationToken).ConfigureAwait(false);
    }
}
