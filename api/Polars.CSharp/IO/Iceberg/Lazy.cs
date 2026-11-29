using Polars.NET.Core.Iceberg;

namespace Polars.CSharp;

public partial class LazyFrame : IDisposable
{
    /// <summary>
    /// Create a LazyFrame by scanning an Apache Iceberg table (format versions 1 to 3), read by Polars.NET's own
    /// Iceberg and Parquet readers: columns matched by field id (through the table's name mapping for files written
    /// without ids), position deletes, deletion vectors and equality deletes applied, a column a file lacks read as its
    /// initial default. The snapshot is chosen when the frame is made; each query reads only the manifests and data files
    /// its filter may match (by partition values, partition summaries and column metrics; a LINQ query's or SQL's filter
    /// alike), and of those the columns, row groups, pages and leading rows it uses. Tables whose data files are Avro or
    /// ORC are not read yet.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL), or one of its metadata files
    /// (<c>…/metadata/v3.metadata.json</c>, as a catalog names it). For a directory the current metadata is found as
    /// Iceberg's Hadoop tables find it: <c>metadata/version-hint.text</c>, else the highest <c>vN.metadata.json</c>.</param>
    /// <param name="snapshotId">The snapshot to read; null for the current one.</param>
    /// <param name="reference">The branch or tag whose snapshot to read; null for the current one. A branch is read in
    /// the table's current schema, a tag (like a snapshot or a time) in its snapshot's.</param>
    /// <param name="asOf">Read the snapshot that was current at this time; null for the current one.</param>
    /// <param name="includePathColumn">Adds a last column of this name holding each row's data file, as the table's
    /// manifests name it (Spark's <c>_file</c>).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication (AWS S3, Azure, GCP, etc).</param>
    /// <returns>A new LazyFrame.</returns>
    /// <exception cref="ArgumentException">More than one of <paramref name="snapshotId"/>, <paramref name="reference"/> and <paramref name="asOf"/> is given.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">The table cannot be read (a snapshot it lacks, a
    /// file it cannot read), when the frame is made or when it runs.</exception>
    public static LazyFrame ScanIceberg(
        string location,
        long? snapshotId = null,
        string? reference = null,
        DateTimeOffset? asOf = null,
        string? includePathColumn = null,
        CloudOptions? cloudOptions = null) =>
        new(IcebergKernelScan.Scan(location, snapshotId, reference, asOf, includePathColumn, CloudOptions.ToCloudArgs(cloudOptions)));
}
