using Polars.NET.Core.Iceberg;
using Kaminari.Sazanami.Concurrency;

namespace Polars.CSharp;

public partial class LazyFrame : IDisposable
{
    /// <summary>
    /// Create a LazyFrame by scanning an Apache Iceberg table (format versions 1 to 3), read by Polars.NET's own
    /// Iceberg, Parquet, Avro and ORC readers (a table may have data files of several formats): columns matched by field id (through the table's name mapping for files written
    /// without ids), position deletes, deletion vectors and equality deletes applied, a column a file lacks read as its
    /// initial default. The snapshot is chosen when the frame is made; each query reads only the manifests and data files
    /// its filter may match (by partition values, partition summaries and column metrics; a LINQ query's or SQL's filter
    /// alike), and of those the columns, row groups, pages and leading rows it uses (Avro files, which have no column
    /// metrics, are skipped by their partitions alone and filtered row by row).
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL), or one of its metadata files
    /// (<c>…/metadata/v3.metadata.json</c>, as a catalog names it). For a directory the current metadata is found as
    /// Iceberg's Hadoop tables find it: <c>metadata/version-hint.text</c>, else the highest <c>vN.metadata.json</c>.</param>
    /// <param name="snapshotId">The snapshot to read; null for the current one.</param>
    /// <param name="reference">The branch or tag whose snapshot to read; null for the current one. A branch is read in
    /// the table's current schema, a tag (like a snapshot or a time) in its snapshot's unless <paramref name="useCurrentSchema"/>.</param>
    /// <param name="asOf">Read the snapshot that was current at this time; null for the current one.</param>
    /// <param name="includePathColumn">Adds a last column of this name holding each row's data file, as the table's
    /// manifests name it (Spark's <c>_file</c>).</param>
    /// <param name="includeRowLineage">Adds the row lineage columns <c>_row_id</c> and <c>_last_updated_sequence_number</c> after the table's columns (before the path column), as Spark's metadata columns of those names: each row's id, and the sequence number of the commit that last changed it (tables of format version 3; refused for earlier ones).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication (AWS S3, Azure, GCP, etc).</param>
    /// <param name="useCurrentSchema">Reads a snapshot, a tag or a time in the table's current schema instead of its
    /// snapshot's: the snapshot's rows under the columns' names and types of today (a renamed column by its new name, one
    /// added since as its initial default or null, a widened one in its wide type; one dropped since is not read, also
    /// when a column of the same name was added again). A filter names the columns so too. No effect on the current
    /// snapshot and branches, which are always read so.</param>
    /// <returns>A new LazyFrame.</returns>
    /// <exception cref="ArgumentException">More than one of <paramref name="snapshotId"/>, <paramref name="reference"/> and <paramref name="asOf"/> is given.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">The table cannot be read (a snapshot it lacks, a
    /// file it cannot read), when the frame is made or when it runs.</exception>
    public static LazyFrame ScanIceberg(string location, long? snapshotId = null, string? reference = null, DateTimeOffset? asOf = null,
        string? includePathColumn = null, bool includeRowLineage = false, CloudOptions? cloudOptions = null, bool useCurrentSchema = false) =>
        DualMode.Sync(ScanIcebergCore(location, snapshotId, reference, asOf, includePathColumn, includeRowLineage, cloudOptions, useCurrentSchema, async: false, default));

    /// <inheritdoc cref="ScanIceberg(string, long?, string?, DateTimeOffset?, string?, bool, CloudOptions?, bool)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL), or one of its metadata files
    /// (<c>…/metadata/v3.metadata.json</c>, as a catalog names it). For a directory the current metadata is found as
    /// Iceberg's Hadoop tables find it: <c>metadata/version-hint.text</c>, else the highest <c>vN.metadata.json</c>.</param>
    /// <param name="snapshotId">The snapshot to read; null for the current one.</param>
    /// <param name="reference">The branch or tag whose snapshot to read; null for the current one. A branch is read in
    /// the table's current schema, a tag (like a snapshot or a time) in its snapshot's unless <paramref name="useCurrentSchema"/>.</param>
    /// <param name="asOf">Read the snapshot that was current at this time; null for the current one.</param>
    /// <param name="includePathColumn">Adds a last column of this name holding each row's data file, as the table's
    /// manifests name it (Spark's <c>_file</c>).</param>
    /// <param name="includeRowLineage">Adds the row lineage columns <c>_row_id</c> and <c>_last_updated_sequence_number</c> after the table's columns (before the path column), as Spark's metadata columns of those names: each row's id, and the sequence number of the commit that last changed it (tables of format version 3; refused for earlier ones).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication (AWS S3, Azure, GCP, etc).</param>
    /// <param name="useCurrentSchema">Reads a snapshot, a tag or a time in the table's current schema instead of its
    /// snapshot's: the snapshot's rows under the columns' names and types of today (a renamed column by its new name, one
    /// added since as its initial default or null, a widened one in its wide type; one dropped since is not read, also
    /// when a column of the same name was added again). A filter names the columns so too. No effect on the current
    /// snapshot and branches, which are always read so.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public static Task<LazyFrame> ScanIcebergAsync(string location, long? snapshotId = null, string? reference = null, DateTimeOffset? asOf = null,
        string? includePathColumn = null, bool includeRowLineage = false, CloudOptions? cloudOptions = null, bool useCurrentSchema = false,
        CancellationToken cancellationToken = default) =>
        ScanIcebergCore(location, snapshotId, reference, asOf, includePathColumn, includeRowLineage, cloudOptions, useCurrentSchema, async: true, cancellationToken).AsTask();

    internal static async ValueTask<LazyFrame> ScanIcebergCore(string location, long? snapshotId, string? reference, DateTimeOffset? asOf,
        string? includePathColumn, bool includeRowLineage, CloudOptions? cloudOptions, bool useCurrentSchema, bool async, CancellationToken cancellationToken) =>
        new(await IcebergKernelScan.ScanAsync(location, snapshotId, reference, asOf, includePathColumn, CloudOptions.ToCloudArgs(cloudOptions),
            async, cancellationToken, includeRowLineage: includeRowLineage, useCurrentSchema: useCurrentSchema).ConfigureAwait(false));

    /// <summary>
    /// Writes the rows to an Apache Iceberg table at a path (format version 2, or 3 with the property format-version 3, as Iceberg's Hadoop catalog keeps it:
    /// <c>metadata/vN.metadata.json</c> and <c>version-hint.text</c>) with Polars.NET's own Iceberg kernel, as one
    /// snapshot; a table that is not there is created from the rows' columns (see <see cref="Iceberg.CreateTable"/>).
    /// The rows are matched to the table's columns by name: a column the rows lack is written null (refused for a
    /// required one), one the table lacks is refused (with <c>canEvolve</c>, added to the table), and each is cast to its
    /// column's type only where no value can change (int to long, float to double, a decimal to a wider one; with
    /// <c>canEvolve</c>, a column the rows hold wider values of is widened instead). Data files are written in the table's format
    /// (<c>write.format.default</c>): Parquet (the default) with field ids and the metrics readers prune by, compressed as
    /// the table says (<c>write.parquet.compression-codec</c>); or Avro, as Iceberg's Java library writes it (its writer
    /// schema, no column metrics, <c>write.avro.compression-codec</c>); or ORC, as Iceberg's Java library writes it (its type
    /// attributes and column metrics, <c>write.orc.compression-codec</c>, <c>write.orc.stripe-size-bytes</c>); cut at <c>write.target-file-size-bytes</c>. A commit
    /// that another writer beat is made again on the table as it is then (<c>commit.retry.*</c>). Spark, pyiceberg and other
    /// Iceberg readers read the table by its directory (pyiceberg reads Parquet data files only).
    /// <para>
    /// The overwrites replace rows copy-on-write in the same snapshot: <see cref="IcebergSaveMode.Overwrite"/> every row,
    /// or with <paramref name="overwriteWhere"/> those it matches (a data file whose every row matches is removed, one
    /// holding some is written again without them; the rows written must match it too);
    /// <see cref="IcebergSaveMode.OverwritePartitions"/> the partitions the rows fall into (of the table's current
    /// partitioning; an unpartitioned table's every row). An overwrite that read files the table no longer has after
    /// another writer's commit (or, with serializable isolation, <c>write.delete.isolation-level</c>'s default, that
    /// another writer added files that may hold rows it matches) is made again on the table as it is then.
    /// </para>
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="mode">What to do with a table that is there: append to it (the default), replace its rows or partitions, refuse, or write nothing.</param>
    /// <param name="overwriteWhere">With <see cref="IcebergSaveMode.Overwrite"/>, the rows replaced (a row for which it is
    /// null is kept); null replaces every row. Refused with the other modes.</param>
    /// <param name="partitionBy">The partition fields of a table this write creates; for a table that is there, its own
    /// (or null).</param>
    /// <param name="properties">The properties of a table this write creates (refused for one that is there).</param>
    /// <param name="canEvolve">Whether rows of another shape evolve the table's schema: it adds the columns the rows have and the table lacks (optional, at the end of the table or of their struct) and widens the columns the rows hold wider values of (int to long, float to double, a decimal's precision) in the same commit as the rows; false refuses such rows. Columns the rows lack are written null either way.</param>
    /// <param name="branch">The branch written to (null: <c>main</c>): the snapshot is made on the branch's and committed to
    /// it; the table's current snapshot (<c>main</c>'s) stays. The branch must exist (<see cref="Iceberg.CreateBranch(string, string, long?, TimeSpan?, int?, TimeSpan?, bool, CloudOptions?)"/>);
    /// a write that would make the table is refused with one (a table is made on <c>main</c>).</param>
    /// <param name="wapId">Stages the snapshot under this write-audit-publish id instead of committing it to the branch
    /// (Spark's <c>spark.wap.id</c>): it is added to the table with <c>wap.id</c> in its summary, made on the branch's
    /// snapshot, and no branch moves to it, so readers do not see its rows until
    /// <see cref="Iceberg.PublishChanges(string, string, CloudOptions?)"/> publishes them onto <c>main</c> (audit them
    /// meanwhile by the snapshot's id, which <see cref="Iceberg.Snapshots(string, CloudOptions?)"/> lists). An id is used
    /// once: refused when a snapshot of the table has it already. A staged snapshot no branch reaches is expired by
    /// <see cref="Iceberg.ExpireSnapshots(string, TimeSpan?, int?, CloudOptions?)"/> once old enough. Null: committed to the branch.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">The table is there (with
    /// <see cref="IcebergSaveMode.ErrorIfExists"/>), is not one this writer writes (format version 1, a catalog's
    /// table), the rows do not fit its columns (or do not match <paramref name="overwriteWhere"/>), or the commit failed.</exception>
    /// <exception cref="ArgumentException"><paramref name="overwriteWhere"/> is given with another mode than Overwrite.</exception>
    public void SinkIceberg(string location, IcebergSaveMode mode = IcebergSaveMode.Append, Expr? overwriteWhere = null,
        IEnumerable<IcebergPartitionField>? partitionBy = null, IReadOnlyDictionary<string, string>? properties = null,
        bool canEvolve = false, string? branch = null, string? wapId = null, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(SinkIcebergCore(location, mode, overwriteWhere, partitionBy, properties, canEvolve, branch, wapId, cloudOptions, async: false, default));

    /// <inheritdoc cref="SinkIceberg(string, IcebergSaveMode, Expr?, IEnumerable{IcebergPartitionField}, IReadOnlyDictionary{string, string}, bool, string?, string?, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="mode">What to do with a table that is there: append to it (the default), replace its rows or partitions, refuse, or write nothing.</param>
    /// <param name="overwriteWhere">With <see cref="IcebergSaveMode.Overwrite"/>, the rows replaced (a row for which it is
    /// null is kept); null replaces every row. Refused with the other modes.</param>
    /// <param name="partitionBy">The partition fields of a table this write creates; for a table that is there, its own
    /// (or null).</param>
    /// <param name="properties">The properties of a table this write creates (refused for one that is there).</param>
    /// <param name="canEvolve">Whether rows of another shape evolve the table's schema: it adds the columns the rows have and the table lacks (optional, at the end of the table or of their struct) and widens the columns the rows hold wider values of (int to long, float to double, a decimal's precision) in the same commit as the rows; false refuses such rows. Columns the rows lack are written null either way.</param>
    /// <param name="branch">The branch written to (null: <c>main</c>): the snapshot is made on the branch's and committed to
    /// it; the table's current snapshot (<c>main</c>'s) stays. The branch must exist (<see cref="Iceberg.CreateBranch(string, string, long?, TimeSpan?, int?, TimeSpan?, bool, CloudOptions?)"/>);
    /// a write that would make the table is refused with one (a table is made on <c>main</c>).</param>
    /// <param name="wapId">Stages the snapshot under this write-audit-publish id instead of committing it to the branch
    /// (Spark's <c>spark.wap.id</c>): it is added to the table with <c>wap.id</c> in its summary, made on the branch's
    /// snapshot, and no branch moves to it, so readers do not see its rows until
    /// <see cref="Iceberg.PublishChanges(string, string, CloudOptions?)"/> publishes them onto <c>main</c> (audit them
    /// meanwhile by the snapshot's id, which <see cref="Iceberg.Snapshots(string, CloudOptions?)"/> lists). An id is used
    /// once: refused when a snapshot of the table has it already. A staged snapshot no branch reaches is expired by
    /// <see cref="Iceberg.ExpireSnapshots(string, TimeSpan?, int?, CloudOptions?)"/> once old enough. Null: committed to the branch.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task SinkIcebergAsync(string location, IcebergSaveMode mode = IcebergSaveMode.Append, Expr? overwriteWhere = null,
        IEnumerable<IcebergPartitionField>? partitionBy = null, IReadOnlyDictionary<string, string>? properties = null,
        bool canEvolve = false, string? branch = null, string? wapId = null, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        SinkIcebergCore(location, mode, overwriteWhere, partitionBy, properties, canEvolve, branch, wapId, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask SinkIcebergCore(string location, IcebergSaveMode mode, Expr? overwriteWhere,
        IEnumerable<IcebergPartitionField>? partitionBy, IReadOnlyDictionary<string, string>? properties, bool canEvolve, string? branch, string? wapId, CloudOptions? cloudOptions,
        bool async, CancellationToken cancellationToken)
    {
        IcebergPartitionField[] fields = [.. partitionBy ?? []];
        await IcebergKernelWrite.WriteAsync(CloneHandle(), location, KernelMode(mode),
            overwriteWhere?.CloneHandle(),
            [.. fields.Select(static f => f.Column)], [.. fields.Select(Iceberg.TransformText)], [.. fields.Select(static f => f.Name)],
            properties, canEvolve, CloudOptions.ToCloudArgs(cloudOptions), async, cancellationToken, branch, wapId).ConfigureAwait(false);
    }

    internal static IcebergKernelWriteMode KernelMode(IcebergSaveMode mode) => mode switch
    {
        IcebergSaveMode.Append => IcebergKernelWriteMode.Append,
        IcebergSaveMode.Overwrite => IcebergKernelWriteMode.Overwrite,
        IcebergSaveMode.OverwritePartitions => IcebergKernelWriteMode.OverwritePartitions,
        IcebergSaveMode.ErrorIfExists => IcebergKernelWriteMode.ErrorIfExists,
        IcebergSaveMode.Ignore => IcebergKernelWriteMode.Ignore,
        _ => throw new ArgumentOutOfRangeException(nameof(mode)),
    };
}

/// <summary>What an Iceberg write does with a table that is there already (one that is not is created).</summary>
public enum IcebergSaveMode
{
    /// <summary>Adds the rows to the table.</summary>
    Append,
    /// <summary>Replaces the table's rows (with <c>overwriteWhere</c>, those it matches).</summary>
    Overwrite,
    /// <summary>Replaces the partitions the rows fall into (of the table's current partitioning).</summary>
    OverwritePartitions,
    /// <summary>Refuses to write.</summary>
    ErrorIfExists,
    /// <summary>Writes nothing.</summary>
    Ignore,
}
