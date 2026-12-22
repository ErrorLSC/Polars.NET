namespace Polars.FSharp

open System.Threading
open System.Threading.Tasks
open System
open Polars.NET.Core.Iceberg

[<AutoOpen>]
module IcebergRead =
    type LazyFrame with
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
        /// <param name="snapshotId">The snapshot to read; the current one when omitted.</param>
        /// <param name="reference">The branch or tag whose snapshot to read. A branch is read in the table's current
        /// schema, a tag (like a snapshot or a time) in its snapshot's unless <paramref name="useCurrentSchema"/>.</param>
        /// <param name="asOf">Read the snapshot that was current at this time.</param>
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
        static member ScanIceberg(location: string, ?snapshotId: int64, ?reference: string, ?asOf: DateTimeOffset, ?includePathColumn: string,
            ?includeRowLineage: bool, ?cloudOptions: CloudOptions, ?useCurrentSchema: bool) : LazyFrame =
            LazyFrame.ScanIcebergCore(false, CancellationToken.None, location, ?snapshotId = snapshotId, ?reference = reference, ?asOf = asOf,
                ?includePathColumn = includePathColumn, ?includeRowLineage = includeRowLineage, ?cloudOptions = cloudOptions,
                ?useCurrentSchema = useCurrentSchema).GetAwaiter().GetResult()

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
        /// <param name="snapshotId">The snapshot to read; the current one when omitted.</param>
        /// <param name="reference">The branch or tag whose snapshot to read. A branch is read in the table's current
        /// schema, a tag (like a snapshot or a time) in its snapshot's unless <paramref name="useCurrentSchema"/>.</param>
        /// <param name="asOf">Read the snapshot that was current at this time.</param>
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
        /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
        static member ScanIcebergAsync(location: string, ?snapshotId: int64, ?reference: string, ?asOf: DateTimeOffset, ?includePathColumn: string,
            ?includeRowLineage: bool, ?cloudOptions: CloudOptions, ?useCurrentSchema: bool, ?cancellationToken: CancellationToken) =
            LazyFrame.ScanIcebergCore(true, defaultArg cancellationToken CancellationToken.None, location, ?snapshotId = snapshotId,
                ?reference = reference, ?asOf = asOf, ?includePathColumn = includePathColumn, ?includeRowLineage = includeRowLineage,
                ?cloudOptions = cloudOptions, ?useCurrentSchema = useCurrentSchema)

        static member internal ScanIcebergCore(async: bool, cancellationToken: CancellationToken, location: string, ?snapshotId: int64,
            ?reference: string, ?asOf: DateTimeOffset, ?includePathColumn: string, ?includeRowLineage: bool, ?cloudOptions: CloudOptions,
            ?useCurrentSchema: bool) : Task<LazyFrame> =
            task {
                let cloud = CloudOptions.ToCloudArgs cloudOptions
                let! __r1 = IcebergKernelScan.ScanAsync(
                                location,
                                Option.toNullable snapshotId,
                                Option.toObj reference,
                                Option.toNullable asOf,
                                Option.toObj includePathColumn,
                                cloud, async = async, cancellationToken = cancellationToken,
                                includeRowLineage = defaultArg includeRowLineage false,
                                useCurrentSchema = defaultArg useCurrentSchema false).ConfigureAwait(false)
                let h =
                    __r1
                return new LazyFrame(h)
            }

    type DataFrame with
        /// <summary>
        /// Read an Apache Iceberg table into a new DataFrame (see <c>LazyFrame.ScanIceberg</c>).
        /// </summary>
        static member ReadIceberg(
            location: string,
            ?snapshotId: int64,
            ?reference: string,
            ?asOf: DateTimeOffset,
            ?includePathColumn: string,
            ?includeRowLineage: bool,
            ?cloudOptions: CloudOptions,
            ?useCurrentSchema: bool
        ) : DataFrame =
            use lf =
                LazyFrame.ScanIceberg(
                    location,
                    ?snapshotId = snapshotId,
                    ?reference = reference,
                    ?asOf = asOf,
                    ?includePathColumn = includePathColumn,
                    ?includeRowLineage = includeRowLineage,
                    ?cloudOptions = cloudOptions,
                    ?useCurrentSchema = useCurrentSchema)
            lf.CollectEagerRead()
