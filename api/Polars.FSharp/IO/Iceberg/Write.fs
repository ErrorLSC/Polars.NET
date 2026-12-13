namespace Polars.FSharp

open System.Threading
open System.Threading.Tasks
open Polars.NET.Core.Iceberg

[<AutoOpen>]
module IcebergWrite =
    type LazyFrame with
        /// <summary>
        /// Writes the rows to an Apache Iceberg table at a path (format version 2, or 3 with the property format-version 3, as Iceberg's Hadoop catalog keeps it:
        /// <c>metadata/vN.metadata.json</c> and <c>version-hint.text</c>) with Polars.NET's own Iceberg kernel, as one
        /// snapshot; a table that is not there is created from the rows' columns (see Iceberg.CreateTable).
        /// The rows are matched to the table's columns by name: a column the rows lack is written null (refused for a
        /// required one), one the table lacks is refused, and each is cast to its column's type only where no value can
        /// change (int to long, float to double, a decimal to a wider one). Data files are written in the table's format
        /// (<c>write.format.default</c>): Parquet (the default) with field ids and the metrics readers prune by, compressed as
        /// the table says (<c>write.parquet.compression-codec</c>); or Avro, as Iceberg's Java library writes it (its writer
        /// schema, no column metrics, <c>write.avro.compression-codec</c>); or ORC, as Iceberg's Java library writes it (its type
        /// attributes and column metrics, <c>write.orc.compression-codec</c>, <c>write.orc.stripe-size-bytes</c>); cut at <c>write.target-file-size-bytes</c>. A commit
        /// that another writer beat is made again on the table as it is then (<c>commit.retry.*</c>). Spark, pyiceberg and other
        /// Iceberg readers read the table by its directory (pyiceberg reads Parquet data files only).
        /// <para>
        /// The overwrites replace rows copy-on-write in the same snapshot: IcebergSaveMode.Overwrite every row, or with
        /// overwriteWhere those it matches (a data file whose every row matches is removed, one holding some is written
        /// again without them; the rows written must match it too); IcebergSaveMode.OverwritePartitions the partitions
        /// the rows fall into (of the table's current partitioning; an unpartitioned table's every row). An overwrite that
        /// read files the table no longer has after another writer's commit (or, with serializable isolation,
        /// <c>write.delete.isolation-level</c>'s default, that another writer added files that may hold rows it matches) is
        /// made again on the table as it is then.
        /// </para>
        /// </summary>
        /// <param name="location">The table's directory (a local path or a cloud URL).</param>
        /// <param name="mode">What to do with a table that is there: append to it (the default), replace its rows or partitions, refuse, or write nothing.</param>
        /// <param name="overwriteWhere">With IcebergSaveMode.Overwrite, the rows replaced (a row for which it is null is
        /// kept; every new row must match it); every row when omitted. Refused with the other modes.</param>
        /// <param name="partitionBy">The partition fields of a table this write creates; for a table that is there, its own (or none).</param>
        /// <param name="properties">The properties of a table this write creates (refused for one that is there).</param>
        /// <param name="canEvolve">Whether rows of another shape evolve the table's schema: columns the rows have and the table lacks are added (optional, at the end of the table or of their struct), columns the rows hold wider values of are widened (int to long, float to double, a decimal's precision), in the same commit as the rows; otherwise such rows are refused.</param>
        /// <param name="branch">The branch written to (main when omitted): the snapshot is made on the branch's and committed to it;
        /// the table's current snapshot stays. The branch must exist (Iceberg.CreateBranch); a write that would make the table is refused with one.</param>
        /// <param name="wapId">Stages the snapshot under this write-audit-publish id instead of committing it to the branch (Spark's spark.wap.id):
        /// no branch moves to it until Iceberg.PublishChanges publishes it; an id is used once. Omitted: committed to the branch.</param>
        /// <param name="cloudOptions">Options for cloud storage authentication.</param>
        member this.SinkIceberg(location: string, ?mode: IcebergSaveMode, ?overwriteWhere: Expr, ?partitionBy: IcebergPartitionField seq,
            ?properties: Map<string, string>, ?canEvolve: bool, ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions) : unit =
            this.SinkIcebergCore(false, CancellationToken.None, location, ?mode = mode, ?overwriteWhere = overwriteWhere, ?partitionBy = partitionBy,
                ?properties = properties, ?canEvolve = canEvolve, ?branch = branch, ?wapId = wapId, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

        /// <summary>
        /// Writes the rows to an Apache Iceberg table at a path (format version 2, or 3 with the property format-version 3, as Iceberg's Hadoop catalog keeps it:
        /// <c>metadata/vN.metadata.json</c> and <c>version-hint.text</c>) with Polars.NET's own Iceberg kernel, as one
        /// snapshot; a table that is not there is created from the rows' columns (see Iceberg.CreateTable).
        /// The rows are matched to the table's columns by name: a column the rows lack is written null (refused for a
        /// required one), one the table lacks is refused, and each is cast to its column's type only where no value can
        /// change (int to long, float to double, a decimal to a wider one). Data files are written in the table's format
        /// (<c>write.format.default</c>): Parquet (the default) with field ids and the metrics readers prune by, compressed as
        /// the table says (<c>write.parquet.compression-codec</c>); or Avro, as Iceberg's Java library writes it (its writer
        /// schema, no column metrics, <c>write.avro.compression-codec</c>); or ORC, as Iceberg's Java library writes it (its type
        /// attributes and column metrics, <c>write.orc.compression-codec</c>, <c>write.orc.stripe-size-bytes</c>); cut at <c>write.target-file-size-bytes</c>. A commit
        /// that another writer beat is made again on the table as it is then (<c>commit.retry.*</c>). Spark, pyiceberg and other
        /// Iceberg readers read the table by its directory (pyiceberg reads Parquet data files only).
        /// <para>
        /// The overwrites replace rows copy-on-write in the same snapshot: IcebergSaveMode.Overwrite every row, or with
        /// overwriteWhere those it matches (a data file whose every row matches is removed, one holding some is written
        /// again without them; the rows written must match it too); IcebergSaveMode.OverwritePartitions the partitions
        /// the rows fall into (of the table's current partitioning; an unpartitioned table's every row). An overwrite that
        /// read files the table no longer has after another writer's commit (or, with serializable isolation,
        /// <c>write.delete.isolation-level</c>'s default, that another writer added files that may hold rows it matches) is
        /// made again on the table as it is then.
        /// </para>
        /// </summary>
        /// <param name="location">The table's directory (a local path or a cloud URL).</param>
        /// <param name="mode">What to do with a table that is there: append to it (the default), replace its rows or partitions, refuse, or write nothing.</param>
        /// <param name="overwriteWhere">With IcebergSaveMode.Overwrite, the rows replaced (a row for which it is null is
        /// kept; every new row must match it); every row when omitted. Refused with the other modes.</param>
        /// <param name="partitionBy">The partition fields of a table this write creates; for a table that is there, its own (or none).</param>
        /// <param name="properties">The properties of a table this write creates (refused for one that is there).</param>
        /// <param name="canEvolve">Whether rows of another shape evolve the table's schema: columns the rows have and the table lacks are added (optional, at the end of the table or of their struct), columns the rows hold wider values of are widened (int to long, float to double, a decimal's precision), in the same commit as the rows; otherwise such rows are refused.</param>
        /// <param name="branch">The branch written to (main when omitted): the snapshot is made on the branch's and committed to it;
        /// the table's current snapshot stays. The branch must exist (Iceberg.CreateBranch); a write that would make the table is refused with one.</param>
        /// <param name="wapId">Stages the snapshot under this write-audit-publish id instead of committing it to the branch (Spark's spark.wap.id):
        /// no branch moves to it until Iceberg.PublishChanges publishes it; an id is used once. Omitted: committed to the branch.</param>
        /// <param name="cloudOptions">Options for cloud storage authentication.</param>
        /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
        member this.SinkIcebergAsync(location: string, ?mode: IcebergSaveMode, ?overwriteWhere: Expr, ?partitionBy: IcebergPartitionField seq,
            ?properties: Map<string, string>, ?canEvolve: bool, ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
            this.SinkIcebergCore(true, defaultArg cancellationToken CancellationToken.None, location, ?mode = mode, ?overwriteWhere = overwriteWhere,
                ?partitionBy = partitionBy, ?properties = properties, ?canEvolve = canEvolve, ?branch = branch, ?wapId = wapId, ?cloudOptions = cloudOptions)

        member internal this.SinkIcebergCore(async: bool, cancellationToken: CancellationToken, location: string, ?mode: IcebergSaveMode,
            ?overwriteWhere: Expr, ?partitionBy: IcebergPartitionField seq, ?properties: Map<string, string>, ?canEvolve: bool,
            ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions) : Task<unit> =
            task {
                let columns, transforms, names = IcebergWriteArgs.partitioning partitionBy
                let! __r1 = IcebergKernelWrite.WriteAsync(
                                this.CloneHandle(), location, IcebergWriteArgs.mode mode, IcebergWriteArgs.expr overwriteWhere, columns, transforms, names,
                                IcebergWriteArgs.dictionary properties, defaultArg canEvolve false, CloudOptions.ToCloudArgs cloudOptions, async = async, cancellationToken = cancellationToken,
                                branch = Option.toObj branch, wapId = Option.toObj wapId).ConfigureAwait(false)
                return __r1
            }

    type DataFrame with
        /// <summary>Writes the frame's rows to an Apache Iceberg table at a path, as LazyFrame.SinkIceberg writes them.</summary>
        member this.WriteIceberg(location: string, ?mode: IcebergSaveMode, ?overwriteWhere: Expr, ?partitionBy: IcebergPartitionField seq,
            ?properties: Map<string, string>, ?canEvolve: bool, ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions) : unit =
            this.WriteIcebergCore(false, CancellationToken.None, location, ?mode = mode, ?overwriteWhere = overwriteWhere, ?partitionBy = partitionBy,
                ?properties = properties, ?canEvolve = canEvolve, ?branch = branch, ?wapId = wapId, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

        /// <summary>Writes the frame's rows to an Apache Iceberg table at a path, as LazyFrame.SinkIceberg writes them.</summary>
        member this.WriteIcebergAsync(location: string, ?mode: IcebergSaveMode, ?overwriteWhere: Expr, ?partitionBy: IcebergPartitionField seq,
            ?properties: Map<string, string>, ?canEvolve: bool, ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
            this.WriteIcebergCore(true, defaultArg cancellationToken CancellationToken.None, location, ?mode = mode, ?overwriteWhere = overwriteWhere,
                ?partitionBy = partitionBy, ?properties = properties, ?canEvolve = canEvolve, ?branch = branch, ?wapId = wapId, ?cloudOptions = cloudOptions)

        member internal this.WriteIcebergCore(async: bool, cancellationToken: CancellationToken, location: string, ?mode: IcebergSaveMode,
            ?overwriteWhere: Expr, ?partitionBy: IcebergPartitionField seq, ?properties: Map<string, string>, ?canEvolve: bool,
            ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions) : Task<unit> =
            task {
                use lf = this.Lazy()
                let! __r1 = lf.SinkIcebergCore(
                                async, cancellationToken, location, ?mode = mode, ?overwriteWhere = overwriteWhere, ?partitionBy = partitionBy, ?properties = properties, ?canEvolve = canEvolve,
                                ?branch = branch, ?wapId = wapId, ?cloudOptions = cloudOptions).ConfigureAwait(false)
                return __r1
            }
