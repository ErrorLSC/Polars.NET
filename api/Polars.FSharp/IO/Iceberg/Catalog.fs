namespace Polars.FSharp

open System.Threading
open System.Threading.Tasks
open System
open Polars.NET.Core.Iceberg

/// <summary>The partition transforms of Iceberg.</summary>
[<RequireQualifiedAccess>]
type IcebergTransform =
    /// <summary>The value itself.</summary>
    | Identity
    /// <summary>A hash bucket of the value, of the given number of buckets.</summary>
    | Bucket of buckets: int
    /// <summary>The value truncated to a width (numbers to a multiple of it, strings and binaries to that many characters or bytes).</summary>
    | Truncate of width: int
    /// <summary>The years since 1970 of a date or timestamp.</summary>
    | Year
    /// <summary>The months since 1970 of a date or timestamp.</summary>
    | Month
    /// <summary>The days since 1970 of a date or timestamp.</summary>
    | Day
    /// <summary>The hours since 1970 of a timestamp.</summary>
    | Hour
    /// <summary>Always null (a dropped partition field of a v1 table).</summary>
    | Void
    /// <summary>A transform this library does not know (a table may name one a newer writer added).</summary>
    | Unknown

/// <summary>
/// A field of an Iceberg partition spec: a source column (dotted for a nested one), a transform of it, and the partition
/// field's name. The static members name the field as Iceberg does when no name is given (the source, then _bucket,
/// _trunc, _year, _month, _day or _hour).
/// </summary>
type IcebergPartitionField =
    { /// <summary>The source column, dotted for a nested one.</summary>
      Column: string
      /// <summary>The transform.</summary>
      Transform: IcebergTransform
      /// <summary>The partition field's name.</summary>
      Name: string }

    static member private Make(column: string, transform: IcebergTransform, name: string option, suffix: string) =
        if String.IsNullOrWhiteSpace column then invalidArg (nameof column) "The source column is required."
        match name with
        | Some n when String.IsNullOrWhiteSpace n -> invalidArg (nameof name) "A partition field's name cannot be blank."
        | _ -> ()
        { Column = column; Transform = transform; Name = defaultArg name (column + suffix) }

    /// <summary>The column's value itself, named after the column.</summary>
    static member Identity(column: string, ?name: string) = IcebergPartitionField.Make(column, IcebergTransform.Identity, name, "")

    /// <summary>A hash bucket of the column's value, named <c>column_bucket</c>.</summary>
    static member Bucket(column: string, buckets: int, ?name: string) =
        if buckets <= 0 then raise (ArgumentOutOfRangeException(nameof buckets, buckets, "A bucket transform needs at least one bucket."))
        IcebergPartitionField.Make(column, IcebergTransform.Bucket buckets, name, "_bucket")

    /// <summary>The column's value truncated to a width, named <c>column_trunc</c>.</summary>
    static member Truncate(column: string, width: int, ?name: string) =
        if width <= 0 then raise (ArgumentOutOfRangeException(nameof width, width, "A truncate transform needs a positive width."))
        IcebergPartitionField.Make(column, IcebergTransform.Truncate width, name, "_trunc")

    /// <summary>The years of a date or timestamp column, named <c>column_year</c>.</summary>
    static member Year(column: string, ?name: string) = IcebergPartitionField.Make(column, IcebergTransform.Year, name, "_year")

    /// <summary>The months of a date or timestamp column, named <c>column_month</c>.</summary>
    static member Month(column: string, ?name: string) = IcebergPartitionField.Make(column, IcebergTransform.Month, name, "_month")

    /// <summary>The days of a date or timestamp column, named <c>column_day</c>.</summary>
    static member Day(column: string, ?name: string) = IcebergPartitionField.Make(column, IcebergTransform.Day, name, "_day")

    /// <summary>The hours of a timestamp column, named <c>column_hour</c>.</summary>
    static member Hour(column: string, ?name: string) = IcebergPartitionField.Make(column, IcebergTransform.Hour, name, "_hour")

    /// <summary>The field as Iceberg writes its transform: <c>bucket[16](id)</c>, <c>day(ts)</c>, <c>identity(region)</c>.</summary>
    override this.ToString() =
        match this.Transform with
        | IcebergTransform.Bucket n -> $"bucket[{n}]({this.Column})"
        | IcebergTransform.Truncate w -> $"truncate[{w}]({this.Column})"
        | t -> $"{(string t).ToLowerInvariant()}({this.Column})"

    /// <summary>The transform as the spec writes it (<c>bucket[16]</c>), refused for one no table is partitioned by.</summary>
    member internal this.SpecTransform =
        let positive what (n: int) =
            if n <= 0 then invalidArg "partitionBy" $"The partition field '{this.Name}' needs a positive {what} parameter."
            n
        match this.Transform with
        | IcebergTransform.Identity -> "identity"
        | IcebergTransform.Bucket n ->
            let n = positive "Bucket" n
            $"bucket[{n}]"
        | IcebergTransform.Truncate w ->
            let w = positive "Truncate" w
            $"truncate[{w}]"
        | IcebergTransform.Year -> "year"
        | IcebergTransform.Month -> "month"
        | IcebergTransform.Day -> "day"
        | IcebergTransform.Hour -> "hour"
        | IcebergTransform.Void -> "void"
        | IcebergTransform.Unknown -> invalidArg "partitionBy" $"The partition field '{this.Name}' has a transform no table is partitioned by."

    static member internal Of(info: IcebergPartitionInfo) =
        let transform =
            match info.Transform with
            | "identity" -> IcebergTransform.Identity
            | "bucket" -> IcebergTransform.Bucket info.Parameter.Value
            | "truncate" -> IcebergTransform.Truncate info.Parameter.Value
            | "year" -> IcebergTransform.Year
            | "month" -> IcebergTransform.Month
            | "day" -> IcebergTransform.Day
            | "hour" -> IcebergTransform.Hour
            | "void" -> IcebergTransform.Void
            | _ -> IcebergTransform.Unknown
        { Column = info.Column; Transform = transform; Name = info.Name }

/// <summary>What an Iceberg write does with a table that is there already (one that is not is created).</summary>
[<RequireQualifiedAccess>]
type IcebergSaveMode =
    /// <summary>Adds the rows to the table.</summary>
    | Append
    /// <summary>Replaces the table's rows (with overwriteWhere, those it matches).</summary>
    | Overwrite
    /// <summary>Replaces the partitions the rows fall into (of the table's current partitioning).</summary>
    | OverwritePartitions
    /// <summary>Refuses to write.</summary>
    | ErrorIfExists
    /// <summary>Writes nothing.</summary>
    | Ignore

/// The arguments of Iceberg writes as the kernel takes them.
module internal IcebergWriteArgs =
    let mode (m: IcebergSaveMode option) =
        match defaultArg m IcebergSaveMode.Append with
        | IcebergSaveMode.Append -> IcebergKernelWriteMode.Append
        | IcebergSaveMode.Overwrite -> IcebergKernelWriteMode.Overwrite
        | IcebergSaveMode.OverwritePartitions -> IcebergKernelWriteMode.OverwritePartitions
        | IcebergSaveMode.ErrorIfExists -> IcebergKernelWriteMode.ErrorIfExists
        | IcebergSaveMode.Ignore -> IcebergKernelWriteMode.Ignore

    /// The partition fields' columns, transforms and names.
    let partitioning (fields: IcebergPartitionField seq option) =
        let fields = fields |> Option.map Array.ofSeq |> Option.defaultValue [||]
        fields |> Array.map _.Column, fields |> Array.map _.SpecTransform, fields |> Array.map _.Name

    let dictionary (map: Map<string, string> option) =
        map |> Option.map (fun m -> Collections.Generic.Dictionary<string, string>(m) :> Collections.Generic.IReadOnlyDictionary<_, _>) |> Option.toObj

    /// A clone of the expression for the kernel, which consumes it.
    let expr (e: Expr option) = e |> Option.map _.CloneHandle() |> Option.toObj

/// <summary>What an Iceberg table's current metadata tells about it.</summary>
type IcebergTableDetail =
    { /// <summary>Always iceberg.</summary>
      Format: string
      /// <summary>The table's UUID, if its metadata has one.</summary>
      Id: string option
      /// <summary>The table's location, as its metadata names it.</summary>
      Location: string
      /// <summary>Its current metadata file, if known.</summary>
      MetadataLocation: string option
      /// <summary>Its format version (1 to 3).</summary>
      FormatVersion: int
      /// <summary>When its metadata last changed.</summary>
      LastModified: DateTimeOffset
      /// <summary>Its current snapshot; none for a table without one (no rows yet).</summary>
      CurrentSnapshotId: int64 option
      /// <summary>The snapshots its metadata keeps.</summary>
      SnapshotCount: int
      /// <summary>Its current (default) partition spec; empty for an unpartitioned table.</summary>
      PartitionBy: IcebergPartitionField list
      /// <summary>The data files of the current snapshot, as its summary tells (total-data-files).</summary>
      NumFiles: int64 option
      /// <summary>The total size of the current snapshot's files, delete files included (total-files-size).</summary>
      SizeInBytes: int64 option
      /// <summary>The rows of the current snapshot before deletes are applied (total-records).</summary>
      NumRecords: int64 option
      /// <summary>Its table properties.</summary>
      Properties: Map<string, string>
      /// <summary>Its branches, sorted.</summary>
      Branches: string list
      /// <summary>Its tags, sorted.</summary>
      Tags: string list }

    static member internal Of(d: IcebergDetailInfo) =
        { Format = "iceberg"; Id = Option.ofObj d.Id; Location = d.Location; MetadataLocation = Option.ofObj d.MetadataLocation
          FormatVersion = d.FormatVersion; LastModified = d.LastModified; CurrentSnapshotId = Option.ofNullable d.CurrentSnapshotId
          SnapshotCount = d.SnapshotCount; PartitionBy = d.PartitionBy |> Seq.map IcebergPartitionField.Of |> List.ofSeq
          NumFiles = Option.ofNullable d.NumFiles; SizeInBytes = Option.ofNullable d.SizeInBytes; NumRecords = Option.ofNullable d.NumRecords
          Properties = d.Properties |> Seq.map (fun kv -> kv.Key, kv.Value) |> Map.ofSeq
          Branches = List.ofSeq d.Branches; Tags = List.ofSeq d.Tags }

/// <summary>Operations on Apache Iceberg tables at a path.</summary>
type Iceberg =
    /// <summary>What the table's current metadata tells about it (no data file is read).</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL), or one of its metadata files.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    static member Detail(location: string, ?cloudOptions: CloudOptions) : IcebergTableDetail =
        Iceberg.DetailCore(false, CancellationToken.None, location, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>What the table's current metadata tells about it (no data file is read).</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL), or one of its metadata files.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its request (or commit) is sent; a commit sent is not cancelled.</param>
    static member DetailAsync(location: string, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.DetailCore(true, defaultArg cancellationToken CancellationToken.None, location, ?cloudOptions = cloudOptions)

    static member internal DetailCore(async: bool, cancellationToken: CancellationToken, location: string,
        ?cloudOptions: CloudOptions) : Task<IcebergTableDetail> =
        task {
            let! __r1 = IcebergKernelDetail.DetailAsync(location, CloudOptions.ToCloudArgs cloudOptions, async = async,
                cancellationToken = cancellationToken)
            return IcebergTableDetail.Of(__r1)
        }

    /// <summary>
    /// Creates an empty Apache Iceberg table (format version 2, without snapshots) at a path, as Iceberg's Hadoop tables
    /// keep one: <c>metadata/v1.metadata.json</c> and <c>metadata/version-hint.text</c>, so that Spark and pyiceberg find
    /// it by its directory. Every column is optional. Types are taken without loss: integers of 8 to 32 bits (and
    /// unsigned ones of 8 and 16) as <c>int</c>, 64-bit and unsigned 32-bit as <c>long</c>, categorical and enum columns
    /// as <c>string</c>, datetimes as <c>timestamp</c> (with a time zone: <c>timestamptz</c>), times as <c>time</c>
    /// (written in microseconds); nanosecond datetimes and unsigned 64-bit integers are refused (format version 2 has no
    /// type for them; cast them first).
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="schema">The columns of the table.</param>
    /// <param name="partitionBy">The partition fields, in order (see the static members of IcebergPartitionField); none when omitted.</param>
    /// <param name="properties">Table properties; <c>write.parquet.compression-codec</c> is <c>zstd</c> unless given, as
    /// Iceberg's Java library sets it.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    static member CreateTable(location: string, schema: PolarsSchema, ?partitionBy: IcebergPartitionField seq, ?properties: Map<string, string>,
        ?cloudOptions: CloudOptions) : unit =
        Iceberg.CreateTableCore(false, CancellationToken.None, location, schema, ?partitionBy = partitionBy, ?properties = properties,
            ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>
    /// Creates an empty Apache Iceberg table (format version 2, without snapshots) at a path, as Iceberg's Hadoop tables
    /// keep one: <c>metadata/v1.metadata.json</c> and <c>metadata/version-hint.text</c>, so that Spark and pyiceberg find
    /// it by its directory. Every column is optional. Types are taken without loss: integers of 8 to 32 bits (and
    /// unsigned ones of 8 and 16) as <c>int</c>, 64-bit and unsigned 32-bit as <c>long</c>, categorical and enum columns
    /// as <c>string</c>, datetimes as <c>timestamp</c> (with a time zone: <c>timestamptz</c>), times as <c>time</c>
    /// (written in microseconds); nanosecond datetimes and unsigned 64-bit integers are refused (format version 2 has no
    /// type for them; cast them first).
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="schema">The columns of the table.</param>
    /// <param name="partitionBy">The partition fields, in order (see the static members of IcebergPartitionField); none when omitted.</param>
    /// <param name="properties">Table properties; <c>write.parquet.compression-codec</c> is <c>zstd</c> unless given, as
    /// Iceberg's Java library sets it.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its request (or commit) is sent; a commit sent is not cancelled.</param>
    static member CreateTableAsync(location: string, schema: PolarsSchema, ?partitionBy: IcebergPartitionField seq, ?properties: Map<string, string>,
        ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.CreateTableCore(true, defaultArg cancellationToken CancellationToken.None, location, schema, ?partitionBy = partitionBy,
            ?properties = properties, ?cloudOptions = cloudOptions)

    static member internal CreateTableCore(async: bool, cancellationToken: CancellationToken, location: string, schema: PolarsSchema,
        ?partitionBy: IcebergPartitionField seq, ?properties: Map<string, string>, ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            if isNull (box schema) then nullArg (nameof schema)
            let columns, transforms, names = IcebergWriteArgs.partitioning partitionBy
            let! __r1 = IcebergKernelWrite.CreateTableAsync(
                            location, schema.Handle, columns, transforms, names, IcebergWriteArgs.dictionary properties, CloudOptions.ToCloudArgs cloudOptions, async = async, cancellationToken = cancellationToken)
            return __r1
        }

    /// <summary>
    /// Deletes the rows of an Apache Iceberg table at a path that the predicate matches (a row for which it is null is
    /// kept), as one snapshot, the way the table's <c>write.delete.mode</c> says: copy-on-write (the default), a data
    /// file whose every row matches removed (by its partition values and metrics alone where they tell it), one holding
    /// some written again without them; merge-on-read, the rows written to position delete files, as Spark does. When
    /// no row matches, nothing is committed. A delete that another writer's commit overtook is made again on the table as
    /// it is then.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="predicate">The rows to delete, over the table's columns.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    static member Delete(location: string, predicate: Expr, ?cloudOptions: CloudOptions) : unit =
        Iceberg.DeleteCore(false, CancellationToken.None, location, predicate, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>
    /// Deletes the rows of an Apache Iceberg table at a path that the predicate matches (a row for which it is null is
    /// kept), as one snapshot, the way the table's <c>write.delete.mode</c> says: copy-on-write (the default), a data
    /// file whose every row matches removed (by its partition values and metrics alone where they tell it), one holding
    /// some written again without them; merge-on-read, the rows written to position delete files, as Spark does. When
    /// no row matches, nothing is committed. A delete that another writer's commit overtook is made again on the table as
    /// it is then.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="predicate">The rows to delete, over the table's columns.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its request (or commit) is sent; a commit sent is not cancelled.</param>
    static member DeleteAsync(location: string, predicate: Expr, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.DeleteCore(true, defaultArg cancellationToken CancellationToken.None, location, predicate, ?cloudOptions = cloudOptions)

    static member internal DeleteCore(async: bool, cancellationToken: CancellationToken, location: string, predicate: Expr,
        ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            if isNull (box predicate) then nullArg (nameof predicate)
            let! __r1 = IcebergKernelWrite.DeleteAsync(location, predicate.CloneHandle(), CloudOptions.ToCloudArgs cloudOptions, async = async,
                cancellationToken = cancellationToken)
            return __r1
        }

    /// <summary>
    /// Expires the old snapshots of an Apache Iceberg table at a path and deletes the files only they reached, as Spark's
    /// <c>expire_snapshots</c> procedure does: each branch keeps its newest snapshot, its newest <c>retainLast</c> ones and
    /// those younger than <c>olderThan</c> (a branch's own retention settings win; with neither given, the table's
    /// <c>history.expire.*</c> say: five days, one snapshot); tags keep their snapshots; refs past their
    /// <c>max-ref-age-ms</c> go, never main. When nothing expires, nothing is committed. Tables of format versions 1 to 3.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="olderThan">The age past which snapshots expire (default: the table's setting).</param>
    /// <param name="retainLast">The fewest snapshots each branch keeps, 1 or more (default: the table's setting).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    static member ExpireSnapshots(location: string, ?olderThan: TimeSpan, ?retainLast: int, ?cloudOptions: CloudOptions) : unit =
        Iceberg.ExpireSnapshotsCore(false, CancellationToken.None, location, ?olderThan = olderThan, ?retainLast = retainLast, ?cloudOptions = cloudOptions)
            .GetAwaiter().GetResult()

    /// <summary>
    /// Expires the old snapshots of an Apache Iceberg table at a path and deletes the files only they reached, as Spark's
    /// <c>expire_snapshots</c> procedure does: each branch keeps its newest snapshot, its newest <c>retainLast</c> ones and
    /// those younger than <c>olderThan</c> (a branch's own retention settings win; with neither given, the table's
    /// <c>history.expire.*</c> say: five days, one snapshot); tags keep their snapshots; refs past their
    /// <c>max-ref-age-ms</c> go, never main. When nothing expires, nothing is committed. Tables of format versions 1 to 3.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="olderThan">The age past which snapshots expire (default: the table's setting).</param>
    /// <param name="retainLast">The fewest snapshots each branch keeps, 1 or more (default: the table's setting).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    static member ExpireSnapshotsAsync(location: string, ?olderThan: TimeSpan, ?retainLast: int, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.ExpireSnapshotsCore(true, defaultArg cancellationToken CancellationToken.None, location, ?olderThan = olderThan, ?retainLast = retainLast,
            ?cloudOptions = cloudOptions)

    static member internal ExpireSnapshotsCore(async: bool, cancellationToken: CancellationToken, location: string, ?olderThan: TimeSpan, ?retainLast: int,
        ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            do! IcebergMaintenance.ExpireSnapshotsAsync(location, Option.toNullable olderThan, Option.toNullable retainLast, CloudOptions.ToCloudArgs cloudOptions,
                    async = async, cancellationToken = cancellationToken)
        }

    /// <summary>
    /// The orphan files of an Apache Iceberg table at a path, as Spark's <c>remove_orphan_files</c> procedure finds them
    /// (its dry run): the files under the table's location that no metadata reaches and older than <c>olderThan</c>, by
    /// their full locations. Only the table's location is searched; hidden files and directories (names starting with
    /// <c>_</c> or <c>.</c>) are passed over.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="olderThan">The age a file must pass, 24 hours at least (default: three days).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    static member FindOrphanFiles(location: string, ?olderThan: TimeSpan, ?cloudOptions: CloudOptions) : string list =
        Iceberg.OrphanFilesCore(false, CancellationToken.None, location, false, ?olderThan = olderThan, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>
    /// The orphan files of an Apache Iceberg table at a path, as Spark's <c>remove_orphan_files</c> procedure finds them
    /// (its dry run): the files under the table's location that no metadata reaches and older than <c>olderThan</c>, by
    /// their full locations. Only the table's location is searched; hidden files and directories (names starting with
    /// <c>_</c> or <c>.</c>) are passed over.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="olderThan">The age a file must pass, 24 hours at least (default: three days).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the search (a removal: the files removed so far stay removed).</param>
    static member FindOrphanFilesAsync(location: string, ?olderThan: TimeSpan, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.OrphanFilesCore(true, defaultArg cancellationToken CancellationToken.None, location, false, ?olderThan = olderThan, ?cloudOptions = cloudOptions)

    /// <summary>Removes the orphan files of an Apache Iceberg table at a path (those Iceberg.FindOrphanFiles finds), as Spark's <c>remove_orphan_files</c> does.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="olderThan">The age a file must pass, 24 hours at least (default: three days).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    static member RemoveOrphanFiles(location: string, ?olderThan: TimeSpan, ?cloudOptions: CloudOptions) : unit =
        Iceberg.OrphanFilesCore(false, CancellationToken.None, location, true, ?olderThan = olderThan, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()
        |> ignore

    /// <summary>Removes the orphan files of an Apache Iceberg table at a path (those Iceberg.FindOrphanFiles finds), as Spark's <c>remove_orphan_files</c> does.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="olderThan">The age a file must pass, 24 hours at least (default: three days).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the search (a removal: the files removed so far stay removed).</param>
    static member RemoveOrphanFilesAsync(location: string, ?olderThan: TimeSpan, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) : Task =
        Iceberg.OrphanFilesCore(true, defaultArg cancellationToken CancellationToken.None, location, true, ?olderThan = olderThan, ?cloudOptions = cloudOptions)

    static member internal OrphanFilesCore(async: bool, cancellationToken: CancellationToken, location: string, remove: bool, ?olderThan: TimeSpan,
        ?cloudOptions: CloudOptions) : Task<string list> =
        task {
            let args = CloudOptions.ToCloudArgs cloudOptions
            let! files =
                if remove then IcebergMaintenance.RemoveOrphanFilesAsync(location, Option.toNullable olderThan, args, async = async, cancellationToken = cancellationToken)
                else IcebergMaintenance.FindOrphanFilesAsync(location, Option.toNullable olderThan, args, async = async, cancellationToken = cancellationToken)
            return List.ofSeq files
        }

    /// <summary>
    /// Compacts the data files of an Apache Iceberg table at a path, as Spark's <c>rewrite_data_files</c> procedure does
    /// by default (bin-packing): small files (and too large ones, and those deletes removed many rows of) are read with
    /// their deletes applied and written again as files of about the table's target size (<c>write.target-file-size-bytes</c>),
    /// partition by partition, in one commit; the rows do not change. With <c>where</c>, only the files whose partition
    /// values and statistics show they may hold a matching row are looked at. Delete files that apply to no row any more
    /// go in the same commit. When nothing is to be rewritten, nothing is committed. Version 2 tables.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="where">The rows whose data files may be rewritten, over the table's columns (default: every file).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    static member RewriteDataFiles(location: string, ?where: Expr, ?cloudOptions: CloudOptions) : unit =
        Iceberg.RewriteDataFilesCore(false, CancellationToken.None, location, ?where = where, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>
    /// Compacts the data files of an Apache Iceberg table at a path, as Spark's <c>rewrite_data_files</c> procedure does
    /// by default (bin-packing); see Iceberg.RewriteDataFiles.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="where">The rows whose data files may be rewritten, over the table's columns (default: every file).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    static member RewriteDataFilesAsync(location: string, ?where: Expr, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.RewriteDataFilesCore(true, defaultArg cancellationToken CancellationToken.None, location, ?where = where, ?cloudOptions = cloudOptions)

    static member internal RewriteDataFilesCore(async: bool, cancellationToken: CancellationToken, location: string, ?where: Expr,
        ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            let predicate = match where with Some w -> w.CloneHandle() | None -> null
            do! IcebergMaintenance.RewriteDataFilesAsync(location, predicate, CloudOptions.ToCloudArgs cloudOptions, async = async,
                    cancellationToken = cancellationToken)
        }

    /// <summary>
    /// Rewrites the manifests of an Apache Iceberg table at a path, as Spark's <c>rewrite_manifests</c> procedure does: the
    /// current snapshot's manifests of the current partition spec are written again as few manifests of about
    /// <c>commit.manifest.target-size-bytes</c> (8 MiB), a partition's files together, in one commit. Files and rows do
    /// not change. Version 2 tables.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    static member RewriteManifests(location: string, ?cloudOptions: CloudOptions) : unit =
        Iceberg.RewriteManifestsCore(false, CancellationToken.None, location, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>Rewrites the manifests of an Apache Iceberg table at a path, as Spark's <c>rewrite_manifests</c> procedure does; see Iceberg.RewriteManifests.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the manifests written are then deleted); a commit sent is not cancelled.</param>
    static member RewriteManifestsAsync(location: string, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.RewriteManifestsCore(true, defaultArg cancellationToken CancellationToken.None, location, ?cloudOptions = cloudOptions)

    static member internal RewriteManifestsCore(async: bool, cancellationToken: CancellationToken, location: string, ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            do! IcebergMaintenance.RewriteManifestsAsync(location, CloudOptions.ToCloudArgs cloudOptions, async = async, cancellationToken = cancellationToken)
        }

    /// <summary>
    /// The snapshots of an Apache Iceberg table, as Spark's <c>snapshots</c> metadata table lists them: one row each, in
    /// the order of the metadata, with <c>committed_at</c> (UTC), <c>snapshot_id</c>, <c>parent_id</c> (null for the
    /// first), <c>operation</c> (<c>append</c>, <c>overwrite</c>, <c>delete</c>, <c>replace</c>), <c>manifest_list</c>
    /// and <c>summary</c> (a map of the rest of the snapshot's summary).
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL), or one of its metadata files.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    static member Snapshots(location: string, ?cloudOptions: CloudOptions) : DataFrame =
        Iceberg.SnapshotsCore(false, CancellationToken.None, location, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>
    /// The snapshots of an Apache Iceberg table, as Spark's <c>snapshots</c> metadata table lists them: one row each, in
    /// the order of the metadata, with <c>committed_at</c> (UTC), <c>snapshot_id</c>, <c>parent_id</c> (null for the
    /// first), <c>operation</c> (<c>append</c>, <c>overwrite</c>, <c>delete</c>, <c>replace</c>), <c>manifest_list</c>
    /// and <c>summary</c> (a map of the rest of the snapshot's summary).
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL), or one of its metadata files.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its request (or commit) is sent; a commit sent is not cancelled.</param>
    static member SnapshotsAsync(location: string, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.SnapshotsCore(true, defaultArg cancellationToken CancellationToken.None, location, ?cloudOptions = cloudOptions)

    static member internal SnapshotsCore(async: bool, cancellationToken: CancellationToken, location: string,
        ?cloudOptions: CloudOptions) : Task<DataFrame> =
        task {
            let! __r1 = IcebergKernelDetail.SnapshotsAsync(location, CloudOptions.ToCloudArgs cloudOptions, async = async,
                cancellationToken = cancellationToken)
            return new DataFrame(__r1)
        }

    /// <summary>
    /// Updates the columns of the rows of an Apache Iceberg table at a path that the predicate matches (every row when
    /// omitted; a row for which it is null is kept), as SQL <c>UPDATE table SET col = value WHERE predicate</c>, in one
    /// snapshot. Each value is evaluated over the row before the update and cast to the column's type (a value that does
    /// not fit fails). The table's <c>write.update.mode</c> says how: copy-on-write (the default) or merge-on-read (the
    /// updated rows in new data files, the old ones in position delete files). When no row matches, nothing is committed.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="set">Column names mapped to the expressions of their new values.</param>
    /// <param name="predicate">The rows to update, over the table's columns; every row when omitted.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    static member Update(location: string, set: Map<string, Expr>, ?predicate: Expr, ?cloudOptions: CloudOptions) : unit =
        Iceberg.UpdateCore(false, CancellationToken.None, location, set, ?predicate = predicate,
            ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>
    /// Updates the columns of the rows of an Apache Iceberg table at a path that the predicate matches (every row when
    /// omitted; a row for which it is null is kept), as SQL <c>UPDATE table SET col = value WHERE predicate</c>, in one
    /// snapshot. Each value is evaluated over the row before the update and cast to the column's type (a value that does
    /// not fit fails). The table's <c>write.update.mode</c> says how: copy-on-write (the default) or merge-on-read (the
    /// updated rows in new data files, the old ones in position delete files). When no row matches, nothing is committed.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="set">Column names mapped to the expressions of their new values.</param>
    /// <param name="predicate">The rows to update, over the table's columns; every row when omitted.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its request (or commit) is sent; a commit sent is not cancelled.</param>
    static member UpdateAsync(location: string, set: Map<string, Expr>, ?predicate: Expr, ?cloudOptions: CloudOptions,
        ?cancellationToken: CancellationToken) =
        Iceberg.UpdateCore(true, defaultArg cancellationToken CancellationToken.None, location, set, ?predicate = predicate,
            ?cloudOptions = cloudOptions)

    static member internal UpdateCore(async: bool, cancellationToken: CancellationToken, location: string, set: Map<string, Expr>, ?predicate: Expr,
        ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            if Map.isEmpty set then invalidArg (nameof set) "An update sets at least one column."
            let! __r1 = IcebergKernelWrite.UpdateAsync(
                            location, (match predicate with Some p -> p.CloneHandle() | None -> null), set |> Map.keys |> Seq.toArray,
                            set |> Map.values |> Seq.map (fun v -> v.CloneHandle()) |> Seq.toArray, CloudOptions.ToCloudArgs cloudOptions, async = async, cancellationToken = cancellationToken)
            return __r1
        }


/// <summary>How a client authenticates to an Iceberg REST catalog.</summary>
[<RequireQualifiedAccess>]
type IcebergRestCredentials =
    /// <summary>A bearer token sent with every request.</summary>
    | Bearer of token: string
    /// <summary>
    /// OAuth2 client credentials: a token is asked for with them at the first request and asked for again before it
    /// expires (and when the catalog refuses it). Scope: <c>catalog</c> when none (Apache Polaris refuses it and grants
    /// <c>PRINCIPAL_ROLE:ALL</c> or <c>PRINCIPAL_ROLE:</c> and a role's name); token endpoint: the catalog's own
    /// <c>/v1/oauth/tokens</c> when none.
    /// </summary>
    | OAuth2 of clientId: string * clientSecret: string * scope: string option * tokenUri: string option
    /// <summary>
    /// AWS Signature Version 4 for catalogs AWS serves, with the environment's AWS credentials as the S3 clients find
    /// them. The signing name as the service's documentation names it; <c>execute-api</c> (API Gateway, Iceberg's
    /// clients' default) when none.
    /// </summary>
    | SigV4 of region: string * signingName: string option

    override this.ToString() =
        match this with
        | Bearer _ -> "Bearer(***)"
        | OAuth2(clientId, _, _, _) -> $"OAuth2({clientId}, ***)"
        | SigV4(region, name) ->
            let signingName = defaultArg name "execute-api"
            $"SigV4({region}, {signingName})"

/// <summary>
/// A catalog that serves the Apache Iceberg REST catalog API: its namespaces and tables, and scans of its tables read by
/// Polars.NET's own Iceberg reader with the storage settings and credentials the catalog vends. Vended credentials are
/// renewed before they expire; once the catalog is disposed, a frame made from it works until the credentials it holds
/// expire. Namespaces are given by their levels, such as <c>[| "sales" |]</c> or <c>[| "sales"; "eu" |]</c>.
/// </summary>
/// <param name="uri">The catalog's URL, before <c>/v1</c> (for example <c>http://localhost:8181</c>).</param>
/// <param name="credentials">How to authenticate; none for an open catalog.</param>
/// <param name="warehouse">The warehouse to ask the catalog for; its default when none.</param>
type IcebergRestCatalog(uri: string, ?credentials: IcebergRestCredentials, ?warehouse: string) =
    let handle =
        let warehouse = Option.toObj warehouse
        match credentials with
        | Some(IcebergRestCredentials.Bearer token) -> new IcebergRestCatalogHandle(uri, warehouse, token, null, null, null, null)
        | Some(IcebergRestCredentials.OAuth2(clientId, secret, scope, tokenUri)) ->
            new IcebergRestCatalogHandle(uri, warehouse, null, clientId, secret, Option.toObj scope, Option.toObj tokenUri)
        | Some(IcebergRestCredentials.SigV4(region, name)) ->
            new IcebergRestCatalogHandle(uri, warehouse, null, null, null, null, null, region, Option.toObj name)
        | None -> new IcebergRestCatalogHandle(uri, warehouse, null, null, null, null, null)

    let dictionary = IcebergWriteArgs.dictionary

    /// <summary>The namespaces directly under the parent (the top level when none), each by its levels.</summary>
    member this.ListNamespaces(?parent: string array) : string array list =
        this.ListNamespacesCore(false, CancellationToken.None, ?parent = parent).GetAwaiter().GetResult()

    /// <summary>The namespaces directly under the parent (the top level when none), each by its levels.</summary>
    member this.ListNamespacesAsync(?parent: string array, ?cancellationToken: CancellationToken) =
        this.ListNamespacesCore(true, defaultArg cancellationToken CancellationToken.None, ?parent = parent)

    member internal this.ListNamespacesCore(async: bool, cancellationToken: CancellationToken, ?parent: string array) : Task<(string array list)> =
        task {
            let! __r1 = handle.ListNamespacesAsync(Option.toObj parent, async = async, cancellationToken = cancellationToken)
            return __r1 |> List.ofSeq
        }

    /// <summary>Creates a namespace (the catalog may add properties, such as location: see NamespaceProperties).</summary>
    member this.CreateNamespace(ns: string array, ?properties: Map<string, string>) : unit =
        this.CreateNamespaceCore(false, CancellationToken.None, ns, ?properties = properties).GetAwaiter().GetResult()

    /// <summary>Creates a namespace (the catalog may add properties, such as location: see NamespaceProperties).</summary>
    member this.CreateNamespaceAsync(ns: string array, ?properties: Map<string, string>, ?cancellationToken: CancellationToken) =
        this.CreateNamespaceCore(true, defaultArg cancellationToken CancellationToken.None, ns, ?properties = properties)

    member internal this.CreateNamespaceCore(async: bool, cancellationToken: CancellationToken, ns: string array, ?properties: Map<string,
        string>) : Task<unit> =
        task {
            let! __r1 = handle.CreateNamespaceAsync(ns, dictionary properties, async = async, cancellationToken = cancellationToken)
            return __r1
        }

    /// <summary>Whether the namespace exists.</summary>
    member this.NamespaceExists(ns: string array) : bool =
        this.NamespaceExistsCore(false, CancellationToken.None, ns).GetAwaiter().GetResult()

    /// <summary>Whether the namespace exists.</summary>
    member this.NamespaceExistsAsync(ns: string array, ?cancellationToken: CancellationToken) =
        this.NamespaceExistsCore(true, defaultArg cancellationToken CancellationToken.None, ns)

    member internal this.NamespaceExistsCore(async: bool, cancellationToken: CancellationToken, ns: string array) : Task<bool> =
        task {
            return handle.NamespaceExists ns
        }

    /// <summary>The namespace's properties.</summary>
    member this.NamespaceProperties(ns: string array) : Map<string, string> =
        this.NamespacePropertiesCore(false, CancellationToken.None, ns).GetAwaiter().GetResult()

    /// <summary>The namespace's properties.</summary>
    member this.NamespacePropertiesAsync(ns: string array, ?cancellationToken: CancellationToken) =
        this.NamespacePropertiesCore(true, defaultArg cancellationToken CancellationToken.None, ns)

    member internal this.NamespacePropertiesCore(async: bool, cancellationToken: CancellationToken, ns: string array) : Task<(Map<string, string>)> =
        task {
            return handle.NamespaceProperties ns |> Seq.map (fun kv -> kv.Key, kv.Value) |> Map.ofSeq
        }

    /// <summary>Sets and removes properties of a namespace (removing one it does not have is no error).</summary>
    member this.UpdateNamespaceProperties(ns: string array, ?updates: Map<string, string>, ?removals: string seq) : unit =
        this.UpdateNamespacePropertiesCore(false, CancellationToken.None, ns, ?updates = updates, ?removals = removals).GetAwaiter().GetResult()

    /// <summary>Sets and removes properties of a namespace (removing one it does not have is no error).</summary>
    member this.UpdateNamespacePropertiesAsync(ns: string array, ?updates: Map<string, string>, ?removals: string seq,
        ?cancellationToken: CancellationToken) =
        this.UpdateNamespacePropertiesCore(true, defaultArg cancellationToken CancellationToken.None, ns, ?updates = updates, ?removals = removals)

    member internal this.UpdateNamespacePropertiesCore(async: bool, cancellationToken: CancellationToken, ns: string array, ?updates: Map<string,
        string>, ?removals: string seq) : Task<unit> =
        task {
            let! __r1 = handle.UpdateNamespacePropertiesAsync(ns, dictionary updates, Option.toObj removals, async = async,
                cancellationToken = cancellationToken)
            return __r1
        }

    /// <summary>Drops an empty namespace.</summary>
    member this.DropNamespace(ns: string array) : unit =
        this.DropNamespaceCore(false, CancellationToken.None, ns).GetAwaiter().GetResult()

    /// <summary>Drops an empty namespace.</summary>
    member this.DropNamespaceAsync(ns: string array, ?cancellationToken: CancellationToken) =
        this.DropNamespaceCore(true, defaultArg cancellationToken CancellationToken.None, ns)

    member internal this.DropNamespaceCore(async: bool, cancellationToken: CancellationToken, ns: string array) : Task<unit> =
        task {
            return handle.DropNamespace ns
        }

    /// <summary>The names of the tables in a namespace.</summary>
    member this.ListTables(ns: string array) : string list =
        this.ListTablesCore(false, CancellationToken.None, ns).GetAwaiter().GetResult()

    /// <summary>The names of the tables in a namespace.</summary>
    member this.ListTablesAsync(ns: string array, ?cancellationToken: CancellationToken) =
        this.ListTablesCore(true, defaultArg cancellationToken CancellationToken.None, ns)

    member internal this.ListTablesCore(async: bool, cancellationToken: CancellationToken, ns: string array) : Task<(string list)> =
        task {
            return handle.ListTables ns |> List.ofSeq
        }

    /// <summary>Whether the table exists.</summary>
    member this.TableExists(ns: string array, table: string) : bool =
        this.TableExistsCore(false, CancellationToken.None, ns, table).GetAwaiter().GetResult()

    /// <summary>Whether the table exists.</summary>
    member this.TableExistsAsync(ns: string array, table: string, ?cancellationToken: CancellationToken) =
        this.TableExistsCore(true, defaultArg cancellationToken CancellationToken.None, ns, table)

    member internal this.TableExistsCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string) : Task<bool> =
        task {
            let! __r1 = handle.TableExistsAsync(ns, table, async = async, cancellationToken = cancellationToken)
            return __r1
        }

    /// <summary>
    /// Scans a table of the catalog into a LazyFrame, as LazyFrame.ScanIceberg scans a table at a path: the catalog sends
    /// the table's metadata, and its files are read with the storage settings and credentials the catalog vends, laid
    /// over the cloud options (a key the catalog sends replaces the key of exactly the same spelling).
    /// </summary>
    member this.ScanTable(ns: string array, table: string, ?snapshotId: int64, ?reference: string, ?asOf: DateTimeOffset, ?includePathColumn: string,
        ?cloudOptions: CloudOptions) : LazyFrame =
        this.ScanTableCore(false, CancellationToken.None, ns, table, ?snapshotId = snapshotId, ?reference = reference, ?asOf = asOf,
            ?includePathColumn = includePathColumn, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>
    /// Scans a table of the catalog into a LazyFrame, as LazyFrame.ScanIceberg scans a table at a path: the catalog sends
    /// the table's metadata, and its files are read with the storage settings and credentials the catalog vends, laid
    /// over the cloud options (a key the catalog sends replaces the key of exactly the same spelling).
    /// </summary>
    member this.ScanTableAsync(ns: string array, table: string, ?snapshotId: int64, ?reference: string, ?asOf: DateTimeOffset,
        ?includePathColumn: string, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        this.ScanTableCore(true, defaultArg cancellationToken CancellationToken.None, ns, table, ?snapshotId = snapshotId, ?reference = reference,
            ?asOf = asOf, ?includePathColumn = includePathColumn, ?cloudOptions = cloudOptions)

    member internal this.ScanTableCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string, ?snapshotId: int64,
        ?reference: string, ?asOf: DateTimeOffset, ?includePathColumn: string, ?cloudOptions: CloudOptions) : Task<LazyFrame> =
        task {
            let! __r1 = handle.ScanAsync(
                            ns, table, Option.toNullable snapshotId, Option.toObj reference, Option.toNullable asOf, Option.toObj includePathColumn,
                            CloudOptions.ToCloudArgs cloudOptions, async = async, cancellationToken = cancellationToken)
            let h =
                __r1
            return new LazyFrame(h)
        }

    /// <summary>Reads a table of the catalog into a new DataFrame (see ScanTable).</summary>
    member this.ReadTable(
        ns: string array,
        table: string,
        ?snapshotId: int64,
        ?reference: string,
        ?asOf: DateTimeOffset,
        ?includePathColumn: string,
        ?cloudOptions: CloudOptions
    ) : DataFrame =
        use lf =
            this.ScanTable(
                ns, table, ?snapshotId = snapshotId, ?reference = reference, ?asOf = asOf, ?includePathColumn = includePathColumn,
                ?cloudOptions = cloudOptions)
        lf.CollectEagerRead()

    /// <summary>What the table's current metadata tells about it, as the catalog sends it (no data file is read).</summary>
    member this.Detail(ns: string array, table: string) : IcebergTableDetail =
        this.DetailCore(false, CancellationToken.None, ns, table).GetAwaiter().GetResult()

    /// <summary>What the table's current metadata tells about it, as the catalog sends it (no data file is read).</summary>
    member this.DetailAsync(ns: string array, table: string, ?cancellationToken: CancellationToken) =
        this.DetailCore(true, defaultArg cancellationToken CancellationToken.None, ns, table)

    member internal this.DetailCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string) : Task<IcebergTableDetail> =
        task {
            let! __r1 = handle.DetailAsync(ns, table, async = async, cancellationToken = cancellationToken)
            return IcebergTableDetail.Of(__r1)
        }

    /// <summary>Drops a table from the catalog. Its files stay unless purge asks the catalog to delete them too.</summary>
    member this.DropTable(ns: string array, table: string, ?purge: bool) : unit =
        this.DropTableCore(false, CancellationToken.None, ns, table, ?purge = purge).GetAwaiter().GetResult()

    /// <summary>Drops a table from the catalog. Its files stay unless purge asks the catalog to delete them too.</summary>
    member this.DropTableAsync(ns: string array, table: string, ?purge: bool, ?cancellationToken: CancellationToken) =
        this.DropTableCore(true, defaultArg cancellationToken CancellationToken.None, ns, table, ?purge = purge)

    member internal this.DropTableCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string,
        ?purge: bool) : Task<unit> =
        task {
            let! __r1 = handle.DropTableAsync(ns, table, defaultArg purge false, async = async, cancellationToken = cancellationToken)
            return __r1
        }

    /// <summary>Renames a table, possibly into another namespace.</summary>
    member this.RenameTable(ns: string array, table: string, toNamespace: string array, toTable: string) : unit =
        this.RenameTableCore(false, CancellationToken.None, ns, table, toNamespace, toTable).GetAwaiter().GetResult()

    /// <summary>Renames a table, possibly into another namespace.</summary>
    member this.RenameTableAsync(ns: string array, table: string, toNamespace: string array, toTable: string, ?cancellationToken: CancellationToken) =
        this.RenameTableCore(true, defaultArg cancellationToken CancellationToken.None, ns, table, toNamespace, toTable)

    member internal this.RenameTableCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string,
        toNamespace: string array, toTable: string) : Task<unit> =
        task {
            let! __r1 = handle.RenameTableAsync(ns, table, toNamespace, toTable, async = async, cancellationToken = cancellationToken)
            return __r1
        }

    /// <summary>Registers an existing table (written elsewhere) under a name, from its metadata file.</summary>
    member this.RegisterTable(ns: string array, table: string, metadataLocation: string) : unit =
        this.RegisterTableCore(false, CancellationToken.None, ns, table, metadataLocation).GetAwaiter().GetResult()

    /// <summary>Registers an existing table (written elsewhere) under a name, from its metadata file.</summary>
    member this.RegisterTableAsync(ns: string array, table: string, metadataLocation: string, ?cancellationToken: CancellationToken) =
        this.RegisterTableCore(true, defaultArg cancellationToken CancellationToken.None, ns, table, metadataLocation)

    member internal this.RegisterTableCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string,
        metadataLocation: string) : Task<unit> =
        task {
            let! __r1 = handle.RegisterTableAsync(ns, table, metadataLocation, async = async, cancellationToken = cancellationToken)
            return __r1
        }

    /// <summary>
    /// Creates an empty table in the catalog (format version 2), with columns typed as Iceberg.CreateTable types them; the
    /// catalog chooses where it is kept unless location is given.
    /// </summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="schema">The columns of the table.</param>
    /// <param name="partitionBy">The partition fields, in order; none when omitted.</param>
    /// <param name="properties">Table properties.</param>
    /// <param name="location">Where the table is kept; the catalog's choice when omitted.</param>
    member this.CreateTable(ns: string array, table: string, schema: PolarsSchema, ?partitionBy: IcebergPartitionField seq, ?properties: Map<string,
        string>, ?location: string) : unit =
        this.CreateTableCore(false, CancellationToken.None, ns, table, schema, ?partitionBy = partitionBy, ?properties = properties,
            ?location = location).GetAwaiter().GetResult()

    /// <summary>
    /// Creates an empty table in the catalog (format version 2), with columns typed as Iceberg.CreateTable types them; the
    /// catalog chooses where it is kept unless location is given.
    /// </summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="schema">The columns of the table.</param>
    /// <param name="partitionBy">The partition fields, in order; none when omitted.</param>
    /// <param name="properties">Table properties.</param>
    /// <param name="location">Where the table is kept; the catalog's choice when omitted.</param>
    /// <param name="cancellationToken">Cancels the operation until its request (or commit) is sent; a commit sent is not cancelled.</param>
    member this.CreateTableAsync(ns: string array, table: string, schema: PolarsSchema, ?partitionBy: IcebergPartitionField seq,
        ?properties: Map<string, string>, ?location: string, ?cancellationToken: CancellationToken) =
        this.CreateTableCore(true, defaultArg cancellationToken CancellationToken.None, ns, table, schema, ?partitionBy = partitionBy,
            ?properties = properties, ?location = location)

    member internal this.CreateTableCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string, schema: PolarsSchema,
        ?partitionBy: IcebergPartitionField seq, ?properties: Map<string, string>, ?location: string) : Task<unit> =
        task {
            if isNull (box schema) then nullArg (nameof schema)
            let columns, transforms, names = IcebergWriteArgs.partitioning partitionBy
            let! __r1 = handle.CreateTableAsync(ns, table, schema.Handle, columns, transforms, names, dictionary properties, Option.toObj location,
                async = async, cancellationToken = cancellationToken)
            return __r1
        }

    /// <summary>
    /// Writes the rows to a table of the catalog as LazyFrame.SinkIceberg writes them to one at a path (the same save
    /// modes, overwriteWhere, alignment and refusals): the files go to the table's locations with the credentials the
    /// catalog vends, and the snapshot is committed through the catalog, made again on the table as it is then when
    /// another writer committed first. A table the catalog does not have is staged and made by the commit, so that it is
    /// there with its rows or not at all. A commit the catalog answered with a server error (or not at all) may have
    /// taken: the files are kept and the exception says so.
    /// </summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="rows">The rows.</param>
    /// <param name="mode">What to do with a table that is there; Append when omitted.</param>
    /// <param name="overwriteWhere">With IcebergSaveMode.Overwrite, the rows replaced; every row when omitted.</param>
    /// <param name="partitionBy">The partition fields of a table this write creates; for one that is there, its own (or none).</param>
    /// <param name="properties">The properties of a table this write creates.</param>
    /// <param name="cloudOptions">Storage settings under the catalog's.</param>
    member this.SinkTable(ns: string array, table: string, rows: LazyFrame, ?mode: IcebergSaveMode, ?overwriteWhere: Expr,
        ?partitionBy: IcebergPartitionField seq, ?properties: Map<string, string>, ?cloudOptions: CloudOptions) : unit =
        this.SinkTableCore(false, CancellationToken.None, ns, table, rows, ?mode = mode, ?overwriteWhere = overwriteWhere, ?partitionBy = partitionBy,
            ?properties = properties, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>
    /// Writes the rows to a table of the catalog as LazyFrame.SinkIceberg writes them to one at a path (the same save
    /// modes, overwriteWhere, alignment and refusals): the files go to the table's locations with the credentials the
    /// catalog vends, and the snapshot is committed through the catalog, made again on the table as it is then when
    /// another writer committed first. A table the catalog does not have is staged and made by the commit, so that it is
    /// there with its rows or not at all. A commit the catalog answered with a server error (or not at all) may have
    /// taken: the files are kept and the exception says so.
    /// </summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="rows">The rows.</param>
    /// <param name="mode">What to do with a table that is there; Append when omitted.</param>
    /// <param name="overwriteWhere">With IcebergSaveMode.Overwrite, the rows replaced; every row when omitted.</param>
    /// <param name="partitionBy">The partition fields of a table this write creates; for one that is there, its own (or none).</param>
    /// <param name="properties">The properties of a table this write creates.</param>
    /// <param name="cloudOptions">Storage settings under the catalog's.</param>
    /// <param name="cancellationToken">Cancels the operation until its request (or commit) is sent; a commit sent is not cancelled.</param>
    member this.SinkTableAsync(ns: string array, table: string, rows: LazyFrame, ?mode: IcebergSaveMode, ?overwriteWhere: Expr,
        ?partitionBy: IcebergPartitionField seq, ?properties: Map<string, string>, ?cloudOptions: CloudOptions,
        ?cancellationToken: CancellationToken) =
        this.SinkTableCore(true, defaultArg cancellationToken CancellationToken.None, ns, table, rows, ?mode = mode, ?overwriteWhere = overwriteWhere,
            ?partitionBy = partitionBy, ?properties = properties, ?cloudOptions = cloudOptions)

    member internal this.SinkTableCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string, rows: LazyFrame,
        ?mode: IcebergSaveMode, ?overwriteWhere: Expr, ?partitionBy: IcebergPartitionField seq, ?properties: Map<string, string>,
        ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            if isNull (box rows) then nullArg (nameof rows)
            let columns, transforms, names = IcebergWriteArgs.partitioning partitionBy
            let! __r1 = handle.WriteAsync(
                            ns, table, rows.CloneHandle(), IcebergWriteArgs.mode mode, IcebergWriteArgs.expr overwriteWhere, columns, transforms, names,
                            dictionary properties, CloudOptions.ToCloudArgs cloudOptions, async = async, cancellationToken = cancellationToken)
            return __r1
        }

    /// <summary>Writes the frame's rows to a table of the catalog, as SinkTable writes them.</summary>
    member this.WriteTable(ns: string array, table: string, rows: DataFrame, ?mode: IcebergSaveMode, ?overwriteWhere: Expr,
        ?partitionBy: IcebergPartitionField seq, ?properties: Map<string, string>, ?cloudOptions: CloudOptions) : unit =
        this.WriteTableCore(false, CancellationToken.None, ns, table, rows, ?mode = mode, ?overwriteWhere = overwriteWhere,
            ?partitionBy = partitionBy, ?properties = properties, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>Writes the frame's rows to a table of the catalog, as SinkTable writes them.</summary>
    member this.WriteTableAsync(ns: string array, table: string, rows: DataFrame, ?mode: IcebergSaveMode, ?overwriteWhere: Expr,
        ?partitionBy: IcebergPartitionField seq, ?properties: Map<string, string>, ?cloudOptions: CloudOptions,
        ?cancellationToken: CancellationToken) =
        this.WriteTableCore(true, defaultArg cancellationToken CancellationToken.None, ns, table, rows, ?mode = mode,
            ?overwriteWhere = overwriteWhere, ?partitionBy = partitionBy, ?properties = properties, ?cloudOptions = cloudOptions)

    member internal this.WriteTableCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string, rows: DataFrame,
        ?mode: IcebergSaveMode, ?overwriteWhere: Expr, ?partitionBy: IcebergPartitionField seq, ?properties: Map<string, string>,
        ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            if isNull (box rows) then nullArg (nameof rows)
            use lf = rows.Lazy()
            let! __r1 = this.SinkTableCore(
                            async, cancellationToken, ns, table, lf, ?mode = mode, ?overwriteWhere = overwriteWhere, ?partitionBy = partitionBy, ?properties = properties,
                            ?cloudOptions = cloudOptions)
            return __r1
        }

    /// <summary>
    /// Deletes the rows of a table of the catalog that the predicate matches, as Iceberg.Delete deletes them from one at
    /// a path (as the table's write.delete.mode says, one snapshot committed through the catalog; none when no row matches).
    /// </summary>
    member this.Delete(ns: string array, table: string, predicate: Expr, ?cloudOptions: CloudOptions) : unit =
        this.DeleteCore(false, CancellationToken.None, ns, table, predicate, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>
    /// Deletes the rows of a table of the catalog that the predicate matches, as Iceberg.Delete deletes them from one at
    /// a path (as the table's write.delete.mode says, one snapshot committed through the catalog; none when no row matches).
    /// </summary>
    member this.DeleteAsync(ns: string array, table: string, predicate: Expr, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        this.DeleteCore(true, defaultArg cancellationToken CancellationToken.None, ns, table, predicate, ?cloudOptions = cloudOptions)

    member internal this.DeleteCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string, predicate: Expr,
        ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            if isNull (box predicate) then nullArg (nameof predicate)
            let! __r1 = handle.DeleteAsync(ns, table, predicate.CloneHandle(), CloudOptions.ToCloudArgs cloudOptions, async = async,
                cancellationToken = cancellationToken)
            return __r1
        }

    /// <summary>
    /// Expires the old snapshots of a table of the catalog and deletes the files only they reached, as Iceberg.ExpireSnapshots
    /// does at a path (the commit made through the catalog, the files deleted with the credentials it vends).
    /// </summary>
    member this.ExpireSnapshots(ns: string array, table: string, ?olderThan: TimeSpan, ?retainLast: int, ?cloudOptions: CloudOptions) : unit =
        this.ExpireSnapshotsCore(false, CancellationToken.None, ns, table, ?olderThan = olderThan, ?retainLast = retainLast, ?cloudOptions = cloudOptions)
            .GetAwaiter().GetResult()

    /// <summary>
    /// Expires the old snapshots of a table of the catalog and deletes the files only they reached, as Iceberg.ExpireSnapshots
    /// does at a path (the commit made through the catalog, the files deleted with the credentials it vends).
    /// </summary>
    member this.ExpireSnapshotsAsync(ns: string array, table: string, ?olderThan: TimeSpan, ?retainLast: int, ?cloudOptions: CloudOptions,
        ?cancellationToken: CancellationToken) =
        this.ExpireSnapshotsCore(true, defaultArg cancellationToken CancellationToken.None, ns, table, ?olderThan = olderThan, ?retainLast = retainLast,
            ?cloudOptions = cloudOptions)

    member internal this.ExpireSnapshotsCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string, ?olderThan: TimeSpan,
        ?retainLast: int, ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            do! handle.ExpireSnapshotsAsync(ns, table, Option.toNullable olderThan, Option.toNullable retainLast, CloudOptions.ToCloudArgs cloudOptions,
                    async = async, cancellationToken = cancellationToken)
        }

    /// <summary>
    /// Compacts the data files of a table of the catalog, as Iceberg.RewriteDataFiles does at a path (the files written
    /// with the credentials the catalog vends, the commit made through the catalog).
    /// </summary>
    member this.RewriteDataFiles(ns: string array, table: string, ?where: Expr, ?cloudOptions: CloudOptions) : unit =
        this.RewriteDataFilesCore(false, CancellationToken.None, ns, table, ?where = where, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>
    /// Compacts the data files of a table of the catalog, as Iceberg.RewriteDataFiles does at a path (the files written
    /// with the credentials the catalog vends, the commit made through the catalog).
    /// </summary>
    member this.RewriteDataFilesAsync(ns: string array, table: string, ?where: Expr, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        this.RewriteDataFilesCore(true, defaultArg cancellationToken CancellationToken.None, ns, table, ?where = where, ?cloudOptions = cloudOptions)

    member internal this.RewriteDataFilesCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string, ?where: Expr,
        ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            let predicate = match where with Some w -> w.CloneHandle() | None -> null
            do! handle.RewriteDataFilesAsync(ns, table, predicate, CloudOptions.ToCloudArgs cloudOptions, async = async, cancellationToken = cancellationToken)
        }

    /// <summary>Rewrites the manifests of a table of the catalog, as Iceberg.RewriteManifests does at a path (the commit made through the catalog).</summary>
    member this.RewriteManifests(ns: string array, table: string, ?cloudOptions: CloudOptions) : unit =
        this.RewriteManifestsCore(false, CancellationToken.None, ns, table, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>Rewrites the manifests of a table of the catalog, as Iceberg.RewriteManifests does at a path (the commit made through the catalog).</summary>
    member this.RewriteManifestsAsync(ns: string array, table: string, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        this.RewriteManifestsCore(true, defaultArg cancellationToken CancellationToken.None, ns, table, ?cloudOptions = cloudOptions)

    member internal this.RewriteManifestsCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string,
        ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            do! handle.RewriteManifestsAsync(ns, table, CloudOptions.ToCloudArgs cloudOptions, async = async, cancellationToken = cancellationToken)
        }

    /// <summary>The orphan files of a table of the catalog, as Iceberg.FindOrphanFiles finds them at a path (listed with the credentials the catalog vends).</summary>
    member this.FindOrphanFiles(ns: string array, table: string, ?olderThan: TimeSpan, ?cloudOptions: CloudOptions) : string list =
        this.OrphanFilesCore(false, CancellationToken.None, ns, table, false, ?olderThan = olderThan, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>The orphan files of a table of the catalog, as Iceberg.FindOrphanFiles finds them at a path (listed with the credentials the catalog vends).</summary>
    member this.FindOrphanFilesAsync(ns: string array, table: string, ?olderThan: TimeSpan, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        this.OrphanFilesCore(true, defaultArg cancellationToken CancellationToken.None, ns, table, false, ?olderThan = olderThan, ?cloudOptions = cloudOptions)

    /// <summary>Removes the orphan files of a table of the catalog (those FindOrphanFiles finds), with the credentials the catalog vends.</summary>
    member this.RemoveOrphanFiles(ns: string array, table: string, ?olderThan: TimeSpan, ?cloudOptions: CloudOptions) : unit =
        this.OrphanFilesCore(false, CancellationToken.None, ns, table, true, ?olderThan = olderThan, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()
        |> ignore

    /// <summary>Removes the orphan files of a table of the catalog (those FindOrphanFiles finds), with the credentials the catalog vends.</summary>
    member this.RemoveOrphanFilesAsync(ns: string array, table: string, ?olderThan: TimeSpan, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) : Task =
        this.OrphanFilesCore(true, defaultArg cancellationToken CancellationToken.None, ns, table, true, ?olderThan = olderThan, ?cloudOptions = cloudOptions)

    member internal this.OrphanFilesCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string, remove: bool,
        ?olderThan: TimeSpan, ?cloudOptions: CloudOptions) : Task<string list> =
        task {
            let! files = handle.OrphanFilesAsync(ns, table, Option.toNullable olderThan, remove, CloudOptions.ToCloudArgs cloudOptions, async = async,
                            cancellationToken = cancellationToken)
            return List.ofSeq files
        }

    /// <summary>The snapshots of a table of the catalog, as Iceberg.Snapshots lists them.</summary>
    member this.Snapshots(ns: string array, table: string) : DataFrame =
        this.SnapshotsCore(false, CancellationToken.None, ns, table).GetAwaiter().GetResult()

    /// <summary>The snapshots of a table of the catalog, as Iceberg.Snapshots lists them.</summary>
    member this.SnapshotsAsync(ns: string array, table: string, ?cancellationToken: CancellationToken) =
        this.SnapshotsCore(true, defaultArg cancellationToken CancellationToken.None, ns, table)

    member internal this.SnapshotsCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string) : Task<DataFrame> =
        task {
            let! __r1 = handle.SnapshotsAsync(ns, table, async = async, cancellationToken = cancellationToken)
            return new DataFrame(__r1)
        }

    /// <summary>Updates the rows of a table of the catalog that the predicate matches, as Iceberg.Update updates one at a path.</summary>
    member this.Update(ns: string array, table: string, set: Map<string, Expr>, ?predicate: Expr, ?cloudOptions: CloudOptions) : unit =
        this.UpdateCore(false, CancellationToken.None, ns, table, set, ?predicate = predicate, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>Updates the rows of a table of the catalog that the predicate matches, as Iceberg.Update updates one at a path.</summary>
    member this.UpdateAsync(ns: string array, table: string, set: Map<string, Expr>, ?predicate: Expr, ?cloudOptions: CloudOptions,
        ?cancellationToken: CancellationToken) =
        this.UpdateCore(true, defaultArg cancellationToken CancellationToken.None, ns, table, set, ?predicate = predicate,
            ?cloudOptions = cloudOptions)

    member internal this.UpdateCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string, set: Map<string, Expr>,
        ?predicate: Expr, ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            if Map.isEmpty set then invalidArg (nameof set) "An update sets at least one column."
            let! __r1 = handle.UpdateAsync(
                            ns, table, (match predicate with Some p -> p.CloneHandle() | None -> null), set |> Map.keys |> Seq.toArray,
                            set |> Map.values |> Seq.map (fun v -> v.CloneHandle()) |> Seq.toArray, CloudOptions.ToCloudArgs cloudOptions, async = async, cancellationToken = cancellationToken)
            return __r1
        }

    /// <summary>
    /// Starts a merge of the source's rows into a table of the catalog by the merge keys, as LazyFrame.MergeIceberg merges
    /// into one at a path; Execute runs it.
    /// </summary>
    member this.MergeTable(ns: string array, table: string, source: LazyFrame, mergeKeys: seq<string>,
        ?cloudOptions: CloudOptions) : IcebergMergeBuilder =
        let keys = Seq.toArray mergeKeys
        if keys.Length = 0 then invalidArg (nameof mergeKeys) "A merge needs at least one key."
        IcebergMergeBuilder(source, keys, (fun () -> this.ScanTable(ns, table, ?cloudOptions = cloudOptions)),
            fun rows keys clauses async ct -> handle.MergeAsync(ns, table, rows.CloneHandle(), keys, clauses, CloudOptions.ToCloudArgs cloudOptions,
                async, ct))

    interface IDisposable with
        /// <summary>Closes the catalog: later calls fail; frames made keep their credentials until they expire.</summary>
        member _.Dispose() = handle.Dispose()
