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

    /// The case as text, without its parameter: a union turned into text loses its name under Native AOT.
    member internal this.Name =
        match this with
        | Identity -> "Identity"
        | Bucket _ -> "Bucket"
        | Truncate _ -> "Truncate"
        | Year -> "Year"
        | Month -> "Month"
        | Day -> "Day"
        | Hour -> "Hour"
        | Void -> "Void"
        | Unknown -> "Unknown"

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
        | t -> $"{t.Name.ToLowerInvariant()}({this.Column})"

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

/// <summary>
/// A field of an Iceberg sort order: a source column (dotted for a struct's field), a transform of it (Identity, Bucket, Truncate,
/// Year, Month, Day or Hour), the direction and where nulls go. Made with Asc or Desc; nulls come first in ascending order
/// and last in descending order unless told otherwise (Iceberg's defaults). Rows are sorted by the transform's value, then
/// by the next field.
/// </summary>
type IcebergSortField =
    { /// <summary>The source column, dotted for a nested one.</summary>
      Column: string
      /// <summary>The transform (Bucket: rows sorted by bucket number).</summary>
      Transform: IcebergTransform
      /// <summary>Whether the values sort in descending order.</summary>
      Descending: bool
      /// <summary>Whether nulls come before the values.</summary>
      NullsFirst: bool }

    static member private Make(column: string, transform: IcebergTransform, descending: bool, nullsFirst: bool) =
        if String.IsNullOrWhiteSpace column then invalidArg (nameof column) "The source column is required."
        match transform with
        | IcebergTransform.Truncate w when w <= 0 ->
            raise (ArgumentOutOfRangeException(nameof transform, w, "A truncate transform needs a positive width."))
        | IcebergTransform.Bucket n when n <= 0 ->
            raise (ArgumentOutOfRangeException(nameof transform, n, "A bucket transform needs a positive number of buckets."))
        | IcebergTransform.Void | IcebergTransform.Unknown ->
            invalidArg (nameof transform) $"{transform.Name} is not a sort transform: use Identity, Bucket, Truncate, Year, Month, Day or Hour."
        | _ -> ()
        { Column = column; Transform = transform; Descending = descending; NullsFirst = nullsFirst }

    /// <summary>Sorts by a column (or a transform of it, the value itself when omitted) in ascending order, nulls first unless nullsFirst is false.</summary>
    static member Asc(column: string, ?transform: IcebergTransform, ?nullsFirst: bool) =
        IcebergSortField.Make(column, defaultArg transform IcebergTransform.Identity, false, defaultArg nullsFirst true)

    /// <summary>Sorts by a column (or a transform of it, the value itself when omitted) in descending order, nulls last unless nullsFirst is true.</summary>
    static member Desc(column: string, ?transform: IcebergTransform, ?nullsFirst: bool) =
        IcebergSortField.Make(column, defaultArg transform IcebergTransform.Identity, true, defaultArg nullsFirst false)

    /// <summary>The field as Spark's WRITE ORDERED BY writes it: <c>days(ts) DESC NULLS LAST</c>, <c>truncate(4, name) ASC NULLS FIRST</c>.</summary>
    override this.ToString() =
        let term =
            match this.Transform with
            | IcebergTransform.Identity -> this.Column
            | IcebergTransform.Bucket n -> $"bucket({n}, {this.Column})"
            | IcebergTransform.Truncate w -> $"truncate({w}, {this.Column})"
            | IcebergTransform.Year -> $"years({this.Column})"
            | IcebergTransform.Month -> $"months({this.Column})"
            | IcebergTransform.Day -> $"days({this.Column})"
            | IcebergTransform.Hour -> $"hours({this.Column})"
            | t -> $"{t.Name.ToLowerInvariant()}({this.Column})"
        term + (if this.Descending then " DESC" else " ASC") + (if this.NullsFirst then " NULLS FIRST" else " NULLS LAST")

    member internal this.Kernel =
        let transform =
            match this.Transform with
            | IcebergTransform.Identity -> "identity"
            | IcebergTransform.Bucket n -> $"bucket[{n}]"
            | IcebergTransform.Truncate w -> $"truncate[{w}]"
            | IcebergTransform.Year -> "year"
            | IcebergTransform.Month -> "month"
            | IcebergTransform.Day -> "day"
            | IcebergTransform.Hour -> "hour"
            | t -> invalidArg "sortOrder" $"{t.Name} is not a sort transform: use Identity, Bucket, Truncate, Year, Month, Day or Hour."
        IcebergKernelSortField(this.Column, transform, this.Descending, this.NullsFirst)

    static member internal Kernels(fields: IcebergSortField seq option) =
        fields |> Option.map (Seq.map _.Kernel >> Array.ofSeq) |> Option.defaultValue [||]

    static member internal Of(info: IcebergSortInfo) =
        let partition = IcebergPartitionField.Of(IcebergPartitionInfo(info.Column, info.Transform, info.Parameter, ""))
        { Column = info.Column; Transform = partition.Transform; Descending = info.Descending; NullsFirst = info.NullsFirst }

/// <summary>A column Iceberg.AddColumns adds (see IcebergChange.AddColumn).</summary>
/// <param name="column">Its name; dotted to add it to a struct column (address.zip), through a list's element as element and a
/// map's value as value (items.element.price).</param>
/// <param name="dataType">Its type (nested fields inside it are optional too).</param>
/// <param name="comment">Its comment.</param>
/// <param name="after">The column of the same struct it comes after (its name only); omitted for the end (or first, with first).</param>
/// <param name="first">Whether it comes first in its struct.</param>
/// <param name="defaultValue">Its default value (see IcebergChange.AddColumn).</param>
/// <param name="required">Whether it is required (only with a default).</param>
type IcebergNewColumn(column: string, dataType: DataType, ?comment: string, ?after: string, ?first: bool, ?defaultValue: obj, ?required: bool) =
    /// <summary>The column.</summary>
    member _.Column = column
    /// <summary>Its type.</summary>
    member _.DataType = dataType
    /// <summary>Its comment, or null.</summary>
    member _.Comment = Option.toObj comment
    /// <summary>The column it comes after, or null.</summary>
    member _.After = Option.toObj after
    /// <summary>Whether it comes first.</summary>
    member _.First = defaultArg first false
    /// <summary>Its default value, or null.</summary>
    member _.Default = Option.toObj defaultValue
    /// <summary>Whether it is required.</summary>
    member _.Required = defaultArg required false

/// <summary>
/// A change to an Iceberg table's schema, partitioning, sort order, properties or branches and tags, for Iceberg.AlterTable: made by the
/// static members, each as Spark's ALTER TABLE statement (or snapshot procedure) of its name makes it. A column is named by its dotted path (address.zip; a list's element
/// as element, a map's key and value as key and value), exactly: names compare with regard to case.
/// </summary>
[<Sealed>]
type IcebergChange private (alteration: IcebergAlteration, text: string) =
    member internal _.Alteration = alteration
    /// <summary>What the change does, as Spark's statement would say it.</summary>
    override _.ToString() = text

    static member private Named(field: IcebergPartitionField) =
        let suffix =
            match field.Transform with
            | IcebergTransform.Bucket _ -> "_bucket"
            | IcebergTransform.Truncate _ -> "_trunc"
            | IcebergTransform.Year -> "_year"
            | IcebergTransform.Month -> "_month"
            | IcebergTransform.Day -> "_day"
            | IcebergTransform.Hour -> "_hour"
            | _ -> ""
        IcebergAlter.FieldName(field.Name, field.Column + suffix)

    /// <summary>
    /// Adds a column (ADD COLUMN); rows already written read null for it, or its default. Refused when its struct has a column of the name, or one
    /// differing only by case. A default (format version 3) is both the value the rows already written read (its initial default) and the one
    /// writes of rows without the column write (its write default; SetColumnDefault changes that one), as Iceberg's Java library adds a column
    /// with a default; of a primitive column only, as a value of its type: bool; an integer; float32 or float (finite); decimal (of the column's
    /// scale or fewer digits after the point); string; DateOnly; TimeOnly; DateTime for a timestamp without a time zone, DateTimeOffset for one
    /// with; byte[] for binaries and fixed values; Guid for uuids. A required column (NOT NULL) needs a default.
    /// </summary>
    static member AddColumn(column: string, dataType: DataType, ?comment: string, ?after: string, ?first: bool, ?defaultValue: obj, ?required: bool) =
        use handle = dataType.CreateHandle()
        let required = defaultArg required false
        let shown = match defaultValue with Some v -> $" DEFAULT {v}" | None -> ""
        IcebergChange(IcebergAlter.AddColumn(column, handle, Option.toObj comment, Option.toObj after, defaultArg first false, Option.toObj defaultValue, required),
                      $"""ADD COLUMN {column}{(if required then " NOT NULL" else "")}{shown}""")

    static member internal Of(column: IcebergNewColumn) =
        IcebergChange.AddColumn(column.Column, column.DataType, ?comment = Option.ofObj column.Comment, ?after = Option.ofObj column.After, first = column.First,
                                ?defaultValue = Option.ofObj column.Default, required = column.Required)

    /// <summary>
    /// Sets a column's write default (format version 3; Spark's ALTER COLUMN … SET DEFAULT, which Spark itself does not run on Iceberg tables): the
    /// value writes of rows without the column write (a column of nulls given stays null); null removes it. The rows already written keep reading
    /// what they did (its initial default stays), as Java's updateColumnDefault leaves it. A table of format version 2 takes write defaults too.
    /// </summary>
    static member SetColumnDefault(column: string, value: obj) =
        IcebergChange(IcebergAlter.SetColumnDefault(column, value), (if isNull value then $"ALTER COLUMN {column} DROP DEFAULT" else $"ALTER COLUMN {column} SET DEFAULT {value}"))

    /// <summary>Renames a column (RENAME COLUMN); its data keeps its field id, nothing is rewritten.</summary>
    static member RenameColumn(column: string, newName: string) =
        IcebergChange(IcebergAlter.RenameColumn(column, newName), $"RENAME COLUMN {column} TO {newName}")

    /// <summary>Drops a column (DROP COLUMN); refused for a source of the current partition spec and for identifier fields.</summary>
    static member DropColumn(column: string, ?ifExists: bool) =
        IcebergChange(IcebergAlter.DropColumn(column, defaultArg ifExists false), $"DROP COLUMN {column}")

    /// <summary>Widens a column's type (ALTER COLUMN … TYPE): int to long, float to double, a decimal's precision (its scale kept).</summary>
    static member ChangeColumnType(column: string, dataType: DataType) =
        use handle = dataType.CreateHandle()
        IcebergChange(IcebergAlter.ChangeColumnType(column, handle), $"ALTER COLUMN {column} TYPE")

    /// <summary>Makes a required column optional (ALTER COLUMN … DROP NOT NULL).</summary>
    static member DropColumnNotNull(column: string) =
        IcebergChange(IcebergAlter.DropColumnNotNull column, $"ALTER COLUMN {column} DROP NOT NULL")

    /// <summary>Sets a column's comment (ALTER COLUMN … COMMENT).</summary>
    static member SetColumnComment(column: string, comment: string) =
        IcebergChange(IcebergAlter.SetColumnComment(column, comment), $"ALTER COLUMN {column} COMMENT '{comment}'")

    /// <summary>Moves a column within its struct: after a column of it (its name only), or first when after is omitted.</summary>
    static member MoveColumn(column: string, ?after: string) =
        IcebergChange(IcebergAlter.MoveColumn(column, Option.toObj after), $"ALTER COLUMN {column} " + (match after with Some a -> $"AFTER {a}" | None -> "FIRST"))

    /// <summary>
    /// Partitions the table by a transform of a column too (ADD PARTITION FIELD): a new spec for the data written from then on.
    /// Named as the field is named, or, with the name the field's static members give by default, as Spark names an added
    /// field (id_bucket_16, name_trunc_4, ts_day).
    /// </summary>
    static member AddPartitionField(field: IcebergPartitionField) =
        IcebergChange(IcebergAlter.AddPartitionField(field.Column, field.SpecTransform, IcebergChange.Named field), $"ADD PARTITION FIELD {field}")

    /// <summary>Stops partitioning by a partition field (DROP PARTITION FIELD).</summary>
    static member DropPartitionField(name: string) =
        IcebergChange(IcebergAlter.DropPartitionField name, $"DROP PARTITION FIELD {name}")

    /// <summary>Replaces a partition field by another (REPLACE PARTITION FIELD … WITH), named as AddPartitionField names it.</summary>
    static member ReplacePartitionField(name: string, field: IcebergPartitionField) =
        IcebergChange(IcebergAlter.ReplacePartitionField(name, field.Column, field.SpecTransform, IcebergChange.Named field),
            $"REPLACE PARTITION FIELD {name} WITH {field}")

    /// <summary>
    /// Sorts the table by the fields (WRITE ORDERED BY): every data file written from then on is sorted by them (writes,
    /// row-level changes and Iceberg.RewriteDataFiles, which rewrites the files written in another order). An order the table
    /// had before is made its order again, else a new one is added.
    /// </summary>
    static member SetSortOrder(fields: IcebergSortField seq) =
        let all = Array.ofSeq fields
        if all.Length = 0 then invalidArg (nameof fields) "A sort order needs a field; to leave the table unsorted, use RemoveSortOrder."
        IcebergChange(IcebergAlter.SetSortOrder(all |> Array.map _.Kernel), "WRITE ORDERED BY " + String.Join(", ", all |> Array.map string))

    /// <summary>Leaves the table unsorted (WRITE UNORDERED): data files written from then on keep the rows' order.</summary>
    static member RemoveSortOrder() = IcebergChange(IcebergAlter.SetSortOrder(Array.empty), "WRITE UNORDERED")

    /// <summary>
    /// Upgrades the table's format version (Spark's SET TBLPROPERTIES ('format-version'='3')): no data is rewritten. From
    /// format version 3 on, the table keeps row lineage (each row's _row_id and _last_updated_sequence_number, read with
    /// includeRowLineage; rows of the snapshots before have none) and its merge-on-read deletes are deletion vectors. A
    /// format version is never lowered; the table's own changes nothing.
    /// </summary>
    static member UpgradeFormatVersion(formatVersion: int) =
        IcebergChange(IcebergAlter.UpgradeFormatVersion formatVersion, $"SET TBLPROPERTIES ('format-version'='{formatVersion}')")

    /// <summary>Sets table properties (SET TBLPROPERTIES); format-version (UpgradeFormatVersion) and the properties Iceberg keeps itself are refused.</summary>
    static member SetTableProperties(properties: Map<string, string>) =
        IcebergChange(IcebergAlter.SetProperties(Collections.Generic.Dictionary<string, string>(properties)), "SET TBLPROPERTIES")

    /// <summary>Removes table properties (UNSET TBLPROPERTIES); with ifExists, missing ones are passed over.</summary>
    static member UnsetTableProperties(keys: string seq, ?ifExists: bool) =
        IcebergChange(IcebergAlter.UnsetProperties(keys, defaultArg ifExists false), "UNSET TBLPROPERTIES")

    static member private AsOf(snapshotId: int64 option) =
        match snapshotId with
        | Some id -> $" AS OF VERSION {id}"
        | None -> ""

    /// <summary>Makes a branch (CREATE BRANCH) at a snapshot (the current one when omitted; a table without one gets an empty snapshot for it, as Spark makes it); refused when a branch or tag of the name exists, unless ifNotExists.</summary>
    static member CreateBranch(name: string, ?snapshotId: int64, ?maxRefAge: TimeSpan, ?minSnapshotsToKeep: int, ?maxSnapshotAge: TimeSpan, ?ifNotExists: bool) =
        IcebergChange(IcebergAlter.CreateBranch(name, Option.toNullable snapshotId, Option.toNullable maxRefAge, Option.toNullable minSnapshotsToKeep, Option.toNullable maxSnapshotAge, defaultArg ifNotExists false), $"CREATE BRANCH {name}{IcebergChange.AsOf snapshotId}")

    /// <summary>Makes a tag (CREATE TAG) at a snapshot (the current one when omitted; refused on a table without one), kept for maxRefAge (the table's history.expire.max-ref-age-ms when omitted); refused when a branch or tag of the name exists, unless ifNotExists.</summary>
    static member CreateTag(name: string, ?snapshotId: int64, ?maxRefAge: TimeSpan, ?ifNotExists: bool) =
        IcebergChange(IcebergAlter.CreateTag(name, Option.toNullable snapshotId, Option.toNullable maxRefAge, defaultArg ifNotExists false), $"CREATE TAG {name}{IcebergChange.AsOf snapshotId}")

    /// <summary>Points a branch at another snapshot (REPLACE BRANCH; the current one when omitted), any snapshot (FastForward moves only forward); the retention given replaces the branch's, the rest is kept; main too. Refused for a tag, and for a missing branch unless orCreate.</summary>
    static member ReplaceBranch(name: string, ?snapshotId: int64, ?maxRefAge: TimeSpan, ?minSnapshotsToKeep: int, ?maxSnapshotAge: TimeSpan, ?orCreate: bool) =
        IcebergChange(IcebergAlter.ReplaceBranch(name, Option.toNullable snapshotId, Option.toNullable maxRefAge, Option.toNullable minSnapshotsToKeep, Option.toNullable maxSnapshotAge, defaultArg orCreate false), $"REPLACE BRANCH {name}{IcebergChange.AsOf snapshotId}")

    /// <summary>Points a tag at another snapshot (REPLACE TAG; the current one when omitted). Refused for a branch, and for a missing tag unless orCreate.</summary>
    static member ReplaceTag(name: string, ?snapshotId: int64, ?maxRefAge: TimeSpan, ?orCreate: bool) =
        IcebergChange(IcebergAlter.ReplaceTag(name, Option.toNullable snapshotId, Option.toNullable maxRefAge, defaultArg orCreate false), $"REPLACE TAG {name}{IcebergChange.AsOf snapshotId}")

    /// <summary>Drops a branch (DROP BRANCH); refused for main and for a tag, and for a missing branch unless ifExists.</summary>
    static member DropBranch(name: string, ?ifExists: bool) =
        IcebergChange(IcebergAlter.DropBranch(name, defaultArg ifExists false), $"DROP BRANCH {name}")

    /// <summary>Drops a tag (DROP TAG); refused for a branch, and for a missing tag unless ifExists.</summary>
    static member DropTag(name: string, ?ifExists: bool) =
        IcebergChange(IcebergAlter.DropTag(name, defaultArg ifExists false), $"DROP TAG {name}")

    /// <summary>Renames a branch, its snapshot and retention kept (Iceberg's renameBranch); refused for main, a tag, and a new name the table has a ref of.</summary>
    static member RenameBranch(name: string, newName: string) =
        IcebergChange(IcebergAlter.RenameBranch(name, newName), $"RENAME BRANCH {name} TO {newName}")

    /// <summary>Sets a branch's or tag's retention (a tag's only maxRefAge); what is not given stays as it was; at least one is given.</summary>
    static member SetRetention(name: string, ?maxRefAge: TimeSpan, ?minSnapshotsToKeep: int, ?maxSnapshotAge: TimeSpan) =
        IcebergChange(IcebergAlter.SetRetention(name, Option.toNullable maxRefAge, Option.toNullable minSnapshotsToKeep, Option.toNullable maxSnapshotAge), $"SET RETENTION OF {name}")

    /// <summary>Moves a branch forward to the snapshot of another branch or tag (Spark's fast_forward): its snapshot must be that one or an ancestor of it; a missing branch is made there.</summary>
    static member FastForward(branch: string, ``to``: string) =
        IcebergChange(IcebergAlter.FastForward(branch, ``to``), $"CALL fast_forward('{branch}', '{``to``}')")

    /// <summary>Makes the current snapshot or an ancestor of it the current one (Spark's rollback_to_snapshot); SetCurrentSnapshot takes any.</summary>
    static member RollbackTo(snapshotId: int64) =
        IcebergChange(IcebergAlter.RollbackTo(snapshotId), $"CALL rollback_to_snapshot({snapshotId})")

    /// <summary>Makes the newest of the current snapshot and its ancestors made before asOf the current one (Spark's rollback_to_timestamp).</summary>
    static member RollbackTo(asOf: DateTimeOffset) =
        IcebergChange(IcebergAlter.RollbackTo(asOf), $"CALL rollback_to_timestamp({asOf:O})")

    /// <summary>Makes any snapshot of the table the current one (Spark's set_current_snapshot).</summary>
    static member SetCurrentSnapshot(snapshotId: int64) =
        IcebergChange(IcebergAlter.SetCurrentSnapshot(snapshotId), $"CALL set_current_snapshot({snapshotId})")

    /// <summary>Makes a branch's or tag's snapshot the table's current one (Spark's set_current_snapshot(ref => ...)).</summary>
    static member SetCurrentSnapshot(reference: string) =
        IcebergChange(IcebergAlter.SetCurrentSnapshot(reference), $"CALL set_current_snapshot(ref => '{reference}')")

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
      /// <summary>Its current (default) sort order; empty for an unsorted table.</summary>
      SortOrder: IcebergSortField list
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
          SortOrder = d.SortOrder |> Seq.map IcebergSortField.Of |> List.ofSeq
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
                cancellationToken = cancellationToken).ConfigureAwait(false)
            return IcebergTableDetail.Of(__r1)
        }

    /// <summary>
    /// Creates an empty Apache Iceberg table (format version 2, or 3 with the property format-version 3; without snapshots) at a path, as Iceberg's Hadoop tables
    /// keep one: <c>metadata/v1.metadata.json</c> and <c>metadata/version-hint.text</c>, so that Spark and pyiceberg find
    /// it by its directory. Every column is optional. Types are taken without loss: integers of 8 to 32 bits (and
    /// unsigned ones of 8 and 16) as <c>int</c>, 64-bit and unsigned 32-bit as <c>long</c>, categorical and enum columns
    /// as <c>string</c>, datetimes as <c>timestamp</c> (with a time zone: <c>timestamptz</c>), times as <c>time</c>
    /// (written in microseconds); unsigned 64-bit integers are refused (no type holds them; cast them first). Format
    /// version 3's types (a version 2 table refuses them): nanosecond datetimes as <c>timestamp_ns</c>
    /// (<c>timestamptz_ns</c>), <c>arrow.parquet.variant</c> columns as <c>variant</c>, <c>geoarrow.wkb</c> columns as
    /// <c>geometry</c> (<c>geography</c> when their metadata names edges), the null type as <c>unknown</c>.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="schema">The columns of the table.</param>
    /// <param name="partitionBy">The partition fields, in order (see the static members of IcebergPartitionField); none when omitted.</param>
    /// <param name="sortOrder">The sort order's fields, in order (IcebergSortField.Asc, IcebergSortField.Desc); unsorted when omitted. The rows
    /// written into a sorted table are sorted by it.</param>
    /// <param name="properties">Table properties; <c>write.parquet.compression-codec</c> is <c>zstd</c> unless given, as
    /// Iceberg's Java library sets it.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    static member CreateTable(location: string, schema: PolarsSchema, ?partitionBy: IcebergPartitionField seq, ?sortOrder: IcebergSortField seq,
        ?properties: Map<string, string>, ?cloudOptions: CloudOptions) : unit =
        Iceberg.CreateTableCore(false, CancellationToken.None, location, schema, ?partitionBy = partitionBy, ?sortOrder = sortOrder,
            ?properties = properties, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>
    /// Creates an empty Apache Iceberg table (format version 2, or 3 with the property format-version 3; without snapshots) at a path, as Iceberg's Hadoop tables
    /// keep one: <c>metadata/v1.metadata.json</c> and <c>metadata/version-hint.text</c>, so that Spark and pyiceberg find
    /// it by its directory. Every column is optional. Types are taken without loss: integers of 8 to 32 bits (and
    /// unsigned ones of 8 and 16) as <c>int</c>, 64-bit and unsigned 32-bit as <c>long</c>, categorical and enum columns
    /// as <c>string</c>, datetimes as <c>timestamp</c> (with a time zone: <c>timestamptz</c>), times as <c>time</c>
    /// (written in microseconds); unsigned 64-bit integers are refused (no type holds them; cast them first). Format
    /// version 3's types (a version 2 table refuses them): nanosecond datetimes as <c>timestamp_ns</c>
    /// (<c>timestamptz_ns</c>), <c>arrow.parquet.variant</c> columns as <c>variant</c>, <c>geoarrow.wkb</c> columns as
    /// <c>geometry</c> (<c>geography</c> when their metadata names edges), the null type as <c>unknown</c>.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="schema">The columns of the table.</param>
    /// <param name="partitionBy">The partition fields, in order (see the static members of IcebergPartitionField); none when omitted.</param>
    /// <param name="sortOrder">The sort order's fields, in order (IcebergSortField.Asc, IcebergSortField.Desc); unsorted when omitted. The rows
    /// written into a sorted table are sorted by it.</param>
    /// <param name="properties">Table properties; <c>write.parquet.compression-codec</c> is <c>zstd</c> unless given, as
    /// Iceberg's Java library sets it.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its request (or commit) is sent; a commit sent is not cancelled.</param>
    static member CreateTableAsync(location: string, schema: PolarsSchema, ?partitionBy: IcebergPartitionField seq, ?sortOrder: IcebergSortField seq,
        ?properties: Map<string, string>, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.CreateTableCore(true, defaultArg cancellationToken CancellationToken.None, location, schema, ?partitionBy = partitionBy,
            ?sortOrder = sortOrder, ?properties = properties, ?cloudOptions = cloudOptions)

    static member internal CreateTableCore(async: bool, cancellationToken: CancellationToken, location: string, schema: PolarsSchema,
        ?partitionBy: IcebergPartitionField seq, ?sortOrder: IcebergSortField seq, ?properties: Map<string, string>, ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            if isNull (box schema) then nullArg (nameof schema)
            let columns, transforms, names = IcebergWriteArgs.partitioning partitionBy
            let! __r1 = IcebergKernelWrite.CreateTableAsync(
                            location, schema.Handle, columns, transforms, names, IcebergSortField.Kernels sortOrder, IcebergWriteArgs.dictionary properties,
                            CloudOptions.ToCloudArgs cloudOptions, async = async, cancellationToken = cancellationToken).ConfigureAwait(false)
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
    /// <param name="branch">The branch whose rows are deleted (main when omitted): its snapshot read and the new one committed to it.</param>
    /// <param name="wapId">Stages the snapshot under this write-audit-publish id instead of committing it to the branch (Spark's spark.wap.id):
    /// no branch moves to it until Iceberg.PublishChanges publishes it; an id is used once. Omitted: committed to the branch.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    static member Delete(location: string, predicate: Expr, ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions) : unit =
        Iceberg.DeleteCore(false, CancellationToken.None, location, predicate, ?branch = branch, ?wapId = wapId, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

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
    /// <param name="branch">The branch whose rows are deleted (main when omitted): its snapshot read and the new one committed to it.</param>
    /// <param name="wapId">Stages the snapshot under this write-audit-publish id instead of committing it to the branch (Spark's spark.wap.id):
    /// no branch moves to it until Iceberg.PublishChanges publishes it; an id is used once. Omitted: committed to the branch.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its request (or commit) is sent; a commit sent is not cancelled.</param>
    static member DeleteAsync(location: string, predicate: Expr, ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.DeleteCore(true, defaultArg cancellationToken CancellationToken.None, location, predicate, ?branch = branch, ?wapId = wapId, ?cloudOptions = cloudOptions)

    static member internal DeleteCore(async: bool, cancellationToken: CancellationToken, location: string, predicate: Expr,
        ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            if isNull (box predicate) then nullArg (nameof predicate)
            let! __r1 = IcebergKernelWrite.DeleteAsync(location, predicate.CloneHandle(), CloudOptions.ToCloudArgs cloudOptions, async = async,
                cancellationToken = cancellationToken, branch = Option.toObj branch, wapId = Option.toObj wapId).ConfigureAwait(false)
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
                    async = async, cancellationToken = cancellationToken).ConfigureAwait(false)
        }

    /// <summary>
    /// Changes an Apache Iceberg table's schema, partitioning or properties at a path, as Spark's ALTER TABLE statements do,
    /// all in one commit: the changes apply one after another (each sees what the ones before it made: to swap two column
    /// names, rename one through a third name), and either all take or none does; nothing is committed when they change
    /// nothing. A changed schema or spec gets the next id (field ids are never reused; one equal to an earlier schema or
    /// spec is made current again). Readers find columns by field id, so no data is rewritten. Format version 2 and 3 tables.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="changes">The changes (IcebergChange), in order.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    static member AlterTable(location: string, changes: IcebergChange seq, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterCore(false, CancellationToken.None, location, changes, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>Changes an Apache Iceberg table's schema, partitioning or properties at a path in one commit; see AlterTable.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="changes">The changes (IcebergChange), in order.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    static member AlterTableAsync(location: string, changes: IcebergChange seq, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterCore(true, defaultArg cancellationToken CancellationToken.None, location, changes, ?cloudOptions = cloudOptions)

    static member internal AlterCore(async: bool, cancellationToken: CancellationToken, location: string, changes: IcebergChange seq,
        ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            if isNull (box changes) then nullArg (nameof changes)
            let alterations = changes |> Seq.map (fun c -> if isNull (box c) then invalidArg (nameof changes) "A change is null." else c.Alteration) |> Seq.toArray
            do! IcebergAlter.AlterTableAsync(location, alterations, CloudOptions.ToCloudArgs cloudOptions, async = async, cancellationToken = cancellationToken).ConfigureAwait(false)
        }

    /// <summary>Adds columns (IcebergChange.AddColumn, each) in one commit; see AlterTable.</summary>
    static member AddColumns(location: string, columns: IcebergNewColumn seq, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, columns |> Seq.map IcebergChange.Of, ?cloudOptions = cloudOptions)

    /// <summary>Adds columns (IcebergChange.AddColumn, each) in one commit; see AlterTable.</summary>
    static member AddColumnsAsync(location: string, columns: IcebergNewColumn seq, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, columns |> Seq.map IcebergChange.Of, ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Renames a column (IcebergChange.RenameColumn); see AlterTable.</summary>
    static member RenameColumn(location: string, column: string, newName: string, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.RenameColumn(column, newName) ], ?cloudOptions = cloudOptions)

    /// <summary>Renames a column (IcebergChange.RenameColumn); see AlterTable.</summary>
    static member RenameColumnAsync(location: string, column: string, newName: string, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.RenameColumn(column, newName) ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Drops columns (IcebergChange.DropColumn, each) in one commit; see AlterTable.</summary>
    static member DropColumns(location: string, columns: string seq, ?ifExists: bool, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, columns |> Seq.map (fun c -> IcebergChange.DropColumn(c, ?ifExists = ifExists)), ?cloudOptions = cloudOptions)

    /// <summary>Drops columns (IcebergChange.DropColumn, each) in one commit; see AlterTable.</summary>
    static member DropColumnsAsync(location: string, columns: string seq, ?ifExists: bool, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, columns |> Seq.map (fun c -> IcebergChange.DropColumn(c, ?ifExists = ifExists)), ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Widens a column's type (IcebergChange.ChangeColumnType); see AlterTable.</summary>
    static member ChangeColumnType(location: string, column: string, dataType: DataType, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.ChangeColumnType(column, dataType) ], ?cloudOptions = cloudOptions)

    /// <summary>Widens a column's type (IcebergChange.ChangeColumnType); see AlterTable.</summary>
    static member ChangeColumnTypeAsync(location: string, column: string, dataType: DataType, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.ChangeColumnType(column, dataType) ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Makes a required column optional (IcebergChange.DropColumnNotNull); see AlterTable.</summary>
    static member DropColumnNotNull(location: string, column: string, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.DropColumnNotNull column ], ?cloudOptions = cloudOptions)

    /// <summary>Makes a required column optional (IcebergChange.DropColumnNotNull); see AlterTable.</summary>
    static member DropColumnNotNullAsync(location: string, column: string, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.DropColumnNotNull column ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Sets a column's write default (IcebergChange.SetColumnDefault; null removes it); see AlterTable.</summary>
    static member SetColumnDefault(location: string, column: string, value: obj, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.SetColumnDefault(column, value) ], ?cloudOptions = cloudOptions)

    /// <summary>Sets a column's write default (IcebergChange.SetColumnDefault; null removes it); see AlterTable.</summary>
    static member SetColumnDefaultAsync(location: string, column: string, value: obj, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.SetColumnDefault(column, value) ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Sets a column's comment (IcebergChange.SetColumnComment); see AlterTable.</summary>
    static member SetColumnComment(location: string, column: string, comment: string, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.SetColumnComment(column, comment) ], ?cloudOptions = cloudOptions)

    /// <summary>Sets a column's comment (IcebergChange.SetColumnComment); see AlterTable.</summary>
    static member SetColumnCommentAsync(location: string, column: string, comment: string, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.SetColumnComment(column, comment) ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Moves a column within its struct (IcebergChange.MoveColumn); see AlterTable.</summary>
    static member MoveColumn(location: string, column: string, ?after: string, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.MoveColumn(column, ?after = after) ], ?cloudOptions = cloudOptions)

    /// <summary>Moves a column within its struct (IcebergChange.MoveColumn); see AlterTable.</summary>
    static member MoveColumnAsync(location: string, column: string, ?after: string, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.MoveColumn(column, ?after = after) ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Partitions by a transform of a column too (IcebergChange.AddPartitionField); see AlterTable.</summary>
    static member AddPartitionField(location: string, field: IcebergPartitionField, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.AddPartitionField field ], ?cloudOptions = cloudOptions)

    /// <summary>Partitions by a transform of a column too (IcebergChange.AddPartitionField); see AlterTable.</summary>
    static member AddPartitionFieldAsync(location: string, field: IcebergPartitionField, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.AddPartitionField field ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Stops partitioning by a partition field (IcebergChange.DropPartitionField); see AlterTable.</summary>
    static member DropPartitionField(location: string, name: string, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.DropPartitionField name ], ?cloudOptions = cloudOptions)

    /// <summary>Stops partitioning by a partition field (IcebergChange.DropPartitionField); see AlterTable.</summary>
    static member DropPartitionFieldAsync(location: string, name: string, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.DropPartitionField name ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Replaces a partition field by another (IcebergChange.ReplacePartitionField); see AlterTable.</summary>
    static member ReplacePartitionField(location: string, name: string, field: IcebergPartitionField, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.ReplacePartitionField(name, field) ], ?cloudOptions = cloudOptions)

    /// <summary>Replaces a partition field by another (IcebergChange.ReplacePartitionField); see AlterTable.</summary>
    static member ReplacePartitionFieldAsync(location: string, name: string, field: IcebergPartitionField, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.ReplacePartitionField(name, field) ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Sorts the table by the fields (IcebergChange.SetSortOrder); see AlterTable.</summary>
    static member SetSortOrder(location: string, fields: IcebergSortField seq, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.SetSortOrder fields ], ?cloudOptions = cloudOptions)

    /// <summary>Sorts the table by the fields (IcebergChange.SetSortOrder); see AlterTable.</summary>
    static member SetSortOrderAsync(location: string, fields: IcebergSortField seq, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.SetSortOrder fields ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Leaves the table unsorted (IcebergChange.RemoveSortOrder); see AlterTable.</summary>
    static member RemoveSortOrder(location: string, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.RemoveSortOrder() ], ?cloudOptions = cloudOptions)

    /// <summary>Leaves the table unsorted (IcebergChange.RemoveSortOrder); see AlterTable.</summary>
    static member RemoveSortOrderAsync(location: string, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.RemoveSortOrder() ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Sets table properties (IcebergChange.SetTableProperties); see AlterTable.</summary>
    static member SetTableProperties(location: string, properties: Map<string, string>, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.SetTableProperties properties ], ?cloudOptions = cloudOptions)

    /// <summary>Sets table properties (IcebergChange.SetTableProperties); see AlterTable.</summary>
    static member SetTablePropertiesAsync(location: string, properties: Map<string, string>, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.SetTableProperties properties ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Removes table properties (IcebergChange.UnsetTableProperties); see AlterTable.</summary>
    static member UnsetTableProperties(location: string, keys: string seq, ?ifExists: bool, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.UnsetTableProperties(keys, ?ifExists = ifExists) ], ?cloudOptions = cloudOptions)

    /// <summary>Removes table properties (IcebergChange.UnsetTableProperties); see AlterTable.</summary>
    static member UnsetTablePropertiesAsync(location: string, keys: string seq, ?ifExists: bool, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.UnsetTableProperties(keys, ?ifExists = ifExists) ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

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
            let search =
                if remove then IcebergMaintenance.RemoveOrphanFilesAsync(location, Option.toNullable olderThan, args, async = async, cancellationToken = cancellationToken)
                else IcebergMaintenance.FindOrphanFilesAsync(location, Option.toNullable olderThan, args, async = async, cancellationToken = cancellationToken)
            let! files = search.ConfigureAwait(false)
            return List.ofSeq files
        }

    /// <summary>
    /// Compacts the data files of an Apache Iceberg table at a path, as Spark's <c>rewrite_data_files</c> procedure does
    /// by default (bin-packing): small files (and too large ones, and those deletes removed many rows of) are read with
    /// their deletes applied and written again as files of about the table's target size (<c>write.target-file-size-bytes</c>),
    /// partition by partition, in one commit; the rows do not change. With <c>where</c>, only the files whose partition
    /// values and statistics show they may hold a matching row are looked at. Delete files that apply to no row any more
    /// go in the same commit. When nothing is to be rewritten, nothing is committed. Version 2 and 3 tables.
    /// With <c>zOrderColumns</c>, every data file (those <c>where</c> may match) is rewritten, partition by partition, its
    /// rows sorted along Iceberg's Z-order curve over the columns (as Spark's <c>sort_order => 'zorder(...)'</c> with
    /// <c>rewrite-all</c>): top-level int, long, float, double, boolean, string, binary, fixed, uuid, date, timestamp and
    /// timestamptz columns; identity partition columns are passed over; the files record no sort order.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="where">The rows whose data files may be rewritten, over the table's columns (default: every file).</param>
    /// <param name="zOrderColumns">The columns to Z-order the rows by (default: compact).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    static member RewriteDataFiles(location: string, ?where: Expr, ?zOrderColumns: seq<string>, ?cloudOptions: CloudOptions) : unit =
        Iceberg.RewriteDataFilesCore(false, CancellationToken.None, location, ?where = where, ?zOrderColumns = zOrderColumns, ?cloudOptions = cloudOptions)
            .GetAwaiter().GetResult()

    /// <summary>
    /// Compacts the data files of an Apache Iceberg table at a path, as Spark's <c>rewrite_data_files</c> procedure does
    /// by default (bin-packing); see Iceberg.RewriteDataFiles.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="where">The rows whose data files may be rewritten, over the table's columns (default: every file).</param>
    /// <param name="zOrderColumns">The columns to Z-order the rows by (default: compact).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    static member RewriteDataFilesAsync(location: string, ?where: Expr, ?zOrderColumns: seq<string>, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.RewriteDataFilesCore(true, defaultArg cancellationToken CancellationToken.None, location, ?where = where, ?zOrderColumns = zOrderColumns,
            ?cloudOptions = cloudOptions)

    static member internal RewriteDataFilesCore(async: bool, cancellationToken: CancellationToken, location: string, ?where: Expr,
        ?zOrderColumns: seq<string>, ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            let predicate = match where with Some w -> w.CloneHandle() | None -> null
            let columns = match zOrderColumns with Some c -> Array.ofSeq c :> System.Collections.Generic.IReadOnlyList<string> | None -> null
            do! IcebergMaintenance.RewriteDataFilesAsync(location, predicate, columns, CloudOptions.ToCloudArgs cloudOptions, async = async,
                    cancellationToken = cancellationToken).ConfigureAwait(false)
        }

    /// <summary>
    /// Rewrites the manifests of an Apache Iceberg table at a path, as Spark's <c>rewrite_manifests</c> procedure does: the
    /// current snapshot's manifests of the current partition spec are written again as few manifests of about
    /// <c>commit.manifest.target-size-bytes</c> (8 MiB), a partition's files together, in one commit. Files and rows do
    /// not change. Version 2 and 3 tables.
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
            do! IcebergMaintenance.RewriteManifestsAsync(location, CloudOptions.ToCloudArgs cloudOptions, async = async, cancellationToken = cancellationToken).ConfigureAwait(false)
        }

    /// <summary>
    /// Publishes the snapshot a write staged under the write-audit-publish id (the writes' wapId, Spark's spark.wap.id) onto
    /// the table's main branch, as Spark's <c>publish_changes</c> procedure does: the one snapshot staged under the id is
    /// cherry-picked (Iceberg.CherryPick).
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="wapId">The id the snapshot was staged under.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    static member PublishChanges(location: string, wapId: string, ?cloudOptions: CloudOptions) : unit =
        Iceberg.CherryPickCore(false, CancellationToken.None, location, None, Some wapId, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>Publishes a staged snapshot onto main; see Iceberg.PublishChanges.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="wapId">The id the snapshot was staged under.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the manifests written are then deleted); a commit sent is not cancelled.</param>
    static member PublishChangesAsync(location: string, wapId: string, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.CherryPickCore(true, defaultArg cancellationToken CancellationToken.None, location, None, Some wapId, ?cloudOptions = cloudOptions)

    /// <summary>
    /// Applies a snapshot's changes to the table's main branch, as Spark's <c>cherrypick_snapshot</c> procedure does: a
    /// snapshot whose parent is main's is fast-forwarded (main moves to it); otherwise an append or a dynamic partition
    /// overwrite is applied as a new snapshot (<c>source-snapshot-id</c>, <c>published-wap-id</c> in its summary), and
    /// other operations are refused. Refused too: a snapshot in main's history or picked into it before, a write-audit-publish
    /// id published already, an overwrite of partitions main added files to since the overwrite's parent.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="snapshotId">The snapshot (Iceberg.Snapshots lists them).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    static member CherryPick(location: string, snapshotId: int64, ?cloudOptions: CloudOptions) : unit =
        Iceberg.CherryPickCore(false, CancellationToken.None, location, Some snapshotId, None, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>Applies a snapshot's changes to main; see Iceberg.CherryPick.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="snapshotId">The snapshot (Iceberg.Snapshots lists them).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the manifests written are then deleted); a commit sent is not cancelled.</param>
    static member CherryPickAsync(location: string, snapshotId: int64, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.CherryPickCore(true, defaultArg cancellationToken CancellationToken.None, location, Some snapshotId, None, ?cloudOptions = cloudOptions)

    static member internal CherryPickCore(async: bool, cancellationToken: CancellationToken, location: string, snapshotId: int64 option, wapId: string option,
        ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            do! IcebergMaintenance.CherryPickAsync(location, Option.toNullable snapshotId, Option.toObj wapId, CloudOptions.ToCloudArgs cloudOptions,
                    async = async, cancellationToken = cancellationToken).ConfigureAwait(false)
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
                cancellationToken = cancellationToken).ConfigureAwait(false)
            return new DataFrame(__r1)
        }

    /// <summary>
    /// The branches and tags of an Apache Iceberg table, as Spark's <c>refs</c> metadata table lists them (sorted by name):
    /// <c>name</c>, <c>type</c> (<c>BRANCH</c> or <c>TAG</c>), <c>snapshot_id</c>, <c>max_reference_age_in_ms</c>,
    /// <c>min_snapshots_to_keep</c> and <c>max_snapshot_age_in_ms</c> (null where not set).
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL), or one of its metadata files.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    static member Refs(location: string, ?cloudOptions: CloudOptions) : DataFrame =
        new DataFrame(IcebergKernelDetail.Refs(location, CloudOptions.ToCloudArgs cloudOptions))

    /// <summary>The branches and tags of an Apache Iceberg table (see Refs).</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL), or one of its metadata files.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels reading the metadata.</param>
    static member RefsAsync(location: string, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) : Task<DataFrame> =
        task {
            let! frame = IcebergKernelDetail.RefsAsync(location, CloudOptions.ToCloudArgs cloudOptions, async = true,
                cancellationToken = defaultArg cancellationToken CancellationToken.None).ConfigureAwait(false)
            return new DataFrame(frame)
        }

    /// <summary>
    /// When each snapshot became an Apache Iceberg table's current one, as Spark's <c>history</c> metadata table lists the
    /// snapshot log: <c>made_current_at</c> (UTC), <c>snapshot_id</c>, <c>parent_id</c> and <c>is_current_ancestor</c>
    /// (false for a snapshot a rollback left out of the current history).
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL), or one of its metadata files.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    static member History(location: string, ?cloudOptions: CloudOptions) : DataFrame =
        new DataFrame(IcebergKernelDetail.History(location, CloudOptions.ToCloudArgs cloudOptions))

    /// <summary>The snapshot log of an Apache Iceberg table (see History).</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL), or one of its metadata files.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels reading the metadata.</param>
    static member HistoryAsync(location: string, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) : Task<DataFrame> =
        task {
            let! frame = IcebergKernelDetail.HistoryAsync(location, CloudOptions.ToCloudArgs cloudOptions, async = true,
                cancellationToken = defaultArg cancellationToken CancellationToken.None).ConfigureAwait(false)
            return new DataFrame(frame)
        }

    /// <summary>Makes a branch (CREATE BRANCH) at a snapshot (the current one when omitted; a table without one gets an empty snapshot for it, as Spark makes it); refused when a branch or tag of the name exists, unless ifNotExists. See IcebergChange.CreateBranch and AlterTable.</summary>
    static member CreateBranch(location: string, name: string, ?snapshotId: int64, ?maxRefAge: TimeSpan, ?minSnapshotsToKeep: int, ?maxSnapshotAge: TimeSpan, ?ifNotExists: bool, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.CreateBranch(name, ?snapshotId = snapshotId, ?maxRefAge = maxRefAge, ?minSnapshotsToKeep = minSnapshotsToKeep, ?maxSnapshotAge = maxSnapshotAge, ?ifNotExists = ifNotExists) ], ?cloudOptions = cloudOptions)

    /// <summary>Makes a branch (CREATE BRANCH) at a snapshot (the current one when omitted; a table without one gets an empty snapshot for it, as Spark makes it); refused when a branch or tag of the name exists, unless ifNotExists. See IcebergChange.CreateBranch and AlterTable.</summary>
    static member CreateBranchAsync(location: string, name: string, ?snapshotId: int64, ?maxRefAge: TimeSpan, ?minSnapshotsToKeep: int, ?maxSnapshotAge: TimeSpan, ?ifNotExists: bool, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.CreateBranch(name, ?snapshotId = snapshotId, ?maxRefAge = maxRefAge, ?minSnapshotsToKeep = minSnapshotsToKeep, ?maxSnapshotAge = maxSnapshotAge, ?ifNotExists = ifNotExists) ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Makes a tag (CREATE TAG) at a snapshot (the current one when omitted; refused on a table without one), kept for maxRefAge (the table's history.expire.max-ref-age-ms when omitted); refused when a branch or tag of the name exists, unless ifNotExists. See IcebergChange.CreateTag and AlterTable.</summary>
    static member CreateTag(location: string, name: string, ?snapshotId: int64, ?maxRefAge: TimeSpan, ?ifNotExists: bool, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.CreateTag(name, ?snapshotId = snapshotId, ?maxRefAge = maxRefAge, ?ifNotExists = ifNotExists) ], ?cloudOptions = cloudOptions)

    /// <summary>Makes a tag (CREATE TAG) at a snapshot (the current one when omitted; refused on a table without one), kept for maxRefAge (the table's history.expire.max-ref-age-ms when omitted); refused when a branch or tag of the name exists, unless ifNotExists. See IcebergChange.CreateTag and AlterTable.</summary>
    static member CreateTagAsync(location: string, name: string, ?snapshotId: int64, ?maxRefAge: TimeSpan, ?ifNotExists: bool, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.CreateTag(name, ?snapshotId = snapshotId, ?maxRefAge = maxRefAge, ?ifNotExists = ifNotExists) ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Points a branch at another snapshot (REPLACE BRANCH; the current one when omitted), any snapshot (FastForward moves only forward); the retention given replaces the branch's, the rest is kept; main too. Refused for a tag, and for a missing branch unless orCreate. See IcebergChange.ReplaceBranch and AlterTable.</summary>
    static member ReplaceBranch(location: string, name: string, ?snapshotId: int64, ?maxRefAge: TimeSpan, ?minSnapshotsToKeep: int, ?maxSnapshotAge: TimeSpan, ?orCreate: bool, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.ReplaceBranch(name, ?snapshotId = snapshotId, ?maxRefAge = maxRefAge, ?minSnapshotsToKeep = minSnapshotsToKeep, ?maxSnapshotAge = maxSnapshotAge, ?orCreate = orCreate) ], ?cloudOptions = cloudOptions)

    /// <summary>Points a branch at another snapshot (REPLACE BRANCH; the current one when omitted), any snapshot (FastForward moves only forward); the retention given replaces the branch's, the rest is kept; main too. Refused for a tag, and for a missing branch unless orCreate. See IcebergChange.ReplaceBranch and AlterTable.</summary>
    static member ReplaceBranchAsync(location: string, name: string, ?snapshotId: int64, ?maxRefAge: TimeSpan, ?minSnapshotsToKeep: int, ?maxSnapshotAge: TimeSpan, ?orCreate: bool, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.ReplaceBranch(name, ?snapshotId = snapshotId, ?maxRefAge = maxRefAge, ?minSnapshotsToKeep = minSnapshotsToKeep, ?maxSnapshotAge = maxSnapshotAge, ?orCreate = orCreate) ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Points a tag at another snapshot (REPLACE TAG; the current one when omitted). Refused for a branch, and for a missing tag unless orCreate. See IcebergChange.ReplaceTag and AlterTable.</summary>
    static member ReplaceTag(location: string, name: string, ?snapshotId: int64, ?maxRefAge: TimeSpan, ?orCreate: bool, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.ReplaceTag(name, ?snapshotId = snapshotId, ?maxRefAge = maxRefAge, ?orCreate = orCreate) ], ?cloudOptions = cloudOptions)

    /// <summary>Points a tag at another snapshot (REPLACE TAG; the current one when omitted). Refused for a branch, and for a missing tag unless orCreate. See IcebergChange.ReplaceTag and AlterTable.</summary>
    static member ReplaceTagAsync(location: string, name: string, ?snapshotId: int64, ?maxRefAge: TimeSpan, ?orCreate: bool, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.ReplaceTag(name, ?snapshotId = snapshotId, ?maxRefAge = maxRefAge, ?orCreate = orCreate) ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Drops a branch (DROP BRANCH); refused for main and for a tag, and for a missing branch unless ifExists. See IcebergChange.DropBranch and AlterTable.</summary>
    static member DropBranch(location: string, name: string, ?ifExists: bool, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.DropBranch(name, ?ifExists = ifExists) ], ?cloudOptions = cloudOptions)

    /// <summary>Drops a branch (DROP BRANCH); refused for main and for a tag, and for a missing branch unless ifExists. See IcebergChange.DropBranch and AlterTable.</summary>
    static member DropBranchAsync(location: string, name: string, ?ifExists: bool, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.DropBranch(name, ?ifExists = ifExists) ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Drops a tag (DROP TAG); refused for a branch, and for a missing tag unless ifExists. See IcebergChange.DropTag and AlterTable.</summary>
    static member DropTag(location: string, name: string, ?ifExists: bool, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.DropTag(name, ?ifExists = ifExists) ], ?cloudOptions = cloudOptions)

    /// <summary>Drops a tag (DROP TAG); refused for a branch, and for a missing tag unless ifExists. See IcebergChange.DropTag and AlterTable.</summary>
    static member DropTagAsync(location: string, name: string, ?ifExists: bool, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.DropTag(name, ?ifExists = ifExists) ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Renames a branch, its snapshot and retention kept (Iceberg's renameBranch); refused for main, a tag, and a new name the table has a ref of. See IcebergChange.RenameBranch and AlterTable.</summary>
    static member RenameBranch(location: string, name: string, newName: string, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.RenameBranch(name, newName) ], ?cloudOptions = cloudOptions)

    /// <summary>Renames a branch, its snapshot and retention kept (Iceberg's renameBranch); refused for main, a tag, and a new name the table has a ref of. See IcebergChange.RenameBranch and AlterTable.</summary>
    static member RenameBranchAsync(location: string, name: string, newName: string, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.RenameBranch(name, newName) ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Sets a branch's or tag's retention (a tag's only maxRefAge); what is not given stays as it was; at least one is given. See IcebergChange.SetRetention and AlterTable.</summary>
    static member SetRetention(location: string, name: string, ?maxRefAge: TimeSpan, ?minSnapshotsToKeep: int, ?maxSnapshotAge: TimeSpan, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.SetRetention(name, ?maxRefAge = maxRefAge, ?minSnapshotsToKeep = minSnapshotsToKeep, ?maxSnapshotAge = maxSnapshotAge) ], ?cloudOptions = cloudOptions)

    /// <summary>Sets a branch's or tag's retention (a tag's only maxRefAge); what is not given stays as it was; at least one is given. See IcebergChange.SetRetention and AlterTable.</summary>
    static member SetRetentionAsync(location: string, name: string, ?maxRefAge: TimeSpan, ?minSnapshotsToKeep: int, ?maxSnapshotAge: TimeSpan, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.SetRetention(name, ?maxRefAge = maxRefAge, ?minSnapshotsToKeep = minSnapshotsToKeep, ?maxSnapshotAge = maxSnapshotAge) ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Moves a branch forward to the snapshot of another branch or tag (Spark's fast_forward): its snapshot must be that one or an ancestor of it; a missing branch is made there. See IcebergChange.FastForward and AlterTable.</summary>
    static member FastForward(location: string, branch: string, ``to``: string, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.FastForward(branch, ``to``) ], ?cloudOptions = cloudOptions)

    /// <summary>Moves a branch forward to the snapshot of another branch or tag (Spark's fast_forward): its snapshot must be that one or an ancestor of it; a missing branch is made there. See IcebergChange.FastForward and AlterTable.</summary>
    static member FastForwardAsync(location: string, branch: string, ``to``: string, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.FastForward(branch, ``to``) ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Makes the current snapshot or an ancestor of it the current one (Spark's rollback_to_snapshot); SetCurrentSnapshot takes any. See IcebergChange.RollbackTo and AlterTable.</summary>
    static member RollbackTo(location: string, snapshotId: int64, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.RollbackTo(snapshotId) ], ?cloudOptions = cloudOptions)

    /// <summary>Makes the current snapshot or an ancestor of it the current one (Spark's rollback_to_snapshot); SetCurrentSnapshot takes any. See IcebergChange.RollbackTo and AlterTable.</summary>
    static member RollbackToAsync(location: string, snapshotId: int64, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.RollbackTo(snapshotId) ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Makes the newest of the current snapshot and its ancestors made before asOf the current one (Spark's rollback_to_timestamp). See IcebergChange.RollbackTo and AlterTable.</summary>
    static member RollbackTo(location: string, asOf: DateTimeOffset, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.RollbackTo(asOf) ], ?cloudOptions = cloudOptions)

    /// <summary>Makes the newest of the current snapshot and its ancestors made before asOf the current one (Spark's rollback_to_timestamp). See IcebergChange.RollbackTo and AlterTable.</summary>
    static member RollbackToAsync(location: string, asOf: DateTimeOffset, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.RollbackTo(asOf) ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Makes any snapshot of the table the current one (Spark's set_current_snapshot). See IcebergChange.SetCurrentSnapshot and AlterTable.</summary>
    static member SetCurrentSnapshot(location: string, snapshotId: int64, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.SetCurrentSnapshot(snapshotId) ], ?cloudOptions = cloudOptions)

    /// <summary>Makes any snapshot of the table the current one (Spark's set_current_snapshot). See IcebergChange.SetCurrentSnapshot and AlterTable.</summary>
    static member SetCurrentSnapshotAsync(location: string, snapshotId: int64, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.SetCurrentSnapshot(snapshotId) ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

    /// <summary>Makes a branch's or tag's snapshot the table's current one (Spark's set_current_snapshot(ref => ...)). See IcebergChange.SetCurrentSnapshot and AlterTable.</summary>
    static member SetCurrentSnapshot(location: string, reference: string, ?cloudOptions: CloudOptions) : unit =
        Iceberg.AlterTable(location, [ IcebergChange.SetCurrentSnapshot(reference) ], ?cloudOptions = cloudOptions)

    /// <summary>Makes a branch's or tag's snapshot the table's current one (Spark's set_current_snapshot(ref => ...)). See IcebergChange.SetCurrentSnapshot and AlterTable.</summary>
    static member SetCurrentSnapshotAsync(location: string, reference: string, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        Iceberg.AlterTableAsync(location, [ IcebergChange.SetCurrentSnapshot(reference) ], ?cloudOptions = cloudOptions, ?cancellationToken = cancellationToken)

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
    /// <param name="branch">The branch whose rows are updated (main when omitted): its snapshot read and the new one committed to it.</param>
    /// <param name="wapId">Stages the snapshot under this write-audit-publish id instead of committing it to the branch (Spark's spark.wap.id):
    /// no branch moves to it until Iceberg.PublishChanges publishes it; an id is used once. Omitted: committed to the branch.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    static member Update(location: string, set: Map<string, Expr>, ?predicate: Expr, ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions) : unit =
        Iceberg.UpdateCore(false, CancellationToken.None, location, set, ?predicate = predicate, ?branch = branch, ?wapId = wapId,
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
    /// <param name="branch">The branch whose rows are updated (main when omitted): its snapshot read and the new one committed to it.</param>
    /// <param name="wapId">Stages the snapshot under this write-audit-publish id instead of committing it to the branch (Spark's spark.wap.id):
    /// no branch moves to it until Iceberg.PublishChanges publishes it; an id is used once. Omitted: committed to the branch.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its request (or commit) is sent; a commit sent is not cancelled.</param>
    static member UpdateAsync(location: string, set: Map<string, Expr>, ?predicate: Expr, ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions,
        ?cancellationToken: CancellationToken) =
        Iceberg.UpdateCore(true, defaultArg cancellationToken CancellationToken.None, location, set, ?predicate = predicate, ?branch = branch, ?wapId = wapId,
            ?cloudOptions = cloudOptions)

    static member internal UpdateCore(async: bool, cancellationToken: CancellationToken, location: string, set: Map<string, Expr>, ?predicate: Expr,
        ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            if Map.isEmpty set then invalidArg (nameof set) "An update sets at least one column."
            let! __r1 = IcebergKernelWrite.UpdateAsync(
                            location, (match predicate with Some p -> p.CloneHandle() | None -> null), set |> Map.keys |> Seq.toArray,
                            set |> Map.values |> Seq.map (fun v -> v.CloneHandle()) |> Seq.toArray, CloudOptions.ToCloudArgs cloudOptions, async = async, cancellationToken = cancellationToken,
                            branch = Option.toObj branch, wapId = Option.toObj wapId).ConfigureAwait(false)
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
            let! __r1 = handle.ListNamespacesAsync(Option.toObj parent, async = async, cancellationToken = cancellationToken).ConfigureAwait(false)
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
            let! __r1 = handle.CreateNamespaceAsync(ns, dictionary properties, async = async, cancellationToken = cancellationToken).ConfigureAwait(false)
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
                cancellationToken = cancellationToken).ConfigureAwait(false)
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
            let! __r1 = handle.TableExistsAsync(ns, table, async = async, cancellationToken = cancellationToken).ConfigureAwait(false)
            return __r1
        }

    /// <summary>
    /// Scans a table of the catalog into a LazyFrame, as LazyFrame.ScanIceberg scans a table at a path: the catalog sends
    /// the table's metadata, and its files are read with the storage settings and credentials the catalog vends, laid
    /// over the cloud options (a key the catalog sends replaces the key of exactly the same spelling).
    /// With useCurrentSchema, a snapshot, a tag or a time is read in the table's current schema instead of its snapshot's
    /// (see LazyFrame.ScanIceberg).
    /// </summary>
    member this.ScanTable(ns: string array, table: string, ?snapshotId: int64, ?reference: string, ?asOf: DateTimeOffset, ?includePathColumn: string,
        ?includeRowLineage: bool, ?cloudOptions: CloudOptions, ?useCurrentSchema: bool) : LazyFrame =
        this.ScanTableCore(false, CancellationToken.None, ns, table, ?snapshotId = snapshotId, ?reference = reference, ?asOf = asOf,
            ?includePathColumn = includePathColumn, ?includeRowLineage = includeRowLineage, ?cloudOptions = cloudOptions,
            ?useCurrentSchema = useCurrentSchema).GetAwaiter().GetResult()

    /// <summary>
    /// Scans a table of the catalog into a LazyFrame, as LazyFrame.ScanIceberg scans a table at a path: the catalog sends
    /// the table's metadata, and its files are read with the storage settings and credentials the catalog vends, laid
    /// over the cloud options (a key the catalog sends replaces the key of exactly the same spelling).
    /// With useCurrentSchema, a snapshot, a tag or a time is read in the table's current schema instead of its snapshot's
    /// (see LazyFrame.ScanIceberg).
    /// </summary>
    member this.ScanTableAsync(ns: string array, table: string, ?snapshotId: int64, ?reference: string, ?asOf: DateTimeOffset,
        ?includePathColumn: string, ?includeRowLineage: bool, ?cloudOptions: CloudOptions, ?useCurrentSchema: bool,
        ?cancellationToken: CancellationToken) =
        this.ScanTableCore(true, defaultArg cancellationToken CancellationToken.None, ns, table, ?snapshotId = snapshotId, ?reference = reference,
            ?asOf = asOf, ?includePathColumn = includePathColumn, ?includeRowLineage = includeRowLineage, ?cloudOptions = cloudOptions,
            ?useCurrentSchema = useCurrentSchema)

    member internal this.ScanTableCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string, ?snapshotId: int64,
        ?reference: string, ?asOf: DateTimeOffset, ?includePathColumn: string, ?includeRowLineage: bool, ?cloudOptions: CloudOptions,
        ?useCurrentSchema: bool) : Task<LazyFrame> =
        task {
            let! __r1 = handle.ScanAsync(
                            ns, table, Option.toNullable snapshotId, Option.toObj reference, Option.toNullable asOf, Option.toObj includePathColumn,
                            defaultArg includeRowLineage false, CloudOptions.ToCloudArgs cloudOptions, async = async, cancellationToken = cancellationToken,
                            useCurrentSchema = defaultArg useCurrentSchema false).ConfigureAwait(false)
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
        ?includeRowLineage: bool,
        ?cloudOptions: CloudOptions,
        ?useCurrentSchema: bool
    ) : DataFrame =
        use lf =
            this.ScanTable(
                ns, table, ?snapshotId = snapshotId, ?reference = reference, ?asOf = asOf, ?includePathColumn = includePathColumn,
                ?includeRowLineage = includeRowLineage, ?cloudOptions = cloudOptions, ?useCurrentSchema = useCurrentSchema)
        lf.CollectEagerRead()

    /// <summary>What the table's current metadata tells about it, as the catalog sends it (no data file is read).</summary>
    member this.Detail(ns: string array, table: string) : IcebergTableDetail =
        this.DetailCore(false, CancellationToken.None, ns, table).GetAwaiter().GetResult()

    /// <summary>What the table's current metadata tells about it, as the catalog sends it (no data file is read).</summary>
    member this.DetailAsync(ns: string array, table: string, ?cancellationToken: CancellationToken) =
        this.DetailCore(true, defaultArg cancellationToken CancellationToken.None, ns, table)

    member internal this.DetailCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string) : Task<IcebergTableDetail> =
        task {
            let! __r1 = handle.DetailAsync(ns, table, async = async, cancellationToken = cancellationToken).ConfigureAwait(false)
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
            let! __r1 = handle.DropTableAsync(ns, table, defaultArg purge false, async = async, cancellationToken = cancellationToken).ConfigureAwait(false)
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
            let! __r1 = handle.RenameTableAsync(ns, table, toNamespace, toTable, async = async, cancellationToken = cancellationToken).ConfigureAwait(false)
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
            let! __r1 = handle.RegisterTableAsync(ns, table, metadataLocation, async = async, cancellationToken = cancellationToken).ConfigureAwait(false)
            return __r1
        }

    /// <summary>
    /// Creates an empty table in the catalog (format version 2, or 3 with the property format-version 3), with columns typed as Iceberg.CreateTable types them; the
    /// catalog chooses where it is kept unless location is given.
    /// </summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="schema">The columns of the table.</param>
    /// <param name="partitionBy">The partition fields, in order; none when omitted.</param>
    /// <param name="sortOrder">The sort order's fields, in order; unsorted when omitted.</param>
    /// <param name="properties">Table properties.</param>
    /// <param name="location">Where the table is kept; the catalog's choice when omitted.</param>
    member this.CreateTable(ns: string array, table: string, schema: PolarsSchema, ?partitionBy: IcebergPartitionField seq,
        ?sortOrder: IcebergSortField seq, ?properties: Map<string, string>, ?location: string) : unit =
        this.CreateTableCore(false, CancellationToken.None, ns, table, schema, ?partitionBy = partitionBy, ?sortOrder = sortOrder,
            ?properties = properties, ?location = location).GetAwaiter().GetResult()

    /// <summary>
    /// Creates an empty table in the catalog (format version 2, or 3 with the property format-version 3), with columns typed as Iceberg.CreateTable types them; the
    /// catalog chooses where it is kept unless location is given.
    /// </summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="schema">The columns of the table.</param>
    /// <param name="partitionBy">The partition fields, in order; none when omitted.</param>
    /// <param name="sortOrder">The sort order's fields, in order; unsorted when omitted.</param>
    /// <param name="properties">Table properties.</param>
    /// <param name="location">Where the table is kept; the catalog's choice when omitted.</param>
    /// <param name="cancellationToken">Cancels the operation until its request (or commit) is sent; a commit sent is not cancelled.</param>
    member this.CreateTableAsync(ns: string array, table: string, schema: PolarsSchema, ?partitionBy: IcebergPartitionField seq,
        ?sortOrder: IcebergSortField seq, ?properties: Map<string, string>, ?location: string, ?cancellationToken: CancellationToken) =
        this.CreateTableCore(true, defaultArg cancellationToken CancellationToken.None, ns, table, schema, ?partitionBy = partitionBy,
            ?sortOrder = sortOrder, ?properties = properties, ?location = location)

    member internal this.CreateTableCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string, schema: PolarsSchema,
        ?partitionBy: IcebergPartitionField seq, ?sortOrder: IcebergSortField seq, ?properties: Map<string, string>, ?location: string) : Task<unit> =
        task {
            if isNull (box schema) then nullArg (nameof schema)
            let columns, transforms, names = IcebergWriteArgs.partitioning partitionBy
            let! __r1 = handle.CreateTableAsync(ns, table, schema.Handle, columns, transforms, names, IcebergSortField.Kernels sortOrder,
                dictionary properties, Option.toObj location,
                async = async, cancellationToken = cancellationToken).ConfigureAwait(false)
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
        ?partitionBy: IcebergPartitionField seq, ?properties: Map<string, string>, ?canEvolve: bool, ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions) : unit =
        this.SinkTableCore(false, CancellationToken.None, ns, table, rows, ?mode = mode, ?overwriteWhere = overwriteWhere, ?partitionBy = partitionBy,
            ?properties = properties, ?canEvolve = canEvolve, ?branch = branch, ?wapId = wapId, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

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
        ?partitionBy: IcebergPartitionField seq, ?properties: Map<string, string>, ?canEvolve: bool, ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions,
        ?cancellationToken: CancellationToken) =
        this.SinkTableCore(true, defaultArg cancellationToken CancellationToken.None, ns, table, rows, ?mode = mode, ?overwriteWhere = overwriteWhere,
            ?partitionBy = partitionBy, ?properties = properties, ?canEvolve = canEvolve, ?branch = branch, ?wapId = wapId, ?cloudOptions = cloudOptions)

    member internal this.SinkTableCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string, rows: LazyFrame,
        ?mode: IcebergSaveMode, ?overwriteWhere: Expr, ?partitionBy: IcebergPartitionField seq, ?properties: Map<string, string>, ?canEvolve: bool,
        ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            if isNull (box rows) then nullArg (nameof rows)
            let columns, transforms, names = IcebergWriteArgs.partitioning partitionBy
            let! __r1 = handle.WriteAsync(
                            ns, table, rows.CloneHandle(), IcebergWriteArgs.mode mode, IcebergWriteArgs.expr overwriteWhere, columns, transforms, names,
                            dictionary properties, defaultArg canEvolve false, CloudOptions.ToCloudArgs cloudOptions, async = async, cancellationToken = cancellationToken,
                            branch = Option.toObj branch, wapId = Option.toObj wapId).ConfigureAwait(false)
            return __r1
        }

    /// <summary>Writes the frame's rows to a table of the catalog, as SinkTable writes them.</summary>
    member this.WriteTable(ns: string array, table: string, rows: DataFrame, ?mode: IcebergSaveMode, ?overwriteWhere: Expr,
        ?partitionBy: IcebergPartitionField seq, ?properties: Map<string, string>, ?canEvolve: bool, ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions) : unit =
        this.WriteTableCore(false, CancellationToken.None, ns, table, rows, ?mode = mode, ?overwriteWhere = overwriteWhere,
            ?partitionBy = partitionBy, ?properties = properties, ?canEvolve = canEvolve, ?branch = branch, ?wapId = wapId, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>Writes the frame's rows to a table of the catalog, as SinkTable writes them.</summary>
    member this.WriteTableAsync(ns: string array, table: string, rows: DataFrame, ?mode: IcebergSaveMode, ?overwriteWhere: Expr,
        ?partitionBy: IcebergPartitionField seq, ?properties: Map<string, string>, ?canEvolve: bool, ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions,
        ?cancellationToken: CancellationToken) =
        this.WriteTableCore(true, defaultArg cancellationToken CancellationToken.None, ns, table, rows, ?mode = mode,
            ?overwriteWhere = overwriteWhere, ?partitionBy = partitionBy, ?properties = properties, ?canEvolve = canEvolve, ?branch = branch, ?wapId = wapId, ?cloudOptions = cloudOptions)

    member internal this.WriteTableCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string, rows: DataFrame,
        ?mode: IcebergSaveMode, ?overwriteWhere: Expr, ?partitionBy: IcebergPartitionField seq, ?properties: Map<string, string>, ?canEvolve: bool,
        ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            if isNull (box rows) then nullArg (nameof rows)
            use lf = rows.Lazy()
            let! __r1 = this.SinkTableCore(
                            async, cancellationToken, ns, table, lf, ?mode = mode, ?overwriteWhere = overwriteWhere, ?partitionBy = partitionBy, ?properties = properties, ?canEvolve = canEvolve,
                            ?branch = branch, ?wapId = wapId, ?cloudOptions = cloudOptions).ConfigureAwait(false)
            return __r1
        }

    /// <summary>
    /// Deletes the rows of a table of the catalog that the predicate matches, as Iceberg.Delete deletes them from one at
    /// a path (as the table's write.delete.mode says, one snapshot committed through the catalog; none when no row matches).
    /// </summary>
    member this.Delete(ns: string array, table: string, predicate: Expr, ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions) : unit =
        this.DeleteCore(false, CancellationToken.None, ns, table, predicate, ?branch = branch, ?wapId = wapId, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>
    /// Deletes the rows of a table of the catalog that the predicate matches, as Iceberg.Delete deletes them from one at
    /// a path (as the table's write.delete.mode says, one snapshot committed through the catalog; none when no row matches).
    /// </summary>
    member this.DeleteAsync(ns: string array, table: string, predicate: Expr, ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions,
        ?cancellationToken: CancellationToken) =
        this.DeleteCore(true, defaultArg cancellationToken CancellationToken.None, ns, table, predicate, ?branch = branch, ?wapId = wapId, ?cloudOptions = cloudOptions)

    member internal this.DeleteCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string, predicate: Expr,
        ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            if isNull (box predicate) then nullArg (nameof predicate)
            let! __r1 = handle.DeleteAsync(ns, table, predicate.CloneHandle(), CloudOptions.ToCloudArgs cloudOptions, async = async,
                cancellationToken = cancellationToken, branch = Option.toObj branch, wapId = Option.toObj wapId).ConfigureAwait(false)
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
                    async = async, cancellationToken = cancellationToken).ConfigureAwait(false)
        }

    /// <summary>
    /// Changes a table of the catalog's schema, partitioning or properties in one commit, as Iceberg.AlterTable changes one at a
    /// path (committed through the catalog, requiring the schema and partition spec the changes were made on).
    /// </summary>
    member this.AlterTable(ns: string array, table: string, changes: IcebergChange seq) : unit =
        this.AlterCore(false, CancellationToken.None, ns, table, changes).GetAwaiter().GetResult()

    /// <summary>Changes a table of the catalog's schema, partitioning or properties in one commit; see AlterTable.</summary>
    member this.AlterTableAsync(ns: string array, table: string, changes: IcebergChange seq, ?cancellationToken: CancellationToken) =
        this.AlterCore(true, defaultArg cancellationToken CancellationToken.None, ns, table, changes)

    member internal this.AlterCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string, changes: IcebergChange seq) : Task<unit> =
        task {
            if isNull (box changes) then nullArg (nameof changes)
            let alterations = changes |> Seq.map (fun c -> if isNull (box c) then invalidArg (nameof changes) "A change is null." else c.Alteration) |> Seq.toArray
            do! handle.AlterTableAsync(ns, table, alterations, async = async, cancellationToken = cancellationToken).ConfigureAwait(false)
        }

    /// <summary>Adds columns (IcebergChange.AddColumn, each) in one commit; of a table of the catalog; see AlterTable.</summary>
    member this.AddColumns(ns: string array, table: string, columns: IcebergNewColumn seq) : unit =
        this.AlterTable(ns, table, columns |> Seq.map IcebergChange.Of)

    /// <summary>Adds columns (IcebergChange.AddColumn, each) in one commit; of a table of the catalog; see AlterTable.</summary>
    member this.AddColumnsAsync(ns: string array, table: string, columns: IcebergNewColumn seq, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, columns |> Seq.map IcebergChange.Of, ?cancellationToken = cancellationToken)

    /// <summary>Renames a column (IcebergChange.RenameColumn); of a table of the catalog; see AlterTable.</summary>
    member this.RenameColumn(ns: string array, table: string, column: string, newName: string) : unit =
        this.AlterTable(ns, table, [ IcebergChange.RenameColumn(column, newName) ])

    /// <summary>Renames a column (IcebergChange.RenameColumn); of a table of the catalog; see AlterTable.</summary>
    member this.RenameColumnAsync(ns: string array, table: string, column: string, newName: string, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.RenameColumn(column, newName) ], ?cancellationToken = cancellationToken)

    /// <summary>Drops columns (IcebergChange.DropColumn, each) in one commit; of a table of the catalog; see AlterTable.</summary>
    member this.DropColumns(ns: string array, table: string, columns: string seq, ?ifExists: bool) : unit =
        this.AlterTable(ns, table, columns |> Seq.map (fun c -> IcebergChange.DropColumn(c, ?ifExists = ifExists)))

    /// <summary>Drops columns (IcebergChange.DropColumn, each) in one commit; of a table of the catalog; see AlterTable.</summary>
    member this.DropColumnsAsync(ns: string array, table: string, columns: string seq, ?ifExists: bool, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, columns |> Seq.map (fun c -> IcebergChange.DropColumn(c, ?ifExists = ifExists)), ?cancellationToken = cancellationToken)

    /// <summary>Widens a column's type (IcebergChange.ChangeColumnType); of a table of the catalog; see AlterTable.</summary>
    member this.ChangeColumnType(ns: string array, table: string, column: string, dataType: DataType) : unit =
        this.AlterTable(ns, table, [ IcebergChange.ChangeColumnType(column, dataType) ])

    /// <summary>Widens a column's type (IcebergChange.ChangeColumnType); of a table of the catalog; see AlterTable.</summary>
    member this.ChangeColumnTypeAsync(ns: string array, table: string, column: string, dataType: DataType, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.ChangeColumnType(column, dataType) ], ?cancellationToken = cancellationToken)

    /// <summary>Makes a required column optional (IcebergChange.DropColumnNotNull); of a table of the catalog; see AlterTable.</summary>
    member this.DropColumnNotNull(ns: string array, table: string, column: string) : unit =
        this.AlterTable(ns, table, [ IcebergChange.DropColumnNotNull column ])

    /// <summary>Makes a required column optional (IcebergChange.DropColumnNotNull); of a table of the catalog; see AlterTable.</summary>
    member this.DropColumnNotNullAsync(ns: string array, table: string, column: string, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.DropColumnNotNull column ], ?cancellationToken = cancellationToken)

    /// <summary>Sets a column's write default (IcebergChange.SetColumnDefault; null removes it); of a table of the catalog; see AlterTable.</summary>
    member this.SetColumnDefault(ns: string array, table: string, column: string, value: obj) : unit =
        this.AlterTable(ns, table, [ IcebergChange.SetColumnDefault(column, value) ])

    /// <summary>Sets a column's write default (IcebergChange.SetColumnDefault; null removes it); of a table of the catalog; see AlterTable.</summary>
    member this.SetColumnDefaultAsync(ns: string array, table: string, column: string, value: obj, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.SetColumnDefault(column, value) ], ?cancellationToken = cancellationToken)

    /// <summary>Sets a column's comment (IcebergChange.SetColumnComment); of a table of the catalog; see AlterTable.</summary>
    member this.SetColumnComment(ns: string array, table: string, column: string, comment: string) : unit =
        this.AlterTable(ns, table, [ IcebergChange.SetColumnComment(column, comment) ])

    /// <summary>Sets a column's comment (IcebergChange.SetColumnComment); of a table of the catalog; see AlterTable.</summary>
    member this.SetColumnCommentAsync(ns: string array, table: string, column: string, comment: string, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.SetColumnComment(column, comment) ], ?cancellationToken = cancellationToken)

    /// <summary>Moves a column within its struct (IcebergChange.MoveColumn); of a table of the catalog; see AlterTable.</summary>
    member this.MoveColumn(ns: string array, table: string, column: string, ?after: string) : unit =
        this.AlterTable(ns, table, [ IcebergChange.MoveColumn(column, ?after = after) ])

    /// <summary>Moves a column within its struct (IcebergChange.MoveColumn); of a table of the catalog; see AlterTable.</summary>
    member this.MoveColumnAsync(ns: string array, table: string, column: string, ?after: string, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.MoveColumn(column, ?after = after) ], ?cancellationToken = cancellationToken)

    /// <summary>Partitions by a transform of a column too (IcebergChange.AddPartitionField); of a table of the catalog; see AlterTable.</summary>
    member this.AddPartitionField(ns: string array, table: string, field: IcebergPartitionField) : unit =
        this.AlterTable(ns, table, [ IcebergChange.AddPartitionField field ])

    /// <summary>Partitions by a transform of a column too (IcebergChange.AddPartitionField); of a table of the catalog; see AlterTable.</summary>
    member this.AddPartitionFieldAsync(ns: string array, table: string, field: IcebergPartitionField, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.AddPartitionField field ], ?cancellationToken = cancellationToken)

    /// <summary>Stops partitioning by a partition field (IcebergChange.DropPartitionField); of a table of the catalog; see AlterTable.</summary>
    member this.DropPartitionField(ns: string array, table: string, name: string) : unit =
        this.AlterTable(ns, table, [ IcebergChange.DropPartitionField name ])

    /// <summary>Stops partitioning by a partition field (IcebergChange.DropPartitionField); of a table of the catalog; see AlterTable.</summary>
    member this.DropPartitionFieldAsync(ns: string array, table: string, name: string, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.DropPartitionField name ], ?cancellationToken = cancellationToken)

    /// <summary>Replaces a partition field by another (IcebergChange.ReplacePartitionField); of a table of the catalog; see AlterTable.</summary>
    member this.ReplacePartitionField(ns: string array, table: string, name: string, field: IcebergPartitionField) : unit =
        this.AlterTable(ns, table, [ IcebergChange.ReplacePartitionField(name, field) ])

    /// <summary>Replaces a partition field by another (IcebergChange.ReplacePartitionField); of a table of the catalog; see AlterTable.</summary>
    member this.ReplacePartitionFieldAsync(ns: string array, table: string, name: string, field: IcebergPartitionField, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.ReplacePartitionField(name, field) ], ?cancellationToken = cancellationToken)

    /// <summary>Sorts a table of the catalog by the fields (IcebergChange.SetSortOrder); see AlterTable.</summary>
    member this.SetSortOrder(ns: string array, table: string, fields: IcebergSortField seq) : unit =
        this.AlterTable(ns, table, [ IcebergChange.SetSortOrder fields ])

    /// <summary>Sorts a table of the catalog by the fields (IcebergChange.SetSortOrder); see AlterTable.</summary>
    member this.SetSortOrderAsync(ns: string array, table: string, fields: IcebergSortField seq, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.SetSortOrder fields ], ?cancellationToken = cancellationToken)

    /// <summary>Leaves a table of the catalog unsorted (IcebergChange.RemoveSortOrder); see AlterTable.</summary>
    member this.RemoveSortOrder(ns: string array, table: string) : unit =
        this.AlterTable(ns, table, [ IcebergChange.RemoveSortOrder() ])

    /// <summary>Leaves a table of the catalog unsorted (IcebergChange.RemoveSortOrder); see AlterTable.</summary>
    member this.RemoveSortOrderAsync(ns: string array, table: string, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.RemoveSortOrder() ], ?cancellationToken = cancellationToken)

    /// <summary>Sets table properties (IcebergChange.SetTableProperties); of a table of the catalog; see AlterTable.</summary>
    member this.SetTableProperties(ns: string array, table: string, properties: Map<string, string>) : unit =
        this.AlterTable(ns, table, [ IcebergChange.SetTableProperties properties ])

    /// <summary>Sets table properties (IcebergChange.SetTableProperties); of a table of the catalog; see AlterTable.</summary>
    member this.SetTablePropertiesAsync(ns: string array, table: string, properties: Map<string, string>, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.SetTableProperties properties ], ?cancellationToken = cancellationToken)

    /// <summary>Removes table properties (IcebergChange.UnsetTableProperties); of a table of the catalog; see AlterTable.</summary>
    member this.UnsetTableProperties(ns: string array, table: string, keys: string seq, ?ifExists: bool) : unit =
        this.AlterTable(ns, table, [ IcebergChange.UnsetTableProperties(keys, ?ifExists = ifExists) ])

    /// <summary>Removes table properties (IcebergChange.UnsetTableProperties); of a table of the catalog; see AlterTable.</summary>
    member this.UnsetTablePropertiesAsync(ns: string array, table: string, keys: string seq, ?ifExists: bool, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.UnsetTableProperties(keys, ?ifExists = ifExists) ], ?cancellationToken = cancellationToken)

    /// <summary>
    /// Compacts the data files of a table of the catalog, as Iceberg.RewriteDataFiles does at a path (the files written
    /// with the credentials the catalog vends, the commit made through the catalog).
    /// </summary>
    member this.RewriteDataFiles(ns: string array, table: string, ?where: Expr, ?zOrderColumns: seq<string>, ?cloudOptions: CloudOptions) : unit =
        this.RewriteDataFilesCore(false, CancellationToken.None, ns, table, ?where = where, ?zOrderColumns = zOrderColumns, ?cloudOptions = cloudOptions)
            .GetAwaiter().GetResult()

    /// <summary>
    /// Compacts the data files of a table of the catalog, as Iceberg.RewriteDataFiles does at a path (the files written
    /// with the credentials the catalog vends, the commit made through the catalog).
    /// </summary>
    member this.RewriteDataFilesAsync(ns: string array, table: string, ?where: Expr, ?zOrderColumns: seq<string>, ?cloudOptions: CloudOptions,
        ?cancellationToken: CancellationToken) =
        this.RewriteDataFilesCore(true, defaultArg cancellationToken CancellationToken.None, ns, table, ?where = where, ?zOrderColumns = zOrderColumns,
            ?cloudOptions = cloudOptions)

    member internal this.RewriteDataFilesCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string, ?where: Expr,
        ?zOrderColumns: seq<string>, ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            let predicate = match where with Some w -> w.CloneHandle() | None -> null
            let columns = match zOrderColumns with Some c -> Array.ofSeq c :> System.Collections.Generic.IReadOnlyList<string> | None -> null
            do! handle.RewriteDataFilesAsync(ns, table, predicate, columns, CloudOptions.ToCloudArgs cloudOptions, async = async, cancellationToken = cancellationToken).ConfigureAwait(false)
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
            do! handle.RewriteManifestsAsync(ns, table, CloudOptions.ToCloudArgs cloudOptions, async = async, cancellationToken = cancellationToken).ConfigureAwait(false)
        }

    /// <summary>Publishes the snapshot staged under a write-audit-publish id onto main of a table of the catalog, as Iceberg.PublishChanges does at a path.</summary>
    member this.PublishChanges(ns: string array, table: string, wapId: string, ?cloudOptions: CloudOptions) : unit =
        this.CherryPickCore(false, CancellationToken.None, ns, table, None, Some wapId, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>Publishes the snapshot staged under a write-audit-publish id onto main of a table of the catalog, as Iceberg.PublishChanges does at a path.</summary>
    member this.PublishChangesAsync(ns: string array, table: string, wapId: string, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        this.CherryPickCore(true, defaultArg cancellationToken CancellationToken.None, ns, table, None, Some wapId, ?cloudOptions = cloudOptions)

    /// <summary>Applies a snapshot's changes to main of a table of the catalog, as Iceberg.CherryPick does at a path (the commit through the catalog).</summary>
    member this.CherryPick(ns: string array, table: string, snapshotId: int64, ?cloudOptions: CloudOptions) : unit =
        this.CherryPickCore(false, CancellationToken.None, ns, table, Some snapshotId, None, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>Applies a snapshot's changes to main of a table of the catalog, as Iceberg.CherryPick does at a path (the commit through the catalog).</summary>
    member this.CherryPickAsync(ns: string array, table: string, snapshotId: int64, ?cloudOptions: CloudOptions, ?cancellationToken: CancellationToken) =
        this.CherryPickCore(true, defaultArg cancellationToken CancellationToken.None, ns, table, Some snapshotId, None, ?cloudOptions = cloudOptions)

    member internal this.CherryPickCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string, snapshotId: int64 option,
        wapId: string option, ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            do! handle.CherryPickAsync(ns, table, Option.toNullable snapshotId, Option.toObj wapId, CloudOptions.ToCloudArgs cloudOptions,
                    async = async, cancellationToken = cancellationToken).ConfigureAwait(false)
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
                            cancellationToken = cancellationToken).ConfigureAwait(false)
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
            let! __r1 = handle.SnapshotsAsync(ns, table, async = async, cancellationToken = cancellationToken).ConfigureAwait(false)
            return new DataFrame(__r1)
        }

    /// <summary>The branches and tags of a table of the catalog, as Iceberg.Refs lists them.</summary>
    member this.Refs(ns: string array, table: string) : DataFrame =
        new DataFrame(handle.RefsAsync(ns, table, false, CancellationToken.None).AsTask().GetAwaiter().GetResult())

    /// <summary>The branches and tags of a table of the catalog, as Iceberg.Refs lists them.</summary>
    member this.RefsAsync(ns: string array, table: string, ?cancellationToken: CancellationToken) : Task<DataFrame> =
        task {
            let! frame = handle.RefsAsync(ns, table, true, defaultArg cancellationToken CancellationToken.None).ConfigureAwait(false)
            return new DataFrame(frame)
        }

    /// <summary>The snapshot log of a table of the catalog, as Iceberg.History lists it.</summary>
    member this.History(ns: string array, table: string) : DataFrame =
        new DataFrame(handle.HistoryAsync(ns, table, false, CancellationToken.None).AsTask().GetAwaiter().GetResult())

    /// <summary>The snapshot log of a table of the catalog, as Iceberg.History lists it.</summary>
    member this.HistoryAsync(ns: string array, table: string, ?cancellationToken: CancellationToken) : Task<DataFrame> =
        task {
            let! frame = handle.HistoryAsync(ns, table, true, defaultArg cancellationToken CancellationToken.None).ConfigureAwait(false)
            return new DataFrame(frame)
        }

    /// <summary>Makes a branch (CREATE BRANCH) at a snapshot (the current one when omitted; a table without one gets an empty snapshot for it, as Spark makes it); refused when a branch or tag of the name exists, unless ifNotExists. Of a table of the catalog; see IcebergChange.CreateBranch and AlterTable.</summary>
    member this.CreateBranch(ns: string array, table: string, name: string, ?snapshotId: int64, ?maxRefAge: TimeSpan, ?minSnapshotsToKeep: int, ?maxSnapshotAge: TimeSpan, ?ifNotExists: bool) : unit =
        this.AlterTable(ns, table, [ IcebergChange.CreateBranch(name, ?snapshotId = snapshotId, ?maxRefAge = maxRefAge, ?minSnapshotsToKeep = minSnapshotsToKeep, ?maxSnapshotAge = maxSnapshotAge, ?ifNotExists = ifNotExists) ])

    /// <summary>Makes a branch (CREATE BRANCH) at a snapshot (the current one when omitted; a table without one gets an empty snapshot for it, as Spark makes it); refused when a branch or tag of the name exists, unless ifNotExists. Of a table of the catalog; see IcebergChange.CreateBranch and AlterTable.</summary>
    member this.CreateBranchAsync(ns: string array, table: string, name: string, ?snapshotId: int64, ?maxRefAge: TimeSpan, ?minSnapshotsToKeep: int, ?maxSnapshotAge: TimeSpan, ?ifNotExists: bool, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.CreateBranch(name, ?snapshotId = snapshotId, ?maxRefAge = maxRefAge, ?minSnapshotsToKeep = minSnapshotsToKeep, ?maxSnapshotAge = maxSnapshotAge, ?ifNotExists = ifNotExists) ], ?cancellationToken = cancellationToken)

    /// <summary>Makes a tag (CREATE TAG) at a snapshot (the current one when omitted; refused on a table without one), kept for maxRefAge (the table's history.expire.max-ref-age-ms when omitted); refused when a branch or tag of the name exists, unless ifNotExists. Of a table of the catalog; see IcebergChange.CreateTag and AlterTable.</summary>
    member this.CreateTag(ns: string array, table: string, name: string, ?snapshotId: int64, ?maxRefAge: TimeSpan, ?ifNotExists: bool) : unit =
        this.AlterTable(ns, table, [ IcebergChange.CreateTag(name, ?snapshotId = snapshotId, ?maxRefAge = maxRefAge, ?ifNotExists = ifNotExists) ])

    /// <summary>Makes a tag (CREATE TAG) at a snapshot (the current one when omitted; refused on a table without one), kept for maxRefAge (the table's history.expire.max-ref-age-ms when omitted); refused when a branch or tag of the name exists, unless ifNotExists. Of a table of the catalog; see IcebergChange.CreateTag and AlterTable.</summary>
    member this.CreateTagAsync(ns: string array, table: string, name: string, ?snapshotId: int64, ?maxRefAge: TimeSpan, ?ifNotExists: bool, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.CreateTag(name, ?snapshotId = snapshotId, ?maxRefAge = maxRefAge, ?ifNotExists = ifNotExists) ], ?cancellationToken = cancellationToken)

    /// <summary>Points a branch at another snapshot (REPLACE BRANCH; the current one when omitted), any snapshot (FastForward moves only forward); the retention given replaces the branch's, the rest is kept; main too. Refused for a tag, and for a missing branch unless orCreate. Of a table of the catalog; see IcebergChange.ReplaceBranch and AlterTable.</summary>
    member this.ReplaceBranch(ns: string array, table: string, name: string, ?snapshotId: int64, ?maxRefAge: TimeSpan, ?minSnapshotsToKeep: int, ?maxSnapshotAge: TimeSpan, ?orCreate: bool) : unit =
        this.AlterTable(ns, table, [ IcebergChange.ReplaceBranch(name, ?snapshotId = snapshotId, ?maxRefAge = maxRefAge, ?minSnapshotsToKeep = minSnapshotsToKeep, ?maxSnapshotAge = maxSnapshotAge, ?orCreate = orCreate) ])

    /// <summary>Points a branch at another snapshot (REPLACE BRANCH; the current one when omitted), any snapshot (FastForward moves only forward); the retention given replaces the branch's, the rest is kept; main too. Refused for a tag, and for a missing branch unless orCreate. Of a table of the catalog; see IcebergChange.ReplaceBranch and AlterTable.</summary>
    member this.ReplaceBranchAsync(ns: string array, table: string, name: string, ?snapshotId: int64, ?maxRefAge: TimeSpan, ?minSnapshotsToKeep: int, ?maxSnapshotAge: TimeSpan, ?orCreate: bool, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.ReplaceBranch(name, ?snapshotId = snapshotId, ?maxRefAge = maxRefAge, ?minSnapshotsToKeep = minSnapshotsToKeep, ?maxSnapshotAge = maxSnapshotAge, ?orCreate = orCreate) ], ?cancellationToken = cancellationToken)

    /// <summary>Points a tag at another snapshot (REPLACE TAG; the current one when omitted). Refused for a branch, and for a missing tag unless orCreate. Of a table of the catalog; see IcebergChange.ReplaceTag and AlterTable.</summary>
    member this.ReplaceTag(ns: string array, table: string, name: string, ?snapshotId: int64, ?maxRefAge: TimeSpan, ?orCreate: bool) : unit =
        this.AlterTable(ns, table, [ IcebergChange.ReplaceTag(name, ?snapshotId = snapshotId, ?maxRefAge = maxRefAge, ?orCreate = orCreate) ])

    /// <summary>Points a tag at another snapshot (REPLACE TAG; the current one when omitted). Refused for a branch, and for a missing tag unless orCreate. Of a table of the catalog; see IcebergChange.ReplaceTag and AlterTable.</summary>
    member this.ReplaceTagAsync(ns: string array, table: string, name: string, ?snapshotId: int64, ?maxRefAge: TimeSpan, ?orCreate: bool, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.ReplaceTag(name, ?snapshotId = snapshotId, ?maxRefAge = maxRefAge, ?orCreate = orCreate) ], ?cancellationToken = cancellationToken)

    /// <summary>Drops a branch (DROP BRANCH); refused for main and for a tag, and for a missing branch unless ifExists. Of a table of the catalog; see IcebergChange.DropBranch and AlterTable.</summary>
    member this.DropBranch(ns: string array, table: string, name: string, ?ifExists: bool) : unit =
        this.AlterTable(ns, table, [ IcebergChange.DropBranch(name, ?ifExists = ifExists) ])

    /// <summary>Drops a branch (DROP BRANCH); refused for main and for a tag, and for a missing branch unless ifExists. Of a table of the catalog; see IcebergChange.DropBranch and AlterTable.</summary>
    member this.DropBranchAsync(ns: string array, table: string, name: string, ?ifExists: bool, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.DropBranch(name, ?ifExists = ifExists) ], ?cancellationToken = cancellationToken)

    /// <summary>Drops a tag (DROP TAG); refused for a branch, and for a missing tag unless ifExists. Of a table of the catalog; see IcebergChange.DropTag and AlterTable.</summary>
    member this.DropTag(ns: string array, table: string, name: string, ?ifExists: bool) : unit =
        this.AlterTable(ns, table, [ IcebergChange.DropTag(name, ?ifExists = ifExists) ])

    /// <summary>Drops a tag (DROP TAG); refused for a branch, and for a missing tag unless ifExists. Of a table of the catalog; see IcebergChange.DropTag and AlterTable.</summary>
    member this.DropTagAsync(ns: string array, table: string, name: string, ?ifExists: bool, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.DropTag(name, ?ifExists = ifExists) ], ?cancellationToken = cancellationToken)

    /// <summary>Renames a branch, its snapshot and retention kept (Iceberg's renameBranch); refused for main, a tag, and a new name the table has a ref of. Of a table of the catalog; see IcebergChange.RenameBranch and AlterTable.</summary>
    member this.RenameBranch(ns: string array, table: string, name: string, newName: string) : unit =
        this.AlterTable(ns, table, [ IcebergChange.RenameBranch(name, newName) ])

    /// <summary>Renames a branch, its snapshot and retention kept (Iceberg's renameBranch); refused for main, a tag, and a new name the table has a ref of. Of a table of the catalog; see IcebergChange.RenameBranch and AlterTable.</summary>
    member this.RenameBranchAsync(ns: string array, table: string, name: string, newName: string, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.RenameBranch(name, newName) ], ?cancellationToken = cancellationToken)

    /// <summary>Sets a branch's or tag's retention (a tag's only maxRefAge); what is not given stays as it was; at least one is given. Of a table of the catalog; see IcebergChange.SetRetention and AlterTable.</summary>
    member this.SetRetention(ns: string array, table: string, name: string, ?maxRefAge: TimeSpan, ?minSnapshotsToKeep: int, ?maxSnapshotAge: TimeSpan) : unit =
        this.AlterTable(ns, table, [ IcebergChange.SetRetention(name, ?maxRefAge = maxRefAge, ?minSnapshotsToKeep = minSnapshotsToKeep, ?maxSnapshotAge = maxSnapshotAge) ])

    /// <summary>Sets a branch's or tag's retention (a tag's only maxRefAge); what is not given stays as it was; at least one is given. Of a table of the catalog; see IcebergChange.SetRetention and AlterTable.</summary>
    member this.SetRetentionAsync(ns: string array, table: string, name: string, ?maxRefAge: TimeSpan, ?minSnapshotsToKeep: int, ?maxSnapshotAge: TimeSpan, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.SetRetention(name, ?maxRefAge = maxRefAge, ?minSnapshotsToKeep = minSnapshotsToKeep, ?maxSnapshotAge = maxSnapshotAge) ], ?cancellationToken = cancellationToken)

    /// <summary>Moves a branch forward to the snapshot of another branch or tag (Spark's fast_forward): its snapshot must be that one or an ancestor of it; a missing branch is made there. Of a table of the catalog; see IcebergChange.FastForward and AlterTable.</summary>
    member this.FastForward(ns: string array, table: string, branch: string, ``to``: string) : unit =
        this.AlterTable(ns, table, [ IcebergChange.FastForward(branch, ``to``) ])

    /// <summary>Moves a branch forward to the snapshot of another branch or tag (Spark's fast_forward): its snapshot must be that one or an ancestor of it; a missing branch is made there. Of a table of the catalog; see IcebergChange.FastForward and AlterTable.</summary>
    member this.FastForwardAsync(ns: string array, table: string, branch: string, ``to``: string, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.FastForward(branch, ``to``) ], ?cancellationToken = cancellationToken)

    /// <summary>Makes the current snapshot or an ancestor of it the current one (Spark's rollback_to_snapshot); SetCurrentSnapshot takes any. Of a table of the catalog; see IcebergChange.RollbackTo and AlterTable.</summary>
    member this.RollbackTo(ns: string array, table: string, snapshotId: int64) : unit =
        this.AlterTable(ns, table, [ IcebergChange.RollbackTo(snapshotId) ])

    /// <summary>Makes the current snapshot or an ancestor of it the current one (Spark's rollback_to_snapshot); SetCurrentSnapshot takes any. Of a table of the catalog; see IcebergChange.RollbackTo and AlterTable.</summary>
    member this.RollbackToAsync(ns: string array, table: string, snapshotId: int64, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.RollbackTo(snapshotId) ], ?cancellationToken = cancellationToken)

    /// <summary>Makes the newest of the current snapshot and its ancestors made before asOf the current one (Spark's rollback_to_timestamp). Of a table of the catalog; see IcebergChange.RollbackTo and AlterTable.</summary>
    member this.RollbackTo(ns: string array, table: string, asOf: DateTimeOffset) : unit =
        this.AlterTable(ns, table, [ IcebergChange.RollbackTo(asOf) ])

    /// <summary>Makes the newest of the current snapshot and its ancestors made before asOf the current one (Spark's rollback_to_timestamp). Of a table of the catalog; see IcebergChange.RollbackTo and AlterTable.</summary>
    member this.RollbackToAsync(ns: string array, table: string, asOf: DateTimeOffset, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.RollbackTo(asOf) ], ?cancellationToken = cancellationToken)

    /// <summary>Makes any snapshot of the table the current one (Spark's set_current_snapshot). Of a table of the catalog; see IcebergChange.SetCurrentSnapshot and AlterTable.</summary>
    member this.SetCurrentSnapshot(ns: string array, table: string, snapshotId: int64) : unit =
        this.AlterTable(ns, table, [ IcebergChange.SetCurrentSnapshot(snapshotId) ])

    /// <summary>Makes any snapshot of the table the current one (Spark's set_current_snapshot). Of a table of the catalog; see IcebergChange.SetCurrentSnapshot and AlterTable.</summary>
    member this.SetCurrentSnapshotAsync(ns: string array, table: string, snapshotId: int64, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.SetCurrentSnapshot(snapshotId) ], ?cancellationToken = cancellationToken)

    /// <summary>Makes a branch's or tag's snapshot the table's current one (Spark's set_current_snapshot(ref => ...)). Of a table of the catalog; see IcebergChange.SetCurrentSnapshot and AlterTable.</summary>
    member this.SetCurrentSnapshot(ns: string array, table: string, reference: string) : unit =
        this.AlterTable(ns, table, [ IcebergChange.SetCurrentSnapshot(reference) ])

    /// <summary>Makes a branch's or tag's snapshot the table's current one (Spark's set_current_snapshot(ref => ...)). Of a table of the catalog; see IcebergChange.SetCurrentSnapshot and AlterTable.</summary>
    member this.SetCurrentSnapshotAsync(ns: string array, table: string, reference: string, ?cancellationToken: CancellationToken) =
        this.AlterTableAsync(ns, table, [ IcebergChange.SetCurrentSnapshot(reference) ], ?cancellationToken = cancellationToken)

    /// <summary>Updates the rows of a table of the catalog that the predicate matches, as Iceberg.Update updates one at a path.</summary>
    member this.Update(ns: string array, table: string, set: Map<string, Expr>, ?predicate: Expr, ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions) : unit =
        this.UpdateCore(false, CancellationToken.None, ns, table, set, ?predicate = predicate, ?branch = branch, ?wapId = wapId, ?cloudOptions = cloudOptions).GetAwaiter().GetResult()

    /// <summary>Updates the rows of a table of the catalog that the predicate matches, as Iceberg.Update updates one at a path.</summary>
    member this.UpdateAsync(ns: string array, table: string, set: Map<string, Expr>, ?predicate: Expr, ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions,
        ?cancellationToken: CancellationToken) =
        this.UpdateCore(true, defaultArg cancellationToken CancellationToken.None, ns, table, set, ?predicate = predicate, ?branch = branch, ?wapId = wapId,
            ?cloudOptions = cloudOptions)

    member internal this.UpdateCore(async: bool, cancellationToken: CancellationToken, ns: string array, table: string, set: Map<string, Expr>,
        ?predicate: Expr, ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions) : Task<unit> =
        task {
            if Map.isEmpty set then invalidArg (nameof set) "An update sets at least one column."
            let! __r1 = handle.UpdateAsync(
                            ns, table, (match predicate with Some p -> p.CloneHandle() | None -> null), set |> Map.keys |> Seq.toArray,
                            set |> Map.values |> Seq.map (fun v -> v.CloneHandle()) |> Seq.toArray, CloudOptions.ToCloudArgs cloudOptions, async = async, cancellationToken = cancellationToken,
                            branch = Option.toObj branch, wapId = Option.toObj wapId).ConfigureAwait(false)
            return __r1
        }

    /// <summary>
    /// Starts a merge of the source's rows into a table of the catalog by the merge keys, as LazyFrame.MergeIceberg merges
    /// into one at a path; Execute runs it.
    /// </summary>
    member this.MergeTable(ns: string array, table: string, source: LazyFrame, mergeKeys: seq<string>,
        ?canEvolve: bool, ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions) : IcebergMergeBuilder =
        let keys = Seq.toArray mergeKeys
        if keys.Length = 0 then invalidArg (nameof mergeKeys) "A merge needs at least one key."
        IcebergMergeBuilder(source, keys, (fun () -> this.ScanTable(ns, table, ?reference = branch, ?cloudOptions = cloudOptions)),
            fun rows keys clauses async ct -> handle.MergeAsync(ns, table, rows.CloneHandle(), keys, clauses, defaultArg canEvolve false,
                CloudOptions.ToCloudArgs cloudOptions, async, ct, Option.toObj branch, Option.toObj wapId))

    interface IDisposable with
        /// <summary>Closes the catalog: later calls fail; frames made keep their credentials until they expire.</summary>
        member _.Dispose() = handle.Dispose()
