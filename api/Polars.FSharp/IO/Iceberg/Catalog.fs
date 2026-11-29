namespace Polars.FSharp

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
        IcebergTableDetail.Of(IcebergKernelDetail.Detail(location, CloudOptions.ToCloudArgs cloudOptions))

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

    let dictionary (map: Map<string, string> option) =
        map |> Option.map (fun m -> Collections.Generic.Dictionary<string, string>(m) :> Collections.Generic.IReadOnlyDictionary<_, _>) |> Option.toObj

    /// <summary>The namespaces directly under the parent (the top level when none), each by its levels.</summary>
    member _.ListNamespaces(?parent: string array) : string array list = handle.ListNamespaces(Option.toObj parent) |> List.ofSeq

    /// <summary>Creates a namespace (the catalog may add properties, such as location: see NamespaceProperties).</summary>
    member _.CreateNamespace(ns: string array, ?properties: Map<string, string>) : unit = handle.CreateNamespace(ns, dictionary properties)

    /// <summary>Whether the namespace exists.</summary>
    member _.NamespaceExists(ns: string array) : bool = handle.NamespaceExists ns

    /// <summary>The namespace's properties.</summary>
    member _.NamespaceProperties(ns: string array) : Map<string, string> =
        handle.NamespaceProperties ns |> Seq.map (fun kv -> kv.Key, kv.Value) |> Map.ofSeq

    /// <summary>Sets and removes properties of a namespace (removing one it does not have is no error).</summary>
    member _.UpdateNamespaceProperties(ns: string array, ?updates: Map<string, string>, ?removals: string seq) : unit =
        handle.UpdateNamespaceProperties(ns, dictionary updates, Option.toObj removals)

    /// <summary>Drops an empty namespace.</summary>
    member _.DropNamespace(ns: string array) : unit = handle.DropNamespace ns

    /// <summary>The names of the tables in a namespace.</summary>
    member _.ListTables(ns: string array) : string list = handle.ListTables ns |> List.ofSeq

    /// <summary>Whether the table exists.</summary>
    member _.TableExists(ns: string array, table: string) : bool = handle.TableExists(ns, table)

    /// <summary>
    /// Scans a table of the catalog into a LazyFrame, as LazyFrame.ScanIceberg scans a table at a path: the catalog sends
    /// the table's metadata, and its files are read with the storage settings and credentials the catalog vends, laid
    /// over the cloud options (a key the catalog sends replaces the key of exactly the same spelling).
    /// </summary>
    member _.ScanTable(
        ns: string array,
        table: string,
        ?snapshotId: int64,
        ?reference: string,
        ?asOf: DateTimeOffset,
        ?includePathColumn: string,
        ?cloudOptions: CloudOptions
    ) : LazyFrame =
        let h =
            handle.Scan(
                ns, table, Option.toNullable snapshotId, Option.toObj reference, Option.toNullable asOf, Option.toObj includePathColumn,
                CloudOptions.ToCloudArgs cloudOptions)
        new LazyFrame(h)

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
    member _.Detail(ns: string array, table: string) : IcebergTableDetail = IcebergTableDetail.Of(handle.Detail(ns, table))

    /// <summary>Drops a table from the catalog. Its files stay unless purge asks the catalog to delete them too.</summary>
    member _.DropTable(ns: string array, table: string, ?purge: bool) : unit = handle.DropTable(ns, table, defaultArg purge false)

    /// <summary>Renames a table, possibly into another namespace.</summary>
    member _.RenameTable(ns: string array, table: string, toNamespace: string array, toTable: string) : unit =
        handle.RenameTable(ns, table, toNamespace, toTable)

    /// <summary>Registers an existing table (written elsewhere) under a name, from its metadata file.</summary>
    member _.RegisterTable(ns: string array, table: string, metadataLocation: string) : unit =
        handle.RegisterTable(ns, table, metadataLocation)

    interface IDisposable with
        /// <summary>Closes the catalog: later calls fail; frames made keep their credentials until they expire.</summary>
        member _.Dispose() = handle.Dispose()
