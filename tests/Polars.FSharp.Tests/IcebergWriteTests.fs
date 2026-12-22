/// The public Iceberg writes (WriteIceberg, SinkIceberg, Iceberg.CreateTable / Delete / Snapshots and the REST catalog's
/// writes) from F#: tables at a path read back, catalog writes checked by the requests a loopback catalog receives.
module Polars.FSharp.Tests.IcebergWriteTests

open System
open System.IO
open System.Text.Json
open Xunit
open Polars.FSharp
open Polars.FSharp.Query
open Kaminari.Seseragi.Lakehouse.Iceberg

/// A new directory under the temporary directory, deleted with what it holds when disposed.
type private TempDirectory(prefix: string) =
    member val Path = Directory.CreateTempSubdirectory(prefix).FullName

    interface IDisposable with
        member this.Dispose() =
            if Directory.Exists this.Path then Directory.Delete(this.Path, true)

type Reading = { Id: int64; Region: string; Day: DateOnly; Ts: DateTime }

type Snapshot = { snapshot_id: int64; operation: string }

let private reading id region =
    { Id = id; Region = region; Day = DateOnly(2024, 1 + int id % 12, 1); Ts = DateTime(2024, 1, 1, int id % 24, 0, 0) }

let private frame (rows: Reading list) = DataFrame.ofRecords rows

/// The table's rows as (id, region), sorted.
let private rowsOf (table: string) =
    use df = DataFrame.ReadIceberg table
    df.ToRecords<Reading>() |> Seq.map (fun r -> r.Id, r.Region) |> Seq.sort |> List.ofSeq

let private operations (table: string) =
    use df = Iceberg.Snapshots table
    df.ToRecords<Snapshot>() |> Seq.map _.operation |> List.ofSeq

[<Fact>]
let ``WriteIceberg creates a table as asked, and each save mode does what it says`` () =
    use dir = new TempDirectory("iceberg-fs-write-")
    let table = dir.Path
    let partitionBy =
        [ IcebergPartitionField.Identity "Region"
          IcebergPartitionField.Bucket("Id", 4)
          IcebergPartitionField.Truncate("Region", 1, "region_initial")
          IcebergPartitionField.Month "Day"
          IcebergPartitionField.Hour "Ts" ]
    use first = frame [ reading 1L "eu"; reading 2L "us"; reading 3L "eu" ]
    first.WriteIceberg(table, partitionBy = partitionBy, properties = Map [ "comment", "from F#" ])

    let detail = Iceberg.Detail table
    Assert.Equal<IcebergPartitionField list>(partitionBy, detail.PartitionBy)
    Assert.Equal("from F#", detail.Properties["comment"])
    Assert.Equal<(int64 * string) list>([ 1L, "eu"; 2L, "us"; 3L, "eu" ], rowsOf table)

    // Append is the default; a table that is there keeps its own definition.
    use more = frame [ reading 4L "us" ]
    more.WriteIceberg table
    Assert.Equal<string list>([ "append"; "append" ], operations table)
    Assert.Throws<IcebergException>(fun () -> more.WriteIceberg(table, properties = Map [ "comment", "again" ])) |> ignore

    Assert.Throws<IcebergException>(fun () -> more.WriteIceberg(table, mode = IcebergSaveMode.ErrorIfExists)) |> ignore
    more.WriteIceberg(table, mode = IcebergSaveMode.Ignore)
    Assert.Equal(2, (Iceberg.Detail table).SnapshotCount)

    // overwriteWhere replaces the rows it matches, through the lazy sink.
    use eu = frame [ reading 10L "eu" ]
    use euLazy = eu.Lazy()
    euLazy.SinkIceberg(table, mode = IcebergSaveMode.Overwrite, overwriteWhere = (pl.col "Region" .== pl.lit "eu"))
    Assert.Equal<(int64 * string) list>([ 2L, "us"; 4L, "us"; 10L, "eu" ], rowsOf table)
    Assert.Equal("overwrite", operations table |> List.last)
    Assert.Throws<ArgumentException>(fun () -> eu.WriteIceberg(table, overwriteWhere = (pl.col "Region" .== pl.lit "eu"))) |> ignore

    // OverwritePartitions replaces the partitions the rows fall into; Overwrite every row.
    use us = frame [ reading 2L "us" ]
    us.WriteIceberg(table, mode = IcebergSaveMode.OverwritePartitions)
    Assert.Equal<(int64 * string) list>([ 2L, "us"; 4L, "us"; 10L, "eu" ], rowsOf table)
    use us5 = frame [ reading 5L "us" ]
    us5.WriteIceberg(table, mode = IcebergSaveMode.OverwritePartitions)
    Assert.Equal<(int64 * string) list>([ 2L, "us"; 4L, "us"; 5L, "us"; 10L, "eu" ], rowsOf table)
    use only = frame [ reading 7L "jp" ]
    only.WriteIceberg(table, mode = IcebergSaveMode.Overwrite)
    Assert.Equal<(int64 * string) list>([ 7L, "jp" ], rowsOf table)

[<Fact>]
let ``OverwritePartitions replaces only the partitions of the rows`` () =
    use dir = new TempDirectory("iceberg-fs-partitions-")
    let table = dir.Path
    use first = frame [ reading 1L "eu"; reading 2L "us" ]
    first.WriteIceberg(table, partitionBy = [ IcebergPartitionField.Identity "Region" ])
    use us = frame [ reading 3L "us" ]
    us.WriteIceberg(table, mode = IcebergSaveMode.OverwritePartitions)
    Assert.Equal<(int64 * string) list>([ 1L, "eu"; 3L, "us" ], rowsOf table)

[<Fact>]
let ``Iceberg.CreateTable makes an empty table, and Delete removes the rows it matches or commits nothing`` () =
    use dir = new TempDirectory("iceberg-fs-create-")
    let table = dir.Path
    use schema = PolarsSchema.FromRecord<Reading>()
    Iceberg.CreateTable(table, schema, partitionBy = [ IcebergPartitionField.Day("Ts", "ts_day") ], properties = Map [ "comment", "made" ])
    let detail = Iceberg.Detail table
    Assert.Equal(None, detail.CurrentSnapshotId)
    Assert.Equal<IcebergPartitionField list>([ IcebergPartitionField.Day("Ts", "ts_day") ], detail.PartitionBy)
    Assert.Equal("made", detail.Properties["comment"])
    Assert.Throws<IcebergException>(fun () -> Iceberg.CreateTable(table, schema)) |> ignore

    use rows = frame [ reading 1L "eu"; reading 2L "us"; reading 3L "eu" ]
    rows.WriteIceberg table
    Iceberg.Delete(table, pl.col "Id" .== pl.lit 2L)
    Assert.Equal<(int64 * string) list>([ 1L, "eu"; 3L, "eu" ], rowsOf table)
    let snapshots = (Iceberg.Detail table).SnapshotCount
    Iceberg.Delete(table, pl.col "Id" .== pl.lit 99L)
    Assert.Equal(snapshots, (Iceberg.Detail table).SnapshotCount)
    Assert.Throws<IcebergTableNotFoundException>(fun () -> Iceberg.Delete(Path.Combine(table, "none"), pl.col "Id" .== pl.lit 1L)) |> ignore

[<Fact>]
let ``Partition fields made by hand with a transform no table has are refused before anything is written`` () =
    use dir = new TempDirectory("iceberg-fs-refused-")
    use rows = frame [ reading 1L "eu" ]
    for field in
        [ { Column = "Id"; Transform = IcebergTransform.Bucket 0; Name = "b" }
          { Column = "Region"; Transform = IcebergTransform.Truncate -1; Name = "t" }
          { Column = "Id"; Transform = IcebergTransform.Unknown; Name = "u" } ] do
        let error = Assert.Throws<ArgumentException>(fun () -> rows.WriteIceberg(dir.Path, partitionBy = [ field ]))
        Assert.Contains($"'{field.Name}'", error.Message)
    Assert.Empty(Directory.EnumerateFileSystemEntries dir.Path)

[<Fact>]
let ``Query expressions and SQL over ScanIceberg read only the partitions their filters may match`` () =
    use dir = new TempDirectory("iceberg-fs-query-")
    let table = dir.Path
    use rows = frame [ reading 1L "eu"; reading 2L "us"; reading 3L "eu" ]
    rows.WriteIceberg(table, partitionBy = [ IcebergPartitionField.Identity "Region" ])
    // The us partition's data files are spoiled: a query that read them would fail.
    for file in Directory.EnumerateFiles(Path.Combine(table, "data"), "*.parquet", SearchOption.AllDirectories) do
        if file.Contains "Region=us" then File.WriteAllBytes(file, Array.zeroCreate 64)
    use lf = LazyFrame.ScanIceberg table
    Assert.ThrowsAny<exn>(fun () -> lf.Collect() |> ignore) |> ignore

    let ids = query { for r in lf.AsQueryable<Reading>() do where (r.Region = "eu"); select r.Id } |> Seq.sort |> List.ofSeq
    Assert.Equal<int64 list>([ 1L; 3L ], ids)

    use sql = new SqlContext()
    sql.Register("readings", lf)
    use result = sql.Execute("""SELECT "Id" FROM readings WHERE "Region" = 'eu'""").Collect()
    Assert.Equal(2L, result.Height)

// ---- The REST catalog's writes, against a loopback catalog -------------------------------------------------------------

/// A loopback Iceberg REST catalog: tables are served from the path tables it is given (their current metadata), table
/// creations answered with a seed table's metadata, commits accepted. Every request (method, path, body) is kept.
type private FakeCatalog(tables: Map<string, string>, seed: string option) =
    let seen = System.Collections.Concurrent.ConcurrentQueue<string * string * string>()

    /// The current metadata file of a path table.
    static let current (table: string) =
        let hint = File.ReadAllText(Path.Combine(table, "metadata", "version-hint.text")).Trim()
        Path.Combine(table, "metadata", $"v{hint}.metadata.json")

    static let loaded (file: string option) (metadataFile: string) =
        let location = file |> Option.map (fun f -> $"\"{f}\"") |> Option.defaultValue "null"
        let metadata = File.ReadAllText metadataFile
        $$$"""{"metadata-location": {{{location}}}, "metadata": {{{metadata}}}, "config": {}}"""

    let answer (verb: string) (path: string) =
        let table = path.Split('/') |> Array.last
        match verb, path with
        | "GET", "/v1/config" -> 200, """{"defaults": {}, "overrides": {}}"""
        | "GET", _ when tables.ContainsKey table -> 200, loaded (Some(current tables[table])) (current tables[table])
        | "GET", _ -> 404, """{"error": {"message": "Table does not exist", "type": "NoSuchTableException", "code": 404}}"""
        | "POST", p when p.EndsWith "/tables" -> 200, loaded None (current seed.Value) // staged or made: the seed's metadata
        | "POST", _ ->
            let metadata = if tables.ContainsKey table then current tables[table] else current seed.Value
            200, loaded (Some metadata) metadata
        | _ -> 400, """{"error": {"message": "unexpected", "type": "BadRequestException", "code": 400}}"""

    // A loopback server whose port is the system's (no other process can take it first).
    let server =
        new Polars.TestSupport.FakeHttpServer(fun (request: Polars.TestSupport.SeenRequest) ->
            let path = request.PathAndQuery.Split('?').[0]
            seen.Enqueue(request.Method, path, request.Body)
            let status, text =
                try
                    answer request.Method path
                with e ->
                    eprintfn "The fake catalog failed: %O" e
                    500, """{"error": {"message": "the fake catalog failed", "type": "ServerError", "code": 500}}"""
            Polars.TestSupport.FakeAnswer(status, text, [| "Content-Type: application/json" |]))
    let root = server.Url + "/"

    member _.Root = root

    /// The bodies of the requests of a method whose path ends so.
    member _.Bodies(verb: string, pathEnd: string) =
        seen |> Seq.filter (fun (v, p, _) -> v = verb && p.EndsWith pathEnd) |> Seq.map (fun (_, _, b) -> JsonDocument.Parse b) |> List.ofSeq

    interface IDisposable with
        member _.Dispose() = (server :> IDisposable).Dispose()

/// The update of an action in a commit request.
let private update (commit: JsonDocument) (action: string) =
    commit.RootElement.GetProperty("updates").EnumerateArray() |> Seq.find (fun u -> u.GetProperty("action").GetString() = action)

let private summary (commit: JsonDocument) (key: string) =
    (update commit "add-snapshot").GetProperty("snapshot").GetProperty("summary").GetProperty(key).GetString()

let private specFields (spec: JsonElement) =
    spec.GetProperty("fields").EnumerateArray() |> Seq.map (fun f -> f.GetProperty("name").GetString(), f.GetProperty("transform").GetString()) |> List.ofSeq

[<Fact>]
let ``The F# catalog creates a table with the schema, partitioning, properties and location given`` () =
    use dir = new TempDirectory("iceberg-fs-rest-create-")
    use seedDir = new TempDirectory("iceberg-fs-rest-seed-")
    use schema = PolarsSchema.FromRecord<Reading>()
    Iceberg.CreateTable(seedDir.Path, schema)
    use catalog' = new FakeCatalog(Map.empty, Some seedDir.Path)
    use catalog = new IcebergRestCatalog(catalog'.Root)
    catalog.CreateTable(
        [| "ns" |], "t", schema, partitionBy = [ IcebergPartitionField.Bucket("Id", 8); IcebergPartitionField.Year "Day" ],
        properties = Map [ "comment", "rest" ], location = dir.Path)
    let body = (catalog'.Bodies("POST", "/v1/namespaces/ns/tables") |> List.exactlyOne).RootElement
    Assert.Equal("t", body.GetProperty("name").GetString())
    Assert.Equal(dir.Path, body.GetProperty("location").GetString())
    Assert.False(body.GetProperty("stage-create").GetBoolean())
    Assert.Equal<string list>([ "Id"; "Region"; "Day"; "Ts" ],
        body.GetProperty("schema").GetProperty("fields").EnumerateArray() |> Seq.map (fun f -> f.GetProperty("name").GetString()) |> List.ofSeq)
    Assert.Equal<(string * string) list>([ "Id_bucket", "bucket[8]"; "Day_year", "year" ], specFields (body.GetProperty "partition-spec"))
    Assert.Equal("rest", body.GetProperty("properties").GetProperty("comment").GetString())

[<Fact>]
let ``The F# catalog stages a table it lacks and makes it by the commit of the rows`` () =
    use seedDir = new TempDirectory("iceberg-fs-rest-seed-")
    use schema = PolarsSchema.FromRecord<Reading>()
    let partitionBy = [ IcebergPartitionField.Identity "Region" ]
    Iceberg.CreateTable(seedDir.Path, schema, partitionBy = partitionBy)
    use catalog' = new FakeCatalog(Map.empty, Some seedDir.Path)
    use catalog = new IcebergRestCatalog(catalog'.Root)
    use rows = frame [ reading 1L "eu"; reading 2L "us"; reading 3L "eu" ]
    catalog.WriteTable([| "ns" |], "t", rows, partitionBy = partitionBy, properties = Map [ "comment", "staged" ])

    let create = (catalog'.Bodies("POST", "/v1/namespaces/ns/tables") |> List.exactlyOne).RootElement
    Assert.True(create.GetProperty("stage-create").GetBoolean())
    Assert.Equal<(string * string) list>([ "Region", "identity" ], specFields (create.GetProperty "partition-spec"))
    Assert.Equal("staged", create.GetProperty("properties").GetProperty("comment").GetString())
    let commit = catalog'.Bodies("POST", "/v1/namespaces/ns/tables/t") |> List.exactlyOne
    Assert.Equal("assert-create", commit.RootElement.GetProperty("requirements").[0].GetProperty("type").GetString())
    Assert.Equal("append", summary commit "operation")
    Assert.Equal("3", summary commit "added-records")
    Assert.Equal("2", summary commit "added-data-files")

[<Fact>]
let ``The F# catalog's writes, deletes and snapshots of a table it has go through its commits`` () =
    use dir = new TempDirectory("iceberg-fs-rest-table-")
    let table = dir.Path
    use rows = frame [ reading 1L "eu"; reading 2L "us"; reading 3L "eu" ]
    rows.WriteIceberg(table, partitionBy = [ IcebergPartitionField.Identity "Region" ])
    use more = frame [ reading 4L "us" ]
    more.WriteIceberg table
    use catalog' = new FakeCatalog(Map [ "t", table ], None)
    use catalog = new IcebergRestCatalog(catalog'.Root)
    let commits () = catalog'.Bodies("POST", "/v1/namespaces/ns/tables/t")

    use snapshots = catalog.Snapshots([| "ns" |], "t")
    Assert.Equal<string list>([ "append"; "append" ], snapshots.ToRecords<Snapshot>() |> Seq.map _.operation |> List.ofSeq)

    use eu = frame [ reading 10L "eu" ]
    use euLazy = eu.Lazy()
    catalog.SinkTable([| "ns" |], "t", euLazy, mode = IcebergSaveMode.Overwrite, overwriteWhere = (pl.col "Region" .== pl.lit "eu"))
    let overwrite = commits () |> List.exactlyOne
    Assert.Equal("overwrite", summary overwrite "operation")
    Assert.Equal("2", summary overwrite "deleted-records")
    Assert.Equal("1", summary overwrite "added-records")

    catalog.WriteTable([| "ns" |], "t", eu, mode = IcebergSaveMode.OverwritePartitions)
    let partitions = commits () |> List.last
    Assert.Equal("true", summary partitions "replace-partitions")

    catalog.WriteTable([| "ns" |], "t", eu, mode = IcebergSaveMode.Ignore)
    Assert.Equal(2, commits () |> List.length)
    Assert.Throws<IcebergException>(fun () -> catalog.WriteTable([| "ns" |], "t", eu, mode = IcebergSaveMode.ErrorIfExists)) |> ignore
    Assert.Throws<ArgumentException>(fun () -> catalog.WriteTable([| "ns" |], "t", eu, overwriteWhere = (pl.col "Id" .== pl.lit 1L))) |> ignore

    catalog.Delete([| "ns" |], "t", pl.col "Region" .== pl.lit "us")
    let delete = commits () |> List.last
    Assert.Equal("delete", summary delete "operation")
    Assert.Equal("2", summary delete "deleted-records")
    catalog.WriteTable([| "ns" |], "t", eu)
    Assert.Equal("append", summary (commits () |> List.last) "operation")
    Assert.Equal(4, commits () |> List.length)

[<Theory>]
[<InlineData("copy-on-write")>]
[<InlineData("merge-on-read")>]
let ``Iceberg.Update sets the columns of the rows the predicate matches`` (mode: string) =
    use dir = new TempDirectory("iceberg-fs-update-")
    let table = dir.Path
    use rows = frame [ reading 1L "eu"; reading 2L "us"; reading 3L "eu" ]
    rows.WriteIceberg(table, partitionBy = [ IcebergPartitionField.Identity "Region" ], properties = Map [ "write.update.mode", mode ])

    Iceberg.Update(table, Map [ "Region", pl.lit "apac"; "Id", pl.col "Id" * pl.lit 10L ], predicate = (pl.col "Region" .== pl.lit "eu"))

    Assert.Equal<(int64 * string) list>([ 2L, "us"; 10L, "apac"; 30L, "apac" ], rowsOf table)
    Assert.Equal<string list>([ "append"; "overwrite" ], operations table)

[<Fact>]
let ``MergeIceberg takes each row by the first clause that holds, with named columns`` () =
    use dir = new TempDirectory("iceberg-fs-merge-")
    let table = dir.Path
    use rows = frame [ reading 1L "eu"; reading 2L "us"; reading 3L "eu"; reading 4L "eu" ]
    rows.WriteIceberg(table, properties = Map [ "write.merge.mode", "merge-on-read" ])
    use source = frame [ reading 1L "gone"; reading 2L "US"; reading 9L "new" ]

    let counts =
        source
            .MergeIceberg(table, [ "Id" ])
            .WhenMatchedDelete(fun ctx -> ctx.SourceCol "Region" .== pl.lit "gone")
            .WhenMatchedUpdate(set = SetterSpec.Explicit(Map [ "Region", pl.col ("Region" + "_src_tmp") ]))
            .WhenNotMatchedInsert()
            .WhenNotMatchedBySourceUpdate(SetterSpec.Dynamic(fun ctx -> Map [ "Region", ctx.TargetCol "Region" + pl.lit "!" ]), fun ctx -> ctx.TargetCol "Id" .== pl.lit 3L)
            .Execute()

    // 1 deleted, 2 and 3 updated, 9 inserted; 4 no clause takes.
    Assert.Equal({ Inserted = 1L; Updated = 2L; Deleted = 1L }, counts)

    Assert.Equal<(int64 * string) list>([ 2L, "US"; 3L, "eu!"; 4L, "eu"; 9L, "new" ], rowsOf table)

    // A source row that would update a table row two source rows match is refused.
    use repeated = frame [ reading 2L "a"; reading 2L "b" ]
    Assert.Throws<IcebergException>(fun () -> repeated.MergeIceberg(table, [ "Id" ]).Execute() |> ignore) |> ignore

[<Fact>]
let ``ExpireSnapshots keeps the newest snapshots, and orphan files are found and removed`` () =
    use dir = new TempDirectory("iceberg-fs-maintenance-")
    let table = dir.Path
    for i in 1L .. 3L do
        use rows = frame [ reading i "eu" ]
        rows.WriteIceberg(table)

    Iceberg.ExpireSnapshots(table, olderThan = TimeSpan.Zero, retainLast = 2)
    Assert.Equal<string list>([ "append"; "append" ], operations table)
    Iceberg.ExpireSnapshotsAsync(table, olderThan = TimeSpan.Zero, retainLast = 1).GetAwaiter().GetResult()
    Assert.Equal<string list>([ "append" ], operations table)
    Assert.Equal<(int64 * string) list>([ 1L, "eu"; 2L, "eu"; 3L, "eu" ], rowsOf table)

    let stray = System.IO.Path.Combine(table, "data", "stray.parquet")
    System.IO.File.WriteAllText(stray, "x")
    System.IO.File.SetLastWriteTimeUtc(stray, DateTime.UtcNow.AddDays -4.0)
    Assert.Equal<string list>([ stray ], Iceberg.FindOrphanFiles(table))
    Iceberg.RemoveOrphanFilesAsync(table).GetAwaiter().GetResult()
    Assert.False(System.IO.File.Exists stray)
    Assert.Empty(Iceberg.FindOrphanFiles(table, olderThan = TimeSpan.FromDays 1.0))
    Assert.Throws<ArgumentOutOfRangeException>(fun () -> Iceberg.RemoveOrphanFiles(table, olderThan = TimeSpan.FromHours 2.0)) |> ignore

[<Fact>]
let ``RewriteDataFiles merges small files and RewriteManifests their manifests, the rows unchanged`` () =
    use dir = new TempDirectory("iceberg-fs-compaction-")
    let table = dir.Path
    for i in 1L .. 6L do
        use rows = frame [ reading i "eu"; reading (i + 100L) "us" ]
        rows.WriteIceberg(table, partitionBy = [ IcebergPartitionField.Identity "Region" ])
    let before = rowsOf table
    let dataFiles () = Directory.EnumerateFiles(Path.Combine(table, "data"), "*.parquet", SearchOption.AllDirectories) |> Seq.length

    // Only eu's files may hold Id < 50: those six merge into one; us's six stay (until the next rewrite).
    Iceberg.RewriteDataFiles(table, where = (pl.col "Id" .< pl.lit 50L))
    Assert.Equal<string list>([ "append"; "append"; "append"; "append"; "append"; "append"; "replace" ], operations table)
    Assert.Equal(13, dataFiles ())
    Iceberg.RewriteDataFilesAsync(table).GetAwaiter().GetResult()
    Iceberg.RewriteManifests(table)
    Iceberg.RewriteManifestsAsync(table).GetAwaiter().GetResult() // nothing left to do: nothing committed
    Assert.Equal<string list>([ "append"; "append"; "append"; "append"; "append"; "append"; "replace"; "replace"; "replace" ], operations table)
    Assert.Equal<(int64 * string) list>(before, rowsOf table)

[<Fact>]
let ``RewriteDataFiles with zOrderColumns lays every file's rows out along the curve`` () =
    use dir = new TempDirectory("iceberg-fs-zorder-")
    let table = dir.Path
    for ids in [ [ 9L; 8L; 7L ]; [ 6L; 5L; 4L ]; [ 3L; 2L; 1L ] ] do
        use rows = frame [ for i in ids -> reading i (if i % 2L = 0L then "eu" else "us") ]
        rows.WriteIceberg table

    // One column: the curve is its order; every file is rewritten (three small files would not be compacted).
    Iceberg.RewriteDataFiles(table, zOrderColumns = [ "Id" ])
    Assert.Equal<string list>([ "append"; "append"; "append"; "replace" ], operations table)
    use read = DataFrame.ReadIceberg table
    Assert.Equal<int64 list>([ 1L .. 9L ], read.ToRecords<Reading>() |> Seq.map _.Id |> List.ofSeq)

    Iceberg.RewriteDataFilesAsync(table, zOrderColumns = [ "Region"; "Id" ]).GetAwaiter().GetResult()
    Assert.Equal(5, (operations table).Length)
    Assert.Equal<(int64 * string) list>([ for i in 1L .. 9L -> i, (if i % 2L = 0L then "eu" else "us") ], rowsOf table)
    let refused = Assert.Throws<IcebergException>(fun () -> Iceberg.RewriteDataFiles(table, zOrderColumns = [ "id" ]))
    Assert.Contains("no column 'id' to Z-order by", refused.Message)

[<Fact>]
let ``AlterTable changes the schema in one commit and a write may evolve it`` () =
    use dir = new TempDirectory("iceberg-fs-evolution-")
    let table = dir.Path
    use rows = frame [ reading 1L "eu"; reading 2L "us" ]
    rows.WriteIceberg(table, partitionBy = [ IcebergPartitionField.Identity "Region" ])
    let versions () = Directory.GetFiles(Path.Combine(table, "metadata"), "*.metadata.json").Length
    let before = versions ()

    Iceberg.AlterTable(table, [ IcebergChange.AddColumn("Note", DataType.String, after = "Id")
                                IcebergChange.RenameColumn("Day", "Date")
                                IcebergChange.AddPartitionField(IcebergPartitionField.Bucket("Id", 4)) ])
    Iceberg.SetTableProperties(table, Map [ "k", "v" ])
    Assert.Equal(before + 2, versions ())
    let detail = Iceberg.Detail table
    Assert.Equal<string list>([ "Region"; "Id_bucket_4" ], detail.PartitionBy |> List.ofSeq |> List.map _.Name)
    Assert.Equal("v", detail.Properties.["k"])
    Assert.Throws<IcebergException>(fun () -> Iceberg.DropColumns(table, [ "Region" ])) |> ignore

    // A write with a column the table lacks: refused, or added in the commit of its rows.
    use wider = DataFrame.create [| Series.create("Id", [ 3L ]); Series.create("Region", [ "ap" ]); Series.create("Score", [ 1.5 ]) |]
    Assert.Throws<IcebergException>(fun () -> wider.WriteIceberg(table)) |> ignore
    wider.WriteIceberg(table, canEvolve = true)
    use read = DataFrame.ReadIceberg table
    Assert.Equal<string list>([ "Id"; "Note"; "Region"; "Date"; "Ts"; "Score" ], read.Columns |> List.ofSeq)
    Assert.Equal(3L, read.Height)

type UuidRow = { id: int64; u: string }

type Inner = { b: string; a: int }

type Nested = { id: int64; s: Inner }

[<Fact>]
let ``A uuid column takes text, and struct fields are taken by name`` () =
    use dir = new TempDirectory("iceberg-fs-uuid-")
    let table = dir.Path
    Directory.CreateDirectory(Path.Combine(table, "metadata")) |> ignore
    let fields =
        """{"id": 1, "name": "id", "required": false, "type": "long"}, {"id": 2, "name": "u", "required": false, "type": "uuid"},
           {"id": 3, "name": "s", "required": false, "type": {"type": "struct", "fields": [{"id": 4, "name": "a", "required": false, "type": "int"},
             {"id": 5, "name": "b", "required": false, "type": "string"}, {"id": 6, "name": "c", "required": false, "type": "double"}]}}"""
    File.WriteAllText(Path.Combine(table, "metadata", "v1.metadata.json"),
        $$"""{"format-version": 2, "table-uuid": "4f1d7a52-7f1e-4d0e-9a51-6b8e3d1f2c10", "location": "{{table}}", "last-sequence-number": 0,
             "last-updated-ms": 1, "last-column-id": 6, "current-schema-id": 0, "schemas": [{"type": "struct", "schema-id": 0, "fields": [{{fields}}]}],
             "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}], "last-partition-id": 999, "default-sort-order-id": 0,
             "sort-orders": [{"order-id": 0, "fields": []}], "properties": {}, "current-snapshot-id": -1, "refs": {}, "snapshots": [],
             "snapshot-log": [], "metadata-log": []}""")
    File.WriteAllText(Path.Combine(table, "metadata", "version-hint.text"), "1")

    use uuids = DataFrame.ofRecords [ { id = 1L; u = "8c5e2f1a-0b3c-4d5e-8f60-718293a4b5c6" } ]
    uuids.WriteIceberg(table)
    use nested = DataFrame.ofRecords [ { id = 2L; s = { b = "x"; a = 7 } } ]
    nested.WriteIceberg(table)

    use read = DataFrame.ReadIceberg table
    use sorted = read.Sort(pl.col "id")
    use hex = sorted.Select([ pl.col("u").Bin.Encode(TransferEncoding.Hex).Alias("u"); pl.col("s").Struct.Field("a").Alias("a"); pl.col("s").Struct.Field("b").Alias("b") ])
    Assert.Equal<string list>([ "8c5e2f1a0b3c4d5e8f60718293a4b5c6"; null ], hex.["u"].ToArray<string>() |> List.ofArray)
    Assert.Equal<int option list>([ None; Some 7 ], hex.["a"].ToArray<int option>() |> List.ofArray)
    use bad = DataFrame.ofRecords [ { id = 3L; u = "nope" } ]
    Assert.StartsWith("The column 'u' has the value 'nope', which is not a UUID", (Assert.Throws<IcebergException>(fun () -> bad.WriteIceberg(table))).Message)

[<Fact>]
let ``A table made with a sort order writes its rows sorted, and the order changes and leaves through the catalog too`` () =
    use dir = new TempDirectory("iceberg-fs-sort-")
    let table = dir.Path
    use schema = PolarsSchema.FromRecord<Reading>()
    Iceberg.CreateTable(table, schema, sortOrder = [ IcebergSortField.Desc "Region"; IcebergSortField.Asc("Ts", IcebergTransform.Hour) ])
    let detail = Iceberg.Detail table
    Assert.Equal<string list>([ "Region DESC NULLS LAST"; "hours(Ts) ASC NULLS FIRST" ], detail.SortOrder |> List.map string)
    use rows = frame [ reading 5L "eu"; reading 2L "us"; reading 9L "ap"; reading 1L "us"; reading 3L "eu" ]
    rows.WriteIceberg table
    let file = Directory.GetFiles(Path.Combine(table, "data"), "*.parquet") |> Array.exactlyOne
    use written = DataFrame.ReadParquet file
    Assert.Equal<(string * int64) list>([ "us", 1L; "us", 2L; "eu", 3L; "eu", 5L; "ap", 9L ],
        written.ToRecords<Reading>() |> Seq.map (fun r -> r.Region, r.Id) |> List.ofSeq)

    Iceberg.RemoveSortOrder table
    Assert.Empty((Iceberg.Detail table).SortOrder)
    Iceberg.SetSortOrder(table, [ IcebergSortField.Desc("Region", IcebergTransform.Truncate 1, nullsFirst = true) ])
    Assert.Equal<string list>([ "truncate(1, Region) DESC NULLS FIRST" ], (Iceberg.Detail table).SortOrder |> List.map string)
    Assert.Equal("bucket(4, Id) DESC NULLS LAST", string (IcebergSortField.Desc("Id", IcebergTransform.Bucket 4)))
    Assert.Throws<ArgumentOutOfRangeException>(fun () -> IcebergSortField.Asc("Id", IcebergTransform.Bucket 0) |> ignore) |> ignore
    Assert.Throws<ArgumentException>(fun () -> IcebergChange.SetSortOrder [] |> ignore) |> ignore
    Assert.Throws<IcebergException>(fun () -> Iceberg.SetSortOrder(table, [ IcebergSortField.Asc("Day", IcebergTransform.Hour) ])) |> ignore

    // Through a catalog: the order sent as Java sends it.
    use catalog' = new FakeCatalog(Map [ "t", table ], None)
    use catalog = new IcebergRestCatalog(catalog'.Root)
    catalog.SetSortOrder([| "ns" |], "t", [ IcebergSortField.Asc "Id" ])
    let commit = catalog'.Bodies("POST", "/v1/namespaces/ns/tables/t") |> List.exactlyOne
    let added = (update commit "add-sort-order").GetProperty("sort-order")
    Assert.Equal(3, added.GetProperty("order-id").GetInt32())
    Assert.Equal("asc", added.GetProperty("fields").[0].GetProperty("direction").GetString())
    Assert.Equal(-1, (update commit "set-default-sort-order").GetProperty("sort-order-id").GetInt32())
    let required = commit.RootElement.GetProperty("requirements").EnumerateArray() |> Seq.map (fun r -> r.GetProperty("type").GetString()) |> List.ofSeq
    Assert.Contains("assert-default-sort-order-id", required)
    use seedDir = new TempDirectory("iceberg-fs-rest-seed-")
    Iceberg.CreateTable(seedDir.Path, schema)
    use creator' = new FakeCatalog(Map.empty, Some seedDir.Path)
    use creator = new IcebergRestCatalog(creator'.Root)
    creator.CreateTable([| "ns" |], "n", schema, sortOrder = [ IcebergSortField.Asc("Day", IcebergTransform.Month) ])
    let order = (creator'.Bodies("POST", "/v1/namespaces/ns/tables") |> List.exactlyOne).RootElement.GetProperty("write-order")
    Assert.Equal((1, "month"), (order.GetProperty("order-id").GetInt32(), order.GetProperty("fields").[0].GetProperty("transform").GetString()))

[<Fact>]
let ``Branches and tags name snapshots, reads follow them, and a rollback moves the current one`` () =
    use dir = new TempDirectory("iceberg-fs-refs-")
    let table = dir.Path
    use rows = frame [ reading 1L "eu"; reading 2L "us" ]
    rows.WriteIceberg(table)
    let first = (Iceberg.Detail table).CurrentSnapshotId.Value
    use more = frame [ reading 3L "eu" ]
    more.WriteIceberg(table)

    Iceberg.CreateTag(table, "v1", snapshotId = first, maxRefAge = TimeSpan.FromDays 30.0)
    Iceberg.AlterTable(table, [ IcebergChange.CreateBranch("dev", minSnapshotsToKeep = 2); IcebergChange.RenameBranch("dev", "feature") ])
    Iceberg.CreateBranchAsync(table, "old", snapshotId = first).GetAwaiter().GetResult()
    let detail = Iceberg.Detail table
    Assert.Equal<string list>([ "feature"; "main"; "old" ], detail.Branches |> List.ofSeq)
    Assert.Equal<string list>([ "v1" ], detail.Tags |> List.ofSeq)
    use refs = Iceberg.Refs table
    Assert.Equal(4L, refs.Height)
    use tagged = DataFrame.ReadIceberg(table, reference = "v1")
    Assert.Equal(2L, tagged.Height)

    Iceberg.RollbackTo(table, first)
    Assert.Equal<(int64 * string) list>([ 1L, "eu"; 2L, "us" ], rowsOf table)
    use history = Iceberg.History table
    Assert.Equal(3L, history.Height)
    Iceberg.FastForward(table, "main", "feature")
    Assert.Equal(3, (rowsOf table).Length)
    Assert.Throws<IcebergException>(fun () -> Iceberg.DropBranch(table, "main")) |> ignore
    Iceberg.DropTagAsync(table, "nope", ifExists = true).GetAwaiter().GetResult()
    Assert.Equal("CREATE BRANCH b AS OF VERSION 7", string (IcebergChange.CreateBranch("b", snapshotId = 7L)))
    // Every retention passed on by the single forms.
    Iceberg.ReplaceBranch(table, "x", snapshotId = first, maxRefAge = TimeSpan.FromDays 7.0, minSnapshotsToKeep = 4, maxSnapshotAge = TimeSpan.FromHours 6.0, orCreate = true)
    Iceberg.SetRetentionAsync(table, "v1", maxRefAge = TimeSpan.FromHours 6.0).GetAwaiter().GetResult()
    use retained = Iceberg.Refs table
    let column (name: string) = retained.Column(name).ToArrayOption<int64>() |> List.ofArray
    Assert.Equal<string list>([ "feature"; "main"; "old"; "v1"; "x" ], retained.Column("name").ToArray<string>() |> List.ofArray)
    Assert.Equal<int64 option list>([ None; None; None; Some 21600000L; Some 604800000L ], column "max_reference_age_in_ms")
    Assert.Equal<int64 option list>([ None; None; None; None; Some 21600000L ], column "max_snapshot_age_in_ms")

    // Through a catalog: the ref sent as Java sends it.
    use catalog' = new FakeCatalog(Map [ "t", table ], None)
    use catalog = new IcebergRestCatalog(catalog'.Root)
    catalog.CreateBranch([| "ns" |], "t", "b", maxRefAge = TimeSpan.FromDays 7.0)
    let commit = catalog'.Bodies("POST", "/v1/namespaces/ns/tables/t") |> List.exactlyOne
    Assert.Equal(604800000L, (update commit "set-snapshot-ref").GetProperty("max-ref-age-ms").GetInt64())
    use catalogRefs = catalog.Refs([| "ns" |], "t")
    Assert.Equal(5L, catalogRefs.Height)

[<Fact>]
let ``Writes, deletes, updates and merges go to the branch they name and main stays`` () =
    use dir = new TempDirectory("iceberg-fs-branch-")
    let table = dir.Path
    use rows = frame [ reading 1L "eu"; reading 2L "us" ]
    rows.WriteIceberg(table)
    Iceberg.CreateBranch(table, "dev")
    let before = Iceberg.Detail table

    use more = frame [ reading 3L "eu" ]
    more.WriteIceberg(table, branch = "dev")
    Iceberg.Delete(table, pl.col "Id" .== pl.lit 1L, branch = "dev")
    Iceberg.Update(table, Map [ "Region", pl.lit "ap" ], predicate = (pl.col "Id" .== pl.lit 2L), branch = "dev")
    use source = frame [ reading 3L "sa"; reading 4L "af" ]
    source.MergeIceberg(table, [ "Id" ], branch = "dev").WhenMatchedUpdate().WhenNotMatchedInsert().Execute() |> ignore
    Iceberg.DeleteAsync(table, pl.col "Id" .== pl.lit 4L, branch = "dev").GetAwaiter().GetResult()

    use dev = DataFrame.ReadIceberg(table, reference = "dev")
    Assert.Equal<(int64 * string) list>([ 2L, "ap"; 3L, "sa" ], dev.ToRecords<Reading>() |> Seq.map (fun r -> r.Id, r.Region) |> Seq.sort |> List.ofSeq)
    Assert.Equal<(int64 * string) list>([ 1L, "eu"; 2L, "us" ], rowsOf table)
    Assert.Equal(before.CurrentSnapshotId, (Iceberg.Detail table).CurrentSnapshotId)
    Assert.Throws<IcebergException>(fun () -> more.WriteIceberg(table, branch = "nope")) |> ignore

[<Fact>]
let ``Writes staged under a write-audit-publish id stay off main until published, and cherry-picks apply a branch's`` () =
    use dir = new TempDirectory("iceberg-fs-wap-")
    let table = dir.Path
    use rows = frame [ reading 1L "eu"; reading 2L "us" ]
    rows.WriteIceberg(table)
    let head = (Iceberg.Detail table).CurrentSnapshotId

    use three = frame [ reading 3L "eu" ]
    three.WriteIceberg(table, wapId = "w1")
    Iceberg.Delete(table, pl.col "Id" .== pl.lit 1L, wapId = "d1")
    Assert.Equal(head, (Iceberg.Detail table).CurrentSnapshotId)
    Assert.Equal<(int64 * string) list>([ 1L, "eu"; 2L, "us" ], rowsOf table)
    // d1 fast-forwarded to; w1 then published as a new snapshot on it.
    Iceberg.PublishChanges(table, "d1")
    Iceberg.PublishChangesAsync(table, "w1").GetAwaiter().GetResult()
    Assert.Equal<(int64 * string) list>([ 2L, "us"; 3L, "eu" ], rowsOf table)
    Assert.Throws<IcebergException>(fun () -> Iceberg.PublishChanges(table, "w1")) |> ignore
    Assert.Throws<IcebergException>(fun () -> three.WriteIceberg(table, wapId = "w1")) |> ignore

    // Every other write staged: main does not move.
    let published = (Iceberg.Detail table).CurrentSnapshotId
    Iceberg.Update(table, Map [ "Region", pl.lit "ap" ], predicate = (pl.col "Id" .== pl.lit 2L), wapId = "u1")
    use merged = frame [ reading 7L "sa" ]
    merged.MergeIceberg(table, [ "Id" ], wapId = "m1").WhenMatchedUpdate().WhenNotMatchedInsert().Execute() |> ignore
    use sunk = frame [ reading 8L "af" ]
    use sunkLazy = sunk.Lazy()
    sunkLazy.SinkIceberg(table, wapId = "s1")
    Assert.Equal(published, (Iceberg.Detail table).CurrentSnapshotId)
    Assert.Equal<(int64 * string) list>([ 2L, "us"; 3L, "eu" ], rowsOf table)
    // Through a catalog: the staged snapshot sent alone, no ref set.
    use catalog' = new FakeCatalog(Map [ "t", table ], None)
    use catalog = new IcebergRestCatalog(catalog'.Root)
    use nine = frame [ reading 9L "eu" ]
    catalog.WriteTable([| "ns" |], "t", nine, wapId = "r1")
    let commit = catalog'.Bodies("POST", "/v1/namespaces/ns/tables/t") |> List.exactlyOne
    Assert.Equal<string list>([ "add-snapshot" ], commit.RootElement.GetProperty("updates").EnumerateArray() |> Seq.map (fun u -> u.GetProperty("action").GetString()) |> List.ofSeq)
    Assert.Equal("r1", summary commit "wap.id")

    Iceberg.CreateBranch(table, "dev")
    use four = frame [ reading 4L "ap" ]
    four.WriteIceberg(table, branch = "dev")
    use five = frame [ reading 5L "sa" ]
    five.WriteIceberg(table)
    use refs = Iceberg.Refs table
    let dev = refs.["snapshot_id"].ToArray<int64>() |> Array.head
    Iceberg.CherryPick(table, dev)
    Assert.Equal<(int64 * string) list>([ 2L, "us"; 3L, "eu"; 4L, "ap"; 5L, "sa" ], rowsOf table)

type Lineage = { Id: int64; _row_id: Nullable<int64>; _last_updated_sequence_number: Nullable<int64> }

/// The rows' (id, row id, sequence number), by id; null as -1.
let private lineageOf (table: string) =
    use df = DataFrame.ReadIceberg(table, includeRowLineage = true)
    df.ToRecords<Lineage>()
    |> Seq.map (fun r -> r.Id, (if r._row_id.HasValue then r._row_id.Value else -1L), (if r._last_updated_sequence_number.HasValue then r._last_updated_sequence_number.Value else -1L))
    |> Seq.sort
    |> List.ofSeq

[<Fact>]
let ``Format version 3 tables are made, upgraded and read with their row lineage`` () =
    use dir = new TempDirectory("iceberg-fs-v3-")
    let made = Path.Combine(dir.Path, "made")
    use first = frame [ reading 1L "eu"; reading 2L "us" ]
    first.WriteIceberg(made, properties = Map [ "format-version", "3" ])
    Assert.Equal(3, (Iceberg.Detail made).FormatVersion)
    Assert.Equal<(int64 * int64 * int64) list>([ 1L, 0L, 1L; 2L, 1L, 1L ], lineageOf made)

    let upgraded = Path.Combine(dir.Path, "upgraded")
    first.WriteIceberg upgraded
    Assert.Throws<IcebergException>(fun () -> lineageOf upgraded |> ignore) |> ignore
    Iceberg.AlterTable(upgraded, [ IcebergChange.UpgradeFormatVersion 3 ])
    Assert.Equal<(int64 * int64 * int64) list>([ 1L, -1L, -1L; 2L, -1L, -1L ], lineageOf upgraded)
    use more = frame [ reading 3L "eu" ]
    more.WriteIceberg upgraded
    Assert.Equal<(int64 * int64 * int64) list>([ 1L, 1L, 1L; 2L, 2L, 1L; 3L, 0L, 2L ], lineageOf upgraded)

type JsonText = { id: int; v: string }

[<Fact>]
let ``Format version 3 types: nanosecond timestamps, and JSON texts written as variants`` () =
    use dir = new TempDirectory("iceberg-fs-v3t-")
    let nanos = Path.Combine(dir.Path, "nanos")
    use raw = frame [ reading 1L "eu" ]
    use ns = raw.WithColumns([ pl.col("Ts").Cast(DataType.Datetime(TimeUnit.Nanoseconds)) |> pl.alias "Ts" ])
    ns.WriteIceberg(nanos, properties = Map [ "format-version", "3" ])
    Assert.Equal(3, (Iceberg.Detail nanos).FormatVersion)
    use back = DataFrame.ReadIceberg nanos
    Assert.Equal<Reading list>(ns.ToRecords<Reading>() |> List.ofSeq, back.ToRecords<Reading>() |> List.ofSeq)
    // A version 2 table refuses them, saying how to go on.
    let refused = Assert.Throws<IcebergException>(fun () -> ns.WriteIceberg(Path.Combine(dir.Path, "v2")))
    Assert.Contains("format-version 3", refused.Message)

    let variants = Path.Combine(dir.Path, "variants")
    let variant = DataType.Extension("arrow.parquet.variant", DataType.Struct [ { Name = "metadata"; DataType = DataType.Binary }; { Name = "value"; DataType = DataType.Binary } ])
    use schema = new PolarsSchema([ "id", DataType.Int32; "v", variant ])
    Iceberg.CreateTable(variants, schema, properties = Map [ "format-version", "3" ])
    use texts = DataFrame.ofRecords [ { id = 1; v = """{"b":1,"a":[true]}""" }; { id = 2; v = "2.5" } ]
    texts.WriteIceberg variants
    use read = DataFrame.ReadIceberg variants
    Assert.Equal(2L, read.Height)

type WithNote = { Id: int64; Region: string; Day: DateOnly; Ts: DateTime; Note: string option; Level: int }

[<Fact>]
let ``Column defaults: added with a column, changed and removed; rows lacking the column write the write default`` () =
    use dir = new TempDirectory("iceberg-fs-defaults-")
    let table = dir.Path
    use first = frame [ reading 1L "eu" ]
    first.WriteIceberg(table, properties = Map [ "format-version", "3" ])
    Iceberg.AddColumns(table, [ IcebergNewColumn("Note", DataType.String, defaultValue = box "n0")
                                IcebergNewColumn("Level", DataType.Int32, defaultValue = box 1, required = true) ])
    Iceberg.SetColumnDefault(table, "Note", box "n1")
    use second = frame [ reading 2L "us" ]
    second.WriteIceberg table
    Iceberg.AlterTable(table, [ IcebergChange.SetColumnDefault("Note", null) ])
    use third = frame [ reading 3L "eu" ]
    third.WriteIceberg table
    use read = DataFrame.ReadIceberg table
    let rows = read.ToRecords<WithNote>() |> Seq.sortBy _.Id |> Seq.map (fun r -> r.Id, r.Note, r.Level) |> List.ofSeq
    Assert.Equal<(int64 * string option * int) list>([ 1L, Some "n0", 1; 2L, Some "n1", 1; 3L, None, 1 ], rows)
    Assert.Equal("ALTER COLUMN Note SET DEFAULT n1", IcebergChange.SetColumnDefault("Note", box "n1").ToString())
    // A required column needs a default.
    let refused = Assert.Throws<IcebergException>(fun () -> Iceberg.AddColumns(table, [ IcebergNewColumn("Other", DataType.Int32, required = true) ]))
    Assert.Contains("is to be required, and has no default value", refused.Message)

[<Fact>]
let ``useCurrentSchema reads a tag in the table's current schema`` () =
    use dir = new TempDirectory("iceberg-fs-current-schema-")
    let table = dir.Path
    use first = frame [ reading 1L "eu"; reading 2L "us" ]
    first.WriteIceberg table
    Iceberg.CreateTag(table, "v1")
    Iceberg.RenameColumn(table, "Region", "Area")
    let columns (df: DataFrame) =
        use df = df
        df.Columns
    let was, now = [| "Id"; "Region"; "Day"; "Ts" |], [| "Id"; "Area"; "Day"; "Ts" |]
    Assert.Equal<string[]>(was, columns (DataFrame.ReadIceberg(table, reference = "v1")))
    Assert.Equal<string[]>(now, columns (DataFrame.ReadIceberg(table, reference = "v1", useCurrentSchema = true)))
    use lf = LazyFrame.ScanIcebergAsync(table, reference = "v1", useCurrentSchema = true).GetAwaiter().GetResult()
    use df = lf.Filter(pl.col "Area" .== pl.lit "us").Collect()
    Assert.Equal<string[]>(now, df.Columns)
    Assert.Equal(1L, df.Height)
