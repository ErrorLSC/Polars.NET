/// Operations on Delta tables through the managed kernel (Phase 3): delete, update, and the write-side checks they share.
module Polars.FSharp.Tests.SeseragiDeltaOperationTests

open System
open System.Collections.Generic
open System.IO
open System.Text.Json
open Xunit
open Polars.FSharp
open Polars.NET.Core.Delta
open Polars.NET.Core.Merging
open Kaminari.Seseragi.Lakehouse.Delta
open Kaminari.Seseragi.Lakehouse.Delta.Actions
open Kaminari.Seseragi.Lakehouse.Delta.Schema
open Kaminari.Seseragi.Lakehouse.Engine

let private withTable (name: string) (body: string -> unit) =
    let path = Path.Combine(Path.GetTempPath(), $"seseragi_ops_{name}_{Guid.NewGuid():N}")
    try
        body path
    finally
        if Directory.Exists path then Directory.Delete(path, true)

let private frame (ids: int list) (region: string) =
    DataFrame.create [|
        Series.create("id", ids)
        Series.create("region", ids |> List.map (fun _ -> region))
        Series.create("price", ids |> List.map (fun i -> float i * 1.5))
    |]

let private config (pairs: (string * string) list) =
    let d = Dictionary<string, string>()
    for k, v in pairs do d[k] <- v
    d :> IReadOnlyDictionary<string, string>

let private create (path: string) (df: DataFrame) (partitionBy: string[]) (properties: (string * string) list) =
    DeltaKernelWrite.Write(path, df.Lazy().CloneHandle(), KernelWriteMode.ErrorIfExists, partitionBy, configuration = config properties)
    |> ignore

let private append (path: string) (df: DataFrame) =
    DeltaKernelWrite.Write(path, df.Lazy().CloneHandle(), KernelWriteMode.Append) |> ignore

let private delete (path: string) (predicate: Expr) =
    DeltaKernelDelete.Delete(path, predicate.CloneHandle())

let private ids (path: string) =
    use df = (new LazyFrame(DeltaKernelScan.Scan path)).Collect().Sort(pl.col "id")
    df.["id"].ToArray<int>() |> List.ofArray

let private commitInfo (path: string) (version: int64) =
    let line =
        File.ReadLines(Path.Combine(path, "_delta_log", $"{version:D20}.json"))
        |> Seq.find (fun l -> l.StartsWith("{\"commitInfo\"", StringComparison.Ordinal))
    JsonDocument.Parse(line).RootElement.GetProperty("commitInfo").Clone()

let private metric (info: JsonElement) (name: string) =
    Int64.Parse(info.GetProperty("operationMetrics").GetProperty(name).GetString())

let private dvOn = [ (TableFeatures.EnableDeletionVectorsKey, "true" ) ]
let private cdfOn = [ (ChangeFeed.EnableKey, "true" ) ]

[<Fact>]
let ``Delete rewrites files on a table without deletion vectors`` () =
    withTable "delete_rewrite" (fun path ->
        use first = frame [ 1 .. 5 ] "east"
        use second = frame [ 6 .. 10 ] "west"
        create path first [||] []
        append path second

        let result = delete path (pl.col "id" .< pl.lit 3)

        Assert.Equal(Nullable 2L, result.Version)
        Assert.Equal(2L, result.DeletedRows)
        Assert.Equal(1, result.RewrittenFiles)
        Assert.Equal(0, result.DeletionVectorsAdded)
        Assert.Equal<int list>([ 3 .. 10 ], ids path)
        let info = commitInfo path 2L
        Assert.Equal("DELETE", info.GetProperty("operation").GetString())
        Assert.Equal(2L, metric info "numDeletedRows")
        Assert.Equal(3L, metric info "numCopiedRows")
        Assert.False(info.GetProperty("isBlindAppend").GetBoolean())
        let snapshot = Snapshot.Load(LocalFileSystem path)
        Assert.Equal(2, snapshot.Files.Count)
        Assert.All(snapshot.Files, fun f -> Assert.Null f.DeletionVector)

        // The current engine reads the result too.
        use viaEngine = LazyFrame.ScanDelta(path).Collect()
        Assert.Equal(8L, viaEngine.Height))

[<Fact>]
let ``Delete removes whole files without rewriting, and a miss commits nothing`` () =
    withTable "delete_whole" (fun path ->
        use first = frame [ 1 .. 5 ] "east"
        use second = frame [ 6 .. 10 ] "west"
        create path first [||] []
        append path second

        let miss = delete path (pl.col "id" .> pl.lit 100)
        Assert.False(miss.Version.HasValue)
        Assert.False(File.Exists(Path.Combine(path, "_delta_log", $"{2:D20}.json")))

        let result = delete path (pl.col "region" .== pl.lit "east")
        Assert.Equal(Nullable 2L, result.Version)
        Assert.Equal((5L, 1, 0, 0), (result.DeletedRows, result.RemovedFiles, result.AddedFiles, result.RewrittenFiles))
        Assert.Equal<int list>([ 6 .. 10 ], ids path)

        // No predicate: every row, by removing every file.
        let all = DeltaKernelDelete.Delete(path, null)
        Assert.Equal(5L, all.DeletedRows)
        Assert.Empty(Snapshot.Load(LocalFileSystem path).Files)
        Assert.Empty(ids path))

[<Fact>]
let ``Delete marks rows in deletion vectors, merging with earlier ones`` () =
    withTable "delete_dv" (fun path ->
        use df = frame [ 1 .. 10 ] "east"
        create path df [||] dvOn
        let fs = LocalFileSystem path
        let created = Snapshot.Load fs
        Assert.Contains(TableFeatures.DeletionVectors, created.Protocol.ReaderFeatures)
        Assert.Contains(TableFeatures.DeletionVectors, created.Protocol.WriterFeatures)
        let original = Assert.Single created.Files

        let r1 = delete path (pl.col "id" .< pl.lit 4)
        Assert.Equal((3L, 1, 0), (r1.DeletedRows, r1.DeletionVectorsAdded, r1.RewrittenFiles))
        let r2 = delete path ((pl.col "id" .> pl.lit 8) .|| (pl.col "id" .== pl.lit 2)) // 2 is already gone
        Assert.Equal(2L, r2.DeletedRows)
        Assert.Equal<int list>([ 4 .. 8 ], ids path)

        let file = Assert.Single(Snapshot.Load(fs).Files)
        Assert.Equal(original.Path, file.Path)
        Assert.Equal(5L, file.DeletionVector.Cardinality)
        use vector = DeletionVector.Read(fs, file.DeletionVector)
        let deleted = Array.zeroCreate<int64> (int vector.Cardinality)
        vector.Rows.CopyTo(System.Span<int64>(deleted))
        Assert.Equal<int64[]>([| 0L; 1L; 2L; 8L; 9L |], deleted)
        Assert.False(file.ParsedStats.TightBounds)
        Assert.Equal(Nullable 10L, file.ParsedStats.NumRecords)
        // The second delete removed the file with the first vector and added it back with the merged one.
        let info = commitInfo path 2L
        Assert.Equal(1L, metric info "numDeletionVectorsRemoved")
        Assert.Single(Directory.GetFiles(path, "deletion_vector_*.bin") |> Array.filter (fun f -> f.Contains(file.DeletionVector.FilePath()))) |> ignore

        // Deleting the remaining rows removes the file.
        let r3 = delete path (pl.col "id" .< pl.lit 100)
        Assert.Equal((5L, 1, 0), (r3.DeletedRows, r3.RemovedFiles, r3.DeletionVectorsAdded))
        Assert.Empty(Snapshot.Load(fs).Files))

[<Fact>]
let ``Delete rewriting a file that has a deletion vector keeps its deleted rows out`` () =
    withTable "delete_rewrite_dv" (fun path ->
        use df = frame [ 1 .. 10 ] "east"
        create path df [||] dvOn
        delete path (pl.col "id" .< pl.lit 4) |> ignore // rows 1-3 go into a deletion vector
        DeltaKernelAlter.SetTableProperties(path, config [ (TableFeatures.EnableDeletionVectorsKey, "false") ]) |> ignore

        // Now the file is rewritten: both its vector's rows and the new matches stay out.
        let result = delete path (pl.col "id" .> pl.lit 8)
        Assert.Equal((2L, 1, 0), (result.DeletedRows, result.RewrittenFiles, result.DeletionVectorsAdded))
        Assert.Equal<int list>([ 4 .. 8 ], ids path)
        Assert.Null(Assert.Single(Snapshot.Load(LocalFileSystem path).Files).DeletionVector))

[<Fact>]
let ``Delete keeps rows where the predicate is null`` () =
    withTable "delete_null" (fun path ->
        use df =
            DataFrame.create [|
                Series.create("id", [ 1; 2; 3 ])
                Series.create("v", [ Nullable 1; Nullable(); Nullable 3 ])
            |]
        create path df [||] []
        let result = delete path (pl.col "v" .> pl.lit 1)
        Assert.Equal(1L, result.DeletedRows)
        Assert.Equal<int list>([ 1; 2 ], ids path))

[<Theory>]
[<InlineData(false)>]
[<InlineData(true)>]
let ``Delete writes change data on a partitioned change feed table`` (withVectors: bool) =
    withTable "delete_cdf" (fun path ->
        use east = frame [ 1 .. 4 ] "east"
        use west = frame [ 5 .. 8 ] "west"
        use both = east.VStack west
        create path both [| "region" |] (cdfOn @ (if withVectors then dvOn else []))

        let result = delete path ((pl.col "id" .== pl.lit 2) .|| (pl.col "id" .>= pl.lit 7))
        Assert.Equal(3L, result.DeletedRows)
        Assert.Equal(2, result.ChangeFiles)
        Assert.Equal((if withVectors then 2 else 0), result.DeletionVectorsAdded)
        Assert.Equal<int list>([ 1; 3; 4; 5; 6 ], ids path)

        let snapshot = Snapshot.Load(LocalFileSystem path)
        Assert.All(Directory.GetFiles(Path.Combine(path, "_change_data"), "*.parquet", SearchOption.AllDirectories), fun f ->
            Assert.Contains("region=", f))

        use changes = (new LazyFrame(DeltaKernelScan.ReadChangeFeed(path, 1L))).Collect().Sort(pl.col "id")
        Assert.Equal(3L, changes.Height)
        Assert.Equal<int list>([ 2; 7; 8 ], changes.["id"].ToArray<int>() |> List.ofArray)
        Assert.Equal<string list>([ "east"; "west"; "west" ], changes.["region"].ToArray<string>() |> List.ofArray)
        Assert.All(changes.["_change_type"].ToArray<string>(), fun t -> Assert.Equal("delete", t))
        Assert.All(changes.["_commit_version"].ToArray<int64>(), fun v -> Assert.Equal(1L, v))
        ignore snapshot)

[<Fact>]
let ``Delete on an append-only table is refused`` () =
    withTable "delete_append_only" (fun path ->
        use df = frame [ 1; 2 ] "east"
        create path df [||] [ (TableFeatures.AppendOnlyKey, "true") ]
        let e = Assert.Throws<Kaminari.Seseragi.Lakehouse.Delta.DeltaProtocolException>(fun () -> delete path (pl.col "id" .== pl.lit 1) |> ignore)
        Assert.Contains("append-only", e.Message)
        Assert.Equal<int list>([ 1; 2 ], ids path))

[<Theory>]
[<InlineData(false)>]
[<InlineData(true)>]
let ``Writes reject nulls in NOT NULL columns, nested fields included`` (isPartitioned: bool) =
    withTable "not_null" (fun path ->
        // A table whose schema declares id NOT NULL and s.k NOT NULL inside a nullable struct.
        let schema =
            """{"type":"struct","fields":[{"name":"id","type":"integer","nullable":false,"metadata":{}},"""
            + """{"name":"s","type":{"type":"struct","fields":[{"name":"k","type":"string","nullable":false,"metadata":{}}]},"nullable":true,"metadata":{}}]}"""
        let fs = LocalFileSystem path
        let metadata = MetadataAction(Id = Guid.NewGuid().ToString(), SchemaString = schema, PartitionColumns = (if isPartitioned then [| "id" |] else [||]))
        Transaction.Create(fs, ProtocolAction(MinReaderVersion = 1, MinWriterVersion = 2), metadata).Commit() |> ignore

        let rows (ids: Nullable<int> list) (keys: string list) (structNull: bool list) =
            use df =
                DataFrame.create [|
                    Series.create("id", ids)
                    Series.create("k", keys)
                    Series.create("isNull", structNull)
                |]
            df.Select(
                [ pl.col "id"
                  pl.ifElse (pl.col "isNull") (pl.litNull ()) (pl.asStruct [ pl.col "k" ]) |> pl.alias "s" ])

        // A null struct may hold anything; a present struct needs k.
        use ok = rows [ Nullable 1; Nullable 2 ] [ "a"; null ] [ false; true ]
        append path ok
        use nullId = rows [ Nullable(); Nullable 3 ] [ "a"; "b" ] [ false; false ]
        let e1 = Assert.Throws<Kaminari.Seseragi.Lakehouse.Delta.DeltaNotNullViolationException>(fun () -> append path nullId)
        Assert.Contains("NOT NULL: id", e1.Message)
        Assert.Equal<string list>([ "id" ], List.ofSeq e1.Columns)
        use nullKey = rows [ Nullable 4 ] [ null ] [ false ]
        let e2 = Assert.Throws<Kaminari.Seseragi.Lakehouse.Delta.DeltaNotNullViolationException>(fun () -> append path nullKey)
        Assert.Equal<string list>([ "s.k" ], List.ofSeq e2.Columns)
        // One catch takes every row rule the table sets (CHECK constraints and NOT NULL columns), as Spark's one class does.
        Assert.IsAssignableFrom<Kaminari.Seseragi.Lakehouse.Delta.DeltaInvariantViolationException>(e2) |> ignore
        Assert.Equal(1L, Snapshot.Load(fs).Version))

// ---- update ----

let private update (path: string) (predicate: Expr option) (assignments: (string * Expr) list) =
    let pairs = assignments |> List.map (fun (c, e) -> System.ValueTuple.Create(c, e.CloneHandle()))
    DeltaKernelUpdate.Update(
        path,
        (match predicate with Some p -> p.CloneHandle() | None -> null),
        ResizeArray(pairs))

let private rowsOf (path: string) =
    use df = (new LazyFrame(DeltaKernelScan.Scan path)).Collect().Sort(pl.col "id")
    List.zip3 (df.["id"].ToArray<int>() |> List.ofArray) (df.["region"].ToArray<string>() |> List.ofArray) (df.["price"].ToArray<float>() |> List.ofArray)

[<Theory>]
[<InlineData(false)>]
[<InlineData(true)>]
let ``Update sets columns of matching rows, in place or through deletion vectors`` (withVectors: bool) =
    withTable "update" (fun path ->
        use df = frame [ 1 .. 6 ] "east"
        create path df [||] (if withVectors then dvOn else [])

        // price from the old row; a null-predicate row (none here) would be kept.
        let r = update path (Some(pl.col "id" .>= pl.lit 5)) [ "price", pl.col "price" * pl.lit 10.0; "region", pl.lit "west" ]

        Assert.Equal(Nullable 1L, r.Version)
        Assert.Equal(2L, r.UpdatedRows)
        if withVectors then
            Assert.Equal((1, 0, 0L), (r.DeletionVectorsAdded, r.RewrittenFiles, r.CopiedRows))
        else
            Assert.Equal((0, 1, 4L), (r.DeletionVectorsAdded, r.RewrittenFiles, r.CopiedRows))
        let expected =
            [ for i in 1 .. 6 -> if i >= 5 then (i, "west", float i * 15.0) else (i, "east", float i * 1.5) ]
        Assert.Equal<(int * string * float) list>(expected, rowsOf path)
        let info = commitInfo path 1L
        Assert.Equal("UPDATE", info.GetProperty("operation").GetString())
        Assert.Equal(2L, metric info "numUpdatedRows")

        // Files all of whose rows are updated are replaced, whether the table marks rows or not.
        let all = update path None [ "region", pl.lit "north" ]
        let files = if withVectors then 2 else 1
        Assert.Equal((6L, 0, files, 0L), (all.UpdatedRows, all.DeletionVectorsAdded, all.RewrittenFiles, all.CopiedRows))

        // No match: nothing committed.
        let miss = update path (Some(pl.col "id" .> pl.lit 100)) [ ("price", pl.lit 0.0) ]
        Assert.False(miss.Version.HasValue))

[<Fact>]
let ``Update moves rows between partitions and writes pre and post images`` () =
    withTable "update_cdf" (fun path ->
        use east = frame [ 1 .. 3 ] "east"
        use west = frame [ 4 .. 5 ] "west"
        use both = east.VStack west
        create path both [| "region" |] (cdfOn @ dvOn)

        let r = update path (Some((pl.col "id" .== pl.lit 2) .|| (pl.col "id" .== pl.lit 4))) [ ("region", pl.lit "north") ]
        Assert.Equal(2L, r.UpdatedRows)
        Assert.Equal<(int * string * float) list>(
            [ (1, "east", 1.5); (2, "north", 3.0); (3, "east", 4.5); (4, "north", 6.0); (5, "west", 7.5) ], rowsOf path)
        let snapshot = Snapshot.Load(LocalFileSystem path)
        Assert.Contains(snapshot.Files, fun f -> f.PartitionValues["region"] = "north")

        use changes = (new LazyFrame(DeltaKernelScan.ReadChangeFeed(path, 1L))).Collect().Sort([ pl.col "id"; pl.col "_change_type" ])
        let seen =
            List.zip3
                (changes.["id"].ToArray<int>() |> List.ofArray)
                (changes.["region"].ToArray<string>() |> List.ofArray)
                (changes.["_change_type"].ToArray<string>() |> List.ofArray)
        Assert.Equal<(int * string * string) list>(
            // sorted by id, then change type: postimage before preimage
            [ (2, "north", "update_postimage"); (2, "east", "update_preimage"); (4, "north", "update_postimage"); (4, "west", "update_preimage") ],
            seen))

[<Fact>]
let ``Update without a predicate sets every row; unknown columns and values that do not fit are refused`` () =
    withTable "update_all" (fun path ->
        use df = frame [ 1; 2; 3 ] "east"
        create path df [||] []
        let r = update path None [ ("price", pl.lit 1.0) ]
        Assert.Equal(3L, r.UpdatedRows)
        Assert.All(rowsOf path, fun (_, _, p) -> Assert.Equal(1.0, p))

        let unknown = Assert.Throws<Kaminari.Seseragi.Lakehouse.Delta.DeltaException>(fun () -> update path None [ ("nope", pl.lit 1) ] |> ignore)
        Assert.Contains("nope", unknown.Message)
        // Values that do not fit the column type fail instead of being changed.
        Assert.ThrowsAny<exn>(fun () -> update path None [ ("id", pl.lit "x") ] |> ignore) |> ignore
        Assert.Equal(1L, Snapshot.Load(LocalFileSystem path).Version))

// ---- merge ----

let private src (name: string) = pl.col (name + Polars.NET.Core.Merging.MergeJoin.SourceSuffix)

let private merge (path: string) (source: DataFrame) (keys: string list) (clauses: (MergeClauseKind * Expr) list) (canEvolve: bool) =
    let list = ResizeArray(clauses |> List.map (fun (k, c) -> new MergeClause(k, c.CloneHandle())))
    DeltaKernelMerge.Merge(path, source.Lazy().CloneHandle(), Array.ofList keys, list, canEvolve)

let private products (ids: int list) (prices: float list) (categories: string list) =
    DataFrame.create [|
        Series.create("id", ids)
        Series.create("price", prices)
        Series.create("category", categories)
    |]

let private productRows (path: string) =
    use df = (new LazyFrame(DeltaKernelScan.Scan path)).Collect().Sort(pl.col "id")
    List.zip3 (df.["id"].ToArray<int>() |> List.ofArray) (df.["price"].ToArray<float>() |> List.ofArray) (df.["category"].ToArray<string>() |> List.ofArray)

[<Theory>]
[<InlineData(false)>]
[<InlineData(true)>]
let ``Merge without clauses upserts`` (withVectors: bool) =
    withTable "merge_upsert" (fun path ->
        use target = products [ 1; 2; 3 ] [ 10.0; 20.0; 30.0 ] [ "a"; "a"; "b" ]
        create path target [||] (if withVectors then dvOn else [])
        use source = products [ 2; 4 ] [ 25.0; 40.0 ] [ "a"; "c" ]

        let r = merge path source [ "id" ] [] false

        Assert.Equal((1L, 1L, 0L), (r.InsertedRows, r.UpdatedRows, r.DeletedRows))
        Assert.Equal((if withVectors then 0L else 2L), r.CopiedRows)
        Assert.Equal<(int * float * string) list>(
            [ (1, 10.0, "a"); (2, 25.0, "a"); (3, 30.0, "b"); (4, 40.0, "c") ], productRows path)
        let info = commitInfo path r.Version.Value
        Assert.Equal("MERGE", info.GetProperty("operation").GetString())
        Assert.Equal(1L, metric info "numTargetRowsInserted")
        Assert.Equal(1L, metric info "numTargetRowsUpdated")
        Assert.Equal(2L, metric info "numSourceRows")
        if not withVectors then
            use viaEngine = LazyFrame.ScanDelta(path).Collect()
            Assert.Equal(4L, viaEngine.Height))

[<Theory>]
[<InlineData(false)>]
[<InlineData(true)>]
let ``Merge takes the first clause that holds, and not-matched-by-source sees the whole table`` (withVectors: bool) =
    withTable "merge_ordered" (fun path ->
        // Two files: ids 1..4 and, far from the source's keys, ids 100..101.
        use first = products [ 1; 2; 3; 4 ] [ 10.0; 20.0; 30.0; 100.0 ] [ "regular"; "seasonal"; "regular"; "regular" ]
        create path first [||] (if withVectors then dvOn else [])
        use far = products [ 100; 101 ] [ 1.0; 2.0 ] [ "seasonal"; "regular" ]
        append path far

        use source =
            DataFrame.create [|
                Series.create("id", [ 1; 3; 4; 5; 6 ])
                Series.create("price", [ 5.0; 35.0; 120.0; -1.0; 50.0 ])
                Series.create("category", [ "regular"; "regular"; "regular"; "new"; "new" ])
                Series.create("discontinued", [ true; false; false; false; false ])
            |]
        let clauses =
            [ MergeClauseKind.MatchedDelete, src "discontinued"
              MergeClauseKind.MatchedUpdate, src "price" .> pl.col "price"
              MergeClauseKind.NotMatchedInsert, src "price" .> pl.lit 0.0
              MergeClauseKind.NotMatchedBySourceDelete, pl.col "category" .== pl.lit "seasonal" ]
        // discontinued is not a table column: the clauses read it, the rows written pass it over (as Spark's).
        let r = merge path source [ "id" ] clauses false
        Assert.DoesNotContain("discontinued", Snapshot.Load(LocalFileSystem path).Schema.Fields |> Seq.map (fun f -> f.Name))

        // 1: deleted (first clause). 2: seasonal, not in source: deleted. 3: 35 > 30, updated. 4: 120 > 100, updated.
        // 5: price -1, not inserted. 6: inserted. 100: seasonal in a file outside the source's keys: deleted. 101 stays.
        Assert.Equal<(int * float * string) list>(
            [ (3, 35.0, "regular"); (4, 120.0, "regular"); (6, 50.0, "new"); (101, 2.0, "regular") ], productRows path)
        Assert.Equal((1L, 2L, 3L), (r.InsertedRows, r.UpdatedRows, r.DeletedRows)))

[<Fact>]
let ``Merge keys: null keys match nothing, and a target row matched twice is an error`` () =
    withTable "merge_keys" (fun path ->
        use target = products [ 1; 2 ] [ 10.0; 20.0 ] [ "a"; "a" ]
        create path target [||] []

        use withNull =
            DataFrame.create [|
                Series.create("id", [ Nullable 1; Nullable() ])
                Series.create("price", [ 11.0; 99.0 ])
                Series.create("category", [ "a"; "z" ])
            |]
        let r = merge path withNull [ "id" ] [] false
        Assert.Equal((1L, 1L), (r.InsertedRows, r.UpdatedRows))
        use all = (new LazyFrame(DeltaKernelScan.Scan path)).Collect()
        Assert.Equal(3L, all.Height)

        use twice = products [ 1; 1 ] [ 21.0; 22.0 ] [ "a"; "a" ]
        let e = Assert.Throws<Kaminari.Seseragi.Lakehouse.Delta.DeltaException>(fun () -> merge path twice [ "id" ] [] false |> ignore)
        Assert.Contains("matched a target row (id=1) with 2 source rows, more than one source row", e.Message)
        // A merge key the table or the source lacks.
        let missing = Assert.Throws<Kaminari.Seseragi.Lakehouse.Delta.DeltaException>(fun () -> merge path twice [ "nope" ] [] false |> ignore)
        Assert.Contains("The merge key 'nope' is not a column of the table", missing.Message)

        // Duplicate keys among rows that only insert are fine.
        use newTwice = products [ 7; 7 ] [ 1.0; 2.0 ] [ "n"; "n" ]
        let r2 = merge path newTwice [ "id" ] [] false
        Assert.Equal(2L, r2.InsertedRows))

[<Fact>]
let ``Merge evolves the schema, and keeps target values of columns the source lacks`` () =
    withTable "merge_evolve" (fun path ->
        use target = products [ 1; 2 ] [ 10.0; 20.0 ] [ "a"; "b" ]
        create path target [||] []

        // No category: an update keeps it, an insert has none. A new column: added with evolution.
        use source =
            DataFrame.create [|
                Series.create("id", [ 2; 3 ])
                Series.create("price", [ 25.0; 30.0 ])
                Series.create("stock", [ 5L; 6L ])
            |]
        // Without evolution a source lacking category is refused (as Spark's UPDATE SET * / INSERT *); with it, stock is added.
        let refused = Assert.Throws<DeltaException>(fun () -> merge path source [ "id" ] [] false |> ignore)
        Assert.Contains("lacks the table's column 'category'", refused.Message)
        Assert.Equal<string list>([ "id"; "price"; "category" ], Snapshot.Load(LocalFileSystem path).Schema.Fields |> Seq.map (fun f -> f.Name) |> List.ofSeq)
        let r = merge path source [ "id" ] [] true

        Assert.True(r.SchemaEvolved)
        let snapshot = Snapshot.Load(LocalFileSystem path)
        Assert.Equal<string list>([ "id"; "price"; "category"; "stock" ], snapshot.Schema.Fields |> Seq.map (fun f -> f.Name) |> List.ofSeq)
        use df = (new LazyFrame(DeltaKernelScan.Scan path)).Collect().Sort(pl.col "id")
        Assert.Equal<string list>([ "a"; "b"; null ], df.["category"].ToArray<string>() |> List.ofArray)
        Assert.Equal<Nullable<int64> list>([ Nullable(); Nullable 5L; Nullable 6L ], df.["stock"].ToArray<Nullable<int64>>() |> List.ofArray))

[<Fact>]
let ``Merge into a partitioned change feed table writes every change type`` () =
    withTable "merge_cdf" (fun path ->
        use target = products [ 1; 2; 3 ] [ 10.0; 20.0; 30.0 ] [ "a"; "a"; "b" ]
        create path target [| "category" |] (cdfOn @ dvOn)

        use source = products [ 1; 2; 9 ] [ 0.0; 21.0; 90.0 ] [ "a"; "b"; "c" ]
        let clauses =
            [ MergeClauseKind.MatchedDelete, src "price" .== pl.lit 0.0
              MergeClauseKind.MatchedUpdate, pl.lit true
              MergeClauseKind.NotMatchedInsert, pl.lit true ]
        let r = merge path source [ "id" ] clauses false
        Assert.Equal((1L, 1L, 1L), (r.InsertedRows, r.UpdatedRows, r.DeletedRows))
        Assert.Equal<(int * float * string) list>([ (2, 21.0, "b"); (3, 30.0, "b"); (9, 90.0, "c") ], productRows path)

        use changes = (new LazyFrame(DeltaKernelScan.ReadChangeFeed(path, 1L))).Collect().Sort([ pl.col "id"; pl.col "_change_type" ])
        let seen =
            List.zip3
                (changes.["id"].ToArray<int>() |> List.ofArray)
                (changes.["category"].ToArray<string>() |> List.ofArray)
                (changes.["_change_type"].ToArray<string>() |> List.ofArray)
        Assert.Equal<(int * string * string) list>(
            [ (1, "a", "delete"); (2, "b", "update_postimage"); (2, "a", "update_preimage"); (9, "c", "insert") ], seen))

[<Fact>]
let ``Merge into an empty table inserts`` () =
    withTable "merge_empty" (fun path ->
        use target = products [ 1 ] [ 1.0 ] [ "a" ]
        create path target [||] []
        DeltaKernelDelete.Delete(path, null) |> ignore
        use source = products [ 5; 6 ] [ 5.0; 6.0 ] [ "x"; "y" ]
        let r = merge path source [ "id" ] [] false
        Assert.Equal(2L, r.InsertedRows)
        Assert.Equal<(int * float * string) list>([ (5, 5.0, "x"); (6, 6.0, "y") ], productRows path))

// ---- optimize ----

let private optimize (path: string) (target: int64) (filters: (string * string) list) (zOrder: string list) =
    let f =
        if filters.IsEmpty then null
        else
            let d = Dictionary<string, string>()
            for k, v in filters do d[k] <- v
            d :> IReadOnlyDictionary<string, string>
    DeltaKernelOptimize.Optimize(path, target, f, (if zOrder.IsEmpty then null else Array.ofList zOrder))

let private logActions (path: string) (version: int64) (kind: string) =
    File.ReadLines(Path.Combine(path, "_delta_log", $"{version:D20}.json"))
    |> Seq.filter (fun l -> l.StartsWith($"{{\"{kind}\"", StringComparison.Ordinal))
    |> Seq.map (fun l -> JsonDocument.Parse(l).RootElement.GetProperty(kind).Clone())
    |> List.ofSeq

[<Fact>]
let ``Optimize compacts small files into one, as rows rearranged, and then has nothing to do`` () =
    withTable "optimize_compact" (fun path ->
        use first = frame [ 1; 2 ] "east"
        create path first [||] []
        for i in 3 .. 6 do
            use more = frame [ i ] "east"
            append path more
        Assert.Equal(5, Snapshot.Load(LocalFileSystem path).Files.Count)

        let r = optimize path (128L * 1024L * 1024L) [] []

        Assert.Equal((5, 1), (r.RemovedFiles, r.AddedFiles))
        Assert.Equal<int list>([ 1 .. 6 ], ids path)
        Assert.Single(Snapshot.Load(LocalFileSystem path).Files) |> ignore
        let v = r.Version.Value
        Assert.All(logActions path v "add", fun a -> Assert.False(a.GetProperty("dataChange").GetBoolean()))
        Assert.All(logActions path v "remove", fun a -> Assert.False(a.GetProperty("dataChange").GetBoolean()))
        let info = commitInfo path v
        Assert.Equal("OPTIMIZE", info.GetProperty("operation").GetString())
        Assert.Equal(5L, metric info "numRemovedFiles")

        Assert.False((optimize path (128L * 1024L * 1024L) [] []).Version.HasValue)
        use viaEngine = LazyFrame.ScanDelta(path).Collect()
        Assert.Equal(6L, viaEngine.Height))

[<Fact>]
let ``Optimize drops rows deleted through deletion vectors, only in the chosen partitions`` () =
    withTable "optimize_dv" (fun path ->
        use east = frame [ 1 .. 4 ] "east"
        use west = frame [ 5 .. 8 ] "west"
        use both = east.VStack west
        create path both [| "region" |] (dvOn @ cdfOn)
        delete path ((pl.col "id" .== pl.lit 2) .|| (pl.col "id" .== pl.lit 6)) |> ignore
        let before = Snapshot.Load(LocalFileSystem path)
        Assert.Equal(2, before.Files |> Seq.filter (fun f -> not (isNull f.DeletionVector)) |> Seq.length)

        let r = optimize path (128L * 1024L * 1024L) [ ("region", "east") ] []

        Assert.Equal((1, 1, 1), (r.RemovedFiles, r.AddedFiles, r.DeletionVectorsRemoved))
        let after = Snapshot.Load(LocalFileSystem path)
        let byRegion region = after.Files |> Seq.find (fun f -> f.PartitionValues["region"] = region)
        Assert.Null((byRegion "east").DeletionVector)
        Assert.NotNull((byRegion "west").DeletionVector)
        Assert.Equal(Nullable 3L, (byRegion "east").ParsedStats.NumRecords)
        Assert.Equal<int list>([ 1; 3; 4; 5; 7; 8 ], ids path)

        // Nothing changed for the change data feed.
        use changes = (new LazyFrame(DeltaKernelScan.ReadChangeFeed(path, r.Version.Value))).Collect()
        Assert.Equal(0L, changes.Height))

/// A 16 x 16 grid (x, y in 0 .. 15), written in x order: a file of it spans every y.
let private grid () =
    let points = [ for x in 0 .. 15 do for y in 0 .. 15 -> (x, y) ]
    DataFrame.create [|
        Series.create("id", points |> List.mapi (fun i _ -> i))
        Series.create("x", points |> List.map fst)
        Series.create("y", points |> List.map snd)
    |]

/// A grid point's Z-order key as the kernel makes it: 16 values make 16 ranges (4 bits; the range id is the value), x first.
let private gridZ (x: int) (y: int) =
    let mutable key = 0
    for b in 3 .. -1 .. 0 do
        key <- (key <<< 2) ||| (((x >>> b) &&& 1) <<< 1) ||| ((y >>> b) &&& 1)
    key

/// A data file's values of a column, in the file's order.
let private fileColumn (path: string) (f: AddAction) (column: string) =
    use df = DataFrame.ReadParquet(Path.Combine(path, f.DecodedPath))
    df.[column].ToArray<int>()

let private totalBytes (path: string) = Snapshot.Load(LocalFileSystem path).Files |> Seq.sumBy (fun f -> f.Size)

/// The live files' grid keys, file by file in key order: each file's keys in its rows' order.
let private gridKeysByFile (path: string) =
    Snapshot.Load(LocalFileSystem path).Files
    |> Seq.map (fun f -> Array.map2 gridZ (fileColumn path f "x") (fileColumn path f "y"))
    |> Seq.sortBy Array.head
    |> List.ofSeq

/// Rows sorted along the curve within every file, and the files one after another along it.
let private assertAlongTheCurve (byFile: int[] list) =
    for keys in byFile do
        Assert.True(Array.pairwise keys |> Array.forall (fun (a, b) -> a <= b), $"keys out of order: %A{keys}")
    for a, b in List.pairwise byFile do
        Assert.True(Array.last a < Array.head b, "files overlap along the curve")

[<Fact>]
let ``Optimize Z-orders rows so files cluster on every column`` () =
    withTable "optimize_zorder" (fun path ->
        use g = grid ()
        create path g [||] []
        let total = totalBytes path

        // Spark's number of files: max(1, ⌊bytes / target⌋).
        let r = optimize path (total / 4L) [] [ "x"; "y" ]

        Assert.Equal(4, r.AddedFiles)
        use df = (new LazyFrame(DeltaKernelScan.Scan path)).Collect()
        Assert.Equal(256L, df.Height)
        let span (f: AddAction) (column: string) =
            let ok1, lo = f.ParsedStats.TryGetMin(ReadOnlySpan<string>([| column |]))
            let ok2, hi = f.ParsedStats.TryGetMax(ReadOnlySpan<string>([| column |]))
            Assert.True(ok1 && ok2)
            int hi - int lo
        let files = Snapshot.Load(LocalFileSystem path).Files
        // Each output file is a block of the grid, narrow in both x and y.
        Assert.All(files, fun f ->
            let sx, sy = span f "x", span f "y"
            Assert.True(sx < 15 && sy < 15, $"x span {sx}, y span {sy}"))
        // Rows are sorted along the curve within each file (Spark's sortWithinFiles), so row groups and pages skip too.
        assertAlongTheCurve (gridKeysByFile path)
        let info = commitInfo path r.Version.Value
        Assert.Equal("[\"x\",\"y\"]", info.GetProperty("operationParameters").GetProperty("zOrderBy").GetString())

        // 1.6 times the target makes one file, as in Spark: still sorted along the curve.
        let again = optimize path (totalBytes path * 5L / 8L) [] [ "x"; "y" ]
        Assert.Equal(1, again.AddedFiles)
        assertAlongTheCurve (gridKeysByFile path)

        Assert.Throws<Kaminari.Seseragi.Lakehouse.Delta.DeltaException>(fun () -> optimize path 1000L [] [ "nope" ] |> ignore) |> ignore)

[<Fact>]
let ``Z-ordering by a column of two values next to one of a thousand clusters both`` () =
    withTable "optimize_zorder_balance" (fun path ->
        // Unscaled, the flag's one bit would come last in every key and each file would hold both of its values.
        use df =
            DataFrame.create [|
                Series.create("n", [ 0 .. 999 ])
                Series.create("flag", [ for i in 0 .. 999 -> i % 2 ])
            |]
        create path df [||] []

        let r = optimize path (totalBytes path / 4L) [] [ "n"; "flag" ]

        Assert.Equal(4, r.AddedFiles)
        for f in Snapshot.Load(LocalFileSystem path).Files do
            let n, flag = fileColumn path f "n", fileColumn path f "flag"
            Assert.Equal(250, n.Length)
            Assert.Single(Array.distinct flag) |> ignore
            Assert.True(Array.max n - Array.min n < 500, $"n spans {Array.min n} .. {Array.max n}"))

[<Fact>]
let ``Z-ordering takes any number of columns of every orderable type, nulls included, and keeps every row`` () =
    withTable "optimize_zorder_types" (fun path ->
        let rows = [ 0 .. 199 ]
        let maybe f i = if i % 13 = 0 then None else Some(f i)
        use df =
            DataFrame.create [|
                Series.create("id", rows)
                Series.create("s", rows |> List.map (maybe (fun i -> $"v{(i * 37) % 101}")))
                Series.create("f", rows |> List.map (maybe (fun i -> float ((i * 53) % 97) / 3.0)))
                Series.create("b", rows |> List.map (fun i -> i % 3 = 0))
                Series.create("day", rows |> List.map (fun i -> DateOnly(2024, 1, 1).AddDays((i * 7) % 60)))
                Series.create("at", rows |> List.map (maybe (fun i -> DateTime(2024, 5, 6).AddMinutes(float ((i * 11) % 500)))))
                Series.create("dec", rows |> List.map (fun i -> decimal ((i * 29) % 83) * 0.25m - 3m))
                Series.create("big", rows |> List.map (fun i -> int64 ((i * 17) % 199) - 100L))
            |]
        create path df [||] []
        let columns = [ "s"; "f"; "b"; "day"; "at"; "dec"; "big" ]
        use before = (new LazyFrame(DeltaKernelScan.Scan path)).Collect().Sort(pl.col "id")

        optimize path (totalBytes path / 2L) [] columns |> ignore

        use after = (new LazyFrame(DeltaKernelScan.Scan path)).Collect().Sort(pl.col "id")
        Assert.True(before.Equals(after), "the rows changed")

        // More columns than one 128-bit key holds (and than the 63 the kernel once took): 70 of them.
        use wide =
            DataFrame.create [|
                yield Series.create("id", [ 0 .. 99 ])
                for c in 0 .. 69 do yield Series.create($"c{c}", [ for i in 0 .. 99 -> (i * (c + 3)) % 17 ]) |]
        let widePath = path + "_wide"
        try
            create widePath wide [||] []
            let r = optimize widePath (totalBytes widePath / 2L) [] [ for c in 0 .. 69 -> $"c{c}" ]
            Assert.Equal(2, r.AddedFiles)
            use back = (new LazyFrame(DeltaKernelScan.Scan widePath)).Collect().Sort(pl.col "id")
            Assert.True(wide.Equals(back), "the rows changed")
        finally
            if Directory.Exists widePath then Directory.Delete(widePath, true))

[<Fact>]
let ``Z-ordering a partitioned table orders and cuts each partition on its own`` () =
    withTable "optimize_zorder_partitions" (fun path ->
        use g = grid ()
        use east = g.WithColumns([ pl.lit("east").Alias("region") ])
        use west = g.WithColumns([ pl.lit("west").Alias("region") ])
        use both = east.VStack west
        create path both [| "region" |] []

        // Half the smaller partition's bytes: two files each (the partitions are of about the same size).
        let smaller = Snapshot.Load(LocalFileSystem path).Files |> Seq.map (fun f -> f.Size) |> Seq.min
        let r = optimize path (smaller / 2L) [] [ "x"; "y" ]

        Assert.Equal(4, r.AddedFiles)
        let files = Snapshot.Load(LocalFileSystem path).Files
        for region in [ "east"; "west" ] do
            let mine = files |> Seq.filter (fun f -> f.PartitionValues["region"] = region) |> List.ofSeq
            Assert.Equal(2, mine.Length)
            mine
            |> List.map (fun f -> Array.map2 gridZ (fileColumn path f "x") (fileColumn path f "y"))
            |> List.sortBy Array.head
            |> assertAlongTheCurve
            Assert.Equal(256, mine |> List.sumBy (fun f -> (fileColumn path f "x").Length)))

/// Drops the row counts (and every other statistic) of a commit's added files, as writers that record none leave them.
let private dropStats (path: string) (version: int64) =
    let file = Path.Combine(path, "_delta_log", $"{version:D20}.json")
    let lines =
        File.ReadAllLines file
        |> Array.map (fun line ->
            let node = System.Text.Json.Nodes.JsonNode.Parse(line)
            match node["add"] with
            | null -> line
            | add ->
                add.AsObject().Remove("stats") |> ignore
                node.ToJsonString())
    File.WriteAllLines(file, lines)

[<Fact>]
let ``Z-ordering and clustering count the rows of files without statistics`` () =
    withTable "optimize_nostats" (fun path ->
        use g = grid ()
        create path g [||] []
        dropStats path 0L
        Assert.Null(Snapshot.Load(LocalFileSystem path).Files[0].ParsedStats)

        let r = optimize path (totalBytes path / 2L) [] [ "x"; "y" ]

        Assert.Equal(2, r.AddedFiles)
        assertAlongTheCurve (gridKeysByFile path))
    withTable "cluster_nostats" (fun path ->
        Delta.CreateTable(path, new PolarsSchema([ "id", DataType.Int32; "x", DataType.Int32; "y", DataType.Int32 ]), clusterBy = [ "x"; "y" ])
        use g = grid ()
        append path g
        dropStats path 1L

        // Without the counts, the sample took every row and the files held a row each.
        let r = DeltaKernelOptimize.Optimize(path, totalBytes path / 2L)

        Assert.InRange(r.AddedFiles, 2, 4)
        use df = (new LazyFrame(DeltaKernelScan.Scan path)).Collect()
        Assert.Equal(256L, df.Height))

[<Fact>]
let ``Z-ordering a partition whose only file holds no row writes nothing for it`` () =
    withTable "optimize_zorder_empty" (fun path ->
        use g = grid ()
        use east = g.WithColumns([ pl.lit("east").Alias("region") ])
        create path east [| "region" |] []
        let eastBytes = totalBytes path
        // A writer that leaves a file without rows (the kernel removes a file whose rows are all deleted).
        use empty = g.Head(0).WithColumns([ pl.lit("west").Alias("region") ]).Drop("region")
        Directory.CreateDirectory(Path.Combine(path, "region=west")) |> ignore
        empty.WriteParquet(Path.Combine(path, "region=west", "empty.parquet")) |> ignore
        let size = FileInfo(Path.Combine(path, "region=west", "empty.parquet")).Length
        File.WriteAllLines(
            Path.Combine(path, "_delta_log", $"{1:D20}.json"),
            [| $"{{\"add\":{{\"path\":\"region=west/empty.parquet\",\"partitionValues\":{{\"region\":\"west\"}},\"size\":{size},\"modificationTime\":1,\"dataChange\":true,\"stats\":\"{{\\\"numRecords\\\":0}}\"}}}}" |])

        let r = optimize path (eastBytes / 2L) [] [ "x"; "y" ]

        // East is cut in two along the curve; west has nothing to write, and its empty file is replaced by none.
        let files = Snapshot.Load(LocalFileSystem path).Files
        Assert.Equal(2, r.AddedFiles)
        Assert.All(files, fun f -> Assert.Equal("east", f.PartitionValues["region"]))
        use df = (new LazyFrame(DeltaKernelScan.Scan path)).Collect()
        Assert.Equal(256L, df.Height))

[<Fact>]
let ``Clustering makes Spark's number of files, rounded down`` () =
    withTable "cluster_files" (fun path ->
        Delta.CreateTable(path, new PolarsSchema([ "id", DataType.Int32; "x", DataType.Int32; "y", DataType.Int32 ]), clusterBy = [ "x"; "y" ])
        use g = grid ()
        append path g

        // 1.6 times the target: one file, as Spark's max(1, ⌊bytes / target⌋).
        let r = DeltaKernelOptimize.Optimize(path, totalBytes path * 5L / 8L)

        Assert.Equal(1, r.AddedFiles))

[<Fact>]
let ``Clustering writes each bucket as one file, leaving no sliver`` () =
    withTable "cluster_slivers" (fun path ->
        Delta.CreateTable(path, new PolarsSchema([ "id", DataType.Int32; "x", DataType.Int32; "y", DataType.Int32 ]), clusterBy = [ "x"; "y" ])
        let points = [ for x in 0 .. 63 do for y in 0 .. 63 -> (x, y) ]
        use g =
            DataFrame.create [|
                Series.create("id", points |> List.mapi (fun i _ -> i))
                Series.create("x", points |> List.map fst)
                Series.create("y", points |> List.map snd)
            |]
        append path g

        // 16 buckets of about 256 rows: the noise byte puts each boundary's cell on either side, so a bucket may hold a
        // row over its share, which used to be cut off into a file of its own.
        let r = DeltaKernelOptimize.Optimize(path, totalBytes path / 16L)

        Assert.Equal(16, r.AddedFiles)
        let rows = Snapshot.Load(LocalFileSystem path).Files |> Seq.map (fun f -> f.ParsedStats.NumRecords.Value) |> List.ofSeq
        Assert.All(rows, fun n -> Assert.InRange(n, 200L, 312L))
        Assert.Equal(4096L, List.sum rows))

// ---- vacuum ----

[<Fact>]
let ``Vacuum deletes replaced and orphan files on disk, and the table reads the same`` () =
    withTable "vacuum" (fun path ->
        use east = frame [ 1 .. 4 ] "east"
        use west = frame [ 5 .. 8 ] "west"
        use both = east.VStack west
        create path both [| "region" |] dvOn
        delete path (pl.col "id" .== pl.lit 2) |> ignore          // a deletion vector
        optimize path (128L * 1024L * 1024L) [] [] |> ignore       // replaces the east file and drops its vector
        File.WriteAllText(Path.Combine(path, "region=west", "orphan.parquet"), "never committed")
        File.SetLastWriteTimeUtc(Path.Combine(path, "region=west", "orphan.parquet"), DateTime.UtcNow.AddDays(-30.0))
        delete path (pl.col "region" .== pl.lit "west") |> ignore   // the whole west file goes: its directory empties
        Directory.CreateDirectory(Path.Combine(path, "region=north", "nested")) |> ignore
        Directory.CreateDirectory(Path.Combine(path, ".staging")) |> ignore
        let before = Directory.GetFiles(path, "*", SearchOption.AllDirectories) |> Array.filter (fun f -> not (f.Contains "_delta_log"))

        // Removed moments ago: within the default 7 days only the month-old orphan would go (a full vacuum, the
        // default, lists it; a lite one reads only the log), and a shorter retention needs the check off.
        Assert.Equal<string seq>([ "region=west/orphan.parquet" ], (DeltaKernelVacuum.Vacuum(path, dryRun = true)).Files)
        Assert.Empty((DeltaKernelVacuum.Vacuum(path, full = false)).Files)
        Assert.Throws<Kaminari.Seseragi.Lakehouse.Delta.DeltaException>(fun () -> DeltaKernelVacuum.Vacuum(path, 0.0) |> ignore) |> ignore

        let dry = DeltaKernelVacuum.Vacuum(path, 0.0, enforceRetention = false, dryRun = true, full = true)
        let r = DeltaKernelVacuum.Vacuum(path, 0.0, enforceRetention = false, full = true)

        Assert.Equal<string seq>(dry.Files, r.Files)
        // The old east file, its deletion vector file, the west file and the orphan.
        Assert.Equal(4, r.Files.Count)
        Assert.Contains("region=west/orphan.parquet", r.Files)
        Assert.Contains(r.Files, fun f -> f.StartsWith("deletion_vector_", StringComparison.Ordinal))
        let after = Directory.GetFiles(path, "*", SearchOption.AllDirectories) |> Array.filter (fun f -> not (f.Contains "_delta_log"))
        Assert.Equal(before.Length - 4, after.Length)
        Assert.Equal<int list>([ 1; 3; 4 ], ids path)
        // As Spark: directories left without files go, hidden ones stay.
        Assert.Equal(3, r.Directories)
        Assert.False(Directory.Exists(Path.Combine(path, "region=west")))
        Assert.False(Directory.Exists(Path.Combine(path, "region=north")))
        Assert.True(Directory.Exists(Path.Combine(path, ".staging")))
        Assert.True(Directory.Exists(Path.Combine(path, "region=east")))
        Assert.Equal(3L, metric (commitInfo path (Snapshot.Load(LocalFileSystem path)).Version) "numVacuumedDirectories")
        let history = Snapshot.Load(LocalFileSystem path)
        Assert.Equal("VACUUM END", (commitInfo path history.Version).GetProperty("operation").GetString()))

// ---- restore and history ----

[<Fact>]
let ``Restore brings back an earlier version, by version or by time, and history lists every operation`` () =
    withTable "restore" (fun path ->
        use df = frame [ 1 .. 6 ] "east"
        create path df [||] dvOn                                                                   // v0
        delete path (pl.col "id" .< pl.lit 3) |> ignore                                            // v1
        update path (Some(pl.col "id" .== pl.lit 6)) [ ("price", pl.lit 0.0) ] |> ignore             // v2
        use source = frame [ 6; 7 ] "west"
        merge path source [ "id" ] [] false |> ignore                                              // v3
        let v1Time = (DeltaKernelHistory.Read(path) |> Seq.find (fun e -> e.Version = 1L)).Timestamp

        let r = DeltaKernelHistory.Restore(path, version = Nullable 1L)

        Assert.Equal(Nullable 4L, r.Version)
        Assert.Equal<int list>([ 3 .. 6 ], ids path)
        use atOne = (new LazyFrame(DeltaKernelScan.Scan(path, Nullable 1L))).Collect().Sort(pl.col "id")
        use now = (new LazyFrame(DeltaKernelScan.Scan path)).Collect().Sort(pl.col "id")
        Assert.True(now.Equals(atOne))

        // By time: back to v0, all six rows; restoring to where the table already is commits nothing.
        let r0 = DeltaKernelHistory.Restore(path, timestamp = Nullable(v1Time.AddMilliseconds(-1.0)))
        Assert.Equal<int list>([ 1 .. 6 ], ids path)
        Assert.False((DeltaKernelHistory.Restore(path, version = Nullable 0L)).Version.HasValue)

        let history = DeltaKernelHistory.Read(path)
        Assert.Equal<int64 list>([ 5L; 4L; 3L; 2L; 1L; 0L ], history |> Seq.map (fun e -> e.Version) |> List.ofSeq)
        Assert.Equal<string list>(
            [ "RESTORE"; "RESTORE"; "MERGE"; "UPDATE"; "DELETE"; "WRITE" ],
            history |> Seq.map (fun e -> e.CommitInfo.Operation) |> List.ofSeq)
        Assert.Equal(r0.Version, Nullable 5L)

        // The JSON the public history reads: one object per commit, version and time set by the log.
        use doc = JsonDocument.Parse(DeltaKernelHistory.ToJson(DeltaKernelHistory.Read(path, 2)))
        let rows = doc.RootElement.EnumerateArray() |> List.ofSeq
        Assert.Equal(2, rows.Length)
        Assert.Equal(5L, rows[0].GetProperty("version").GetInt64())
        Assert.Equal("0", rows[0].GetProperty("operationParameters").GetProperty("version").GetString())
        Assert.True(rows[0].GetProperty("operationMetrics").TryGetProperty("numRestoredFiles") |> fst))

// ---- failed operations ----

[<Fact>]
let ``A failed operation deletes the files it wrote`` () =
    withTable "failed_write" (fun path ->
        // id NOT NULL, deletion vectors on.
        let schema = """{"type":"struct","fields":[{"name":"id","type":"integer","nullable":false,"metadata":{}},{"name":"v","type":"integer","nullable":true,"metadata":{}}]}"""
        let fs = LocalFileSystem path
        let protocol = ProtocolAction(MinReaderVersion = 3, MinWriterVersion = 7, ReaderFeatures = [| TableFeatures.DeletionVectors |], WriterFeatures = [| TableFeatures.DeletionVectors |])
        let metadata = MetadataAction(Id = Guid.NewGuid().ToString(), SchemaString = schema, Configuration = config dvOn)
        Transaction.Create(fs, protocol, metadata).Commit() |> ignore
        use df = DataFrame.create [| Series.create("id", [ 1; 2; 3 ]); Series.create("v", [ 1; 2; 3 ]) |]
        append path df
        let files () = Directory.GetFiles(path, "*", SearchOption.AllDirectories) |> Array.filter (fun f -> not (f.Contains "_delta_log")) |> Array.sort

        let before = files ()
        // The deletion vector of the old row is written first; then the new row fails the NOT NULL check.
        let e = Assert.Throws<Kaminari.Seseragi.Lakehouse.Delta.DeltaNotNullViolationException>(fun () ->
            update path (Some(pl.col "v" .== pl.lit 1)) [ ("id", pl.litNull () ) ] |> ignore)
        Assert.Equal<string list>([ "id" ], List.ofSeq e.Columns)

        Assert.Equal<string[]>(before, files ())
        Assert.Equal(1L, Snapshot.Load(fs).Version)
        Assert.Equal<int list>([ 1; 2; 3 ], ids path))

// ---- schema evolution on write ----

let private writeWith (path: string) (df: DataFrame) (mode: KernelWriteMode) (partitionBy: string[]) (evolve: bool) =
    DeltaKernelWrite.Write(path, df.Lazy().CloneHandle(), mode, partitionBy, canEvolve = evolve) |> ignore

[<Fact>]
let ``Appends cast up and fill missing columns; evolution adds columns and widens types`` () =
    withTable "evolve_append" (fun path ->
        use first = DataFrame.create [| Series.create("id", [ 1L; 2L ]); Series.create("name", [ "a"; "b" ]) |]
        create path first [||] [ (SchemaEvolution.EnableTypeWideningKey, "true") ]
        // The property brings the type widening feature with it.
        Assert.Contains(TableFeatures.TypeWidening, Snapshot.Load(LocalFileSystem path).Protocol.WriterFeatures)

        // An Int32 id into the long column, no name: cast and filled, no schema change.
        use narrow = DataFrame.create [| Series.create("id", [ 3 ]) |]
        writeWith path narrow KernelWriteMode.Append null false
        // A new column without evolution is refused; with it, added.
        use wider = DataFrame.create [| Series.create("id", [ 4L ]); Series.create("name", [ "d" ]); Series.create("score", [ 1.5 ]) |]
        Assert.Throws<Kaminari.Seseragi.Lakehouse.Delta.DeltaException>(fun () -> writeWith path wider KernelWriteMode.Append null false) |> ignore
        writeWith path wider KernelWriteMode.Append null true

        use df = (new LazyFrame(DeltaKernelScan.Scan path)).Collect().Sort(pl.col "id")
        Assert.Equal<string list>([ "id"; "name"; "score" ], df.ColumnNames |> List.ofSeq)
        Assert.Equal<string list>([ "a"; "b"; null; "d" ], df.["name"].ToArray<string>() |> List.ofArray)
        Assert.Equal<Nullable<float> list>([ Nullable(); Nullable(); Nullable(); Nullable 1.5 ], df.["score"].ToArray<Nullable<float>>() |> List.ofArray)

        // Type widening: a table column of int32 widened to int64 by an evolving append; old files read as int64.
        withTable "evolve_widen" (fun widePath ->
            use small = DataFrame.create [| Series.create("v", [ 1; 2 ]) |]
            create widePath small [||] [ (SchemaEvolution.EnableTypeWideningKey, "true") ]
            let wfs = LocalFileSystem widePath
            use big = DataFrame.create [| Series.create("v", [ 5_000_000_000L ]) |]
            Assert.Throws<Kaminari.Seseragi.Lakehouse.Delta.DeltaException>(fun () -> writeWith widePath big KernelWriteMode.Append null false) |> ignore
            writeWith widePath big KernelWriteMode.Append null true
            let field = Snapshot.Load(wfs).Schema.Field("v")
            Assert.Equal("long", field.Type.ToString())
            Assert.Contains("\"fromType\":\"integer\"", field.Metadata[SchemaEvolution.TypeChangesKey])
            use all = (new LazyFrame(DeltaKernelScan.Scan widePath)).Collect().Sort(pl.col "v")
            Assert.Equal<int64 list>([ 1L; 2L; 5_000_000_000L ], all.["v"].ToArray<int64>() |> List.ofArray)))

[<Fact>]
let ``Overwrite with evolution replaces the schema and the partitioning`` () =
    withTable "evolve_overwrite" (fun path ->
        use first = frame [ 1; 2 ] "east"
        create path first [| "region" |] []
        use other = DataFrame.create [| Series.create("key", [ "x"; "y" ]); Series.create("day", [ 1; 2 ]) |]

        Assert.Throws<Kaminari.Seseragi.Lakehouse.Delta.DeltaException>(fun () -> writeWith path other KernelWriteMode.Overwrite [| "day" |] false) |> ignore
        writeWith path other KernelWriteMode.Overwrite [| "day" |] true
        // Overwriting again with the same shape and evolution on changes no metadata.
        use same = DataFrame.create [| Series.create("key", [ "z" ]); Series.create("day", [ 3 ]) |]
        writeWith path same KernelWriteMode.Overwrite [| "day" |] true
        let last = Snapshot.Load(LocalFileSystem path).Version
        Assert.DoesNotContain("\"metaData\"", File.ReadAllText(Path.Combine(path, "_delta_log", $"{last:D20}.json")))
        writeWith path other KernelWriteMode.Overwrite [| "day" |] false

        let snapshot = Snapshot.Load(LocalFileSystem path)
        Assert.Equal<string list>([ "key"; "day" ], snapshot.Schema.Fields |> Seq.map (fun f -> f.Name) |> List.ofSeq)
        Assert.Equal<string list>([ "day" ], snapshot.PartitionColumns |> List.ofSeq)
        use df = (new LazyFrame(DeltaKernelScan.Scan path)).Collect().Sort(pl.col "key")
        Assert.Equal<string list>([ "x"; "y" ], df.["key"].ToArray<string>() |> List.ofArray)
        Assert.Equal(1L, (new LazyFrame(DeltaKernelScan.Scan(path, Nullable 0L))).Collect().Select(pl.col "region").Unique().Height))

[<Fact>]
let ``Merge adds columns to a table with column mapping`` () =
    withTable "evolve_merge_mapping" (fun path ->
        use first = products [ 1; 2 ] [ 10.0; 20.0 ] [ "a"; "b" ]
        create path first [||] [ (TableFeatures.ColumnMappingModeKey, "name") ]
        let fs = LocalFileSystem path
        let created = Snapshot.Load fs
        Assert.Equal((2, 5), (created.Protocol.MinReaderVersion, created.Protocol.MinWriterVersion))
        Assert.All(created.Schema.Fields, fun f -> Assert.StartsWith("col-", f.PhysicalName))

        use source =
            DataFrame.create [| Series.create("id", [ 2; 3 ]); Series.create("price", [ 25.0; 30.0 ]); Series.create("stock", [ 5L; 6L ]) |]
        let r = merge path source [ "id" ] [] true

        Assert.True(r.SchemaEvolved)
        let stock = Snapshot.Load(fs).Schema.Field("stock")
        Assert.NotNull(stock.FieldId) |> ignore
        Assert.StartsWith("col-", stock.PhysicalName)
        use df = (new LazyFrame(DeltaKernelScan.Scan path)).Collect().Sort(pl.col "id")
        Assert.Equal<Nullable<int64> list>([ Nullable(); Nullable 5L; Nullable 6L ], df.["stock"].ToArray<Nullable<int64>>() |> List.ofArray)
        Assert.Equal<string list>([ "a"; "b"; null ], df.["category"].ToArray<string>() |> List.ofArray))

[<Fact>]
let ``Evolution adds nested fields, in structs and in arrays of structs, as Spark's mergeSchema`` () =
    withTable "evolve_nested" (fun path ->
        let rows (ids: int list) (withNew: bool) =
            use df =
                DataFrame.create [|
                    Series.create("id", ids)
                    Series.create("a", ids)
                    Series.create("b", ids |> List.map (fun i -> $"new{i}"))
                |]
            let sFields = if withNew then [ pl.col "a"; pl.col "b" ] else [ pl.col "a" ]
            let elementFields = if withNew then [ pl.col "a" |> pl.alias "x"; pl.col "b" |> pl.alias "y" ] else [ pl.col "a" |> pl.alias "x" ]
            df.Select([ pl.col "id"; pl.asStruct sFields |> pl.alias "s"; (pl.asStruct elementFields).Implode() |> pl.alias "arr" ])
        use first = rows [ 1 ] false
        create path first [||] []

        use wider = rows [ 2 ] true
        Assert.Throws<Kaminari.Seseragi.Lakehouse.Delta.DeltaException>(fun () -> writeWith path wider KernelWriteMode.Append null false) |> ignore
        writeWith path wider KernelWriteMode.Append null true
        // Data of the old shape still goes in: the new nested fields are null.
        use older = rows [ 3 ] false
        writeWith path older KernelWriteMode.Append null false

        let schema = Snapshot.Load(LocalFileSystem path).Schema
        Assert.Equal("struct<a:integer,b:string>", schema.Field("s").Type.ToString().Replace(" ", ""))
        use df = (new LazyFrame(DeltaKernelScan.Scan path)).Collect().Sort(pl.col "id")
        use flat =
            df.Select([ pl.col "id"
                        pl.col("s").Struct.Field("b") |> pl.alias "sb"
                        pl.col("arr").List.First().Struct.Field("y") |> pl.alias "ay" ])
        Assert.Equal<string list>([ null; "new2"; null ], flat.["sb"].ToArray<string>() |> List.ofArray)
        Assert.Equal<string list>([ null; "new2"; null ], flat.["ay"].ToArray<string>() |> List.ofArray))

[<Fact>]
let ``Overwrite with evolution and no partitionBy leaves the table unpartitioned, as Spark`` () =
    withTable "evolve_unpartition" (fun path ->
        use first = frame [ 1; 2 ] "east"
        create path first [| "region" |] []
        use again = frame [ 3 ] "west"
        // Without evolution the partitioning stays; with it and no partitionBy it goes (delta-spark 4.4).
        writeWith path again KernelWriteMode.Overwrite null false
        Assert.Equal<string list>([ "region" ], Snapshot.Load(LocalFileSystem path).PartitionColumns |> List.ofSeq)
        writeWith path again KernelWriteMode.Overwrite null true
        Assert.Empty(Snapshot.Load(LocalFileSystem path).PartitionColumns)
        Assert.Equal<int list>([ 3 ], ids path))

[<Fact>]
let ``Creating a table with in-commit timestamps or v2 checkpoints brings their features`` () =
    withTable "create_features" (fun path ->
        let ictPath = Path.Combine(path, "ict")
        create ictPath (frame [ 1; 2 ] "east") [||] [ ("delta.enableInCommitTimestamps", "true") ]
        let ict = Snapshot.Load(LocalFileSystem ictPath)
        Assert.Equal((1, 7), (ict.Protocol.MinReaderVersion, ict.Protocol.MinWriterVersion))
        Assert.Contains(TableFeatures.InCommitTimestamp, ict.Protocol.WriterFeatures)
        Assert.Contains("\"inCommitTimestamp\"", File.ReadAllText(Path.Combine(ictPath, "_delta_log", "00000000000000000000.json")))
        append ictPath (frame [ 3 ] "west")
        Assert.Equal<int list>([ 1; 2; 3 ], ids ictPath)

        let v2Path = Path.Combine(path, "v2")
        create v2Path (frame [ 1; 2 ] "east") [||] [ ("delta.checkpointPolicy", "v2") ]
        let v2 = Snapshot.Load(LocalFileSystem v2Path)
        Assert.Equal((3, 7), (v2.Protocol.MinReaderVersion, v2.Protocol.MinWriterVersion))
        Assert.Contains(TableFeatures.V2Checkpoint, v2.Protocol.ReaderFeatures)
        Assert.Contains(TableFeatures.V2Checkpoint, v2.Protocol.WriterFeatures))
