/// The asynchronous Delta and Iceberg members of the F# API (Task, ?cancellationToken): the tables they leave are the
/// blocking members'.
module Polars.FSharp.Tests.LakeAsyncTests

open System
open System.IO
open System.Threading
open Xunit
open Polars.FSharp

/// The table's (id, name, price) rows, sorted.
let private rows (read: DataFrame) =
    let sorted = read.Sort("id")
    List.zip3 (sorted.["id"].ToArray<int64>() |> List.ofArray) (sorted.["name"].ToArray<string>() |> List.ofArray)
        (sorted.["price"].ToArray<float>() |> List.ofArray)

let private first () =
    DataFrame.create [| Series.create("id", [ 1L; 2L; 3L ]); Series.create("name", [ "a"; "b"; "c" ]); Series.create("price", [ 1.0; 2.0; 3.0 ]) |]

let private source () =
    DataFrame.create [| Series.create("id", [ 2L; 9L ]); Series.create("name", [ "B"; "N" ]); Series.create("price", [ 20.0; 90.0 ]) |]

let private expected = [ (2L, "B", 20.0); (3L, "c", 6.0); (9L, "N", 90.0) ]

[<Fact>]
let ``Delta members awaited leave the table as the blocking ones`` () =
    task {
        let dir = Directory.CreateTempSubdirectory("fs-delta-async-").FullName
        try
            let blocking, asynchronous = Path.Combine(dir, "blocking"), Path.Combine(dir, "async")
            first().WriteDelta(blocking)
            Delta.Delete(blocking, pl.col "id" .== pl.lit 1L)
            Delta.Update(blocking, [ ("price", pl.col "price" * pl.lit 2.0) ], predicate = (pl.col "id" .== pl.lit 3L))
            let counts = source().MergeDeltaOrdered(blocking, mergeKeys = [ "id" ]).WhenMatchedUpdate().WhenNotMatchedInsert().Execute()

            do! first().WriteDeltaAsync(asynchronous)
            do! Delta.DeleteAsync(asynchronous, pl.col "id" .== pl.lit 1L)
            do! Delta.UpdateAsync(asynchronous, [ ("price", pl.col "price" * pl.lit 2.0) ], predicate = (pl.col "id" .== pl.lit 3L))
            let! awaited = source().MergeDeltaOrdered(asynchronous, mergeKeys = [ "id" ]).WhenMatchedUpdate().WhenNotMatchedInsert().ExecuteAsync()
            Assert.Equal(counts, awaited)
            let! detail = Delta.DetailAsync asynchronous
            let! scanned = LazyFrame.ScanDeltaAsync asynchronous

            Assert.Equal<(int64 * string * float) list>(expected, rows (DataFrame.ReadDelta blocking))
            Assert.Equal<(int64 * string * float) list>(expected, rows (scanned.Collect()))
            Assert.Equal((Delta.Detail blocking).Version, detail.Version)
        finally
            Directory.Delete(dir, true)
    }

[<Fact>]
let ``Iceberg members awaited leave the table as the blocking ones, and a cancelled one changes nothing`` () =
    task {
        let dir = Directory.CreateTempSubdirectory("fs-iceberg-async-").FullName
        try
            let blocking, asynchronous = Path.Combine(dir, "blocking"), Path.Combine(dir, "async")
            first().WriteIceberg(blocking)
            Iceberg.Delete(blocking, pl.col "id" .== pl.lit 1L)
            Iceberg.Update(blocking, Map [ ("price", pl.col "price" * pl.lit 2.0) ], predicate = (pl.col "id" .== pl.lit 3L))
            let counts = source().MergeIceberg(blocking, [ "id" ]).WhenMatchedUpdate().WhenNotMatchedInsert().Execute()

            do! first().WriteIcebergAsync(asynchronous)
            do! Iceberg.DeleteAsync(asynchronous, pl.col "id" .== pl.lit 1L)
            do! Iceberg.UpdateAsync(asynchronous, Map [ ("price", pl.col "price" * pl.lit 2.0) ], predicate = (pl.col "id" .== pl.lit 3L))
            let! awaited = source().MergeIceberg(asynchronous, [ "id" ]).WhenMatchedUpdate().WhenNotMatchedInsert().ExecuteAsync()
            Assert.Equal(counts, awaited)
            let! scanned = LazyFrame.ScanIcebergAsync asynchronous

            Assert.Equal<(int64 * string * float) list>(expected, rows (DataFrame.ReadIceberg blocking))
            Assert.Equal<(int64 * string * float) list>(expected, rows (scanned.Collect()))

            // A token cancelled already: nothing is written.
            use cancelled = new CancellationTokenSource()
            cancelled.Cancel()
            let! failure = Record.ExceptionAsync(fun () -> source().WriteIcebergAsync(asynchronous, cancellationToken = cancelled.Token))
            Assert.IsAssignableFrom<OperationCanceledException>(failure) |> ignore
            let! snapshots = Iceberg.SnapshotsAsync asynchronous
            Assert.Equal(4L, snapshots.Height)
        finally
            Directory.Delete(dir, true)
    }
