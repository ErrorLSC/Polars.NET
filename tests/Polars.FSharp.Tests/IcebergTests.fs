/// The public Iceberg reads (LazyFrame.ScanIceberg, DataFrame.ReadIceberg) from F#.
module Polars.FSharp.Tests.IcebergTests

open System
open System.IO
open Xunit
open Polars.FSharp

/// A table without snapshots (columns a long, b string), in a new directory.
let private emptyTable () =
    let table = Directory.CreateTempSubdirectory("iceberg-fs-empty-").FullName
    Directory.CreateDirectory(Path.Combine(table, "metadata")) |> ignore
    let metadata =
        $$"""{"format-version": 2, "table-uuid": "6f1c7e8e-5a43-4c5f-9a32-0d6c1d1e2f3a", "location": "file:{{table}}", "last-sequence-number": 0,
             "last-updated-ms": 1, "last-column-id": 2,
             "schemas": [{"schema-id": 0, "type": "struct", "fields": [{"id": 1, "name": "a", "required": false, "type": "long"}, {"id": 2, "name": "b", "required": false, "type": "string"}]}],
             "current-schema-id": 0, "default-spec-id": 0, "last-partition-id": 999, "partition-specs": [{"spec-id": 0, "fields": []}],
             "default-sort-order-id": 0, "sort-orders": [{"order-id": 0, "fields": []}], "current-snapshot-id": -1}"""
    File.WriteAllText(Path.Combine(table, "metadata", "v1.metadata.json"), metadata)
    table

[<Fact>]
let ``ScanIceberg and ReadIceberg read a table by its directory or metadata file`` () =
    let table = emptyTable ()
    use lf = LazyFrame.ScanIceberg table
    use df = lf.Collect()
    Assert.Equal<string[]>([| "a"; "b" |], df.Columns)
    use byFile = DataFrame.ReadIceberg(Path.Combine(table, "metadata", "v1.metadata.json"), includePathColumn = "_file")
    Assert.Equal<string[]>([| "a"; "b"; "_file" |], byFile.Columns)

[<Fact>]
let ``ScanIceberg refuses two snapshot selectors and a snapshot the table lacks`` () =
    let table = emptyTable ()
    Assert.Throws<ArgumentException>(fun () -> LazyFrame.ScanIceberg(table, snapshotId = 1L, reference = "main") |> ignore) |> ignore
    Assert.Throws<ArgumentException>(fun () -> LazyFrame.ScanIceberg(table, snapshotId = 1L, asOf = DateTimeOffset.UnixEpoch) |> ignore) |> ignore
    let error = Assert.Throws<Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException>(fun () -> LazyFrame.ScanIceberg(table, snapshotId = 42L) |> ignore)
    Assert.Contains("no snapshot 42", error.Message)
