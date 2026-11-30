namespace Polars.FSharp.Tests

open System
open System.IO
open Xunit
open Polars.FSharp

/// Smoke tests for the F# Avro API on the managed reader / writer. Semantics are covered in Polars.CSharp.Tests
/// (AvroManagedTests) and Seseragi.Files.Tests.
type AvroManagedTests() =

    let sample () =
        DataFrame.create [
            Series.create("id", [1L .. 1000L])
            Series.create("name", [ for i in 1 .. 1000 -> $"n{i}" ])
        ]

    let withTempFile (f: string -> unit) =
        let path = Path.Combine(Path.GetTempPath(), $"fs-avro-{Guid.NewGuid():N}.avro")
        try f path finally File.Delete path

    [<Fact>]
    member _.``ScanAvro over a Hive directory takes each of its options in its place`` () =
        let root = Directory.CreateTempSubdirectory("fs-avro-hive-").FullName
        try
            for part in [ "2026-03-01"; "2026-03-02" ] do
                let dir = Path.Combine(root, $"day={part}")
                Directory.CreateDirectory dir |> ignore
                use df = sample ()
                df.WriteAvro(Path.Combine(dir, "f.avro")) |> ignore
            use given = new PolarsSchema([ "id", DataType.Int64; "name", DataType.String ])
            use lf =
                LazyFrame.ScanAvro(
                    root, schema = given, glob = false, rowIndexName = "n", rowIndexOffset = 5u, includePathColumn = "file",
                    hivePartitioning = true, tryParseHiveDates = false, paralleling = false)
            use all = lf.Collect()
            Assert.Equal<string list>([ "n"; "id"; "name"; "day"; "file" ], all.Columns |> List.ofArray)
            Assert.Equal(2000L, all.Height)
            Assert.Equal(DataType.String, all.Schema.["day"])          // tryParseHiveDates = false
            Assert.Equal(5u, all.["n"].GetValue<uint32> 0L)               // the offset
            Assert.EndsWith("f.avro", all.["file"].GetValue<string> 0L)
            use dates = DataFrame.ReadAvro(root, hivePartitioning = true, columns = [ "day" ], nRows = 3UL)
            Assert.Equal(DataType.Date, dates.Schema.["day"])
            Assert.Equal(3L, dates.Height)
        finally
            Directory.Delete(root, true)

    [<Fact>]
    member _.``ReadAvro with and without paralleling gives the same frame`` () =
        withTempFile (fun path ->
            use df = sample ()
            df.WriteAvro(path, AvroCompression.Zstandard) |> ignore
            use a = DataFrame.ReadAvro(path, paralleling = false)
            use b = DataFrame.ReadAvro(path)
            Assert.True(df.Equals a)
            Assert.True(a.Equals b))

    [<Fact>]
    member _.``ScanAvro filters and SinkAvro writes the result`` () =
        withTempFile (fun source ->
            withTempFile (fun target ->
                use df = sample ()
                df.WriteAvro(source) |> ignore
                use lf = LazyFrame.ScanAvro(source, columns = [ "id"; "name" ])
                lf.Filter(pl.col "id" .> pl.lit 990L).SinkAvro(target, AvroCompression.Snappy)
                use back = DataFrame.ReadAvro(target)
                Assert.Equal(10L, back.Height)))

    [<Fact>]
    member _.``ReadAvro reads a stream block by block`` () =
        use df = sample ()
        use ms = new MemoryStream(df.WriteAvroMemory(AvroCompression.Deflate))
        use back = DataFrame.ReadAvro(ms, nRows = 5UL)
        Assert.Equal(5L, back.Height)
