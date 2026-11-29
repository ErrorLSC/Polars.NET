/// The public Iceberg reads (LazyFrame.ScanIceberg, DataFrame.ReadIceberg) from F#.
module Polars.FSharp.Tests.IcebergTests

open System
open System.IO
open Xunit
open Polars.FSharp

/// A new directory under the temporary directory, deleted with what it holds when disposed.
type private TempDirectory(prefix: string) =
    member val Path = Directory.CreateTempSubdirectory(prefix).FullName

    interface IDisposable with
        member this.Dispose() =
            if Directory.Exists this.Path then Directory.Delete(this.Path, true)

/// A table without snapshots (columns a long, b string), in a new directory.
let private emptyTable () =
    let dir = new TempDirectory("iceberg-fs-empty-")
    let table = dir.Path
    Directory.CreateDirectory(Path.Combine(table, "metadata")) |> ignore
    let metadata =
        $$"""{"format-version": 2, "table-uuid": "6f1c7e8e-5a43-4c5f-9a32-0d6c1d1e2f3a", "location": "file:{{table}}", "last-sequence-number": 0,
             "last-updated-ms": 1, "last-column-id": 2,
             "schemas": [{"schema-id": 0, "type": "struct", "fields": [{"id": 1, "name": "a", "required": false, "type": "long"}, {"id": 2, "name": "b", "required": false, "type": "string"}]}],
             "current-schema-id": 0, "default-spec-id": 0, "last-partition-id": 999, "partition-specs": [{"spec-id": 0, "fields": []}],
             "default-sort-order-id": 0, "sort-orders": [{"order-id": 0, "fields": []}], "current-snapshot-id": -1}"""
    File.WriteAllText(Path.Combine(table, "metadata", "v1.metadata.json"), metadata)
    dir

[<Fact>]
let ``ScanIceberg and ReadIceberg read a table by its directory or metadata file`` () =
    use dir = emptyTable ()
    let table = dir.Path
    use lf = LazyFrame.ScanIceberg table
    use df = lf.Collect()
    Assert.Equal<string[]>([| "a"; "b" |], df.Columns)
    use byFile = DataFrame.ReadIceberg(Path.Combine(table, "metadata", "v1.metadata.json"), includePathColumn = "_file")
    Assert.Equal<string[]>([| "a"; "b"; "_file" |], byFile.Columns)

[<Fact>]
let ``ScanIceberg refuses two snapshot selectors and a snapshot the table lacks`` () =
    use dir = emptyTable ()
    let table = dir.Path
    Assert.Throws<ArgumentException>(fun () -> LazyFrame.ScanIceberg(table, snapshotId = 1L, reference = "main") |> ignore) |> ignore
    Assert.Throws<ArgumentException>(fun () -> LazyFrame.ScanIceberg(table, snapshotId = 1L, asOf = DateTimeOffset.UnixEpoch) |> ignore) |> ignore
    let error = Assert.Throws<Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException>(fun () -> LazyFrame.ScanIceberg(table, snapshotId = 42L) |> ignore)
    Assert.Contains("no snapshot 42", error.Message)

[<Fact>]
let ``Iceberg.Detail tells an empty table's metadata`` () =
    use dir = emptyTable ()
    let table = dir.Path
    let detail = Iceberg.Detail table
    Assert.Equal("iceberg", detail.Format)
    Assert.Equal(Some "6f1c7e8e-5a43-4c5f-9a32-0d6c1d1e2f3a", detail.Id)
    Assert.Equal((2, None, 0, true), (detail.FormatVersion, detail.CurrentSnapshotId, detail.SnapshotCount, detail.PartitionBy.IsEmpty))
    Assert.Equal((None, None, None), (detail.NumFiles, detail.SizeInBytes, detail.NumRecords))
    Assert.True(detail.MetadataLocation.Value.EndsWith("v1.metadata.json"))
    Assert.Equal<string list>([], detail.Tags)

[<Fact>]
let ``Partition fields are named as Iceberg names them, and written as its transforms`` () =
    let fields =
        [ IcebergPartitionField.Identity "s"; IcebergPartitionField.Bucket("id", 16); IcebergPartitionField.Truncate("st.name", 4)
          IcebergPartitionField.Year "dt"; IcebergPartitionField.Month "dt"; IcebergPartitionField.Day "ts"; IcebergPartitionField.Hour "ts"
          IcebergPartitionField.Bucket("id", 2, name = "by_id") ]
    Assert.Equal<string list>(
        [ "identity(s)=s"; "bucket[16](id)=id_bucket"; "truncate[4](st.name)=st.name_trunc"; "year(dt)=dt_year"; "month(dt)=dt_month"
          "day(ts)=ts_day"; "hour(ts)=ts_hour"; "bucket[2](id)=by_id" ],
        fields |> List.map (fun f -> $"{f}={f.Name}"))
    Assert.Equal(IcebergTransform.Bucket 16, fields.[1].Transform)
    Assert.Throws<ArgumentOutOfRangeException>(fun () -> IcebergPartitionField.Bucket("id", 0) |> ignore) |> ignore
    Assert.Throws<ArgumentException>(fun () -> IcebergPartitionField.Identity " " |> ignore) |> ignore

[<Fact>]
let ``REST credentials do not show their secrets, and a catalog needs an http URL`` () =
    Assert.Equal("Bearer(***)", string (IcebergRestCredentials.Bearer "secret"))
    Assert.Equal("OAuth2(me, ***)", string (IcebergRestCredentials.OAuth2("me", "secret", None, None)))
    Assert.Equal("SigV4(eu-west-1, glue)", string (IcebergRestCredentials.SigV4("eu-west-1", Some "glue")))
    Assert.Equal("SigV4(eu-west-1, execute-api)", string (IcebergRestCredentials.SigV4("eu-west-1", None)))
    Assert.Throws<ArgumentException>(fun () -> new IcebergRestCatalog("localhost:8181") |> ignore) |> ignore

[<Fact>]
let ``Iceberg.Detail tells nested sources dotted, and void and unknown transforms`` () =
    use dir = new TempDirectory("iceberg-fs-nested-")
    let table = dir.Path
    Directory.CreateDirectory(Path.Combine(table, "metadata")) |> ignore
    File.WriteAllText(Path.Combine(table, "metadata", "v1.metadata.json"), """{"format-version": 2, "table-uuid": "0b7c6a52-1d1e-4f6f-8c1d-6f1e2d3c4b5a", "location": "/wh/nested", "last-sequence-number": 0,
 "last-updated-ms": 1795000000000, "last-column-id": 5, "current-schema-id": 0,
 "schemas": [{"type": "struct", "schema-id": 0, "fields": [
   {"id": 1, "name": "id", "required": true, "type": "long"},
   {"id": 2, "name": "st", "required": false, "type": {"type": "struct", "fields": [
     {"id": 3, "name": "name", "required": false, "type": "string"},
     {"id": 4, "name": "inner", "required": false, "type": {"type": "struct", "fields": [{"id": 5, "name": "x", "required": false, "type": "int"}]}}]}}]}],
 "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": [
   {"source-id": 3, "field-id": 1000, "name": "st.name_trunc", "transform": "truncate[4]"},
   {"source-id": 5, "field-id": 1001, "name": "st.inner.x_bucket", "transform": "bucket[8]"},
   {"source-id": 1, "field-id": 1002, "name": "id_null", "transform": "void"},
   {"source-id": 1, "field-id": 1003, "name": "z", "transform": "zorder"}]}],
 "last-partition-id": 1003, "properties": {}, "current-snapshot-id": -1, "snapshots": []}""")
    let fields = (Iceberg.Detail table).PartitionBy
    Assert.Equal<IcebergTransform list>(
        [ IcebergTransform.Truncate 4; IcebergTransform.Bucket 8; IcebergTransform.Void; IcebergTransform.Unknown ],
        fields |> List.map (fun f -> f.Transform))
    Assert.Equal<string list>([ "st.name"; "st.inner.x"; "id"; "id" ], fields |> List.map (fun f -> f.Column))

[<Fact>]
let ``The F# catalog hands its credentials to the token endpoint in their places`` () =
    // A loopback server: the token endpoint records the form, the configuration and the list answer.
    let listener = new System.Net.HttpListener()
    let port =
        let probe = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0)
        probe.Start()
        let free = (probe.LocalEndpoint :?> System.Net.IPEndPoint).Port
        probe.Stop()
        free
    let root = $"http://127.0.0.1:{port}/"
    listener.Prefixes.Add root
    listener.Start()
    let seen = System.Collections.Concurrent.ConcurrentQueue<string * string * string>()
    let serve =
        task {
            for _ in 1..3 do
                let! context = listener.GetContextAsync()
                use reader = new StreamReader(context.Request.InputStream)
                let! body = reader.ReadToEndAsync()
                seen.Enqueue(context.Request.Url.AbsolutePath, body, string context.Request.Headers.["Authorization"])
                let answer =
                    match context.Request.Url.AbsolutePath with
                    | "/auth/token" -> """{"access_token": "tok", "token_type": "Bearer"}"""
                    | "/v1/config" -> """{"defaults": {}, "overrides": {}}"""
                    | _ -> """{"namespaces": [["a", "b"]]}"""
                let bytes = Text.Encoding.UTF8.GetBytes answer
                context.Response.ContentType <- "application/json"
                do! context.Response.OutputStream.WriteAsync(bytes, 0, bytes.Length)
                context.Response.Close()
        }
    use catalog =
        new IcebergRestCatalog(root, IcebergRestCredentials.OAuth2("my-id", "my-secret", Some "my-scope", Some $"{root}auth/token"), "wh")
    let namespaces = catalog.ListNamespaces()
    serve.Wait(TimeSpan.FromSeconds 10.) |> ignore
    listener.Stop()
    Assert.Equal<string array list>([ [| "a"; "b" |] ], namespaces)
    let requests = List.ofSeq seen
    Assert.Equal(("/auth/token", "grant_type=client_credentials&client_id=my-id&client_secret=my-secret&scope=my-scope", ""), requests.[0])
    let path, _, authorization = requests.[1]
    Assert.Equal(("/v1/config", "Bearer tok"), (path, authorization))
