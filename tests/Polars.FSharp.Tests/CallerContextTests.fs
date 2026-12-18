/// The asynchronous members never need the caller's SynchronizationContext to finish: a WPF or WinForms caller may block
/// on one. The blocking members do their work on the caller's thread.
module Polars.FSharp.Tests.CallerContextTests

open System
open System.Collections.Concurrent
open System.Collections.Generic
open System.IO
open System.Reflection
open System.Runtime.CompilerServices
open System.Text.RegularExpressions
open System.Threading
open System.Threading.Tasks
open Microsoft.FSharp.Linq
open Xunit
open Polars.FSharp
open Polars.FSharp.Query

type ContextRow = { Id: int64; Price: float }

/// The context of a blocked UI thread: what is posted to it never runs.
type private BlockedContext(posted: TaskCompletionSource) =
    inherit SynchronizationContext()
    override _.Post(_, _) = posted.TrySetResult() |> ignore
    override this.CreateCopy() = this

/// Runs the body on a thread of its own, under a blocked context.
let private underContext (body: Task -> unit) =
    let mutable failure: exn = null

    let thread =
        Thread(fun () ->
            let posted = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
            SynchronizationContext.SetSynchronizationContext(BlockedContext posted)

            try
                body posted.Task
            with ex ->
                failure <- ex)

    thread.IsBackground <- true
    thread.Start()
    Assert.True(thread.Join(TimeSpan.FromSeconds 60.0), "The call did not finish in 60 s.")

    if not (isNull failure) then
        raise (AggregateException failure)

/// Blocks on the call as a UI thread would; a continuation posted to the context is the deadlock, reported at once.
let private finishes (call: unit -> Task) =
    underContext (fun posted ->
        let work = call ()
        let first = Task.WaitAny([| work; posted |], TimeSpan.FromSeconds 30.0)
        Assert.False(posted.IsCompleted, "A continuation was posted to the caller's context: blocking on the call deadlocks.")
        Assert.Equal(0, first)
        work.GetAwaiter().GetResult())

let private rowCount = 5_000

let private frame () =
    DataFrame.create
        [| Series.create ("Id", [ for i in 1..rowCount -> int64 i ])
           Series.create ("Price", [ for i in 1..rowCount -> float i ]) |]

/// A stream each step of which really suspends.
let private slow (count: int) : IAsyncEnumerable<ContextRow> =
    { new IAsyncEnumerable<ContextRow> with
        member _.GetAsyncEnumerator(_: CancellationToken) =
            let mutable at = 0

            { new IAsyncEnumerator<ContextRow> with
                member _.Current = { Id = int64 at; Price = float at }

                member _.MoveNextAsync() =
                    ValueTask<bool>(
                        Task.Run(fun () ->
                            Thread.Sleep 10
                            at <- at + 1
                            at <= count)
                    )

                member _.DisposeAsync() = ValueTask(Task.Run(fun () -> Thread.Sleep 10)) } }

let private sameCount expected (counted: Task<int64>) : Task =
    counted.ContinueWith((fun (t: Task<int64>) -> Assert.Equal(expected, t.GetAwaiter().GetResult())), TaskScheduler.Default)

let private all = int64 rowCount

let private streams: (string * (unit -> Task)) list =
    [ "toList", (fun () -> slow 3 |> RowsAsync.toList :> Task)
      "toArray", (fun () -> slow 3 |> RowsAsync.toArray :> Task)
      "toResizeArray", (fun () -> slow 3 |> RowsAsync.toResizeArray :> Task)
      "head", (fun () -> slow 3 |> RowsAsync.head :> Task)
      "tryHead", (fun () -> slow 3 |> RowsAsync.tryHead :> Task)
      "tryHeadValue", (fun () -> slow 3 |> RowsAsync.tryHeadValue :> Task)
      "length", (fun () -> slow 3 |> RowsAsync.length |> sameCount 3L)
      "filter and map", (fun () -> slow 4 |> RowsAsync.filter (fun r -> r.Id % 2L = 0L) |> RowsAsync.map _.Price |> RowsAsync.length |> sameCount 2L)
      "toDataFrame", (fun () -> slow 3 |> RowsAsync.toDataFrame :> Task)
      "ToDataFrameAsync", (fun () -> (slow 3).ToDataFrameAsync() :> Task)
      // A step of the enumerators themselves, asked for on the caller's thread.
      "filter, one step", (fun () -> (slow 3 |> RowsAsync.filter (fun r -> r.Id = 2L)).GetAsyncEnumerator().MoveNextAsync().AsTask() :> Task)
      "map, one step", (fun () -> (slow 3 |> RowsAsync.map _.Id).GetAsyncEnumerator().MoveNextAsync().AsTask() :> Task)
      "DataFrame rows", (fun () -> frame().RowsAsync<ContextRow>(chunkSize = 1000) |> RowsAsync.length |> sameCount all)
      "DataFrame rows, the step that yields",
      (fun () ->
          let rows = frame().RowsAsync<ContextRow>(chunkSize = 1).GetAsyncEnumerator()
          rows.MoveNextAsync().AsTask().Wait()
          rows.MoveNextAsync().AsTask() :> Task)
      "LazyFrame rows", (fun () -> frame().Lazy().RowsAsync<ContextRow>(chunkSize = 1000L) |> RowsAsync.length |> sameCount all)
      "LazyFrame batches, one step",
      (fun () ->
          let batches = frame().Lazy().CollectBatchesAsync().GetAsyncEnumerator()
          (batches.MoveNextAsync().AsTask())
              .ContinueWith((fun (_: Task<bool>) -> batches.Current.Dispose(); batches.DisposeAsync().AsTask()), TaskScheduler.Default)
              .Unwrap())
      "CollectAsync", (fun () -> frame().Lazy().CollectAsync() :> Task)
      "query ToDataFrameAsync", (fun () -> (query { for r in frame().AsQueryable<ContextRow>() do where (r.Id > 10L) }).ToDataFrameAsync() :> Task)
      "query rows", (fun () -> query { for r in frame().AsQueryable<ContextRow>() do where (r.Id > 10L) } |> unbox<IAsyncEnumerable<ContextRow>> |> RowsAsync.length |> sameCount (all - 10L))
      "query rows, one step",
      (fun () -> (query { for r in frame().AsQueryable<ContextRow>() do where (r.Id > 10L) } |> unbox<IAsyncEnumerable<ContextRow>>).GetAsyncEnumerator().MoveNextAsync().AsTask() :> Task) ]

let streamNames () = streams |> Seq.map (fun (name, _) -> [| box name |])

[<Theory; MemberData(nameof streamNames)>]
let ``A stream or query waited for under the caller's context finishes`` (name: string) =
    finishes (streams |> List.find (fst >> (=) name) |> snd)

let private inDirectory (body: string -> unit) =
    let dir = Directory.CreateTempSubdirectory("fs-context-").FullName

    try
        body dir
    finally
        Directory.Delete(dir, true)

[<Fact>]
let ``Parquet members waited for under the caller's context finish`` () =
    inDirectory (fun dir ->
        let path = Path.Combine(dir, "t.parquet")
        frame().WriteParquet path |> ignore

        finishes (fun () ->
            DataFrame.ReadParquetAsync(path, columns = [ "Price" ], rowIndexName = "row")
                .ContinueWith((fun (read: Task<DataFrame>) ->
                    use df = read.GetAwaiter().GetResult()
                    Assert.Equal(all, df.Height)
                    Assert.Equal<string list>([ "Price"; "row" ], df.Columns |> Seq.sort |> List.ofSeq)), TaskScheduler.Default))

        finishes (fun () -> frame().Lazy().SinkParquetAsync(new MemoryStream() :> Stream)))

[<Fact>]
let ``Delta and Iceberg members waited for under the caller's context finish`` () =
    inDirectory (fun dir ->
        let delta, iceberg = Path.Combine(dir, "delta"), Path.Combine(dir, "iceberg")
        finishes (fun () -> frame().WriteDeltaAsync delta :> Task)
        finishes (fun () -> Delta.DeleteAsync(delta, pl.col "Id" .== pl.lit 1L) :> Task)
        finishes (fun () -> frame().MergeDeltaOrdered(delta, mergeKeys = [ "Id" ]).WhenMatchedUpdate().WhenNotMatchedInsert().ExecuteAsync() :> Task)
        finishes (fun () -> Delta.DetailAsync delta :> Task)
        finishes (fun () -> LazyFrame.ScanDeltaAsync delta :> Task)
        finishes (fun () -> frame().WriteIcebergAsync iceberg :> Task)
        finishes (fun () -> Iceberg.DeleteAsync(iceberg, pl.col "Id" .== pl.lit 1L) :> Task)
        finishes (fun () -> frame().MergeIceberg(iceberg, [ "Id" ]).WhenMatchedUpdate().WhenNotMatchedInsert().ExecuteAsync() :> Task)
        finishes (fun () -> LazyFrame.ScanIcebergAsync iceberg :> Task))

[<Fact>]
let ``The functions given to iter, iteri and fold never run on the caller's thread`` () =
    underContext (fun _ ->
        let threads = ConcurrentBag<int>()
        let note () = threads.Add Environment.CurrentManagedThreadId
        // Nothing here suspends: only the operation itself leaves the caller's thread.
        let rows () = frame().RowsAsync<ContextRow>()
        Assert.True((rows () |> RowsAsync.iter (fun _ -> note ())).Wait 30_000)
        Assert.True((rows () |> RowsAsync.iteri (fun _ _ -> note ())).Wait 30_000)
        Assert.True((rows () |> RowsAsync.fold (fun () _ -> note ()) ()).Wait 30_000)
        Assert.Equal(3 * rowCount, threads.Count)
        Assert.DoesNotContain(Environment.CurrentManagedThreadId, threads))

/// The blocking members share their body with the asynchronous ones: moved to the pool (backgroundTask, Task.Run), the
/// caller would block on a worker the pool may not have.
[<Fact>]
let ``A blocking merge runs its body on the caller's thread`` () =
    inDirectory (fun dir ->
        let delta, iceberg = Path.Combine(dir, "delta"), Path.Combine(dir, "iceberg")
        frame().WriteDelta delta
        frame().WriteIceberg iceberg

        underContext (fun posted ->
            let threads = List<int>()

            let set =
                SetterSpec.Dynamic(fun ctx ->
                    threads.Add Environment.CurrentManagedThreadId
                    Map [ "Price", ctx.SourceCol "Price" ])

            frame().MergeDeltaOrdered(delta, mergeKeys = [ "Id" ]).WhenMatchedUpdate(set = set).Execute() |> ignore
            frame().MergeIceberg(iceberg, [ "Id" ]).WhenMatchedUpdate(set = set).Execute() |> ignore
            Assert.Equal<int list>([ Environment.CurrentManagedThreadId; Environment.CurrentManagedThreadId ], List.ofSeq threads)
            Assert.False posted.IsCompleted))

/// The awaiters that come back to the caller's context.
let private capturing =
    set
        [ typeof<TaskAwaiter>.FullName
          typedefof<TaskAwaiter<_>>.FullName
          typeof<ValueTaskAwaiter>.FullName
          typedefof<ValueTaskAwaiter<_>>.FullName
          typeof<YieldAwaitable.YieldAwaiter>.FullName ]

/// An await keeps its awaiter in a field of its state machine: the compiled library shows every one of them.
[<Fact>]
let ``Every await of the library has ConfigureAwait(false)`` () =
    let members = BindingFlags.Instance ||| BindingFlags.Static ||| BindingFlags.Public ||| BindingFlags.NonPublic ||| BindingFlags.DeclaredOnly
    let awaiterOf (t: Type) = if t.IsGenericType then t.GetGenericTypeDefinition().FullName else t.FullName

    let fields =
        [ for t in typeof<DataFrame>.Assembly.GetTypes() do
              for f in t.GetFields members -> t.FullName, awaiterOf f.FieldType ]

    let named (part: string) = fields |> List.filter (fun (_, awaiter) -> not (isNull awaiter) && awaiter.Contains part)
    Assert.True((named "Configured").Length > 100, "The awaiters were not found where this test looks for them.")
    Assert.Empty(fields |> List.filter (fun (_, awaiter) -> not (isNull awaiter) && capturing.Contains awaiter) |> List.map fst |> List.distinct)

/// backgroundTask moves its body to the pool under a context: for operations no blocking member waits for.
[<Fact>]
let ``backgroundTask stays out of the members that blocking ones share`` () =
    let rec root (dir: DirectoryInfo) =
        if File.Exists(Path.Combine(dir.FullName, "Polars.NET.slnx")) then dir.FullName else root dir.Parent

    let api = Path.Combine(root (DirectoryInfo AppContext.BaseDirectory), "api", "Polars.FSharp")

    let files =
        [ for file in Directory.EnumerateFiles(api, "*.fs", SearchOption.AllDirectories) do
              let name = Path.GetRelativePath(api, file).Replace('\\', '/')
              if not (name.StartsWith "obj/" || name.StartsWith "bin/") && Regex.IsMatch(File.ReadAllText file, @"\bbackgroundTask\s*\{") then name ]

    Assert.Equal<string list>([ "Operations/Async.fs"; "Query.fs" ], List.sort files)
