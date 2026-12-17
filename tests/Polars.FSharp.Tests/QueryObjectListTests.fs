namespace Polars.FSharp.Tests

open System.Linq
open Xunit
open Polars.FSharp.Query
open Polars.FSharp

type ObjectListItem = { V: int; W: string option }
type ObjectListRow = { Id: int; L: ObjectListItem list; A: ObjectListItem array }
type ObjectListSource = { Id: int; K: int; T: string option }

/// Lists of records (a list column of structs): the List functions and the elements taken out of them read their members
/// in the engine.
module QueryObjectListTests =

    let private rows =
        [| { Id = 1; L = [ { V = 3; W = Some "a" }; { V = 1; W = None } ]; A = [| { V = 2; W = None } |] }
           { Id = 2; L = []; A = [||] } |]

    let private shown (q: IQueryable<'T>) = q |> Seq.map (sprintf "%A") |> List.ofSeq

    let private assertNative (query: IQueryable<ObjectListRow> -> IQueryable<'T>) =
        use frame = DataFrame.ofRecords rows
        let native = query (frame.AsQueryable<ObjectListRow>())
        let report = (native :?> Kaminari.Samidare.IQueryExplainable).InspectPlan true
        Assert.False(report.IsFullFallback || report.HasClientPredicates || report.HasClientProjection || report.HasUdf, report.FormatReport())
        Assert.Equal<string list>(shown (query (rows.AsQueryable())), shown native)

    [<Fact>]
    let ``The List functions read the members of records a list holds`` () =
        assertNative (fun q -> query { for x in q do select (x.L |> List.sumBy (fun e -> e.V)) })
        assertNative (fun q -> query { for x in q do where (x.L |> List.exists (fun e -> e.W = Some "a")); select x.Id })
        assertNative (fun q -> query { for x in q do select (x.A |> Array.sumBy (fun e -> e.V * 2)) })
        assertNative (fun q -> query { for x in q do select (x.L |> List.filter (fun e -> e.V > 1), x.L |> List.map (fun e -> e.W)) })
        assertNative (fun q -> query { for x in q do select (x.L |> List.filter (fun e -> e.W.IsNone) |> List.map (fun e -> e.V + 1)) })
        assertNative (fun q -> query { for x in q do select (x.L |> List.choose (fun e -> e.W), x.A |> Array.choose (fun e -> if e.V > 1 then Some e.V else None)) })

    [<Fact>]
    let ``A record taken out of a list is read`` () =
        assertNative (fun q -> query { for x in q do where (not x.L.IsEmpty); select x.L.Head.V })
        assertNative (fun q -> query { for x in q do where (x.A.Length > 0); select x.A.[0].V })

    let private sources: ObjectListSource[] = [| for i in 0..4 -> { Id = i; K = i % 3; T = (if i % 2 = 0 then Some(string i) else None) } |]

    let private assertBuilt (query: IQueryable<ObjectListSource> -> IQueryable<'T>) =
        use frame = DataFrame.ofRecords sources
        let native = query (frame.AsQueryable<ObjectListSource>())
        let report = (native :?> Kaminari.Samidare.IQueryExplainable).InspectPlan true
        Assert.False(report.IsFullFallback || report.HasClientPredicates || report.HasClientProjection || report.HasUdf, report.FormatReport())
        Assert.Equal<string list>(shown (query (sources.AsQueryable())), shown native)

    [<Fact>]
    let ``Lists of records, anonymous records and tuples written out of a row's values are made in the engine`` () =
        assertBuilt (fun q -> query { for x in q do select [ { V = x.K; W = x.T }; { V = x.Id; W = Some "k" } ] })
        assertBuilt (fun q -> query { for x in q do select [| { V = x.K; W = x.T } |] })
        assertBuilt (fun q -> query { for x in q do select [ {| V = x.K |}; {| V = x.Id |} ] })
        assertBuilt (fun q -> query { for x in q do select [ (x.K, x.T); (x.Id, Some "k") ] })
        assertBuilt (fun q -> query { for x in q do select (x.Id, [ { V = x.K; W = x.T } ]) })

    [<Fact>]
    let ``They are read by the List functions, a later step, a key and distinct`` () =
        assertBuilt (fun q -> query { for x in q do select ([ { V = x.K; W = x.T }; { V = x.Id; W = None } ] |> List.sumBy (fun e -> e.V)) })
        assertBuilt (fun q -> query { for x in q do let ps = [ { V = x.K; W = x.T }; { V = x.Id; W = None } ] in where (ps |> List.exists (fun e -> e.V > 3)); select x.Id })
        assertBuilt (fun q -> query { for x in q do groupBy [ { V = x.K; W = None } ] into g; select (g.Key, g.Count()) })
        assertBuilt (fun q -> query { for x in q do select [ { V = x.K; W = None } ]; distinct })

    [<Fact>]
    let ``Lists of options of records are made in the engine, a None a null item`` () =
        assertBuilt (fun q -> query { for x in q do select [ Some { V = x.K; W = x.T }; None ] })
        assertBuilt (fun q -> query { for x in q do select [ (if x.K = 0 then None else Some { V = x.Id; W = None }); Some { V = 7; W = x.T } ] })
        assertBuilt (fun q -> query { for x in q do let ps = [ Some { V = x.K; W = x.T }; None ] in where (x.Id > 1); select (x.Id, ps) })
        assertBuilt (fun q -> query { for x in q do groupBy [ (if x.K = 0 then None else Some { V = x.K; W = None }) ] into g; select (g.Key, g.Count()) })
