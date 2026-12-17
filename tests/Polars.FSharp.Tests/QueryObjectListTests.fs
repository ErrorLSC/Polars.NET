namespace Polars.FSharp.Tests

open System.Linq
open Xunit
open Polars.FSharp.Query
open Polars.FSharp

type ObjectListItem = { V: int; W: string option }
type ObjectListRow = { Id: int; L: ObjectListItem list; A: ObjectListItem array }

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

    [<Fact>]
    let ``A record taken out of a list is read`` () =
        assertNative (fun q -> query { for x in q do where (not x.L.IsEmpty); select x.L.Head.V })
        assertNative (fun q -> query { for x in q do where (x.A.Length > 0); select x.A.[0].V })
