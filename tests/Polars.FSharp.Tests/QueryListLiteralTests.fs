namespace Polars.FSharp.Tests

open System.Linq
open Xunit
open Polars.FSharp.Query
open Polars.FSharp

type ListRow = { Id: int; K: int; N: int option; S: string; M: decimal }
type ListLine = { LineId: int; RowId: int }

/// Lists a query writes out of each row's values (`[ x.K; x.Id ]`, `[| x.K |]`) are lists the engine makes: selected,
/// read by a later step (`let ks = [ .. ] in where (List.contains 2 ks)`) and by the List functions. An F# list compares
/// by its elements, as the engine does, so it is a key; an array, compared by reference by LINQ, is refused as one.
module QueryListLiteralTests =

    let private rows =
        [| for i in 0..4 -> { Id = i; K = i % 3; N = (if i % 2 = 0 then Some i else None); S = string i; M = decimal i * 0.5m } |]
    let private lines = [| { LineId = 0; RowId = 1 }; { LineId = 1; RowId = 1 }; { LineId = 2; RowId = 3 } |]

    let private shown (q: IQueryable<'T>) = q |> Seq.map (sprintf "%A") |> List.ofSeq

    let private assertNative (query: IQueryable<ListRow> -> IQueryable<ListLine> -> IQueryable<'T>) =
        use rowFrame = DataFrame.ofRecords rows
        use lineFrame = DataFrame.ofRecords lines
        let native = query (rowFrame.AsQueryable<ListRow>()) (lineFrame.AsQueryable<ListLine>())
        let report = (native :?> Kaminari.Samidare.IQueryExplainable).InspectPlan true
        Assert.False(report.IsFullFallback || report.HasClientPredicates || report.HasClientProjection || report.HasUdf, report.FormatReport())
        Assert.Equal<string list>(shown (query (rows.AsQueryable()) (lines.AsQueryable())), shown native)

    [<Fact>]
    let ``Lists and arrays of each row's values are selected`` () =
        assertNative (fun q _ -> query { for x in q do select [ x.K; x.Id ] })
        assertNative (fun q _ -> query { for x in q do select [| x.K; x.Id |] })
        assertNative (fun q _ -> query { for x in q do select [ x.N; Some x.K ] })
        assertNative (fun q _ -> query { for x in q do select (x.Id, ([] : int list), [ x.K ]) })

    [<Fact>]
    let ``A later step and the List functions read them`` () =
        assertNative (fun q _ -> query { for x in q do let ks = [ x.K; x.Id; x.K ] in where (List.contains 2 ks); select x.Id })
        assertNative (fun q _ -> query { for x in q do let ks = [ x.K; x.Id ] in where (List.length ks > 1); select (x.Id, List.sum ks, List.max ks, List.min ks) })
        assertNative (fun q _ -> query { for x in q do where (List.exists (fun v -> v > 3) [ x.K; x.Id ]); select x.Id })
        // Decimals keep their column's places: compared as numbers.
        assertNative (fun q _ -> query { for x in q do select (int (List.sum [ x.M; 0.125m ] * 1000m)) })
        assertNative (fun q _ -> query { for x in q do select (String.concat "," [ x.S; "z" ]) })
        assertNative (fun q _ -> query { for x in q do select (List.isEmpty [ x.K ], List.head [ x.Id; x.K ]) })

    [<Fact>]
    let ``A list of a side that may be missing is empty where it is`` () =
        assertNative (fun q l -> query {
            for x in q do
            leftOuterJoin n in l on (x.Id = n.RowId) into ns
            for n in ns do
            select (x.Id, if isNull (box n) then [] else [ n.LineId; n.RowId ]) })

    [<Fact>]
    let ``An F# list is a key, an array is refused as one`` () =
        assertNative (fun q _ -> query { for x in q do groupBy [ x.K ] into g; select (g.Key, g.Count()) })
        use rowFrame = DataFrame.ofRecords rows
        let refusal =
            Assert.Throws<Polars.NET.Core.Exceptions.PolarsPushdownException>(fun () ->
                query { for x in rowFrame.AsQueryable<ListRow>() do groupBy [| x.K |] into g; select (g.Count()) } |> List.ofSeq |> ignore)
        Assert.Contains("A key holding an array or a List", refusal.Message)

    [<Fact>]
    let ``List.map and List.filter give lists the engine makes`` () =
        assertNative (fun q _ -> query { for x in q do select (List.map (fun v -> v * 2) [ x.K; x.Id ]) })
        assertNative (fun q _ -> query { for x in q do select (List.filter (fun v -> v > 1) [ x.K; x.Id ]) })
        assertNative (fun q _ -> query { for x in q do select (Array.filter (fun v -> v > 1) [| x.K; x.Id |], Array.map string [| x.K |]) })
        assertNative (fun q _ -> query { for x in q do let ks = List.map (fun v -> v * 2) [ x.K; x.Id ] in select (List.sum (List.filter (fun v -> v > 2) ks)) })
        assertNative (fun q _ -> query { for x in q do select (List.map (Option.map ((+) 1)) [ x.N; Some x.K ], List.filter Option.isSome [ x.N; None ]) })
        assertNative (fun q _ -> query { for x in q do select (List.filter (fun s -> s <> "1") [ x.S; "z" ]) })
        // List.choose: the values of the Somes.
        assertNative (fun q _ -> query { for x in q do select (List.choose (fun v -> if v > 1 then Some(v * 2) else None) [ x.K; x.Id ]) })
        assertNative (fun q _ -> query { for x in q do select (List.choose (fun o -> o) [ x.N; Some x.K ], Array.choose (fun (o: int option) -> o |> Option.map string) [| x.N |]) })
        assertNative (fun q _ -> query { for x in q do select (List.sum (List.choose (fun o -> o) [ x.N; None; Some 1 ])) })

    [<Fact>]
    let ``A list the query folds to a value is selected`` () =
        use rowFrame = DataFrame.ofRecords rows
        let selected = query { for x in rowFrame.AsQueryable<ListRow>() do select (x.Id, List.map (fun v -> v + 1) [ 1; 2 ]) } |> List.ofSeq
        Assert.Equal<(int * int list) list>([ for x in rows -> x.Id, [ 2; 3 ] ], selected)
        let alone = query { for x in rowFrame.AsQueryable<ListRow>() do select (List.map (fun v -> v + 1) [ 1; 2 ]) } |> List.ofSeq
        Assert.Equal<int list list>([ for _ in rows -> [ 2; 3 ] ], alone)
