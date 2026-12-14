namespace Polars.FSharp.Tests

open System.Linq
open Xunit
open Polars.FSharp
open Polars.FSharp.Query

type GrfRow = { Id: int; Name: string; V: int }

type GrfOptional = { Id: int; Key: int; Opt: int option }

type GrfOptions = { A: int option; B: string option }

/// <summary>
/// F# queries whose elements are groups, orderings after others, and the elements of each group: the results are those of
/// the same query over the records in memory.
/// </summary>
module QueryGroupResultTests =

    let private rows =
        [| { Id = 1; Name = "c"; V = 10 }
           { Id = 2; Name = "b"; V = 20 }
           { Id = 3; Name = "a"; V = 5 }
           { Id = 4; Name = "d"; V = 7 }
           { Id = 5; Name = "c"; V = 1 }
           { Id = 6; Name = "a"; V = 4 } |]

    let private check (query: IQueryable<GrfRow> -> IQueryable<'T>) =
        use frame = DataFrame.ofRecords rows
        Assert.Equal<'T list>(query (rows.AsQueryable()) |> List.ofSeq, query (frame.AsQueryable<GrfRow>()) |> List.ofSeq)

    let private checkGroups (query: IQueryable<GrfRow> -> IQueryable<IGrouping<'K, GrfRow>>) =
        let shown (groups: IQueryable<IGrouping<'K, GrfRow>>) = [ for g in groups -> g.Key, List.ofSeq g ]
        use frame = DataFrame.ofRecords rows
        Assert.Equal<('K * GrfRow list) list>(shown (query (rows.AsQueryable())), shown (query (frame.AsQueryable<GrfRow>())))

    [<Fact>]
    let ``Steps over groups`` () =
        checkGroups (fun s -> query { for r in s do groupBy r.Name })
        checkGroups (fun s -> query { for r in s do groupBy r.Name into g; select g; take 2 })
        checkGroups (fun s -> query { for r in s do groupBy r.V into g; where (g.Key > 5); select g })
        checkGroups (fun s -> query { for r in s do groupBy r.Name into g; where (g.Count() > 1); sortBy g.Key; select g })
        checkGroups (fun s -> query { for r in s do groupBy r.Name into g; sortByDescending (g.Count()); thenBy g.Key; select g; skip 1 })
        checkGroups (fun s -> query { for r in s do sortByDescending r.Id; groupBy r.Name into g; select g })
        checkGroups (fun s -> query { for r in s do groupBy (r.Name, r.V % 2) into g; sortByDescending (g.Sum(fun r -> r.V)); select g; take 3 })

    [<Fact>]
    let ``An ordering after another orders again`` () =
        check (fun s -> query { for r in s do sortByDescending r.Id; sortBy (r.V % 2); select r })
        check (fun s -> query { for r in s do sortBy r.Name; sortBy (r.V % 2); thenByDescending r.Id; select r.Id })

    [<Fact>]
    let ``Elements of each group`` () =
        check (fun s -> query { for r in s do groupBy r.Name into g; for x in g.OrderByDescending(fun x -> x.V).Take(1) do select x })
        check (fun s -> query { for r in s do groupBy r.Name into g; for x in g.OrderBy(fun x -> x.V % 2).ThenByDescending(fun x -> x.Id).Take(2) do select (g.Key, x.Id) })
        check (fun s -> query { for r in s do groupBy (r.Name, r.V % 2) into g; for x in g.OrderBy(fun x -> x.V).Take(1) do select {| Name = fst g.Key; Odd = snd g.Key; Id = x.Id |} })

    /// Groups beside other values, as their keys and elements.
    [<Fact>]
    let ``Whole groups beside other values`` () =
        let shown (pairs: IQueryable<IGrouping<'K, GrfRow> * int>) = [ for g, n in pairs -> g.Key, List.ofSeq g, n ]
        let checkPairs (query: IQueryable<GrfRow> -> IQueryable<IGrouping<'K, GrfRow> * int>) =
            use frame = DataFrame.ofRecords rows
            Assert.Equal<('K * GrfRow list * int) list>(shown (query (rows.AsQueryable())), shown (query (frame.AsQueryable<GrfRow>())))
        checkPairs (fun s -> query { for r in s do groupBy r.Name into g; select (g, g.Count()) })
        checkPairs (fun s -> query { for r in s do groupBy r.Name into g; let n = g.Count() in where (n > 1); sortByDescending g.Key; select (g, n) })
        checkPairs (fun s -> query { for r in s do groupBy r.Name into g; sortByDescending (g.Count()); thenBy g.Key; take 2; select (g, g.Count()) })

    [<Fact>]
    let ``Groups chosen before the selection`` () =
        check (fun s -> query { for r in s do groupBy r.Name into g; sortByDescending (g.Count()); thenBy g.Key; take 2; select (g.Key, g.Sum(fun r -> r.V)) })
        check (fun s -> query { for r in s do groupBy r.Name into g; skip 1; select {| Name = g.Key; Count = g.Count() |} })
        check (fun s -> query { for r in s do groupBy (r.Name, r.V % 2) into g; sortBy (g.Max(fun r -> r.V)); take 3; select (fst g.Key, g.Count()) })

    [<Fact>]
    let ``One row of each group`` () =
        check (fun s -> query { for r in s do groupBy r.Name into g; select (g.First()) })
        check (fun s -> query { for r in s do groupBy r.Name into g; select (g.OrderByDescending(fun x -> x.V).First()) })
        check (fun s -> query { for r in s do groupBy r.Name into g; select (g.Take(2).OrderBy(fun x -> x.V).Select(fun x -> x.Id).ToList() |> List.ofSeq) })
        check (fun s -> query { for r in s do groupBy r.Name into g; select (g.Key, g.Select(fun x -> x.V) |> List.ofSeq) })
        check (fun s -> query { for r in s do groupBy r.Name into g; select (g.Skip(1).Select(fun x -> x.V) |> Array.ofSeq |> List.ofArray) })

    [<Fact>]
    let ``A row the query builds is there, also of nulls alone`` () =
        let rows = [| { Id = 1; Key = 3; Opt = None }; { Id = 2; Key = 5; Opt = Some 1 }; { Id = 3; Key = 1; Opt = None } |]
        let check (query: IQueryable<GrfOptional> -> IQueryable<'T>) =
            use frame = DataFrame.ofRecords rows
            Assert.Equal<'T list>(query (rows.AsQueryable()) |> List.ofSeq, query (frame.AsQueryable<GrfOptional>()) |> List.ofSeq)
        check (fun s -> query { for r in s do select { A = r.Opt; B = None } })
        check (fun s -> query { for r in s do select {| A = r.Opt |} })
        check (fun s -> query { for r in s do select (r.Opt, r.Opt) })
        check (fun s -> query { for r in s do select (r.Id, { A = r.Opt; B = None }) })
        check (fun s -> query { for r in s do select r.Opt })
        check (fun s -> query { for r in s do groupBy r.Key into g; select {| M = g.Max(fun r -> r.Opt) |} })
        // The other side of an outer join is missing.
        check (fun s -> query { for r in s do leftOuterJoin t in s on (r.Id = t.Key) into g; for t in g.DefaultIfEmpty() do select t })
        check (fun s -> query { for r in s do leftOuterJoin t in s on (r.Id = t.Key) into g; for t in g.DefaultIfEmpty() do select (r.Id, t) })

    [<Fact>]
    let ``A whole key of several values beside others`` () =
        check (fun s -> query { for r in s do groupBy (r.Name, r.V % 2) into g; select (g.Key, g.Count()) })
        check (fun s -> query { for r in s do groupBy (r.Name, r.V % 2) into g; select {| Key = g.Key; N = g.Count() |} })
        check (fun s -> query { for r in s do groupBy {| N = r.Name; O = r.V % 2 |} into g; select {| Key = g.Key; N = g.Count() |} })
        check (fun s -> query { for r in s do groupBy r.Name into g; select (g.Key.Length, g.Count()) })
        check (fun s -> query { for r in s do groupBy (r.Name, r.V % 2) into g; let n = g.Count() in where (n > 1); select (g.Key, n) })
