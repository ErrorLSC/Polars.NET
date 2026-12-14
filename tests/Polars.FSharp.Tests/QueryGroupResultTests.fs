namespace Polars.FSharp.Tests

open System.Linq
open Xunit
open Polars.FSharp
open Polars.FSharp.Query

type GrfRow = { Id: int; Name: string; V: int }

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
