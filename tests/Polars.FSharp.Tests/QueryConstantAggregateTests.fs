namespace Polars.FSharp.Tests

open System
open System.Linq
open Xunit
open Polars.FSharp
open Polars.FSharp.Query

type ConstantRow = { K: int; N: int; X: float }

/// <summary>
/// Aggregates over a selector or a predicate that reads no column: it has a value for every row, as in LINQ to Objects,
/// while the engine keeps it one value long.
/// </summary>
module QueryConstantAggregateTests =

    let private rows = [| for i in 0..6 -> { K = i % 2; N = i; X = float i } |]

    let private check (query: IQueryable<ConstantRow> -> IQueryable<'T>) =
        use frame = DataFrame.ofRecords rows
        let native = query (frame.AsQueryable<ConstantRow>())
        let report = (native :?> Kaminari.Samidare.IQueryExplainable).InspectPlan true
        Assert.False(report.IsFullFallback || report.HasClientPredicates || report.HasClientProjection || report.HasUdf, report.FormatReport())
        Assert.Equal<'T list>(List.ofSeq (query (rows.AsQueryable())), List.ofSeq native)

    let private checkWhole (reduce: IQueryable<ConstantRow> -> 'T) =
        use frame = DataFrame.ofRecords rows
        Assert.Equal<'T>(reduce (rows.AsQueryable()), reduce (frame.AsQueryable<ConstantRow>()))

    let private four, private three, private text, private yes, private no = 4.0, 3, "a", true, false

    [<Fact>]
    let ``A constant is aggregated once per row of the group`` () =
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (g.Sum(fun r -> 4.0)) })
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (g.Sum(fun r -> four)) })
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (g.Sum(fun r -> three)) })
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (g.Sum(fun r -> 1.5M)) })
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (g.Select(fun r -> three).Sum()) })
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (g.Sum(fun r -> three) + g.Count()) })
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (g.Average(fun r -> four) + g.Max(fun r -> four) + g.Min(fun r -> four)) })
        check (fun s -> query { for r in s do groupBy 1 into g; select (g.Sum(fun r -> three)) })
        check (fun s -> query { for r in s do groupBy r.K into g; where (g.Sum(fun r -> three) > 10); select g.Key })

    [<Fact>]
    let ``A constant predicate keeps every row or none`` () =
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (g.Count(fun r -> yes)) })
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (g.Count(fun r -> no)) })
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (g.Where(fun r -> yes).Count()) })
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (g.Where(fun r -> yes).Sum(fun r -> three)) })
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (g.Where(fun r -> no).Sum(fun r -> three)) })
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (g.Where(fun r -> r.N > 2).Sum(fun r -> three)) })
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (g.Any(fun r -> yes), g.Any(fun r -> no)) })

    [<Fact>]
    let ``A sequence of a constant is as long as its group`` () =
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (g.Select(fun r -> three).ToArray()) })
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (String.Join(",", g.Select(fun r -> text))) })
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (g.Select(fun r -> three).Take(2).Sum()) })
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (g.Select(fun r -> three).Skip(1).Count()) })
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (g.Select(fun r -> three).ElementAt(1)) })
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (g.Select(fun r -> three).Distinct().Count()) })
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (g.OrderBy(fun r -> r.N).Select(fun r -> three).Sum()) })
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (g.OrderBy(fun r -> three).Select(fun r -> r.N).ToArray()) })

    [<Fact>]
    let ``A constant is aggregated once per row of the whole query`` () =
        checkWhole (fun s -> s.Sum(fun r -> four))
        checkWhole (fun s -> s.Sum(fun r -> three))
        checkWhole (fun s -> s.Where(fun r -> r.N > 2).Sum(fun r -> three))
        checkWhole (fun s -> s.Where(fun r -> r.N > 99).Sum(fun r -> three))
        checkWhole (fun s -> s.Take(3).Sum(fun r -> three))
        use frame = DataFrame.ofRecords rows
        let none = frame.AsQueryable<ConstantRow>().Where(fun r -> r.N > 99)
        Assert.Throws<InvalidOperationException>(fun () -> none.Average(fun r -> four) |> ignore) |> ignore

    [<Fact>]
    let ``A constant is aggregated once per row of a subquery`` () =
        check (fun s -> query { for r in s do sortBy r.N; select (s.Where(fun u -> u.K = r.K).Sum(fun u -> three)) })
        // A column of the enclosing row is the same for every row of the subquery too.
        checkWhole (fun s -> query { for r in s do sortBy r.N; select (s.Where(fun u -> u.K = r.K).Sum(fun u -> r.N)) } |> List.ofSeq)

    [<Fact>]
    let ``A sum of a constant beyond its type overflows`` () =
        use frame = DataFrame.ofRecords rows
        let source = frame.AsQueryable<ConstantRow>()
        let most = Int32.MaxValue
        Assert.ThrowsAny<OverflowException>(fun () -> source.Sum(fun r -> most) |> ignore) |> ignore
        Assert.ThrowsAny<OverflowException>(fun () ->
            query { for r in source do groupBy r.K into g; select (g.Sum(fun r -> most)) } |> List.ofSeq |> ignore) |> ignore

    [<Fact>]
    let ``The key of the group is read inside a lambda over its rows`` () =
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (g.Sum(fun r -> g.Key + 1)) })
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (g.Sum(fun r -> g.Key)) })
        check (fun s -> query { for r in s do groupBy r.K into g; sortBy g.Key; select (g.Key, g.Sum(fun r -> r.N * g.Key), g.Count(fun r -> r.N > g.Key)) })
        check (fun s -> query { for r in s do groupBy (r.N % 3) into g; sortBy g.Key; select (g.Where(fun r -> r.K = g.Key).Sum(fun r -> r.X)) })
        check (fun s -> query { for r in s do groupBy (r.K, r.N % 3) into g; sortBy (g.Sum(fun r -> r.N)); select (g.Sum(fun r -> r.N + snd g.Key * 10 + fst g.Key)) })
        check (fun s -> query { for r in s do groupBy r.K into g; where (g.Sum(fun r -> g.Key) > 0); select g.Key })
