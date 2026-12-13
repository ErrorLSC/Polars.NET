namespace Polars.FSharp.Tests

open System
open System.Linq
open Xunit
open Polars.FSharp
open Polars.FSharp.Query

/// A price limit that changes on a day, or not.
type LimitPolicy =
    | Stepwise of cutoff: DateOnly * before: float * after: float
    | Constant of price: float
    | Unlimited

type FunctionRow = { Day: DateOnly; Key: int; N: int; X: float }

module LimitRules =

    [<ReflectedDefinition>]
    let on (policy: LimitPolicy) (date: DateOnly) =
        match policy with
        | Stepwise(cutoff, before, after) -> if date < cutoff then before else after
        | Constant price -> price
        | Unlimited -> 1000.0

    [<ReflectedDefinition>]
    let tier (top: float) (x: float) =
        let doubled = x * 2.0
        match doubled with
        | v when v > 10.0 -> top
        | v when v > 5.0 -> 0.6
        | _ -> 0.3

/// <summary>
/// Functions marked <c>[&lt;ReflectedDefinition&gt;]</c> in queries: in the engine, with the values LINQ to Objects gives.
/// </summary>
module QueryFunctionTests =

    let private cutoff = DateOnly(2026, 9, 1)

    let private rows = [| for i in 0..39 -> { Day = cutoff.AddDays(i - 20); Key = i % 3; N = i; X = float i * 0.5 } |]

    let private inEngine (query: IQueryable<FunctionRow> -> IQueryable<'T>) =
        use frame = DataFrame.ofRecords rows
        let native = query (frame.AsQueryable<FunctionRow>())
        let report = (native :?> Kaminari.Samidare.IQueryExplainable).InspectPlan true
        Assert.False(report.IsFullFallback || report.HasClientPredicates || report.HasClientProjection || report.HasUdf, report.FormatReport())
        Assert.Equal<'T list>(List.ofSeq (query (rows.AsQueryable())), List.ofSeq native)

    [<Fact>]
    let ``A function over a captured union takes the case it is, query after query`` () =
        for policy in [ Stepwise(cutoff, 16.0, 8.0); Constant 4.0; Unlimited; Stepwise(cutoff.AddDays 5, 2.0, 32.0); Constant 64.0 ] do
            inEngine (fun s -> query { for r in s do select (r.X * LimitRules.on policy r.Day) })
            inEngine (fun s -> query { for r in s do where (LimitRules.on policy r.Day > 10.0); select r.N })
            inEngine (fun s -> query { for r in s do groupBy r.Key into g; sortBy g.Key; select (g.Sum(fun r -> LimitRules.on policy r.Day)) })
            inEngine (fun s -> query { for r in s do groupBy r.Key into g; sortBy g.Key; select (g.Count(fun r -> r.X > LimitRules.on policy r.Day)) })
        inEngine (fun s -> query { for r in s do select (LimitRules.tier 0.9 r.X) })

    [<Fact>]
    let ``A match on a captured option takes its case`` () =
        for limit in [ Some 5; None; Some 30 ] do
            inEngine (fun s -> query { for r in s do where (match limit with Some most -> r.N < most | None -> true); select r.N })
            inEngine (fun s -> query { for r in s do where (limit.IsNone || r.N < limit.Value); select r.N })
            inEngine (fun s -> query { for r in s do select (match limit with Some most -> min r.N most | None -> r.N) })
