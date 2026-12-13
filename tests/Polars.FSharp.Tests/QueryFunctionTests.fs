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

    [<ReflectedDefinition>]
    member this.On(date: DateOnly) =
        match this with
        | Stepwise(cutoff, before, after) -> if date < cutoff then before else after
        | Constant price -> price
        | Unlimited -> 1000.0

    [<ReflectedDefinition>]
    member this.Share(price: float, date: DateOnly) = price / this.On date

    [<ReflectedDefinition>]
    member this.Curried (price: float) (date: DateOnly) =
        let limit = this.On date
        if price > limit then limit else price

    /// Part of it has no translation.
    [<ReflectedDefinition>]
    member this.Partly(date: DateOnly) = this.Unmarked date + 1.0

    [<ReflectedDefinition>]
    member this.Failing(n: int) = if n < 0 then failwith "negative" else float n * 2.0

    member this.Unmarked(date: DateOnly) = this.On date

type FunctionRow =
    { Day: DateOnly; Key: int; N: int; L: int64; X: float; S: float32; M: decimal }

    [<ReflectedDefinition>]
    member this.Doubled = this.X * 2.0

    [<ReflectedDefinition>]
    member this.Over(limit: float) = max 0.0 (this.X - limit)

type Rate(factor: float) =
    [<ReflectedDefinition>]
    member _.Times(x: float) = x * factor

    abstract Of: float -> float

    [<ReflectedDefinition>]
    default _.Of x = x * factor

type DoubleRate(factor: float) =
    inherit Rate(factor)
    override _.Of x = x * factor * 2.0

type Recursion() =
    [<ReflectedDefinition>]
    member this.Factorial(n: int) : int = if n <= 1 then 1 else n * this.Factorial(n - 1)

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
/// Functions marked <c>[&lt;ReflectedDefinition&gt;]</c>, and F#'s <c>Seq</c> functions over groups: in the engine, with
/// the values LINQ to Objects gives.
/// </summary>
module QueryFunctionTests =

    let private cutoff = DateOnly(2026, 9, 1)

    let private rows = [| for i in 0..39 -> { Day = cutoff.AddDays(i - 20); Key = i % 3; N = i; L = int64 i * 3L; X = float i * 0.5; S = float32 i * 0.25f; M = decimal i } |]

    let private sameRows (query: IQueryable<FunctionRow> -> IQueryable<'T>) =
        use frame = DataFrame.ofRecords rows
        Assert.Equal<'T list>(List.ofSeq (query (rows.AsQueryable())), List.ofSeq (query (frame.AsQueryable<FunctionRow>())))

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

    [<Fact>]
    let ``Seq functions over a group`` () =
        inEngine (fun s -> query { for r in s do groupBy r.Key into g; sortBy g.Key; select (g |> Seq.averageBy (fun r -> r.X)) })
        inEngine (fun s -> query { for r in s do groupBy r.Key into g; sortBy g.Key; select (g |> Seq.averageBy _.M) })
        inEngine (fun s -> query { for r in s do groupBy r.Key into g; sortBy g.Key; select (g |> Seq.filter (fun r -> r.N > 9) |> Seq.averageBy _.X) })
        inEngine (fun s -> query { for r in s do groupBy r.Key into g; sortBy g.Key; select (g |> Seq.sumBy (fun r -> r.N)) })
        inEngine (fun s -> query { for r in s do groupBy r.Key into g; sortBy g.Key; select (g |> Seq.sumBy (fun r -> r.L * 2L)) })
        inEngine (fun s -> query { for r in s do groupBy r.Key into g; sortBy g.Key; select (Seq.sumBy (fun r -> r.S) g) })
        inEngine (fun s -> query { for r in s do groupBy r.Key into g; sortBy g.Key; select (g |> Seq.map (fun r -> r.X) |> Seq.sum) })
        inEngine (fun s -> query { for r in s do groupBy r.Key into g; sortBy g.Key; select (g |> Seq.map (fun r -> r.X) |> Seq.average) })
        inEngine (fun s -> query { for r in s do groupBy r.Key into g; sortBy g.Key; select (Seq.length g) })
        inEngine (fun s -> query { for r in s do groupBy r.Key into g; sortBy g.Key; select (g |> Seq.map (fun r -> r.N % 2) |> Seq.distinct |> Seq.length) })
        inEngine (fun s -> query { for r in s do groupBy r.Key into g; sortBy g.Key; select (g |> Seq.forall (fun r -> r.N > 0)) })
        inEngine (fun s -> query { for r in s do groupBy r.Key into g; where (g |> Seq.exists (fun r -> r.N = 4)); select g.Key })
        inEngine (fun s -> query { for r in s do groupBy r.Key into g; where (not (g |> Seq.filter (fun r -> r.N = 4) |> Seq.isEmpty)); select g.Key })
        inEngine (fun s -> query {
            for r in s do
            groupBy r.Key into g
            let late = g |> Seq.filter (fun r -> r.N > 10)
            where (not (Seq.isEmpty late))
            sortBy g.Key
            select (late |> Seq.sumBy _.N) })

    [<Fact>]
    let ``Seq.forall over a group, filtered or not`` () =
        for least in [ -1; 0; 3; 100 ] do
            inEngine (fun s -> query { for r in s do groupBy r.Key into g; sortBy g.Key; select (g |> Seq.forall (fun r -> r.N > least)) })
            inEngine (fun s -> query { for r in s do groupBy r.Key into g; sortBy g.Key; select (g |> Seq.filter (fun r -> r.N > 5) |> Seq.forall (fun r -> r.N > least)) })
            inEngine (fun s -> query { for r in s do groupBy r.Key into g; sortBy g.Key; select (g |> Seq.filter (fun r -> r.N > 50) |> Seq.forall (fun r -> r.N > least)) })
            inEngine (fun s -> query { for r in s do groupBy r.Key into g; where (g |> Seq.forall (fun r -> r.N > least)); sortBy g.Key; select g.Key })
            inEngine (fun s -> query { for r in s do groupBy r.Key into g; sortBy g.Key; select (g.All(fun r -> least > 0)) })

    [<Fact>]
    let ``A sum of integers over a group overflows as F#'s does`` () =
        use frame = DataFrame.ofRecords rows
        let sums = query { for r in frame.AsQueryable<FunctionRow>() do groupBy r.Key into g; select (g |> Seq.sumBy (fun r -> r.N + 1_000_000_000)) }
        Assert.Throws<OverflowException>(fun () -> List.ofSeq sums |> ignore) |> ignore
        Assert.Throws<OverflowException>(fun () -> rows |> Seq.sumBy (fun r -> r.N + 1_000_000_000) |> ignore) |> ignore

    [<Fact>]
    let ``Seq functions over a collection of the caller's give the same rows`` () =
        use frame = DataFrame.ofRecords rows
        let days = [ cutoff; cutoff.AddDays 3 ]
        let check (query: IQueryable<FunctionRow> -> IQueryable<'T>) =
            Assert.Equal<'T list>(List.ofSeq (query (rows.AsQueryable())), List.ofSeq (query (frame.AsQueryable<FunctionRow>())))
        check (fun s -> query { for r in s do where (days |> Seq.exists (fun d -> d = r.Day)); select r.N })
        check (fun s -> query { for r in s do where (days |> Seq.forall (fun d -> d <= r.Day)); select r.N })
        check (fun s -> query { for r in s do select (r.N + Seq.length days) })
        check (fun s -> query { for r in s do select (days |> Seq.filter (fun d -> d <= r.Day) |> Seq.length) })

    [<Fact>]
    let ``Seq.distinct tells the values F# tells apart`` () =
        let rows = [| for i in 0..5 -> { rows.[0] with Key = i % 2; N = i; X = (if i < 4 then nan else 1.0) } |]
        use frame = DataFrame.ofRecords rows
        let counts (s: IQueryable<FunctionRow>) =
            query { for r in s do groupBy r.Key into g; sortBy g.Key; select (g |> Seq.map (fun r -> r.X) |> Seq.distinct |> Seq.length) } |> List.ofSeq
        Assert.Equal<int list>([ 3; 3 ], counts (rows.AsQueryable())) // every NaN is another value
        let engine = try Some(counts (frame.AsQueryable<FunctionRow>())) with :? Polars.NET.Core.Exceptions.PolarsPushdownException -> None
        Assert.True((engine = None || engine = Some [ 3; 3 ]), sprintf "%A" engine)

    [<Fact>]
    let ``Members marked ReflectedDefinition run in the engine`` () =
        for policy in [ Stepwise(cutoff, 16.0, 8.0); Constant 4.0; Unlimited; Constant 2.0 ] do
            inEngine (fun s -> query { for r in s do select (r.X * policy.On r.Day) })
            inEngine (fun s -> query { for r in s do where (policy.On r.Day > 10.0); select r.N })
            inEngine (fun s -> query { for r in s do select (policy.Share(r.X, r.Day)) })
            inEngine (fun s -> query { for r in s do select (policy.Curried r.X r.Day) })
            inEngine (fun s -> query { for r in s do groupBy r.Key into g; sortBy g.Key; select (g.Sum(fun r -> r.X * policy.On r.Day)) })
            inEngine (fun s -> query { for r in s do groupBy r.Key into g; sortBy g.Key; select (g |> Seq.filter (fun r -> r.X < policy.On r.Day) |> Seq.sumBy _.X) })
            inEngine (fun s -> query { for r in s do where (r.Day >= cutoff); select (r.X * policy.On cutoff) }) // reads no row: a value

    [<Fact>]
    let ``Members of the row run in the engine`` () =
        inEngine (fun s -> query { for r in s do where (r.Doubled > 20.0); select r.Doubled })
        inEngine (fun s -> query { for r in s do sortByDescending r.Doubled; select (r.Over 3.0) })
        inEngine (fun s -> query { for r in s do groupBy r.Key into g; sortBy g.Key; select (g.Sum(fun r -> r.Doubled + r.Over 5.0)) })

    [<Fact>]
    let ``A member of a class reads what the instance was made with`` () =
        for factor in [ 2.0; 3.0 ] do
            let rate = Rate factor
            inEngine (fun s -> query { for r in s do select (rate.Times r.X) })

    [<Fact>]
    let ``A member another type overrides, a recursive one, one of unknown parts stay right`` () =
        let rate: Rate = DoubleRate 2.0
        sameRows (fun s -> query { for r in s do select (rate.Of r.X) })
        let recursion = Recursion()
        sameRows (fun s -> query { for r in s do where (r.N < 8); select (recursion.Factorial r.N) })
        let policy = Constant 4.0
        sameRows (fun s -> query { for r in s do select (policy.Unmarked r.Day) })
        sameRows (fun s -> query { for r in s do select (policy.Partly r.Day) })
        sameRows (fun s -> query { for r in s do where (policy.Partly r.Day > 1.0); select r.N })
        sameRows (fun s -> query { for r in s do select (policy.Failing r.N) })
        sameRows (fun s -> query { for r in s do where (policy.Failing r.N > 1.0); select r.N })
