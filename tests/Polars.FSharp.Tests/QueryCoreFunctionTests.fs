namespace Polars.FSharp.Tests

open System
open System.Linq
open Xunit
open Polars.FSharp
open Polars.FSharp.Query

type CoreRow =
    { F: float; G: float; S: float32; I: int; L: int64; M: decimal; T: string; D: DateOnly; O: int option; V: int voption }

/// <summary>
/// F#'s core functions in queries (<c>abs</c>, <c>max</c>, <c>round</c>, <c>**</c>, <c>string</c>, <c>Option.map</c>,
/// ...): each runs in the engine, without a callback, and gives the value the same function gives compiled (not the one a
/// LINQ to Objects query gives, which calls the generic form of <c>max</c> and <c>min</c>: those ignore a NaN operand).
/// </summary>
module QueryCoreFunctionTests =

    let private rows =
        [| { F = 1.5; G = -2.5; S = 2.5f; I = -3; L = 7L; M = 2.5M; T = "b"; D = DateOnly(2026, 1, 2); O = Some 2; V = ValueSome 1 }
           { F = nan; G = 3.0; S = -0.5f; I = 4; L = -9L; M = -1.25M; T = "a"; D = DateOnly(2026, 3, 2); O = None; V = ValueNone }
           { F = 3.5; G = nan; S = nanf; I = 0; L = 0L; M = 0M; T = "B"; D = DateOnly(2025, 1, 2); O = Some -5; V = ValueSome -4 }
           { F = -0.5; G = 0.5; S = 1.5f; I = 12; L = 3L; M = 3.5M; T = ""; D = DateOnly(2026, 1, 2); O = Some 0; V = ValueSome 0 } |]

    let private native (query: IQueryable<CoreRow> -> IQueryable<'T>) =
        use frame = DataFrame.ofRecords rows
        let native = query (frame.AsQueryable<CoreRow>())
        let report = (native :?> Kaminari.Samidare.IQueryExplainable).InspectPlan true
        Assert.False(report.IsFullFallback || report.HasClientPredicates || report.HasClientProjection || report.HasUdf, report.FormatReport())
        native |> List.ofSeq

    let private check (compiled: CoreRow -> 'T) (query: IQueryable<CoreRow> -> IQueryable<'T>) =
        Assert.Equal<'T list>(rows |> Array.map compiled |> List.ofArray, native query)

    /// Transcendental functions: the engine's library may differ in the last bits.
    let private checkClose (compiled: CoreRow -> float) (query: IQueryable<CoreRow> -> IQueryable<float>) =
        for expected, actual in List.zip (rows |> Array.map compiled |> List.ofArray) (native query) do
            Assert.Equal(expected, actual, 1e-12)

    [<Fact>]
    let ``Absolute value, sign and rounding`` () =
        check (fun r -> abs r.F) (fun s -> query { for r in s do select (abs r.F) })
        check (fun r -> abs r.S) (fun s -> query { for r in s do select (abs r.S) })
        check (fun r -> abs r.I) (fun s -> query { for r in s do select (abs r.I) })
        check (fun r -> abs r.L) (fun s -> query { for r in s do select (abs r.L) })
        check (fun r -> abs r.M) (fun s -> query { for r in s do select (abs r.M) })
        check (fun r -> sign r.I) (fun s -> query { for r in s do select (sign r.I) })
        check (fun r -> sign r.M) (fun s -> query { for r in s do select (sign r.M) })
        check (fun r -> round r.F) (fun s -> query { for r in s do select (round r.F) })
        check (fun r -> round r.S) (fun s -> query { for r in s do select (round r.S) })
        check (fun r -> round r.M) (fun s -> query { for r in s do select (round r.M) })
        check (fun r -> floor r.F) (fun s -> query { for r in s do select (floor r.F) })
        check (fun r -> floor r.S) (fun s -> query { for r in s do select (floor r.S) })
        check (fun r -> ceil r.F) (fun s -> query { for r in s do select (ceil r.F) })
        check (fun r -> ceil r.M) (fun s -> query { for r in s do select (ceil r.M) })
        check (fun r -> truncate r.F) (fun s -> query { for r in s do select (truncate r.F) })

    [<Fact>]
    let ``max and min`` () =
        check (fun r -> max r.F r.G) (fun s -> query { for r in s do select (max r.F r.G) })
        check (fun r -> min r.F r.G) (fun s -> query { for r in s do select (min r.F r.G) })
        check (fun r -> r.S |> max 0.0f |> min 2.0f) (fun s -> query { for r in s do select (r.S |> max 0.0f |> min 2.0f) })
        check (fun r -> max r.I 1) (fun s -> query { for r in s do select (max r.I 1) })
        check (fun r -> min r.L 1L) (fun s -> query { for r in s do select (min r.L 1L) })
        check (fun r -> max r.M 1M) (fun s -> query { for r in s do select (max r.M 1M) })
        let day = DateOnly(2026, 1, 3)
        check (fun r -> max r.D day) (fun s -> query { for r in s do select (max r.D day) })
        check (fun r -> min r.D day) (fun s -> query { for r in s do select (min r.D day) })

    [<Fact>]
    let ``Powers and transcendental functions`` () =
        check (fun r -> r.F ** 2.0) (fun s -> query { for r in s do select (r.F ** 2.0) })
        check (fun r -> sqrt r.F) (fun s -> query { for r in s do select (sqrt r.F) })
        check (fun r -> sqrt r.S) (fun s -> query { for r in s do select (sqrt r.S) })
        // Products, as FSharp.Core computes it: equal to the last bit, where a power is not.
        check (fun r -> pown (r.F + 0.137) 7) (fun s -> query { for r in s do select (pown (r.F + 0.137) 7) })
        check (fun r -> pown (r.S + 0.1f) 13) (fun s -> query { for r in s do select (pown (r.S + 0.1f) 13) })
        checkClose (fun r -> exp r.F) (fun s -> query { for r in s do select (exp r.F) })
        checkClose (fun r -> log r.F) (fun s -> query { for r in s do select (log r.F) })
        checkClose (fun r -> log10 r.F) (fun s -> query { for r in s do select (log10 r.F) })
        checkClose (fun r -> sin r.F + cos r.F + tan r.F) (fun s -> query { for r in s do select (sin r.F + cos r.F + tan r.F) })
        checkClose (fun r -> asin r.G + acos r.G + atan r.G) (fun s -> query { for r in s do select (asin r.G + acos r.G + atan r.G) })
        checkClose (fun r -> sinh r.F + cosh r.F + tanh r.F) (fun s -> query { for r in s do select (sinh r.F + cosh r.F + tanh r.F) })
        checkClose (fun r -> atan2 r.F 2.0) (fun s -> query { for r in s do select (atan2 r.F 2.0) })

    [<Fact>]
    let ``string, compare and id`` () =
        check (fun r -> string r.I) (fun s -> query { for r in s do select (string r.I) })
        check (fun r -> string (r.F * 1e20)) (fun s -> query { for r in s do select (string (r.F * 1e20)) })
        check (fun r -> string (r.S * 1e-9f)) (fun s -> query { for r in s do select (string (r.S * 1e-9f)) })
        check (fun r -> string r.D) (fun s -> query { for r in s do select (string r.D) })
        check (fun r -> string (r.I > 1)) (fun s -> query { for r in s do select (string (r.I > 1)) })
        check (fun r -> string r.T) (fun s -> query { for r in s do select (string r.T) })
        check (fun r -> compare r.I 0) (fun s -> query { for r in s do select (compare r.I 0) })
        check (fun r -> id r.I) (fun s -> query { for r in s do select (id r.I) })

    [<Fact>]
    let ``Options`` () =
        check (fun r -> Option.isSome r.O) (fun s -> query { for r in s do select (Option.isSome r.O) })
        check (fun r -> r.O |> Option.isNone) (fun s -> query { for r in s do select (r.O |> Option.isNone) })
        check (fun r -> r.O.IsSome) (fun s -> query { for r in s do select r.O.IsSome })
        check (fun r -> defaultArg r.O 9) (fun s -> query { for r in s do select (defaultArg r.O 9) })
        check (fun r -> Some r.I) (fun s -> query { for r in s do select (Some r.I) })
        check (fun r -> r.O |> Option.map (fun o -> o + 1)) (fun s -> query { for r in s do select (r.O |> Option.map (fun o -> o + 1)) })
        // A condition on a None is not evaluated: the result is None, not false.
        check (fun r -> r.O |> Option.map (fun o -> o > 1) |> Option.defaultValue true) (fun s -> query { for r in s do select (r.O |> Option.map (fun o -> o > 1) |> Option.defaultValue true) })
        check (fun r -> r.O |> Option.bind (fun o -> if o > 0 then Some(o * 2) else None)) (fun s -> query { for r in s do select (r.O |> Option.bind (fun o -> if o > 0 then Some(o * 2) else None)) })
        check (fun r -> ValueOption.isSome r.V) (fun s -> query { for r in s do select (ValueOption.isSome r.V) })
        check (fun r -> r.V |> ValueOption.defaultValue 3) (fun s -> query { for r in s do select (r.V |> ValueOption.defaultValue 3) })

    [<Fact>]
    let ``Over groups`` () =
        let expected =
            rows |> List.ofArray |> List.groupBy (fun r -> r.I > 0)
            |> List.map (fun (k, g) -> k, max (g |> List.sumBy (fun r -> r.I)) 5, abs (g |> List.map (fun r -> r.I) |> List.min), g |> List.sumBy (fun r -> max r.I 1))
        let actual =
            native (fun s -> query {
                for r in s do
                groupBy (r.I > 0) into g
                select (g.Key, max (g.Sum(fun r -> r.I)) 5, abs (g.Min(fun r -> r.I)), g.Sum(fun r -> max r.I 1)) })
        Assert.Equal<(bool * int * int * int) list>(expected, actual)
