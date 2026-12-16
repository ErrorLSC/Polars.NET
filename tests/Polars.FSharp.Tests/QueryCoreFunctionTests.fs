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

    // .NET's "F" and "N" formats of floats, decimals and integers, also in an F# interpolation with a .NET specifier.
    [<Fact>]
    let ``Fixed-point formats`` () =
        let invariant = Globalization.CultureInfo.InvariantCulture
        let german = Globalization.CultureInfo.GetCultureInfo "de-DE"
        check (fun r -> r.F.ToString("F2", invariant)) (fun s -> query { for r in s do select (r.F.ToString("F2", invariant)) })
        check (fun r -> r.G.ToString("N1", german)) (fun s -> query { for r in s do select (r.G.ToString("N1", german)) })
        check (fun r -> r.S.ToString("F3", invariant)) (fun s -> query { for r in s do select (r.S.ToString("F3", invariant)) })
        check (fun r -> r.M.ToString("N2", german)) (fun s -> query { for r in s do select (r.M.ToString("N2", german)) })
        check (fun r -> r.L.ToString("N0", invariant)) (fun s -> query { for r in s do select (r.L.ToString("N0", invariant)) })
        check (fun r -> String.Format(invariant, "{0:F1}|{1:N2}", r.F, r.I)) (fun s -> query { for r in s do select (String.Format(invariant, "{0:F1}|{1:N2}", r.F, r.I)) })

    // Predicates over the characters of a text, written the F# way: the engine splits the text into its characters. Seq.exists,
    // Seq.forall and Seq.distinct over a text failed in the engine ("casting from Utf8View to list"); String.exists and
    // String.forall were callbacks.
    [<Fact>]
    let ``Predicates over the characters of a text`` () =
        check (fun r -> String.forall Char.IsLetter r.T) (fun s -> query { for r in s do select (String.forall Char.IsLetter r.T) })
        check (fun r -> String.exists (fun c -> c = 'a') r.T) (fun s -> query { for r in s do select (String.exists (fun c -> c = 'a') r.T) })
        check (fun r -> r.T |> Seq.filter Char.IsUpper |> Seq.length) (fun s -> query { for r in s do select (r.T |> Seq.filter Char.IsUpper |> Seq.length) })
        check (fun r -> r.T |> Seq.exists Char.IsUpper) (fun s -> query { for r in s do select (r.T |> Seq.exists Char.IsUpper) })
        check (fun r -> r.T |> Seq.forall (fun c -> c <> 'b')) (fun s -> query { for r in s do select (r.T |> Seq.forall (fun c -> c <> 'b')) })
        check (fun r -> r.T |> Seq.distinct |> Seq.length) (fun s -> query { for r in s do select (r.T |> Seq.distinct |> Seq.length) })
        check (fun r -> r.T.Count(fun c -> Char.IsLetter c)) (fun s -> query { for r in s do select (r.T.Count(fun c -> Char.IsLetter c)) })

    // F#'s String functions read a null text as an empty one.
    [<Fact>]
    let ``String.forall and String.exists of a null text`` () =
        use frame = DataFrame.ofRecords [| { rows.[0] with T = null }; rows.[1] |]
        let answers = query { for r in frame.AsQueryable<CoreRow>() do select (String.forall Char.IsLetter r.T, String.exists Char.IsLetter r.T) } |> List.ofSeq
        Assert.Equal<(bool * bool) list>([ (true, false); (true, true) ], answers)

type TextRow = { Id: int; A: string; B: string }

/// <summary>
/// F#'s <c>max</c> and <c>min</c> of strings: in the engine, null the least as in F#; code points above U+FFFF in the
/// engine's order (see SEMANTICS.md, ordinal string order).
/// </summary>
module QueryStringMaxMinTests =

    let private native (rows: TextRow list) (query: IQueryable<TextRow> -> IQueryable<'T>) =
        use frame = DataFrame.ofRecords rows
        let native = query (frame.AsQueryable<TextRow>())
        let report = (native :?> Kaminari.Samidare.IQueryExplainable).InspectPlan true
        Assert.False(report.IsFullFallback || report.HasClientPredicates || report.HasClientProjection || report.HasUdf, report.FormatReport())
        native |> List.ofSeq

    [<Fact>]
    let ``Every pair, nulls and empty strings among them, gives what F# gives`` () =
        let values = [ null; ""; "a"; "A"; "ab"; "b"; "é"; "e\u0301"; "中"; "\uFF21"; "Zürich" ]
        let rows = List.allPairs values values |> List.mapi (fun i (a, b) -> { Id = i; A = a; B = b })
        let check (compiled: TextRow -> 'T) query = Assert.Equal<'T list>(List.map compiled rows, native rows query)
        check (fun r -> max r.A r.B) (fun s -> query { for r in s do sortBy r.Id; select (max r.A r.B) })
        check (fun r -> min r.A r.B) (fun s -> query { for r in s do sortBy r.Id; select (min r.A r.B) })
        check (fun r -> r.A |> max "a" |> min "b") (fun s -> query { for r in s do sortBy r.Id; select (r.A |> max "a" |> min "b") })
        check (fun r -> max (max r.A r.B) null) (fun s -> query { for r in s do sortBy r.Id; select (max (max r.A r.B) null) })
        Assert.Equal<int list>(
            rows |> List.filter (fun r -> min r.A r.B = "a") |> List.map _.Id,
            native rows (fun s -> query { for r in s do where (min r.A r.B = "a"); sortBy r.Id; select r.Id }))

    [<Fact>]
    let ``Beyond U+FFFF the order is of code points, as of the engine's comparisons and sorts`` () =
        let emoji, fullwidth = "\U0001F600", "\uFF21"
        let rows = [ { Id = 0; A = emoji; B = fullwidth }; { Id = 1; A = fullwidth; B = emoji } ]
        Assert.Equal(fullwidth, max emoji fullwidth) // F#: of UTF-16 code units
        Assert.Equal<string list>([ emoji; emoji ], native rows (fun s -> query { for r in s do sortBy r.Id; select (max r.A r.B) }))
        Assert.Equal<string list>([ fullwidth; fullwidth ], native rows (fun s -> query { for r in s do sortBy r.Id; select (min r.A r.B) }))
        Assert.Equal<int list>([ 0 ], native rows (fun s -> query { for r in s do where (r.A > r.B); select r.Id }))

type PowerRow = { Int: int; Long: int64; Short: int16; Byte: byte; UInt: uint32; ULong: uint64 }

/// <summary>
/// F#'s <c>pown</c> of integers: products in the engine, with the OverflowException F#'s checked products raise, and only
/// on the rows the query reaches.
/// </summary>
module QueryIntegerPowerTests =

    let private row i l = { Int = i; Long = l; Short = 0s; Byte = 0uy; UInt = 0u; ULong = 0UL }

    let private rows =
        [ { Int = -3; Long = 7L; Short = -5s; Byte = 2uy; UInt = 3u; ULong = 5UL }
          { Int = 0; Long = -9L; Short = 4s; Byte = 0uy; UInt = 0u; ULong = 0UL }
          { Int = 12; Long = 1L; Short = 1s; Byte = 3uy; UInt = 7u; ULong = 9UL } ]

    let private native (rows: PowerRow list) (query: IQueryable<PowerRow> -> IQueryable<'T>) =
        use frame = DataFrame.ofRecords rows
        let native = query (frame.AsQueryable<PowerRow>())
        let report = (native :?> Kaminari.Samidare.IQueryExplainable).InspectPlan true
        Assert.False(report.IsFullFallback || report.HasClientPredicates || report.HasClientProjection || report.HasUdf, report.FormatReport())
        native |> List.ofSeq

    [<Fact>]
    let ``Every integer type`` () =
        Assert.Equal<int list>([ for r in rows -> pown r.Int 3 ], native rows (fun s -> query { for r in s do select (pown r.Int 3) }))
        Assert.Equal<int64 list>([ for r in rows -> pown r.Long 5 ], native rows (fun s -> query { for r in s do select (pown r.Long 5) }))
        Assert.Equal<int16 list>([ for r in rows -> pown r.Short 4 ], native rows (fun s -> query { for r in s do select (pown r.Short 4) }))
        Assert.Equal<byte list>([ for r in rows -> pown r.Byte 5 ], native rows (fun s -> query { for r in s do select (pown r.Byte 5) }))
        Assert.Equal<uint32 list>([ for r in rows -> pown r.UInt 6 ], native rows (fun s -> query { for r in s do select (pown r.UInt 6) }))
        Assert.Equal<uint64 list>([ for r in rows -> pown r.ULong 20 ], native rows (fun s -> query { for r in s do select (pown r.ULong 20) }))

    /// The greatest root whose n-th power is at most `limit`.
    let private root (limit: bigint) n =
        Seq.initInfinite (fun i -> bigint (Math.Pow(float limit, 1.0 / float n)) + 2I - bigint i) |> Seq.find (fun r -> bigint.Pow(r, n) <= limit)

    [<Fact>]
    let ``At the edges of the range, for every exponent`` () =
        for n in 2 .. 32 do
            for negative in [ false; true ] do
                // MinValue itself is an odd power's: (-2097152)^3 = Int64.MinValue.
                let limit (greatest: bigint) = if negative && n % 2 = 1 then greatest + 1I else greatest
                let sign = if negative then -1I else 1I
                let int, long = root (limit (bigint Int32.MaxValue)) n, root (limit (bigint Int64.MaxValue)) n
                let within, beyond = row (int32 (sign * int)) (int64 (sign * long)), row (int32 (sign * (int + 1I))) (int64 (sign * (long + 1I)))
                Assert.Equal<int list>([ pown within.Int n ], native [ within ] (fun s -> query { for r in s do select (pown r.Int n) }))
                Assert.Equal<int64 list>([ pown within.Long n ], native [ within ] (fun s -> query { for r in s do select (pown r.Long n) }))
                Assert.Throws<OverflowException>(fun () -> native [ beyond ] (fun s -> query { for r in s do select (pown r.Int n) }) |> ignore) |> ignore
                Assert.Throws<OverflowException>(fun () -> native [ beyond ] (fun s -> query { for r in s do select (pown r.Long n) }) |> ignore) |> ignore

    [<Fact>]
    let ``Only rows the query reaches raise`` () =
        let withBig = rows @ [ row Int32.MaxValue Int64.MaxValue ]
        Assert.Equal<int list>([ -27; 0; 1728; -7 ], native withBig (fun s -> query { for r in s do select (if r.Int < 100 then pown r.Int 3 else -7) }))
        Assert.Equal<int list>([ -27; 0; 1728 ], native withBig (fun s -> query { for r in s do where (r.Int < 100); select (pown r.Int 3) }))
        Assert.Equal<int list>([ 12 ], native withBig (fun s -> query { for r in s do where (r.Int < 100 && pown r.Int 3 > 0); select r.Int }))
        Assert.Equal<int list>([ 12 ], native withBig (fun s -> query { for r in s do where (r.Int < 100); where (pown r.Int 3 > 0); select r.Int }))
        Assert.Throws<OverflowException>(fun () -> native withBig (fun s -> query { for r in s do where (pown r.Long 2 > 0L); select r.Int }) |> ignore) |> ignore
