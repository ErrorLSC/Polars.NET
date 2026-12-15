module Polars.FSharp.Linq.Fuzz.Program

open System
open System.Collections.Generic
open System.Linq
open System.Reflection
open Polars.FSharp
open Polars.FSharp.Query
open Polars.NET.Core.Exceptions
open Polars.FSharp.Linq.Fuzz

type Kind =
    | Same = 0
    | Refused = 1
    | Throws = 2
    | Order = 3
    | Differs = 4
    | RefThrows = 5

let private make (r: Random) : Data =
    let pick (values: 'a[]) = values[r.Next values.Length]
    let row id : Row =
        { Id = id; K = r.Next(0, 5); N = pick [| None; None; Some 0; Some 1; Some 2; Some 3; Some 7 |]
          D = pick [| -2.5; 0.0; 0.5; 1.0; 2.5; nan |]; F = pick [| None; Some 0.5; Some 1.0; Some 2.5; Some nan |]
          S = pick [| ""; "a"; "ab"; "b"; "B" |]; T = pick [| None; Some ""; Some "a"; Some "ab"; Some "b" |]
          V = pick [| ValueNone; ValueSome 0; ValueSome 1; ValueSome 4 |]; E = pick [| Level.Low; Level.Mid; Level.High |]
          B = (r.Next 2 = 0); Day = pick [| DateOnly(2024, 1, 31); DateOnly(2024, 2, 1); DateOnly(2023, 12, 31) |]; M = pick [| 0m; 1.5m; 2.25m; -3m |] }
    let rows = Array.init (pick [| 0; 1; 5; 9; 12 |]) row
    // Some rows are in both.
    let others = [| yield! rows |> Array.filter (fun _ -> r.Next 3 = 0); yield! Array.init (r.Next(0, 6)) (fun i -> row (20 + i)) |]
    let item id : Item =
        { Id = id; K = r.Next(0, 4); Tags = List.init (r.Next(0, 4)) (fun _ -> pick [| "a"; "b"; "ab"; "" |]); Nums = Array.init (r.Next(0, 4)) (fun _ -> r.Next(0, 4))
          Opts = List.init (r.Next(0, 3)) (fun _ -> pick [| None; Some 1; Some 2 |]); At = { X = r.Next(0, 3); Y = pick [| None; Some "a"; Some "b" |] }
          Maybe = (if r.Next 2 = 0 then None else Some { X = r.Next(0, 3); Y = pick [| None; Some "a"; Some "b" |] }) }
    let line id : Line =
        { Id = id; SaleId = pick [| 0; 1; 2; 3; 5; 8; 11; 20; 21; 40 |]; ShopId = pick [| None; Some 0; Some 1; Some 2; Some 3; Some 7 |]
          Amount = pick [| -1.0; 0.0; 0.5; 2.0; 2.0; nan |]; Note = pick [| None; Some ""; Some "a"; Some "b" |] }
    { Rows = rows; Others = others; Items = Array.init (pick [| 0; 1; 4; 8 |]) item; Lines = Array.init (pick [| 0; 1; 4; 7; 10 |]) line
      Shops = Array.init (r.Next(0, 5)) (fun i -> { Id = i; Name = pick [| "one"; "two"; "three" |]; W = pick [| None; Some 1; Some 2; Some 3 |] }) }

let rec private cause (e: exn) =
    match e with
    | :? AggregateException | :? TargetInvocationException when not (isNull e.InnerException) -> cause e.InnerException
    | _ -> e

let private sorted (text: string) = String(text.ToCharArray() |> Array.sort)

let private run (data: Data) (steps: Step list) (last: End) : struct (Kind * string * string) =
    let overItems = last.EndFile = "Items.fs"
    let over (s: Sources) = last.Read s (steps |> List.fold (fun rows step -> step.Run s rows) (if overItems then box s.I else box s.Q))
    let inMemory () =
        over { Q = data.Rows.AsQueryable(); O = data.Others.AsQueryable(); Y = data.Shops.AsQueryable(); I = data.Items.AsQueryable(); L = data.Lines.AsQueryable() }
    match (try Ok(inMemory ()) with e -> Error((cause e).GetType().Name)) with
    | Error name -> Kind.RefThrows, name, ""
    | Ok want ->
        use rows = DataFrame.ofRecords data.Rows
        use others = DataFrame.ofRecords data.Others
        use shops = DataFrame.ofRecords data.Shops
        use items = DataFrame.ofRecords data.Items
        use lines = DataFrame.ofRecords data.Lines
        try
            let got =
                over { Q = rows.AsQueryable<Row>(); O = others.AsQueryable<Row>(); Y = shops.AsQueryable<Shop>(); I = items.AsQueryable<Item>(); L = lines.AsQueryable<Line>() }
            (if got = want then Kind.Same elif sorted got = sorted want then Kind.Order else Kind.Differs), want, got
        with e ->
            let e = cause e
            (if e :? PolarsPushdownException then Kind.Refused else Kind.Throws), want, $"""{e.GetType().Name}: {e.Message.ReplaceLineEndings " "}"""

let private without i (items: 'a[]) = Array.removeAt i items

/// The smallest of the steps and rows with the same kind of outcome.
let private shrink (data: Data) (steps: Step list) (last: End) (kind: Kind) =
    let holds data steps = let struct (k, _, _) = run data steps last in k = kind
    let mutable steps, data = steps, data
    for i in steps.Length - 1 .. -1 .. 0 do
        let fewer = List.removeAt i steps
        if holds data fewer then steps <- fewer
    // A refusal does not depend on the rows; its query is run again for each row left out, which costs a compilation.
    for _ in 1 .. (if kind = Kind.Refused then 0 else 2) do
        for i in data.Rows.Length - 1 .. -1 .. 0 do
            let fewer = { data with Rows = without i data.Rows }
            if holds fewer steps then data <- fewer
        for i in data.Others.Length - 1 .. -1 .. 0 do
            let fewer = { data with Others = without i data.Others }
            if holds fewer steps then data <- fewer
        for i in data.Items.Length - 1 .. -1 .. 0 do
            let fewer = { data with Items = without i data.Items }
            if holds fewer steps then data <- fewer
        for i in data.Shops.Length - 1 .. -1 .. 0 do
            let fewer = { data with Shops = without i data.Shops }
            if holds fewer steps then data <- fewer
        for i in data.Lines.Length - 1 .. -1 .. 0 do
            let fewer = { data with Lines = without i data.Lines }
            if holds fewer steps then data <- fewer
    data, steps

/// FUZZ_FULL=1 shows whole messages.
let private cut (text: string) =
    if text.Length > 600 && isNull (Environment.GetEnvironmentVariable "FUZZ_FULL") then text[..599] + ".." else text

/// <summary>
/// F# query shapes over the engine and over the records in memory, compared as text, in order. Usage:
/// <c>each &lt;seeds&gt;</c> (every step and every end alone) or <c>&lt;seed&gt; &lt;count&gt; [show-refused]</c> (random chains of steps).
/// A failure is made smaller by leaving out steps and rows.
/// </summary>
[<EntryPoint>]
let main args =
    let findings = Dictionary<string, struct (int * string)>()
    let kinds = Dictionary<Kind, int>()
    let showRefused = args |> Array.contains "show-refused"
    let test (label: string) (data: Data) (steps: Step list) (last: End) =
        // FUZZ_TRACE=1 names each case before it runs, to find one that does not end.
        if not (isNull (Environment.GetEnvironmentVariable "FUZZ_TRACE")) then
            eprintfn "%s: %s => %s" label (String.Join(" -> ", [ for s in steps -> $"{s.File}:{s.Line}" ])) $"{last.EndFile}:{last.EndLine}"
        let struct (kind, _, _) = run data steps last
        kinds[kind] <- kinds.GetValueOrDefault kind + 1
        if kind <> Kind.Same && kind <> Kind.RefThrows && (kind <> Kind.Refused || showRefused) then
            let data, steps = shrink data steps last kind
            let struct (_, want, got) = run data steps last
            let shape = String.Join("\n     ", [ for s in steps -> Source.line s.File s.Line ]) + $"\n  => {Source.line last.EndFile last.EndLine}"
            let key = $"{kind}{shape}"
            match findings.TryGetValue key with
            | true, struct (n, report) -> findings[key] <- struct (n + 1, report)
            | _ ->
                findings[key] <- struct (1, $"{kind} ({label})\n     {shape}\n  q {Text.ofValue data.Rows}\n  o {Text.ofValue data.Others}\n  y {Text.ofValue data.Shops}\n  i {Text.ofValue data.Items}\n  l {Text.ofValue data.Lines}\n  want {cut want}\n  got  {cut got}")
    if args[0] = "each" then
        for seed in 1 .. int args[1] do
            for step in Rows.steps do test $"each {seed}" (make (Random seed)) [ step ] Rows.ends[0]
            for last in Rows.ends do test $"each {seed}" (make (Random seed)) [] last
            for made in Records.makes do
                for last in Records.ends do test $"each {seed}" (make (Random seed)) [ made ] last
            for step in Records.steps do test $"each {seed}" (make (Random seed)) [ Records.makes[1]; step ] Records.ends[0]
            for step in Items.steps do test $"each {seed}" (make (Random seed)) [ step ] Items.ends[0]
            for last in Items.ends do test $"each {seed}" (make (Random seed)) [] last
            for step in Joins.steps do test $"each {seed}" (make (Random seed)) [ step ] Rows.ends[0]
            for last in Joins.ends do test $"each {seed}" (make (Random seed)) [] last
            for made in Joins.makes do
                for last in Records.ends do test $"each {seed}" (make (Random seed)) [ made ] last
    else
        // `<seed> <count> [show-refused] [from=<case>]`: the cases from that one on.
        let first = args |> Array.tryPick (fun a -> if a.StartsWith "from=" then Some(int (a.Substring 5)) else None) |> Option.defaultValue 0
        let seed, count = int64 args[0], int args[1]
        for i in first .. first + count - 1 do
            let r = Random(int32 (seed * 1_000_003L + int64 i))
            let data = make r
            let chosen most (steps: Step[]) = List.init (r.Next(0, most + 1)) (fun _ -> steps[r.Next steps.Length])
            let steps, (ends: End[]) =
                // Joins: steps of rows, then an end of joins, or records made by joins and their steps.
                let overRows = Array.append Rows.steps Joins.steps
                match r.Next 7 with
                | 5 -> chosen 3 overRows, Joins.ends
                | 6 -> chosen 2 overRows @ [ Joins.makes[r.Next Joins.makes.Length] ] @ chosen 3 Records.steps, Records.ends
                | 0 -> chosen 3 Items.steps, Items.ends
                | 1 | 2 -> chosen 2 Rows.steps @ [ Records.makes[r.Next Records.makes.Length] ] @ chosen 3 Records.steps, Records.ends
                | _ -> chosen 4 Rows.steps, Rows.ends
            test $"seed {seed}, case {i}" data steps ends[r.Next ends.Length]
    let counts = String.Join(" ", kinds |> Seq.sortBy _.Key |> Seq.map (fun k -> $"{k.Key}={k.Value}"))
    printfn $"""FSTEPS {String.Join(" ", args)}: {counts}; {findings.Count} findings"""
    for struct (n, report) in findings.Values |> Seq.sortByDescending (fun struct (n, _) -> n) do
        printfn $"\n--- x{n} {report}"
    0
