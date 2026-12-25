/// Contract: the rows of a plan come in the order KnownOrder derives for it (Passes/KnownOrder.fs), on every engine:
/// a stable Sort of them by that order moves no row. The optimizer drops such a Sort (KnownOrder.dropRedundantSorts),
/// so the derivation is checked by running plans, generated ones and a few written out, and the pass by running each
/// plan with and without the Sorts it takes out: on a few rows, and on tables of several batches and morsels.
module Polars.NET.Linq.Conformance.Tests.KnownOrderConformance

open System
open System.Collections.Generic
open System.Globalization
open System.Diagnostics
open System.IO
open System.Threading
open Apache.Arrow.Types
open Xunit
open Kaminari.Inazuma
open Polars.NET.Core.Enums
open Polars.NET.Core.Wrappers
open Polars.NET.Core.Linq.Backend
open Kaminari.Samidare.IR
open Kaminari.Samidare.IR.Passes

type OA = { Id: int64; K: int64; N: Nullable<int64>; S: string; X: Nullable<double> }
type OB = { BId: int64; BK: int64; BN: Nullable<int64>; BS: string }

// ---- The tables: few values, so that keys tie, with nulls, NaN and both zeros ----

let private texts = [| "a"; "b"; "ab"; "B"; ""; "c"; "é" |]

let private rowsA (seed: int) (count: int) : OA list =
    let random = Random seed
    let ids = [| 1L .. int64 count |]
    random.Shuffle ids
    let floats = [| -1.5; -0.0; 0.0; 0.5; 2.0; Double.NaN; Double.NaN; -0.0; 0.0 |]
    [ for id in ids ->
          { Id = id
            K = int64 (random.Next 5)
            N = if random.Next 4 = 0 then Nullable() else Nullable(int64 (random.Next 4))
            S = texts[random.Next texts.Length]
            X = if random.Next 5 = 0 then Nullable() else Nullable floats[random.Next floats.Length] } ]

let private rowsB (seed: int) (count: int) : OB list =
    let random = Random seed
    let ids = [| 1L .. int64 count |]
    random.Shuffle ids
    [ for id in ids ->
          { BId = id
            BK = int64 (random.Next 5)
            BN = if random.Next 4 = 0 then Nullable() else Nullable(int64 (random.Next 4))
            BS = texts[random.Next texts.Length] } ]

let private nullable (nullsLast: bool) (compareValues: 'T -> 'T -> int) (a: Nullable<'T>) (b: Nullable<'T>) =
    match a.HasValue, b.HasValue with
    | true, true -> compareValues a.Value b.Value
    | false, false -> 0
    | aHas, _ -> if aHas = nullsLast then -1 else 1

/// The IR's order of floating values: NaN above every number; the two zeros are one value.
let private compareFloats (a: float) (b: float) =
    match Double.IsNaN a, Double.IsNaN b with
    | true, true -> 0
    | true, false -> 1
    | false, true -> -1
    | _ -> compare a b

let private by (comparers: ('T -> 'T -> int) list) (rows: 'T list) : 'T array =
    rows |> List.sortWith (fun a b -> comparers |> List.tryPick (fun c -> match c a b with 0 -> None | r -> Some r) |> Option.defaultValue 0) |> Array.ofList

/// By K, then N descending with nulls last, then Id.
let private a1: OA array = rowsA 11 32 |> by [ (fun a b -> compare a.K b.K); (fun a b -> nullable true (fun x y -> compare y x) a.N b.N); (fun a b -> compare a.Id b.Id) ]

/// By N with nulls first, then S descending, then Id.
let private a2: OA array =
    rowsA 12 28 |> by [ (fun a b -> nullable false compare a.N b.N); (fun a b -> String.CompareOrdinal(b.S, a.S)); (fun a b -> compare a.Id b.Id) ]

/// In no order.
let private a3: OA array = rowsA 13 30 |> Array.ofList

/// By X with nulls first, then Id. Among the zeros, the negative ones come first, with the lower Ids: in order whether
/// a sort takes the two zeros for one value (as the IR says) or not.
let private a4: OA array =
    let sorted = rowsA 14 32 |> by [ (fun a b -> nullable false compareFloats a.X b.X); (fun a b -> compare a.Id b.Id) ]
    let zeros = sorted |> Array.indexed |> Array.filter (fun (_, r) -> r.X.HasValue && r.X.Value = 0.0) |> Array.map fst
    zeros |> Array.iteri (fun at i -> sorted[i] <- { sorted[i] with X = Nullable(if at < zeros.Length / 2 then -0.0 else 0.0) })
    sorted

/// By BK descending, then BId.
let private b1: OB array = rowsB 15 24 |> by [ (fun a b -> compare b.BK a.BK); (fun a b -> compare a.BId b.BId) ]

/// In no order.
let private b2: OB array = rowsB 16 20 |> Array.ofList

let private sources: SourceBinding array =
    [| SourceBinding.InMemory(a1, typeof<OA>)
       SourceBinding.InMemory(a2, typeof<OA>)
       SourceBinding.InMemory(a3, typeof<OA>)
       SourceBinding.InMemory(a4, typeof<OA>)
       SourceBinding.InMemory(b1, typeof<OB>)
       SourceBinding.InMemory(b2, typeof<OB>) |]

let private key (column: string) (descending: bool) (nullsLast: bool voption) : ColumnOrder = { Column = column; Descending = descending; NullsLast = nullsLast }

/// What each slot's rows are sorted by: a NullsLast where the column holds nulls, ValueNone where it holds none.
let private declared: ColumnOrder list array =
    [| [ key "K" false ValueNone; key "N" true (ValueSome true); key "Id" false ValueNone ]
       [ key "N" false (ValueSome false); key "S" true ValueNone; key "Id" false ValueNone ]
       []
       [ key "X" false (ValueSome false); key "Id" false ValueNone ]
       [ key "BK" true ValueNone; key "BId" false ValueNone ]
       [] |]

let private factsOf (declared: ColumnOrder list array) : OrderFacts =
    { SourceOrder =
        (fun source ->
            match source with
            | LogicalPlanSource.Slot slot when slot >= 0 && slot < declared.Length -> declared[slot]
            | _ -> [])
      StableSorts = true
      UnorderedJoinsKeepLeft = false
      KeepsOrder = (fun _ -> false)
      LeftOut = fun _ -> false }

let private facts: OrderFacts = factsOf declared

/// The same as the tables say it to the engine (ISourceOrdering), which checks it where a plan leans on it: a key
/// without nulls with either place for them.
let private said: (string * Kaminari.Sazanami.Ordering.SortKey) list array =
    declared
    |> Array.map (List.map (fun o -> o.Column, Kaminari.Sazanami.Ordering.SortKey(o.Descending, (match o.NullsLast with ValueSome last -> not last | ValueNone -> false))))

/// What dropRedundantSorts knows: no source says an order, the Sorts of the plan make them all.
let private noSources: OrderFacts = factsOf [||]

/// A slot's columns, as Tables.Scan gives them.
let private fieldsOf (slot: int) : LogicalField list =
    match sources[slot] with
    | SourceBinding.InMemory(_, rowType) ->
        (LogicalSchema.OfFields
            [ for p in rowType.GetProperties() -> p.Name, LogicalTypes.tryOfClrType p.PropertyType |> Option.defaultValue LogicalType.Unknown ])
            .Fields
    | SourceBinding.Table source -> invalidOp ("The table " + source.Name + " is not in memory.")

let private scan (slot: int) : LogicalPlan = LogicalPlan.Scan(LogicalPlanSource.Slot slot, { Fields = fieldsOf slot })

// ---- The check ----

let private normalize (v: obj) : obj =
    match v with
    | null -> null
    | :? sbyte | :? int16 | :? int32 | :? int64 | :? byte | :? uint16 | :? uint32 | :? uint64 -> box (Convert.ToInt64 v)
    | :? single | :? double -> box (Convert.ToDouble v)
    | other -> other

let private normalizeRows (rows: obj list list) : obj array list = rows |> List.map (List.map normalize >> Array.ofList)

// Object.Equals, not F# `=`: a boxed NaN equals NaN.
let private sameRows (a: obj array list) (b: obj array list) =
    a.Length = b.Length && List.forall2 (fun (x: obj array) (y: obj array) -> x.Length = y.Length && Array.forall2 (fun (u: obj) v -> Object.Equals(u, v)) x y) a b

let private valueText (v: obj) =
    match v with
    | null -> "null"
    | :? double as d when d = 0.0 && Double.IsNegative d -> "-0.0"
    | v -> Convert.ToString(v, CultureInfo.InvariantCulture)

let private rowsText (rows: obj array list) =
    let shown = rows |> List.truncate 60 |> List.map (fun r -> "    [" + (r |> Array.map valueText |> String.concat ", ") + "]")
    String.concat "\n" (if rows.Length > 60 then shown @ [ "    ... " + string rows.Length + " rows" ] else shown)

let private orderText (known: ColumnOrder list) =
    let one (o: ColumnOrder) =
        o.Column
        + (if o.Descending then " desc" else " asc")
        + (match o.NullsLast with
           | ValueNone -> " (no null)"
           | ValueSome true -> " nulls last"
           | ValueSome false -> " nulls first")
    "[" + (known |> List.map one |> String.concat "; ") + "]"

let rec private exists (test: LogicalPlan -> bool) (plan: LogicalPlan) : bool = test plan || LogicalPlanOps.getInputs plan |> List.exists (exists test)

/// Whether a node of the plan gives its rows in no stated order: two runs of the plan may then differ, in the order
/// of their rows and (a Limit, a Distinct or a join above) in the rows themselves. (An ordered Distinct keeping any of
/// equal rows keeps the first, by the IR: it is no such node.)
let private hasUnorderedNode (plan: LogicalPlan) =
    plan
    |> exists (fun node ->
        match node with
        | LogicalPlan.Join(_, _, _, _, _, _, _, _, false)
        | LogicalPlan.GroupBy(_, _, _, _, false)
        | LogicalPlan.Distinct(_, _, _, false) -> true
        | _ -> false)

/// The second oracle, without an engine: how two values of a key compare, where this file can tell (integers, texts
/// and booleans; of floating values only that equal ones tie: their order is left to the engine's Sort).
let private compareValues (order: ColumnOrder) (a: obj) (b: obj) : int option =
    let directed (c: int) = Some(if order.Descending then -c else c)
    match a, b with
    | null, null -> Some 0
    | null, _
    | _, null -> order.NullsLast |> ValueOption.toOption |> Option.map (fun last -> if isNull a = last then 1 else -1)
    | (:? int64 as x), (:? int64 as y) -> directed (compare x y)
    | (:? string as x), (:? string as y) -> directed (String.CompareOrdinal(x, y))
    | (:? bool as x), (:? bool as y) -> directed (compare x y)
    | _ -> if Object.Equals(a, b) then Some 0 else None

let private indexName = "__row"

type private Verdict =
    /// The rows are in the known order; `sorted` when an engine's Sort was asked (the order is not empty).
    | Holds of sorted: bool
    /// Inazuma does not run the plan, or the Sort over it.
    | Refused of reason: string
    | Threw of error: exn
    | Breaks of what: string

/// Runs the plan and checks its rows against its known order.
let private check (facts: OrderFacts) (engine: IIrEngine) (plan: LogicalPlan) : Verdict =
    let known = KnownOrder.ofPlan facts plan
    let columns = (SchemaInference.inferPlanSchema plan).ColumnNames
    try
        let result = engine.Execute(plan, sources)
        let rows = normalizeRows result.Rows
        let broken (what: string) =
            Breaks(what + "\nknown order " + orderText known + "\ncolumns [" + String.concat "; " result.Columns + "]\nrows of the plan:\n" + rowsText rows)
        if result.Columns <> columns then broken ("the columns are not the inferred ones, [" + String.concat "; " columns + "]")
        elif known |> List.exists (fun o -> not (List.contains o.Column columns)) then broken "the order names a column the plan does not give"
        elif (known |> List.distinctBy (fun o -> o.Column)).Length <> known.Length then broken "the order names a column twice"
        else
            let keys = known |> List.map (fun o -> o, List.findIndex ((=) o.Column) columns)
            let withNull = keys |> List.tryFind (fun (o, at) -> o.NullsLast.IsNone && rows |> List.exists (fun r -> isNull r[at]))
            let rec inOrder (keys: (ColumnOrder * int) list) (a: obj array) (b: obj array) =
                match keys with
                | [] -> true
                | (o, at) :: rest ->
                    match compareValues o a[at] b[at] with
                    | Some 0 -> inOrder rest a b
                    | Some c -> c < 0
                    | None -> true
            let outOfOrder = rows |> List.pairwise |> List.tryFindIndex (fun (a, b) -> not (inOrder keys a b))
            match withNull, outOfOrder with
            | Some(o, _), _ -> broken ("the order says " + o.Column + " holds no null, and it holds one")
            | _, Some at -> broken ("rows " + string at + " and " + string (at + 1) + " are not in the known order (compared here, without an engine)")
            | _ when known.IsEmpty -> Holds false
            | _ ->
                // A key without nulls must be in order wherever a Sort puts nulls.
                let placements = if known |> List.exists (fun o -> o.NullsLast.IsNone) then [ false; true ] else [ false ]
                let orders (ifNone: bool) : SortOrder list =
                    known |> List.map (fun o -> { Expr = col o.Column; Descending = o.Descending; NullsLast = ValueOption.defaultValue ifNone o.NullsLast })
                let deterministic = not (hasUnorderedNode plan)
                placements
                |> List.tryPick (fun ifNone ->
                    // In one run, so that a plan whose rows come in no stated order is compared with itself: the rows are
                    // numbered as they come, and the Sort must leave the numbers as they are.
                    let numbered = engine.Execute(LogicalPlan.Sort(LogicalPlan.WithRowIndex(plan, indexName, None), orders ifNone), sources)
                    let at = List.findIndex ((=) indexName) numbered.Columns
                    let numbers = numbered.Rows |> List.map (fun r -> normalize (List.item at r))
                    let moved = numbers |> List.indexed |> List.exists (fun (i, v) -> not (Object.Equals(v, box (int64 i))))
                    if moved || (deterministic && numbers.Length <> rows.Length) then
                        Some(
                            broken (
                                "a Sort by the known order (nulls " + (if ifNone then "last" else "first") + " for keys without) moves rows; the numbers of the rows after it: ["
                                + (numbers |> List.map valueText |> String.concat ", ") + "]"
                            )
                        )
                    elif deterministic then
                        // The property as stated: the plan's rows are those of a Sort of the plan.
                        let sorted = normalizeRows (engine.Execute(LogicalPlan.Sort(plan, orders ifNone), sources)).Rows
                        if sameRows rows sorted then None
                        else Some(broken ("the rows of a Sort of the plan by the known order differ from the plan's:\n" + rowsText sorted))
                    else
                        None)
                |> Option.defaultValue (Holds true)
    with
    | :? UnsupportedPlanException as e -> Refused(String.concat "; " e.Parts)
    | e -> Threw e

/// The smallest input of a plan that breaks too.
let rec private smallestBreaking (facts: OrderFacts) (engine: IIrEngine) (plan: LogicalPlan) : LogicalPlan =
    LogicalPlanOps.getInputs plan
    |> List.tryPick (fun input ->
        match check facts engine input with
        | Breaks _ -> Some(smallestBreaking facts engine input)
        | _ -> None)
    |> Option.defaultValue plan

/// The plan's rows with every Sort of it run, to hold those of the plan without its redundant Sorts against: Inazuma,
/// left to itself, leaves such Sorts out as the pass does, and would be held against itself.
let private withEverySort (engine: IIrEngine) (plan: LogicalPlan) (sources: SourceBinding array) : ResultTable =
    match engine with
    | :? InazumaEngine -> InazumaEngine.RunEverySort(plan, sources)
    | _ -> engine.Execute(plan, sources)

let private holdsOn (engine: IIrEngine) (plan: LogicalPlan) =
    match check facts engine plan with
    | Holds _ -> ()
    | Refused reason -> Assert.Fail(engine.Name + " refuses the plan: " + reason + "\n" + LogicalPlanOps.formatPlan plan)
    | Threw e -> Assert.Fail(engine.Name + " fails: " + string e + "\n" + LogicalPlanOps.formatPlan plan)
    | Breaks what -> Assert.Fail(engine.Name + ": " + what + "\nplan\n" + LogicalPlanOps.formatPlan plan)

/// The plan has this known order, and its rows are in it on every engine.
let private holds (expected: ColumnOrder list) (plan: LogicalPlan) =
    Assert.Equal<ColumnOrder list>(expected, KnownOrder.ofPlan facts plan)
    for engine in Engines.all do
        holdsOn engine plan

// ---- What a run found, for the reader: appended to the file KNOWN_ORDER_OUT names ----

let private out = Environment.GetEnvironmentVariable "KNOWN_ORDER_OUT"

// The tests of one module run one after another: nothing else writes the file.
let private note (text: string) =
    if not (String.IsNullOrEmpty out) then File.AppendAllText(out, text + "\n")

// ---- Plans written out ----

[<Fact>]
let ``A source's rows are in the order it declares`` () =
    Assert.True((a4 |> Array.filter (fun r -> r.X.HasValue && r.X.Value = 0.0)).Length >= 4, "the table sorted by X holds both zeros")
    for slot in 0 .. sources.Length - 1 do
        holds declared[slot] (scan slot)

/// A scan reads the leading columns of its source's order, up to the first it does not read.
[<Fact>]
let ``A scan of fewer columns keeps the order up to the first column it does not read`` () =
    let reading (slot: int) (names: string list) = LogicalPlan.Scan(LogicalPlanSource.Slot slot, { Fields = fieldsOf slot |> List.filter (fun f -> List.contains f.Name names) })
    // The Polars backend takes a scan of rows in memory with all their columns only (it refuses another schema), so
    // such a scan runs on Inazuma alone, and on both engines as a Project of the columns.
    let both (expected: ColumnOrder list) (names: string list) =
        Assert.Equal<ColumnOrder list>(expected, KnownOrder.ofPlan facts (reading 0 names))
        holdsOn (InazumaEngine()) (reading 0 names)
        holds expected (project (scan 0) [ for f in fieldsOf 0 do if List.contains f.Name names then f.Name, col f.Name ])
    both [ key "K" false ValueNone; key "N" true (ValueSome true) ] [ "K"; "N"; "S" ]
    both [ key "K" false ValueNone ] [ "Id"; "K"; "X" ]
    both [] [ "Id"; "N"; "S" ]

[<Fact>]
let ``A Sort over a declared order: its keys, then the source's among ties`` () =
    let sort (orders: SortOrder list) = LogicalPlan.Sort(scan 0, orders)
    // Descending, nulls last: the ties of N keep the source's K, then Id.
    holds [ key "N" true (ValueSome true); key "K" false ValueNone; key "Id" false ValueNone ] (sort [ { Expr = col "N"; Descending = true; NullsLast = true } ])
    holds [ key "N" false (ValueSome true); key "K" false ValueNone; key "Id" false ValueNone ] (sort [ { Expr = col "N"; Descending = false; NullsLast = true } ])
    // A key the source has in another direction: the Sort's stands, the source's later keys follow.
    holds [ key "K" true ValueNone; key "N" true (ValueSome true); key "Id" false ValueNone ] (sort [ { Expr = col "K"; Descending = true; NullsLast = false } ])
    holds [ key "S" true (ValueSome true); key "K" true ValueNone; key "N" true (ValueSome true); key "Id" false ValueNone ]
        (sort [ { Expr = col "S"; Descending = true; NullsLast = true }; { Expr = col "K"; Descending = true; NullsLast = false }; { Expr = col "S"; Descending = false; NullsLast = false } ])
    // An expression ends the list, and with it what the input's order adds.
    holds [ key "S" false (ValueSome false) ] (sort [ asc (col "S"); asc (bin BinaryOp.Add (col "K") (i64 1L)); asc (col "Id") ])

/// Where an engine's Sort puts NaN, the zeros and nulls: the order a source declares over a floating column is this one.
[<Fact>]
let ``A Sort of floating values puts NaN last and takes the zeros for one value`` () =
    for descending in [ false; true ] do
        let plan = project (LogicalPlan.Sort(scan 2, [ { Expr = col "X"; Descending = descending; NullsLast = false } ])) [ "Id", col "Id"; "X", col "X" ]
        let expected =
            a3
            |> List.ofArray
            |> List.sortWith (fun a b -> nullable false (fun x y -> if descending then compareFloats y x else compareFloats x y) a.X b.X)
            |> List.map (fun r -> [| box r.Id; (if r.X.HasValue then box r.X.Value else null) |])
        for engine in Engines.all do
            let rows = normalizeRows (engine.Execute(plan, sources)).Rows
            note ("float sort, " + engine.Name + (if descending then ", descending: " else ", ascending: ") + (rows |> List.map (fun r -> valueText r[0] + ":" + valueText r[1]) |> String.concat " "))
            // Ids too: the zeros tie, so they keep their input order.
            Assert.True(sameRows expected rows, engine.Name + " sorts floating values otherwise:\n" + rowsText rows + "\nexpected\n" + rowsText expected)

[<Fact>]
let ``An ordered GroupBy on a floating key keeps the order of its input by that key`` () =
    let grouped input = LogicalPlan.GroupBy(input, [ col "X" ], [ "n", len; "first", agg AggKind.First (col "Id") ], None, true)
    // The source sorted by X: one group of NaN, one of the zeros, the nulls first. (The zeros' key is the first
    // zero's on Polars, -0.0 here, and 0.0 on Inazuma: the IR says they are one value, not which is given.)
    holds [ key "X" false (ValueSome false) ] (grouped (scan 3))
    holds [ key "X" true (ValueSome true) ] (grouped (LogicalPlan.Sort(scan 2, [ { Expr = col "X"; Descending = true; NullsLast = true } ])))
    // Zeros of both signs, mixed: one group at the first one's place.
    let mixed = LogicalPlan.Sort(scan 2, [ { Expr = col "X"; Descending = false; NullsLast = true } ])
    holds [ key "X" false (ValueSome true) ] (grouped mixed)
    for engine in Engines.all do
        let rows = normalizeRows (engine.Execute(grouped mixed, sources)).Rows
        note ("ordered GroupBy on X over Sort by X, " + engine.Name + ": " + (rows |> List.map (fun r -> valueText r[0] + " x" + valueText r[1]) |> String.concat " "))
        let zeros = rows |> List.filter (fun r -> Object.Equals(r[0], box 0.0) || Object.Equals(r[0], box -0.0))
        Assert.True(zeros.Length = 1, engine.Name + " groups the zeros as " + string zeros.Length + " values")

type OD = { Id: int64; K: int64 }

/// An ordered Distinct gives the rows it keeps in input order, each at its own place, whichever of equal rows it
/// keeps (with Any the first): its input's order is its own. Inazuma keeps no last row and not the rows without an
/// equal one: what it refuses is written out.
[<Fact>]
let ``An ordered Distinct keeps its input's order, whichever row it keeps`` () =
    let t = Tables()
    let rows: OD array = [| { Id = 1L; K = 1L }; { Id = 2L; K = 2L }; { Id = 3L; K = 1L }; { Id = 4L; K = 3L }; { Id = 5L; K = 2L } |]
    let sorted = LogicalPlan.Sort(t.Scan rows, [ asc (col "Id") ])
    for keep, name, expected in
        [ DistinctKeep.First, "First", [ 1L; 2L; 4L ]
          DistinctKeep.Any, "Any", [ 1L; 2L; 4L ]
          // Each at its own place: K 1 at Id 3, K 3 at Id 4, K 2 at Id 5; not where the values first appear (3, 5, 4).
          DistinctKeep.Last, "Last", [ 3L; 4L; 5L ]
          DistinctKeep.None, "None", [ 4L ] ] do
        let plan = LogicalPlan.Distinct(sorted, Some [ "K" ], keep, true)
        // (The table is one of this test's own: no source order is said of it.)
        Assert.Equal<ColumnOrder list>([ key "Id" false (ValueSome false) ], KnownOrder.ofPlan noSources plan)
        for engine in Engines.all do
            try
                let ids = (engine.Execute(plan, t.Sources)).Rows |> List.map (fun r -> Convert.ToInt64(List.head r))
                note ("ordered Distinct keeping " + name + ", " + engine.Name + ": Ids " + (ids |> List.map string |> String.concat ", "))
                Assert.True((ids = expected), engine.Name + ", keeping " + name + ": Ids " + (ids |> List.map string |> String.concat ", "))
            with :? UnsupportedPlanException as e ->
                Assert.True((engine :? InazumaEngine) && (keep = DistinctKeep.Last || keep = DistinctKeep.None), engine.Name + " refuses an ordered Distinct keeping " + name)
                note ("ordered Distinct keeping " + name + ", " + engine.Name + ": refused (" + String.concat "; " e.Parts + ")")

[<Fact>]
let ``A row index after a Sort is the last key`` () =
    let sorted = LogicalPlan.Sort(scan 2, [ { Expr = col "K"; Descending = true; NullsLast = false }; asc (col "S") ])
    holds [ key "K" true (ValueSome false); key "S" false (ValueSome false); key "rn" false ValueNone ] (LogicalPlan.WithRowIndex(sorted, "rn", None))
    holds [ key "K" false ValueNone; key "N" true (ValueSome true); key "Id" false ValueNone; key "rn" false ValueNone ] (LogicalPlan.WithRowIndex(scan 0, "rn", Some 7u))
    // The index alone orders the rows of a plan without a known order.
    holds [ key "rn" false ValueNone ] (LogicalPlan.WithRowIndex(LogicalPlan.Union(scan 0, scan 2, true), "rn", None))

/// A row index under the name of a column of the input's order: no order is said (what the node then gives is not
/// stated by the IR, and no engine is asked).
[<Fact>]
let ``A row index named as a key of the order gives no known order`` () =
    Assert.Empty(KnownOrder.ofPlan facts (LogicalPlan.WithRowIndex(scan 0, "N", None)))

[<Fact>]
let ``A Shared plan keeps its input's order`` () =
    let sorted = LogicalPlan.Sort(scan 2, [ asc (col "S") ])
    holds [ key "S" false (ValueSome false) ] (LogicalPlan.Shared(1, sorted))
    // Twice in a plan: each side is in the order, their Union in none.
    let shared = LogicalPlan.Shared(2, sorted)
    holds [] (LogicalPlan.Union(shared, shared, true))
    holds [ key "S" false (ValueSome false) ] (LogicalPlan.Join(shared, project shared [ "RId", col "Id" ], [ col "Id" ], [ col "RId" ], JoinKind.Inner, None, JoinKeyCoalescing.Default, false, true))

/// The check has teeth: an order that does not hold is told, on every engine.
[<Fact>]
let ``An order that does not hold is told`` () =
    let wrong (slot: int) (order: ColumnOrder list) =
        let lying = factsOf (declared |> Array.mapi (fun i d -> if i = slot then order else d))
        for engine in Engines.all do
            match check lying engine (scan slot) with
            | Breaks _ -> ()
            | _ -> Assert.Fail(engine.Name + ": the check takes slot " + string slot + " to be in the order " + orderText order)
    // Rows in no order.
    wrong 2 [ key "K" false ValueNone ]
    // The other direction, the nulls at the other end, nulls where none are said, and a second key that is not one.
    wrong 0 [ key "K" true ValueNone ]
    wrong 1 [ key "N" false (ValueSome true) ]
    wrong 1 [ key "N" false ValueNone ]
    wrong 0 [ key "K" false ValueNone; key "N" true (ValueSome false) ]
    wrong 0 [ key "K" false ValueNone; key "Id" false ValueNone ]
    wrong 3 [ key "X" true (ValueSome false) ]
    wrong 4 [ key "BK" true ValueNone; key "BId" true ValueNone ]

// ---- Generated plans ----

type private Kind =
    | Int
    | Text
    | Float
    | Other

let private kindOf (t: LogicalType) =
    match t with
    | LogicalType.Arrow arrow ->
        match arrow.TypeId with
        | ArrowTypeId.Int64 -> Int
        | ArrowTypeId.String
        | ArrowTypeId.StringView
        | ArrowTypeId.LargeString -> Text
        | ArrowTypeId.Double -> Float
        | _ -> Other
    | _ -> Other

let private columnsOf (plan: LogicalPlan) : (string * Kind) list = (SchemaInference.inferPlanSchema plan).Fields |> List.map (fun f -> f.Name, kindOf f.DataType)

let private count (test: LogicalPlan -> bool) (plan: LogicalPlan) : int =
    let rec loop (plan: LogicalPlan) = (if test plan then 1 else 0) + (LogicalPlanOps.getInputs plan |> List.sumBy loop)
    loop plan

/// Grows a plan from a scan, node by node, over the nodes KnownOrder has rules for. The same seed gives the same plan.
type private Generator(seed: int) =
    let random = Random seed
    let mutable names = 0

    let fresh (hint: string) =
        names <- names + 1
        hint + string names

    let chance (p: float) = random.NextDouble() < p
    let pickName (items: string list) = items[random.Next items.Length]
    let pickColumn (items: (string * Kind) list) = items[random.Next items.Length]
    let ofKind (kind: Kind) (columns: (string * Kind) list) = columns |> List.filter (fun (_, k) -> k = kind) |> List.map fst

    let someOf (columns: (string * Kind) list) (most: int) =
        [ for _ in 1 .. 1 + random.Next most -> pickColumn columns ] |> List.distinct

    let order (expr: ScalarExpr) : SortOrder = { Expr = expr; Descending = chance 0.4; NullsLast = chance 0.5 }

    let predicate (plan: LogicalPlan) : ScalarExpr =
        let name, kind = pickColumn (columnsOf plan)
        match kind with
        | Int ->
            match random.Next 4 with
            | 0 -> bin BinaryOp.Gt (col name) (i64 (int64 (random.Next 4)))
            | 1 -> bin BinaryOp.Eq (bin BinaryOp.Modulo (col name) (i64 2L)) (i64 0L)
            | 2 -> ScalarExpr.Unary(UnaryOp.IsNotNull, col name)
            | _ -> bin BinaryOp.LtEq (col name) (i64 (int64 (random.Next(1, 20))))
        | Text -> bin BinaryOp.GtEq (col name) (str "b")
        | Float -> bin BinaryOp.Lt (col name) (ScalarExpr.Literal(LiteralValue.Float64 0.5))
        | Other -> ScalarExpr.Unary(UnaryOp.IsNotNull, col name)

    let leaf () : LogicalPlan =
        let slot = [| 0; 0; 0; 1; 1; 2; 3; 3; 4; 4; 5 |][random.Next 11]
        if chance 0.25 then
            // Some of the columns: by a Project, since the Polars backend refuses a scan of rows in memory whose schema
            // leaves columns out (the scan itself is in a test of its own above).
            let fields = fieldsOf slot
            let kept = fields |> List.filter (fun _ -> chance 0.7)
            LogicalPlan.Project(scan slot, [ for f in (if kept.IsEmpty then [ fields.Head ] else kept) -> f.Name, col f.Name ])
        else
            scan slot

    // The Sorts made with one key of an order their input has in the other direction: by reference, as the plan holds
    // them.
    let turned = HashSet<LogicalPlan>(HashIdentity.Reference)
    // And those with the nulls of one key at the other end, with the key's place among the keys.
    let nullsTurned = Dictionary<LogicalPlan, int>(HashIdentity.Reference)

    let sortBy (redundantly: float) (plan: LogicalPlan) : LogicalPlan =
        match KnownOrder.ofPlan noSources plan with
        | known when not known.IsEmpty && chance redundantly ->
            // By leading keys of the order the Sorts beneath give the rows already (the first, all, or some): a Sort the
            // optimizer takes out.
            let length =
                match random.Next 3 with
                | 0 -> 1
                | 1 -> known.Length
                | _ -> 1 + random.Next known.Length
            let keys =
                known
                |> List.truncate length
                |> List.map (fun o ->
                    { Expr = col o.Column
                      Descending = o.Descending
                      NullsLast =
                        (match o.NullsLast with
                         | ValueSome last -> last
                         | ValueNone -> chance 0.5) })
            if chance 0.3 then
                // One key in the other direction: the rows are not in this order, and the Sort must stay. Or its nulls at
                // the other end: it stays too, unless the column is known to hold no null (a row index, with a Sort
                // beneath this one that says a place for nulls all the same: once that one is taken out, this one may go).
                let at = random.Next keys.Length
                let nulls = known[at].NullsLast.IsSome && chance 0.5
                let other (k: SortOrder) = if nulls then { k with NullsLast = not k.NullsLast } else { k with Descending = not k.Descending }
                let node = LogicalPlan.Sort(plan, keys |> List.mapi (fun i k -> if i = at then other k else k))
                if nulls then nullsTurned[node] <- at else turned.Add node |> ignore
                node
            else
                LogicalPlan.Sort(plan, keys)
        | _ ->
            let columns = columnsOf plan
            LogicalPlan.Sort(
                plan,
                [ for _ in 1 .. 1 + random.Next 3 ->
                      let name, kind = pickColumn columns
                      // Now and then a key that is no column; a column drawn twice is a duplicate key.
                      order (if kind = Int && chance 0.12 then bin BinaryOp.Add (col name) (i64 1L) else col name) ]
            )

    let sort (plan: LogicalPlan) : LogicalPlan = sortBy 0.6 plan

    let projection (plan: LogicalPlan) : LogicalPlan =
        let columns = columnsOf plan
        let ints = ofKind Int columns
        if not ints.IsEmpty && chance 0.03 then
            // Aggregates alone: one row.
            LogicalPlan.Project(plan, [ fresh "s", agg AggKind.Sum (col (pickName ints)); fresh "n", len ])
        else
            let entries = ResizeArray<string * ScalarExpr>()
            for name, kind in columns do
                match random.Next 20 with
                | n when n < 11 -> entries.Add(name, col name)
                // Dropped: a key in the middle of the order, at times.
                | n when n < 14 -> ()
                | n when n < 17 ->
                    let alias = fresh "c"
                    entries.Add(alias, ScalarExpr.Alias(col name, alias))
                | n when n < 19 && kind = Int ->
                    // The name stays, the values do not; at times the values stay under another name.
                    entries.Add(name, bin BinaryOp.Multiply (col name) (i64 -1L))
                    if chance 0.5 then entries.Add(fresh "c", col name)
                | _ ->
                    entries.Add(name, col name)
                    entries.Add(fresh "c", col name)
            if entries.Count = 0 then entries.Add(fst columns.Head, col (fst columns.Head))
            if not ints.IsEmpty && chance 0.2 then entries.Add(fresh "e", bin BinaryOp.Add (col (pickName ints)) (i64 1L))
            if entries.Count >= 2 && chance 0.25 then
                // Two columns swap their names.
                let i, j = random.Next entries.Count, random.Next entries.Count
                let (nameI, exprI), (nameJ, exprJ) = entries[i], entries[j]
                entries[i] <- (nameJ, exprI)
                entries[j] <- (nameI, exprJ)
            let entries = entries.ToArray()
            if chance 0.3 then random.Shuffle entries
            LogicalPlan.Project(plan, List.ofArray entries)

    let withColumns (plan: LogicalPlan) : LogicalPlan =
        let columns = columnsOf plan
        let ints = ofKind Int columns
        let any () = fst (pickColumn columns)
        let copy () = [ fresh "c", col (any ()) ]
        let entries =
            match random.Next 8 with
            | 0 when not ints.IsEmpty ->
                let c = pickName ints
                [ c, bin BinaryOp.Multiply (col c) (i64 -1L) ]
            | 1 when not ints.IsEmpty ->
                let c = pickName ints
                [ c, bin BinaryOp.Modulo (col c) (i64 3L); fresh "c", col c ]
            | 2 -> copy ()
            | 3 ->
                let alias = fresh "c"
                [ alias, ScalarExpr.Alias(col (any ()), alias) ]
            | 4 ->
                let a, b = any (), any ()
                if a <> b then [ a, col b; b, col a ] else copy ()
            | 5 when not ints.IsEmpty -> [ fresh "w", ScalarExpr.Window(agg AggKind.Sum (col (pickName ints)), [ col (any ()) ], [], WindowFrame.Partition) ]
            | 6 ->
                // A rank that treats peers alike, at times written over a column.
                let rank = ScalarExpr.Function(ScalarFunction.Rank(RankMethod.Dense, None), [], LogicalType.Unknown)
                [ (if chance 0.3 then any () else fresh "r"), ScalarExpr.Window(rank, [ col (any ()) ], [ order (col (any ())) ], WindowFrame.Partition) ]
            | _ ->
                let a, b = any (), any ()
                if a <> b then [ a, col b ] else copy ()
        LogicalPlan.WithColumns(plan, entries)

    let rename (plan: LogicalPlan) : LogicalPlan =
        let names = columnsOf plan |> List.map fst
        let a = pickName names
        let others = names |> List.filter ((<>) a)
        match random.Next 4 with
        | 0 when not others.IsEmpty ->
            let b = pickName others
            LogicalPlan.Rename(plan, [ a; b ], [ b; a ])
        | 1 when not others.IsEmpty ->
            // One column takes the name of another, which moves on.
            let b = pickName others
            LogicalPlan.Rename(plan, [ a; b ], [ b; fresh "n" ])
        | _ -> LogicalPlan.Rename(plan, [ a ], [ fresh "n" ])

    let join (plan: LogicalPlan) : LogicalPlan =
        let right =
            let source = leaf ()
            if chance 0.3 then sort source elif chance 0.2 then LogicalPlan.Filter(source, predicate source) else source
        // The right side under names of its own, and few rows of it: the rows of a join stay few.
        let prefix = fresh "j" + "_"
        let right = LogicalPlan.Project(right, [ for name, _ in columnsOf right -> prefix + name, col name ])
        let leftKeys, rightKeys = ofKind Int (columnsOf plan), ofKind Int (columnsOf right)
        let how = [| JoinKind.Inner; JoinKind.Left; JoinKind.Full; JoinKind.Cross; JoinKind.Semi; JoinKind.Anti; JoinKind.Inner; JoinKind.Left |][random.Next 8]
        let ordered = chance 0.65
        if how = JoinKind.Cross || leftKeys.IsEmpty || rightKeys.IsEmpty then
            LogicalPlan.Join(plan, LogicalPlan.Limit(right, 0L, 3u), [], [], JoinKind.Cross, None, JoinKeyCoalescing.Default, false, ordered)
        else
            LogicalPlan.Join(
                plan,
                LogicalPlan.Limit(right, 0L, 12u),
                [ col (pickName leftKeys) ],
                [ col (pickName rightKeys) ],
                how,
                None,
                JoinKeyCoalescing.Default,
                chance 0.5,
                ordered
            )

    let groupBy (plan: LogicalPlan) : LogicalPlan =
        let columns = columnsOf plan
        let ints = ofKind Int columns
        // Half the time the leading key of the input's known order is a grouping key: the rule has an order to keep.
        let leading =
            match KnownOrder.ofPlan facts plan with
            | first :: _ when chance 0.5 -> columns |> List.filter (fun (name, _) -> name = first.Column)
            | _ -> []
        let keys =
            [ for name, kind in List.distinct (leading @ someOf columns 2) ->
                  match random.Next 10 with
                  | n when n < 6 -> col name
                  | n when n < 8 -> ScalarExpr.Alias(col name, fresh "k")
                  | _ when kind = Int -> ScalarExpr.Alias(bin BinaryOp.Modulo (col name) (i64 2L), fresh "g")
                  | _ -> col name ]
        let aggs =
            [ if not ints.IsEmpty && chance 0.6 then fresh "s", agg AggKind.Sum (col (pickName ints))
              if chance 0.5 then fresh "n", len
              if chance 0.4 then fresh "f", agg AggKind.First (col (fst (pickColumn columns)))
              if chance 0.3 then fresh "q", agg AggKind.Count (col (fst (pickColumn columns))) ]
        LogicalPlan.GroupBy(plan, keys, (if aggs.IsEmpty then [ fresh "n", len ] else aggs), None, chance 0.65)

    let distinct (plan: LogicalPlan) : LogicalPlan =
        let subset = if chance 0.4 then None else Some(someOf (columnsOf plan) 2 |> List.map fst)
        let keep = [| DistinctKeep.First; DistinctKeep.First; DistinctKeep.First; DistinctKeep.Any; DistinctKeep.Any; DistinctKeep.None; DistinctKeep.Last |][random.Next 7]
        LogicalPlan.Distinct(plan, subset, keep, chance 0.7)

    let union (plan: LogicalPlan) : LogicalPlan =
        let other =
            match random.Next 4 with
            | 0 -> plan
            | 1 -> LogicalPlan.Filter(plan, predicate plan)
            | 2 -> sort plan
            | _ -> LogicalPlan.Reverse plan
        LogicalPlan.Union(plan, other, chance 0.7)

    let rec step (plan: LogicalPlan) : LogicalPlan =
        // Over rows that Sorts beneath have put in an order, one node in six is a Sort by that order (or nearly).
        if not (KnownOrder.ofPlan noSources plan).IsEmpty && chance 0.17 then sortBy 1.0 plan else
        match random.Next 100 with
        | n when n < 10 -> LogicalPlan.Filter(plan, predicate plan)
        // A negative offset counts from the end (Inazuma refuses it).
        | n when n < 16 -> LogicalPlan.Limit(plan, (if chance 0.1 then -(1L + int64 (random.Next 10)) else int64 (random.Next 6)), uint32 (1 + random.Next 40))
        // SkipLast and Reverse are rare: Inazuma refuses them, and every plan above one with them.
        | n when n < 18 -> LogicalPlan.SkipLast(plan, uint32 (random.Next 8))
        | n when n < 24 -> LogicalPlan.WithRowIndex(plan, fresh "i", (if chance 0.3 then Some(uint32 (random.Next 100)) else None))
        | n when n < 31 -> distinct plan
        | n when n < 47 -> sort plan
        | n when n < 59 -> projection plan
        | n when n < 71 -> withColumns plan
        | n when n < 77 -> rename plan
        | n when n < 86 -> if count (fun p -> p.IsJoin) plan < 2 then join plan else step plan
        | n when n < 94 -> groupBy plan
        | n when n < 98 -> if count (fun p -> p.IsUnion) plan < 2 then union plan else step plan
        | _ -> LogicalPlan.Reverse plan

    member _.Plan() : LogicalPlan =
        let mutable plan = leaf ()
        for _ in 1 .. 1 + random.Next 5 do
            plan <- step plan
        plan

    /// The Sorts of the plan that must stay: each by keys its input is in but for one, which goes the other way.
    member _.Turned: HashSet<LogicalPlan> = turned

    /// The Sorts of the plan by keys its input is in but for the nulls of one (the key at this place), which are at the
    /// other end: they stay, unless that key is known to hold no null.
    member _.NullsTurned: Dictionary<LogicalPlan, int> = nullsTurned

let private joinKindName (how: JoinKind) =
    match how with
    | JoinKind.Inner -> "Inner"
    | JoinKind.Left -> "Left"
    | JoinKind.Full -> "Full"
    | JoinKind.Cross -> "Cross"
    | JoinKind.Semi -> "Semi"
    | JoinKind.Anti -> "Anti"

let private kindName (plan: LogicalPlan) =
    let ordered (maintainOrder: bool) = if maintainOrder then ", ordered" else ", unordered"
    match plan with
    | LogicalPlan.Scan _ -> "Scan"
    | LogicalPlan.Filter _ -> "Filter"
    | LogicalPlan.Project _ -> "Project"
    | LogicalPlan.WithColumns _ -> "WithColumns"
    | LogicalPlan.Join(_, _, _, _, how, _, _, _, maintainOrder) -> "Join " + joinKindName how + ordered maintainOrder
    | LogicalPlan.GroupBy(_, _, _, _, maintainOrder) -> "GroupBy" + ordered maintainOrder
    | LogicalPlan.Sort _ -> "Sort"
    | LogicalPlan.Limit _ -> "Limit"
    | LogicalPlan.Distinct(_, _, keep, maintainOrder) ->
        "Distinct "
        + (match keep with
           | DistinctKeep.First -> "First"
           | DistinctKeep.Last -> "Last"
           | DistinctKeep.Any -> "Any"
           | DistinctKeep.None -> "None")
        + ordered maintainOrder
    | LogicalPlan.Union _ -> "Union"
    | LogicalPlan.WithRowIndex _ -> "WithRowIndex"
    | LogicalPlan.Rename _ -> "Rename"
    | LogicalPlan.Reverse _ -> "Reverse"
    | LogicalPlan.SkipLast _ -> "SkipLast"
    | _ -> "other"

/// The Sorts of `plan` (its own nodes) that `after`, what dropRedundantSorts made of it, no longer holds.
let rec private takenOut (stableSorts: bool) (plan: LogicalPlan) (after: LogicalPlan) : LogicalPlan list =
    match plan, after with
    // Kept: the same keys over what the pass makes of the input (it works from the leaves up).
    | LogicalPlan.Sort(input, orders), LogicalPlan.Sort(inputAfter, ordersAfter) when orders = ordersAfter && KnownOrder.dropRedundantSorts stableSorts input = inputAfter ->
        takenOut stableSorts input inputAfter
    | LogicalPlan.Sort(input, _), _ -> plan :: takenOut stableSorts input after
    | _ -> List.zip (LogicalPlanOps.getInputs plan) (LogicalPlanOps.getInputs after) |> List.collect (fun (a, b) -> takenOut stableSorts a b)

/// Plan shapes left out of the generated run, each for a finding that has a test of its own below.
let private leftOut (_: LogicalPlan) : string option = None

/// The run that is checked in is 800 plans from seed 7000; KNOWN_ORDER_PLANS and KNOWN_ORDER_SEED give a longer or
/// another one (its counts are then not held against the pinned ones).
let private pinned = String.IsNullOrEmpty(Environment.GetEnvironmentVariable "KNOWN_ORDER_PLANS") && String.IsNullOrEmpty(Environment.GetEnvironmentVariable "KNOWN_ORDER_SEED")
let private planCount = match Environment.GetEnvironmentVariable "KNOWN_ORDER_PLANS" with | null | "" -> 800 | text -> int text
let private firstSeed = match Environment.GetEnvironmentVariable "KNOWN_ORDER_SEED" with | null | "" -> 7000 | text -> int text

[<Fact>]
let ``The rows of generated plans are in their known order`` () =
    // For a look at KnownOrder's hypothesis, not a contract: with KNOWN_ORDER_JOINS_KEEP_LEFT=1 the joins that state no
    // order are taken to keep their left input's, and the plans that break say where an engine does not.
    let hypothesis = Environment.GetEnvironmentVariable "KNOWN_ORDER_JOINS_KEEP_LEFT" = "1"
    let facts = if hypothesis then { facts with UnorderedJoinsKeepLeft = true } else facts
    let lengths = Array.zeroCreate<int> 4
    let roots = SortedDictionary<string, int * int>()
    // For each engine and kind of root: the plans whose rows an engine's Sort was asked about (and left as they were).
    let rootsSorted = Dictionary<string, int>()
    // For each kind of node, over every node of every plan: how many, how many over an input with a known order, and
    // how many with one themselves.
    let nodes = SortedDictionary<string, int * int * int>()
    let ran = Dictionary<string, int>()
    let sorted = Dictionary<string, int>()
    let refused = Dictionary<string, int>()
    let reasons = Dictionary<string, int>()
    let add (counts: Dictionary<string, int>) (name: string) = counts[name] <- (match counts.TryGetValue name with | true, n -> n + 1 | _ -> 1)
    let breaks = ResizeArray<string>()
    let errors = ResizeArray<string>()
    let mutable unordered = 0
    let mutable skipped = 0
    // The pass: the plans it changed and the Sorts it took out (stable sorts, then sorts that need not be), the Sorts
    // made to stay, and for each engine the plans whose rows were compared with and without the Sorts.
    let mutable changed, takenStable, changedUnstable, takenUnstable, turnedSorts = 0, 0, 0, 0, 0
    let mutable leaned, leanedCompared = 0, 0
    let mutable nullsTurnedSorts, nullsTurnedGone = 0, 0
    let compared = Dictionary<string, int>()
    let sortsOf = count (fun p -> p.IsSort)
    for index in 0 .. planCount - 1 do
        let generator = Generator(firstSeed + index)
        let plan = generator.Plan()
        match leftOut plan with
        | Some _ -> skipped <- skipped + 1
        | None ->
            let known = KnownOrder.ofPlan facts plan
            lengths[min known.Length 3] <- lengths[min known.Length 3] + 1
            let root = kindName plan
            let all, withOrder = match roots.TryGetValue root with | true, v -> v | _ -> 0, 0
            roots[root] <- (all + 1, withOrder + (if known.IsEmpty then 0 else 1))
            let rec visit (node: LogicalPlan) =
                let inputs = LogicalPlanOps.getInputs node
                let name = kindName node
                let all, over, gives = match nodes.TryGetValue name with | true, v -> v | _ -> 0, 0, 0
                let inputKnown = match inputs with first :: _ -> not (KnownOrder.ofPlan facts first).IsEmpty | [] -> false
                nodes[name] <- (all + 1, over + (if inputKnown then 1 else 0), gives + (if (KnownOrder.ofPlan facts node).IsEmpty then 0 else 1))
                inputs |> List.iter visit
            visit plan
            if hasUnorderedNode plan then unordered <- unordered + 1
            for engine in Engines.all do
                let where = "plan " + string index + " (seed " + string (firstSeed + index) + "), " + engine.Name
                match check facts engine plan with
                | Holds asked ->
                    add ran engine.Name
                    if asked then
                        add sorted engine.Name
                        add rootsSorted (engine.Name + "/" + root)
                | Refused reason ->
                    add refused engine.Name
                    add reasons (engine.Name + ": " + (if reason.Length > 110 then reason.Substring(0, 110) + " ..." else reason))
                | Threw e -> errors.Add(where + ": " + e.GetType().Name + ": " + e.Message + "\n" + LogicalPlanOps.formatPlan plan)
                | Breaks what ->
                    let smallest = smallestBreaking facts engine plan
                    let what = match check facts engine smallest with Breaks inner -> inner | _ -> what
                    breaks.Add(where + ": " + what + "\nthe smallest input that breaks:\n" + LogicalPlanOps.formatPlan smallest + "\nof the plan:\n" + LogicalPlanOps.formatPlan plan)
            // The pass that takes out the Sorts of rows in their order: it knows the plan alone, no source's order.
            if not (hasUnorderedNode plan) then
                let where = "plan " + string index + " (seed " + string (firstSeed + index) + ")"
                let wrong (what: string) (after: LogicalPlan) =
                    breaks.Add(where + ": " + what + "\nthe plan:\n" + LogicalPlanOps.formatPlan plan + "\nwithout its redundant Sorts:\n" + LogicalPlanOps.formatPlan after)
                let stable, unstable = KnownOrder.dropRedundantSorts true plan, KnownOrder.dropRedundantSorts false plan
                let gone = takenOut true plan stable
                let goneUnstable = takenOut false plan unstable
                // As the rule says it, node by node of the plan as it is: a Sort all of whose keys lead its input's order.
                let redundant = count (KnownOrder.isRedundantSort noSources) plan
                turnedSorts <- turnedSorts + count (fun p -> generator.Turned.Contains p) plan
                if KnownOrder.dropRedundantSorts true stable <> stable then wrong "the pass takes more out of its own result" stable
                if KnownOrder.dropRedundantSorts false unstable <> unstable then wrong "the pass (sorts need not be stable) takes more out of its own result" unstable
                if gone.Length <> sortsOf plan - sortsOf stable || gone.Length < redundant then
                    wrong ("the pass takes out " + string (sortsOf plan - sortsOf stable) + " Sorts, and " + string redundant + " are of rows in their order") stable
                // Each Sort taken out is by the order of what the pass made of its input. (That may say more than the
                // input as it was: a Sort beneath gives a place to the nulls of a key known to hold none, which with that
                // Sort gone is in order with either place again.)
                for stableSorts, sorts in [ true, gone; false, goneUnstable ] do
                    for sort in sorts do
                        match sort with
                        | LogicalPlan.Sort(input, orders) ->
                            let over = LogicalPlan.Sort(KnownOrder.dropRedundantSorts stableSorts input, orders)
                            if not (KnownOrder.isRedundantSort { noSources with StableSorts = stableSorts } over) then
                                wrong ("the pass takes out a Sort of rows that are not known to be in its order:\n" + LogicalPlanOps.formatPlan over) stable
                        | _ -> ()
                if (stable = plan) <> (redundant = 0) then wrong "a plan comes back changed exactly when it holds a redundant Sort" stable
                if gone |> List.exists (fun s -> generator.Turned.Contains s) then wrong "the pass takes out a Sort with a key the other way than its input's order" stable
                nullsTurnedSorts <- nullsTurnedSorts + count (fun p -> generator.NullsTurned.ContainsKey p) plan
                for sort in gone do
                    match sort, generator.NullsTurned.TryGetValue sort with
                    | LogicalPlan.Sort(input, _), (true, at) ->
                        nullsTurnedGone <- nullsTurnedGone + 1
                        // Gone with its nulls at the other end than its input's order had them when it was made: only
                        // where, with the Sorts beneath it taken out, that key is known to hold no null.
                        match KnownOrder.ofPlan noSources (KnownOrder.dropRedundantSorts true input) |> List.tryItem at with
                        | Some { NullsLast = ValueNone } -> ()
                        | _ -> wrong "the pass takes out a Sort with the nulls of a key at the other end than its input's order" stable
                    | _ -> ()
                if gone @ goneUnstable |> List.exists (fun s -> match s with LogicalPlan.Sort(_, orders) -> orders |> List.exists (fun o -> not o.Expr.IsColumn) | _ -> true) then
                    wrong "the pass takes out a Sort by a key that is no column" stable
                // Sorts that need not be stable say less: nothing goes that does not go with stable ones.
                if goneUnstable |> List.exists (fun s -> not (gone |> List.exists (fun g -> obj.ReferenceEquals(g, s)))) then
                    wrong "the pass takes out, of sorts that need not be stable, a Sort it keeps of stable ones" unstable
                if stable <> plan then
                    changed <- changed + 1
                    takenStable <- takenStable + gone.Length
                if unstable <> plan then
                    changedUnstable <- changedUnstable + 1
                    takenUnstable <- takenUnstable + goneUnstable.Length
                // The engines' sorts are stable, so both results give the plan's rows, in order.
                let results = [ if stable <> plan then "stable sorts", stable
                                if unstable <> plan && unstable <> stable then "sorts that need not be stable", unstable ]
                if not results.IsEmpty then
                    for engine in Engines.all do
                        try
                            let expected = withEverySort engine plan sources
                            for label, after in results do
                                let actual = engine.Execute(after, sources)
                                if actual.Columns <> expected.Columns || not (sameRows (normalizeRows expected.Rows) (normalizeRows actual.Rows)) then
                                    wrong
                                        (engine.Name + ": without its redundant Sorts (" + label + ") the plan gives other rows:\n" + rowsText (normalizeRows actual.Rows)
                                         + "\nthan with them:\n" + rowsText (normalizeRows expected.Rows))
                                        after
                            add compared engine.Name
                        with
                        | :? UnsupportedPlanException -> ()
                        | e -> errors.Add(where + ", " + engine.Name + ", without its redundant Sorts: " + e.GetType().Name + ": " + e.Message + "\n" + LogicalPlanOps.formatPlan plan)
                // The same pass with what the tables say of their rows: the Sorts it takes out by that, on the engine that
                // has a table check its order as it reads, against the plan with its Sorts.
                let leaning, slots = KnownOrder.dropRedundantSortsLeaning true facts.SourceOrder plan
                if slots.IsEmpty <> (leaning = stable) then wrong "the pass names sources exactly when what they say takes a Sort more out" leaning
                if slots |> List.exists (fun slot -> declared[slot].IsEmpty) then wrong "the pass leans on a source that says no order" leaning
                if not slots.IsEmpty then
                    leaned <- leaned + 1
                    try
                        let expected = (InazumaEngine() :> IIrEngine).Execute(plan, sources)
                        let actual = InazumaEngine.Run(leaning, sources, said, slots)
                        if actual.Columns <> expected.Columns || not (sameRows (normalizeRows expected.Rows) (normalizeRows actual.Rows)) then
                            wrong
                                ("Inazuma: without the Sorts that what its sources say makes redundant the plan gives other rows:\n" + rowsText (normalizeRows actual.Rows)
                                 + "\nthan with them:\n" + rowsText (normalizeRows expected.Rows))
                                leaning
                        leanedCompared <- leanedCompared + 1
                    with
                    | :? UnsupportedPlanException -> ()
                    | e -> errors.Add(where + ", Inazuma, without the Sorts its sources' orders make redundant: " + e.GetType().Name + ": " + e.Message + "\n" + LogicalPlanOps.formatPlan plan)
    let get (counts: Dictionary<string, int>) (name: string) = match counts.TryGetValue name with | true, n -> n | _ -> 0
    let lines =
        [ "plans " + string planCount + ", left out " + string skipped + ", with a node in no stated order " + string unordered
          "known order of length 0: " + string lengths[0] + ", 1: " + string lengths[1] + ", 2: " + string lengths[2] + ", 3 or more: " + string lengths[3]
          for engine in Engines.all do
              engine.Name + ": ran " + string (get ran engine.Name) + " (a Sort asked for " + string (get sorted engine.Name) + "), refused " + string (get refused engine.Name)
          "by root (plans, with a known order, of those sorted by " + (Engines.all |> List.map (fun e -> e.Name) |> String.concat ", by ") + "):"
          for pair in roots do
              "  " + pair.Key + ": " + string (fst pair.Value) + ", " + string (snd pair.Value)
              + (Engines.all |> List.map (fun e -> ", " + string (get rootsSorted (e.Name + "/" + pair.Key))) |> String.concat "")
          "by node (nodes, over an input with a known order, with a known order):"
          for pair in nodes do
              let all, over, gives = pair.Value
              "  " + pair.Key + ": " + string all + ", " + string over + ", " + string gives
          "redundant Sorts, of the " + string (planCount - skipped - unordered) + " plans without a node in no stated order: " + string changed + " plans changed, " + string takenStable
          + " Sorts taken out (sorts that need not be stable: " + string changedUnstable + " plans, " + string takenUnstable + " Sorts); " + string turnedSorts + " Sorts made to stay by a key in the other direction, " + string nullsTurnedSorts + " by nulls at the other end ("
          + string nullsTurnedGone + " of them gone, over a key that holds no null)"
          for engine in Engines.all do
              "  rows compared with and without them, " + engine.Name + ": " + string (get compared engine.Name) + " plans"
          "  Sorts redundant by what the sources say: " + string leaned + " plans lean on a source, " + string leanedCompared + " compared on Inazuma with the sources read in order"
          "refusals:"
          for pair in reasons |> Seq.sortByDescending (fun p -> p.Value) do
              "  " + string pair.Value + " x " + pair.Key
          "errors " + string errors.Count + ", breaks " + string breaks.Count ]
    note (String.concat "\n" lines)
    for text in Seq.append errors breaks do
        note ("----\n" + text)
    if breaks.Count > 0 then
        Assert.Fail(string breaks.Count + " plans are not in their known order. The first:\n" + (breaks |> Seq.truncate 3 |> String.concat "\n----\n"))
    if errors.Count > 0 then
        Assert.Fail(string errors.Count + " plans fail on an engine. The first:\n" + (errors |> Seq.truncate 3 |> String.concat "\n----\n"))
    // Pinned from a measured run, at about 80% of it: the generator must keep reaching orders, and the engines the plans.
    Assert.True(get ran "Polars" = planCount - skipped, "Polars runs every plan")
    if pinned && not hypothesis then
        // Measured: Inazuma ran 632 plans (it refuses SkipLast, Reverse, a Distinct keeping the last row or none, and a
        // Limit from the end); 484 plans have a known order (144 of one key, 132 of two, 208 of more), and Inazuma was
        // asked to sort 409 of them.
        Assert.True(get ran "Inazuma" >= 505, "Inazuma runs " + string (get ran "Inazuma") + " plans, of at least 505")
        Assert.True(get sorted "Polars" >= 385, "Polars sorts " + string (get sorted "Polars") + " plans by a known order, of at least 385")
        Assert.True(get sorted "Inazuma" >= 325, "Inazuma sorts " + string (get sorted "Inazuma") + " plans by a known order, of at least 325")
        Assert.True(lengths[1] >= 115 && lengths[2] >= 105 && lengths[3] >= 165, "plans have known orders of one, two and more keys")
        // Every rule that gives an order gave one, often.
        for name, least in
            [ "Scan", 700; "Filter", 150; "Limit", 220; "SkipLast", 25; "Sort", 440; "Project", 395; "WithColumns", 125; "Rename", 70; "WithRowIndex", 120
              "GroupBy, ordered", 32; "Distinct First, ordered", 30; "Distinct Any, ordered", 18; "Distinct Last, ordered", 12; "Distinct None, ordered", 8
              "Join Inner, ordered", 18; "Join Left, ordered", 16; "Join Semi, ordered", 10; "Join Anti, ordered", 10; "Join Cross, ordered", 13 ] do
            let _, _, gives = match nodes.TryGetValue name with | true, v -> v | _ -> 0, 0, 0
            Assert.True(gives >= least, name + ": " + string gives + " nodes with a known order, of at least " + string least)
        // An ordered Distinct keeping the last row runs on Polars alone: 8 such plans were sorted by their order there.
        Assert.True(get rootsSorted "Polars/Distinct Last, ordered" >= 5, "Polars sorts plans that end in an ordered Distinct keeping the last row")
        // The pass, measured: 74 plans changed, 90 Sorts taken out (73 and 89 of sorts that need not be stable), 27 Sorts
        // with a key in the other direction left in; the rows compared on Polars for all 74, on Inazuma for 65.
        Assert.True(changed >= 59 && takenStable >= 72, "the pass changes " + string changed + " plans and takes out " + string takenStable + " Sorts, of at least 59 and 72")
        Assert.True(changedUnstable >= 58 && takenUnstable >= 71, "of sorts that need not be stable, the pass changes " + string changedUnstable + " plans and takes out " + string takenUnstable + " Sorts")
        Assert.True(turnedSorts >= 20, string turnedSorts + " Sorts with a key in the other direction, of at least 20")
        // 22 Sorts with the nulls of a key at the other end, 18 of them left in (4 over a key that holds no null).
        Assert.True(nullsTurnedSorts - nullsTurnedGone >= 13, string (nullsTurnedSorts - nullsTurnedGone) + " Sorts with nulls at the other end left in, of at least 13")
        Assert.True(get compared "Polars" = changed, "Polars runs every plan the pass changed")
        // By what the tables say: 13 plans lean on one, 10 of them run on Inazuma with the table read in order.
        Assert.True(leaned >= 10 && leanedCompared >= 8, string leaned + " plans lean on what a source says, " + string leanedCompared + " compared on Inazuma, of at least 10 and 8")
        Assert.True(get compared "Inazuma" >= 52, "Inazuma runs " + string (get compared "Inazuma") + " of the plans the pass changed, of at least 52")

// ---- The pass, on plans written out ----

/// One Shared plan read twice: the pass takes the redundant Sort out of both occurrences, which stay equal.
[<Fact>]
let ``A Shared plan loses its redundant Sort in every occurrence`` () =
    let once = LogicalPlan.Sort(scan 2, [ asc (col "K"); asc (col "N") ])
    let shared = LogicalPlan.Shared(1, LogicalPlan.Sort(once, [ asc (col "K") ]))
    let inputsOf (plan: LogicalPlan) = LogicalPlanOps.getInputs plan
    for name, plan, sides in
        [ "union", LogicalPlan.Union(shared, shared, true), inputsOf
          "join",
          LogicalPlan.Join(shared, project shared [ "RId", col "Id"; "RS", col "S" ], [ col "Id" ], [ col "RId" ], JoinKind.Inner, None, JoinKeyCoalescing.Default, false, true),
          // The right side reads the Shared plan through a Project.
          (fun join -> match inputsOf join with [ left; right ] -> left :: inputsOf right | other -> other) ] do
        let after = KnownOrder.dropRedundantSorts true plan
        Assert.Equal(4, count (fun p -> p.IsSort) plan)
        Assert.Equal(2, count (fun p -> p.IsSort) after)
        match sides after with
        | [ LogicalPlan.Shared(1, first); LogicalPlan.Shared(1, second) ] ->
            Assert.True((first = once), name + ": the Shared plan is the one Sort")
            Assert.True((first = second), name + ": the occurrences are equal")
        | _ -> Assert.Fail(name + ": the plan no longer reads the Shared plan twice:\n" + LogicalPlanOps.formatPlan after)
        Assert.True((KnownOrder.dropRedundantSorts true after = after), name + ": nothing more to take out")
        for engine in Engines.all do
            let expected, actual = withEverySort engine plan sources, engine.Execute(after, sources)
            Assert.Equal<string list>(expected.Columns, actual.Columns)
            Assert.True(sameRows (normalizeRows expected.Rows) (normalizeRows actual.Rows), engine.Name + ", " + name + ": other rows without the Sort:\n" + rowsText (normalizeRows actual.Rows))

/// Sorts that need not be stable (SamidareConfig.AllowUnstableOrdering) give their own keys and no more: a Sort by
/// what two Sorts beneath make together stays then, and goes when sorts are stable.
[<Fact>]
let ``A Sort by the order two Sorts make together is redundant of stable sorts alone`` () =
    let byK, byN = asc (col "K"), { Expr = col "N"; Descending = true; NullsLast = true }
    let two = LogicalPlan.Sort(LogicalPlan.Sort(scan 2, [ byN ]), [ byK ])
    let both = LogicalPlan.Sort(two, [ byK; byN ])
    Assert.True((KnownOrder.dropRedundantSorts true both = two), "of stable sorts the Sort by both keys goes")
    Assert.True((KnownOrder.dropRedundantSorts false both = both), "of sorts that need not be stable it stays")
    // By the keys of the Sort right beneath it, or the first of them: gone either way. One more key, and it stays.
    let beneath = LogicalPlan.Sort(scan 2, [ byK; byN ])
    for stableSorts in [ true; false ] do
        Assert.True((KnownOrder.dropRedundantSorts stableSorts (LogicalPlan.Sort(beneath, [ byK; byN ])) = beneath))
        Assert.True((KnownOrder.dropRedundantSorts stableSorts (LogicalPlan.Filter(LogicalPlan.Sort(beneath, [ byK ]), bool true)) = LogicalPlan.Filter(beneath, bool true)))
        let more = LogicalPlan.Sort(beneath, [ byK; byN; asc (col "S") ])
        Assert.True((KnownOrder.dropRedundantSorts stableSorts more = more))
        let other = LogicalPlan.Sort(beneath, [ byK; { byN with NullsLast = false } ])
        Assert.True((KnownOrder.dropRedundantSorts stableSorts other = other))
    // The engines' sorts are stable: the rows are the same without the Sort.
    for engine in Engines.all do
        let expected, actual = withEverySort engine both sources, engine.Execute(two, sources)
        Assert.True(sameRows (normalizeRows expected.Rows) (normalizeRows actual.Rows), engine.Name + ": other rows without the Sort:\n" + rowsText (normalizeRows actual.Rows))

// ---- Beyond one batch: tables of several batches, morsels and threads ----

type Wide = { Id: int64; J: int64; K: int64; N: Nullable<int64>; V: int64 }
type Few = { FK: int64; FW: int64 }
type Many = { MId: int64; MV: int64 }

/// 100 000 rows in Id order (more than a morsel): K has 50 values and N 20 and nulls, in no order (so a Sort by them moves every row); J is
/// the key to `many`, which has a match for the Ids below 62 500.
let private wide () : Wide array =
    [| for i in 0L .. 99_999L ->
           let h = i * 48271L % 2147483647L
           { Id = i; J = i * 2L; K = h % 50L; N = (if h % 7L = 3L then Nullable() else Nullable(h / 50L % 20L)); V = h / 1000L % 1013L } |]

/// 40 rows, one for each K below 40.
let private few () : Few array = [| for j in 0L .. 39L -> { FK = j * 7L % 40L; FW = j } |]

/// 150 000 rows, more than `wide` has (an engine that builds the smaller side of a join builds the left one): each
/// MId below 125 000 once, and the first 25 000 of them once more.
let private many () : Many array = [| for j in 0L .. 149_999L -> { MId = j * 7919L % 125_000L; MV = j } |]

let private fieldsOfType (rowType: Type) : LogicalField list =
    (LogicalSchema.OfFields [ for p in rowType.GetProperties() -> p.Name, LogicalTypes.tryOfClrType p.PropertyType |> Option.defaultValue LogicalType.Unknown ]).Fields

/// A column of integers as it came, a null as Int64.MinValue: the rows of a result are compared as arrays of these,
/// no row is boxed.
let private integers (column: Apache.Arrow.IArrowArray) : int64 array =
    let values = Array.zeroCreate<int64> column.Length
    match column with
    | :? Apache.Arrow.Int64Array as a ->
        for i in 0 .. values.Length - 1 do
            let v = a.GetValue i
            values[i] <- if v.HasValue then v.Value else Int64.MinValue
    | :? Apache.Arrow.UInt32Array as a ->
        for i in 0 .. values.Length - 1 do
            let v = a.GetValue i
            values[i] <- if v.HasValue then int64 v.Value else Int64.MinValue
    | :? Apache.Arrow.UInt64Array as a ->
        for i in 0 .. values.Length - 1 do
            let v = a.GetValue i
            values[i] <- if v.HasValue then int64 v.Value else Int64.MinValue
    | other -> invalidOp ("A column of " + other.Data.DataType.Name + " is not read here.")
    values

/// The plan's columns on Polars, collected with one of its engines.
let private onPolars (polars: PlEngine) (sources: SourceBinding array) (plan: LogicalPlan) : string list * int64 array list =
    use df = new Polars.FSharp.DataFrame(PolarsWrapper.LazyCollect(PolarsPhysicalLowerer.LowerPlan(sources, plan), polars))
    let names = df.ColumnNames |> List.ofSeq
    let read (name: string) =
        use series = df.Column name
        use column = series.ToArrow()
        let values = integers column
        Assert.Equal(int64 values.Length, int64 df.Height)
        values
    names, names |> List.map read

/// The plan's columns on Inazuma, over tables of several batches.
let private onInazuma (options: EngineOptions) (tables: SourceBinding array) (plan: LogicalPlan) : string list * int64 array list =
    let query = CompiledQuery.Create(plan, tables, options)
    use stream = query.Execute()
    let names = [ for f in query.Schema.FieldsList -> f.Name ]
    let columns = [| for _ in names -> ResizeArray<int64>() |]
    let rec read () =
        match stream.ReadNextRecordBatch CancellationToken.None with
        | null -> ()
        | batch ->
            use batch = batch
            for c in 0 .. columns.Length - 1 do
                columns[c].AddRange(integers (batch.Column c))
            read ()
    read ()
    names, [ for c in columns -> c.ToArray() ]

/// A Sort's order through each node that keeps it, where the rows span several batches of the source, several morsels
/// (65 536 rows on Inazuma) and the threads that take them: the plan with a Sort by the order above the node, and the
/// plan the pass makes of it, without that Sort, give the same rows in the same order: on Polars (in memory, where the
/// table is one chunk, and streaming, where it goes by morsels) and on Inazuma with its threads, with one, with small
/// morsels and tables of groups put aside after 7 groups (hundreds of morsels, and groups merged from many tables), and
/// (a join) with either side built. All the runs of a shape are held against the first.
[<Fact>]
let ``Beyond one batch, a plan gives the same rows without its redundant Sort`` () =
    let wideRows, fewRows, manyRows = wide (), few (), many ()
    let inMemory = [| SourceBinding.InMemory(wideRows, typeof<Wide>); SourceBinding.InMemory(fewRows, typeof<Few>); SourceBinding.InMemory(manyRows, typeof<Many>) |]
    // Batches that end inside a morsel: a thread takes fewer rows at the end of each.
    let batches: Apache.Arrow.RecordBatch array array =
        [| wideRows |> Array.chunkBySize 40_000 |> Array.map (fun rows -> InMemoryBatches.Of<Wide> rows)
           [| InMemoryBatches.Of<Few> fewRows |]
           manyRows |> Array.chunkBySize 60_000 |> Array.map (fun rows -> InMemoryBatches.Of<Many> rows) |]
    try
        let tables = batches |> Array.mapi (fun i b -> SourceBinding.Table(MemoryBatchSource("table" + string i, b[0].Schema, b)))
        let scanOf (slot: int) (rowType: Type) = LogicalPlan.Scan(LogicalPlanSource.Slot slot, { Fields = fieldsOfType rowType })
        let byK: SortOrder = { Expr = col "K"; Descending = false; NullsLast = false }
        let byN: SortOrder = { Expr = col "N"; Descending = true; NullsLast = true }
        let byId = asc (col "Id")
        let sorted = LogicalPlan.Sort(scanOf 0 typeof<Wide>, [ byK; byN; byId ])
        let all = [ byK; byN; byId ]
        let joined (how: JoinKind) (right: LogicalPlan) (leftKey: string) (rightKey: string) =
            LogicalPlan.Join(sorted, right, [ col leftKey ], [ col rightKey ], how, None, JoinKeyCoalescing.Default, false, true)
        let fewRight, manyRight = scanOf 1 typeof<Few>, scanOf 2 typeof<Many>
        let distinct (subset: string list) (keep: DistinctKeep) = LogicalPlan.Distinct(sorted, Some subset, keep, true)
        // Each: the node over the sorted table, the keys of the Sort above it (the order as the node carries it), the
        // columns compared, and whether it is a join.
        let shapes: (string * LogicalPlan * SortOrder list * string list * bool) list =
            [ "Filter", LogicalPlan.Filter(sorted, bin BinaryOp.Eq (bin BinaryOp.Modulo (col "V") (i64 3L)) (i64 0L)), all, [ "Id"; "K"; "N" ], false
              "Project",
              LogicalPlan.Project(sorted, [ "Id", col "Id"; "K2", ScalarExpr.Alias(col "K", "K2"); "N", col "N"; "e", bin BinaryOp.Add (col "V") (i64 1L) ]),
              [ { byK with Expr = col "K2" }; byN; byId ],
              [ "Id"; "K2"; "e" ],
              false
              "WithColumns, a window sum",
              LogicalPlan.WithColumns(sorted, [ "w", ScalarExpr.Window(agg AggKind.Sum (col "V"), [ col "K" ], [], WindowFrame.Partition) ]),
              all,
              [ "Id"; "w" ],
              false
              "Join Inner, few rows on the right", joined JoinKind.Inner fewRight "K" "FK", all, [ "Id"; "K"; "FW" ], true
              "Join Left, few rows on the right", joined JoinKind.Left fewRight "K" "FK", all, [ "Id"; "K"; "FW" ], true
              "Join Semi, few rows on the right", joined JoinKind.Semi fewRight "K" "FK", all, [ "Id"; "K" ], true
              "Join Anti, few rows on the right", joined JoinKind.Anti fewRight "K" "FK", all, [ "Id"; "K" ], true
              "Join Inner, more rows on the right", joined JoinKind.Inner manyRight "J" "MId", all, [ "Id"; "K"; "MV" ], true
              "Join Left, more rows on the right", joined JoinKind.Left manyRight "J" "MId", all, [ "Id"; "K"; "MV" ], true
              "Join Semi, more rows on the right", joined JoinKind.Semi manyRight "J" "MId", all, [ "Id"; "K" ], true
              "Join Anti, more rows on the right", joined JoinKind.Anti manyRight "J" "MId", all, [ "Id"; "K" ], true
              "GroupBy on the leading keys",
              LogicalPlan.GroupBy(sorted, [ col "K"; col "N" ], [ "first", agg AggKind.First (col "Id"); "sum", agg AggKind.Sum (col "V") ], None, true),
              [ byK; byN ],
              [ "K"; "N"; "first"; "sum" ],
              false
              // More groups than a thread's table holds before it is put aside (16 384) where one thread has them all, and in the run that puts tables aside early: the groups are merged from many.
              "GroupBy on the leading keys and another, many groups",
              LogicalPlan.GroupBy(sorted, [ col "K"; col "N"; col "V" ], [ "first", agg AggKind.First (col "Id"); "sum", agg AggKind.Sum (col "J") ], None, true),
              [ byK; byN ],
              [ "K"; "N"; "V"; "first"; "sum" ],
              false
              "Distinct First on the leading keys and another, many rows kept", distinct [ "K"; "N"; "V" ] DistinctKeep.First, all, [ "Id"; "K"; "N" ], false
              "GroupBy on the leading key", LogicalPlan.GroupBy(sorted, [ col "K" ], [ "first", agg AggKind.First (col "Id") ], None, true), [ byK ], [ "K"; "first" ], false
              "Distinct First on the leading keys", distinct [ "K"; "N" ] DistinctKeep.First, all, [ "Id"; "K"; "N" ], false
              "Distinct First on another column", distinct [ "V" ] DistinctKeep.First, all, [ "Id"; "K"; "N" ], false
              "Distinct Any", distinct [ "K"; "V" ] DistinctKeep.Any, all, [ "Id"; "K"; "N" ], false
              "Distinct Last", distinct [ "K"; "V" ] DistinctKeep.Last, all, [ "Id"; "K"; "N" ], false
              "Distinct None", distinct [ "K"; "N"; "V" ] DistinctKeep.None, all, [ "Id"; "K"; "N" ], false
              "Limit with an offset", LogicalPlan.Limit(sorted, 1000L, 60_000u), all, [ "Id"; "K"; "N" ], false
              "WithRowIndex", LogicalPlan.WithRowIndex(sorted, "rn", None), all @ [ asc (col "rn") ], [ "Id"; "rn" ], false
              "Filter, Join Inner, WithRowIndex",
              LogicalPlan.WithRowIndex(
                  LogicalPlan.Join(
                      LogicalPlan.Filter(sorted, bin BinaryOp.Gt (col "V") (i64 200L)),
                      fewRight,
                      [ col "K" ],
                      [ col "FK" ],
                      JoinKind.Inner,
                      None,
                      JoinKeyCoalescing.Default,
                      false,
                      true
                  ),
                  "rn",
                  None
              ),
              all @ [ asc (col "rn") ],
              [ "Id"; "FW"; "rn" ],
              false ]
        let failures = ResizeArray<string>()
        let watch = Stopwatch.StartNew()
        let times = Dictionary<string, float>()
        for name, node, outer, shown, isJoin in shapes do
            let withSort = project (LogicalPlan.Sort(node, outer)) [ for c in shown -> c, col c ]
            let without = KnownOrder.dropRedundantSorts true withSort
            // The Sort above the node is gone, the one beneath it stays.
            Assert.True((without = project node [ for c in shown -> c, col c ]), name + ": the pass leaves\n" + LogicalPlanOps.formatPlan without)
            let runs: (string * (LogicalPlan -> string list * int64 array list)) list =
                [ "Polars", onPolars PlEngine.Auto inMemory
                  "Polars, streaming", onPolars PlEngine.Streaming inMemory
                  "Inazuma", onInazuma EngineOptions.Default tables
                  "Inazuma, one thread", onInazuma (EngineOptions(Threads = 1)) tables
                  "Inazuma, small morsels", onInazuma (EngineOptions(BlockRows = 256, MorselRows = 1024, RowsApart = 7, MostApart = 100)) tables
                  // Left to itself the engine leaves the Sort out of both plans, and makes groups by leading keys as the rows come:
                  // here it sorts, and hashes every grouping.
                  "Inazuma, every Sort run", onInazuma (EngineOptions(Merge = Nullable false, Group = Nullable false)) tables
                  "Inazuma, every Sort run, small morsels", onInazuma (EngineOptions(BlockRows = 256, MorselRows = 1024, RowsApart = 7, MostApart = 100, Merge = Nullable false, Group = Nullable false)) tables
                  if isJoin then
                      // The tables are below the rows at which a source is handed a join's tests of its own accord.
                      "Inazuma, the joins' tests handed to the source", onInazuma (EngineOptions(KeyTestRows = 50_000L)) tables
                      "Inazuma, the left side built", onInazuma (EngineOptions(Build = Nullable JoinSide.Left)) tables
                      "Inazuma, the right side built", onInazuma (EngineOptions(Build = Nullable JoinSide.Right)) tables ]
            let mutable first: (string * (string list * int64 array list)) option = None
            let ran = ResizeArray<string>()
            for run, execute in runs do
                for label, plan in [ "with the Sort", withSort; "without it", without ] do
                    let started = watch.Elapsed.TotalSeconds
                    try
                        let names, columns = execute plan
                        let rows = match columns with c :: _ -> c.Length | [] -> 0
                        match first with
                        | None ->
                            first <- Some(run + " " + label, (names, columns))
                            ran.Add(run + " (" + string rows + " rows)")
                        | Some(from, (expectedNames, expected)) ->
                            if label = "with the Sort" then ran.Add run
                            if names <> expectedNames then
                                failures.Add(name + ", " + run + " " + label + ": columns [" + String.concat "; " names + "], and [" + String.concat "; " expectedNames + "] on " + from)
                            elif expected.Head.Length <> rows then
                                failures.Add(name + ", " + run + " " + label + ": " + string rows + " rows, and " + string expected.Head.Length + " on " + from)
                            else
                                // The first row that differs, with the rows around it.
                                let at = seq { 0 .. rows - 1 } |> Seq.tryFind (fun i -> List.exists2 (fun (a: int64 array) (b: int64 array) -> a[i] <> b[i]) columns expected)
                                match at with
                                | None -> ()
                                | Some at ->
                                    let text (columns: int64 array list) =
                                        [ for i in max 0 (at - 2) .. min (rows - 1) (at + 3) ->
                                              "[" + (columns |> List.map (fun c -> if c[i] = Int64.MinValue then "null" else string c[i]) |> String.concat ", ") + "]" ]
                                        |> String.concat " "
                                    failures.Add(
                                        name + ", " + run + " " + label + ": row " + string at + " of " + string rows + " differs. Rows " + string (max 0 (at - 2)) + " on of ["
                                        + String.concat "; " names + "]: " + text columns + "\n  on " + from + ": " + text expected
                                    )
                    with :? UnsupportedPlanException as e ->
                        if label = "with the Sort" then ran.Add(run + ": refused (" + String.concat "; " e.Parts + ")")
                        // Only what Inazuma is known to refuse may go unchecked there: a shape refused is a shape not compared.
                        if not (run.StartsWith "Inazuma" && (name = "Distinct Last" || name = "Distinct None")) then
                            failures.Add(name + ", " + run + " " + label + ": refused (" + String.concat "; " e.Parts + ")")
                    let key = if run.StartsWith "Polars" then "Polars" else "Inazuma"
                    times[key] <- (match times.TryGetValue key with | true, t -> t | _ -> 0.0) + watch.Elapsed.TotalSeconds - started
            note ("beyond one batch, " + name + ": " + String.concat "; " ran)
        note ("beyond one batch: " + String.concat ", " [ for pair in times -> pair.Key + " " + pair.Value.ToString("F1", CultureInfo.InvariantCulture) + " s" ])
        if failures.Count > 0 then
            note ("beyond one batch, FAILURES:\n" + String.concat "\n" failures)
            Assert.Fail(string failures.Count + " runs give other rows:\n" + String.concat "\n" failures)
    finally
        for table in batches do
            for batch in table do
                batch.Dispose()
