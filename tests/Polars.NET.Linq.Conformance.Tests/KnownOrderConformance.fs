/// Contract: the rows of a plan come in the order KnownOrder derives for it (Passes/KnownOrder.fs), on every engine:
/// a stable Sort of them by that order moves no row. An optimizer may then drop such a Sort, so the derivation is
/// checked by running plans, generated ones and a few written out.
module Polars.NET.Linq.Conformance.Tests.KnownOrderConformance

open System
open System.Collections.Generic
open System.Globalization
open System.IO
open Apache.Arrow.Types
open Xunit
open Kaminari.Inazuma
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
      UnorderedJoinsKeepLeft = false }

let private facts: OrderFacts = factsOf declared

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

/// Whether a node of the plan gives its rows in no stated order, or any one of equal rows: two runs of the plan may
/// then differ, in the order of their rows and (a Limit, a Distinct or a join above) in the rows themselves.
let private hasUnorderedNode (plan: LogicalPlan) =
    plan
    |> exists (fun node ->
        match node with
        | LogicalPlan.Join(_, _, _, _, _, _, _, _, false)
        | LogicalPlan.GroupBy(_, _, _, _, false)
        | LogicalPlan.Distinct(_, _, DistinctKeep.Any, _)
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
    holds [ key "K" true (ValueSome false); key "N" true (ValueSome true); key "Id" false ValueNone ] (sort [ { Expr = col "K"; Descending = true; NullsLast = false } ])
    holds [ key "S" true (ValueSome true); key "K" true (ValueSome false); key "N" true (ValueSome true); key "Id" false ValueNone ]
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

/// KnownOrder gives no order to a Distinct keeping the last row: the IR does not say whether the row stands where the
/// value first appears or at its own place. What the engines do is written out, not asserted.
[<Fact>]
let ``An ordered Distinct keeping the last row has no known order`` () =
    let t = Tables()
    let rows: OD array = [| { Id = 1L; K = 1L }; { Id = 2L; K = 2L }; { Id = 3L; K = 1L }; { Id = 4L; K = 3L }; { Id = 5L; K = 2L } |]
    let plan = LogicalPlan.Distinct(LogicalPlan.Sort(t.Scan rows, [ asc (col "Id") ]), Some [ "K" ], DistinctKeep.Last, true)
    Assert.Empty(KnownOrder.ofPlan facts plan)
    for engine in Engines.all do
        try
            let ids = (engine.Execute(plan, t.Sources)).Rows |> List.map (fun r -> Convert.ToInt64(List.head r))
            let place =
                match ids with
                | [ 3L; 4L; 5L ] -> "each row at its own place (last occurrence): still in the input's order"
                | [ 3L; 5L; 4L ] -> "each row where its value first appears: not in the input's order"
                | _ -> "another order"
            note ("Distinct keep Last, ordered, " + engine.Name + ": Ids " + (ids |> List.map string |> String.concat ", ") + " (" + place + ")")
            Assert.Equal<int64 list>([ 3L; 4L; 5L ], List.sort ids)
        with :? UnsupportedPlanException as e ->
            // Inazuma keeps no last row.
            note ("Distinct keep Last, ordered, " + engine.Name + ": refused (" + String.concat "; " e.Parts + ")")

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

    let sort (plan: LogicalPlan) : LogicalPlan =
        let columns = columnsOf plan
        LogicalPlan.Sort(
            plan,
            [ for _ in 1 .. 1 + random.Next 3 ->
                  let name, kind = pickColumn columns
                  // Now and then a key that is no column; a column drawn twice is a duplicate key.
                  order (if kind = Int && chance 0.12 then bin BinaryOp.Add (col name) (i64 1L) else col name) ]
        )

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
    for index in 0 .. planCount - 1 do
        let plan = Generator(firstSeed + index).Plan()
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
        // Measured: Inazuma ran 627 plans (it refuses SkipLast, Reverse, a Distinct keeping the last row or none, and a
        // Limit from the end); 434 plans have a known order (119 of one key, 120 of two, 195 of more), and Inazuma was
        // asked to sort 371 of them.
        Assert.True(get ran "Inazuma" >= 500, "Inazuma runs " + string (get ran "Inazuma") + " plans, of at least 500")
        Assert.True(get sorted "Polars" >= 345, "Polars sorts " + string (get sorted "Polars") + " plans by a known order, of at least 345")
        Assert.True(get sorted "Inazuma" >= 295, "Inazuma sorts " + string (get sorted "Inazuma") + " plans by a known order, of at least 295")
        Assert.True(lengths[1] >= 95 && lengths[2] >= 95 && lengths[3] >= 155, "plans have known orders of one, two and more keys")
        // Every rule that gives an order gave one, often.
        for name, least in
            [ "Scan", 700; "Filter", 150; "Limit", 230; "SkipLast", 25; "Sort", 380; "Project", 400; "WithColumns", 125; "Rename", 70; "WithRowIndex", 115
              "GroupBy, ordered", 40; "Distinct First, ordered", 25; "Distinct None, ordered", 8
              "Join Inner, ordered", 15; "Join Left, ordered", 15; "Join Semi, ordered", 8; "Join Anti, ordered", 10; "Join Cross, ordered", 14 ] do
            let _, _, gives = match nodes.TryGetValue name with | true, v -> v | _ -> 0, 0, 0
            Assert.True(gives >= least, name + ": " + string gives + " nodes with a known order, of at least " + string least)
