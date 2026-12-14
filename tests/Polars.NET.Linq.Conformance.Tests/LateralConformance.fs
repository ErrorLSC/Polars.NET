/// Contract: lateral joins (LogicalIR.fs, `Lateral`). For each left row the rows of the right plan, whose OuterColumns
/// read that row: left order, then right order; with `keepsUnmatched` a left row without any comes once, the right
/// columns null. The expected rows are computed here row by row, from lists.
module Polars.NET.Linq.Conformance.Tests.LateralConformance

open System
open Xunit
open Kaminari.Samidare.IR

type Outer = { Id: int64; K: Nullable<int64>; R: int64 }
type Inner = { Id: int64; K: Nullable<int64>; V: int64; W: string }

let private lefts: Outer array =
    [| { Id = 1L; K = n 7L; R = 20L }
       { Id = 2L; K = nul; R = 5L }
       { Id = 3L; K = n 9L; R = 0L }
       { Id = 4L; K = n 7L; R = 12L }
       { Id = 5L; K = n 8L; R = 100L }
       { Id = 6L; K = n 7L; R = 20L } |]

let private rights: Inner array =
    [| { Id = 10L; K = n 8L; V = 30L; W = "a" }
       { Id = 11L; K = n 7L; V = 10L; W = "b" }
       { Id = 12L; K = nul; V = 4L; W = "c" }
       { Id = 13L; K = n 7L; V = 25L; W = "a" }
       { Id = 14L; K = n 7L; V = 10L; W = "d" }
       { Id = 15L; K = n 8L; V = 11L; W = "b" }
       { Id = 16L; K = n 6L; V = 1L; W = "d" }
       { Id = 17L; K = n 7L; V = 3L; W = "b" } |]

let private of' scope name = ScalarExpr.OuterColumn(scope, name, LogicalTypes.Int64)
let private both a b = bin BinaryOp.And a b
let private lateral left right keepsUnmatched = LogicalPlan.Lateral(left, 1, right, keepsUnmatched, Some "_r")

let private sameKey (l: Outer) (r: Inner) = l.K.HasValue && r.K.HasValue && l.K.Value = r.K.Value

/// The correlations: by a key (a null never matches, or does), by a range, both, by the outer row alone, none.
let private correlations: (string * ScalarExpr * (Outer -> Inner -> bool)) list =
    let key = bin BinaryOp.Eq (col "K") (of' 1 "K")
    let range = bin BinaryOp.LtEq (col "V") (of' 1 "R")
    let outerOnly = bin BinaryOp.Gt (of' 1 "R") (i64 10L)
    [ "key", key, sameKey
      "key, nulls equal", bin BinaryOp.EqMissing (col "K") (of' 1 "K"), (fun l r -> sameKey l r || not l.K.HasValue && not r.K.HasValue)
      "range", range, (fun l r -> r.V <= l.R)
      "key and range", both key range, (fun l r -> sameKey l r && r.V <= l.R)
      "key and outer", both key outerOnly, (fun l r -> sameKey l r && l.R > 10L)
      "outer", outerOnly, (fun l _ -> l.R > 10L)
      "none", bool true, (fun _ _ -> true) ]

/// What the right side does with its rows: the plan, and the same over a list.
let private bodies: (string * (LogicalPlan -> LogicalPlan) * (Inner list -> Inner list)) list =
    let byValue p = LogicalPlan.Sort(p, [ { asc (col "V") with Descending = true } ])
    let sorted = List.sortBy (fun (r: Inner) -> -r.V)
    [ "rows", id, id
      "sorted", byValue, sorted
      "first two", (fun p -> LogicalPlan.Limit(byValue p, 0L, 2u)), (sorted >> List.truncate 2)
      "second", (fun p -> LogicalPlan.Limit(byValue p, 1L, 1u)), (sorted >> List.truncate 2 >> (fun r -> List.skip (min 1 r.Length) r))
      "last", (fun p -> LogicalPlan.Limit(p, -1L, 1u)), (fun r -> List.skip (max 0 (r.Length - 1)) r)
      "distinct", (fun p -> LogicalPlan.Distinct(p, Some [ "V" ], DistinctKeep.First, true)), List.distinctBy (fun (r: Inner) -> r.V) ]

let private rowOf (l: Outer) (r: Inner option) : obj list =
    let left: obj list = [ l.Id; l.K; l.R ]
    match r with
    | Some r -> left @ [ r.Id; r.K; r.V; r.W ]
    | None -> left @ [ null; null; null; null ]

let private expected keepsUnmatched (rowsFor: Outer -> Inner list) =
    [ for l in lefts do
        match rowsFor l with
        | [] -> if keepsUnmatched then yield rowOf l None
        | rows -> for r in rows -> rowOf l (Some r) ]

[<Fact>]
let ``Each left row gets the rows its right side gives for it, in order`` () =
    for _, predicate, matches in correlations do
        for _, plan, rows in bodies do
            for keepsUnmatched in [ false; true ] do
                let t = Tables()
                let left = t.Scan lefts
                Conformance.rowsInOrder t
                    (lateral left (plan (filter (t.Scan rights) predicate)) keepsUnmatched)
                    (expected keepsUnmatched (fun l -> rights |> List.ofArray |> List.filter (matches l) |> rows))

[<Fact>]
let ``The columns are those of a join with the suffix`` () =
    for predicate in [ bin BinaryOp.Eq (col "K") (of' 1 "K"); bin BinaryOp.LtEq (col "V") (of' 1 "R"); bool true ] do
        for keepsUnmatched in [ false; true ] do
            let t = Tables()
            Conformance.columns t (lateral (t.Scan lefts) (filter (t.Scan rights) predicate) keepsUnmatched) [ "Id"; "K"; "R"; "Id_r"; "K_r"; "V"; "W" ]

[<Fact>]
let ``An aggregate without a grouping gives each left row one row`` () =
    for _, predicate, matches in correlations do
        for keepsUnmatched in [ false; true ] do
            let t = Tables()
            let left = t.Scan lefts
            let totals = project (filter (t.Scan rights) predicate) [ "n", len; "s", agg AggKind.Sum (bin BinaryOp.Add (col "V") (of' 1 "R")); "m", agg AggKind.Max (col "V") ]
            let rows =
                [ for l in lefts ->
                    let mine = rights |> Array.filter (matches l)
                    let most: obj = if mine.Length = 0 then null else box (mine |> Array.map _.V |> Array.max)
                    ([ l.Id; mine.Length; mine |> Array.sumBy (fun r -> r.V + l.R); most ]: obj list) ]
            Conformance.rowsInOrder t (project (lateral left totals keepsUnmatched) [ "Id", col "Id"; "n", col "n"; "s", col "s"; "m", col "m" ]) rows

[<Fact>]
let ``A grouping, and values of the left row among the right side's columns`` () =
    for _, predicate, matches in correlations do
        let t = Tables()
        let left = t.Scan lefts
        let groups = LogicalPlan.GroupBy(filter (t.Scan rights) predicate, [ col "W" ], [ "s", agg AggKind.Sum (col "V") ], None, true)
        let right = project groups [ "W", col "W"; "x", bin BinaryOp.Add (col "s") (of' 1 "Id") ]
        Conformance.rowsInOrder t (project (lateral left right false) [ "Id", col "Id"; "W", col "W"; "x", col "x" ])
            [ for l in lefts do
                for w, rows in rights |> Array.filter (matches l) |> Array.groupBy _.W do
                    yield ([ l.Id; w; (rows |> Array.sumBy _.V) + l.Id ]: obj list) ]

[<Fact>]
let ``A subquery in the right side reads the left row and its own`` () =
    for keepsUnmatched in [ false; true ] do
        let t = Tables()
        let left = t.Scan lefts
        // No other row of the key with a greater value below the left row's.
        let greater = filter (t.Scan rights) (both (bin BinaryOp.Eq (col "K") (of' 2 "K")) (both (bin BinaryOp.Gt (col "V") (of' 2 "V")) (bin BinaryOp.LtEq (col "V") (of' 1 "R"))))
        let right = filter (t.Scan rights) (both (both (bin BinaryOp.Eq (col "K") (of' 1 "K")) (bin BinaryOp.LtEq (col "V") (of' 1 "R"))) (not' (ScalarExpr.Subquery(2, greater, SubqueryKind.Exists))))
        let mine (l: Outer) =
            let reached = rights |> List.ofArray |> List.filter (fun r -> sameKey l r && r.V <= l.R)
            reached |> List.filter (fun r -> not (reached |> List.exists (fun other -> other.V > r.V)))
        Conformance.rowsInOrder t (lateral left right keepsUnmatched) (expected keepsUnmatched mine)

/// The value of the first row, by value, of the rows a lateral join in a subquery gives: for each left row, the rows of
/// its key joined laterally with the first row of no greater value, the subquery's outer row read where `reads` says.
[<Fact>]
let ``A lateral join inside a subquery and inside a lateral join`` () =
    for leftReads, rightReads in [ true, false; false, true; true, true ] do
        let inner (t: Tables) scope =
            let left = t.Scan rights
            let left = if leftReads then filter left (bin BinaryOp.Eq (col "K") (of' scope "K")) else left
            let below = bin BinaryOp.Lt (col "V") (of' 3 "V")
            let below = if rightReads then both below (bin BinaryOp.LtEq (col "V") (of' scope "R")) else below
            let first = LogicalPlan.Limit(LogicalPlan.Sort(filter (t.Scan rights) below, [ { asc (col "V") with Descending = true } ]), 0L, 1u)
            project (LogicalPlan.Lateral(left, 3, first, true, Some "_i")) [ "a", col "Id"; "b", col "Id_i" ]
        let innerRows (l: Outer) =
            [ for r in rights do
                if not leftReads || sameKey l r then
                    let below = rights |> List.ofArray |> List.filter (fun b -> b.V < r.V && (not rightReads || b.V <= l.R)) |> List.sortBy (fun b -> -b.V)
                    yield r.Id, (match below with b :: _ -> Nullable b.Id | [] -> nul) ]
        let t = Tables()
        let left = t.Scan lefts
        Conformance.rowsInOrder t (project (lateral left (inner t 1) true) [ "Id", col "Id"; "a", col "a"; "b", col "b" ])
            [ for l in lefts do
                match innerRows l with
                | [] -> yield ([ l.Id; null; null ]: obj list)
                | rows -> for a, b in rows -> ([ l.Id; a; b ]: obj list) ]
        let t = Tables()
        let left = t.Scan lefts
        let sum = ScalarExpr.Subquery(1, project (inner t 1) [ "s", agg AggKind.Sum (col "b") ], SubqueryKind.Scalar)
        Conformance.rowsInOrder t (project left [ "Id", col "Id"; "s", sum ])
            [ for l in lefts -> ([ l.Id; innerRows l |> List.sumBy (fun (_, b) -> b.GetValueOrDefault()) ]: obj list) ]

[<Fact>]
let ``A lateral join after a lateral join reads the columns of both`` () =
    let t = Tables()
    let first = LogicalPlan.Limit(filter (t.Scan rights) (bin BinaryOp.Eq (col "K") (of' 1 "K")), 0L, 2u)
    let left = lateral (t.Scan lefts) first false
    let second = LogicalPlan.Limit(filter (t.Scan rights) (both (bin BinaryOp.Lt (col "V") (of' 2 "V")) (bin BinaryOp.LtEq (col "V") (of' 2 "R"))), 0L, 1u)
    let plan = LogicalPlan.Lateral(left, 2, second, true, Some "_s")
    Conformance.rowsInOrder t (project plan [ "a", col "Id"; "b", col "Id_r"; "c", col "Id_s" ])
        [ for l in lefts do
            for r in rights |> List.ofArray |> List.filter (sameKey l) |> List.truncate 2 do
                let c = rights |> Array.tryFind (fun c -> c.V < r.V && c.V <= l.R)
                yield ([ l.Id; r.Id; (match c with Some c -> Nullable c.Id | None -> nul) ]: obj list) ]

[<Fact>]
let ``A check in the right side fails only for the rows the correlation reaches`` () =
    let error = { Kind = QueryErrorKind.InvalidOperation; Message = "two" }
    let check = ScalarFunction.AssertCount { Min = 0L; Max = Some 1L; TooFew = error; TooMany = error }
    let plan (t: Tables) key =
        let one = project (filter (t.Scan rights) (bin BinaryOp.Eq (col "K") (of' 1 "K"))) [ "v", fn check [ len; agg AggKind.First (col "V"); ScalarExprOps.unguarded ] ]
        project (lateral (filter (t.Scan lefts) (bin BinaryOp.Eq (col "Id") (i64 key))) one false) [ "Id", col "Id"; "v", col "v" ]
    let t = Tables()
    Conformance.rowsInOrder t (plan t 3L) [ [ 3L; null ] ]
    let t = Tables()
    Conformance.raises<InvalidOperationException> t (plan t 5L) "two"
    // In a subquery: the check runs for the right rows of the outer row's key alone. Of 6 (value 1) there is one row
    // of a value up to its own, of 7 several.
    let inSubquery (t: Tables) (keys: Outer array) =
        let upTo = filter (t.Scan rights) (bin BinaryOp.LtEq (col "V") (of' 3 "V"))
        let one = project upTo [ "v", fn check [ len; agg AggKind.First (col "V"); ScalarExprOps.unguarded ] ]
        let pairs = LogicalPlan.Lateral(filter (t.Scan rights) (bin BinaryOp.Eq (col "K") (of' 2 "K")), 3, one, false, Some "_i")
        project (t.Scan keys) [ "Id", col "Id"; "s", ScalarExpr.Subquery(2, project pairs [ "s", agg AggKind.Sum (col "v") ], SubqueryKind.Scalar) ]
    let t = Tables()
    Conformance.rowsInOrder t (inSubquery t [| { Id = 1L; K = n 6L; R = 0L }; { Id = 2L; K = n 5L; R = 0L } |]) [ [ 1L; 1L ]; [ 2L; 0L ] ]
    let t = Tables()
    Conformance.raises<InvalidOperationException> t (inSubquery t [| { Id = 1L; K = n 7L; R = 0L } |]) "two"

[<Fact>]
let ``A right side the pass cannot strip is reported`` () =
    let t = Tables()
    let mine = filter (t.Scan rights) (bin BinaryOp.Eq (col "K") (of' 1 "K"))
    let full = LogicalPlan.Join(mine, t.Scan rights, [ col "V" ], [ col "V" ], JoinKind.Full, None, JoinKeyCoalescing.KeepBoth, false, true)
    Conformance.unsupported (lateral (t.Scan lefts) full false)
