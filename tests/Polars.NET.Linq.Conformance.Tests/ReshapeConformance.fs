/// Contract for the reshaping nodes.
/// - Explode: one row per list element, rows in input order and elements in list order. An empty list gives a
///   null row with `emptyAsNull` (otherwise none); a null list gives a null row with `keepNulls` (otherwise none).
/// - Unpivot: the columns of the index, then one for each list of cells; every row as many times as a list has cells,
///   those rows one behind the other, in input row order.
/// - JoinAsOf: every left row once, in left order, with the right row whose `on` key is nearest by the strategy
///   (Backward: greatest key <= the left key; Forward: least >= ; Nearest: closest), among right rows with
///   equal `by` keys; `<=` / `>=` become `<` / `>` without AllowEq. No such row gives nulls.
/// - GroupingSets: one block per level, in Levels order. A level groups by its subset of keys (groups in
///   first-key order; an empty subset is one grand-total row); keys outside the subset are null, and the level's
///   own literals set their columns.
module Polars.NET.Linq.Conformance.Tests.ReshapeConformance

open System
open System.Collections.Generic
open Xunit
open Kaminari.Samidare.IR

type LR = { Id: int64; Xs: List<Nullable<int64>> }

[<Fact>]
let ``Explode lists elements in order and handles empty and null lists by its flags`` () =
    let t = Tables()
    let rows: LR array =
        [| { Id = 1L; Xs = List [ n 10L; n 11L ] }; { Id = 2L; Xs = List() }; { Id = 3L; Xs = null }; { Id = 4L; Xs = List [ nul; n 40L ] } |]
    let explode emptyAsNull keepNulls = LogicalPlan.Explode(t.Scan rows, [ "Xs" ], emptyAsNull, keepNulls)
    Conformance.rowsInOrder t (explode true true) [ [ 1L; 10L ]; [ 1L; 11L ]; [ 2L; null ]; [ 3L; null ]; [ 4L; null ]; [ 4L; 40L ] ]
    Conformance.rowsInOrder t (explode false false) [ [ 1L; 10L ]; [ 1L; 11L ]; [ 4L; null ]; [ 4L; 40L ] ]

type WIDE = { Id: int64; A: int64; B: int64 }

[<Fact>]
let ``Unpivot gives the rows made of a row one behind the other`` () =
    let t = Tables()
    let rows: WIDE array = [| { Id = 1L; A = 10L; B = 20L }; { Id = 2L; A = 11L; B = 21L } |]
    let text s = ScalarExpr.Literal(LiteralValue.String s)
    let plan = LogicalPlan.Unpivot(t.Scan rows, [ "Id" ], [ "variable", [ text "B"; text "A" ]; "value", [ col "B"; col "A" ] ])
    Conformance.columns t plan [ "Id"; "variable"; "value" ]
    Conformance.rowsInOrder t plan [ [ 1L; "B"; 20L ]; [ 1L; "A"; 10L ]; [ 2L; "B"; 21L ]; [ 2L; "A"; 11L ] ]

type LT = { Id: int64; G: int64; T: int64 }
type RT = { RG: int64; RT: int64; RV: string }

let private asOf strategy allowEq (by: bool) (t: Tables) =
    let left: LT array = [| { Id = 1L; G = 1L; T = 1L }; { Id = 2L; G = 2L; T = 4L }; { Id = 3L; G = 1L; T = 5L }; { Id = 4L; G = 1L; T = 10L } |]
    let right: RT array = [| { RG = 1L; RT = 2L; RV = "a" }; { RG = 2L; RT = 4L; RV = "b" }; { RG = 1L; RT = 8L; RV = "c" } |]
    let spec =
        {
            How = AsofKind.Left
            LeftOn = col "T"
            RightOn = col "RT"
            LeftBy = (if by then [ col "G" ] else [])
            RightBy = (if by then [ col "RG" ] else [])
            Strategy = strategy
            Tolerance = None
            AllowEq = allowEq
            InputsInOrder = false
            MaintainOrder = true
            Suffix = None
        }
    project (LogicalPlan.JoinAsOf(t.Scan left, t.Scan right, spec)) [ "Id", col "Id"; "RV", col "RV" ]

[<Fact>]
let ``AsOf join matches each left row once, in left order, by its strategy`` () =
    let t = Tables()
    Conformance.rowsInOrder t (asOf AsofStrategy.Backward true false t) [ [ 1L; null ]; [ 2L; "b" ]; [ 3L; "b" ]; [ 4L; "c" ] ]
    Conformance.rowsInOrder t (asOf AsofStrategy.Forward true false t) [ [ 1L; "a" ]; [ 2L; "b" ]; [ 3L; "c" ]; [ 4L; null ] ]
    Conformance.rowsInOrder t (asOf AsofStrategy.Nearest true false t) [ [ 1L; "a" ]; [ 2L; "b" ]; [ 3L; "b" ]; [ 4L; "c" ] ]

[<Fact>]
let ``AsOf join without AllowEq skips equal keys and by keys partition the match`` () =
    let t = Tables()
    Conformance.rowsInOrder t (asOf AsofStrategy.Backward false false t) [ [ 1L; null ]; [ 2L; "a" ]; [ 3L; "b" ]; [ 4L; "c" ] ]
    Conformance.rowsInOrder t (asOf AsofStrategy.Backward true true t) [ [ 1L; null ]; [ 2L; "b" ]; [ 3L; "a" ]; [ 4L; "c" ] ]

/// `by` keys may be computed, on either side; the result has none of them as columns of their own.
[<Fact>]
let ``AsOf join partitions by computed keys`` () =
    let t = Tables()
    let shifted key by = bin BinaryOp.Add (col key) (i64 by)
    let withBy leftBy rightBy =
        match asOf AsofStrategy.Backward true true t with
        | LogicalPlan.Project(LogicalPlan.JoinAsOf(left, right, spec), columns) ->
            LogicalPlan.Project(LogicalPlan.JoinAsOf(left, right, { spec with LeftBy = leftBy; RightBy = rightBy }), columns)
        | other -> other
    Conformance.rowsInOrder t (withBy [ shifted "G" 1L ] [ col "RG" ]) [ [ 1L; null ]; [ 2L; null ]; [ 3L; "b" ]; [ 4L; "b" ] ]
    Conformance.rowsInOrder t (withBy [ col "G" ] [ shifted "RG" 0L ]) [ [ 1L; null ]; [ 2L; "b" ]; [ 3L; "a" ]; [ 4L; "c" ] ]
    Conformance.rowsInOrder t (withBy [ col "G"; shifted "G" 0L ] [ col "RG"; shifted "RG" 0L ]) [ [ 1L; null ]; [ 2L; "b" ]; [ 3L; "a" ]; [ 4L; "c" ] ]
    match withBy [ shifted "G" 1L ] [ shifted "RG" 0L ] with
    | LogicalPlan.Project(join, _) -> Conformance.columns t (LogicalPlan.Filter(join, bool true)) [ "Id"; "G"; "T"; "RG"; "RT"; "RV" ]
    | other -> failwithf "unexpected plan %s" (LogicalPlanOps.formatPlan other)

let private withSpec (change: LogicalAsOfJoinSpec -> LogicalAsOfJoinSpec) (plan: LogicalPlan) =
    match plan with
    | LogicalPlan.Project(LogicalPlan.JoinAsOf(left, right, spec), _) -> LogicalPlan.JoinAsOf(left, right, change spec)
    | other -> failwith ("unexpected plan " + LogicalPlanOps.formatPlan other)

/// Which rows come out is the join's kind; every column of both sides is kept, equal keys of one name or two.
[<Fact>]
let ``AsOf join gives the rows of its kind`` () =
    let t = Tables()
    let join kind = asOf AsofStrategy.Backward true true t |> withSpec (fun spec -> { spec with How = kind })
    let matched = [ [ box 2L; 2L; 4L; 2L; 4L; "b" ]; [ 3L; 1L; 5L; 1L; 2L; "a" ]; [ 4L; 1L; 10L; 1L; 8L; "c" ] ]
    Conformance.columns t (join AsofKind.Left) [ "Id"; "G"; "T"; "RG"; "RT"; "RV" ]
    Conformance.rowsInOrder t (join AsofKind.Left) ([ box 1L; 1L; 1L; null; null; null ] :: matched)
    Conformance.rowsInOrder t (join AsofKind.Inner) matched
    Conformance.columns t (join AsofKind.Semi) [ "Id"; "G"; "T" ]
    Conformance.rowsInOrder t (join AsofKind.Semi) [ [ 2L; 2L; 4L ]; [ 3L; 1L; 5L ]; [ 4L; 1L; 10L ] ]
    Conformance.rowsInOrder t (join AsofKind.Anti) [ [ 1L; 1L; 1L ] ]
    Conformance.columns t (join AsofKind.Right) [ "Id"; "G"; "T"; "RG"; "RT"; "RV" ]
    Conformance.rowsInOrder t (join AsofKind.Right) matched
    Conformance.rowsInOrder t (join AsofKind.Full) ([ box 1L; 1L; 1L; null; null; null ] :: matched)

type LT3 = { Id: int64; T: Nullable<int64> }
type RT3 = { T: Nullable<int64>; RV: string }

/// The right rows that are no left row's match come behind the others, those with a null key too; a name both sides have is the right's with the suffix.
[<Fact>]
let ``AsOf join gives the right rows without a match behind the others`` () =
    let t = Tables()
    let left: LT3 array = [| { Id = 1L; T = n 9L }; { Id = 2L; T = n 1L }; { Id = 3L; T = nul }; { Id = 4L; T = n 8L } |]
    let right: RT3 array = [| { T = n 20L; RV = "late" }; { T = n 7L; RV = "seven" }; { T = nul; RV = "none" }; { T = n 3L; RV = "three" }; { T = n 7L; RV = "seven again" } |]
    let join kind ordered =
        LogicalPlan.JoinAsOf(t.Scan left, t.Scan right, {
            How = kind; LeftOn = col "T"; RightOn = col "T"; LeftBy = []; RightBy = []; Strategy = AsofStrategy.Backward; Tolerance = None
            AllowEq = true; InputsInOrder = false; MaintainOrder = ordered; Suffix = Some "_r" })
    let alone: obj list list = [ [ null; null; 20L; "late" ]; [ null; null; 7L; "seven" ]; [ null; null; null; "none" ]; [ null; null; 3L; "three" ] ]
    let first: obj list = [ 1L; 9L; 7L; "seven again" ]
    let last: obj list = [ 4L; 8L; 7L; "seven again" ]
    Conformance.columns t (join AsofKind.Full true) [ "Id"; "T"; "T_r"; "RV" ]
    Conformance.rowsInOrder t (join AsofKind.Right true) ([ first; last ] @ alone)
    Conformance.rowsInOrder t (join AsofKind.Full true) ([ first; [ 2L; 1L; null; null ]; [ 3L; null; null; null ]; last ] @ alone)
    Conformance.rowsInAnyOrder t (join AsofKind.Right false) ([ first; last ] @ alone)

/// The sides come in any order, and the left rows leave in theirs.
[<Fact>]
let ``AsOf join asks no order of its inputs`` () =
    let t = Tables()
    let left: LT array = [| { Id = 1L; G = 1L; T = 10L }; { Id = 2L; G = 2L; T = 4L }; { Id = 3L; G = 1L; T = 1L }; { Id = 4L; G = 1L; T = 5L } |]
    let right: RT array = [| { RG = 1L; RT = 8L; RV = "c" }; { RG = 1L; RT = 2L; RV = "a" }; { RG = 2L; RT = 4L; RV = "b" } |]
    let plan = asOf AsofStrategy.Backward true true t
    match plan with
    | LogicalPlan.Project(LogicalPlan.JoinAsOf(_, _, spec), columns) ->
        let plan = LogicalPlan.Project(LogicalPlan.JoinAsOf(t.Scan left, t.Scan right, spec), columns)
        Conformance.rowsInOrder t plan [ [ 1L; "c" ]; [ 2L; "b" ]; [ 3L; null ]; [ 4L; "a" ] ]
        // Without the order of the left asked for: the same rows.
        Conformance.rowsInAnyOrder t (LogicalPlan.Project(LogicalPlan.JoinAsOf(t.Scan left, t.Scan right, { spec with MaintainOrder = false }), columns)) [ [ 1L; "c" ]; [ 2L; "b" ]; [ 3L; null ]; [ 4L; "a" ] ]
    | other -> failwith (LogicalPlanOps.formatPlan other)

/// Of right rows equal in all keys Forward takes the first that came, the others the last; of two keys at one distance Nearest takes the greater.
[<Fact>]
let ``AsOf join takes of equal right rows the first forward and else the last`` () =
    let t = Tables()
    let left: LT array = [| { Id = 1L; G = 1L; T = 5L }; { Id = 2L; G = 1L; T = 7L }; { Id = 3L; G = 1L; T = 2L } |]
    let right: RT array = [| { RG = 1L; RT = 7L; RV = "7a" }; { RG = 1L; RT = 3L; RV = "3a" }; { RG = 1L; RT = 7L; RV = "7b" }; { RG = 1L; RT = 3L; RV = "3b" }; { RG = 1L; RT = 3L; RV = "3c" } |]
    let join strategy allowEq =
        match asOf strategy allowEq true t with
        | LogicalPlan.Project(LogicalPlan.JoinAsOf(_, _, spec), columns) -> LogicalPlan.Project(LogicalPlan.JoinAsOf(t.Scan left, t.Scan right, spec), columns)
        | other -> other
    Conformance.rowsInOrder t (join AsofStrategy.Backward true) [ [ 1L; "3c" ]; [ 2L; "7b" ]; [ 3L; null ] ]
    Conformance.rowsInOrder t (join AsofStrategy.Backward false) [ [ 1L; "3c" ]; [ 2L; "3c" ]; [ 3L; null ] ]
    Conformance.rowsInOrder t (join AsofStrategy.Forward true) [ [ 1L; "7a" ]; [ 2L; "7a" ]; [ 3L; "3a" ] ]
    Conformance.rowsInOrder t (join AsofStrategy.Forward false) [ [ 1L; "7a" ]; [ 2L; null ]; [ 3L; "3a" ] ]
    Conformance.rowsInOrder t (join AsofStrategy.Nearest true) [ [ 1L; "7b" ]; [ 2L; "7b" ]; [ 3L; "3c" ] ]
    Conformance.rowsInOrder t (join AsofStrategy.Nearest false) [ [ 1L; "7b" ]; [ 2L; "3c" ]; [ 3L; "3c" ] ]

/// Row counts and numbers at the end of their type (UInt32).
[<Fact>]
let ``SkipLast of more rows than there are leaves none, and row numbers start anywhere`` () =
    let t = Tables()
    let rows = t.Scan [| { RG = 1L; RT = 2L; RV = "a" }; { RG = 2L; RT = 4L; RV = "b" } |]
    let names plan = project plan [ "RV", col "RV" ]
    Conformance.rowsInOrder t (names (LogicalPlan.SkipLast(rows, 1u))) [ [ "a" ] ]
    for count in [ 2u; 3u; UInt32.MaxValue ] do
        Conformance.rowsInOrder t (names (LogicalPlan.SkipLast(rows, count))) []
    for offset in [ 5u; UInt32.MaxValue - 1u ] do
        let numbered = LogicalPlan.WithRowIndex(rows, "i", Some offset)
        Conformance.rowsInOrder t (project numbered [ "i", col "i" ]) [ [ int64 offset ]; [ int64 offset + 1L ] ]

type SALE = { R: string; C: string; Amount: int64 }

let private sales: SALE array =
    [| { R = "east"; C = "x"; Amount = 1L }; { R = "west"; C = "y"; Amount = 2L }; { R = "east"; C = "y"; Amount = 4L }; { R = "east"; C = "x"; Amount = 8L } |]

let private groupingSets (t: Tables) levels =
    let spec =
        {
            KeyAliases = [ "R", col "R"; "C", col "C" ]
            Aggs = [ "total", agg AggKind.Sum (col "Amount") ]
            Levels = levels
            OutputColumns = [ "R"; "C"; "total"; "level" ]
            LevelMerges = None
            MaintainOrder = true
        }
    LogicalPlan.GroupingSets(t.Scan sales, spec)

[<Fact>]
let ``GroupingSets lists one block per level, each with its own literals`` () =
    let t = Tables()
    let plan = groupingSets t [ [ 0; 1 ], Map [ "level", i64 7L ]; [ 0 ], Map [ "level", i64 1L ]; [], Map [ "level", i64 2L ] ]
    Conformance.rowsInOrder t plan [
        [ "east"; "x"; 9L; 7L ]; [ "west"; "y"; 2L; 7L ]; [ "east"; "y"; 4L; 7L ]
        [ "east"; null; 13L; 1L ]; [ "west"; null; 2L; 1L ]
        [ null; null; 15L; 2L ]
    ]

[<Fact>]
let ``GroupingSets without a level of every key`` () =
    let t = Tables()
    let plan = groupingSets t [ [ 1 ], Map [ "level", i64 1L ]; [], Map [ "level", i64 3L ] ]
    Conformance.rowsInOrder t plan [ [ null; "x"; 9L; 1L ]; [ null; "y"; 6L; 1L ]; [ null; null; 15L; 3L ] ]

type LT2 = { Id: int64; G: Nullable<int64>; T: Nullable<int64> }
type RT2 = { RG: Nullable<int64>; RT: Nullable<int64>; RV: string }

[<Fact>]
let ``AsOf join never matches a null on or by key`` () =
    let left: LT2 array = [| { Id = 1L; G = n 1L; T = nul }; { Id = 2L; G = nul; T = n 5L }; { Id = 3L; G = n 1L; T = n 5L } |]
    let right: RT2 array = [| { RG = n 1L; RT = n 2L; RV = "a" }; { RG = nul; RT = n 3L; RV = "n" }; { RG = n 1L; RT = nul; RV = "z" } |]
    let plan by (t: Tables) =
        let spec =
            {
                How = AsofKind.Left; LeftOn = col "T"; RightOn = col "RT"
                LeftBy = (if by then [ col "G" ] else []); RightBy = (if by then [ col "RG" ] else [])
                Strategy = AsofStrategy.Backward; Tolerance = None
                AllowEq = true; InputsInOrder = false; MaintainOrder = true; Suffix = None
            }
        project (LogicalPlan.JoinAsOf(t.Scan left, t.Scan right, spec)) [ "Id", col "Id"; "RV", col "RV" ]
    let t1 = Tables()
    Conformance.rowsInOrder t1 (plan false t1) [ [ 1L; null ]; [ 2L; "n" ]; [ 3L; "n" ] ]
    let t2 = Tables()
    Conformance.rowsInOrder t2 (plan true t2) [ [ 1L; null ]; [ 2L; null ]; [ 3L; "a" ] ]

type L2 = { Id: int64; A: List<int64>; B: List<int64> }

[<Fact>]
let ``Explode of several columns pairs elements and fails on unequal lengths`` () =
    let t = Tables()
    let equal: L2 array = [| { Id = 1L; A = List [ 1L; 2L ]; B = List [ 10L; 20L ] }; { Id = 2L; A = List [ 3L ]; B = List [ 30L ] } |]
    Conformance.rowsInOrder t (LogicalPlan.Explode(t.Scan equal, [ "A"; "B" ], true, true)) [ [ 1L; 1L; 10L ]; [ 1L; 2L; 20L ]; [ 2L; 3L; 30L ] ]
    let t2 = Tables()
    let unequal: L2 array = [| { Id = 1L; A = List [ 1L; 2L ]; B = List [ 10L ] } |]
    for engine in Engines.all do
        let mutable refused = false
        let ex = Record.Exception(fun () -> refused <- (Refusals.run engine (LogicalPlan.Explode(t2.Scan unequal, [ "A"; "B" ], true, true)) t2.Sources).IsNone)
        if not refused then Assert.NotNull ex

[<Fact>]
let ``Over no rows a grouping has no groups, and a grand-total level still has its row`` () =
    let t = Tables()
    let none = filter (t.Scan sales) (bin BinaryOp.Eq (col "R") (str "north"))
    Conformance.rowsInOrder t (LogicalPlan.GroupBy(none, [ col "R" ], [ "n", len ], None, true)) []
    Conformance.rowsInOrder t (project none [ "n", len; "total", agg AggKind.Sum (col "Amount") ]) [ [ 0L; 0L ] ]
    let spec =
        {
            KeyAliases = [ "R", col "R" ]
            Aggs = [ "n", len; "total", agg AggKind.Sum (col "Amount") ]
            Levels = [ [ 0 ], Map.empty; [], Map.empty ]
            OutputColumns = [ "R"; "n"; "total" ]
            LevelMerges = None
            MaintainOrder = true
        }
    Conformance.rowsInOrder t (LogicalPlan.GroupingSets(none, spec)) [ [ null; 0L; 0L ] ]
