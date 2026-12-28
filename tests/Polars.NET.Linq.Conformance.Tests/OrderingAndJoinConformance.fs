/// Contract: Filter, Project and WithColumns keep row order. Sort is stable and places nulls by NullsLast.
/// Union lists the left rows, then the right (without isAll, the first of equal rows). Distinct with maintainOrder keeps the kept rows in input order.
/// Limit takes `count` rows after `offset`. Inner and Left joins list rows in left order, then right order
/// among matches; Semi and Anti keep left order. Null keys match exactly when `nullsEqual`.
module Polars.NET.Linq.Conformance.Tests.OrderingAndJoinConformance

open System
open Xunit
open Kaminari.Samidare.IR

type KI = { Id: int64; K: Nullable<int64> }
type RK = { RK: Nullable<int64>; RV: string }

let private left: KI array = [| { Id = 1L; K = n 2L }; { Id = 2L; K = nul }; { Id = 3L; K = n 1L }; { Id = 4L; K = n 2L }; { Id = 5L; K = nul } |]

let private ids plan = project plan [ "Id", col "Id" ]

[<Fact>]
let ``Sort is stable and places nulls by NullsLast`` () =
    let t = Tables()
    let scan = t.Scan left
    Conformance.rowsInOrder t (ids (LogicalPlan.Sort(scan, [ asc (col "K") ]))) [ [ 2L ]; [ 5L ]; [ 3L ]; [ 1L ]; [ 4L ] ]
    Conformance.rowsInOrder t
        (ids (LogicalPlan.Sort(scan, [ { asc (col "K") with Descending = true; NullsLast = true } ])))
        [ [ 1L ]; [ 4L ]; [ 3L ]; [ 2L ]; [ 5L ] ]

[<Fact>]
let ``Union lists left rows then right rows`` () =
    let t = Tables()
    let scan = t.Scan left
    let plan = LogicalPlan.Union(ids (filter scan (bin BinaryOp.Gt (col "Id") (i64 3L))), ids scan, true)
    Conformance.rowsInOrder t plan [ [ 4L ]; [ 5L ]; [ 1L ]; [ 2L ]; [ 3L ]; [ 4L ]; [ 5L ] ]

/// Without isAll, duplicates are removed (null equal to null), the first of equal rows kept in order.
[<Fact>]
let ``Union without isAll removes duplicates`` () =
    let t = Tables()
    let keys plan = project plan [ "K", col "K" ]
    let scan = t.Scan left
    let plan = LogicalPlan.Union(keys (filter scan (bin BinaryOp.Gt (col "Id") (i64 3L))), keys scan, false)
    Conformance.rowsInOrder t plan [ [ 2L ]; [ null ]; [ 1L ] ]

[<Fact>]
let ``Ordered Distinct keeps the first row per key in input order`` () =
    let t = Tables()
    let plan = ids (LogicalPlan.Distinct(t.Scan left, Some [ "K" ], DistinctKeep.First, true))
    Conformance.rowsInOrder t plan [ [ 1L ]; [ 2L ]; [ 3L ] ]

[<Fact>]
let ``Limit takes count rows after offset`` () =
    let t = Tables()
    Conformance.rowsInOrder t (ids (LogicalPlan.Limit(t.Scan left, 1L, 2u))) [ [ 2L ]; [ 3L ] ]

[<Fact>]
let ``Rows turned round are the last first, whichever a limit takes of them`` () =
    let t = Tables()
    let turned = LogicalPlan.Reverse(t.Scan left)
    let all: obj list list = [ [ 5L ]; [ 4L ]; [ 3L ]; [ 2L ]; [ 1L ] ]
    Conformance.rowsInOrder t (ids turned) all
    for offset in 0 .. 5 do
        for taken in 1 .. 6 do
            Conformance.rowsInOrder t (ids (LogicalPlan.Limit(turned, int64 offset, uint32 taken))) (all |> List.skip offset |> List.truncate taken)
    for last in 1 .. 6 do
        Conformance.rowsInOrder t (ids (LogicalPlan.Limit(turned, -(int64 last), uint32 last))) (all |> List.skip (max 0 (5 - last)))

[<Fact>]
let ``Limit from the end counts the rows missing before the first`` () =
    let t = Tables()
    let ofTwo (offset: int64) (count: uint32) = ids (LogicalPlan.Limit(LogicalPlan.Limit(t.Scan left, 0L, 2u), offset, count))
    Conformance.rowsInOrder t (ofTwo -1L 1u) [ [ 2L ] ]
    Conformance.rowsInOrder t (ofTwo -2L 1u) [ [ 1L ] ]
    Conformance.rowsInOrder t (ofTwo -2L 5u) [ [ 1L ]; [ 2L ] ]
    Conformance.rowsInOrder t (ofTwo -3L 1u) []
    Conformance.rowsInOrder t (ofTwo -3L 2u) [ [ 1L ] ]
    Conformance.rowsInOrder t (ofTwo -3L 3u) [ [ 1L ]; [ 2L ] ]

let private right: RK array = [| { RK = n 2L; RV = "a" }; { RK = nul; RV = "n" }; { RK = n 2L; RV = "b" }; { RK = n 9L; RV = "z" } |]

let private join how nullsEqual (t: Tables) =
    LogicalPlan.Join(t.Scan left, t.Scan right, [ col "K" ], [ col "RK" ], how, None, JoinKeyCoalescing.Default, nullsEqual, true)

[<Fact>]
let ``Left join keeps left order and right order among matches`` () =
    let t = Tables()
    let plan = project (join JoinKind.Left false t) [ "Id", col "Id"; "RV", col "RV" ]
    Conformance.rowsInOrder t plan [ [ 1L; "a" ]; [ 1L; "b" ]; [ 2L; null ]; [ 3L; null ]; [ 4L; "a" ]; [ 4L; "b" ]; [ 5L; null ] ]

[<Fact>]
let ``Null keys match exactly when nullsEqual`` () =
    let t = Tables()
    Conformance.rowsInOrder t (project (join JoinKind.Inner false t) [ "Id", col "Id"; "RV", col "RV" ]) [
        [ 1L; "a" ]; [ 1L; "b" ]; [ 4L; "a" ]; [ 4L; "b" ]
    ]
    Conformance.rowsInOrder t (project (join JoinKind.Inner true t) [ "Id", col "Id"; "RV", col "RV" ]) [
        [ 1L; "a" ]; [ 1L; "b" ]; [ 2L; "n" ]; [ 4L; "a" ]; [ 4L; "b" ]; [ 5L; "n" ]
    ]

[<Fact>]
let ``Semi and Anti joins keep left order`` () =
    let t = Tables()
    Conformance.rowsInOrder t (ids (join JoinKind.Semi false t)) [ [ 1L ]; [ 4L ] ]
    Conformance.rowsInOrder t (ids (join JoinKind.Anti false t)) [ [ 2L ]; [ 3L ]; [ 5L ] ]
    Conformance.rowsInOrder t (ids (join JoinKind.Anti true t)) [ [ 3L ] ]

type W = { Id: int64; S: string }

/// Strings sort ordinally, by code point (UTF-8 byte order), not by culture.
[<Fact>]
let ``Strings sort ordinally`` () =
    let t = Tables()
    let rows: W array = [| { Id = 1L; S = "äpfel" }; { Id = 2L; S = "apple" }; { Id = 3L; S = "Banana" }; { Id = 4L; S = "" } |]
    Conformance.rowsInOrder t (ids (LogicalPlan.Sort(t.Scan rows, [ asc (col "S") ]))) [ [ 4L ]; [ 3L ]; [ 2L ]; [ 1L ] ]

type F = { Id: int64; X: Nullable<double> }

/// A floating key sorts by FloatOrderKey, an Int64 in .NET's order: a NaN before every number, -0.0 with 0.0 (rows of
/// the two stay as they came), null where the order puts nulls; the key itself is the same integer on every engine.
[<Fact>]
let ``A floating sort key is in .NET's order`` () =
    let t = Tables()
    let x v = Nullable<double> v
    let rows: F array =
        [| { Id = 1L; X = x 1.5 }; { Id = 2L; X = x Double.NaN }; { Id = 3L; X = Nullable() }; { Id = 4L; X = x -0.0 }; { Id = 5L; X = x Double.NegativeInfinity }
           { Id = 6L; X = x 0.0 }; { Id = 7L; X = x -2.5 }; { Id = 8L; X = x Double.PositiveInfinity }; { Id = 9L; X = x -0.0 } |]
    let key = ScalarExpr.Function(ScalarFunction.FloatOrderKey, [ col "X" ], LogicalTypes.Int64)
    let scan = t.Scan rows
    Conformance.rowsInOrder t (ids (LogicalPlan.Sort(scan, [ asc key ]))) [ [ 3L ]; [ 2L ]; [ 5L ]; [ 7L ]; [ 4L ]; [ 6L ]; [ 9L ]; [ 1L ]; [ 8L ] ]
    Conformance.rowsInOrder t
        (ids (LogicalPlan.Sort(scan, [ { asc key with Descending = true; NullsLast = true } ])))
        [ [ 8L ]; [ 1L ]; [ 4L ]; [ 6L ]; [ 9L ]; [ 7L ]; [ 5L ]; [ 2L ]; [ 3L ] ]
    let bits (v: float) = BitConverter.DoubleToInt64Bits v
    Conformance.rowsInOrder t (project scan [ "k", key ])
        [ [ bits 1.5 ]; [ Int64.MinValue ]; [ null ]; [ 0L ]; [ bits Double.NegativeInfinity ^^^ Int64.MaxValue ]; [ 0L ]; [ bits -2.5 ^^^ Int64.MaxValue ]; [ bits Double.PositiveInfinity ]; [ 0L ] ]
