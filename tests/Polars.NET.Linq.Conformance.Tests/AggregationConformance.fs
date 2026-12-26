/// Contract: aggregates skip nulls. Sum over no values is 0; Mean, Min, Max, First and Std over no values are
/// null; Count counts the non-null values and Len the rows. Std / Var are null with no more than ddof values.
/// GroupBy with maintainOrder lists groups in the order their keys first appear; `having` keeps the groups
/// whose aggregate predicate is true. Grouping compares strings by their bytes (ordinal, case-sensitive), decimals by
/// value and date-times by the instant they store.
module Polars.NET.Linq.Conformance.Tests.AggregationConformance

open System
open Xunit
open Kaminari.Samidare.IR

type KV = { K: int64; V: Nullable<int64> }

type KVW = { K: int64; V: Nullable<int64>; W: Nullable<int64> }

let private aggregates =
    [
        "sum", agg AggKind.Sum (col "V")
        "mean", agg AggKind.Mean (col "V")
        "min", agg AggKind.Min (col "V")
        "max", agg AggKind.Max (col "V")
        "count", agg AggKind.Count (col "V")
        "len", len
        "first", agg AggKind.First (col "V")
        "std", agg (AggKind.Std 1uy) (col "V")
    ]

[<Fact>]
let ``Aggregates skip nulls`` () =
    let t = Tables()
    let rows = [| { K = 1L; V = n 1L }; { K = 1L; V = nul }; { K = 1L; V = n 3L } |]
    Conformance.rowsInOrder t (project (t.Scan rows) aggregates) [ [ 4L; 2.0; 1L; 3L; 2L; 3L; 1L; Math.Sqrt 2.0 ] ]

[<Fact>]
let ``Aggregates over only nulls`` () =
    let t = Tables()
    let rows = [| { K = 1L; V = nul }; { K = 1L; V = nul } |]
    Conformance.rowsInOrder t (project (t.Scan rows) aggregates) [ [ 0L; null; null; null; 0L; 2L; null; null ] ]

[<Fact>]
let ``Aggregates over no rows`` () =
    let t = Tables()
    let rows = [| { K = 1L; V = n 1L } |]
    let none = filter (t.Scan rows) (bin BinaryOp.Gt (col "K") (i64 5L))
    Conformance.rowsInOrder t (project none aggregates) [ [ 0L; null; null; null; 0L; 0L; null; null ] ]

/// A group's values as a list (SEMANTICS.md): every row's value in the rows' order, nulls among them; never null, and
/// over no rows a list without items.
[<Fact>]
let ``A group's list has every value in the rows' order, and no items over no rows`` () =
    let t = Tables()
    let rows = [| { K = 3L; V = n 1L }; { K = 1L; V = n 2L }; { K = 3L; V = nul }; { K = 2L; V = n 4L }; { K = 3L; V = n 5L } |]
    let list = agg AggKind.List (col "V")
    let at (i: int64) = fn ScalarFunction.ListGet [ list; i64 i ]
    let lists = [ "n", fn ScalarFunction.ListLen [ list ]; "a", at 0L; "b", at 1L; "c", at 2L; "none", ScalarExpr.Unary(UnaryOp.IsNull, list) ]
    Conformance.rowsInOrder t (LogicalPlan.GroupBy(t.Scan rows, [ col "K" ], lists, None, true))
        [ [ 3L; 3L; 1L; null; 5L; false ]; [ 1L; 1L; 2L; null; null; false ]; [ 2L; 1L; 4L; null; null; false ] ]
    Conformance.rowsInOrder t (project (t.Scan rows) lists) [ [ 5L; 1L; 2L; null; false ] ]
    let none = filter (t.Scan rows) (bin BinaryOp.Gt (col "K") (i64 5L))
    Conformance.rowsInOrder t (project none lists) [ [ 0L; null; null; null; false ] ]

/// An aggregate over `Filter` of a value by a condition (SEMANTICS.md) reads the rows the condition is true for: not
/// those it is false or null for. A null value of such a row is an item of the list, and passed over by the others. A
/// group left without rows has a list without items, a sum and a count of 0, no mean and no least value.
[<Fact>]
let ``An aggregate over Filter reads the rows its condition holds for`` () =
    let t = Tables()
    let row k v w = { K = k; V = v; W = w }
    let rows = [| row 3L (n 1L) (n 1L); row 1L (n 2L) (n 0L); row 3L nul (n 5L); row 2L (n 4L) nul; row 3L (n 5L) (n 0L); row 1L (n 7L) (n 2L) |]
    let kept = fn ScalarFunction.Filter [ col "V"; bin BinaryOp.Gt (col "W") (i64 0L) ]
    let list = agg AggKind.List kept
    let at (i: int64) = fn ScalarFunction.ListGet [ list; i64 i ]
    let aggregates =
        [ "n", fn ScalarFunction.ListLen [ list ]; "a", at 0L; "b", at 1L; "sum", agg AggKind.Sum kept; "count", agg AggKind.Count kept
          "min", agg AggKind.Min kept; "mean", agg AggKind.Mean kept; "all", agg AggKind.Sum (col "V") ]
    Conformance.rowsInOrder t (LogicalPlan.GroupBy(t.Scan rows, [ col "K" ], aggregates, None, true))
        [ [ 3L; 2L; 1L; null; 1L; 1L; 1L; 1.0; 6L ]; [ 1L; 1L; 7L; null; 7L; 1L; 7L; 7.0; 9L ]; [ 2L; 0L; null; null; 0L; 0L; null; null; 4L ] ]
    Conformance.rowsInOrder t (project (t.Scan rows) aggregates) [ [ 3L; 1L; null; 8L; 2L; 1L; 4.0; 19L ] ]

/// A group's list over steps (SEMANTICS.md, "A group's values as a list"): `SortBy` puts the values in the order of keys
/// as a sort puts rows (a null key first, or last where told; rows that tie as they came), `Filter` by `IsFirstDistinct`
/// of the value leaves each value once (a null one of them), `Slice` takes some by their number; a condition, a key and
/// the distinct values are written under the steps before theirs. A filter inside a filter keeps the rows both hold for.
[<Fact>]
let ``A group's list over steps is in the order of its keys, of each value once, of some rows`` () =
    let t = Tables()
    let row k v w = { K = k; V = v; W = w }
    let rows = [| row 1L (n 10L) (n 2L); row 2L nul (n 5L); row 1L (n 20L) nul; row 2L (n 6L) (n 5L); row 1L (n 30L) (n 1L); row 2L (n 7L) (n 3L); row 1L (n 40L) (n 2L) |]
    let by (keys: (ScalarExpr * bool * bool) list) (value: ScalarExpr) = ScalarExpr.SortBy(value, keys |> List.map (fun (key, descending, nullsLast) -> { Expr = key; Descending = descending; NullsLast = nullsLast }))
    let listed (rows: ScalarExpr) = fn ScalarFunction.Implode [ rows; ScalarExpr.Literal(LiteralValue.Bool true) ]
    let kept (value: ScalarExpr) = fn ScalarFunction.Filter [ value; bin BinaryOp.Gt (col "W") (i64 1L) ]
    let once (value: ScalarExpr) = fn ScalarFunction.Filter [ value; fn ScalarFunction.IsFirstDistinct [ value ] ]
    let lists =
        [ by [ col "W", false, false ] (col "V") |> listed
          by [ col "W", true, true ] (col "V") |> listed
          by [ kept (col "V"), true, true ] (kept (col "V")) |> listed
          by [ once (col "W"), false, false ] (once (col "W")) |> listed
          once (by [ col "V", true, false ] (col "W")) |> listed
          ScalarExpr.Slice(by [ col "W", false, false ] (col "V"), 1L, 2u) |> listed
          fn ScalarFunction.Filter [ kept (col "V"); kept (bin BinaryOp.Gt (col "V") (i64 10L)) ] |> listed ]
    let items (list: ScalarExpr) = [ fn ScalarFunction.ListLen [ list ]; yield! [ 0L .. 3L ] |> List.map (fun i -> fn ScalarFunction.ListGet [ list; i64 i ]) ]
    let columns = lists |> List.collect items |> List.mapi (fun i e -> $"c{i}", e)
    Conformance.rowsInOrder t (LogicalPlan.GroupBy(t.Scan rows, [ col "K" ], columns, None, true))
        [ [ 1L
            4L; 20L; 30L; 10L; 40L
            4L; 10L; 40L; 30L; 20L
            2L; 40L; 10L; null; null
            3L; null; 1L; 2L; null
            3L; 2L; 1L; null; null
            2L; 30L; 10L; null; null
            1L; 40L; null; null; null ]
          [ 2L
            3L; 7L; null; 6L; null
            3L; null; 6L; 7L; null
            3L; 7L; 6L; null; null
            2L; 3L; 5L; null; null
            2L; 5L; 3L; null; null
            2L; null; 6L; null; null
            0L; null; null; null; null ] ]

/// The steps of a group's list run in the order they are written, each over the rows the steps before it left, as they
/// left them: a condition after some rows were taken by their number, an order after that, rows counted from the end
/// (`Slice` from an offset below 0: so many before the end, the offset and the end both kept within the rows), the first
/// row of each value of rows turned around (by another value than the list's), a condition after it.
[<Fact>]
let ``The steps of a group's list run in the order they are written`` () =
    let t = Tables()
    let row k v w = { K = k; V = v; W = w }
    let rows = [| row 1L (n 10L) (n 2L); row 2L nul (n 5L); row 1L (n 20L) nul; row 2L (n 6L) (n 5L); row 1L (n 30L) (n 1L); row 2L (n 7L) (n 3L); row 1L (n 40L) (n 2L) |]
    let by (keys: (ScalarExpr * bool * bool) list) (value: ScalarExpr) = ScalarExpr.SortBy(value, keys |> List.map (fun (key, descending, nullsLast) -> { Expr = key; Descending = descending; NullsLast = nullsLast }))
    let listed (rows: ScalarExpr) = fn ScalarFunction.Implode [ rows; ScalarExpr.Literal(LiteralValue.Bool true) ]
    let some (value: ScalarExpr) = ScalarExpr.Slice(value, 1L, 3u)
    let firstTwo (value: ScalarExpr) = ScalarExpr.Slice(by [ col "W", false, false ] value, 0L, 2u)
    let turned (value: ScalarExpr) = fn ScalarFunction.ReverseRows [ value ]
    let once (value: ScalarExpr) = fn ScalarFunction.Filter [ value; fn ScalarFunction.IsFirstDistinct [ col "W" ] ]
    let lists =
        [ fn ScalarFunction.Filter [ some (col "V"); bin BinaryOp.Gt (some (col "W")) (i64 1L) ] |> listed
          by [ firstTwo (col "V"), true, false ] (firstTwo (col "V")) |> listed
          ScalarExpr.Slice(col "V", -3L, 2u) |> listed
          fn ScalarFunction.Filter [ turned (col "V"); fn ScalarFunction.IsFirstDistinct [ turned (col "W") ] ] |> listed
          fn ScalarFunction.Filter [ once (col "V"); once (bin BinaryOp.Gt (col "W") (i64 1L)) ] |> listed ]
    let items (list: ScalarExpr) = [ fn ScalarFunction.ListLen [ list ]; yield! [ 0L .. 2L ] |> List.map (fun i -> fn ScalarFunction.ListGet [ list; i64 i ]) ]
    let columns = lists |> List.collect items |> List.mapi (fun i e -> $"c{i}", e)
    Conformance.rowsInOrder t (LogicalPlan.GroupBy(t.Scan rows, [ col "K" ], columns, None, true))
        [ [ 1L
            1L; 40L; null; null
            2L; 30L; 20L; null
            2L; 20L; 30L; null
            3L; 40L; 30L; 20L
            1L; 10L; null; null ]
          [ 2L
            2L; 6L; 7L; null
            2L; null; 7L; null
            2L; null; 6L; null
            2L; 7L; 6L; null
            2L; null; 7L; null ] ]

/// The value of one row of a group: `First` and `Last` over steps take the first and the last of the rows the steps
/// leave, in the order they put them (a null of that row is the value; `FirstNonNull` passes rows without a value
/// over; no row left: null); `MinBy` and `MaxBy` take the first row whose key is the least or the greatest, rows
/// without a key passed over; a distinct `Count` over `Filter` counts the values of the rows the condition holds for,
/// a null one of them.
[<Fact>]
let ``The first and the last of a group's rows over steps, and the row of the least key`` () =
    let t = Tables()
    let row k v w = { K = k; V = v; W = w }
    let rows = [| row 1L (n 10L) (n 2L); row 2L nul (n 5L); row 1L (n 20L) nul; row 2L (n 6L) (n 5L); row 1L (n 30L) (n 1L); row 2L (n 7L) (n 3L); row 1L (n 40L) (n 2L) |]
    let byW (value: ScalarExpr) = ScalarExpr.SortBy(value, [ asc (col "W") ])
    let where (limit: int64) (value: ScalarExpr) = fn ScalarFunction.Filter [ value; bin BinaryOp.Gt (col "W") (i64 limit) ]
    let picks =
        [ agg AggKind.First (byW (col "V"))
          agg AggKind.Last (byW (col "V"))
          agg AggKind.First (where 1L (col "V"))
          agg AggKind.FirstNonNull (where 1L (col "V"))
          agg AggKind.Last (where 4L (col "V"))
          fn ScalarFunction.MinBy [ col "V"; col "W" ]
          fn ScalarFunction.MaxBy [ col "V"; col "W" ]
          ScalarExpr.Aggregation(AggKind.Count, Some(fn ScalarFunction.Filter [ col "W"; bin BinaryOp.Gt (col "V") (i64 10L) ]), true)
          agg AggKind.First (ScalarExpr.Slice(byW (col "V"), 1L, 2u)) ]
    Conformance.rowsInOrder t (LogicalPlan.GroupBy(t.Scan rows, [ col "K" ], picks |> List.mapi (fun i e -> $"c{i}", e), None, true))
        [ [ 1L; 20L; 40L; 10L; 10L; null; 30L; 10L; 3L; 30L ]
          [ 2L; 7L; 6L; null; 6L; 6L; 7L; null; 0L; null ] ]

/// A condition that asks a subquery, under an aggregate of the rows it holds for: the value, also one computed from
/// what the filter leaves, and the condition are each a value of a row (the subquery is evaluated for each row of the
/// group's input, never for a group).
[<Fact>]
let ``An aggregate over Filter by a subquery reads the rows it holds for`` () =
    let t = Tables()
    let row k v w = { K = k; V = v; W = w }
    let rows = [| row 1L (n 10L) (n 2L); row 2L nul (n 5L); row 1L (n 20L) nul; row 2L (n 6L) (n 5L); row 1L (n 30L) (n 1L); row 2L (n 7L) (n 3L); row 1L (n 40L) (n 2L) |]
    let picked: KV array = [| { K = 0L; V = n 10L }; { K = 0L; V = n 40L }; { K = 0L; V = n 7L } |]
    let among = ScalarExpr.Subquery(1, project (t.Scan picked) [ "V", col "V" ], SubqueryKind.In(col "V", false))
    let kept = fn ScalarFunction.Filter [ col "V"; among ]
    let more = bin BinaryOp.Add kept (i64 1L)
    let aggregates =
        [ "sum", agg AggKind.Sum more
          "n", fn ScalarFunction.ListLen [ fn ScalarFunction.Implode [ more; ScalarExpr.Literal(LiteralValue.Bool true) ] ]
          "most", agg AggKind.Max (fn ScalarFunction.Unique [ kept ])
          "all", agg AggKind.Count (col "V") ]
    Conformance.rowsInOrder t (LogicalPlan.GroupBy(t.Scan rows, [ col "K" ], aggregates, None, true)) [ [ 1L; 52L; 2L; 40L; 4L ]; [ 2L; 8L; 1L; 7L; 2L ] ]

[<Fact>]
let ``Std is null with no more than ddof values`` () =
    let t = Tables()
    let rows = [| { K = 1L; V = n 4L }; { K = 2L; V = n 4L }; { K = 2L; V = n 6L } |]
    let plan = LogicalPlan.GroupBy(t.Scan rows, [ col "K" ], [ "std", agg (AggKind.Std 1uy) (col "V") ], None, true)
    Conformance.rowsInOrder t plan [ [ 1L; null ]; [ 2L; Math.Sqrt 2.0 ] ]

[<Fact>]
let ``Ordered groups appear in first-key order and having filters groups`` () =
    let t = Tables()
    let rows = [| { K = 3L; V = n 1L }; { K = 1L; V = n 2L }; { K = 3L; V = n 3L }; { K = 2L; V = n 4L }; { K = 1L; V = nul } |]
    let grouped having = LogicalPlan.GroupBy(t.Scan rows, [ col "K" ], [ "n", len; "s", agg AggKind.Sum (col "V") ], having, true)
    Conformance.rowsInOrder t (grouped None) [ [ 3L; 2L; 4L ]; [ 1L; 2L; 2L ]; [ 2L; 1L; 4L ] ]
    Conformance.rowsInOrder t (grouped (Some(bin BinaryOp.Gt len (i64 1L)))) [ [ 3L; 2L; 4L ]; [ 1L; 2L; 2L ] ]

/// First and Last read the order of their input, so the optimizer keeps every order guarantee beneath them
/// (here, a GroupBy's first-key order), while order-free aggregates let it go.
[<Fact>]
let ``The optimizer keeps the order beneath order-reading aggregates`` () =
    let t = Tables()
    let rows = [| { K = 3L; V = n 1L }; { K = 1L; V = n 2L } |]
    let groups = LogicalPlan.GroupBy(t.Scan rows, [ col "K" ], [ "n", len ], None, true)
    let keepsOrder plan =
        match LogicalOptimizer.optimize plan with
        | LogicalPlan.Project(LogicalPlan.GroupBy(_, _, _, _, maintainOrder), _) -> maintainOrder
        | other -> failwithf "unexpected plan %s" (LogicalPlanOps.formatPlan other)
    Assert.True(keepsOrder (project groups [ "last", agg AggKind.Last (col "K") ]))
    Assert.True(keepsOrder (project groups [ "first", agg AggKind.First (col "K") ]))
    Assert.True(keepsOrder (project groups [ "last", agg AggKind.LastNonNull (col "K") ]))
    Assert.True(keepsOrder (project groups [ "first", agg AggKind.FirstNonNull (col "K") ]))
    Assert.False(keepsOrder (project groups [ "total", agg AggKind.Sum (col "K") ]))
    Conformance.rowsInOrder t (project groups [ "last", agg AggKind.Last (col "K") ]) [ [ 1L ] ]

/// First and Last take the first and the last row's value, null or not; FirstNonNull and LastNonNull the first and
/// the last non-null value in the input's order, null when there is none.
[<Fact>]
let ``FirstNonNull and LastNonNull skip nulls, First and Last do not`` () =
    let t = Tables()
    let rows =
        [| { K = 1L; V = nul }; { K = 1L; V = n 2L }; { K = 1L; V = n 3L }; { K = 1L; V = nul }
           { K = 2L; V = nul }; { K = 2L; V = nul } |]
    let groups =
        LogicalPlan.GroupBy(
            t.Scan rows,
            [ col "K" ],
            [ "first", agg AggKind.First (col "V")
              "last", agg AggKind.Last (col "V")
              "firstNonNull", agg AggKind.FirstNonNull (col "V")
              "lastNonNull", agg AggKind.LastNonNull (col "V") ],
            None,
            true)
    Conformance.rowsInOrder t groups [ [ 1L; null; null; 2L; 3L ]; [ 2L; null; null; null; null ] ]

/// A distinct Count counts null as one value; NUnique is the same count.
[<Fact>]
let ``A distinct count counts null as one value`` () =
    let t = Tables()
    let rows = [| { K = 1L; V = nul }; { K = 1L; V = n 2L }; { K = 1L; V = nul }; { K = 1L; V = n 2L }; { K = 2L; V = nul }; { K = 3L; V = n 4L }; { K = 3L; V = n 5L } |]
    let counts = [ "d", ScalarExpr.Aggregation(AggKind.Count, Some(col "V"), true); "u", fn ScalarFunction.NUnique [ col "V" ]; "c", agg AggKind.Count (col "V") ]
    Conformance.rowsInOrder t (LogicalPlan.GroupBy(t.Scan rows, [ col "K" ], counts, None, true)) [ [ 1L; 2L; 2L; 2L ]; [ 2L; 1L; 1L; 0L ]; [ 3L; 2L; 2L; 2L ] ]
    Conformance.rowsInOrder t (project (t.Scan rows) counts) [ [ 4L; 4L; 4L ] ]

type KS = { K: int64; S: string }

/// Min and Max of strings follow the order of their bytes, whatever their length; nulls are skipped.
[<Fact>]
let ``Min and Max of strings are ordinal`` () =
    let t = Tables()
    let rows =
        [| { K = 1L; S = "a text of some length b" }; { K = 1L; S = null }; { K = 1L; S = "a text of some length a" }; { K = 1L; S = "a text" }
           { K = 2L; S = null }
           { K = 3L; S = "Banana" }; { K = 3L; S = "äpfel" }; { K = 3L; S = "apple" }; { K = 3L; S = "" } |]
    let ends = [ "least", agg AggKind.Min (col "S"); "most", agg AggKind.Max (col "S") ]
    Conformance.rowsInOrder t (LogicalPlan.GroupBy(t.Scan rows, [ col "K" ], ends, None, true)) [ [ 1L; "a text"; "a text of some length b" ]; [ 2L; null; null ]; [ 3L; ""; "äpfel" ] ]
    Conformance.rowsInOrder t (project (t.Scan rows) ends) [ [ ""; "äpfel" ] ]

type Signed = { L: Nullable<int64>; D: Nullable<double>; M: Nullable<decimal> }

/// Abs of the least integer wraps to itself, as its negation does; -0.0 loses its sign, a NaN stays one.
[<Fact>]
let ``Abs is without its sign, but for the least integer`` () =
    let t = Tables()
    let rows =
        [| { L = n Int64.MinValue; D = Nullable -0.0; M = Nullable -1.5m }; { L = n -7L; D = Nullable nan; M = Nullable 2.5m }
           { L = nul; D = Nullable(); M = Nullable() }; { L = n 7L; D = Nullable -infinity; M = Nullable 0m } |]
    let abs e = ScalarExpr.Unary(UnaryOp.Abs, e)
    let one = ScalarExpr.Literal(LiteralValue.Float64 1.0)
    // The sign of a zero shows in its reciprocal.
    Conformance.rowsInOrder t (project (t.Scan rows) [ "l", abs (col "L"); "d", bin BinaryOp.Divide one (abs (col "D")); "m", abs (col "M") ])
        [ [ Int64.MinValue; infinity; 1.5m ]; [ 7L; nan; 2.5m ]; [ null; null; null ]; [ 7L; 0.0; 0m ] ]

type KI = { K: int64; I: Nullable<int> }

/// A value as an integer type, checked (the function's result type).
let private narrow (target: Apache.Arrow.Types.IArrowType) e = ScalarExprOps.checkedNarrow (LogicalType.Arrow target) ScalarExprOps.unguarded e

/// A long column's exact sum: widened to Decimal(38, 0) (cast to Int64 first, as the checked sum per group is built).
let private exactSum e =
    agg AggKind.Sum (ScalarExpr.Cast(ScalarExpr.Cast(e, LogicalTypes.Int64, false), LogicalTypes.decimalOf 38 0, false))

/// An int column's exact sum: widened to Int64.
let private exactIntSum e = agg AggKind.Sum (ScalarExpr.Cast(e, LogicalTypes.Int64, false))

/// .NET's checked integer sum over all the rows, as LINQ builds it: the exact sum narrowed back to the summed type
/// (Int32 stays Int32), nulls skipped and 0 for no values; the total decides, so partial sums may leave the range.
[<Fact>]
let ``CheckedNarrow takes an exact sum of all the rows back to the summed type`` () =
    let t = Tables()
    let longs = [| { K = 1L; V = n Int64.MaxValue }; { K = 1L; V = n 1L }; { K = 1L; V = nul }; { K = 1L; V = n -1L } |]
    Conformance.rowsInOrder t (project (t.Scan longs) [ "s", narrow Apache.Arrow.Types.Int64Type.Default (exactSum (col "V")) ]) [ [ Int64.MaxValue ] ]
    let ints = [| { K = 1L; I = Nullable Int32.MinValue }; { K = 1L; I = Nullable -1 }; { K = 1L; I = Nullable 1 } |]
    Conformance.rowsInOrder t (project (t.Scan ints) [ "s", narrow Apache.Arrow.Types.Int32Type.Default (exactIntSum (col "I")) ]) [ [ Int32.MinValue ] ]
    let none = filter (t.Scan longs) (bin BinaryOp.Gt (col "K") (i64 5L))
    Conformance.rowsInOrder t (project none [ "s", narrow Apache.Arrow.Types.Int64Type.Default (exactSum (col "V")) ]) [ [ 0L ] ]

[<Fact>]
let ``CheckedNarrow of an exact sum of all the rows fails with Overflow when the total leaves the range`` () =
    let t = Tables()
    let longs = [| { K = 1L; V = n Int64.MaxValue }; { K = 1L; V = n Int64.MaxValue } |]
    Conformance.raises<OverflowException> t (project (t.Scan longs) [ "s", narrow Apache.Arrow.Types.Int64Type.Default (exactSum (col "V")) ]) "Arithmetic operation resulted in an overflow."
    let ints = [| { K = 1L; I = Nullable Int32.MinValue }; { K = 1L; I = Nullable -1 } |]
    Conformance.raises<OverflowException> t (project (t.Scan ints) [ "s", narrow Apache.Arrow.Types.Int32Type.Default (exactIntSum (col "I")) ]) "Arithmetic operation resulted in an overflow."

[<Fact>]
let ``CheckedNarrow takes an exact sum back per group`` () =
    let t = Tables()
    let rows = [| { K = 1L; V = n Int64.MaxValue }; { K = 2L; V = nul }; { K = 1L; V = n -1L }; { K = 1L; V = n 1L }; { K = 3L; V = n Int64.MinValue } |]
    let plan = LogicalPlan.GroupBy(t.Scan rows, [ col "K" ], [ "s", narrow Apache.Arrow.Types.Int64Type.Default (exactSum (col "V")) ], None, true)
    Conformance.rowsInOrder t plan [ [ 1L; Int64.MaxValue ]; [ 2L; 0L ]; [ 3L; Int64.MinValue ] ]
    let over = [| { K = 1L; V = n 3L }; { K = 2L; V = n Int64.MaxValue }; { K = 2L; V = n 1L } |]
    let t2 = Tables()
    let overflowing = LogicalPlan.GroupBy(t2.Scan over, [ col "K" ], [ "s", narrow Apache.Arrow.Types.Int64Type.Default (exactSum (col "V")) ], None, true)
    Conformance.raises<OverflowException> t2 overflowing "Arithmetic operation resulted in an overflow."

[<Fact>]
let ``CheckedNarrow converts row by row, failing with Overflow outside the range`` () =
    let t = Tables()
    let rows = [| { K = 1L; V = n (int64 Int32.MaxValue) }; { K = 2L; V = nul }; { K = 3L; V = n (int64 Int32.MinValue) } |]
    Conformance.rowsInOrder t (project (t.Scan rows) [ "i", narrow Apache.Arrow.Types.Int32Type.Default (col "V") ])
        [ [ Int32.MaxValue ]; [ null ]; [ Int32.MinValue ] ]
    let t2 = Tables()
    let beyond = [| { K = 1L; V = n 1L }; { K = 2L; V = n (int64 Int32.MaxValue + 1L) } |]
    Conformance.raises<OverflowException> t2 (project (t2.Scan beyond) [ "i", narrow Apache.Arrow.Types.Int32Type.Default (col "V") ])
        "Arithmetic operation resulted in an overflow."

type NX = { Id: int64; L: Nullable<int64>; X: Nullable<float>; M: Nullable<decimal> }

/// NarrowOrNull is a row conversion .NET checks: truncated toward zero, null outside the range or for NaN.
[<Fact>]
let ``NarrowOrNull truncates, null outside the range`` () =
    let t = Tables()
    let rows: NX array =
        [|
            { Id = 1L; L = n (int64 Int32.MaxValue); X = Nullable -2.9; M = Nullable -488023.5m }
            { Id = 2L; L = n (int64 Int32.MaxValue + 1L); X = Nullable nan; M = Nullable 3e9m }
            { Id = 3L; L = nul; X = Nullable 2147483648.0; M = Nullable() }
        |]
    let narrowOrNull e = ScalarExpr.Function(ScalarFunction.NarrowOrNull, [ e ], LogicalTypes.Int32)
    Conformance.rowsInOrder t (project (t.Scan rows) [ "l", narrowOrNull (col "L"); "x", narrowOrNull (col "X"); "m", narrowOrNull (col "M") ])
        [ [ Int32.MaxValue; -2; -488023 ]; [ null; null; null ]; [ null; null; null ] ]

type GV = { Id: int64; S: string; D: decimal; T: DateTimeOffset }

let private keyed: GV array =
    [|
        { Id = 1L; S = "a"; D = 1.50m; T = DateTimeOffset(2024, 1, 1, 1, 0, 0, TimeSpan.FromHours 1.0) }
        { Id = 2L; S = "A"; D = 1.5m; T = DateTimeOffset(2024, 1, 1, 0, 0, 0, TimeSpan.Zero) } // the same instant as row 1
        { Id = 3L; S = "a"; D = 2.00m; T = DateTimeOffset(2024, 1, 2, 0, 0, 0, TimeSpan.Zero) }
    |]

[<Fact>]
let ``Grouping compares strings ordinally, decimals by value, date-times by instant`` () =
    let groupsBy key =
        let t = Tables()
        let grouped = LogicalPlan.GroupBy(t.Scan keyed, [ col key ], [ "n", len; "first", agg AggKind.First (col "Id") ], None, true)
        t, project grouped [ "n", col "n"; "first", col "first" ]
    let t, byS = groupsBy "S"
    Conformance.rowsInOrder t byS [ [ 2L; 1L ]; [ 1L; 2L ] ]
    let t, byD = groupsBy "D"
    Conformance.rowsInOrder t byD [ [ 2L; 1L ]; [ 1L; 3L ] ]
    let t, byT = groupsBy "T"
    Conformance.rowsInOrder t byT [ [ 2L; 1L ]; [ 1L; 3L ] ]

/// SumOrNull is SQL's SUM: the total of the non-null values, null when there are none (no rows, only nulls), per
/// group and per window partition too; a distinct one sums the distinct values.
[<Fact>]
let ``SumOrNull is null without values`` () =
    let t = Tables()
    let rows = [| { K = 1L; V = n 2L }; { K = 1L; V = nul }; { K = 2L; V = nul }; { K = 3L; V = n 2L }; { K = 3L; V = n 5L } |]
    let sumOrNull e = agg AggKind.SumOrNull e
    let distinctSum e = ScalarExpr.Aggregation(AggKind.SumOrNull, Some e, true)
    let scan = t.Scan rows
    Conformance.rowsInOrder t (project scan [ "s", sumOrNull (col "V"); "d", distinctSum (col "V") ]) [ [ 9L; 7L ] ]
    let onlyNulls = filter scan (bin BinaryOp.Eq (col "K") (i64 2L))
    Conformance.rowsInOrder t (project onlyNulls [ "s", sumOrNull (col "V"); "d", distinctSum (col "V") ]) [ [ null; null ] ]
    let none = filter scan (bin BinaryOp.Gt (col "K") (i64 5L))
    Conformance.rowsInOrder t (project none [ "s", sumOrNull (col "V"); "sum", agg AggKind.Sum (col "V") ]) [ [ null; 0L ] ]
    Conformance.rowsInOrder t (LogicalPlan.GroupBy(scan, [ col "K" ], [ "s", sumOrNull (col "V") ], None, true))
        [ [ 1L; 2L ]; [ 2L; null ]; [ 3L; 7L ] ]
    let twice = t.Scan [| { K = 1L; V = n 2L }; { K = 1L; V = n 2L }; { K = 1L; V = n 3L }; { K = 2L; V = nul } |]
    let grouped = [ "s", sumOrNull (col "V"); "d", distinctSum (col "V") ]
    Conformance.rowsInOrder t (LogicalPlan.GroupBy(twice, [ col "K" ], grouped, None, true)) [ [ 1L; 7L; 5L ]; [ 2L; null; null ] ]
    Conformance.rowsInOrder t (LogicalPlan.GroupBy(twice, [ col "K" ], grouped, Some(bin BinaryOp.Gt (distinctSum (col "V")) (i64 4L)), true)) [ [ 1L; 7L; 5L ] ]
    Conformance.rowsInOrder t (project scan [ "K", col "K"; "w", ScalarExpr.Window(sumOrNull (col "V"), [ col "K" ], [], WindowFrame.Partition) ])
        [ [ 1L; 2L ]; [ 1L; 2L ]; [ 2L; null ]; [ 3L; 7L ]; [ 3L; 7L ] ]

type RCA = { R: string; C: string; A: Nullable<int64> }

/// A grouping-sets level computed from a finer one (GroupingSetsCascade) keeps SumOrNull's nulls: a coarser group is
/// null exactly when every finer one is.
[<Fact>]
let ``SumOrNull levels merge from finer levels`` () =
    let t = Tables()
    let rows =
        [| { R = "east"; C = "x"; A = n 1L }; { R = "east"; C = "x"; A = nul }; { R = "east"; C = "y"; A = nul }
           { R = "west"; C = "y"; A = nul } |]
    let spec =
        {
            KeyAliases = [ "R", col "R"; "C", col "C" ]
            Aggs = [ "total", agg AggKind.SumOrNull (col "A") ]
            Levels = [ [ 0; 1 ], Map.empty; [ 0 ], Map.empty; [], Map.empty ]
            OutputColumns = [ "R"; "C"; "total" ]
            LevelMerges = None
            MaintainOrder = true
        }
    let plan = LogicalPlan.GroupingSets(t.Scan rows, spec)
    let cascaded = Kaminari.Samidare.IR.Passes.GroupingSetsCascade.apply plan
    match cascaded with
    | LogicalPlan.GroupingSets(_, { LevelMerges = Some [ "total", ScalarExpr.Aggregation(AggKind.SumOrNull, _, false) ] }) -> ()
    | other -> failwithf "not cascaded: %s" (LogicalPlanOps.formatPlan other)
    let expected =
        [ [ box "east"; box "x"; box 1L ]; [ "east"; "y"; null ]; [ "west"; "y"; null ]
          [ "east"; null; 1L ]; [ "west"; null; null ]
          [ null; null; 1L ] ]
    for p in [ plan; cascaded ] do
        Conformance.rowsInOrder t p expected

type LKV = { LK: int64; LV: Nullable<int64> }
type RKV = { RK: int64; RV: Nullable<int64> }

/// A SumOrNull of a UNION ALL of groupings flattened into one grouping (UnionAggregateFlattening): a branch's 0 and
/// COALESCE(SUM_OR_NULL(x), 0) still reach their groups as 0, and groups only nulls reach stay null.
[<Fact>]
let ``SumOrNull over a union of groupings flattens into one grouping`` () =
    let t = Tables()
    let left = t.Scan [| { LK = 1L; LV = nul }; { LK = 2L; LV = n 5L } |]
    let right = t.Scan [| { RK = 1L; RV = nul }; { RK = 3L; RV = nul } |]
    let sumOrNull name = agg AggKind.SumOrNull (col name)
    let zero = i64 0L
    let inner input key aggs = LogicalPlan.GroupBy(input, [ ScalarExpr.Alias(col key, "k") ], aggs, None, true)
    let plan =
        LogicalPlan.GroupBy(
            LogicalPlan.Union(
                inner left "LK" [ "a", sumOrNull "LV"; "b", zero; "c", sumOrNull "LV" ],
                inner right "RK" [ "a", zero; "b", ScalarExpr.Coalesce [ sumOrNull "RV"; zero ]; "c", sumOrNull "RV" ],
                true),
            [ col "k" ],
            [ "a", sumOrNull "a"; "b", sumOrNull "b"; "c", sumOrNull "c" ],
            None,
            true)
    let flattened = Kaminari.Samidare.IR.Passes.UnionAggregateFlattening.apply plan
    match flattened with
    | LogicalPlan.GroupBy(LogicalPlan.Union(LogicalPlan.Project _, LogicalPlan.Project _, true), _, _, None, true) -> ()
    | other -> failwithf "not flattened: %s" (LogicalPlanOps.formatPlan other)
    for p in [ plan; flattened ] do
        Conformance.rowsInOrder t p [ [ 1L; 0L; 0L; null ]; [ 2L; 5L; 0L; 5L ]; [ 3L; 0L; 0L; null ] ]

type FKV = { FK: int64; FV: Nullable<int64> }
type DKA = { DK: int64; DA: string; DT: int64 }

/// SumOrNull aggregated on the join key beneath its dimension (EagerAggregation), plainly and guarded by a test on
/// dimension columns: a group is null when none of its rows has a value (or passes the test).
[<Fact>]
let ``SumOrNull is aggregated before the join of its dimension`` () =
    let t = Tables()
    let fact =
        [| for v in [ n 1L; nul; n 2L; nul ] -> { FK = 1L; FV = v }
           for v in [ n 5L; nul; nul; nul ] -> { FK = 2L; FV = v }
           for _ in 1..8 -> { FK = 3L; FV = nul }
           for _ in 1..4 -> { FK = 4L; FV = n 7L } |]
    let dims = [| { DK = 1L; DA = "a"; DT = 1L }; { DK = 2L; DA = "a"; DT = 0L }; { DK = 3L; DA = "b"; DT = 1L }; { DK = 4L; DA = "c"; DT = 0L } |]
    let factScan = t.Scan fact
    let dimScan = t.Scan dims
    let joined = LogicalPlan.Join(factScan, dimScan, [ col "FK" ], [ col "DK" ], JoinKind.Inner, None, JoinKeyCoalescing.Default, false, true)
    let guarded =
        ScalarExpr.Conditional(bin BinaryOp.Eq (col "DT") (i64 1L), col "FV", ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Int64))
    let plan =
        LogicalPlan.GroupBy(joined, [ col "DA" ], [ "s", agg AggKind.SumOrNull (col "FV"); "g", agg AggKind.SumOrNull guarded ], None, true)
    let eager = Kaminari.Samidare.IR.Passes.EagerAggregation.apply t.Sources plan
    match eager with
    | LogicalPlan.GroupBy(LogicalPlan.Join(LogicalPlan.GroupBy _, _, _, _, _, _, _, _, _), _, _, _, _) -> ()
    | other -> failwithf "not aggregated eagerly: %s" (LogicalPlanOps.formatPlan other)
    for p in [ plan; eager ] do
        Conformance.rowsInOrder t p [ [ "a"; 8L; 3L ]; [ "b"; null; null ]; [ "c"; 28L; null ] ]

/// Counts taken before the join of a dimension are multiplied by its rows: 200,000 facts and 30,000 dimension rows of one
/// key make 6 billion pairs, more than a count (UInt32) holds. It fails, as counting the pairs would, and does not wrap
/// to 1,705,032,704; the mean, which counts in Int64, is right.
[<Fact>]
let ``Counts beneath a join do not wrap`` () =
    let t = Tables()
    let fact = t.Scan(Array.init 200_000 (fun i -> { FK = 1L; FV = n (int64 (i % 2)) }))
    let dims = t.Scan(Array.init 30_000 (fun _ -> { DK = 1L; DA = "a"; DT = 1L }))
    let joined = LogicalPlan.Join(fact, dims, [ col "FK" ], [ col "DK" ], JoinKind.Inner, None, JoinKeyCoalescing.Default, false, true)
    let eager aggs =
        match Kaminari.Samidare.IR.Passes.EagerAggregation.apply t.Sources (LogicalPlan.GroupBy(joined, [ col "DA" ], aggs, None, true)) with
        | LogicalPlan.GroupBy(LogicalPlan.Join(LogicalPlan.GroupBy _, _, _, _, _, _, _, _, _), _, _, _, _) as plan -> plan
        | other -> failwithf "not aggregated eagerly: %s" (LogicalPlanOps.formatPlan other)
    let asDouble = ScalarExpr.Cast(col "FV", LogicalTypes.Float64, false)
    Conformance.rowsInOrder t (eager [ "m", agg AggKind.Mean asDouble ]) [ [ "a"; 0.5 ] ]
    for aggregate in [ len; agg AggKind.Count (col "FV"); ScalarExpr.Cast(len, LogicalTypes.Int64, true) ] do
        let plan = eager [ "n", aggregate ]
        for engine in Engines.all do
            let mutable refused = false
            let failure = Record.Exception(fun () -> refused <- (Refusals.run engine plan t.Sources).IsNone)
            Assert.True(refused || not (isNull failure), $"{engine.Name} gave a count")

type NAT = { N: int64; NR: int64 }
type SUP = { S: int64; SN: Nullable<int64> }
type CUS = { C: int64; CN: Nullable<int64> }
type ORD = { O: int64; OC: int64; OS: int64; OV: int64 }

/// Joins reordered over columns that are equal through others (JoinReordering) keep every key the written ones test, and
/// a null key still matches none.
[<Fact>]
let ``Joins over equal columns give the written joins' rows in any order`` () =
    let t = Tables()
    let nations = [| for i in 0L .. 4L -> { N = i; NR = i % 2L } |]
    let suppliers = [| for i in 0L .. 39L -> { S = i; SN = if i % 7L = 0L then nul else n (i % 5L) } |]
    let customers = [| for i in 0L .. 299L -> { C = i; CN = if i % 11L = 0L then nul else n (i % 5L) } |]
    let orders = [| for i in 0L .. 1999L -> { O = i; OC = (i * 7L) % 300L; OS = (i * 3L) % 40L; OV = i } |]
    let inner left right keys =
        LogicalPlan.Join(left, right, keys |> List.map (fst >> col), keys |> List.map (snd >> col), JoinKind.Inner, None, JoinKeyCoalescing.KeepBoth, false, true)
    let region = filter (t.Scan nations) (bin BinaryOp.Eq (col "NR") (i64 1L))
    let written = inner (inner (inner region (t.Scan suppliers) [ "N", "SN" ]) (t.Scan customers) [ "SN", "CN" ]) (t.Scan orders) [ "C", "OC"; "S", "OS" ]
    let plan = project written [ "rows", len; "sum", agg AggKind.Sum (col "OV") ]
    let kept =
        orders
        |> Array.filter (fun o ->
            let s, c = suppliers.[int o.OS].SN, customers.[int o.OC].CN
            s.HasValue && c.HasValue && s.Value = c.Value && s.Value % 2L = 1L)
    let expected = [ [ box (int64 kept.Length); box (kept |> Array.sumBy (fun (o: ORD) -> o.OV)) ] ]
    let complete = LogicalOptimizer.optimizeComplete false true t.Sources plan
    Assert.NotEqual(LogicalOptimizer.optimize plan, complete)
    for p in [ plan; complete ] do
        Conformance.rowsInOrder t p expected

/// The columns of a join: the left's, then the right's, a name the left has with the suffix; the right's keys are left out
/// where the join merges them, which it does with none when one of them is computed. The schema says so too.
[<Fact>]
let ``A join's columns follow its kind and its keys' coalescing`` () =
    let t = Tables()
    let left = t.Scan [| { K = 1L; V = n 1L }; { K = 2L; V = n 2L } |]
    let right = t.Scan [| { K = 1L; V = n 3L }; { K = 3L; V = n 4L } |]
    let both, merged = [ "K"; "V"; "K_right"; "V_right" ], [ "K"; "V"; "V_right" ]
    let checkKeys how coalesce leftKeys rightKeys expected =
        let plan = LogicalPlan.Join(left, right, leftKeys, rightKeys, how, None, coalesce, false, true)
        Assert.Equal<string list>(expected, (Kaminari.Samidare.IR.SchemaInference.inferPlanSchema plan).ColumnNames)
        Conformance.columns t plan expected
    let check how coalesce leftKey expected = checkKeys how coalesce [ leftKey ] [ col "K" ] expected
    let computed = bin BinaryOp.Add (col "K") (i64 0L)
    for how, coalesce, expected in
        [ JoinKind.Inner, JoinKeyCoalescing.Default, merged
          JoinKind.Inner, JoinKeyCoalescing.Coalesce, merged
          JoinKind.Inner, JoinKeyCoalescing.KeepBoth, both
          JoinKind.Left, JoinKeyCoalescing.Default, merged
          JoinKind.Left, JoinKeyCoalescing.Coalesce, merged
          JoinKind.Left, JoinKeyCoalescing.KeepBoth, both
          JoinKind.Full, JoinKeyCoalescing.Default, both
          JoinKind.Full, JoinKeyCoalescing.Coalesce, merged
          JoinKind.Full, JoinKeyCoalescing.KeepBoth, both
          JoinKind.Semi, JoinKeyCoalescing.Default, [ "K"; "V" ]
          JoinKind.Anti, JoinKeyCoalescing.KeepBoth, [ "K"; "V" ] ] do
        check how coalesce (col "K") expected
    check JoinKind.Inner JoinKeyCoalescing.Default computed both
    check JoinKind.Left JoinKeyCoalescing.Coalesce computed both
    // Of several keys too, on either side; one column twice is still a column.
    checkKeys JoinKind.Inner JoinKeyCoalescing.Default [ col "K"; computed ] [ col "K"; col "V" ] both
    checkKeys JoinKind.Inner JoinKeyCoalescing.Default [ col "K"; col "V" ] [ col "K"; computed ] both
    checkKeys JoinKind.Inner JoinKeyCoalescing.Default [ col "K"; col "V" ] [ col "K"; col "V" ] [ "K"; "V" ]
    checkKeys JoinKind.Left JoinKeyCoalescing.Default [ col "K"; col "K" ] [ col "K"; col "V" ] [ "K"; "V" ]
    checkKeys JoinKind.Full JoinKeyCoalescing.Coalesce [ col "K"; col "K" ] [ col "K"; col "V" ] [ "K"; "V" ]
    let full = LogicalPlan.Join(left, right, [ col "K"; col "K" ], [ col "K"; col "V" ], JoinKind.Full, None, JoinKeyCoalescing.Coalesce, false, true)
    Conformance.rowsInAnyOrder t full [ [ 1L; 1L ]; [ 2L; 2L ]; [ 1L; null ]; [ 3L; null ] ]

/// Rows given twice are none of a Distinct that keeps none of them, also where a dimension's columns are read.
[<Fact>]
let ``A distinct that keeps no repeated row is not taken before a join`` () =
    let t = Tables()
    let fact = t.Scan(Array.init 8 (fun i -> { FK = int64 (i % 2); FV = nul }))
    let dims = t.Scan [| { DK = 0L; DA = "a"; DT = 1L }; { DK = 1L; DA = "b"; DT = 1L } |]
    let joined = LogicalPlan.Join(fact, dims, [ col "FK" ], [ col "DK" ], JoinKind.Inner, None, JoinKeyCoalescing.Default, false, true)
    let names = project joined [ "name", col "DA" ]
    for keep, expected in [ DistinctKeep.None, []; DistinctKeep.Any, [ [ "a" :> obj ]; [ "b" ] ] ] do
        let plan = LogicalPlan.Distinct(names, None, keep, true)
        for p in [ plan; Kaminari.Samidare.IR.Passes.EagerAggregation.apply t.Sources plan ] do
            Conformance.rowsInOrder t p expected

/// A projection over an aggregating projection (one row) counts and reads that one row: the optimizer does not collapse
/// the two when the outer one aggregates or reads no inner column.
[<Fact>]
let ``A projection over aggregates reads their one row`` () =
    let t = Tables()
    let rows = [| { K = 1L; V = n 2L }; { K = 2L; V = n 3L }; { K = 3L; V = nul } |]
    let totals = project (t.Scan rows) [ "s", agg AggKind.Sum (col "V") ]
    Conformance.rowsInOrder t (project totals [ "rows", len; "first", agg AggKind.First (col "s") ]) [ [ 1L; 5L ] ]
    Conformance.rowsInOrder t (project totals [ "one", i64 1L ]) [ [ 1L ] ]
    Conformance.rowsInOrder t (project totals [ "twice", bin BinaryOp.Multiply (col "s") (i64 2L) ]) [ [ 10L ] ]

/// The argument of an aggregate has a value per row of its group, partition or input, also when it reads no column.
[<Fact>]
let ``Aggregates of a literal read it once per row`` () =
    let t = Tables()
    let source = t.Scan [| { K = 1L; V = n 1L }; { K = 2L; V = n 2L }; { K = 1L; V = nul } |]
    let four = i64 4L
    let aggs =
        [ "sum", agg AggKind.Sum four
          "sumOrNull", agg AggKind.SumOrNull four
          "count", agg AggKind.Count four
          "nulls", agg AggKind.Count (ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Int64))
          "mean", agg AggKind.Mean four
          "first", agg AggKind.First four
          "kept", agg AggKind.Sum (fn ScalarFunction.Filter [ four; bin BinaryOp.Gt (col "V") (i64 1L) ])
          "sliced", agg AggKind.Sum (ScalarExpr.Slice(four, 1L, 5u)) ]
    Conformance.rowsInOrder t (project source aggs) [ [ 12L; 12L; 3L; 0L; 4.0; 4L; 4L; 8L ] ]
    let none = filter source (bin BinaryOp.Gt (col "K") (i64 5L))
    Conformance.rowsInOrder t (project none aggs) [ [ 0L; null; 0L; 0L; null; null; 0L; 0L ] ]
    let grouped having = LogicalPlan.GroupBy(source, [ col "K" ], aggs, having, true)
    let first, second = [ 1L :> obj; 8L; 8L; 2L; 0L; 4.0; 4L; 0L; 4L ], [ 2L :> obj; 4L; 4L; 1L; 0L; 4.0; 4L; 4L; 0L ]
    Conformance.rowsInOrder t (grouped None) [ first; second ]
    Conformance.rowsInOrder t (grouped (Some(bin BinaryOp.Gt (agg AggKind.Sum four) (i64 4L)))) [ first ]
    let windowed = project source [ "k", col "K"; "s", ScalarExpr.Window(agg AggKind.Sum four, [ col "K" ], [], WindowFrame.Partition) ]
    Conformance.rowsInOrder t windowed [ [ 1L; 8L ]; [ 2L; 4L ]; [ 1L; 8L ] ]

/// A projection of what stands beside aggregates (a constant) still has their one row, also when it reads no aggregate.
[<Fact>]
let ``A constant beside aggregates is one row without them`` () =
    let t = Tables()
    let rows = [| { K = 1L; V = n 1L }; { K = 2L; V = nul }; { K = 3L; V = n 3L } |]
    let totals = project (t.Scan rows) [ "s", agg AggKind.Sum (col "V"); "one", i64 1L; "two", i64 2L ]
    Conformance.rowsInOrder t (project totals [ "x", col "one" ]) [ [ 1L ] ]
    Conformance.rowsInOrder t (project totals [ "x", bin BinaryOp.Add (col "one") (col "two") ]) [ [ 3L ] ]
    Conformance.rowsInOrder t (project totals [ "x", col "one"; "s", col "s" ]) [ [ 1L; 4L ] ]

/// A count beside a signed integer: the value takes a type that holds both.
[<Fact>]
let ``Counts beside signed integers keep both values`` () =
    let t = Tables()
    let rows = [| { K = 1L; V = n -5L }; { K = 1L; V = nul }; { K = 2L; V = n -7L } |]
    let counted = LogicalPlan.GroupBy(t.Scan rows, [ col "K" ], [ "n", len; "v", agg AggKind.Min (col "V") ], None, true)
    let either = ScalarExpr.Conditional(bin BinaryOp.Eq (col "K") (i64 1L), col "n", col "v")
    Conformance.rowsInOrder t (project counted [ "x", either ]) [ [ 2L ]; [ -7L ] ]
    Conformance.rowsInOrder t (project counted [ "x", ScalarExpr.Coalesce [ col "v"; col "n" ] ]) [ [ -5L ]; [ -7L ] ]
    let counts = project counted [ "x", col "n" ]
    Conformance.rowsInOrder t (LogicalPlan.Union(counts, project counted [ "x", col "v" ], true)) [ [ 2L ]; [ 1L ]; [ -5L ]; [ -7L ] ]
