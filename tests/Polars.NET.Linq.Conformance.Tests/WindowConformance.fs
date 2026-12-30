/// Contract: a window's aggregates read the rows of its frame, its ranks and shifts the partition, in the window's order
/// (SEMANTICS.md, Windows and Frames). Each plan is checked against the definition, applied row by row.
module Polars.NET.Linq.Conformance.Tests.WindowConformance

open System
open Xunit
open Kaminari.Samidare.IR

type Row = { Id: int64; G: Nullable<int64>; O: Nullable<int64>; V: Nullable<int64>; X: Nullable<double> }

let private rows: Row array =
    let random = Random 5
    let some (chance: float) (value: unit -> 'a) = if random.NextDouble() < chance then Nullable(value ()) else Nullable()
    [| for id in 1L .. 60L ->
           { Id = id
             G = some 0.85 (fun () -> int64 (random.Next 4))
             O = some 0.85 (fun () -> int64 (random.Next 12))
             V = some 0.7 (fun () -> int64 (random.Next(-20, 20)))
             X = some 0.8 (fun () -> if random.Next 4 = 0 then Double.NaN else float (random.Next(-8, 8)) / 4.0) } |]
    |> Array.sortBy (fun r -> r.Id * 37L % 61L)

/// An order of the rows: by O (whose ties are peers), by O and then Id (a row's own place), or the input's.
type private Order =
    | ByO of descending: bool * nullsLast: bool
    | ByOAndId of descending: bool * nullsLast: bool
    | Input

let private orders (order: Order) : SortOrder list =
    let key descending nullsLast = { Expr = col "O"; Descending = descending; NullsLast = nullsLast }
    match order with
    | ByO(descending, nullsLast) -> [ key descending nullsLast ]
    | ByOAndId(descending, nullsLast) -> [ key descending nullsLast; asc (col "Id") ]
    | Input -> []

let private compareRows (order: Order) (a: Row) (b: Row) =
    let byO descending nullsLast =
        match a.O.HasValue, b.O.HasValue with
        | true, true -> if descending then compare b.O.Value a.O.Value else compare a.O.Value b.O.Value
        | false, false -> 0
        | aHas, _ -> if aHas = nullsLast then -1 else 1
    match order with
    | ByO(descending, nullsLast) -> byO descending nullsLast
    | ByOAndId(descending, nullsLast) ->
        match byO descending nullsLast with
        | 0 -> compare a.Id b.Id
        | c -> c
    | Input -> 0

/// The row's partition in the window's order, and the row's place in it.
let private partitionOf (partitioned: bool) (order: Order) (row: Row) =
    let partition = rows |> Array.filter (fun r -> not partitioned || r.G = row.G) |> List.ofArray |> List.sortWith (compareRows order) |> Array.ofList
    partition, partition |> Array.findIndex (fun r -> r.Id = row.Id)

let private peers order partition = partition |> Array.map (fun r -> partition |> Array.findIndex (fun other -> compareRows order other r = 0))

/// The rows of the row's frame, by the definition.
let rec private frameOf (order: Order) (frame: WindowFrame) (partition: Row array) (at: int) =
    match frame with
    | WindowFrame.Partition -> partition
    | WindowFrame.Excluding(whole, excluded) ->
        let own = partition.[at]
        let groups = peers order partition
        let tied = partition |> Array.indexed |> Array.filter (fun (i, _) -> groups.[i] = groups.[at]) |> Array.map (fun (_, r) -> r.Id) |> Set.ofArray
        frameOf order whole partition at
        |> Array.filter (fun r ->
            match excluded with
            | FrameExclusion.CurrentRow -> r.Id <> own.Id
            | FrameExclusion.Group -> not (tied.Contains r.Id)
            | FrameExclusion.Ties -> r.Id = own.Id || not (tied.Contains r.Id))
    | WindowFrame.Between(unit, start, finish) ->
        let within (distance: int64) = (start |> Option.forall (fun s -> distance >= s)) && (finish |> Option.forall (fun f -> distance <= f))
        match unit with
        // The distance 0 is that of the row's peers, by any order.
        | FrameUnit.Range when [ start; finish ] |> List.forall (Option.forall ((=) 0L)) -> frameOf order (WindowFrame.Between(FrameUnit.Groups, start, finish)) partition at
        | FrameUnit.Rows -> partition |> Array.indexed |> Array.filter (fun (i, _) -> within (int64 (i - at))) |> Array.map snd
        | FrameUnit.Groups ->
            let groups = peers order partition
            let numbers = groups |> Array.distinct
            let number i = Array.IndexOf(numbers, groups.[i])
            partition |> Array.indexed |> Array.filter (fun (i, _) -> within (int64 (number i - number at))) |> Array.map snd
        | FrameUnit.Range ->
            let descending, nullsLast = match order with ByO(d, n) | ByOAndId(d, n) -> d, n | Input -> false, false
            let own = partition.[at].O
            let holds (r: Row) =
                match own.HasValue, r.O.HasValue with
                | true, true -> within (if descending then own.Value - r.O.Value else r.O.Value - own.Value)
                | false, false -> true
                // A null is no distance away from a value: it lies past one end of them all, which only a frame without
                // an end on that side reaches.
                | ownHas, _ -> if ownHas = nullsLast then finish.IsNone else start.IsNone
            partition |> Array.filter holds

let private ofNullable (v: Nullable<'a>) : obj = if v.HasValue then box v.Value else null

/// The aggregates over a frame: each as the IR has it, with its value over rows.
let private aggregates: (string * ScalarExpr * (Row array -> obj)) list =
    let values (rows: Row array) = rows |> Array.filter (fun r -> r.V.HasValue) |> Array.map (fun r -> r.V.Value)
    let floats (rows: Row array) = rows |> Array.filter (fun r -> r.X.HasValue) |> Array.map (fun r -> r.X.Value)
    let extreme (pick: float array -> float) (nanWins: bool) (rows: Row array) : obj =
        match floats rows |> Array.partition Double.IsNaN with
        | [||], [||] -> null
        | nans, numbers when numbers.Length = 0 || (nanWins && nans.Length > 0) -> box Double.NaN
        | _, numbers -> box (pick numbers)
    [ "len", len, (fun rows -> box (int64 rows.Length))
      "count", agg AggKind.Count (col "V"), (fun rows -> box (int64 (values rows).Length))
      "sum", agg AggKind.Sum (col "V"), (fun rows -> box (Array.sum (values rows)))
      "sumOrNull", agg AggKind.SumOrNull (col "V"), (fun rows -> match values rows with [||] -> null | vs -> box (Array.sum vs))
      "mean", agg AggKind.Mean (col "V"), (fun rows -> match values rows with [||] -> null | vs -> box (float (Array.sum vs) / float vs.Length))
      "minV", agg AggKind.Min (col "V"), (fun rows -> match values rows with [||] -> null | vs -> box (Array.min vs))
      "min", agg AggKind.Min (col "X"), extreme Array.min true
      "max", agg AggKind.Max (col "X"), extreme Array.max false
      "sqlMin", agg AggKind.MinNanLargest (col "X"), extreme Array.min false
      "sqlMax", agg AggKind.MaxNanLargest (col "X"), extreme Array.max true
      // A value that reads no column is one on each row.
      "constants", agg AggKind.Count (i64 7L), (fun rows -> box (int64 rows.Length))
      "constantSum", agg AggKind.SumOrNull (i64 7L), (fun rows -> if rows.Length = 0 then null else box (7L * int64 rows.Length))
      // An expression over aggregates.
      "scaled", bin BinaryOp.Multiply (agg AggKind.SumOrNull (col "V")) (i64 3L), (fun rows -> match values rows with [||] -> null | vs -> box (3L * Array.sum vs)) ]

let private picks: (string * ScalarExpr * (Row array -> obj)) list =
    let present (rows: Row array) = rows |> Array.filter (fun r -> r.V.HasValue)
    let value (row: Row option) = row |> Option.map (fun r -> ofNullable r.V) |> Option.toObj
    [ "first", agg AggKind.First (col "V"), (Array.tryHead >> value)
      "last", agg AggKind.Last (col "V"), (Array.tryLast >> value)
      "firstNonNull", agg AggKind.FirstNonNull (col "V"), (present >> Array.tryHead >> value)
      "lastNonNull", agg AggKind.LastNonNull (col "V"), (present >> Array.tryLast >> value) ]

let private check (columns: (string * ScalarExpr * (Row -> obj)) list) =
    let t = Tables()
    let plan = project (t.Scan rows) (("Id", col "Id") :: (columns |> List.map (fun (name, e, _) -> name, e)))
    Conformance.rowsInOrder t plan [ for row in rows -> box row.Id :: [ for _, _, value in columns -> value row ] ]

/// The aggregates over each of the frames, a few frames in a plan.
let private over (partitioned: bool) (order: Order) (frames: WindowFrame list) (columns: (string * ScalarExpr * (Row array -> obj)) list) =
    for frames in frames |> List.chunkBySize 5 do
        check
            [ for i, frame in List.indexed frames do
                  for name, e, value in columns ->
                      $"{name}{i}",
                      ScalarExpr.Window(e, (if partitioned then [ col "G" ] else []), orders order, frame),
                      fun row ->
                          let partition, at = partitionOf partitioned order row
                          value (frameOf order frame partition at) ]

let private between unit frames = [ for start, finish in frames -> WindowFrame.Between(unit, start, finish) ]
let private running = [ None, Some 0L; Some 0L, None ]
let private oneSided = [ None, Some 2L; None, Some -2L; Some -1L, None; Some 1L, None; None, Some 100L; Some 100L, None ]
let private twoSided = [ Some -2L, Some 0L; Some -1L, Some 1L; Some 1L, Some 3L; Some -3L, Some -1L; Some 0L, Some 0L; Some 100L, Some 101L ]

[<Fact>]
let ``A window without a frame reads its whole partition`` () =
    over true Input [ WindowFrame.Partition ] aggregates
    over false Input [ WindowFrame.Partition ] aggregates
    over true (ByOAndId(false, true)) [ WindowFrame.Partition ] picks
    // Without an end on either side, whatever is counted.
    over true (ByO(false, false)) (between FrameUnit.Range [ None, None ]) aggregates

[<Fact>]
let ``A frame of rows counts them in the window's order`` () =
    over true (ByOAndId(false, false)) (between FrameUnit.Rows (running @ oneSided @ twoSided)) (aggregates @ picks)
    over false (ByOAndId(true, true)) (between FrameUnit.Rows (running @ [ Some -1L, Some 1L ])) (aggregates @ picks)

[<Fact>]
let ``A frame of rows without an order counts them in the input's`` () =
    over true Input (between FrameUnit.Rows (running @ [ None, Some -2L; Some -1L, Some 1L ])) (aggregates @ picks)

[<Fact>]
let ``A frame of groups counts groups of peers`` () =
    over true (ByO(false, true)) (between FrameUnit.Groups (running @ oneSided @ twoSided)) aggregates
    // Rows that are each their own peer: which value is the first is known.
    over true (ByOAndId(true, false)) (between FrameUnit.Groups (running @ twoSided)) picks

[<Fact>]
let ``Without an order all rows of a partition are peers`` () =
    over true Input (between FrameUnit.Groups (running @ [ Some -1L, Some 1L; Some 1L, Some 2L; None, Some -1L; Some 1L, None ])) aggregates
    over true Input (between FrameUnit.Range [ None, Some 0L ]) aggregates

/// A null key's peers are the nulls whatever the distances, and only a frame without an end on their side reaches them.
[<Fact>]
let ``A frame of a range counts in values of the order key`` () =
    for descending, nullsLast in [ false, false; true, false; false, true ] do
        over true (ByO(descending, nullsLast)) (between FrameUnit.Range (running @ oneSided @ twoSided)) aggregates
    // The distance 0 is the row's peers: of any order.
    over true (ByOAndId(false, false)) (between FrameUnit.Range (running @ [ Some 0L, Some 0L ])) (aggregates @ picks)

/// Without arguments a rank is the row's in the window's order: nulls rank where the order puts them.
[<Fact>]
let ``Ranks by the window's order`` () =
    let rank method = ScalarExpr.Function(ScalarFunction.Rank(method, None), [], LogicalType.Unknown)
    let ranked partitioned order (methods: RankMethod list) =
        check
            [ for method in methods ->
                  let name = match method with RankMethod.Min -> "min" | RankMethod.Max -> "max" | RankMethod.Average -> "average" | RankMethod.Dense -> "dense" | _ -> "ordinal"
                  name,
                  ScalarExpr.Window(rank method, (if partitioned then [ col "G" ] else []), orders order, WindowFrame.Partition),
                  fun row ->
                      let partition, at = partitionOf partitioned order row
                      let groups = peers order partition
                      let first, count = groups.[at], groups |> Array.filter ((=) groups.[at]) |> Array.length
                      match method with
                      | RankMethod.Min -> box (int64 (first + 1))
                      | RankMethod.Max -> box (int64 (first + count))
                      | RankMethod.Average -> box (float (2 * first + count + 1) / 2.0)
                      | RankMethod.Dense -> box (int64 (Array.IndexOf(Array.distinct groups, first) + 1))
                      | _ -> box (int64 (at + 1)) ]
    let tied = [ RankMethod.Min; RankMethod.Max; RankMethod.Average; RankMethod.Dense ]
    for descending, nullsLast in [ false, false; true, false; false, true ] do
        ranked true (ByO(descending, nullsLast)) tied
        ranked true (ByOAndId(descending, nullsLast)) (RankMethod.Ordinal :: tied)
    ranked false (ByO(true, true)) tied
    // Without an order all rows tie, and their numbers are those of the input's order.
    ranked true Input (RankMethod.Ordinal :: tied)

[<Fact>]
let ``ShiftNonNull gives the n-th value before or after a row, without the nulls`` () =
    let shifted partitioned order =
        check
            [ for n in [ 0L; 1L; 2L; 3L; -1L; -2L ] ->
                  $"by{n}",
                  ScalarExpr.Window(fn ScalarFunction.ShiftNonNull [ col "V"; i64 n ], (if partitioned then [ col "G" ] else []), orders order, WindowFrame.Partition),
                  fun row ->
                      let partition, at = partitionOf partitioned order row
                      let present (rows: Row array) = rows |> Array.filter (fun r -> r.V.HasValue)
                      let found =
                          if n = 0L then Some partition.[at]
                          elif n > 0L then partition.[.. at - 1] |> present |> Array.rev |> Array.tryItem (int n - 1)
                          else partition.[at + 1 ..] |> present |> Array.tryItem (int -n - 1)
                      found |> Option.map (fun r -> ofNullable r.V) |> Option.toObj ]
    shifted true (ByOAndId(false, false))
    shifted false (ByOAndId(true, true))
    shifted true Input

/// A window stands in any node over its input, and in another window; what surrounds its aggregates reads the row.
[<Fact>]
let ``Windows with frames stand where other expressions do`` () =
    let order = ByOAndId(false, false)
    let frame = WindowFrame.Between(FrameUnit.Rows, None, Some 0L)
    let window e = ScalarExpr.Window(e, [ col "G" ], orders order, frame)
    let framed (value: Row array -> 'a) row =
        let partition, at = partitionOf true order row
        value (frameOf order frame partition at)
    let count = framed (fun rows -> rows |> Array.filter (fun r -> r.V.HasValue) |> Array.length |> int64)
    let counted = window (agg AggKind.Count (col "V"))
    let t = Tables()
    let scan = t.Scan rows
    let ids (rows: Row array) = [ for r in rows -> [ box r.Id ] ]
    let onlyId plan = project plan [ "Id", col "Id" ]
    Conformance.rowsInOrder t (onlyId (filter scan (bin BinaryOp.Gt counted (i64 3L)))) (ids (rows |> Array.filter (fun r -> count r > 3L)))
    Conformance.rowsInOrder t (onlyId (LogicalPlan.Sort(scan, [ asc counted ]))) (ids (rows |> List.ofArray |> List.sortBy count |> Array.ofList))
    // The columns of the node, no other, in a WithColumns that replaces one the windows read.
    let replaced = LogicalPlan.WithColumns(scan, [ "O", ScalarExpr.Window(agg AggKind.Count (col "V"), [ col "G" ], orders order, WindowFrame.Between(FrameUnit.Rows, Some -1L, Some 1L)); "n", counted ])
    Conformance.columns t replaced [ "Id"; "G"; "O"; "V"; "X"; "n" ]
    // The row's own columns beside an aggregate; the greatest so far of the running counts.
    check
        [ "above", window (bin BinaryOp.Subtract (col "Id") (ScalarExpr.Cast(agg AggKind.Count (col "V"), LogicalTypes.Int64, false))), (fun row -> box (row.Id - count row))
          "nested",
          ScalarExpr.Window(agg AggKind.Max counted, [], orders order, frame),
          fun row ->
              let partition, at = partitionOf false order row
              box (partition.[.. at] |> Array.map count |> Array.max) ]

type Running = { Id: int64; V: Nullable<int64>; X: Nullable<double>; B: Nullable<bool> }

/// Null where the input is null, going on after it (a count is never null); the extremes pass over NaN once a number was
/// seen. A rank of values does not count nulls, and has NaN above every number.
[<Fact>]
let ``Cumulative functions pass over nulls, and the extremes over NaN`` () =
    let nan, none, no = Nullable Double.NaN, Nullable<double>(), Nullable<bool>()
    let t = Tables()
    let row id v x b = { Id = id; V = v; X = x; B = b }
    let scan =
        t.Scan
            [| row 1L nul none no
               row 2L (n 3L) nan (Nullable true)
               row 3L nul (Nullable 2.0) no
               row 4L (n -1L) none (Nullable false)
               row 5L (n 4L) nan (Nullable true)
               row 6L nul (Nullable 1.0) no |]
    let over f reverse c = fn f [ col c; bool reverse ]
    let columns (cells: (string * ScalarExpr) list) (expected: obj list list) = Conformance.rowsInOrder t (project scan cells) expected
    columns
        [ "sum", over ScalarFunction.CumSum false "V"; "back", over ScalarFunction.CumSum true "V"; "count", over ScalarFunction.CumCount false "V"
          "countBack", over ScalarFunction.CumCount true "V"; "least", over ScalarFunction.CumMin false "X"; "greatest", over ScalarFunction.CumMax false "X"
          "leastBack", over ScalarFunction.CumMin true "X"; "all", over ScalarFunction.CumMin false "B"; "any", over ScalarFunction.CumMax false "B" ]
        [ [ null; null; 0L; 3L; null; null; null; null; null ]
          [ 3L; 6L; 1L; 3L; Double.NaN; Double.NaN; 1.0; true; true ]
          [ null; null; 1L; 2L; 2.0; 2.0; 1.0; null; null ]
          [ 2L; 3L; 2L; 2L; null; null; null; false; true ]
          [ 6L; 4L; 3L; 1L; 2.0; 2.0; 1.0; false; true ]
          [ null; null; 3L; 0L; 1.0; 2.0; 1.0; null; null ] ]
    let rank method descending = fn (ScalarFunction.Rank(method, None)) [ col "X"; bool descending ]
    columns
        [ "min", rank RankMethod.Min false; "down", rank RankMethod.Min true; "dense", rank RankMethod.Dense false; "average", rank RankMethod.Average false; "filled", fn ScalarFunction.ForwardFill [ col "X" ] ]
        [ [ null; null; null; null; null ]
          [ 3L; 1L; 3L; 3.5; Double.NaN ]
          [ 2L; 3L; 2L; 2.0; 2.0 ]
          [ null; null; null; null; 2.0 ]
          [ 3L; 1L; 3L; 3.5; Double.NaN ]
          [ 1L; 4L; 1L; 1.0; 1.0 ] ]
