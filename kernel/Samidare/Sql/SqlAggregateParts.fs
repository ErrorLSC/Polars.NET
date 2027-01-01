namespace Kaminari.Samidare.Sql

open System
open Kaminari.Samidare.IR

/// What aggregates and windows are written with that looks at no other expression: aggregates of a list's items, values as numbers, an exact mean, bounds to count by.
module internal SqlAggregateParts =
    open SqlBinding
    open SqlConversions

    let private fn (f: ScalarFunction) (args: ScalarExpr list) (t: LogicalType) = ScalarExpr.Function(f, args, t)
    let private binary (op: BinaryOp) (a: ScalarExpr) (b: ScalarExpr) = ScalarExpr.Binary(op, a, b)
    let private asDouble (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.Float64, false)
    let private asBigint (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.Int64, false)

    /// An aggregate of a list's items, as of a group's values: NULL over none (`list_kurtosis(l)` is this of `AggKind.Numbers NumberMeasure.Kurtosis`). For the kinds the engine makes of a list
    /// (ExpressionBinder.ByItems): of doubles Std, Var, Median, Numbers and MedianDeviation, of any values Counts.
    let ofItems (kind: AggKind) (list: ScalarExpr) (t: LogicalType) : ScalarExpr =
        fn ScalarFunction.ListGet [ fn ScalarFunction.ListEval [ list; ScalarExpr.Aggregation(kind, Some(ScalarExpr.Column ""), false) ] (LogicalType.ListOf t); lit (LiteralValue.Int64 0L) ] t

    /// Values that lie on a line (numbers, dates, times, timestamps) as doubles, and back: a whole type takes a double by `mode`. None for other types.
    let onLine (v: SqlValue) : (ScalarExpr * (RoundMode -> ScalarExpr -> ScalarExpr)) option =
        let rounded (mode: RoundMode) (places: int) (e: ScalarExpr) = fn (ScalarFunction.Round mode) [ e; lit (LiteralValue.Int32 places) ] LogicalTypes.Float64
        // (As the number the type keeps: the days of a date, the micros of a timestamp, the nanos of a time.)
        let counted (from: LogicalType) (by: LogicalType) =
            Some(asDouble (ScalarExpr.Cast(ScalarExpr.Cast(v.Expr, from, false), by, false)), fun mode e -> ScalarExpr.Cast(ScalarExpr.Cast(ScalarExpr.Cast(rounded mode 0 e, by, false), from, false), v.Type, false))
        match SqlTypes.classify v.Type with
        | SqlTypeClass.Floating _ -> Some(asDouble v.Expr, fun _ e -> ScalarExpr.Cast(e, v.Type, false))
        | SqlTypeClass.Integer _ -> Some(asDouble v.Expr, fun mode e -> ScalarExpr.Cast(rounded mode 0 e, v.Type, false))
        | SqlTypeClass.Decimal(_, s) -> Some(asDouble v.Expr, fun mode e -> ScalarExpr.Cast(rounded mode s e, v.Type, false))
        | SqlTypeClass.Date when v.Type = LogicalTypes.Date -> counted LogicalTypes.Date LogicalTypes.Int32
        | SqlTypeClass.Date
        | SqlTypeClass.Timestamp -> counted LogicalTypes.Datetime LogicalTypes.Int64
        | SqlTypeClass.Time -> counted LogicalTypes.Time LogicalTypes.Int64
        | _ -> None

    /// The mean of decimals of `p` digits, `s` behind the point, from their exact total (of a DECIMAL(38, s)) and how many there are: in their own type, rounded once, a half to the even neighbour.
    /// (The division of decimals rounds to more places, which a second rounding would start from.) NULL over none.
    let exactMean (p: int, s: int) (total: ScalarExpr) (count: ScalarExpr) : SqlValue =
        let t, wide = SqlTypes.decimal (p, s), SqlTypes.decimal (SqlTypes.maxPrecision, s)
        // One at the last place, and as many of those as there are values: what is left of the total by it is what is left of its digits by the count.
        let unit = ScalarExpr.Cast(lit (LiteralValue.Decimal(Decimal(1, 0, 0, false, byte (min s 28)))), wide, true)
        let n = ScalarExpr.Cast(count, SqlTypes.decimal (19, 0), false)
        let units (k: ScalarExpr) = ScalarExpr.Cast(binary BinaryOp.Multiply k (ScalarExpr.Cast(unit, SqlTypes.decimal (s + 1, s), true)), wide, false)
        let none = binary BinaryOp.Eq (asBigint count) (lit (LiteralValue.Int64 0L))
        let divisor = ScalarExpr.Conditional(none, lit (LiteralValue.Null wide), units n)
        let left = binary BinaryOp.Modulo total divisor
        let quotient = ScalarExpr.Cast(binary BinaryOp.Divide (binary BinaryOp.Subtract total left) (ScalarExpr.Conditional(none, lit (LiteralValue.Null(SqlTypes.decimal (19, 0))), n)), wide, false)
        let twice = ScalarExpr.Cast(binary BinaryOp.Add (ScalarExpr.Unary(UnaryOp.Abs, left)) (ScalarExpr.Unary(UnaryOp.Abs, left)), wide, false)
        let zero = ScalarExpr.Cast(lit (LiteralValue.Decimal 0m), wide, true)
        let isOdd = binary BinaryOp.NotEq (binary BinaryOp.Modulo quotient (ScalarExpr.Cast(binary BinaryOp.Add unit unit, wide, false))) zero
        let goesOn = binary BinaryOp.Or (binary BinaryOp.Gt twice divisor) (binary BinaryOp.And (binary BinaryOp.Eq twice divisor) isOdd)
        let next = ScalarExpr.Conditional(binary BinaryOp.Lt left zero, binary BinaryOp.Subtract quotient unit, binary BinaryOp.Add quotient unit)
        value (ScalarExpr.Cast(ScalarExpr.Conditional(goesOn, next, quotient), t, false)) t

    /// A missing value of a row on the line through two points (x, y) beside it: those before and behind it that are nearest, or where one side has none the two nearest ones of the other. `at offset e`
    /// is `e` at the row's `offset`-th neighbour that has one (below 0: behind it). One point alone: its own y. NULL without any, or where the row has no x.
    let onLineThrough (at: int -> ScalarExpr -> ScalarExpr) (x: ScalarExpr) (y: ScalarExpr) : ScalarExpr =
        let isNumber (e: ScalarExpr) =
            let finite = binary BinaryOp.Lt (ScalarExpr.Unary(UnaryOp.Abs, e)) (lit (LiteralValue.Float64 Double.PositiveInfinity))
            binary BinaryOp.And (ScalarExpr.Unary(UnaryOp.IsNotNull, e)) finite
        let none = lit (LiteralValue.Null LogicalTypes.Float64)
        let isPoint = binary BinaryOp.And (isNumber x) (isNumber y)
        let point (offset: int) = at offset (ScalarExpr.Conditional(isPoint, x, none)), at offset (ScalarExpr.Conditional(isPoint, y, none))
        let (x1, y1), (x2, y2), (x3, y3), (x4, y4) = point 2, point 1, point -1, point -2
        let has (e: ScalarExpr) = ScalarExpr.Unary(UnaryOp.IsNotNull, e)
        let first (far: ScalarExpr) (near: ScalarExpr) (behind: ScalarExpr) = ScalarExpr.Conditional(has x2, ScalarExpr.Conditional(has x3, near, ScalarExpr.Coalesce [ far; near ]), behind)
        let second (near: ScalarExpr) (behind: ScalarExpr) (far: ScalarExpr) = ScalarExpr.Conditional(has x2, ScalarExpr.Conditional(has x3, behind, near), ScalarExpr.Coalesce [ far; behind ])
        let fromX, fromY, toX, toY = first x1 x2 x3, first y1 y2 y3, second x2 x3 x4, second y2 y3 y4
        let along = binary BinaryOp.Divide (binary BinaryOp.Multiply (binary BinaryOp.Subtract toY fromY) (binary BinaryOp.Subtract x fromX)) (binary BinaryOp.Subtract toX fromX)
        ScalarExpr.Conditional(isNumber x, ScalarExpr.Conditional(binary BinaryOp.Eq toX fromX, fromY, binary BinaryOp.Add fromY along), none)

    /// The values written as bounds, in order, each once.
    let orderedBounds (binder: SqlBinder) (span: SqlSpan) (name: string) (bounds: SqlValue list) : ScalarExpr list =
        let literal (v: SqlValue) =
            let rec written (e: ScalarExpr) =
                match e with
                | ScalarExpr.Cast(inner, _, _)
                | ScalarExpr.Alias(inner, _)
                | ScalarExpr.Function((ScalarFunction.CheckedNarrow | ScalarFunction.CheckedCast | ScalarFunction.CheckedRescale), inner :: _, _) -> written inner
                | ScalarExpr.Unary(UnaryOp.Negate, inner) ->
                    match written inner with
                    | LiteralValue.Int32 n -> LiteralValue.Int32(-n)
                    | LiteralValue.Int64 n -> LiteralValue.Int64(-n)
                    | LiteralValue.Float64 x -> LiteralValue.Float64(-x)
                    | LiteralValue.Decimal d -> LiteralValue.Decimal(-d)
                    | other -> other
                | ScalarExpr.Literal(LiteralValue.Null _) -> fail binder span $"A bound of {name}() cannot be NULL" None
                | ScalarExpr.Literal value -> value
                | _ -> fail binder span $"The bounds of {name}() are values written as literals" (Some $"Write {name}(x, [10, 20, 30]).")
            written v.Expr
        let compare (a: LiteralValue) (b: LiteralValue) =
            let number (v: LiteralValue) =
                match v with
                | LiteralValue.Bool x -> Some(if x then 1m else 0m)
                | LiteralValue.Int8 n -> Some(decimal n)
                | LiteralValue.Int16 n -> Some(decimal n)
                | LiteralValue.Int32 n -> Some(decimal n)
                | LiteralValue.Int64 n -> Some(decimal n)
                | LiteralValue.UInt8 n -> Some(decimal n)
                | LiteralValue.UInt16 n -> Some(decimal n)
                | LiteralValue.UInt32 n -> Some(decimal n)
                | LiteralValue.UInt64 n -> Some(decimal n)
                | LiteralValue.Decimal d -> Some d
                | LiteralValue.Date d -> Some(decimal (d.ToDateTime TimeOnly.MinValue).Ticks)
                | LiteralValue.DateTime d -> Some(decimal d.Ticks)
                | LiteralValue.DateTimeOffset d -> Some(decimal d.UtcTicks)
                | LiteralValue.TimeOnly t -> Some(decimal t.Ticks)
                | LiteralValue.TimeSpan t -> Some(decimal t.Ticks)
                | _ -> None
            let real (v: LiteralValue) =
                match v with
                | LiteralValue.Float64 x -> Some x
                | LiteralValue.Float32 x -> Some(float x)
                | _ -> number v |> Option.map float
            match a, b with
            // (Texts go by their bytes.)
            | LiteralValue.String x, LiteralValue.String y -> Text.Encoding.UTF8.GetBytes(x).AsSpan().SequenceCompareTo(Span.op_Implicit (Text.Encoding.UTF8.GetBytes(y).AsSpan()))
            | _ ->
                match number a, number b, real a, real b with
                | Some x, Some y, _, _ -> compare x y
                | _, _, Some x, Some y -> compare x y
                | _ -> fail binder span $"{name}() cannot order these bounds" None
        bounds
        |> List.map (fun v -> literal v, v.Expr)
        |> List.sortWith (fun (a, _) (b, _) -> compare a b)
        |> List.fold (fun kept (v, e) -> match kept with (last, _) :: _ when compare last v = 0 -> kept | _ -> (v, e) :: kept) []
        |> List.rev
        |> List.map snd

    /// What stands for the values above every bound in a histogram: the greatest of the type, '' among texts.
    let aboveAll (t: LogicalType) : ScalarExpr option =
        let typed (v: LiteralValue) = Some(ScalarExpr.Cast(lit v, t, true))
        match SqlTypes.classify t with
        | SqlTypeClass.Integer(bits, true) -> typed (LiteralValue.Int64(Int64.MaxValue >>> (64 - bits)))
        | SqlTypeClass.Integer(bits, false) -> typed (LiteralValue.UInt64(UInt64.MaxValue >>> (64 - bits)))
        | SqlTypeClass.Floating 32 -> typed (LiteralValue.Float32 Single.PositiveInfinity)
        | SqlTypeClass.Floating _ -> typed (LiteralValue.Float64 Double.PositiveInfinity)
        | SqlTypeClass.String -> Some(lit (LiteralValue.String ""))
        | SqlTypeClass.Boolean -> Some(lit (LiteralValue.Bool true))
        | SqlTypeClass.Date -> typed (LiteralValue.Date DateOnly.MaxValue)
        | SqlTypeClass.Timestamp -> typed (LiteralValue.DateTime(DateTime(9999, 12, 31, 23, 59, 59).AddTicks 9999990L))
        | _ -> None

    /// A map of each bound to what `counts` (a map, NULL over no values) has for it, 0 where it has nothing, and behind them `above` where something is counted for it.
    let withEveryBound (counts: ScalarExpr) (mapType: LogicalType) (bounds: ScalarExpr list) (above: ScalarExpr) : ScalarExpr =
        let counted (bound: ScalarExpr) = SqlMaps.get counts bound LogicalTypes.UInt64
        let own = bounds |> List.map (fun b -> b, ScalarExpr.Coalesce [ counted b; ScalarExpr.Cast(lit (LiteralValue.Int32 0), LogicalTypes.UInt64, true) ])
        let map (entries: (ScalarExpr * ScalarExpr) list) = SqlMaps.construct entries mapType
        ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, counts), lit (LiteralValue.Null mapType),
            ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, counted above), map own, map (own @ [ above, counted above ])))
