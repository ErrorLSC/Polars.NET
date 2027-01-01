namespace Kaminari.Samidare.Sql

open System
open System.Globalization
open Kaminari.Samidare.IR

/// Operators of numbers, of bits and of dates with lengths of time, `||`, and rounding.
module internal SqlOperators =
    open SqlBinding
    open SqlConversions
    open SqlTimes

    /// Several operands under one operator that may be put in parentheses anyhow: a tree as shallow as they allow.
    let rec balanced (op: BinaryOp) (operands: ScalarExpr list) : ScalarExpr =
        match operands with
        | [ one ] -> one
        | _ ->
            let left, right = List.splitAt (operands.Length / 2) operands
            ScalarExpr.Binary(op, balanced op left, balanced op right)

    /// Texts one behind the other; NULL where one of them is (the IR's StringConcat reads null as the empty string).
    let joinedTexts (texts: ScalarExpr list) : SqlValue =
        let mayBeNull = texts |> List.filter (function ScalarExpr.Literal(LiteralValue.String _) -> false | _ -> true) |> List.map (fun x -> ScalarExpr.Unary(UnaryOp.IsNull, x))
        let joined = texts |> balanced BinaryOp.StringConcat
        match mayBeNull with
        | [] -> value joined LogicalTypes.String
        | tests -> value (ScalarExpr.Conditional(balanced BinaryOp.Or tests, lit (LiteralValue.Null LogicalTypes.String), joined)) LogicalTypes.String

    let numeric (binder: SqlBinder) (op: SqlBinaryOp) (opText: string) (l: SqlValue) (r: SqlValue) (lSpan: SqlSpan) (rSpan: SqlSpan) : SqlValue =
        expectNumeric binder lSpan $"'{opText}'" l
        expectNumeric binder rSpan $"'{opText}'" r
        let irOp =
            match op with
            | SqlBinaryOp.Add -> BinaryOp.Add
            | SqlBinaryOp.Subtract -> BinaryOp.Subtract
            | SqlBinaryOp.Multiply -> BinaryOp.Multiply
            | SqlBinaryOp.Divide -> BinaryOp.Divide
            | _ -> BinaryOp.Modulo
        // Division and remainder by zero are null: a zero divisor is made null (the engine raises for decimals, gives
        // infinity for floating values, and evaluates both branches of a conditional, so the quotient cannot be masked).
        let safeDivisor (divisor: SqlValue) (zero: LiteralValue) =
            if op = SqlBinaryOp.Divide || op = SqlBinaryOp.Modulo then
                { divisor with Expr = ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Eq, divisor.Expr, lit zero), lit (LiteralValue.Null divisor.Type), divisor.Expr) }
            else divisor
        let isLong (v: SqlValue) = (SqlTypes.classify v.Type = SqlTypeClass.Integer(64, false))
        let whole = SqlTypes.isInteger l.Type && SqlTypes.isInteger r.Type
        // A quotient and a remainder of unsigned integers are no larger than the first: they stay what they are.
        let l, r =
            match op, (if whole && (isLong l || isLong r) then literalsBeside [ l; r ] else []) with
            | (SqlBinaryOp.Divide | SqlBinaryOp.Modulo), [ a; b ] -> a, b
            | _ -> l, r
        let common =
            match SqlTypes.arithmeticType l.Type r.Type with
            | Some _ when (op = SqlBinaryOp.Divide || op = SqlBinaryOp.Modulo) && SqlTypes.isUnsigned l.Type && SqlTypes.isUnsigned r.Type -> (SqlTypes.commonNumeric l.Type r.Type).Value
            | Some _ when op = SqlBinaryOp.Divide && whole && (isLong l || isLong r) ->
                fail binder lSpan $"{SqlTypes.display l.Type} {opText} {SqlTypes.display r.Type}: no integer type holds the values of both" (Some "Cast both to BIGINT for a whole quotient, or to DOUBLE.")
            | Some t -> t
            | None -> if SqlTypes.isNull l.Type then r.Type else l.Type
        match SqlTypes.classify common with
        | SqlTypeClass.Null -> nullOf LogicalTypes.Null
        | SqlTypeClass.Integer _ ->
            let a, b = convert binder lSpan l common, convert binder rSpan r common
            // SQL integer division truncates toward zero; by zero it is null (the IR's integer division is too).
            let irOp = if op = SqlBinaryOp.Divide then BinaryOp.TruncatedDivide else irOp
            value (ScalarExpr.Binary(irOp, a.Expr, b.Expr)) common
        | SqlTypeClass.Floating _ ->
            let a, b = convert binder lSpan l common, convert binder rSpan r common
            let zero = if common.Display = LogicalTypes.Float32.Display then LiteralValue.Float32 0.0f else LiteralValue.Float64 0.0
            let b = safeDivisor b zero
            value (ScalarExpr.Binary(irOp, a.Expr, b.Expr)) common
        | _ ->
            // Decimals: the result type as Spark computes it (Q4), the result cast to it. The engine's decimal result
            // has the larger operand scale (rounded), so a product's operands are at the product's scale where that is
            // finer than their common one (2.25 * 2.25 is 5.0625, not 5.06); a dividend is widened to the quotient's
            // scale; other operands meet in their common decimal.
            let d1, d2 = (SqlTypes.asDecimal l.Type).Value, (SqlTypes.asDecimal r.Type).Value
            let p, s = SqlTypes.decimalResult op d1 d2
            let result = SqlTypes.decimal (p, s)
            let operandType =
                match op with
                | SqlBinaryOp.Divide ->
                    let integral = max (fst d1 - snd d1) (fst d2 - snd d2)
                    SqlTypes.decimal (SqlTypes.fitDecimal (integral + s) s)
                | SqlBinaryOp.Multiply ->
                    match SqlTypes.classify common with
                    | SqlTypeClass.Decimal(_, commonScale) -> SqlTypes.decimal (SqlTypes.maxPrecision, max commonScale s)
                    | _ -> common
                | _ -> common
            let a, b = convert binder lSpan l operandType, convert binder rSpan r operandType
            let b = safeDivisor b (LiteralValue.Decimal 0m)
            let computed = ScalarExpr.Binary(irOp, a.Expr, b.Expr)
            // Spark's result type holds every result (a quotient's integral digits grow by the divisor's scale), so the
            // cast cannot fail: strict, it says so, and a non-null value stays non-null.
            value (if operandType.Display = result.Display then computed else ScalarExpr.Cast(computed, result, true)) result

    let arithmetic (binder: SqlBinder) (span: SqlSpan) (op: SqlBinaryOp) (l: SqlValue) (r: SqlValue) (lSpan: SqlSpan) (rSpan: SqlSpan) : SqlValue =
        let opText =
            match op with
            | SqlBinaryOp.Add -> "+"
            | SqlBinaryOp.Subtract -> "-"
            | SqlBinaryOp.Multiply -> "*"
            | SqlBinaryOp.Divide -> "/"
            | SqlBinaryOp.IntegerDivide -> "//"
            | _ -> "%"
        let days (v: SqlValue) (vSpan: SqlSpan) =
            match v.Expr with
            | ScalarExpr.Literal(LiteralValue.Int32 n) -> lit (LiteralValue.TimeSpan(TimeSpan.FromDays(float n)))
            | ScalarExpr.Literal(LiteralValue.TimeSpan _) -> v.Expr
            | _ -> fail binder vSpan "Only a whole number written as a literal (or INTERVAL 'n' DAY) is added to a date" None
        let negate (offset: ScalarExpr) =
            match offset with
            | ScalarExpr.Literal(LiteralValue.TimeSpan t) -> lit (LiteralValue.TimeSpan(-t))
            | other -> other
        let months (interval: SqlValue) = match interval.Expr with CalendarInterval interval -> Some interval | _ -> None
        let byMonths (date: SqlValue) (n: int, _: TimeSpan) (negated: bool) =
            value (ScalarExpr.Function(ScalarFunction.DtOffsetMonths, [ date.Expr; lit (LiteralValue.Int32(if negated then -n else n)) ], date.Type)) date.Type
        let count (e: ScalarExpr) =
            match e with
            | ScalarExpr.Literal(LiteralValue.TimeSpan t) -> lit (LiteralValue.Int64(t.Ticks / TimeSpan.TicksPerMicrosecond))
            | _ -> ScalarExpr.Cast(e, LogicalTypes.Int64, false)
        let lengthOf (micros: ScalarExpr) = value (ScalarExpr.Cast(micros, LogicalTypes.Duration, false)) LogicalTypes.Duration
        /// The microseconds of a timestamp since 1970-01-01, of an instant since that midnight in UTC.
        let micros (v: SqlValue) = count (ScalarExpr.Cast((utcClock v).Expr, LogicalTypes.Datetime, false))
        /// A date or a timestamp without a time zone as an instant.
        let instantOf (v: SqlValue) = if SqlTypes.classify v.Type = SqlTypeClass.Instant then v else value (fromZone binder.Zone v.Type v.Expr) LogicalTypes.DatetimeUtc
        let isOffset (v: SqlValue) = SqlTypes.isInteger v.Type || SqlTypes.classify v.Type = SqlTypeClass.Interval
        /// A date or a timestamp moved by so many days, or by a length of time.
        let moved (at: SqlValue) (atSpan: SqlSpan) (by: SqlValue) (bySpan: SqlSpan) (isBack: bool) =
            let isDate = SqlTypes.classify at.Type = SqlTypeClass.Date
            let op = if isBack then BinaryOp.Subtract else BinaryOp.Add
            match by.Expr with
            | ScalarExpr.Literal(LiteralValue.TimeSpan t) when isDate && t.Ticks % TimeSpan.TicksPerDay <> 0L ->
                let midnight = ScalarExpr.Cast(at.Expr, LogicalTypes.Datetime, false)
                value (ScalarExpr.Function(ScalarFunction.DtOffsetBy, [ midnight; (if isBack then negate by.Expr else by.Expr) ], LogicalTypes.Datetime)) LogicalTypes.Datetime
            | ScalarExpr.Literal(LiteralValue.Int32 _ | LiteralValue.TimeSpan _) ->
                let offset = days by bySpan
                value (ScalarExpr.Function(ScalarFunction.DtOffsetBy, [ at.Expr; (if isBack then negate offset else offset) ], at.Type)) at.Type
            | _ when SqlTypes.classify by.Type = SqlTypeClass.Interval ->
                value (ScalarExpr.Cast(ScalarExpr.Binary(op, micros at, count by.Expr), LogicalTypes.Datetime, false)) LogicalTypes.Datetime
            | _ when isDate -> value (SqlFunctions.dateOfDays (ScalarExprOps.checkedNarrow LogicalTypes.Int32 ScalarExprOps.unguarded (ScalarExpr.Binary(op, count (SqlFunctions.daysOf at.Expr), whole binder bySpan "The days added to a date" by)))) LogicalTypes.Date
            | _ -> fail binder bySpan "A timestamp is moved by an interval, not by a number" (Some "Say of what: ts + n * INTERVAL '1 day'.")
        /// A time of day moved by a length of time, round at midnight (a length of whole days leaves it).
        let turned (time: SqlValue) (by: SqlValue) (isBack: bool) =
            if by.Expr = lit (LiteralValue.TimeSpan TimeSpan.Zero) then time else
            let ofDay = ScalarExpr.Binary(BinaryOp.Multiply, ScalarExpr.Binary(BinaryOp.Modulo, count by.Expr, lit (LiteralValue.Int64(NanosPerDay / 1_000L))), lit (LiteralValue.Int64 1_000L))
            let moved = ScalarExpr.Binary((if isBack then BinaryOp.Subtract else BinaryOp.Add), nanosOfDay time.Expr, ofDay)
            let day = lit (LiteralValue.Int64 NanosPerDay)
            value (ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.Modulo, ScalarExpr.Binary(BinaryOp.Add, moved, day), day), LogicalTypes.Time, false)) LogicalTypes.Time
        /// An instant so much later, or earlier.
        let later (at: SqlValue) (by: SqlValue) (isBack: bool) =
            match by.Expr with
            | ScalarExpr.Literal(LiteralValue.TimeSpan t) when t = TimeSpan.Zero -> at
            | ScalarExpr.Literal(LiteralValue.TimeSpan _) ->
                let instant = if at.Type = SqlTypes.inUtc at.Type then at else value (ScalarExpr.Cast(at.Expr, SqlTypes.inUtc at.Type, false)) (SqlTypes.inUtc at.Type)
                let made = ScalarExpr.Function(ScalarFunction.DtOffsetBy, [ instant.Expr; (if isBack then negate by.Expr else by.Expr) ], instant.Type)
                value (KnownTimes.tryFold made |> Option.defaultValue made) instant.Type
            | _ -> value (ScalarExpr.Cast(ScalarExpr.Binary((if isBack then BinaryOp.Subtract else BinaryOp.Add), micros at, count by.Expr), LogicalTypes.DatetimeUtc, false)) LogicalTypes.DatetimeUtc
        /// The length of time an interval of months has behind them, after which a date moved by the months is moved by it: `1 month 2 days`.
        let timeOf (interval: SqlValue) = value (lit (LiteralValue.TimeSpan(snd (months interval).Value))) LogicalTypes.Duration
        let behind (at: SqlValue) (time: SqlValue) (isBack: bool) =
            if time.Expr = lit (LiteralValue.TimeSpan TimeSpan.Zero) then at else moved at lSpan time rSpan isBack
        match SqlTypes.classify l.Type, SqlTypes.classify r.Type, op with
        // A time of day goes round: months leave it as whole days do. Two of them are a length of time apart; a date has one to be a timestamp.
        | SqlTypeClass.Time, _, (SqlBinaryOp.Add | SqlBinaryOp.Subtract) when (months r).IsSome -> turned l (timeOf r) (op = SqlBinaryOp.Subtract)
        | _, SqlTypeClass.Time, SqlBinaryOp.Add when (months l).IsSome -> turned r (timeOf l) false
        | SqlTypeClass.Time, SqlTypeClass.Interval, (SqlBinaryOp.Add | SqlBinaryOp.Subtract) -> turned l r (op = SqlBinaryOp.Subtract)
        | SqlTypeClass.Interval, SqlTypeClass.Time, SqlBinaryOp.Add -> turned r l false
        | SqlTypeClass.Time, SqlTypeClass.Time, SqlBinaryOp.Subtract -> lengthOf (ScalarExpr.Binary(BinaryOp.Subtract, microsOfDay l.Expr, microsOfDay r.Expr))
        | SqlTypeClass.Date, SqlTypeClass.Time, SqlBinaryOp.Add
        | SqlTypeClass.Time, SqlTypeClass.Date, SqlBinaryOp.Add ->
            let date, time = if SqlTypes.classify l.Type = SqlTypeClass.Date then l, r else r, l
            value (ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.Add, micros date, microsOfDay time.Expr), LogicalTypes.Datetime, false)) LogicalTypes.Datetime
        | SqlTypeClass.Time, SqlTypeClass.Null, (SqlBinaryOp.Add | SqlBinaryOp.Subtract) -> nullOf l.Type
        | SqlTypeClass.Null, SqlTypeClass.Time, (SqlBinaryOp.Add | SqlBinaryOp.Subtract) -> nullOf r.Type
        // Instants: moved by calendar months as the query's clocks show them, by a length of time as they are (days written out: see `movedByClocks`); the time between two.
        | SqlTypeClass.Instant, _, (SqlBinaryOp.Add | SqlBinaryOp.Subtract) when (months r).IsSome ->
            let isBack = op = SqlBinaryOp.Subtract
            let moved = byMonths (local binder l) (months r).Value isBack
            later (value (fromZone binder.Zone LogicalTypes.Datetime moved.Expr) LogicalTypes.DatetimeUtc) (timeOf r) isBack
        | _, SqlTypeClass.Instant, SqlBinaryOp.Add when (months l).IsSome ->
            later (value (fromZone binder.Zone LogicalTypes.Datetime (byMonths (local binder r) (months l).Value false).Expr) LogicalTypes.DatetimeUtc) (timeOf l) false
        | SqlTypeClass.Instant, SqlTypeClass.Interval, (SqlBinaryOp.Add | SqlBinaryOp.Subtract) -> later l r (op = SqlBinaryOp.Subtract)
        | SqlTypeClass.Interval, SqlTypeClass.Instant, SqlBinaryOp.Add -> later r l false
        | SqlTypeClass.Instant, (SqlTypeClass.Instant | SqlTypeClass.Timestamp | SqlTypeClass.Date), SqlBinaryOp.Subtract
        | (SqlTypeClass.Timestamp | SqlTypeClass.Date), SqlTypeClass.Instant, SqlBinaryOp.Subtract -> lengthOf (ScalarExpr.Binary(BinaryOp.Subtract, micros (instantOf l), micros (instantOf r)))
        | SqlTypeClass.Instant, SqlTypeClass.Null, (SqlBinaryOp.Add | SqlBinaryOp.Subtract) -> nullOf l.Type
        | SqlTypeClass.Null, SqlTypeClass.Instant, (SqlBinaryOp.Add | SqlBinaryOp.Subtract) -> nullOf r.Type
        // date ± INTERVAL 'n' MONTH (or YEAR): a date (ISO), the day clamped to the month's last.
        | (SqlTypeClass.Date | SqlTypeClass.Timestamp), _, (SqlBinaryOp.Add | SqlBinaryOp.Subtract) when (months r).IsSome ->
            behind (byMonths l (months r).Value (op = SqlBinaryOp.Subtract)) (timeOf r) (op = SqlBinaryOp.Subtract)
        | _, (SqlTypeClass.Date | SqlTypeClass.Timestamp), SqlBinaryOp.Add when (months l).IsSome -> behind (byMonths r (months l).Value false) (timeOf l) false
        | _, _, _ when (months l).IsSome || (months r).IsSome ->
            fail binder span "An interval of months or years is only added to or subtracted from a date or a timestamp" None
        | (SqlTypeClass.Date | SqlTypeClass.Timestamp | SqlTypeClass.Interval), SqlTypeClass.Null, (SqlBinaryOp.Add | SqlBinaryOp.Subtract) -> nullOf l.Type
        | SqlTypeClass.Null, (SqlTypeClass.Date | SqlTypeClass.Timestamp | SqlTypeClass.Interval), (SqlBinaryOp.Add | SqlBinaryOp.Subtract) -> nullOf r.Type
        // The days between two dates, a whole number; the time between two timestamps (a date is its midnight), a length of time.
        | SqlTypeClass.Date, SqlTypeClass.Date, SqlBinaryOp.Subtract ->
            let days (d: SqlValue) = count (SqlFunctions.daysOf d.Expr)
            value (ScalarExpr.Binary(BinaryOp.Subtract, days l, days r)) LogicalTypes.Int64
        | (SqlTypeClass.Date | SqlTypeClass.Timestamp), (SqlTypeClass.Date | SqlTypeClass.Timestamp), SqlBinaryOp.Subtract -> lengthOf (ScalarExpr.Binary(BinaryOp.Subtract, micros l, micros r))
        // date ± days (an extension: `d_date + 5`), and ± a length of time: of whole days written out a date still, else a timestamp.
        | (SqlTypeClass.Date | SqlTypeClass.Timestamp), _, (SqlBinaryOp.Add | SqlBinaryOp.Subtract) when isOffset r -> moved l lSpan r rSpan (op = SqlBinaryOp.Subtract)
        | _, (SqlTypeClass.Date | SqlTypeClass.Timestamp), SqlBinaryOp.Add when isOffset l -> moved r rSpan l lSpan false
        | SqlTypeClass.Interval, SqlTypeClass.Interval, (SqlBinaryOp.Add | SqlBinaryOp.Subtract) ->
            lengthOf (ScalarExpr.Binary((if op = SqlBinaryOp.Add then BinaryOp.Add else BinaryOp.Subtract), count l.Expr, count r.Expr))
        | SqlTypeClass.Interval, SqlTypeClass.Integer _, SqlBinaryOp.Multiply -> lengthOf (ScalarExpr.Binary(BinaryOp.Multiply, count l.Expr, whole binder rSpan "What an interval is multiplied by" r))
        | SqlTypeClass.Integer _, SqlTypeClass.Interval, SqlBinaryOp.Multiply -> lengthOf (ScalarExpr.Binary(BinaryOp.Multiply, whole binder lSpan "What an interval is multiplied by" l, count r.Expr))
        // Of integers '/' is whole already. Of others DuckDB's '//' is a plain division (7.5 // 2 is 3.75): refused, for who writes it means a whole number.
        | _ when op = SqlBinaryOp.IntegerDivide ->
            expectNumeric binder lSpan "'//'" l
            expectNumeric binder rSpan "'//'" r
            let isWhole (v: SqlValue) = SqlTypes.isInteger v.Type || SqlTypes.isNull v.Type
            for v, at in [ l, lSpan; r, rSpan ] do
                if not (isWhole v) then
                    fail binder at $"'//' divides integers, not a value of type {SqlTypes.display v.Type}" (Some "Write trunc(x / y) for the whole part of a quotient.")
            numeric binder SqlBinaryOp.Divide opText l r lSpan rSpan
        | _ -> numeric binder op opText l r lSpan rSpan

    let notOfBits (binder: SqlBinder) (span: SqlSpan) (shown: string) (v: SqlValue) : SqlValue =
        let hint = if SqlTypes.classify v.Type = SqlTypeClass.Boolean then "Write AND, OR, NOT or <> for booleans." else "Convert it with CAST(... AS BIGINT)."
        fail binder span $"'{shown}' is of the bits of integers, not of a value of type {SqlTypes.display v.Type}" (Some hint)

    /// Two integers put together bit by bit, in the type that holds the values of both.
    let ofBits (binder: SqlBinder) (span: SqlSpan) (shown: string) (op: BinaryOp) (l: SqlValue) (r: SqlValue) (lSpan: SqlSpan) (rSpan: SqlSpan) : SqlValue =
        for v, at in [ l, lSpan; r, rSpan ] do
            if not (SqlTypes.isInteger v.Type || SqlTypes.isNull v.Type) then notOfBits binder at shown v |> ignore
        // (A number written out beside an unsigned one is one of its type.)
        let l, r = match literalsBeside [ l; r ] with [ a; b ] -> a, b | _ -> l, r
        match SqlTypes.commonNumeric l.Type r.Type with
        | Some common when SqlTypes.isInteger common ->
            let a, b = convert binder lSpan l common, convert binder rSpan r common
            value (ScalarExpr.Binary(op, a.Expr, b.Expr)) common
        | Some _ -> fail binder span $"{SqlTypes.display l.Type} {shown} {SqlTypes.display r.Type}: no integer type holds the values of both" (Some "Cast one to the other's type.")
        | None -> nullOf (if SqlTypes.isNull l.Type then r.Type else l.Type)

    /// `x << n` and `x >> n`, of the type of x. A count that is not from 0 to the type's width less one fails the query, and so does what the type
    /// cannot hold: a bit moved past its width, or a negative number moved to the left. (To the right a negative one keeps its sign.)
    let shifted (binder: SqlBinder) (left: bool) (x: SqlValue) (n: SqlValue) (xSpan: SqlSpan) (nSpan: SqlSpan) : SqlValue =
        let shown = if left then "<<" else ">>"
        for v, at in [ x, xSpan; n, nSpan ] do
            if not (SqlTypes.isInteger v.Type || SqlTypes.isNull v.Type) then notOfBits binder at shown v |> ignore
        match SqlTypes.classify x.Type with
        | SqlTypeClass.Integer(width, signed) ->
            let error (message: string) = { Kind = QueryErrorKind.Overflow; Message = message }
            let long (v: int64) = lit (LiteralValue.Int64 v)
            let asserted (min: int64) (max: int64) (few: string) (many: string) (counted: ScalarExpr) (kept: ScalarExpr) =
                let check = { Min = min; Max = Some max; TooFew = error few; TooMany = error many }
                ScalarExpr.Function(ScalarFunction.AssertCount check, [ counted; kept; ScalarExprOps.unguarded ], x.Type)
            let range = $"A shift of {SqlTypes.display x.Type} is by 0 to {width - 1} bits"
            let moved (by: ScalarExpr) (e: ScalarExpr) (toLeft: bool) = ScalarExpr.Function((if toLeft then ScalarFunction.BitLeftShift else ScalarFunction.BitRightShift), [ e; by ], x.Type)
            let zero = ScalarExpr.Cast(lit (LiteralValue.Int32 0), x.Type, false)
            let greatest =
                match width, signed with
                | 8, true -> lit (LiteralValue.Int8 SByte.MaxValue)
                | 16, true -> lit (LiteralValue.Int16 Int16.MaxValue)
                | 32, true -> lit (LiteralValue.Int32 Int32.MaxValue)
                | 64, true -> lit (LiteralValue.Int64 Int64.MaxValue)
                | 8, _ -> lit (LiteralValue.UInt8 Byte.MaxValue)
                | 16, _ -> lit (LiteralValue.UInt16 UInt16.MaxValue)
                | 32, _ -> lit (LiteralValue.UInt32 UInt32.MaxValue)
                | _ -> lit (LiteralValue.UInt64 UInt64.MaxValue)
            // Moved to the left where the bits above those that stay are none: x lies from 0 to the greatest value moved to the right.
            let toLeft (by: ScalarExpr) (isIn: ScalarExpr option) =
                let few, many = "A negative number is not shifted to the left", $"A number shifted to the left is beyond {SqlTypes.display x.Type}"
                let past = ScalarExpr.Binary(BinaryOp.Gt, x.Expr, moved by greatest false)
                let side = ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Lt, x.Expr, zero), long -1L, ScalarExpr.Conditional(past, long 1L, long 0L))
                let side = match isIn with Some isIn -> ScalarExpr.Conditional(isIn, side, long 0L) | None -> side
                asserted 0L 0L few many side (moved by x.Expr true)
            match n.Expr with
            | _ when SqlTypes.isNull n.Type -> nullOf x.Type
            | ScalarExpr.Literal(LiteralValue.Int32 by) ->
                if by < 0 || by >= width then fail binder nSpan $"{range}, not by {by}" None
                let count = lit (LiteralValue.Int32 by)
                value (if left then toLeft count None else moved count x.Expr false) x.Type
            | _ ->
                let wide = if SqlTypes.classify n.Type = SqlTypeClass.Integer(64, false) then ScalarExprOps.checkedNarrow LogicalTypes.Int64 ScalarExprOps.unguarded n.Expr else whole binder nSpan "The count of a shift" n
                let isIn = ScalarExpr.Binary(BinaryOp.And, ScalarExpr.Binary(BinaryOp.GtEq, wide, long 0L), ScalarExpr.Binary(BinaryOp.Lt, wide, long (int64 width)))
                let by = ScalarExpr.Cast(wide, LogicalTypes.Int32, false)
                let kept = if left then toLeft by (Some isIn) else moved by x.Expr false
                value (asserted 0L (int64 (width - 1)) range range wide kept) x.Type
        | _ -> nullOf LogicalTypes.Null

    /// `round(x, -places)`: to tens, hundreds and so on, halves away from 0, or to the even neighbour (`round_even`).
    let roundedToTens (binder: SqlBinder) (span: SqlSpan) (toEven: bool) (x: SqlValue) (places: int) : SqlValue =
        let zero (t: LogicalType) =
            let none = ScalarExpr.Unary(UnaryOp.IsNull, x.Expr)
            value (ScalarExpr.Cast(ScalarExpr.Conditional(none, lit (LiteralValue.Null LogicalTypes.Int32), lit (LiteralValue.Int32 0)), t, false)) t
        /// By whole numbers of the type `wide`: what is over the last multiple of the step is taken off, and a step put on where it is half of one or more.
        let whole (wide: LogicalType) (number: decimal -> ScalarExpr) =
            let bin (op: BinaryOp) (a: ScalarExpr) (b: ScalarExpr) = ScalarExpr.Binary(op, a, b)
            let step = Seq.fold (fun n _ -> n * 10m) 1m (seq { 1 .. places })
            let v = ScalarExpr.Cast(x.Expr, wide, false)
            let over = bin BinaryOp.Modulo v (number step)
            // (Half a step goes up from an odd multiple alone: one and a half are over the last even one.)
            let isUp (side: decimal) =
                let past = bin (if side > 0m then (if toEven then BinaryOp.Gt else BinaryOp.GtEq) elif toEven then BinaryOp.Lt else BinaryOp.LtEq) over (number (side * step / 2m))
                if toEven then bin BinaryOp.Or past (bin BinaryOp.Eq (bin BinaryOp.Modulo v (number (2m * step))) (number (side * 3m * step / 2m))) else past
            let up = ScalarExpr.Conditional(isUp 1m, number step, ScalarExpr.Conditional(isUp -1m, number -step, number 0m))
            bin BinaryOp.Add (bin BinaryOp.Subtract v over) up
        match SqlTypes.classify x.Type with
        | SqlTypeClass.Null -> nullOf x.Type
        // (Half of 10^20 is beyond every BIGINT, half of 10^11 beyond every INTEGER.)
        | SqlTypeClass.Integer(bits, _) when places > (if bits = 64 then 19 else 10) -> zero x.Type
        | SqlTypeClass.Integer(bits, _) ->
            let wide, number =
                if bits < 64 then LogicalTypes.Int64, (fun (n: decimal) -> lit (LiteralValue.Int64(int64 n)))
                else
                    let t = SqlTypes.decimal (SqlTypes.maxPrecision, 0)
                    t, (fun n -> ScalarExpr.Cast(lit (LiteralValue.Decimal n), t, false))
            value (ScalarExprOps.checkedNarrow x.Type ScalarExprOps.unguarded (whole wide number)) x.Type
        | SqlTypeClass.Decimal(p, s) ->
            let rounded = SqlTypes.decimal (min SqlTypes.maxPrecision (p - s + 1), 0)
            if places > p - s then zero rounded
            elif places + 1 + s > SqlTypes.maxPrecision || places > 28 then
                fail binder span $"Rounding a {SqlTypes.display x.Type} to {places} places before the point takes more than {SqlTypes.maxPrecision} digits" (Some "Cast it to a DECIMAL of fewer digits, or to DOUBLE.")
            else
                let wide = SqlTypes.decimal (SqlTypes.maxPrecision, s)
                value (ScalarExpr.Cast(whole wide (fun n -> ScalarExpr.Cast(lit (LiteralValue.Decimal n), wide, false)), rounded, false)) rounded
        // (No double is as large as half of 10^309.)
        | _ when places > 308 -> zero x.Type
        | _ ->
            let step = lit (LiteralValue.Float64(Double.Parse($"1e{places}", CultureInfo.InvariantCulture)))
            let steps = ScalarExpr.Binary(BinaryOp.Divide, ScalarExpr.Cast(x.Expr, LogicalTypes.Float64, false), step)
            let rounded = ScalarExpr.Function(ScalarFunction.Round(if toEven then RoundMode.HalfToEven else RoundMode.HalfAwayFromZero), [ steps; lit (LiteralValue.Int32 0) ], LogicalTypes.Float64)
            value (ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.Multiply, rounded, step), x.Type, false)) x.Type

    /// Lists of one type one behind another (`a || b`, list_concat): NULL when one of them is.
    let listsConcatenated (binder: SqlBinder) (span: SqlSpan) (lists: (SqlSpan * SqlValue) list) : SqlValue =
        let values, t = unifyAll binder (lists |> List.map fst) "concatenate" (lists |> List.map (snd >> ofAnySize))
        match SqlTypes.classify t with
        | SqlTypeClass.List _ -> value (values |> List.map (fun v -> v.Expr) |> List.reduce (fun a b -> ScalarExpr.Function(ScalarFunction.ListConcat, [ a; b ], t))) t
        | SqlTypeClass.Null -> nullOf LogicalTypes.Null
        | _ -> fail binder span $"Lists are concatenated, not values of type {SqlTypes.display t}" None
