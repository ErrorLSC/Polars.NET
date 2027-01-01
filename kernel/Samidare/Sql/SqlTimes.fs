namespace Kaminari.Samidare.Sql

open System
open System.Globalization
open Kaminari.Samidare.IR
open Kaminari.Sazanami.Text

/// Dates, times, instants and INTERVALs: their fields, truncation, differences, buckets.
module internal SqlTimes =
    open SqlBinding
    open SqlConversions

    /// The fields EXTRACT and date_part() read.
    let dateFields =
        "YEAR, ISOYEAR, QUARTER, MONTH, WEEK, YEARWEEK, DAY, DOY, DOW, ISODOW, HOUR, MINUTE, SECOND, MILLISECOND, MICROSECOND, EPOCH, DECADE, CENTURY, MILLENNIUM"

    /// The nanoseconds of a time of day since midnight, whatever its unit.
    let nanosOfDay (time: ScalarExpr) : ScalarExpr =
        match time with
        | ScalarExpr.Literal(LiteralValue.TimeOnly t) -> lit (LiteralValue.Int64(t.Ticks * TimeSpan.NanosecondsPerTick))
        | _ -> ScalarExpr.Cast(ScalarExpr.Cast(time, LogicalTypes.Time, false), LogicalTypes.Int64, false)

    /// The microseconds of a time of day since midnight, those begun.
    let microsOfDay (time: ScalarExpr) : ScalarExpr =
        match time with
        | ScalarExpr.Literal(LiteralValue.TimeOnly t) -> lit (LiteralValue.Int64(t.Ticks / TimeSpan.TicksPerMicrosecond))
        | _ -> ScalarExpr.Binary(BinaryOp.TruncatedDivide, nanosOfDay time, lit (LiteralValue.Int64 1_000L))

    [<Literal>]
    let NanosPerDay = 86_400_000_000_000L

    /// The fields of a time of day.
    let timeFields = "HOUR, MINUTE, SECOND, MILLISECOND, MICROSECOND, EPOCH"

    /// A field of a time of day, as `datePartOf` has them; EPOCH: the seconds since midnight.
    let timePartOf (binder: SqlBinder) (span: SqlSpan) (what: string) (field: string) (time: ScalarExpr) : SqlValue =
        let nanos = nanosOfDay time
        let ofMinute (nanosEach: int64) =
            let within = ScalarExpr.Binary(BinaryOp.Modulo, nanos, lit (LiteralValue.Int64 60_000_000_000L))
            value (ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.TruncatedDivide, within, lit (LiteralValue.Int64 nanosEach)), LogicalTypes.Int32, false)) LogicalTypes.Int32
        match field with
        | "HOUR" -> value (SqlFunctions.datePart ScalarFunction.DtHour time) LogicalTypes.Int32
        | "MINUTE" -> value (SqlFunctions.datePart ScalarFunction.DtMinute time) LogicalTypes.Int32
        | "SECOND" -> value (SqlFunctions.datePart ScalarFunction.DtSecond time) LogicalTypes.Int32
        | "MILLISECOND" -> ofMinute 1_000_000L
        | "MICROSECOND" -> ofMinute 1_000L
        | "EPOCH" -> value (ScalarExpr.Binary(BinaryOp.Divide, ScalarExpr.Cast(nanos, LogicalTypes.Float64, false), lit (LiteralValue.Float64 1e9))) LogicalTypes.Float64
        | _ -> fail binder span $"{what} does not read {field} of a time of day" (Some $"Fields: {timeFields}.")

    /// A field of a date or a timestamp: `EXTRACT(field FROM v)`, `date_part('field', v)`, `year(v)`. An INTEGER, but
    /// EPOCH, a DOUBLE: the seconds since 1970-01-01 00:00:00, with their fraction.
    /// DOW counts from Sunday, 0; ISODOW from Monday, 1. WEEK is ISO 8601's: weeks start on Monday, and a year's first
    /// week is the one its first Thursday lies in, so a year's first days may be in week 52 or 53 of the year before and
    /// its last ones in week 1 of the next; ISOYEAR is the year that week belongs to, YEARWEEK both (202501).
    /// MILLISECOND and MICROSECOND count from the start of the minute, the seconds included (56789 at 13:45:56.789).
    let datePartOf (binder: SqlBinder) (span: SqlSpan) (operandSpan: SqlSpan) (what: string) (field: string) (v: SqlValue) : SqlValue =
        // (An instant's days and hours are those the query's clocks show; the seconds since 1970 are the same anywhere.)
        let v = if field = "EPOCH" then utcClock v else local binder v
        let kind = SqlTypes.classify v.Type
        match kind with
        | SqlTypeClass.Interval when field = "EPOCH" ->
            value (ScalarExpr.Binary(BinaryOp.Divide, ScalarExpr.Cast(ScalarExpr.Cast(v.Expr, LogicalTypes.Int64, false), LogicalTypes.Float64, false), lit (LiteralValue.Float64 1_000_000.0))) LogicalTypes.Float64
        | SqlTypeClass.Time -> timePartOf binder span what field v.Expr
        | SqlTypeClass.Interval -> fail binder operandSpan $"{what} reads EPOCH, the seconds, of an interval, not {field}" (Some "Divide those: EXTRACT(EPOCH FROM b - a) / 3600.")
        | SqlTypeClass.Date
        | SqlTypeClass.Timestamp
        | SqlTypeClass.Null ->
            // (The engine counts a part in 8 or 16 bits, which `month * 100` leaves: each is made an INTEGER.)
            let part (f: ScalarFunction) = SqlFunctions.datePart f v.Expr
            // A date's time is midnight.
            let timePart (f: ScalarFunction) =
                if kind = SqlTypeClass.Date then SqlFunctions.datePart f (ScalarExpr.Cast(v.Expr, LogicalTypes.Datetime, false)) else part f
            let int32 (n: int) = lit (LiteralValue.Int32 n)
            let int64 (n: int64) = lit (LiteralValue.Int64 n)
            let bin (op: BinaryOp) (a: ScalarExpr) (b: ScalarExpr) = ScalarExpr.Binary(op, a, b)
            /// The microseconds since 1970-01-01 00:00:00.
            let micros = ScalarExpr.Cast(ScalarExpr.Cast(v.Expr, LogicalTypes.Datetime, false), LogicalTypes.Int64, false)
            /// The microseconds since the minute's start (also of the instants before 1970).
            let inMinute = bin BinaryOp.Subtract micros (bin BinaryOp.Multiply (bin BinaryOp.FloorDivide micros (int64 60_000_000L)) (int64 60_000_000L))
            let day = if kind = SqlTypeClass.Timestamp then ScalarExpr.Function(ScalarFunction.DtDate, [ v.Expr ], LogicalTypes.Date) else v.Expr
            /// The Thursday of the date's week (Monday to Sunday): the ISO week is counted in its year.
            let thursday = SqlFunctions.dateOfDays (bin BinaryOp.Add (bin BinaryOp.Subtract (SqlFunctions.daysOf day) (part ScalarFunction.DtWeekday)) (int32 4))
            let isoYear = SqlFunctions.datePart ScalarFunction.DtYear thursday
            let isoWeek = bin BinaryOp.Add (bin BinaryOp.TruncatedDivide (bin BinaryOp.Subtract (SqlFunctions.datePart ScalarFunction.DtOrdinalDay thursday) (int32 1)) (int32 7)) (int32 1)
            /// The years in spans of `n`: the first one the years 1 to n, the one before it (-1: there is no span 0) the
            /// years down to 1 - n.
            let spanOf (n: int) =
                let year = part ScalarFunction.DtYear
                ScalarExpr.Conditional(bin BinaryOp.Gt year (int32 0),
                    bin BinaryOp.TruncatedDivide (bin BinaryOp.Add year (int32 (n - 1))) (int32 n),
                    bin BinaryOp.Subtract (bin BinaryOp.TruncatedDivide year (int32 n)) (int32 1))
            match field with
            | "EPOCH" ->
                let seconds =
                    if kind = SqlTypeClass.Date then
                        bin BinaryOp.Multiply (ScalarExpr.Cast(SqlFunctions.daysOf v.Expr, LogicalTypes.Float64, false)) (lit (LiteralValue.Float64 86_400.0))
                    else bin BinaryOp.Divide (ScalarExpr.Cast(micros, LogicalTypes.Float64, false)) (lit (LiteralValue.Float64 1_000_000.0))
                if kind = SqlTypeClass.Null then nullOf LogicalTypes.Float64 else value seconds LogicalTypes.Float64
            | _ ->
                let e =
                    match field with
                    | "YEAR" -> part ScalarFunction.DtYear
                    | "MONTH" -> part ScalarFunction.DtMonth
                    | "DAY" -> part ScalarFunction.DtDay
                    | "HOUR" -> timePart ScalarFunction.DtHour
                    | "MINUTE" -> timePart ScalarFunction.DtMinute
                    | "SECOND" -> timePart ScalarFunction.DtSecond
                    | "MILLISECOND" -> ScalarExpr.Cast(bin BinaryOp.TruncatedDivide inMinute (int64 1_000L), LogicalTypes.Int32, false)
                    | "MICROSECOND" -> ScalarExpr.Cast(inMinute, LogicalTypes.Int32, false)
                    | "DOY"
                    | "DAYOFYEAR" -> part ScalarFunction.DtOrdinalDay
                    | "QUARTER" -> bin BinaryOp.TruncatedDivide (bin BinaryOp.Add (part ScalarFunction.DtMonth) (int32 2)) (int32 3)
                    | "DOW"
                    | "DAYOFWEEK" -> bin BinaryOp.Modulo (part ScalarFunction.DtWeekday) (int32 7)
                    | "ISODOW" -> part ScalarFunction.DtWeekday
                    | "WEEK"
                    | "WEEKOFYEAR" -> isoWeek
                    | "ISOYEAR" -> isoYear
                    // (Below year 1 the week is counted away from zero, as the year is.)
                    | "YEARWEEK" ->
                        let hundreds = bin BinaryOp.Multiply isoYear (int32 100)
                        ScalarExpr.Conditional(bin BinaryOp.Gt isoYear (int32 0), bin BinaryOp.Add hundreds isoWeek, bin BinaryOp.Subtract hundreds isoWeek)
                    | "DECADE" -> bin BinaryOp.TruncatedDivide (part ScalarFunction.DtYear) (int32 10)
                    | "CENTURY" -> spanOf 100
                    | "MILLENNIUM" -> spanOf 1000
                    | _ -> fail binder span $"{what} does not read {field}" (Some $"Fields: {dateFields}.")
                if kind = SqlTypeClass.Null then nullOf LogicalTypes.Int32 else value e LogicalTypes.Int32
        | _ -> fail binder operandSpan $"{what} needs a date, a time or a timestamp, not {SqlTypes.display v.Type}" None

    /// The time zone a text names.
    let zoneNamed (binder: SqlBinder) (span: SqlSpan) (v: SqlValue) : string =
        match v.Expr with
        | ScalarExpr.Literal(LiteralValue.String zone) when not (isNull (TimeZoneOffsets.For zone)) -> zone
        | ScalarExpr.Literal(LiteralValue.String zone) -> fail binder span $"'{zone}' is no known time zone" (Some "Zones have names of the IANA database, as 'Asia/Tokyo', or are UTC or a fixed offset, as '+09:00'.")
        | _ -> fail binder span "A time zone is a text written in the query, or a parameter" None

    /// What the clock of the query says as it is run: an instant, or a day, a timestamp or a time of day of the query's time zone.
    let clock (binder: SqlBinder) (name: string) : SqlValue =
        let now = value (ScalarExpr.Function(ScalarFunction.Now, [], LogicalTypes.DatetimeUtc)) LogicalTypes.DatetimeUtc
        let shown = local binder now
        match name with
        | "today"
        | "current_date" -> value (ScalarExpr.Function(ScalarFunction.DtDate, [ shown.Expr ], LogicalTypes.Date)) LogicalTypes.Date
        | "localtimestamp" -> shown
        | "localtime"
        | "current_time" -> value (ScalarExpr.Function(ScalarFunction.DtTime, [ shown.Expr ], LogicalTypes.Time)) LogicalTypes.Time
        | _ -> now

    /// Whether a name is one of the clock's that stand without parentheses.
    let isClock (name: SqlName) =
        match name with
        | [ { Quoted = false; Text = text } ] ->
            match text.ToLowerInvariant() with
            | "current_date" | "current_timestamp" | "current_time" | "localtimestamp" | "localtime" -> true
            | _ -> false
        | _ -> false

    /// The English name of the day of the week or of the month a part counts from 1 (Monday, January).
    let nameOf (names: string list) (part: ScalarExpr) : ScalarExpr =
        List.foldBack
            (fun (number: int, name: string) (otherwise: ScalarExpr) ->
                ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Eq, part, lit (LiteralValue.Int32 number)), lit (LiteralValue.String name), otherwise))
            (names |> List.mapi (fun i name -> i + 1, name))
            (lit (LiteralValue.Null LogicalTypes.String))

    /// The ticks of a second in a timestamp type.
    let ticksPerSecond (t: LogicalType) : int64 =
        match t with
        | LogicalType.Arrow(:? Apache.Arrow.Types.TimestampType as ts) -> Kaminari.Sazanami.Arrow.TypeSystem.ArrowTypes.UnitsPerSecond ts.Unit
        | _ -> 1_000_000L

    let dateOf (v: SqlValue) : ScalarExpr =
        match SqlTypes.classify v.Type with
        | SqlTypeClass.Timestamp -> ScalarExpr.Function(ScalarFunction.DtDate, [ v.Expr ], LogicalTypes.Date)
        | SqlTypeClass.Null -> lit (LiteralValue.Null LogicalTypes.Date)
        | _ -> v.Expr

    /// `date_trunc('unit', v)`: the start of the unit v lies in. A date stays a date down to DAY and is a timestamp (its
    /// midnight) for the units of a day's time; a timestamp keeps its type.
    let dateTrunc (binder: SqlBinder) (unitSpan: SqlSpan) (operandSpan: SqlSpan) (unit: string) (v: SqlValue) : SqlValue =
        let refuseUnit () = fail binder unitSpan $"'{unit}' is not a unit of date_trunc()" (Some "Units: YEAR, QUARTER, MONTH, WEEK, DAY, HOUR, MINUTE, SECOND, MILLISECOND, MICROSECOND.")
        let seconds =
            match unit with
            | "DAY" -> Some 86_400_000_000L
            | "HOUR" -> Some 3_600_000_000L
            | "MINUTE" -> Some 60_000_000L
            | "SECOND" -> Some 1_000_000L
            | "MILLISECOND" -> Some 1_000L
            | "MICROSECOND" -> Some 1L
            | _ -> None
        match SqlTypes.classify v.Type, SqlFunctions.truncateDate unit (dateOf (local binder v)), seconds with
        // The start of a day, a month ... is an instant of the clocks' own; a shorter unit's is as far behind the instant as the clocks have gone since: an hour they
        // show twice begins twice.
        | SqlTypeClass.Instant, None, None -> refuseUnit ()
        | SqlTypeClass.Instant, Some truncated, _ -> value (fromZone binder.Zone LogicalTypes.Date truncated) LogicalTypes.DatetimeUtc
        | SqlTypeClass.Instant, None, Some _ when unit = "DAY" -> value (fromZone binder.Zone LogicalTypes.Date (dateOf (local binder v))) LogicalTypes.DatetimeUtc
        | SqlTypeClass.Instant, None, Some micros ->
            let count (v: SqlValue) = ScalarExpr.Cast(v.Expr, LogicalTypes.Int64, false)
            let shown = count (local binder v)
            let since = ScalarExpr.Binary(BinaryOp.Subtract, shown, ScalarExpr.Binary(BinaryOp.Multiply, ScalarExpr.Binary(BinaryOp.FloorDivide, shown, lit (LiteralValue.Int64 micros)), lit (LiteralValue.Int64 micros)))
            if micros = 1L then v else value (ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.Subtract, count (utcClock v), since), LogicalTypes.DatetimeUtc, false)) LogicalTypes.DatetimeUtc
        | SqlTypeClass.Null, None, None -> refuseUnit ()
        | SqlTypeClass.Null, _, _ -> nullOf LogicalTypes.Date
        | SqlTypeClass.Date, Some truncated, _ -> value truncated LogicalTypes.Date
        | SqlTypeClass.Date, None, Some _ when unit = "DAY" -> v
        | SqlTypeClass.Date, None, Some _ -> value (ScalarExpr.Cast(v.Expr, LogicalTypes.Datetime, false)) LogicalTypes.Datetime
        | SqlTypeClass.Timestamp, Some truncated, _ -> value (ScalarExpr.Cast(truncated, v.Type, false)) v.Type
        | SqlTypeClass.Timestamp, None, Some micros ->
            // Whole units since 1970-01-01, counted down for the instants before it.
            let perSecond = ticksPerSecond v.Type
            let ticks = if perSecond >= 1_000_000L then micros * (perSecond / 1_000_000L) else micros / (1_000_000L / perSecond)
            if ticks <= 1L then v
            else
                let count = ScalarExpr.Binary(BinaryOp.FloorDivide, ScalarExpr.Cast(v.Expr, LogicalTypes.Int64, false), lit (LiteralValue.Int64 ticks))
                value (ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.Multiply, count, lit (LiteralValue.Int64 ticks)), v.Type, false)) v.Type
        | (SqlTypeClass.Date | SqlTypeClass.Timestamp), None, None -> refuseUnit ()
        | _ -> fail binder operandSpan $"date_trunc() takes a date or a timestamp, not {SqlTypes.display v.Type}" None

    /// `date_diff('unit', a, b)`: the unit's boundaries between a and b (b's count less a's), a BIGINT: the days between
    /// two dates, 1 YEAR from December 31 to January 1. WEEK is the whole weeks of seven days between the two days.
    /// `date_sub('unit', a, b)`: the units that have passed whole from a to b, below 0 where b is the earlier. A month is full on the day a has, or on the last of
    /// a month that has no such day.
    let dateDiff (binder: SqlBinder) (name: string) (unitSpan: SqlSpan) (spans: SqlSpan list) (unit: string) (a: SqlValue) (b: SqlValue) : SqlValue =
        // Hours and shorter ones between two instants are those that passed, begun where the clocks begin one (at half past, UTC's, in India); days and longer ones are the clocks'.
        let asked = [ a; b ]
        let isPassed = name = "date_sub"
        let a, b =
            let isInstant (v: SqlValue) = SqlTypes.classify v.Type = SqlTypeClass.Instant
            match unit with
            | "HOUR" | "MINUTE" | "SECOND" when isInstant a || isInstant b ->
                let known (v: SqlValue) = match SqlTypes.classify v.Type with SqlTypeClass.Date | SqlTypeClass.Timestamp -> value (fromZone binder.Zone v.Type v.Expr) LogicalTypes.DatetimeUtc | _ -> v
                let passed (v: SqlValue) =
                    let count (v: SqlValue) = ScalarExpr.Cast(v.Expr, LogicalTypes.Int64, false)
                    let utc, shown = utcClock v, local binder v
                    if utc = shown || SqlTypes.isNull v.Type || unit = "SECOND" || isPassed then utc
                    else
                        let perUnit = lit (LiteralValue.Int64(if unit = "HOUR" then 3_600_000_000L else 60_000_000L))
                        let since = ScalarExpr.Binary(BinaryOp.Modulo, ScalarExpr.Binary(BinaryOp.Subtract, count shown, count utc), perUnit)
                        value (ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.Add, count utc, since), LogicalTypes.Datetime, false)) LogicalTypes.Datetime
                passed (known a), passed (known b)
            | _ -> local binder a, local binder b
        List.iter2
            (fun (v: SqlValue) (vSpan: SqlSpan) ->
                match SqlTypes.classify v.Type with
                | SqlTypeClass.Date
                | SqlTypeClass.Timestamp
                | SqlTypeClass.Instant
                | SqlTypeClass.Null -> ()
                | SqlTypeClass.Time when (match unit with "HOUR" | "MINUTE" | "SECOND" -> true | _ -> false) ->
                    let isTime (t: LogicalType) = (match SqlTypes.classify t with SqlTypeClass.Time | SqlTypeClass.Null -> true | _ -> false)
                    if not (isTime a.Type && isTime b.Type) then fail binder vSpan $"{name}() counts between two times of day, or between two dates or timestamps" None
                | SqlTypeClass.Time -> fail binder unitSpan $"{name}() counts no {unit} between times of day" (Some "Units: HOUR, MINUTE, SECOND.")
                | _ -> fail binder vSpan $"{name}() takes dates or timestamps, not {SqlTypes.display v.Type}" None)
            asked
            spans
        let int64 (n: int64) = lit (LiteralValue.Int64 n)
        let wide (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.Int64, false)
        let sub (count: SqlValue -> ScalarExpr) = ScalarExpr.Binary(BinaryOp.Subtract, count b, count a)
        let part (f: ScalarFunction) (v: SqlValue) = wide (SqlFunctions.datePart f (dateOf v))
        let days (v: SqlValue) = wide (SqlFunctions.daysOf (dateOf v))
        let every (micros: int64) (v: SqlValue) =
            let count = if SqlTypes.classify v.Type = SqlTypeClass.Time then microsOfDay v.Expr else wide (ScalarExpr.Cast(v.Expr, LogicalTypes.Datetime, false))
            ScalarExpr.Binary(BinaryOp.FloorDivide, count, int64 micros)
        let years (perYear: int64) (within: SqlValue -> ScalarExpr) (v: SqlValue) =
            ScalarExpr.Binary(BinaryOp.Add, ScalarExpr.Binary(BinaryOp.Multiply, part ScalarFunction.DtYear v, int64 perYear), within v)
        let month (v: SqlValue) = part ScalarFunction.DtMonth v
        /// Whole months from a to b: those the calendar counts, less one that is not full.
        let monthsPassed () =
            let bin (op: BinaryOp) (x: ScalarExpr) (y: ScalarExpr) = ScalarExpr.Binary(op, x, y)
            let least (x: ScalarExpr) (y: ScalarExpr) = ScalarExpr.Conditional(bin BinaryOp.LtEq x y, x, y)
            let day (v: SqlValue) = part ScalarFunction.DtDay v
            let count = years 12L month
            let isDate = SqlTypes.classify a.Type = SqlTypeClass.Date && SqlTypes.classify b.Type = SqlTypeClass.Date
            let perDay = int64 86_400_000_000L
            /// The place in its month, a day of `day`.
            let place (v: SqlValue) (day: ScalarExpr) =
                if isDate then day
                else
                    let micros = wide (ScalarExpr.Cast(v.Expr, LogicalTypes.Datetime, false))
                    bin BinaryOp.Add (bin BinaryOp.Multiply day perDay) (bin BinaryOp.Subtract micros (bin BinaryOp.Multiply (bin BinaryOp.FloorDivide micros perDay) perDay))
            let lastDay (v: SqlValue) =
                let start = (SqlFunctions.truncateDate "MONTH" (dateOf v)).Value
                let next = ScalarExpr.Function(ScalarFunction.DtOffsetMonths, [ start; lit (LiteralValue.Int32 1) ], LogicalTypes.Date)
                bin BinaryOp.Subtract (wide (SqlFunctions.daysOf next)) (wide (SqlFunctions.daysOf start))
            /// The months from the earlier to the later one.
            let between (first: SqlValue) (last: SqlValue) =
                let isFull = bin BinaryOp.GtEq (place last (day last)) (place first (least (day first) (lastDay last)))
                bin BinaryOp.Subtract (bin BinaryOp.Subtract (count last) (count first)) (ScalarExpr.Conditional(isFull, int64 0L, int64 1L))
            let instant (v: SqlValue) = if isDate then v.Expr else ScalarExpr.Cast(v.Expr, LogicalTypes.Datetime, false)
            ScalarExpr.Conditional(bin BinaryOp.LtEq (instant a) (instant b), between a b, bin BinaryOp.Subtract (int64 0L) (between b a))
        /// Whole units of a fixed length from a to b.
        let passed (micros: int64) =
            let count (v: SqlValue) = if SqlTypes.classify v.Type = SqlTypeClass.Time then microsOfDay v.Expr else wide (ScalarExpr.Cast(v.Expr, LogicalTypes.Datetime, false))
            ScalarExpr.Binary(BinaryOp.TruncatedDivide, sub count, int64 micros)
        let e =
            match unit with
            | "MONTH" when isPassed -> monthsPassed ()
            | "QUARTER" when isPassed -> ScalarExpr.Binary(BinaryOp.TruncatedDivide, monthsPassed (), int64 3L)
            | "YEAR" when isPassed -> ScalarExpr.Binary(BinaryOp.TruncatedDivide, monthsPassed (), int64 12L)
            | "WEEK" when isPassed -> passed 604_800_000_000L
            | "DAY" when isPassed -> passed 86_400_000_000L
            | "HOUR" when isPassed -> passed 3_600_000_000L
            | "MINUTE" when isPassed -> passed 60_000_000L
            | "SECOND" when isPassed -> passed 1_000_000L
            | "DAY" -> sub days
            // Whole weeks of seven days between the two days (a week has no boundary every calendar agrees on).
            | "WEEK" -> ScalarExpr.Binary(BinaryOp.TruncatedDivide, sub days, int64 7L)
            | "MONTH" -> sub (years 12L month)
            | "QUARTER" -> sub (years 4L (fun v -> ScalarExpr.Binary(BinaryOp.TruncatedDivide, ScalarExpr.Binary(BinaryOp.Subtract, month v, int64 1L), int64 3L)))
            | "YEAR" -> sub (part ScalarFunction.DtYear)
            | "HOUR" -> sub (every 3_600_000_000L)
            | "MINUTE" -> sub (every 60_000_000L)
            | "SECOND" -> sub (every 1_000_000L)
            | _ -> fail binder unitSpan $"'{unit}' is not a unit of {name}()" (Some "Units: YEAR, QUARTER, MONTH, WEEK, DAY, HOUR, MINUTE, SECOND.")
        value e LogicalTypes.Int64

    /// The position of the first `sub` in a text, counted in characters from 1; 0 where it has none.
    let positionOf (s: ScalarExpr) (sub: ScalarExpr) : SqlValue =
        value (ScalarExpr.Function(ScalarFunction.StrPosition, [ s; sub ], LogicalTypes.Int64)) LogicalTypes.Int64

    /// The type an interval of months stands as until it is added to a date (it is never a value of its own).
    let monthsType = LogicalTypes.Duration

    /// An interval of calendar months, and of a length of time behind them where it has one (`1 month 2 days`).
    let calendarInterval (months: int) (time: TimeSpan) : SqlValue =
        let time = if time = TimeSpan.Zero then [] else [ lit (LiteralValue.TimeSpan time) ]
        value (ScalarExpr.Function(ScalarFunction.DtOffsetMonths, lit (LiteralValue.Int32 months) :: time, monthsType)) monthsType

    let (|CalendarInterval|_|) (e: ScalarExpr) : (int * TimeSpan) option =
        match e with
        | ScalarExpr.Function(ScalarFunction.DtOffsetMonths, [ ScalarExpr.Literal(LiteralValue.Int32 months) ], _) -> Some(months, TimeSpan.Zero)
        | ScalarExpr.Function(ScalarFunction.DtOffsetMonths, [ ScalarExpr.Literal(LiteralValue.Int32 months); ScalarExpr.Literal(LiteralValue.TimeSpan time) ], t) when t = monthsType -> Some(months, time)
        | _ -> None

    /// The date (or NULL) that a date and intervals written out come to; None for another value, and for one outside the calendar.
    /// An interval as it is written.
    [<Struct>]
    type WrittenInterval =
        { Months: int64
          /// The whole days.
          Days: int64
          /// What is left of less than a day, and the hours and what is shorter.
          Time: TimeSpan
          /// Whether months, quarters or years are named, be it 0 of them.
          IsOfMonths: bool }

    /// The number of units an interval is written with: `5 DAY`, `1 month 2 days 3 hours`.
    let readInterval (binder: SqlBinder) (span: SqlSpan) (text: string) (unit: string) : WrittenInterval =
        let isPartOfNumber (c: char) = Char.IsAsciiDigit c || c = '.' || c = '-' || c = '+'
        let rec parts (from: int) (found: (string * string) list) =
            let next (from: int) (is: char -> bool) =
                let mutable at = from
                while at < text.Length && is text.[at] do at <- at + 1
                at
            let start = next from Char.IsWhiteSpace
            if start = text.Length then List.rev found
            else
                let behind = next start isPartOfNumber
                let word = next behind Char.IsWhiteSpace
                let stop = next word Char.IsLetter
                if behind = start || stop = word then fail binder span $"'{text}' is no interval" (Some "A number and a unit, once or more: INTERVAL '1 day 2 hours'.")
                parts stop ((text.Substring(start, behind - start), text.Substring(word, stop - word).ToUpperInvariant()) :: found)
        let given = if unit = "" then parts 0 [] else [ text.Trim(), unit ]
        let struct (months, days, time) =
            (struct (0L, 0L, 0m), given)
            ||> List.fold (fun (struct (months, days, time)) (number, unit) ->
                let written = $"{number} {unit.ToLowerInvariant()}"
                let n =
                    match Decimal.TryParse(number, NumberStyles.AllowLeadingSign ||| NumberStyles.AllowDecimalPoint, CultureInfo.InvariantCulture) with
                    | true, n -> n
                    | _ -> fail binder span $"'{number}' is not a number of {unit.ToLowerInvariant().TrimEnd 's'}s" None
                // (No date is as far from another as this: the calendar has under four million days.)
                let checkLength (micros: decimal) = if abs n > 864_000_000_000_000_000m / micros then fail binder span $"An interval of {written} is longer than the calendar" None
                let ofTime (micros: decimal) =
                    checkLength micros
                    struct (months, days, time + n * micros)
                let ofDays (each: decimal) =
                    checkLength (each * 86_400_000_000m)
                    let all = n * each
                    let whole = Decimal.Truncate all
                    struct (months, days + int64 whole, time + (all - whole) * 86_400_000_000m)
                let ofMonths (each: int64) =
                    if n <> Decimal.Truncate n then fail binder span $"'{number}' is not a whole number of {unit.ToLowerInvariant().TrimEnd 's'}s" None
                    if abs n > 10_000_000m then fail binder span $"An interval of {written} is longer than the calendar" None
                    struct (months + int64 n * each, days, time)
                match unit.TrimEnd 'S' with
                | "MICROSECOND" -> ofTime 1m
                | "MILLISECOND" -> ofTime 1_000m
                | "SECOND" -> ofTime 1_000_000m
                | "MINUTE" -> ofTime 60_000_000m
                | "HOUR" -> ofTime 3_600_000_000m
                | "DAY" -> ofDays 1m
                | "WEEK" -> ofDays 7m
                | "MONTH" -> ofMonths 1L
                | "QUARTER" -> ofMonths 3L
                | "YEAR" -> ofMonths 12L
                | _ -> fail binder span $"INTERVAL ... {unit} is not supported" (Some "Units: YEAR, QUARTER, MONTH, WEEK, DAY, HOUR, MINUTE, SECOND, MILLISECOND, MICROSECOND."))
        if abs months > 120_000_000L then fail binder span $"An interval of {text} is longer than the calendar" None
        { Months = months
          Days = days
          Time = TimeSpan.FromTicks(int64 (Decimal.Round time) * TimeSpan.TicksPerMicrosecond)
          IsOfMonths = given |> List.exists (fun (_, unit) -> unit.StartsWith "MONTH" || unit.StartsWith "QUARTER" || unit.StartsWith "YEAR") }

    /// An interval as a value: a length of time, its days of 24 hours, or a whole number of calendar months and perhaps a length of time behind them, added to a date
    /// or a timestamp only (see `arithmetic`).
    let intervalOf (binder: SqlBinder) (span: SqlSpan) (text: string) (unit: string) : SqlValue =
        let written = readInterval binder span text unit
        let time = TimeSpan.FromTicks(written.Days * TimeSpan.TicksPerDay + written.Time.Ticks)
        if written.IsOfMonths then calendarInterval (int written.Months) time else value (lit (LiteralValue.TimeSpan time)) LogicalTypes.Duration

    /// The width of the buckets of `time_bucket`: a length of time in microseconds, or calendar months.
    [<Struct>]
    type BucketWidth =
        | Micros of micros: int64
        | Months of months: int

    /// The time a date or a timestamp written out is; None for another expression.
    let timeWritten (e: ScalarExpr) : DateTime option =
        match KnownTimes.tryFold e |> Option.defaultValue e with
        | ScalarExpr.Literal(LiteralValue.DateTime t)
        | ScalarExpr.Cast(ScalarExpr.Literal(LiteralValue.DateTime t), _, _) -> Some t
        | ScalarExpr.Literal(LiteralValue.Date d)
        | ScalarExpr.Cast(ScalarExpr.Literal(LiteralValue.Date d), _, _) -> Some(d.ToDateTime TimeOnly.MinValue)
        | _ -> None

    /// `time_bucket(width, at [, origin | offset | zone])`: the start of the bucket `at` lies in, of buckets of one width from an origin on, both ways. Days, weeks and shorter
    /// ones count from Monday 2000-01-03, months and longer ones from 2000-01-01, as DuckDB's do; an offset moves that origin. A date stays a date where everything is
    /// whole days. The buckets of an instant are those the clocks of the query's zone show, not UTC's (DuckDB's): a day begins at midnight there. In an hour the clocks show
    /// twice a bucket of up to an hour is there twice; a longer one is one, and as much longer.
    let timeBucket (binder: SqlBinder) (name: string) (spans: SqlSpan list) (args: SqlValue list) : SqlValue =
        let at, atSpan = args.[1], spans.[1]
        let micros (t: TimeSpan) = t.Ticks / TimeSpan.TicksPerMicrosecond
        let perDay = 86_400_000_000L
        let i64 (n: int64) = lit (LiteralValue.Int64 n)
        let bin (op: BinaryOp) (a: ScalarExpr) (b: ScalarExpr) = ScalarExpr.Binary(op, a, b)
        let floorMod (a: int64) (b: int64) = ((a % b) + b) % b
        let interval (v: SqlValue) (span: SqlSpan) = match v.Expr with ScalarExpr.Literal(LiteralValue.String text) -> intervalOf binder span text "" | _ -> v
        let width =
            let given = interval args.[0] spans.[0]
            let positive (width: BucketWidth) (isPositive: bool) =
                if isPositive then Some width else fail binder spans.[0] $"The width of the buckets of {name}() is longer than nothing" None
            match given.Expr with
            | _ when SqlTypes.isNull given.Type -> None
            | CalendarInterval(_, time) when time <> TimeSpan.Zero -> fail binder spans.[0] $"Buckets of {name}() are of months or of days, not of both" (Some "A month has no one number of days. An offset may have both: time_bucket(INTERVAL '1 month', ts, INTERVAL '1 month 2 days').")
            | CalendarInterval(months, _) -> positive (Months months) (months > 0)
            | ScalarExpr.Literal(LiteralValue.TimeSpan time) -> positive (Micros(micros time)) (micros time > 0L)
            | _ -> fail binder spans.[0] $"The width of the buckets of {name}() is an interval written in the query, or a parameter" (Some "time_bucket(INTERVAL '15 minutes', ts).")
        let kind = SqlTypes.classify at.Type
        match kind with
        | SqlTypeClass.Date | SqlTypeClass.Timestamp | SqlTypeClass.Instant | SqlTypeClass.Null -> ()
        | _ -> fail binder atSpan $"{name}() takes a date or a timestamp, not {SqlTypes.display at.Type}" (if kind = SqlTypeClass.String then Some "Cast it: x::TIMESTAMP." else None)
        // What the buckets begin from: a time the clocks show (known, or worked out for each row), or the months and the length of time the usual origin is moved by.
        let zone, origin, movedBy, isNull =
            match List.tryItem 2 args with
            | None -> binder.Zone, None, (0, TimeSpan.Zero), false
            | Some third ->
                match SqlTypes.classify third.Type, third.Expr with
                | SqlTypeClass.Null, _ -> binder.Zone, None, (0, TimeSpan.Zero), true
                | _, CalendarInterval moved -> binder.Zone, None, moved, false
                | _, ScalarExpr.Literal(LiteralValue.TimeSpan time) -> binder.Zone, None, (0, time), false
                | (SqlTypeClass.Date | SqlTypeClass.Timestamp | SqlTypeClass.Instant), _ -> binder.Zone, Some(local binder third), (0, TimeSpan.Zero), false
                | SqlTypeClass.String, _ when kind = SqlTypeClass.Instant -> zoneNamed binder spans.[2] third, None, (0, TimeSpan.Zero), false
                | _ ->
                    fail binder spans.[2] $"The third argument of {name}() is the origin the buckets begin from, a date or a timestamp, or an offset, an interval written in the query"
                        (Some "time_bucket(INTERVAL '1 week', ts, TIMESTAMP '2024-01-07 00:00:00'), or time_bucket(INTERVAL '1 day', ts, INTERVAL '6 hours').")
        let binder = { binder with Zone = zone }
        let known = origin |> Option.bind (fun o -> timeWritten o.Expr)
        let staysDate (width: BucketWidth) =
            kind = SqlTypeClass.Date
            && (match width with Micros w -> w % perDay = 0L | Months _ -> true)
            && (match origin with Some o -> SqlTypes.classify o.Type = SqlTypeClass.Date | None -> (snd movedBy).Ticks % TimeSpan.TicksPerDay = 0L)
        /// The start of the bucket a time of type `t` lies in, and its type: that of the time where that holds it.
        let start (width: BucketWidth) (time: ScalarExpr) (t: LogicalType) : ScalarExpr * LogicalType =
            let isDate = SqlTypes.classify t = SqlTypeClass.Date
            match width with
            | Micros w ->
                if fst movedBy <> 0 then fail binder spans.[2] $"Buckets of days or shorter ones are not moved by months" (Some "Say the origin: time_bucket(INTERVAL '1 week', ts, DATE '2024-02-05').")
                // (Of an origin known, how far behind the start of a bucket of the days since 1970 one begins.)
                let from =
                    match origin, known with
                    | Some o, None -> Choice2Of2 o
                    | _ -> Choice1Of2(floorMod (micros ((defaultArg known (DateTime(2000, 1, 3) + snd movedBy)) - DateTime.UnixEpoch)) w)
                let bucket (count: ScalarExpr) (w: ScalarExpr) (from: ScalarExpr option) =
                    match from with
                    | None -> bin BinaryOp.Multiply (bin BinaryOp.FloorDivide count w) w
                    | Some from -> bin BinaryOp.Add (bin BinaryOp.Multiply (bin BinaryOp.FloorDivide (bin BinaryOp.Subtract count from) w) w) from
                match from, timeWritten time with
                // Known before a row is read: a filter by it is one by a literal. (Not where the bucket may begin before year 1.)
                | Choice1Of2 from, Some at when micros (at - DateTime.MinValue) >= w ->
                    let count = micros (at - DateTime.MinValue) - micros (DateTime.UnixEpoch - DateTime.MinValue)
                    let made = DateTime.UnixEpoch.AddTicks((count - floorMod (count - from) w) * TimeSpan.TicksPerMicrosecond)
                    if isDate then lit (LiteralValue.Date(DateOnly.FromDateTime made)), t else lit (LiteralValue.DateTime made), LogicalTypes.Datetime
                | _ when isDate ->
                    let days (e: ScalarExpr) = ScalarExpr.Cast(SqlFunctions.daysOf e, LogicalTypes.Int64, false)
                    let from = match from with Choice1Of2 0L -> None | Choice1Of2 from -> Some(i64 (from / perDay)) | Choice2Of2 o -> Some(days o.Expr)
                    if w = perDay then time, t
                    else SqlFunctions.dateOfDays (ScalarExpr.Cast(bucket (days time) (i64 (w / perDay)) from, LogicalTypes.Int32, false)), t
                | _ ->
                    // In the units the time is stored in; where those are too coarse for the buckets, in microseconds.
                    let perSecond = if SqlTypes.classify t = SqlTypeClass.Date then 0L else ticksPerSecond t
                    let coarser = if perSecond > 0L then 1_000_000L / perSecond else 1L
                    let holds = perSecond > 0L && (perSecond >= 1_000_000L || w % coarser = 0L && (match from with Choice1Of2 from -> from % coarser = 0L | _ -> false))
                    let t = if holds then t else LogicalTypes.Datetime
                    let units (n: int64) = if holds && perSecond > 1_000_000L then n * (perSecond / 1_000_000L) elif holds then n / coarser else n
                    let count (e: ScalarExpr) = ScalarExpr.Cast(ScalarExpr.Cast(e, t, false), LogicalTypes.Int64, false)
                    let from = match from with Choice1Of2 0L -> None | Choice1Of2 from -> Some(i64 (units from)) | Choice2Of2 o -> Some(count o.Expr)
                    ScalarExpr.Cast(bucket (count time) (i64 (units w)) from, t, false), t
            | Months w ->
                let monthOf (year: int) (month: int) = (year - 2000) * 12 + month - 1
                let from, by =
                    match origin, known with
                    | None, _ -> fst movedBy, snd movedBy
                    | Some _, Some o when o.Day = 1 && o.TimeOfDay = TimeSpan.Zero -> monthOf o.Year o.Month, TimeSpan.Zero
                    | Some _, Some _ -> fail binder spans.[2] $"Buckets of months begin from the first day of one" (Some "To begin them on another day give an offset: time_bucket(INTERVAL '1 month', ts, INTERVAL '14 days').")
                    | Some _, None -> fail binder spans.[2] $"The origin of buckets of months is a date written in the query, or a parameter" None
                let from = int (floorMod (int64 from) (int64 w))
                let moved (e: ScalarExpr) (t: LogicalType) (by: TimeSpan) =
                    if by = TimeSpan.Zero then e
                    else
                        let made = ScalarExpr.Function(ScalarFunction.DtOffsetBy, [ e; lit (LiteralValue.TimeSpan by) ], t)
                        KnownTimes.tryFold made |> Option.defaultValue made
                let date = let back = moved time t -by in if isDate then back else ScalarExpr.Function(ScalarFunction.DtDate, [ back ], LogicalTypes.Date)
                let first =
                    match timeWritten date, w, from with
                    | Some d, _, _ when d.Year > 1 + w / 12 ->
                        let month = monthOf d.Year d.Month
                        lit (LiteralValue.Date(DateOnly(2000, 1, 1).AddMonths(month - int (floorMod (int64 (month - from)) (int64 w)))))
                    | _, 1, _ -> (SqlFunctions.truncateDate "MONTH" date).Value
                    | _, 3, 0 -> (SqlFunctions.truncateDate "QUARTER" date).Value
                    | _, 12, 0 -> (SqlFunctions.truncateDate "YEAR" date).Value
                    | _ ->
                        let i32 (n: int) = lit (LiteralValue.Int32 n)
                        let year, month = SqlFunctions.datePart ScalarFunction.DtYear date, SqlFunctions.datePart ScalarFunction.DtMonth date
                        let since = bin BinaryOp.Add (bin BinaryOp.Multiply year (i32 12)) (bin BinaryOp.Subtract month (i32 (2000 * 12 + 1 + from)))
                        let months = bin BinaryOp.Add (bin BinaryOp.Multiply (bin BinaryOp.FloorDivide since (i32 w)) (i32 w)) (i32 from)
                        ScalarExpr.Function(ScalarFunction.DtOffsetMonths, [ lit (LiteralValue.Date(DateOnly(2000, 1, 1))); months ], LogicalTypes.Date)
                moved (if isDate then first else ScalarExpr.Cast(first, t, false)) t by, t
        match width with
        | None -> nullOf (if kind = SqlTypeClass.Null then LogicalTypes.Datetime else at.Type)
        | Some _ when isNull || kind = SqlTypeClass.Null -> nullOf (if kind = SqlTypeClass.Null then LogicalTypes.Datetime else at.Type)
        | Some width when kind = SqlTypeClass.Instant ->
            let shown = (local binder at).Expr
            let first = fst (start width shown LogicalTypes.Datetime)
            let count (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.Int64, false)
            // As far behind the instant as the clocks have gone since.
            let behind () =
                value (ScalarExpr.Cast(bin BinaryOp.Subtract (count (utcClock at).Expr) (bin BinaryOp.Subtract (count shown) (count first)), LogicalTypes.DatetimeUtc, false)) LogicalTypes.DatetimeUtc
            let shownAt = fromZone zone LogicalTypes.Datetime first
            match width with
            | _ when zone = "UTC" -> value shownAt LogicalTypes.DatetimeUtc
            | Micros w when w <= 3_600_000_000L -> behind ()
            | Micros w when w % perDay <> 0L || (snd movedBy).Ticks % TimeSpan.TicksPerDay <> 0L || origin.IsSome ->
                // (Begun in an hour shown twice, where the clocks show the start again only behind the instant.)
                value (ScalarExpr.Conditional(bin BinaryOp.Gt shownAt (ScalarExpr.Cast(at.Expr, LogicalTypes.DatetimeUtc, false)), (behind ()).Expr, shownAt)) LogicalTypes.DatetimeUtc
            | _ -> value shownAt LogicalTypes.DatetimeUtc
        | Some width ->
            let time, t = if kind = SqlTypeClass.Date && not (staysDate width) then ScalarExpr.Cast(at.Expr, LogicalTypes.Datetime, false), LogicalTypes.Datetime else at.Expr, at.Type
            let first, t = start width time t
            value first t

    /// The interval an expression writes out, `INTERVAL '1 day'`, and what it is multiplied by where it is (`n * INTERVAL '1 day'`); None for another expression, whose
    /// value is a length of time and no longer says what of it is days.
    let rec writtenInterval (binder: SqlBinder) (e: SqlExpr) : (WrittenInterval * SqlExpr option) option =
        match e.Kind with
        | SqlExprKind.Literal(SqlLiteral.Interval(text, unit)) -> Some(readInterval binder e.Span text unit, None)
        | SqlExprKind.Unary(SqlUnaryOp.Negate, operand) ->
            writtenInterval binder operand |> Option.map (fun (i, times) -> { i with Months = -i.Months; Days = -i.Days; Time = -i.Time }, times)
        | SqlExprKind.Binary(SqlBinaryOp.Multiply, times, { Kind = SqlExprKind.Literal(SqlLiteral.Interval(text, unit)); Span = span })
        | SqlExprKind.Binary(SqlBinaryOp.Multiply, { Kind = SqlExprKind.Literal(SqlLiteral.Interval(text, unit)); Span = span }, times) -> Some(readInterval binder span text unit, Some times)
        | _ -> None

    /// A timestamp in nanoseconds.
    let nanoTime = LogicalType.Arrow(Apache.Arrow.Types.TimestampType(Apache.Arrow.Types.TimeUnit.Nanosecond, (null: string)))

    /// A BIGINT times `n`; one BIGINT does not hold fails the query with `message`, its {} the count. (An integer's product alone wraps.)
    let timesOrFail (message: string) (count: ScalarExpr) (n: int64) : ScalarExpr =
        if n = 1L then count
        else
            let wide = LogicalTypes.decimalOf 38 0
            let product = ScalarExpr.Binary(BinaryOp.Multiply, ScalarExpr.Cast(count, wide, false), ScalarExpr.Cast(lit (LiteralValue.Decimal(decimal n)), wide, false))
            let held = ScalarExpr.Function(ScalarFunction.NarrowOrNull, [ product ], LogicalTypes.Int64)
            ScalarExpr.Function(ScalarFunction.RequirePresent message, [ held; count; ScalarExprOps.unguarded ], LogicalTypes.Int64)

    let private int64Of (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.Int64, false)
    let private by (op: BinaryOp) (e: ScalarExpr) (n: int64) = ScalarExpr.Binary(op, e, lit (LiteralValue.Int64 n))

    /// The microseconds of a date, a timestamp or an instant since 1970-01-01 00:00:00 (UTC's, of an instant).
    let private epochMicros (v: SqlValue) = int64Of (ScalarExpr.Cast((utcClock v).Expr, LogicalTypes.Datetime, false))

    /// (A month has no one length: what reads the length of an interval takes none of months.)
    let private ofNoMonths (binder: SqlBinder) (span: SqlSpan) (name: string) (v: SqlValue) =
        match v.Expr with
        | CalendarInterval _ -> fail binder span $"{name}() reads the length of an interval, and a month has no one length" (Some "Write it in days: INTERVAL '30 days'.")
        | _ -> ()

    /// `epoch_ms(v)`, `epoch_us(v)`, `epoch_ns(v)`.
    let epochOf (binder: SqlBinder) (span: SqlSpan) (name: string) (v: SqlValue) : SqlValue =
        ofNoMonths binder span name v
        let whole (e: ScalarExpr) = value e LogicalTypes.Int64
        let ofMicros (divide: BinaryOp) (micros: ScalarExpr) =
            match name with
            | "epoch_ms" -> whole (by divide micros 1_000L)
            | "epoch_us" -> whole micros
            | _ -> whole (timesOrFail "epoch_ns() of a time {} microseconds from 1970-01-01: a BIGINT does not hold its nanoseconds" micros 1_000L)
        match SqlTypes.classify v.Type with
        | SqlTypeClass.Timestamp when name = "epoch_ns" && ticksPerSecond v.Type = 1_000_000_000L -> whole (int64Of v.Expr)
        | SqlTypeClass.Date
        | SqlTypeClass.Instant
        | SqlTypeClass.Timestamp -> ofMicros BinaryOp.FloorDivide (epochMicros v)
        | SqlTypeClass.Time when name = "epoch_ns" -> whole (nanosOfDay v.Expr)
        | SqlTypeClass.Time -> ofMicros BinaryOp.TruncatedDivide (microsOfDay v.Expr)
        | SqlTypeClass.Interval -> ofMicros BinaryOp.TruncatedDivide (int64Of v.Expr)
        | SqlTypeClass.Null -> nullOf LogicalTypes.Int64
        | _ -> fail binder span $"{name}() takes a date, a time, a timestamp or an interval, not {SqlTypes.display v.Type}" None

    /// `nanosecond(v)`: the nanoseconds since the minute began.
    let nanosecondOf (binder: SqlBinder) (span: SqlSpan) (v: SqlValue) : SqlValue =
        ofNoMonths binder span "nanosecond" v
        let inMinute (count: ScalarExpr) (perMinute: int64) = ScalarExpr.Binary(BinaryOp.Subtract, count, by BinaryOp.Multiply (by BinaryOp.FloorDivide count perMinute) perMinute)
        let v = local binder v
        match SqlTypes.classify v.Type with
        | SqlTypeClass.Timestamp when ticksPerSecond v.Type = 1_000_000_000L -> value (inMinute (int64Of v.Expr) 60_000_000_000L) LogicalTypes.Int64
        | SqlTypeClass.Date
        | SqlTypeClass.Timestamp -> value (by BinaryOp.Multiply (inMinute (epochMicros v) 60_000_000L) 1_000L) LogicalTypes.Int64
        | SqlTypeClass.Time -> value (by BinaryOp.Modulo (nanosOfDay v.Expr) 60_000_000_000L) LogicalTypes.Int64
        | SqlTypeClass.Interval -> value (by BinaryOp.Multiply (by BinaryOp.Modulo (int64Of v.Expr) 60_000_000L) 1_000L) LogicalTypes.Int64
        | SqlTypeClass.Null -> nullOf LogicalTypes.Int64
        | _ -> fail binder span $"nanosecond() takes a date, a time, a timestamp or an interval, not {SqlTypes.display v.Type}" None

    /// `julian(v)`: 2440588 on 1970-01-01, an instant's by the query's clocks.
    let julianOf (binder: SqlBinder) (span: SqlSpan) (v: SqlValue) : SqlValue =
        let float64 (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.Float64, false)
        let v = local binder v
        let perDay = 86_400_000_000L
        match SqlTypes.classify v.Type with
        | SqlTypeClass.Date -> value (float64 (by BinaryOp.Add (int64Of (SqlFunctions.daysOf v.Expr)) 2_440_588L)) LogicalTypes.Float64
        | SqlTypeClass.Timestamp ->
            let micros = epochMicros v
            let days = by BinaryOp.FloorDivide micros perDay
            let rest = ScalarExpr.Binary(BinaryOp.Subtract, micros, by BinaryOp.Multiply days perDay)
            let passed = ScalarExpr.Binary(BinaryOp.Divide, float64 rest, lit (LiteralValue.Float64(float perDay)))
            value (ScalarExpr.Binary(BinaryOp.Add, float64 (by BinaryOp.Add days 2_440_588L), passed)) LogicalTypes.Float64
        | SqlTypeClass.Null -> nullOf LogicalTypes.Float64
        | _ -> fail binder span $"julian() takes a date or a timestamp, not {SqlTypes.display v.Type}" None

    /// The seconds the query's clocks are ahead of UTC at an instant, a BIGINT; 0 at a time without a zone.
    let zoneOffset (binder: SqlBinder) (span: SqlSpan) (name: string) (v: SqlValue) : ScalarExpr =
        match SqlTypes.classify v.Type with
        | SqlTypeClass.Instant -> by BinaryOp.TruncatedDivide (ScalarExpr.Binary(BinaryOp.Subtract, int64Of (local binder v).Expr, epochMicros v)) 1_000_000L
        | SqlTypeClass.Timestamp
        | SqlTypeClass.Time -> ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, v.Expr), lit (LiteralValue.Null LogicalTypes.Int64), lit (LiteralValue.Int64 0L))
        | SqlTypeClass.Null -> lit (LiteralValue.Null LogicalTypes.Int64)
        | _ -> fail binder span $"{name}() takes a timestamp, not {SqlTypes.display v.Type}" (if name = "timezone" then Some "With a zone before it, it is AT TIME ZONE: timezone('Asia/Tokyo', ts)." else None)

    /// The last day of the month a date or a timestamp lies in.
    let lastDayOf (binder: SqlBinder) (span: SqlSpan) (name: string) (v: SqlValue) : SqlValue =
        match SqlTypes.classify v.Type with
        | SqlTypeClass.Date
        | SqlTypeClass.Timestamp
        | SqlTypeClass.Instant
        | SqlTypeClass.Null ->
            let monthStart = (SqlFunctions.truncateDate "MONTH" (dateOf (local binder v))).Value
            let next = ScalarExpr.Function(ScalarFunction.DtOffsetMonths, [ monthStart; lit (LiteralValue.Int32 1) ], LogicalTypes.Date)
            value (ScalarExpr.Function(ScalarFunction.DtOffsetBy, [ next; lit (LiteralValue.TimeSpan(TimeSpan.FromDays -1.0)) ], LogicalTypes.Date)) LogicalTypes.Date
        | _ -> fail binder span $"{name}() takes a date or a timestamp, not {SqlTypes.display v.Type}" None

    let rec constantDate (e: ScalarExpr) : LiteralValue option =
        let moved (from: ScalarExpr) (by: DateTime -> DateTime) =
            match constantDate from with
            | Some(LiteralValue.Date d) ->
                try Some(LiteralValue.Date(DateOnly.FromDateTime(by (d.ToDateTime TimeOnly.MinValue))))
                with :? ArgumentOutOfRangeException -> None
            | other -> other
        match e with
        | ScalarExpr.Literal(LiteralValue.Date _ as known) -> Some known
        | ScalarExpr.Literal(LiteralValue.Null _)
        | ScalarExpr.Cast(ScalarExpr.Literal(LiteralValue.Null _), _, _) -> Some(LiteralValue.Null LogicalTypes.Date)
        | ScalarExpr.Function(ScalarFunction.DtOffsetBy, [ from; ScalarExpr.Literal(LiteralValue.TimeSpan by) ], _) -> moved from _.Add(by)
        | ScalarExpr.Function(ScalarFunction.DtOffsetMonths, [ from; ScalarExpr.Literal(LiteralValue.Int32 by) ], _) -> moved from _.AddMonths(by)
        | _ -> None
