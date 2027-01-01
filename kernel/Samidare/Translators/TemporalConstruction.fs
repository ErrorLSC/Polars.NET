namespace Kaminari.Samidare

open System
open System.Globalization
open System.Linq.Expressions
open Kaminari.Samidare.IR

/// Dates and times built from numbers.
/// A date is stored as its days since 1970, a time as its nanoseconds since midnight, a date-time and a TimeSpan here as
/// microseconds: each is integer arithmetic and a cast. Null where .NET throws.
module internal TemporalConstruction =

    let private unixEpochDays = int64 (DateOnly(1970, 1, 1).DayNumber)
    let private microsPerDay = 86_400_000_000L

    let private number (n: int64) = ScalarExpr.Literal(LiteralValue.Int64 n)
    let internal asInt64 (e: ScalarExpr) =
        match e with
        | ScalarExpr.Literal(LiteralValue.Int32 n) -> number (int64 n)
        | _ -> ScalarExpr.Cast(e, LogicalTypes.Int64, false)
    let internal plus a b = ScalarExpr.Binary(BinaryOp.Add, a, b)
    let private times (n: int64) e = ScalarExpr.Binary(BinaryOp.Multiply, e, number n)

    /// The sum of each part times its unit.
    let private sumOf (units: int64 list) (parts: ScalarExpr list) : ScalarExpr =
        List.zip units parts |> List.map (fun (unit, part) -> if unit = 1L then part else times unit part) |> List.reduce plus

    /// `value`, null where one of the `(part, least, greatest)` is out of its range.
    let private nullUnless (ranges: (ScalarExpr * int64 * int64) list) (resultType: LogicalType) (value: ScalarExpr) : ScalarExpr =
        let check (part, least, greatest) =
            match part with
            | ScalarExpr.Literal(LiteralValue.Int64 n) when least <= n && n <= greatest -> None
            | _ ->
                Some(ScalarExpr.Binary(
                    BinaryOp.And,
                    ScalarExpr.Binary(BinaryOp.GtEq, part, number least),
                    ScalarExpr.Binary(BinaryOp.LtEq, part, number greatest)))
        match List.choose check ranges with
        | [] -> value
        | checks ->
            let all = checks |> List.reduce (fun x y -> ScalarExpr.Binary(BinaryOp.And, x, y))
            ScalarExpr.Conditional(all, value, ScalarExpr.Literal(LiteralValue.Null resultType))

    /// DateOnly.DayNumber: the days since January 1 of year 1.
    let internal dayNumberOf (date: ScalarExpr) : ScalarExpr =
        ScalarExpr.Binary(BinaryOp.Add, ScalarExpr.Cast(date, LogicalTypes.Int32, false), ScalarExpr.Literal(LiteralValue.Int32(int unixEpochDays)))

    let internal dateOfDayNumber (days: ScalarExpr) : ScalarExpr =
        let sinceEpoch = ScalarExpr.Cast(plus days (number -unixEpochDays), LogicalTypes.Int32, false)
        nullUnless [ days, 0L, int64 DateOnly.MaxValue.DayNumber ] LogicalTypes.Date (ScalarExpr.Cast(sinceEpoch, LogicalTypes.Date, false))

    let private timeRanges = [ 23L; 59L; 59L; 999L; 999L ]

    /// The ranges of hour, minute, second, millisecond and microsecond, as many as given.
    let private timeChecks (parts: ScalarExpr list) =
        List.zip parts (List.take parts.Length timeRanges) |> List.map (fun (part, greatest) -> part, 0L, greatest)

    let private microsOfTime = [ 3_600_000_000L; 60_000_000L; 1_000_000L; 1_000L; 1L ]

    /// A date and the microseconds into it.
    let private dateTimeAt (date: ScalarExpr) (micros: ScalarExpr) : ScalarExpr =
        let days = asInt64 (ScalarExpr.Cast(date, LogicalTypes.Int32, false))
        ScalarExpr.Cast(plus (times microsPerDay days) micros, LogicalTypes.Datetime, false)

    let internal dateTimeOf (date: ScalarExpr) (time: ScalarExpr) : ScalarExpr =
        dateTimeAt date (ScalarExpr.Binary(BinaryOp.FloorDivide, asInt64 time, number 1000L))

    /// DateTime.TimeOfDay, a TimeSpan: the microseconds since midnight.
    let internal timeOfDay (dateTime: ScalarExpr) : ScalarExpr =
        let nanos = asInt64 (ScalarExpr.Function(ScalarFunction.DtTime, [ dateTime ], LogicalTypes.Time))
        ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.FloorDivide, nanos, number 1000L), LogicalTypes.Duration, false)

    let private nanosPerDay = 1000L * microsPerDay

    /// TimeOnly.Ticks: the 100 ns ticks since midnight (a time is stored as its nanoseconds).
    let internal ticksOfTime (time: ScalarExpr) : ScalarExpr =
        ScalarExpr.Binary(BinaryOp.FloorDivide, asInt64 time, number 100L)

    /// DateTime.Ticks: the 100 ns ticks since 0001-01-01, of its day and of its time in the day. Exact in any unit and before
    /// 1970, and never past the range of a long.
    let internal ticksOfDateTime (dateTime: ScalarExpr) : ScalarExpr =
        let day = asInt64 (dayNumberOf (ScalarExpr.Function(ScalarFunction.DtDate, [ dateTime ], LogicalTypes.Date)))
        plus (times TimeSpan.TicksPerDay day) (ticksOfTime (ScalarExpr.Function(ScalarFunction.DtTime, [ dateTime ], LogicalTypes.Time)))

    /// `left - right` of two TimeOnly, a TimeSpan: the time from `right` on to `left`, past midnight where that is the next day's.
    let internal timeBetween (left: ScalarExpr) (right: ScalarExpr) : ScalarExpr =
        let nanos = ScalarExpr.Binary(BinaryOp.Subtract, asInt64 left, asInt64 right)
        let onward = ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Lt, nanos, number 0L), plus nanos (number nanosPerDay), nanos)
        ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.FloorDivide, onward, number 1000L), LogicalTypes.Duration, false)

    /// A TimeOnly `ticks` later (or earlier), around midnight.
    let internal timeLater (time: ScalarExpr) (ticks: int64) : ScalarExpr =
        let later = (ticks % TimeSpan.TicksPerDay + TimeSpan.TicksPerDay) % TimeSpan.TicksPerDay
        let nanos = plus (asInt64 time) (number (100L * later))
        let wrapped = ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.GtEq, nanos, number nanosPerDay), plus nanos (number -nanosPerDay), nanos)
        ScalarExpr.Cast(wrapped, LogicalTypes.Time, false)

    /// A TimeOnly `ticks` later (or earlier), around midnight, the ticks a row's (an Int64): .NET's TimeOnly.AddTicks.
    let internal timeLaterBy (time: ScalarExpr) (ticks: ScalarExpr) : ScalarExpr =
        let mod' (e: ScalarExpr) (n: int64) = ScalarExpr.Binary(BinaryOp.Modulo, e, number n)
        // Ticks of a day in nanoseconds: neither the product nor the sum leaves 64 bits.
        let later = times 100L (mod' (asInt64 ticks) TimeSpan.TicksPerDay)
        let nanos = mod' (plus (plus (asInt64 time) later) (number nanosPerDay)) nanosPerDay
        ScalarExpr.Cast(nanos, LogicalTypes.Time, false)

    /// TimeOnly.ToTimeSpan(): the microseconds since midnight (a TimeSpan here keeps microseconds).
    let internal spanOfTime (time: ScalarExpr) : ScalarExpr =
        ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.FloorDivide, asInt64 time, number 1000L), LogicalTypes.Duration, false)

    /// A TimeSpan's 100 ns ticks (it keeps microseconds).
    let internal ticksOfSpan (span: ScalarExpr) : ScalarExpr = times 10L (asInt64 (ScalarExpr.Cast(span, LogicalTypes.Duration, false)))

    /// TimeOnly.FromTimeSpan(span): the time `span` after midnight, null where .NET throws (a negative span, a day or more).
    let internal timeOfSpan (span: ScalarExpr) : ScalarExpr =
        let micros = asInt64 (ScalarExpr.Cast(span, LogicalTypes.Duration, false))
        nullUnless [ micros, 0L, TimeOnly.MaxValue.Ticks / 10L ] LogicalTypes.Time (ScalarExpr.Cast(times 1000L micros, LogicalTypes.Time, false))

    let private greatestSpanMicros = TimeSpan.MaxValue.Ticks / 10L

    /// The microseconds of the unit a parameter of TimeSpan.FromDays(days, hours, minutes, seconds, milliseconds,
    /// microseconds) and its kin (.NET 9) is named for.
    let internal microsOfPart (name: string) : int64 option =
        match name with
        | "days" -> Some 86_400_000_000L
        | "hours" -> Some 3_600_000_000L
        | "minutes" -> Some 60_000_000L
        | "seconds" -> Some 1_000_000L
        | "milliseconds" -> Some 1000L
        | "microseconds" -> Some 1L
        | _ -> None

    /// `TimeSpan.FromDays(days, hours, ...)` of integers: the sum of the parts, each in its unit, null where .NET throws (the
    /// sum out of a TimeSpan's range). Each part is checked first: then neither its microseconds nor their sum leave 64 bits.
    let internal spanOfParts (units: int64 list) (parts: ScalarExpr list) : ScalarExpr =
        let parts = List.map asInt64 parts
        let each = List.zip parts units |> List.map (fun (part, unit) -> part, -(greatestSpanMicros / unit), greatestSpanMicros / unit)
        let micros = sumOf units parts
        nullUnless each LogicalTypes.Duration (nullUnless [ micros, -greatestSpanMicros, greatestSpanMicros ] LogicalTypes.Duration (ScalarExpr.Cast(micros, LogicalTypes.Duration, false)))

    /// `TimeSpan.FromDays(value)` and its kin of a double, as .NET computes it: the value times the unit's ticks, truncated
    /// to a whole tick, null where .NET throws (NaN, out of range); kept to microseconds as a TimeSpan is here.
    let internal spanOfReal (ticksPerUnit: int64) (value: ScalarExpr) : ScalarExpr =
        let real (x: float) = ScalarExpr.Literal(LiteralValue.Float64 x)
        let ticks = ScalarExpr.Binary(BinaryOp.Multiply, ScalarExpr.Cast(value, LogicalTypes.Float64, false), real (float ticksPerUnit))
        // The doubles strictly inside the range of a long: the engine's cast of the bound itself would overflow.
        let inRange =
            ScalarExpr.Binary(BinaryOp.And, ScalarExpr.Binary(BinaryOp.Gt, ticks, real -9.2233720368547758E18), ScalarExpr.Binary(BinaryOp.Lt, ticks, real 9.2233720368547758E18))
        let micros = ScalarExpr.Binary(BinaryOp.TruncatedDivide, ScalarExpr.Cast(ticks, LogicalTypes.Int64, false), number 10L)
        ScalarExpr.Conditional(inRange, ScalarExpr.Cast(micros, LogicalTypes.Duration, false), ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Duration))

    /// Whether a year (an Int64) has a 29th of February.
    let private hasLeapDay (year: ScalarExpr) : ScalarExpr =
        let divides (n: int64) = ScalarExpr.Binary(BinaryOp.Eq, ScalarExpr.Binary(BinaryOp.Modulo, year, number n), number 0L)
        ScalarExpr.Binary(BinaryOp.Or, ScalarExpr.Binary(BinaryOp.And, divides 4L, ScalarExpr.Unary(UnaryOp.Not, divides 100L)), divides 400L)

    /// DateTime.IsLeapYear(year): null where .NET throws (a year outside 1 to 9999).
    let internal isLeapYear (year: ScalarExpr) : ScalarExpr =
        let year = asInt64 year
        nullUnless [ year, 1L, 9999L ] LogicalTypes.Boolean (hasLeapDay year)

    /// DateTime.DaysInMonth(year, month): null where .NET throws (a year outside 1 to 9999, a month outside 1 to 12).
    let internal daysInMonth (year: ScalarExpr) (month: ScalarExpr) : ScalarExpr =
        let year, month = asInt64 year, asInt64 month
        let int32 (n: int) = ScalarExpr.Literal(LiteralValue.Int32 n)
        let is (n: int64) = ScalarExpr.Binary(BinaryOp.Eq, month, number n)
        let either a b = ScalarExpr.Binary(BinaryOp.Or, a, b)
        let days =
            ScalarExpr.Conditional(
                is 2L,
                ScalarExpr.Conditional(hasLeapDay year, int32 29, int32 28),
                ScalarExpr.Conditional(either (either (is 4L) (is 6L)) (either (is 9L) (is 11L)), int32 30, int32 31))
        nullUnless [ year, 1L, 9999L; month, 1L, 12L ] LogicalTypes.Int32 days

    /// `dateTime.AddTicks(ticks)`: null where .NET throws (a result outside its range); `resultType` keeps microseconds, which
    /// the sum is floored to.
    let internal addTicks (resultType: LogicalType) (dateTime: ScalarExpr) (ticks: ScalarExpr) : ScalarExpr =
        let epoch = unixEpochDays * microsPerDay
        let since = asInt64 (ScalarExpr.Cast(dateTime, resultType, false))
        let ticks = asInt64 ticks
        let sum = plus since (ScalarExpr.Binary(BinaryOp.FloorDivide, ticks, number 10L))
        // A count of ticks beyond every date's moves out of range (and its microseconds would wrap the sum).
        nullUnless [ ticks, -DateTime.MaxValue.Ticks, DateTime.MaxValue.Ticks; sum, -epoch, DateTime.MaxValue.Ticks / 10L - epoch ] resultType (ScalarExpr.Cast(sum, resultType, false))

    /// TimeSpan.ToString() (the "c" format): [-][d.]hh:mm:ss[.fffffff], the fraction only where there is one.
    let internal spanText (span: ScalarExpr) : ScalarExpr =
        let text (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.String, false)
        let literal (t: string) = ScalarExpr.Literal(LiteralValue.String t)
        let padded (width: int) (e: ScalarExpr) =
            ScalarExpr.Function(ScalarFunction.PadStart, [ text e; ScalarExpr.Literal(LiteralValue.Int32 width); literal "0" ], LogicalTypes.String)
        let over (n: int64) (e: ScalarExpr) = ScalarExpr.Binary(BinaryOp.TruncatedDivide, e, number n)
        let rest (n: int64) (e: ScalarExpr) = ScalarExpr.Binary(BinaryOp.Modulo, e, number n)
        let micros = asInt64 (ScalarExpr.Cast(span, LogicalTypes.Duration, false))
        let negative = ScalarExpr.Binary(BinaryOp.Lt, micros, number 0L)
        // The least TimeSpan here (microseconds) still has an opposite.
        let size = ScalarExpr.Conditional(negative, ScalarExpr.Unary(UnaryOp.Negate, micros), micros)
        let days = over microsPerDay size
        let fraction = times 10L (rest 1_000_000L size)
        let parts =
            [ ScalarExpr.Conditional(negative, literal "-", literal "")
              ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Gt, days, number 0L), ScalarExpr.Binary(BinaryOp.StringConcat, text days, literal "."), literal "")
              padded 2 (rest 24L (over 3_600_000_000L size))
              literal ":"
              padded 2 (rest 60L (over 60_000_000L size))
              literal ":"
              padded 2 (rest 60L (over 1_000_000L size))
              ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Gt, fraction, number 0L), ScalarExpr.Binary(BinaryOp.StringConcat, literal ".", padded 7 fraction), literal "") ]
        // (A null among the parts is passed over: the whole would be "::".)
        ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, span), ScalarExpr.Literal(LiteralValue.Null LogicalTypes.String), ScalarExpr.Function(ScalarFunction.ConcatString, literal "" :: parts, LogicalTypes.String))

    /// TimeSpan.ToString(format, culture) for "g" ([-][d:]h:mm:ss[.FFFFFFF]), "G" ([-]d:hh:mm:ss.fffffff), both with the
    /// culture's decimal separator (the sign is '-' in every culture), and custom formats: d to dddddddd (the days, at least that many digits), h, hh, m, mm,
    /// s, ss, f to fffffff (the fraction, cut), F to FFFFFFF (cut, trailing zeros dropped, the point kept), quoted and
    /// escaped text, "%x" for one letter alone. A custom format writes no sign. None for what .NET refuses
    /// (FormatException: an unescaped ':' or '.', "hhh", eight 'f's), left to .NET.
    let internal tryFormattedSpan (culture: CultureInfo) (format: string) (span: ScalarExpr) : ScalarExpr option =
        let text (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.String, false)
        let literal (t: string) = ScalarExpr.Literal(LiteralValue.String t)
        let padded (width: int) (e: ScalarExpr) =
            if width <= 1 then text e
            else ScalarExpr.Function(ScalarFunction.PadStart, [ text e; ScalarExpr.Literal(LiteralValue.Int32 width); literal "0" ], LogicalTypes.String)
        let over (n: int64) (e: ScalarExpr) = ScalarExpr.Binary(BinaryOp.TruncatedDivide, e, number n)
        let rest (n: int64) (e: ScalarExpr) = ScalarExpr.Binary(BinaryOp.Modulo, e, number n)
        let micros = asInt64 (ScalarExpr.Cast(span, LogicalTypes.Duration, false))
        let negative = ScalarExpr.Binary(BinaryOp.Lt, micros, number 0L)
        let size = ScalarExpr.Conditional(negative, ScalarExpr.Unary(UnaryOp.Negate, micros), micros)
        let days, hours, minutes, seconds = over microsPerDay size, rest 24L (over 3_600_000_000L size), rest 60L (over 60_000_000L size), rest 60L (over 1_000_000L size)
        // The ticks of the second (seven digits), cut to `digits`.
        let fraction (digits: int) = padded digits (over (pown 10L (7 - digits)) (times 10L (rest 1_000_000L size)))
        let trimmed (digits: int) = ScalarExpr.Function(ScalarFunction.StripEnd, [ fraction digits; literal "0" ], LogicalTypes.String)
        let concat (parts: ScalarExpr list) =
            let whole = ScalarExpr.Function(ScalarFunction.ConcatString, literal "" :: parts, LogicalTypes.String)
            ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, span), ScalarExpr.Literal(LiteralValue.Null LogicalTypes.String), whole)
        // A TimeSpan's sign is '-' in every culture; its separator is the culture's.
        let sign = ScalarExpr.Conditional(negative, literal "-", literal "")
        let separator = culture.NumberFormat.NumberDecimalSeparator
        match format with
        | "g" ->
            let ticks = trimmed 7
            Some(
                concat
                    [ sign
                      ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Gt, days, number 0L), ScalarExpr.Binary(BinaryOp.StringConcat, text days, literal ":"), literal "")
                      text hours; literal ":"; padded 2 minutes; literal ":"; padded 2 seconds
                      ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Eq, ticks, literal ""), literal "", ScalarExpr.Binary(BinaryOp.StringConcat, literal separator, ticks)) ])
        | "G" ->
            Some(concat [ sign; text days; literal ":"; padded 2 hours; literal ":"; padded 2 minutes; literal ":"; padded 2 seconds; literal separator; fraction 7 ])
        | _ when format.Length = 1 -> None
        | _ ->
            let parts = ResizeArray<ScalarExpr>()
            let mutable failed = false
            let mutable i = if format.Length = 2 && format.[0] = '%' then 1 else 0
            while i < format.Length && not failed do
                let c = format.[i]
                let mutable run = 1
                while i + run < format.Length && format.[i + run] = c do
                    run <- run + 1
                match c, run with
                | 'd', n when n <= 8 -> parts.Add(padded n days)
                | 'h', n when n <= 2 -> parts.Add(padded n hours)
                | 'm', n when n <= 2 -> parts.Add(padded n minutes)
                | 's', n when n <= 2 -> parts.Add(padded n seconds)
                | 'f', n when n <= 7 -> parts.Add(fraction n)
                | 'F', n when n <= 7 -> parts.Add(trimmed n)
                | ('\'' | '"'), _ ->
                    match format.IndexOf(c, i + 1) with
                    | -1 -> failed <- true
                    | close ->
                        parts.Add(literal (format.Substring(i + 1, close - i - 1)))
                        run <- close - i + 1
                | '\\', _ when i + 1 < format.Length ->
                    parts.Add(literal (string format.[i + 1]))
                    run <- 2
                | _ -> failed <- true
                i <- i + run
            if failed then None else Some(concat (List.ofSeq parts))

    /// `span / divisor`, the divisor a double (a TimeSpan, rounded to ticks as .NET does) or a TimeSpan (their ratio, a double).
    let internal dividedSpan (span: ScalarExpr) (divisorType: Type) (divisor: ScalarExpr) : ScalarExpr =
        let real (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.Float64, false)
        let micros (span: ScalarExpr) = real (asInt64 (ScalarExpr.Cast(span, LogicalTypes.Duration, false)))
        if Nullable.GetUnderlyingType divisorType = typeof<TimeSpan> || divisorType = typeof<TimeSpan> then
            ScalarExpr.Binary(BinaryOp.Divide, micros span, micros divisor)
        else
            let ticks = ScalarExpr.Binary(BinaryOp.Divide, ScalarExpr.Binary(BinaryOp.Multiply, micros span, ScalarExpr.Literal(LiteralValue.Float64 10.0)), real divisor)
            let rounded = ScalarExpr.Cast(ScalarExpr.Function(ScalarFunction.Round RoundMode.HalfToEven, [ ticks ], LogicalTypes.Float64), LogicalTypes.Int64, false)
            ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.TruncatedDivide, rounded, number 10L), LogicalTypes.Duration, false)

    /// The ticks of the unit `AddDays`, `AddHours`, ... count in.
    let internal ticksOfUnit (addMethod: string) : int64 option =
        match addMethod with
        | "AddDays" -> Some TimeSpan.TicksPerDay
        | "AddHours" -> Some TimeSpan.TicksPerHour
        | "AddMinutes" -> Some TimeSpan.TicksPerMinute
        | "AddSeconds" -> Some TimeSpan.TicksPerSecond
        | "AddMilliseconds" -> Some TimeSpan.TicksPerMillisecond
        | "AddMicroseconds" -> Some TimeSpan.TicksPerMicrosecond
        | _ -> None

    /// `dateTime.AddDays(amount)` and its kin, `amount` a double, as .NET computes it: whole units and the fraction are
    /// each truncated to ticks, NaN adds nothing, and an amount or a result out of range is null. `resultType` is a
    /// date-time of microseconds, whose values the sum is floored to.
    let internal addUnits (eval: ScalarExprEvaluator) (ctx: TranslationContext) (resultType: LogicalType) (ticksPerUnit: int64) (dateTime: ScalarExpr) (amount: Expression) : ScalarExpr option =
        let real (x: float) = ScalarExpr.Literal(LiteralValue.Float64 x)
        let greatestAmount = DateTime.MaxValue.Ticks / ticksPerUnit
        let epoch = unixEpochDays * microsPerDay
        let since = asInt64 (ScalarExpr.Cast(dateTime, resultType, false))
        let moved (micros: ScalarExpr) =
            let sum = plus since micros
            nullUnless [ sum, -epoch, DateTime.MaxValue.Ticks / 10L - epoch ] resultType (ScalarExpr.Cast(sum, resultType, false))

        // An integer amount, which C# converts to a double, needs no rounding.
        let integer =
            match amount with
            | Unary(ExpressionType.Convert, inner) when inner.Type = typeof<int> || inner.Type = typeof<int16> || inner.Type = typeof<byte> || inner.Type = typeof<int64> -> Some inner
            | _ -> None
        match integer with
        | Some whole ->
            eval ctx whole
            |> Option.map (fun n ->
                let n = asInt64 n
                nullUnless [ n, -greatestAmount, greatestAmount ] resultType (moved (times (ticksPerUnit / 10L) n)))
        | None ->
            eval ctx amount
            |> Option.map (fun given ->
                let amount = ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNan, given), real 0.0, given)
                let whole = ScalarExpr.Cast(amount, LogicalTypes.Int64, false)
                let fraction = ScalarExpr.Binary(BinaryOp.Subtract, amount, ScalarExpr.Cast(whole, LogicalTypes.Float64, false))
                let fractionTicks = ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.Multiply, fraction, real (float ticksPerUnit)), LogicalTypes.Int64, false)
                let ticks = plus (times ticksPerUnit whole) fractionTicks
                let inRange =
                    ScalarExpr.Binary(
                        BinaryOp.And,
                        ScalarExpr.Binary(BinaryOp.GtEq, amount, real (float -greatestAmount)),
                        ScalarExpr.Binary(BinaryOp.LtEq, amount, real (float greatestAmount)))
                let result = moved (ScalarExpr.Binary(BinaryOp.FloorDivide, ticks, number 10L))
                ScalarExpr.Conditional(inRange, result, ScalarExpr.Literal(LiteralValue.Null resultType)))

    /// `value.AddMonths(amount)`, and `AddYears` as 12 months each, over dates and date-times of type `resultType`: the day
    /// is kept, or is the month's last where that is shorter. Null where .NET throws (a result outside the years 1 to 9999).
    let internal addMonths (eval: ScalarExprEvaluator) (ctx: TranslationContext) (resultType: LogicalType) (monthsPerUnit: int) (value: ScalarExpr) (amount: Expression) : ScalarExpr option =
        let part fn e = asInt64 (ScalarExpr.Function(fn, [ e ], LogicalTypes.Int32))
        // .NET refuses more, and every result of more is out of range.
        let greatestAmount = 120_000 / monthsPerUnit
        match PartialEvaluator.tryEvaluate amount with
        | Some(:? int as n) when abs (int64 n) <= int64 greatestAmount ->
            let moved = ScalarExpr.Function(ScalarFunction.DtOffsetMonths, [ value; ScalarExpr.Literal(LiteralValue.Int32(n * monthsPerUnit)) ], resultType)
            Some(nullUnless [ part ScalarFunction.DtYear moved, 1L, 9999L ] resultType moved)
        | Some _ -> Some(ScalarExpr.Literal(LiteralValue.Null resultType))
        // The engine's calendar offset of each row's months, which reads the value once: nested calls stay small.
        | None ->
            eval ctx amount
            |> Option.map (fun n ->
                let n = asInt64 n
                // The engine computes the offset on every row, also where the count is out of range (null there): it
                // fails on an offset beyond its dates, so such a count moves by nothing.
                let inRange =
                    ScalarExpr.Binary(
                        BinaryOp.And,
                        ScalarExpr.Binary(BinaryOp.GtEq, n, number (int64 -greatestAmount)),
                        ScalarExpr.Binary(BinaryOp.LtEq, n, number (int64 greatestAmount)))
                let months = ScalarExpr.Conditional(inRange, times (int64 monthsPerUnit) n, number 0L)
                let moved = ScalarExpr.Function(ScalarFunction.DtOffsetMonths, [ value; months ], resultType)
                nullUnless [ n, int64 -greatestAmount, int64 greatestAmount; part ScalarFunction.DtYear moved, 1L, 9999L ] resultType moved)

    /// Whether a constructor is given what the engine's value does not keep, a DateTimeKind or an offset: the managed engine makes the value
    /// without it, and another one leaves these to .NET, as it always did (but for an offset of a DateTime or behind the parts to the second).
    let internal losesPart (construction: NewExpression) : bool =
        match Seq.tryLast construction.Arguments with
        | None -> false
        | Some last when last.Type = typeof<DateTimeKind> -> true
        | Some last when construction.Type = typeof<DateTimeOffset> && last.Type = typeof<TimeSpan> -> construction.Arguments.[0].Type <> typeof<DateTime> && construction.Arguments.Count <> 7
        | _ -> false

    /// `new DateOnly(...)`, `new DateTime(...)`, `new TimeOnly(...)`, `new TimeSpan(...)` and `new DateTimeOffset(...)` of
    /// numbers, or of a date and a time. A DateTimeKind written out is left out, as a time is stored without one. None for a
    /// constructor with another argument (a Calendar).
    let rec internal translateConstruction (eval: ScalarExprEvaluator) (ctx: TranslationContext) (construction: NewExpression) : ScalarExpr option =
        translateParts eval ctx construction.Type (List.ofSeq construction.Arguments)

    and private translateParts (eval: ScalarExprEvaluator) (ctx: TranslationContext) (built: Type) (arguments: Expression list) : ScalarExpr option =
        let arguments =
            match List.tryLast arguments with
            | Some last when built = typeof<DateTime> && last.Type = typeof<DateTimeKind> ->
                match PartialEvaluator.tryEvaluate last with
                // (Another number is none of its members: .NET throws.)
                | Some(:? DateTimeKind as kind) when Enum.IsDefined kind -> List.take (arguments.Length - 1) arguments
                | _ -> arguments
            | _ -> arguments
        let all (t: Type) (expressions: Expression list) = expressions |> List.forall (fun e -> e.Type = t)
        let values (expressions: Expression list) =
            let translated = expressions |> List.choose (eval ctx)
            if translated.Length = expressions.Length then Some translated else None
        let integers expressions = values expressions |> Option.map (List.map asInt64)
        match arguments with
        | _ when built = typeof<DateTimeOffset> -> translateInstant eval ctx arguments

        | [ ticks ] when ticks.Type = typeof<int64> ->
            integers arguments
            |> Option.bind (fun parts ->
                let ticks = parts.Head
                if built = typeof<TimeSpan> then
                    Some(ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.TruncatedDivide, ticks, number 10L), LogicalTypes.Duration, false))
                elif built = typeof<TimeOnly> then
                    nullUnless [ ticks, 0L, TimeOnly.MaxValue.Ticks ] LogicalTypes.Time (ScalarExpr.Cast(times 100L ticks, LogicalTypes.Time, false)) |> Some
                elif built = typeof<DateTime> then
                    let micros = plus (ScalarExpr.Binary(BinaryOp.FloorDivide, ticks, number 10L)) (number (-unixEpochDays * microsPerDay))
                    nullUnless [ ticks, 0L, DateTime.MaxValue.Ticks ] LogicalTypes.Datetime (ScalarExpr.Cast(micros, LogicalTypes.Datetime, false)) |> Some
                else
                    None)

        | [ date; time ] when built = typeof<DateTime> && date.Type = typeof<DateOnly> && time.Type = typeof<TimeOnly> ->
            Option.map2 dateTimeOf (eval ctx date) (eval ctx time)

        | _ when not (all typeof<int> arguments) -> None

        | [ _; _; _ ] when built = typeof<DateOnly> ->
            values arguments |> Option.map (fun parts -> ScalarExpr.Function(ScalarFunction.DtFromParts, parts, LogicalTypes.Date))

        | year :: month :: day :: time when built = typeof<DateTime> && (time.IsEmpty || time.Length >= 3) && time.Length <= 5 ->
            Option.map2
                (fun date parts ->
                    let date = ScalarExpr.Function(ScalarFunction.DtFromParts, date, LogicalTypes.Date)
                    if List.isEmpty parts then
                        ScalarExpr.Cast(date, LogicalTypes.Datetime, true)
                    else
                        nullUnless (timeChecks parts) LogicalTypes.Datetime (dateTimeAt date (sumOf (List.take parts.Length microsOfTime) parts)))
                (values [ year; month; day ])
                (integers time)

        | _ when built = typeof<TimeOnly> && arguments.Length >= 2 && arguments.Length <= 5 ->
            integers arguments
            |> Option.map (fun parts ->
                let nanos = sumOf (microsOfTime |> List.take parts.Length |> List.map ((*) 1000L)) parts
                nullUnless (timeChecks parts) LogicalTypes.Time (ScalarExpr.Cast(nanos, LogicalTypes.Time, false)))

        | _ when built = typeof<TimeSpan> && arguments.Length >= 3 && arguments.Length <= 6 ->
            integers arguments
            |> Option.map (fun parts ->
                // The days come first where there are more than hours, minutes and seconds.
                let whole, fraction = if parts.Length = 3 then parts, [] else List.splitAt 4 parts
                // Seconds of any int parts fit in 64 bits; microseconds do once they are in a TimeSpan's range.
                let seconds = sumOf (if whole.Length = 3 then [ 3600L; 60L; 1L ] else [ 86_400L; 3600L; 60L; 1L ]) whole
                let micros = List.fold2 (fun sum unit part -> plus sum (times unit part)) (times 1_000_000L seconds) (List.take fraction.Length [ 1000L; 1L ]) fraction
                let greatest = TimeSpan.MaxValue.Ticks / TimeSpan.TicksPerSecond
                nullUnless [ seconds, -greatest, greatest ] LogicalTypes.Duration (ScalarExpr.Cast(micros, LogicalTypes.Duration, false)))

        | _ -> None

    /// `new DateTimeOffset(dateTime)`, the date-time taken as UTC as by a cast to DateTimeOffset, and
    /// `new DateTimeOffset(dateTime, offset)` and its kin of what a DateTime is made of (the parts to the second and below, ticks, a
    /// date and a time) and an offset that .NET accepts: the instant.
    and private translateInstant (eval: ScalarExprEvaluator) (ctx: TranslationContext) (arguments: Expression list) : ScalarExpr option =
        let utc (wallClock: ScalarExpr) = ScalarExpr.Cast(wallClock, LogicalTypes.DatetimeUtc, true)
        let at (wallClock: ScalarExpr option) (offset: Expression) =
            let before (offset: ScalarExpr) = wallClock |> Option.map (fun clock -> utc (ScalarExpr.Binary(BinaryOp.Subtract, clock, offset)))
            match PartialEvaluator.tryEvaluate offset with
            | Some(:? TimeSpan as o) when o.Ticks % TimeSpan.TicksPerMinute = 0L && o.Duration() <= TimeSpan.FromHours 14.0 ->
                before (ScalarExpr.Literal(LiteralValue.TimeSpan o))
            | Some _ -> None
            // A row's offset: null where .NET throws (not of whole minutes, or more than 14 hours).
            | None ->
                eval ctx offset
                |> Option.bind (fun offset ->
                    let micros = asInt64 (ScalarExpr.Cast(offset, LogicalTypes.Duration, false))
                    let most = TimeSpan.FromHours(14.0).Ticks / 10L
                    before offset
                    |> Option.map (nullUnless [ micros, -most, most; ScalarExpr.Binary(BinaryOp.Modulo, micros, number 60_000_000L), 0L, 0L ] LogicalTypes.DatetimeUtc))
        match arguments with
        | [ dateTime ] when dateTime.Type = typeof<DateTime> -> eval ctx dateTime |> Option.map utc
        | [ dateTime; offset ] when dateTime.Type = typeof<DateTime> -> at (eval ctx dateTime) offset
        | _ :: _ :: _ when (List.last arguments).Type = typeof<TimeSpan> ->
            let parts = List.take (arguments.Length - 1) arguments
            // (Of a DateTimeOffset's parts the seconds are always given.)
            at (if parts.Length = 3 then None else translateParts eval ctx typeof<DateTime> parts) (List.last arguments)
        | _ -> None
