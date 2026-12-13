namespace Kaminari.Samidare

open System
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

    /// `new DateOnly(...)`, `new DateTime(...)`, `new TimeOnly(...)`, `new TimeSpan(...)` and `new DateTimeOffset(...)` of
    /// numbers, or of a date and a time. None for a constructor with another argument (a Calendar, a DateTimeKind).
    let rec internal translateConstruction (eval: ScalarExprEvaluator) (ctx: TranslationContext) (construction: NewExpression) : ScalarExpr option =
        let arguments = List.ofSeq construction.Arguments
        let all (t: Type) (expressions: Expression list) = expressions |> List.forall (fun e -> e.Type = t)
        let values (expressions: Expression list) =
            let translated = expressions |> List.choose (eval ctx)
            if translated.Length = expressions.Length then Some translated else None
        let integers expressions = values expressions |> Option.map (List.map asInt64)
        let built = construction.Type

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
    /// `new DateTimeOffset(dateTime, offset)` and `new DateTimeOffset(year, ..., second, offset)` with a constant offset
    /// that .NET accepts: the instant.
    and private translateInstant (eval: ScalarExprEvaluator) (ctx: TranslationContext) (arguments: Expression list) : ScalarExpr option =
        let utc (wallClock: Expression) =
            eval ctx wallClock |> Option.map (fun t -> ScalarExpr.Cast(t, LogicalTypes.DatetimeUtc, true))
        let at (wallClock: Expression) (offset: Expression) =
            match PartialEvaluator.tryEvaluate offset with
            | Some(:? TimeSpan as o) when o.Ticks % TimeSpan.TicksPerMinute = 0L && o.Duration() <= TimeSpan.FromHours 14.0 ->
                utc (Expression.Subtract(wallClock, Expression.Constant o))
            | _ -> None
        match arguments with
        | [ dateTime ] when dateTime.Type = typeof<DateTime> -> utc dateTime
        | [ dateTime; offset ] when dateTime.Type = typeof<DateTime> -> at dateTime offset
        | [ year; month; day; hour; minute; second; offset ] when year.Type = typeof<int> ->
            let parts = [ year; month; day; hour; minute; second ]
            at (Expression.New(typeof<DateTime>.GetConstructor(Array.create 6 typeof<int>), parts)) offset
        | _ -> None
