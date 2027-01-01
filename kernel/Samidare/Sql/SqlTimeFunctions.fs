namespace Kaminari.Samidare.Sql

open System
open Kaminari.Samidare.IR

/// Functions of dates, times and instants.
module internal SqlTimeFunctions =
    open SqlBinding
    open SqlConversions
    open SqlTimes
    open SqlOperators
    open SqlScalarCalls

    /// Their names.
    let names =
        set [ "date_trunc"; "time_bucket"; "date_bin"; "date_part"; "datepart"; "year"; "quarter"; "month"; "day"; "dayofmonth"; "dayofweek"; "dayofyear"; "hour"
              "minute"; "second"; "isodow"; "week"; "weekofyear"; "isoyear"; "yearweek"; "decade"; "century"; "millennium"; "millisecond"; "microsecond"; "epoch"
              "epoch_ms"; "strftime"; "strptime"; "try_strptime"; "make_date"; "timezone"; "now"; "current_timestamp"; "transaction_timestamp"; "today"
              "current_date"; "localtimestamp"; "localtime"; "current_time"; "to_timestamp"; "make_time"; "make_timestamp"; "dayname"; "monthname"; "date_diff"
              "datediff"; "date_sub"; "datesub"; "last_day"; "days_in_month"; "epoch_us"; "epoch_ns"; "era"; "julian"; "nanosecond"; "timezone_hour"
              "timezone_minute"; "make_timestamp_ms"; "make_timestamp_ns"; "make_timestamptz"; "to_weeks"; "to_days"; "to_hours"; "to_minutes"; "to_seconds"
              "to_milliseconds"; "to_microseconds" ]

    /// The value of a call of one of them.
    let bind (f: SqlScalarCall) : SqlValue =
        let binder = f.Binder
        let span = f.Span
        let name = f.Name
        let call = f.Call
        let args = f.Args
        let arity = f.Arity
        let textArg = f.TextArg
        let stringLiteral = f.StringLiteral
        let doubleArg = f.DoubleArg
        match name with
        | "date_trunc" ->
            arity [ 2 ]
            dateTrunc binder call.Arguments.[0].Span call.Arguments.[1].Span ((stringLiteral 0).ToUpperInvariant()) args.[1]
        | "time_bucket"
        // (PostgreSQL's name, whose arguments come in the same order.)
        | "date_bin" ->
            arity [ 2; 3 ]
            timeBucket binder name (call.Arguments |> List.map _.Span) args
        | "date_part"
        | "datepart" ->
            arity [ 2 ]
            datePartOf binder call.Arguments.[0].Span call.Arguments.[1].Span $"{name}()" ((stringLiteral 0).ToUpperInvariant()) args.[1]
        | "year" | "quarter" | "month" | "day" | "dayofmonth" | "dayofweek" | "dayofyear" | "hour" | "minute" | "second"
        | "isodow" | "week" | "weekofyear" | "isoyear" | "yearweek" | "decade" | "century" | "millennium" | "millisecond" | "microsecond" | "epoch" ->
            arity [ 1 ]
            let field = if name = "dayofmonth" then "DAY" else name.ToUpperInvariant()
            datePartOf binder span call.Arguments.[0].Span $"{name}()" field args.[0]
        | "epoch_ms"
        | "epoch_us"
        | "epoch_ns" ->
            // The milliseconds, microseconds or nanoseconds since 1970-01-01 00:00:00, a BIGINT, those begun before it counted down; of a time of day those since midnight,
            // of an interval its length.
            arity [ 1 ]
            epochOf binder call.Arguments.[0].Span name args.[0]
        | "nanosecond" ->
            // The nanoseconds since the minute began, the seconds included, a BIGINT.
            arity [ 1 ]
            nanosecondOf binder call.Arguments.[0].Span args.[0]
        | "era" ->
            // 1 from year 1 on, 0 before it.
            arity [ 1 ]
            let year = datePartOf binder span call.Arguments.[0].Span "era()" "YEAR" args.[0]
            value (ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.Gt, year.Expr, lit (LiteralValue.Int32 0)), LogicalTypes.Int32, false)) LogicalTypes.Int32
        | "julian" ->
            // The days since noon of -4713-11-24, counted from midnight as DuckDB has them: the day's number, and what of the day has passed.
            arity [ 1 ]
            julianOf binder call.Arguments.[0].Span args.[0]
        | "timezone_hour"
        | "timezone_minute" ->
            // How far the query's clocks are ahead of UTC at an instant: its whole hours, and the minutes beside them.
            arity [ 1 ]
            let seconds = zoneOffset binder call.Arguments.[0].Span name args.[0]
            let of' (op: BinaryOp) (e: ScalarExpr) (n: int64) = ScalarExpr.Binary(op, e, lit (LiteralValue.Int64 n))
            let part = if name = "timezone_hour" then of' BinaryOp.TruncatedDivide seconds 3_600L else of' BinaryOp.TruncatedDivide (of' BinaryOp.Modulo seconds 3_600L) 60L
            value (ScalarExpr.Cast(part, LogicalTypes.Int32, false)) LogicalTypes.Int32
        | "to_weeks" | "to_days" | "to_hours" | "to_minutes" | "to_microseconds" ->
            // So many of a unit as a length of time.
            arity [ 1 ]
            let each =
                match name with
                | "to_weeks" -> 604_800_000_000L
                | "to_days" -> 86_400_000_000L
                | "to_hours" -> 3_600_000_000L
                | "to_minutes" -> 60_000_000L
                | _ -> 1L
            let count = whole binder call.Arguments.[0].Span $"The argument of {name}()" args.[0]
            value (ScalarExpr.Cast(timesOrFail $"{name}({{}}): an INTERVAL is not as long" count each, LogicalTypes.Duration, false)) LogicalTypes.Duration
        | "to_seconds"
        | "to_milliseconds" ->
            // (To the microsecond, half to even.)
            arity [ 1 ]
            let count = doubleArg 0
            let micros = ScalarExpr.Binary(BinaryOp.Multiply, count, lit (LiteralValue.Float64(if name = "to_seconds" then 1_000_000.0 else 1_000.0)))
            let rounded = fn ScalarFunction.NarrowOrNull [ fn (ScalarFunction.Round RoundMode.HalfToEven) [ micros ] LogicalTypes.Float64 ] LogicalTypes.Int64
            let held = fn (ScalarFunction.RequirePresent $"{name}({{}}): an INTERVAL is not as long") [ rounded; count; ScalarExprOps.unguarded ] LogicalTypes.Int64
            value (ScalarExpr.Cast(held, LogicalTypes.Duration, false)) LogicalTypes.Duration
        | "make_timestamp_ms" ->
            arity [ 1 ]
            let count = whole binder call.Arguments.[0].Span "The argument of make_timestamp_ms()" args.[0]
            value (ScalarExpr.Cast(timesOrFail "make_timestamp_ms({}): there is no such time" count 1_000L, LogicalTypes.Datetime, false)) LogicalTypes.Datetime
        | "make_timestamp_ns" ->
            arity [ 1 ]
            value (ScalarExpr.Cast(whole binder call.Arguments.[0].Span "The argument of make_timestamp_ns()" args.[0], nanoTime, false)) nanoTime
        | "strftime" ->
            // The text of a date (its midnight) or a timestamp by a format; the two in either order.
            arity [ 2 ]
            let at, format = match SqlTypes.classify args.[0].Type with SqlTypeClass.String -> 1, stringLiteral 0 | _ -> 0, stringLiteral 1
            let time =
                match SqlTypes.classify args.[at].Type with
                | SqlTypeClass.Date
                | SqlTypeClass.Null -> ScalarExpr.Cast(args.[at].Expr, LogicalTypes.Datetime, false)
                | SqlTypeClass.Timestamp -> args.[at].Expr
                | SqlTypeClass.Instant -> (local binder args.[at]).Expr
                | _ -> fail binder call.Arguments.[at].Span $"strftime() takes a date or a timestamp, not {SqlTypes.display args.[at].Type}" None
            // (An instant's offset is one for all rows where the zone has but one.)
            let offset, zone =
                if SqlTypes.classify args.[at].Type <> SqlTypeClass.Instant then Some "+00", Some ""
                else
                    let shown = binder.Zone
                    (if shown = "UTC" then Some "+00" elif shown.[0] = '+' || shown.[0] = '-' then Some(shown.Replace(":00", "")) else None), Some shown
            match SqlFunctions.chronoFormat offset zone format with
            | Error "%z" when offset.IsNone ->
                fail binder call.Arguments.[1 - at].Span $"strftime() does not write the offset of {binder.Zone}, which changes" (Some "As text an instant has it: CAST(ts AS VARCHAR).")
            | _ when format = "" -> fail binder call.Arguments.[1 - at].Span "The format of strftime() is empty" None
            | Error specifier ->
                fail binder call.Arguments.[1 - at].Span $"strftime() has no specifier '{specifier}'" (Some "Those there are: %Y %y %m %b %B %d %a %A %j %H %I %p %M %S %g %f %n %u %w %U %W %V %G %c %x %X %T %z %Z %%, and %-d and the like without zeros.")
            | Ok chrono when not (chrono.Contains '%') -> text (ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, time), lit (LiteralValue.Null LogicalTypes.String), str chrono))
            | Ok chrono -> text (fn (ScalarFunction.StrFTime chrono) [ time ] LogicalTypes.String)
        | "strptime"
        | "try_strptime" ->
            // The timestamp a text says by a format, or by the first of several that reads it: none fails the query, or is NULL.
            arity [ 2 ]
            let s = textArg 0
            let formats =
                match call.Arguments.[1].Kind with
                | SqlExprKind.ArrayLiteral(_ :: _ as items) when items |> List.forall (fun i -> match i.Kind with SqlExprKind.Literal(SqlLiteral.String _) -> true | _ -> false) ->
                    items |> List.choose (fun i -> match i.Kind with SqlExprKind.Literal(SqlLiteral.String s) -> Some s | _ -> None)
                | _ -> [ stringLiteral 1 ]
            let read (format: string) =
                try Kaminari.Sazanami.Text.TimeReader.Compile format |> ignore
                with :? FormatException as e -> fail binder call.Arguments.[1].Span e.Message None
                fn (ScalarFunction.StrPTime format) [ s ] LogicalTypes.Datetime
            let time = match formats |> List.map read with [ one ] -> one | several -> ScalarExpr.Coalesce several
            if name = "try_strptime" then value time LogicalTypes.Datetime
            else
                let shown = String.Join("' or '", formats).Replace("{}", "{ }")
                value (fn (ScalarFunction.RequirePresent $"The text '{{}}' is no date or time of the format '{shown}' (try_strptime gives NULL instead)") [ time; s; ScalarExprOps.unguarded ] LogicalTypes.Datetime) LogicalTypes.Datetime
        | "make_date" ->
            // The date of a year, a month and a day: one there is not fails the query.
            // Of one argument: a struct of these three, or the days since 1970-01-01.
            arity [ 1; 3 ]
            let ofDays =
                match args with
                | [ days ] when SqlTypes.isInteger days.Type || SqlTypes.isNull days.Type ->
                    let days = whole binder call.Arguments.[0].Span "The argument of make_date()" days
                    let isIn = ScalarExpr.Binary(BinaryOp.And, ScalarExpr.Binary(BinaryOp.GtEq, days, lit (LiteralValue.Int64 -719_162L)), ScalarExpr.Binary(BinaryOp.LtEq, days, lit (LiteralValue.Int64 2_932_896L)))
                    let date = ScalarExpr.Conditional(isIn, SqlFunctions.dateOfDays (ScalarExpr.Cast(days, LogicalTypes.Int32, false)), lit (LiteralValue.Null LogicalTypes.Date))
                    Some(value (fn (ScalarFunction.RequirePresent "make_date({}): the day so many after 1970-01-01 is not from year 1 to 9999") [ date; days; ScalarExprOps.unguarded ] LogicalTypes.Date) LogicalTypes.Date)
                | _ -> None
            match ofDays with
            | Some date -> date
            | None ->
            let parts =
                match args with
                | [ one ] ->
                    let refuse () =
                        fail binder call.Arguments.[0].Span $"make_date() of one argument takes the days since 1970-01-01 or a struct of year, month and day, not {SqlTypes.display one.Type}"
                            (Some "make_date({'year': 2024, 'month': 2, 'day': 29}), or a text cast: x::DATE.")
                    match SqlTypes.classify one.Type with
                    | SqlTypeClass.Struct fields when fields.Length = 3 ->
                        [ "year"; "month"; "day" ]
                        |> List.map (fun part ->
                            match fields |> List.tryFind (fun (name, _) -> String.Equals(name, part, StringComparison.OrdinalIgnoreCase)) with
                            | Some field -> whole binder call.Arguments.[0].Span $"The {part} of make_date()" (value (fieldOf one.Expr field) (snd field))
                            | None -> refuse ())
                    | _ -> refuse ()
                | _ -> List.init 3 (fun i -> whole binder call.Arguments.[i].Span $"Argument {i + 1} of make_date()" args.[i])
            let date = fn ScalarFunction.DtFromParts (parts |> List.map (fun p -> fn ScalarFunction.NarrowOrNull [ p ] LogicalTypes.Int32)) LogicalTypes.Date
            value (fn (ScalarFunction.RequirePresent "make_date({}, {}, {}): there is no such date from year 1 to 9999") (date :: parts @ [ ScalarExprOps.unguarded ]) LogicalTypes.Date) LogicalTypes.Date
        | "timezone" ->
            // An instant as what the clocks of a zone show, a time without a zone as the instant they show it at: `ts AT TIME ZONE 'zone'`.
            // Of a time alone: the seconds the query's clocks are ahead of UTC then.
            arity [ 1; 2 ]
            if args.Length = 1 then value (zoneOffset binder call.Arguments.[0].Span name args.[0]) LogicalTypes.Int64
            else
            let zone = zoneNamed binder call.Arguments.[0].Span args.[0]
            match SqlTypes.classify args.[1].Type with
            | SqlTypeClass.Instant -> value (inZone zone args.[1].Expr) LogicalTypes.Datetime
            | SqlTypeClass.Date
            | SqlTypeClass.Timestamp -> value (fromZone zone args.[1].Type args.[1].Expr) LogicalTypes.DatetimeUtc
            | SqlTypeClass.Null -> nullOf LogicalTypes.DatetimeUtc
            | _ -> fail binder call.Arguments.[1].Span $"AT TIME ZONE takes a timestamp, not {SqlTypes.display args.[1].Type}" (Some "Cast it: x::TIMESTAMP, or x::TIMESTAMPTZ where it has an offset.")
        | "now"
        | "current_timestamp"
        | "transaction_timestamp"
        | "today"
        | "current_date"
        | "localtimestamp"
        | "localtime"
        | "current_time" ->
            arity [ 0 ]
            clock binder name
        | "to_timestamp" ->
            // The instant so many seconds after 1970-01-01 00:00 UTC, to the microsecond.
            arity [ 1 ]
            expectNumeric binder call.Arguments.[0].Span "to_timestamp()" args.[0]
            let million = lit (LiteralValue.Int64 1_000_000L)
            let micros =
                if SqlTypes.isInteger args.[0].Type then ScalarExpr.Binary(BinaryOp.Multiply, whole binder call.Arguments.[0].Span "The seconds" args.[0], million)
                else ScalarExpr.Cast(fn (ScalarFunction.Round RoundMode.HalfToEven) [ ScalarExpr.Binary(BinaryOp.Multiply, doubleArg 0, lit (LiteralValue.Float64 1_000_000.0)) ] LogicalTypes.Float64, LogicalTypes.Int64, false)
            value (ScalarExpr.Cast(micros, LogicalTypes.DatetimeUtc, false)) LogicalTypes.DatetimeUtc
        | "make_timestamp"
        | "make_timestamptz" when args.Length = 1 ->
            // That so many microseconds after 1970-01-01 00:00.
            let t = if name = "make_timestamp" then LogicalTypes.Datetime else LogicalTypes.DatetimeUtc
            value (ScalarExpr.Cast(whole binder call.Arguments.[0].Span $"The argument of {name}()" args.[0], t, false)) t
        | "make_time"
        | "make_timestamp"
        | "make_timestamptz" ->
            // The time of an hour, a minute and the seconds, whole or not; the timestamp of a year, a month and a day before them, and the instant the clocks of the query,
            // or of a zone named behind them, show it at.
            let isTime = name = "make_time"
            arity (if isTime then [ 3 ] elif name = "make_timestamp" then [ 1; 6 ] else [ 1; 6; 7 ])
            let parts = List.init (if isTime then 2 else 5) (fun i -> whole binder call.Arguments.[i].Span $"Argument {i + 1} of {name}()" args.[i])
            let seconds = doubleArg parts.Length
            let hour, minute = parts.[parts.Length - 2], parts.[parts.Length - 1]
            let long (v: int64) = lit (LiteralValue.Int64 v)
            let bin (op: BinaryOp) (a: ScalarExpr) (b: ScalarExpr) = ScalarExpr.Binary(op, a, b)
            let within (e: ScalarExpr) (zero: ScalarExpr) (limit: ScalarExpr) = bin BinaryOp.And (bin BinaryOp.GtEq e zero) (bin BinaryOp.Lt e limit)
            let isClock =
                bin BinaryOp.And (within hour (long 0L) (long 24L))
                    (bin BinaryOp.And (within minute (long 0L) (long 60L)) (within seconds (lit (LiteralValue.Float64 0.0)) (lit (LiteralValue.Float64 60.0))))
            let micros = ScalarExpr.Cast(fn (ScalarFunction.Round RoundMode.HalfToEven) [ bin BinaryOp.Multiply seconds (lit (LiteralValue.Float64 1_000_000.0)) ] LogicalTypes.Float64, LogicalTypes.Int64, false)
            let ofDay = bin BinaryOp.Add (bin BinaryOp.Add (bin BinaryOp.Multiply hour (long 3_600_000_000L)) (bin BinaryOp.Multiply minute (long 60_000_000L))) micros
            if isTime then
                // (59.9999999 seconds are rounded to the next minute, and that of 23:59 is no time of the day.)
                let isInDay = bin BinaryOp.And isClock (bin BinaryOp.Lt ofDay (long (NanosPerDay / 1_000L)))
                let time = ScalarExpr.Conditional(isInDay, ScalarExpr.Cast(bin BinaryOp.Multiply ofDay (long 1_000L), LogicalTypes.Time, false), lit (LiteralValue.Null LogicalTypes.Time))
                value (fn (ScalarFunction.RequirePresent "make_time({}, {}, {}): there is no such time of day") (time :: parts @ [ seconds; ScalarExprOps.unguarded ]) LogicalTypes.Time) LogicalTypes.Time
            else
            let date = fn ScalarFunction.DtFromParts (parts |> List.take 3 |> List.map (fun p -> fn ScalarFunction.NarrowOrNull [ p ] LogicalTypes.Int32)) LogicalTypes.Date
            let midnight = ScalarExpr.Cast(ScalarExpr.Cast(date, LogicalTypes.Datetime, false), LogicalTypes.Int64, false)
            let time = ScalarExpr.Conditional(isClock, ScalarExpr.Cast(bin BinaryOp.Add midnight ofDay, LogicalTypes.Datetime, false), lit (LiteralValue.Null LogicalTypes.Datetime))
            let made = fn (ScalarFunction.RequirePresent $"{name}({{}}, {{}}, {{}}, {{}}, {{}}, {{}}): there is no such time from year 1 to 9999") (time :: parts @ [ seconds; ScalarExprOps.unguarded ]) LogicalTypes.Datetime
            match args |> List.tryItem 6 with
            | _ when name = "make_timestamp" -> value made LogicalTypes.Datetime
            | Some zone when SqlTypes.isNull zone.Type -> nullOf LogicalTypes.DatetimeUtc
            | Some zone -> value (fromZone (zoneNamed binder call.Arguments.[6].Span zone) LogicalTypes.Datetime made) LogicalTypes.DatetimeUtc
            | None -> value (fromZone binder.Zone LogicalTypes.Datetime made) LogicalTypes.DatetimeUtc
        | "dayname"
        | "monthname" ->
            // English names, whatever the machine's language.
            arity [ 1 ]
            let names, field =
                if name = "dayname" then [ "Monday"; "Tuesday"; "Wednesday"; "Thursday"; "Friday"; "Saturday"; "Sunday" ], "ISODOW"
                else [ "January"; "February"; "March"; "April"; "May"; "June"; "July"; "August"; "September"; "October"; "November"; "December" ], "MONTH"
            text (nameOf names (datePartOf binder span call.Arguments.[0].Span $"{name}()" field args.[0]).Expr)
        | "date_diff"
        | "datediff" ->
            arity [ 3 ]
            dateDiff binder "date_diff" call.Arguments.[0].Span [ call.Arguments.[1].Span; call.Arguments.[2].Span ] ((stringLiteral 0).ToUpperInvariant()) args.[1] args.[2]
        | "date_sub"
        | "datesub" ->
            if args.Length <> 3 then
                fail binder span $"{name}() counts the whole units between two times: {name}('month', from, to)" (Some "A date some days before another is d - INTERVAL '3 days'.")
            dateDiff binder "date_sub" call.Arguments.[0].Span [ call.Arguments.[1].Span; call.Arguments.[2].Span ] ((stringLiteral 0).ToUpperInvariant()) args.[1] args.[2]
        | "last_day" ->
            // The last day of the date's month.
            arity [ 1 ]
            lastDayOf binder call.Arguments.[0].Span name args.[0]
        | "days_in_month" ->
            arity [ 1 ]
            value (SqlFunctions.datePart ScalarFunction.DtDay (lastDayOf binder call.Arguments.[0].Span name args.[0]).Expr) LogicalTypes.Int32
        | _ -> f.NotHere()
