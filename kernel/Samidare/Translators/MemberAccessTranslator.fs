namespace Kaminari.Samidare

open Kaminari.Samidare.IR
open System
open System.Linq.Expressions
open Kaminari.Sazanami.Marshalling

[<AutoOpen>]
module internal MemberAccessTranslator =
    let internal translateMemberAccess
        (eval: ScalarExprEvaluator)
        (ctx: TranslationContext)
        (memberExpr: Expression)
        : ScalarExpr option =
        match tryResolveColumnNameWithContext ctx memberExpr, memberExpr with
        | _, MemberAccess(ObjectColumn column, m) ->
            Some(ScalarExpr.Function(ScalarFunction.StructFieldByName, [ ScalarExpr.Column column; ScalarExpr.Literal(LiteralValue.String m.Name) ], LogicalTypes.tryOfClrType memberExpr.Type |> Option.defaultValue LogicalType.Unknown))
        | Some actualCol, _ -> Some(ScalarExpr.Column actualCol)
        | None, _ ->
            let held =
                match memberExpr with
                | MemberAccess(inner, m) when not (isNull inner) && not (isNullableValue m) && not (isNullableHasValue m) && not (NullSemantics.isFSharpOptional inner.Type) ->
                    tryHeldEntity ctx memberExpr
                    |> Option.orElseWith (fun () ->
                        tryHeldEntity ctx inner
                        |> Option.map (fun parent ->
                            let fieldType = LogicalTypes.tryOfClrType memberExpr.Type |> Option.defaultValue LogicalType.Unknown
                            ScalarExpr.Function(ScalarFunction.StructFieldByName, [ parent; ScalarExpr.Literal(LiteralValue.String m.Name) ], fieldType)))
                | _ -> None
            // A member of an object a method returns (`Pair(x.K).Item1`), which a callback gives as one struct: its field.
            let ofCallback =
                match memberExpr with
                | MemberAccess(inner, m) when
                    held.IsNone && not (isNull inner)
                    && (match unwrap inner with
                        | :? MethodCallExpression as call -> call.Method.DeclaringType <> typeof<System.Linq.Queryable> && call.Method.DeclaringType <> typeof<System.Linq.Enumerable>
                        | _ -> false)
                    && not (ClrTypeHelper.IsScalarType inner.Type) && not (typeof<System.Collections.IEnumerable>.IsAssignableFrom inner.Type)
                    ->
                    match eval ctx inner with
                    | Some((ScalarExpr.Udf _ | ScalarExpr.Window(ScalarExpr.Udf _, _, _, _)) as udf) ->
                        let fieldType = LogicalTypes.tryOfClrType memberExpr.Type |> Option.defaultValue LogicalType.Unknown
                        Some(ScalarExpr.Function(ScalarFunction.StructFieldByName, [ udf; ScalarExpr.Literal(LiteralValue.String m.Name) ], fieldType))
                    | _ -> None
                | _ -> None
            match memberExpr with
            | _ when held.IsSome -> held
            | _ when ofCallback.IsSome -> ofCallback
            // A member of `p.GetValueOrDefault()` of a Nullable struct (a tuple a method returns): the field where the struct is,
            // else the member's default. A value-type field of a struct that is there is never null, so the two are one Coalesce.
            | MemberAccess(MethodCall(getValue, target, []), m) when
                getValue.Name = "GetValueOrDefault" && not (isNull target) && not (isNull (Nullable.GetUnderlyingType target.Type))
                && not (ClrTypeHelper.IsScalarType target.Type)
                ->
                tryHeldEntity ctx target
                |> Option.orElseWith (fun () -> eval ctx target)
                |> Option.bind (fun held ->
                    let fieldType = LogicalTypes.tryOfClrType memberExpr.Type |> Option.defaultValue LogicalType.Unknown
                    let field = ScalarExpr.Function(ScalarFunction.StructFieldByName, [ held; ScalarExpr.Literal(LiteralValue.String m.Name) ], fieldType)
                    if memberExpr.Type.IsValueType && isNull (Nullable.GetUnderlyingType memberExpr.Type) then
                        if ClrTypeHelper.IsScalarType memberExpr.Type then
                            Some(ScalarExpr.Coalesce [ field; ScalarExprOps.toLiteral (Activator.CreateInstance memberExpr.Type) memberExpr.Type ])
                        else None
                    else Some field)
            | MemberAccess(inner, m) when isNullableValue m ->
                eval ctx inner

            | MemberAccess(inner, m) when not (isNull inner) && (optionCaseTest m).IsSome ->
                eval ctx inner |> Option.map (fun x -> ScalarExpr.Unary((if (optionCaseTest m).Value then UnaryOp.IsNotNull else UnaryOp.IsNull), x))

            // The case of a value option, which its patterns test: 0 for ValueNone, 1 for ValueSome.
            | MemberAccess(inner, m) when not (isNull inner) && m.Name = "Tag" && NullSemantics.isFSharpOptional inner.Type ->
                eval ctx inner
                |> Option.map (fun x ->
                    ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, x), ScalarExpr.Literal(LiteralValue.Int32 0), ScalarExpr.Literal(LiteralValue.Int32 1)))

            | MemberAccess(null, m) when m.DeclaringType = typeof<Math> || m.DeclaringType = typeof<MathF> ->
                match m.Name with
                | "PI" -> Some(ScalarExpr.Literal(LiteralValue.Float64 Math.PI))
                | "E" -> Some(ScalarExpr.Literal(LiteralValue.Float64 Math.E))
                | "Tau" -> Some(ScalarExpr.Literal(LiteralValue.Float64(Math.PI * 2.0)))
                | _ -> None

            | MemberAccess(target, m) when not (isNull target) && target.Type = typeof<string> && m.Name = "Length" ->
                // C# Length is an int (the engine counts in u32, which cannot be negated).
                eval ctx target |> Option.map (fun t -> ScalarExpr.Cast(ScalarExpr.Function(ScalarFunction.LenChars, [ t ], LogicalTypes.UInt32), LogicalTypes.Int32, false))

            | MemberAccess(target, m) when not (isNull target) && not (isNullableHasValue m) && ClrTypeHelper.IsTemporalType target.Type && target.Type <> typeof<TimeSpan> ->
                let t () = eval ctx target
                // The engine counts these in 8 or 16 bits, which `Month * 100` leaves; they are ints in C#.
                let part (fn: ScalarFunction) =
                    t () |> Option.map (fun x -> ScalarExpr.Cast(ScalarExpr.Function(fn, [ x ], LogicalTypes.Int16), LogicalTypes.Int32, false))

                // The engine counts these since the second, .NET since the millisecond and the microsecond.
                let beyond (fn: ScalarFunction) =
                    t () |> Option.map (fun x -> ScalarExpr.Binary(BinaryOp.Modulo, ScalarExpr.Function(fn, [ x ], LogicalTypes.Int32), ScalarExpr.Literal(LiteralValue.Int32 1000)))

                match m.Name with
                | "Year" -> t () |> Option.map (fun x -> ScalarExpr.Function(ScalarFunction.DtYear, [ x ], LogicalTypes.Int32))
                | "Month" -> part ScalarFunction.DtMonth
                | "Day" -> part ScalarFunction.DtDay
                | "DayOfYear" -> part ScalarFunction.DtOrdinalDay
                | "DayNumber" -> t () |> Option.map TemporalConstruction.dayNumberOf
                | "DayOfWeek" ->
                    t ()
                    |> Option.bind (fun dtH ->
                        let weekday = ScalarExpr.Function(ScalarFunction.DtWeekday, [ dtH ], LogicalTypes.Int8)
                        let weekdayInt = ScalarExpr.Cast(weekday, LogicalTypes.Int32, isStrict = false)
                        let day = ScalarExpr.Binary(BinaryOp.Modulo, weekdayInt, ScalarExpr.Literal(LiteralValue.Int32 7))
                        // Stored as any other enum is, beside constants and rows of the type.
                        match ScalarExprOps.tryEnumMapping typeof<DayOfWeek> with
                        | Some mapping -> Some(ScalarExpr.EnumConvert(EnumConversion.FromValue, day, mapping))
                        | None -> Some day)
                | "Hour" -> part ScalarFunction.DtHour
                | "Minute" -> part ScalarFunction.DtMinute
                | "Second" -> part ScalarFunction.DtSecond
                | "Millisecond" -> t () |> Option.map (fun x -> ScalarExpr.Function(ScalarFunction.DtMillisecond, [ x ], LogicalTypes.Int32))
                | "Microsecond" -> beyond ScalarFunction.DtMicrosecond
                | "Nanosecond" -> beyond ScalarFunction.DtNanosecond
                // A DateTime at midnight, not a date: it has hours, which `.Date.AddHours(8)` moves.
                | "Date" ->
                    t ()
                    |> Option.map (fun x ->
                        ScalarExpr.Cast(ScalarExpr.Function(ScalarFunction.DtDate, [ x ], LogicalTypes.Date), LogicalTypes.Datetime, false))
                | "TimeOfDay" -> t () |> Option.map TemporalConstruction.timeOfDay
                // The 100 ns ticks since 0001-01-01 (since midnight of a TimeOnly). A DateTimeOffset is a UTC instant: its
                // ticks are its UTC ticks.
                | "Ticks" when target.Type = typeof<TimeOnly> -> t () |> Option.map TemporalConstruction.ticksOfTime
                | "Ticks" when target.Type = typeof<DateTime> || target.Type = typeof<DateTimeOffset> -> t () |> Option.map TemporalConstruction.ticksOfDateTime
                | "UtcTicks" when target.Type = typeof<DateTimeOffset> -> t () |> Option.map TemporalConstruction.ticksOfDateTime
                // Its clock, UTC: a DateTime without a zone. Its offset is zero.
                | "DateTime" | "UtcDateTime" when target.Type = typeof<DateTimeOffset> ->
                    t () |> Option.map (fun x -> ScalarExpr.Cast(x, LogicalTypes.Datetime, false))
                | "Offset" when target.Type = typeof<DateTimeOffset> ->
                    t ()
                    |> Option.map (fun x ->
                        ScalarExpr.Conditional(
                            ScalarExpr.Unary(UnaryOp.IsNull, x),
                            ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Duration),
                            ScalarExpr.Literal(LiteralValue.TimeSpan TimeSpan.Zero)))
                | "TotalOffsetMinutes" when target.Type = typeof<DateTimeOffset> ->
                    t ()
                    |> Option.map (fun x ->
                        ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, x), ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Int32), ScalarExpr.Literal(LiteralValue.Int32 0)))
                | _ -> None

            | MemberAccess(target, m) when not (isNull target) && not (isNullableHasValue m) && target.Type = typeof<TimeSpan> ->
                let t () = eval ctx target

                // As .NET has them, of the span's ticks: a component is its whole count of the unit, truncated, with the
                // carry into the next unit removed; a total is the ticks as a double over the unit's (the engine's totals of
                // microseconds were a unit in the last place off).
                let ticks () = t () |> Option.map TemporalConstruction.ticksOfSpan
                let int64 (n: int64) = ScalarExpr.Literal(LiteralValue.Int64 n)
                let part (ticksPerUnit: int64) (unitsPerNext: int64 option) =
                    ticks ()
                    |> Option.map (fun x ->
                        let whole = ScalarExpr.Binary(BinaryOp.TruncatedDivide, x, int64 ticksPerUnit)
                        let value =
                            match unitsPerNext with
                            | Some n -> ScalarExpr.Binary(BinaryOp.Modulo, whole, int64 n)
                            | None -> whole
                        ScalarExpr.Cast(value, LogicalTypes.Int32, false))
                let total (op: BinaryOp) (factor: float) =
                    ticks ()
                    |> Option.map (fun x -> ScalarExpr.Binary(op, ScalarExpr.Cast(x, LogicalTypes.Float64, false), ScalarExpr.Literal(LiteralValue.Float64 factor)))
                let over (ticksPerUnit: int64) = total BinaryOp.Divide (float ticksPerUnit)

                match m.Name with
                | "Ticks" -> ticks ()
                | "TotalDays" -> over TimeSpan.TicksPerDay
                | "TotalHours" -> over TimeSpan.TicksPerHour
                | "TotalMinutes" -> over TimeSpan.TicksPerMinute
                | "TotalSeconds" -> over TimeSpan.TicksPerSecond
                | "TotalMilliseconds" -> over TimeSpan.TicksPerMillisecond
                | "TotalMicroseconds" -> over TimeSpan.TicksPerMicrosecond
                | "TotalNanoseconds" -> total BinaryOp.Multiply 100.0
                | "Days" -> part TimeSpan.TicksPerDay None
                | "Hours" -> part TimeSpan.TicksPerHour (Some 24L)
                | "Minutes" -> part TimeSpan.TicksPerMinute (Some 60L)
                | "Seconds" -> part TimeSpan.TicksPerSecond (Some 60L)
                | "Milliseconds" -> part TimeSpan.TicksPerMillisecond (Some 1000L)
                | "Microseconds" -> part TimeSpan.TicksPerMicrosecond (Some 1000L)
                | "Nanoseconds" -> ticks () |> Option.map (fun x -> ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.Multiply, ScalarExpr.Binary(BinaryOp.Modulo, x, int64 10L), int64 100L), LogicalTypes.Int32, false))
                | _ -> None

            // Translate Nullable<T>.HasValue directly to is_not_null()
            | MemberAccess(target, m) when isNullableHasValue m ->
                match eval ctx target with
                | Some colH -> Some(ScalarExpr.Unary(UnaryOp.IsNotNull, colH))
                | None ->
                    match ctx with
                    | TranslationContext.TupleJoin(pairParam, leftCols, _) ->
                        match isTupleAccess pairParam target with
                        | Some true ->
                            let columns = List.ofSeq leftCols
                            presenceProbe target.Type (fun m -> if List.contains m columns then Some m else None) columns
                            |> Option.map (fun x -> ScalarExpr.Unary(UnaryOp.IsNotNull, x))
                        | _ -> None
                    | _ ->
                        // A Nullable<struct> entity (an outer join's side, `(T?)x`): present when its row is.
                        tryResolveEntityNullTarget ctx target
                        |> Option.map (fun x -> ScalarExpr.Unary(UnaryOp.IsNotNull, x))

            | _ ->
                PartialEvaluator.tryEvaluate memberExpr
                |> Option.map (fun value -> ScalarExprOps.toLiteral value memberExpr.Type)