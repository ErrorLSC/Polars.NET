namespace Kaminari.Samidare

open System
open System.Globalization
open System.Linq.Expressions
open Kaminari.Samidare.Config
open Kaminari.Samidare.IR
open Kaminari.Sazanami.Data.Udf

/// .NET's text of a value (ToString(), the text a string concatenation, string.Format or Convert.ToString writes)
/// under a culture, for the types an engine can write as .NET does. The culture is the thread's current culture when
/// the query is compiled (part of the plan cache key), or the provider a call names.
[<AutoOpen>]
module internal DotNetText =

    /// The type whose ToString a string concatenation or string.Format calls: a boxed operand's own type.
    let operandTextType (e: Expression) : Type =
        match e with
        | :? UnaryExpression as u when u.NodeType = ExpressionType.Convert && u.Type = typeof<obj> -> u.Operand.Type
        | _ -> e.Type

    let private core (t: Type) = match Nullable.GetUnderlyingType t with null -> t | u -> u

    let private isInteger (t: Type) =
        match Type.GetTypeCode t with
        | TypeCode.SByte | TypeCode.Byte | TypeCode.Int16 | TypeCode.UInt16 | TypeCode.Int32 | TypeCode.UInt32
        | TypeCode.Int64 | TypeCode.UInt64 -> not t.IsEnum
        | _ -> false

    /// Whether ToString() of a value of type `t` (or its Nullable) translates natively.
    let isTextType (t: Type) =
        let t = core t
        t = typeof<double> || t = typeof<float32> || t = typeof<decimal> || t = typeof<bool> || isInteger t
        || t = typeof<DateTime> || t = typeof<DateOnly> || t = typeof<TimeOnly>

    /// The culture an IFormatProvider argument names, when it is a constant culture.
    let tryCultureOf (provider: Expression) : CultureInfo option =
        match PartialEvaluator.tryEvaluate provider with
        | Some(:? CultureInfo as culture) -> Some culture
        | _ -> None

    let private symbolsOf (culture: CultureInfo) =
        let nf = culture.NumberFormat
        {
            NegativeSign = nf.NegativeSign
            PositiveSign = nf.PositiveSign
            DecimalSeparator = nf.NumberDecimalSeparator
            NaN = nf.NaNSymbol
            PositiveInfinity = nf.PositiveInfinitySymbol
            NegativeInfinity = nf.NegativeInfinitySymbol
        }

    /// The text of a date or time (a column of type `t`) in a custom format of `culture`, where the backend writes it as
    /// .NET does (calendars, names, specifiers it may not have).
    let private tryDateText (culture: CultureInfo) (format: string) (s: ScalarExpr) : ScalarExpr option =
        match CompilationScope.TryCurrent with
        | Some scope when scope.Backend.IsDateTextSupported(format, culture.Name) ->
            Some(ScalarExpr.Function(ScalarFunction.DtToText(format, culture.Name), [ s ], LogicalTypes.String))
        | _ -> None

    let private isDateOrTime (t: Type) =
        t = typeof<DateTime> || t = typeof<DateTimeOffset> || t = typeof<DateOnly> || t = typeof<TimeOnly>

    /// The custom format, and the culture that reads it, a format string of a date or time type stands for: a one-letter
    /// (standard) format's own, any other format itself. None for a standard format the type does not have and for "U",
    /// which converts to another zone.
    let tryCustomFormat (culture: CultureInfo) (t: Type) (format: string) : (CultureInfo * string) option =
        let patterns = culture.DateTimeFormat
        let own pattern = Some(culture, pattern)
        let invariant pattern = Some(CultureInfo.InvariantCulture, pattern)
        let date, time = t <> typeof<TimeOnly>, t <> typeof<DateOnly>
        match format with
        | "d" when date -> own patterns.ShortDatePattern
        | "D" when date -> own patterns.LongDatePattern
        | "t" when time -> own patterns.ShortTimePattern
        | "T" when time -> own patterns.LongTimePattern
        | "M" | "m" when date -> own patterns.MonthDayPattern
        | "Y" | "y" when date -> own patterns.YearMonthPattern
        | "f" when date && time -> own (patterns.LongDatePattern + " " + patterns.ShortTimePattern)
        | "F" when date && time -> own patterns.FullDateTimePattern
        | "g" when date && time -> own (patterns.ShortDatePattern + " " + patterns.ShortTimePattern)
        | "G" when date && time -> own (patterns.ShortDatePattern + " " + patterns.LongTimePattern)
        | "s" when date && time -> invariant "yyyy-MM-ddTHH:mm:ss"
        | "u" when date && time -> invariant "yyyy-MM-dd HH:mm:ssZ"
        | "R" | "r" when date && time -> invariant "ddd, dd MMM yyyy HH:mm:ss 'GMT'"
        | "R" | "r" when date -> invariant "ddd, dd MMM yyyy"
        | "R" | "r" -> invariant "HH:mm:ss"
        | "O" | "o" when not time -> invariant "yyyy-MM-dd"
        | "O" | "o" when not date -> invariant "HH:mm:ss.fffffff"
        | "O" | "o" when t = typeof<DateTime> -> invariant "yyyy-MM-ddTHH:mm:ss.fffffff"
        | _ when format.Length = 1 -> None
        | _ -> own format

    /// The text of the values `s`, of type `t`, by a callback into .NET under `culture`.
    let private textByCallback (culture: CultureInfo) (t: Type) (s: ScalarExpr) : ScalarExpr option =
        if SamidareConfig.DisallowUdfPushdown then
            None
        else
            let text = Func<obj, obj>(function :? IFormattable as v -> box (v.ToString(null, culture)) | v -> if isNull v then null else box (v.ToString()))
            let callback = ArrowUdfBatchAdapter.CreateSingle(text, t, typeof<string>)
            ArrowUdfBatchAdapter.WarnUdfDetected("ToString", t.Name)
            CompilationScope.Current.RecordUdf(sprintf "ToString: the text of a %s" t.Name)
            Some(ScalarExpr.Udf("ToString", [ s ], LogicalTypes.String, UdfInvoker.SingleBatch(box callback, typeof<string>)))

    /// The translated value `s`, of type `t`, as .NET's ToString() writes it under `culture`, for a string
    /// concatenation, string.Format or ToString: floating values as .NET lays out their shortest round-trip digits;
    /// integers and decimals with the culture's signs and separator (a decimal keeps its column's scale, where .NET keeps
    /// each value's own); booleans as "True" / "False"; dates and times by the culture's general patterns (G, d, t).
    /// A callback writes the text the engine cannot (a TimeSpan, a Guid, a DateTimeOffset, a culture's own calendar or
    /// names); None where callbacks are disallowed. Values of other types are left as they are.
    let asDotNetText (culture: CultureInfo) (t: Type) (s: ScalarExpr) : ScalarExpr option =
        let t = core t
        let symbols = symbolsOf culture
        let replace (from: string) (into: string) (e: ScalarExpr) =
            if from = into then e
            else
                ScalarExpr.Function(
                    ScalarFunction.ReplaceAll,
                    [ e; ScalarExpr.Literal(LiteralValue.String from); ScalarExpr.Literal(LiteralValue.String into); ScalarExpr.Literal(LiteralValue.Bool true) ],
                    LogicalTypes.String)
        let asText (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.String, false)
        let dated (format: string) = tryDateText culture format s |> Option.orElseWith (fun () -> textByCallback culture t s)
        if t = typeof<double> || t = typeof<float32> then
            Some(ScalarExpr.Function(ScalarFunction.FloatToText symbols, [ s ], LogicalTypes.String))
        elif t = typeof<bool> then
            let text (value: string) = ScalarExpr.Literal(LiteralValue.String value)
            // A null is neither, and has no text.
            Some(ScalarExpr.Conditional(s, text "True", ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.Not, s), text "False", ScalarExpr.Literal(LiteralValue.Null LogicalTypes.String))))
        elif isInteger t then
            Some(asText s |> replace "-" symbols.NegativeSign)
        elif t = typeof<decimal> then
            // The separator first: a negative sign may hold a dot.
            Some(asText s |> replace "." symbols.DecimalSeparator |> replace "-" symbols.NegativeSign)
        elif t = typeof<DateTime> then
            dated (culture.DateTimeFormat.ShortDatePattern + " " + culture.DateTimeFormat.LongTimePattern)
        elif t = typeof<DateOnly> then
            dated culture.DateTimeFormat.ShortDatePattern
        elif t = typeof<TimeOnly> then
            dated culture.DateTimeFormat.ShortTimePattern
        elif t = typeof<TimeSpan> || t = typeof<DateTimeOffset> || t = typeof<Guid> then
            textByCallback culture t s
        else
            Some s

    /// The digits and grouping a standard "F" or "N" format asks for (`F2`, `n`, `N02`): the number after the letter, or the
    /// culture's NumberDecimalDigits for the letter alone; whether it groups the digits (N). None for another format.
    let private fixedFormat (culture: CultureInfo) (format: string) : (int * bool) option =
        if String.IsNullOrEmpty format || not ("FfNn".Contains format.[0]) then
            None
        else
            let grouped = Char.ToUpperInvariant format.[0] = 'N'
            if format.Length = 1 then
                Some(culture.NumberFormat.NumberDecimalDigits, grouped)
            else
                match Int32.TryParse(format.AsSpan 1, NumberStyles.None, CultureInfo.InvariantCulture) with
                | true, n -> Some(n, grouped)
                | _ -> None

    /// `value.ToString("F<digits>" or "N<digits>", culture)` of a number of type `t`: a double or float is its exact
    /// binary value rounded to the digits, ties to even, its sign the sign bit's (-0.001 is "-0.00"), as .NET writes it; a
    /// decimal rounds halves away from zero; an integer is its digits and zeros. "N" groups the digits before the
    /// separator and places a negative sign by the culture. None for another format or type, or more digits than surely
    /// fit (18 for decimals and integers, 999 for floating values).
    let tryFixedPoint (culture: CultureInfo) (t: Type) (format: string) (s: ScalarExpr) : ScalarExpr option =
        let t = core t
        let text (digits: int) (grouped: bool) (value: ScalarExpr) =
            let nf = culture.NumberFormat
            let grouping =
                if grouped then Some { Separator = nf.NumberGroupSeparator; Sizes = List.ofArray nf.NumberGroupSizes; NegativePattern = nf.NumberNegativePattern }
                else None
            Some(ScalarExpr.Function(ScalarFunction.FixedText(digits, symbolsOf culture, grouping), [ value ], LogicalTypes.String))
        match fixedFormat culture format with
        | Some(digits, grouped) when (t = typeof<double> || t = typeof<float32>) && digits <= 999 -> text digits grouped s
        | Some(digits, grouped) when t = typeof<decimal> && digits <= 18 ->
            let rounded = ScalarExpr.Function(ScalarFunction.Round RoundMode.HalfAwayFromZero, [ s; ScalarExpr.Literal(LiteralValue.Int32 digits) ], LogicalType.Unknown)
            text digits grouped (ScalarExpr.Cast(rounded, LogicalTypes.decimalOf 38 digits, false))
        | Some(digits, grouped) when isInteger t && digits <= 18 -> text digits grouped (ScalarExpr.Cast(s, LogicalTypes.decimalOf 38 digits, false))
        | _ -> None

    /// The letter and precision of a standard "E", "G" or "R" format (`E2`, `g`, `R`): "E" alone has 6 digits; "G", "G0"
    /// and "R" are the shortest round-trip form (precision 0, "R" as "G"). None for another format, "R" with digits, or
    /// more than 999 digits.
    let private scientificFormat (format: string) : (char * int) option =
        if String.IsNullOrEmpty format || not ("EeGgRr".Contains format.[0]) then
            None
        elif format.Length = 1 then
            Some(
                match format.[0] with
                | 'E' | 'e' as letter -> letter, 6
                | 'R' -> 'G', 0
                | 'r' -> 'g', 0
                | letter -> letter, 0)
        elif "Rr".Contains format.[0] then
            None
        else
            match Int32.TryParse(format.AsSpan 1, NumberStyles.None, CultureInfo.InvariantCulture) with
            | true, n when n <= 999 -> Some(format.[0], n)
            | _ -> None

    /// `value.ToString("E<precision>" | "G<precision>" | "R", culture)` of a double or float: the exact binary value's
    /// digits, ties to even, laid out as .NET does (ScalarFunction.FloatScientific). None for another format or type, and
    /// for a float's precision beyond 9.
    let tryScientific (culture: CultureInfo) (t: Type) (format: string) (s: ScalarExpr) : ScalarExpr option =
        let t = core t
        match scientificFormat format with
        | Some(letter, precision) when t = typeof<double> || (t = typeof<float32> && precision <= 9) ->
            Some(ScalarExpr.Function(ScalarFunction.FloatScientific(letter, precision, symbolsOf culture), [ s ], LogicalTypes.String))
        | _ -> None

    /// `value.ToString(format, culture)` of a date or time of type `t`; None where the engine does not write it as .NET.
    let tryFormattedDate (culture: CultureInfo) (t: Type) (format: string) (s: ScalarExpr) : ScalarExpr option =
        if not (isDateOrTime t) then None
        elif String.IsNullOrEmpty format then asDotNetText culture t s
        else tryCustomFormat culture t format |> Option.bind (fun (culture, pattern) -> tryDateText culture pattern s)
