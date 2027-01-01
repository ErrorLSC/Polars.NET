namespace Kaminari.Samidare

open System
open System.Globalization
open System.Linq.Expressions
open System.Reflection
open Kaminari.Samidare.IR

/// .NET's methods that read a text as a number, a date, a time or a Guid (T.Parse, T.ParseExact, Convert.ToT), as ScalarFunction.ParsedText with the
/// styles, the formats and the culture each call has: for the engine that reads them by .NET's own methods.
[<RequireQualifiedAccess>]
module internal TextReadings =

    /// The name of a culture that reads texts as the one of that name does, and not by settings of its own.
    let private nameOf (ofTimes: bool) (culture: CultureInfo) : string option =
        let named = CultureInfo.GetCultureInfo culture.Name
        let sameNumbers () =
            let own, known = culture.NumberFormat, named.NumberFormat
            own.NegativeSign = known.NegativeSign && own.PositiveSign = known.PositiveSign
            && own.NumberDecimalSeparator = known.NumberDecimalSeparator && own.NumberGroupSeparator = known.NumberGroupSeparator
            && own.CurrencySymbol = known.CurrencySymbol && own.CurrencyDecimalSeparator = known.CurrencyDecimalSeparator && own.CurrencyGroupSeparator = known.CurrencyGroupSeparator
            && own.NaNSymbol = known.NaNSymbol && own.PositiveInfinitySymbol = known.PositiveInfinitySymbol && own.NegativeInfinitySymbol = known.NegativeInfinitySymbol
        let sameTimes () =
            let own, known = culture.DateTimeFormat, named.DateTimeFormat
            let same (part: DateTimeFormatInfo -> string array) = part own = part known
            own.Calendar.GetType() = known.Calendar.GetType() && own.Calendar.TwoDigitYearMax = known.Calendar.TwoDigitYearMax
            && own.DateSeparator = known.DateSeparator && own.TimeSeparator = known.TimeSeparator
            && own.AMDesignator = known.AMDesignator && own.PMDesignator = known.PMDesignator
            && same _.GetAllDateTimePatterns() && same _.DayNames && same _.AbbreviatedDayNames && same _.MonthNames && same _.AbbreviatedMonthNames
            && same _.MonthGenitiveNames && same _.AbbreviatedMonthGenitiveNames
        if Object.ReferenceEquals(culture, named) || (if ofTimes then sameTimes () else sameNumbers ()) then Some culture.Name else None

    let private integers = [ typeof<sbyte>; typeof<byte>; typeof<int16>; typeof<uint16>; typeof<int>; typeof<uint32>; typeof<int64>; typeof<uint64> ]

    /// The styles T.Parse reads a number by where it is given none.
    let private stylesOf (t: Type) : NumberStyles option =
        if List.contains t integers then Some NumberStyles.Integer
        elif t = typeof<decimal> then Some NumberStyles.Number
        elif t = typeof<float> || t = typeof<float32> then Some(NumberStyles.Float ||| NumberStyles.AllowThousands)
        else None

    let private isTime (t: Type) = t = typeof<DateTime> || t = typeof<DateTimeOffset> || t = typeof<DateOnly> || t = typeof<TimeOnly>

    let private isRead (t: Type) = isTime t || t = typeof<TimeSpan> || t = typeof<Guid> || (stylesOf t).IsSome

    /// The type a call reads a text as; None for a call that reads none.
    let private targetOf (m: MethodInfo) (args: Expression list) : Type option =
        let t = m.ReturnType
        match args with
        | text :: _ when
            m.IsStatic && text.Type = typeof<string> && isRead t
            && (m.DeclaringType = typeof<Convert> || m.DeclaringType = t && (m.Name = "Parse" || m.Name = "ParseExact"))
            ->
            Some t
        | _ -> None

    /// Whether `translate` knows the call: one it gives nothing for is then .NET's to make.
    let isReading (m: MethodInfo) (args: Expression list) = (targetOf m args).IsSome

    /// What a call reads of its text. None where the engine is not told all of it: a format or styles of the row, a provider that is no culture, or
    /// a culture with settings of its own.
    /// (A format no Guid has is .NET's to refuse.)
    let translate (eval: Expression -> ScalarExpr option) (m: MethodInfo) (args: Expression list) : ScalarExpr option =
        let parsed (reading: TextReading) (operands: ScalarExpr list) (t: Type) =
            LogicalTypes.tryOfClrType t
            |> Option.map (fun target ->
                match reading with
                | TextReading.Number(styles, culture) when t = typeof<decimal> -> ScalarExpr.Function(ScalarFunction.ParsedDecimal(styles, culture), operands @ [ ScalarExprOps.unguarded ], target)
                | _ -> ScalarExpr.Function(ScalarFunction.ParsedText reading, operands, target))
        match targetOf m args, args with
        | Some t, text :: rest when t = typeof<Guid> ->
            let format =
                match m.Name, rest with
                | "ParseExact", [ format ] ->
                    match PartialEvaluator.tryEvaluate format with
                    | Some(:? string as f) when f.Length = 1 && "DNBPXdnbpx".Contains f -> Some f
                    | _ -> None
                | "Parse", _ -> Some ""
                | _ -> None
            Option.map2 (fun format text -> parsed (TextReading.Guid format) [ text ] t) format (eval text) |> Option.flatten
        | Some t, [ text; numberBase ] when m.DeclaringType = typeof<Convert> && numberBase.Type = typeof<int> ->
            Option.map2 (fun text numberBase -> [ text; numberBase ]) (eval text) (eval numberBase) |> Option.bind (fun operands -> parsed TextReading.Digits operands t)
        | Some t, text :: rest ->
            let given = rest |> List.choose (fun e -> PartialEvaluator.tryEvaluate e |> Option.map (fun value -> e.Type, value))
            let culture =
                match given |> List.tryFind (fun (t, _) -> typeof<IFormatProvider>.IsAssignableFrom t) with
                | None | Some(_, null) -> Some CultureInfo.CurrentCulture
                | Some(_, (:? CultureInfo as culture)) -> Some culture
                | _ -> None
            let formats =
                match given |> List.tryFind (fun (t, _) -> t = typeof<string> || t = typeof<string array>) with
                | Some(_, (:? string as format)) -> [ format ]
                | Some(_, (:? (string array) as formats)) -> List.ofArray formats
                | _ -> []
            let isTold = given.Length = rest.Length && (m.Name <> "ParseExact" || not formats.IsEmpty && formats |> List.forall (isNull >> not))
            let reading =
                match culture |> Option.bind (nameOf (isTime t)) with
                | Some culture when isTold && isTime t ->
                    Some(TextReading.Time(formats, given |> List.tryPick (function _, (:? DateTimeStyles as styles) -> Some styles | _ -> None) |> Option.defaultValue DateTimeStyles.None, culture))
                | Some culture when isTold && t = typeof<TimeSpan> ->
                    Some(TextReading.Span(formats, given |> List.tryPick (function _, (:? TimeSpanStyles as styles) -> Some styles | _ -> None) |> Option.defaultValue TimeSpanStyles.None, culture))
                | Some culture when isTold ->
                    given |> List.tryPick (function _, (:? NumberStyles as styles) -> Some styles | _ -> None)
                    |> Option.orElse (stylesOf t)
                    |> Option.map (fun styles -> TextReading.Number(styles, culture))
                | _ -> None
            Option.map2 (fun reading text -> parsed reading [ text ] t) reading (eval text) |> Option.flatten
        | _ -> None
