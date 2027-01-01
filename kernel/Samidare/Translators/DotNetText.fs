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

    /// Whether the query is for an engine that gives .NET's own results to the last bit (the managed one: it calls nothing back).
    /// Another keeps its own functions where those differ in rare values alone.
    let managedEngine () = CompilationScope.TryCurrent |> Option.exists (fun scope -> not scope.Backend.CallsBack)

    /// The least and the greatest value of an integer type, each as one. (Not read of its fields, which a trimmed program does not keep.)
    let integerBounds (t: Type) : struct (obj * obj) =
        match Type.GetTypeCode t with
        | TypeCode.SByte -> struct (box SByte.MinValue, box SByte.MaxValue)
        | TypeCode.Byte -> struct (box Byte.MinValue, box Byte.MaxValue)
        | TypeCode.Int16 -> struct (box Int16.MinValue, box Int16.MaxValue)
        | TypeCode.UInt16 -> struct (box UInt16.MinValue, box UInt16.MaxValue)
        | TypeCode.Int32 -> struct (box Int32.MinValue, box Int32.MaxValue)
        | TypeCode.UInt32 -> struct (box UInt32.MinValue, box UInt32.MaxValue)
        | TypeCode.Int64 -> struct (box Int64.MinValue, box Int64.MaxValue)
        | TypeCode.UInt64 -> struct (box UInt64.MinValue, box UInt64.MaxValue)
        | _ -> invalidArg (nameof t) (t.Name + " is no integer type.")

    /// The type whose ToString a string concatenation or string.Format calls: a boxed operand's own type.
    let operandTextType (e: Expression) : Type =
        match e with
        | :? UnaryExpression as u when u.NodeType = ExpressionType.Convert && u.Type = typeof<obj> -> u.Operand.Type
        | :? ConstantExpression as c when c.Type = typeof<obj> && not (isNull c.Value) && managedEngine () -> c.Value.GetType()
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
        || t = typeof<DateTime> || t = typeof<DateTimeOffset> || t = typeof<DateOnly> || t = typeof<TimeOnly>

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
    let private tryWholeDateText (culture: CultureInfo) (format: string) (s: ScalarExpr) : ScalarExpr option =
        match CompilationScope.TryCurrent with
        | Some scope when scope.Backend.IsDateTextSupported(format, culture.Name) ->
            Some(ScalarExpr.Function(ScalarFunction.DtToText(format, culture.Name), [ s ], LogicalTypes.String))
        | _ -> None

    /// A part of a custom date and time format: text the backend writes (a custom format of its own), or a fraction of a
    /// second of `digits` digits, cut (not rounded), with its trailing zeros dropped when `trimmed` ("F"), and with them a
    /// '.' just before it when `point` (.NET drops the point before an "F" fraction of zero).
    type private DatePart =
        | DateFormat of string
        | Fraction of digits: int * trimmed: bool * point: bool

    /// A custom date and time format as its parts: each run of 'f' or 'F' (outside quotes and escapes) of other than 3 or 6
    /// 'f's is a Fraction. None for a run of more than 7 (.NET throws FormatException) or an "F" run after a '.' that is
    /// quoted or escaped.
    let private dateParts (format: string) : DatePart list option =
        let parts = ResizeArray<DatePart>()
        let text = Text.StringBuilder()
        // Whether the text ends with a '.' of the format itself, not quoted or escaped.
        let mutable plainPoint = false
        let mutable failed = false
        let mutable i = 0
        let flush () =
            if text.Length > 0 then
                parts.Add(DateFormat(text.ToString()))
                text.Clear() |> ignore
        while i < format.Length && not failed do
            let c = format.[i]
            match c with
            | '\'' | '"' ->
                let close = format.IndexOf(c, i + 1)
                let close = if close < 0 then format.Length - 1 else close
                text.Append(format, i, close - i + 1) |> ignore
                plainPoint <- false
                i <- close + 1
            | '\\' when i + 1 < format.Length ->
                text.Append(format, i, 2) |> ignore
                plainPoint <- false
                i <- i + 2
            | 'f' | 'F' ->
                let mutable run = 1
                while i + run < format.Length && format.[i + run] = c do
                    run <- run + 1
                if run > 7 then
                    failed <- true
                elif c = 'f' && (run = 3 || run = 6) then
                    text.Append(c, run) |> ignore
                    plainPoint <- false
                else
                    let point = c = 'F' && plainPoint
                    // A quoted or escaped '.' just before is a point .NET drops too: left to .NET.
                    let endsWith (tail: string) = text.Length >= tail.Length && text.ToString(text.Length - tail.Length, tail.Length) = tail
                    if c = 'F' && not point && (endsWith "." || endsWith ".'" || endsWith ".\"") then failed <- true
                    if point then text.Length <- text.Length - 1
                    flush ()
                    parts.Add(Fraction(run, (c = 'F'), point))
                    plainPoint <- false
                i <- i + run
            | _ ->
                text.Append c |> ignore
                plainPoint <- c = '.'
                i <- i + 1
        flush ()
        if failed then None else Some(List.ofSeq parts)

    /// `value.ToString(format, culture)` of a date or time by a custom format: the parts the backend writes natively, and
    /// the fractions of a second of other than 3 or 6 digits from its nanoseconds. None where a part is not native.
    let private tryDateText (culture: CultureInfo) (format: string) (s: ScalarExpr) : ScalarExpr option =
        match dateParts format with
        | Some [ DateFormat whole ] -> tryWholeDateText culture whole s
        | Some parts when parts |> List.exists (function Fraction _ -> true | DateFormat _ -> false) ->
            let literal (t: string) = ScalarExpr.Literal(LiteralValue.String t)
            let fraction (digits: int) (trimmed: bool) (point: bool) =
                let nanos = ScalarExpr.Cast(ScalarExpr.Function(ScalarFunction.DtNanosecond, [ s ], LogicalTypes.Int64), LogicalTypes.Int64, false)
                let cut = ScalarExpr.Binary(BinaryOp.TruncatedDivide, nanos, ScalarExpr.Literal(LiteralValue.Int64(pown 10L (9 - digits))))
                let padded = ScalarExpr.Function(ScalarFunction.PadStart, [ ScalarExpr.Cast(cut, LogicalTypes.String, false); ScalarExpr.Literal(LiteralValue.Int32 digits); literal "0" ], LogicalTypes.String)
                if not trimmed then
                    padded
                else
                    let kept = ScalarExpr.Function(ScalarFunction.StripEnd, [ padded; literal "0" ], LogicalTypes.String)
                    if point then ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Eq, kept, literal ""), literal "", ScalarExpr.Binary(BinaryOp.StringConcat, literal ".", kept))
                    else kept
            let written =
                parts
                |> List.map (function
                    | DateFormat part -> tryWholeDateText culture part s
                    | Fraction(digits, trimmed, point) -> Some(fraction digits trimmed point))
            if written |> List.forall Option.isSome then
                let text = ScalarExpr.Function(ScalarFunction.ConcatString, literal "" :: (written |> List.map Option.get), LogicalTypes.String)
                Some(ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, s), ScalarExpr.Literal(LiteralValue.Null LogicalTypes.String), text))
            else
                None
        | _ -> tryWholeDateText culture format s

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
        | "O" | "o" -> invariant "yyyy-MM-ddTHH:mm:ss.fffffffzzz"
        | _ when format.Length = 1 -> None
        | _ -> own format

    /// The text of the values `s`, of type `t`, by a callback into .NET under `culture`.
    let private textByCallback (culture: CultureInfo) (t: Type) (s: ScalarExpr) : ScalarExpr option =
        if SamidareConfig.DisallowUdfPushdown then
            None
        else
            let text = Func<obj, obj>(function :? IFormattable as v -> box (v.ToString(null, culture)) | v -> if isNull v then null else box (v.ToString()))
            let callback = ArrowUdfBatchAdapter.CreateSingle(text, t, typeof<string>)
            CompilationScope.Current.RecordCall("ToString", t.Name, $"ToString: the text of a {t.Name}")
            Some(ScalarExpr.Udf("ToString", [ s ], LogicalTypes.String, UdfInvoker.SingleBatch(box callback, typeof<string>)))

    /// The translated value `s`, of type `t`, as .NET's ToString() writes it under `culture`, for a string
    /// concatenation, string.Format or ToString: floating values as .NET lays out their shortest round-trip digits;
    /// integers and decimals with the culture's signs and separator (a decimal keeps its column's scale, where .NET keeps
    /// each value's own); booleans as "True" / "False"; dates and times by the culture's general patterns (G, d, t; a DateTimeOffset's with its offset).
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
        elif t = typeof<DateTimeOffset> then
            dated (culture.DateTimeFormat.ShortDatePattern + " " + culture.DateTimeFormat.LongTimePattern + " zzz")
        elif t = typeof<TimeSpan> || t = typeof<Guid> then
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

    /// `value.ToString("P<digits>", culture)` of a number of type `t` (the culture's PercentDecimalDigits for "P" alone): a
    /// double or float is its exact binary value times 100 rounded to the digits, ties to even, its sign the sign bit's; a
    /// decimal times 100 rounds halves away from zero; an integer times 100 is exact. None for another format or type, or
    /// more digits than surely fit (16 for decimals and integers, 999 for floating values).
    let private tryPercent (culture: CultureInfo) (t: Type) (format: string) (s: ScalarExpr) : ScalarExpr option =
        let nf = culture.NumberFormat
        let digits =
            if format.Length = 1 then Some nf.PercentDecimalDigits
            else
                match Int32.TryParse(format.AsSpan 1, NumberStyles.None, CultureInfo.InvariantCulture) with
                | true, n -> Some n
                | _ -> None
        let text (digits: int) (value: ScalarExpr) =
            let symbols = { symbolsOf culture with DecimalSeparator = nf.PercentDecimalSeparator }
            let layout =
                { Symbol = nf.PercentSymbol; GroupSeparator = nf.PercentGroupSeparator; Sizes = List.ofArray nf.PercentGroupSizes
                  PositivePattern = nf.PercentPositivePattern; NegativePattern = nf.PercentNegativePattern }
            Some(ScalarExpr.Function(ScalarFunction.PercentText(digits, symbols, layout), [ value ], LogicalTypes.String))
        let hundred (value: ScalarExpr) = ScalarExpr.Binary(BinaryOp.Multiply, value, ScalarExpr.Literal(LiteralValue.Int32 100))
        match digits with
        | Some digits when (t = typeof<double> || t = typeof<float32>) && digits <= 999 -> text digits s
        | Some digits when t = typeof<decimal> && digits <= 16 ->
            let rounded = ScalarExpr.Function(ScalarFunction.Round RoundMode.HalfAwayFromZero, [ hundred s; ScalarExpr.Literal(LiteralValue.Int32 digits) ], LogicalType.Unknown)
            text digits (ScalarExpr.Cast(rounded, LogicalTypes.decimalOf 38 digits, false))
        | Some digits when isInteger t && digits <= 16 -> text digits (ScalarExpr.Cast(hundred (ScalarExpr.Cast(s, LogicalTypes.decimalOf 38 0, false)), LogicalTypes.decimalOf 38 digits, false))
        | _ -> None

    /// `value.ToString("F<digits>" or "N<digits>", culture)` of a number of type `t`: a double or float is its exact
    /// binary value rounded to the digits, ties to even, its sign the sign bit's (-0.001 is "-0.00"), as .NET writes it; a
    /// decimal rounds halves away from zero; an integer is its digits and zeros. "N" groups the digits before the
    /// separator and places a negative sign by the culture; "P" as tryPercent writes it. None for another format or type,
    /// or more digits than surely fit (18 for decimals and integers, 999 for floating values).
    let tryFixedPoint (culture: CultureInfo) (t: Type) (format: string) (s: ScalarExpr) : ScalarExpr option =
        let t = core t
        let text (digits: int) (grouped: bool) (value: ScalarExpr) =
            let nf = culture.NumberFormat
            let grouping =
                if grouped then Some { Separator = nf.NumberGroupSeparator; Sizes = List.ofArray nf.NumberGroupSizes; NegativePattern = nf.NumberNegativePattern }
                else None
            Some(ScalarExpr.Function(ScalarFunction.FixedText(digits, symbolsOf culture, grouping), [ value ], LogicalTypes.String))
        match fixedFormat culture format with
        | _ when not (String.IsNullOrEmpty format) && "Pp".Contains format.[0] -> tryPercent culture t format s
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

    /// Whether a format string is a standard numeric one: a letter and up to nine digits (any other letter is no custom
    /// format either: .NET throws FormatException for it).
    let isStandardNumberFormat (format: string) =
        format.Length >= 1 && format.Length <= 10 && Char.IsAsciiLetter format.[0] && format |> Seq.skip 1 |> Seq.forall Char.IsAsciiDigit

    /// The sections of a custom numeric format, split at each ';' outside quotes and escapes. None for more than three.
    let private formatSections (format: string) : string list option =
        let sections = ResizeArray<string>()
        let current = Text.StringBuilder()
        let mutable i = 0
        let mutable quote = '\000'
        while i < format.Length do
            let c = format.[i]
            if quote <> '\000' then
                if c = quote then quote <- '\000'
                current.Append c |> ignore
            elif c = '\\' && i + 1 < format.Length then
                current.Append(c).Append(format.[i + 1]) |> ignore
                i <- i + 1
            elif c = '\'' || c = '"' then
                quote <- c
                current.Append c |> ignore
            elif c = ';' then
                sections.Add(current.ToString())
                current.Clear() |> ignore
            else
                current.Append c |> ignore
            i <- i + 1
        sections.Add(current.ToString())
        if sections.Count > 3 then None else Some(List.ofSeq sections)

    /// One section of a custom numeric format, as .NET reads it: text, then integer placeholders ('0', '#', ',' between them
    /// grouping), a '.' and fraction placeholders, then text; ',' right before the point or the end of the integer digits
    /// scales by 1000, '%' by 100 and '‰' by 1000 (written as the culture's symbols); quoted and escaped characters are
    /// text. None for what this does not write as .NET does: an exponent ("0E+00"), placeholders after text that follows
    /// digits ("0 0", "0-0"), a second point, an unterminated quote or a lone backslash.
    let private numberSection (nf: NumberFormatInfo) (section: string) : NumberSection option =
        let prefix, suffix = Text.StringBuilder(), Text.StringBuilder()
        // 0 text before the digits, 1 integer digits, 2 fraction digits, 3 text after the digits.
        let mutable state = 0
        let mutable integer, firstZero, fraction, minFraction = 0, -1, 0, 0
        let mutable grouped, scale, commas, digits, failed = false, 0, 0, false, false
        let text (s: string) = (if state = 0 then prefix else suffix).Append s |> ignore
        let endDigits () =
            if state = 1 && integer > 0 then scale <- scale - 3 * commas
            commas <- 0
            if state = 1 || state = 2 then state <- 3
        let mutable i = 0
        while i < section.Length && not failed do
            let c = section.[i]
            match c with
            | '0' | '#' ->
                match state with
                | 0 | 1 ->
                    if commas > 0 && integer > 0 then grouped <- true
                    commas <- 0
                    if c = '0' && firstZero < 0 then firstZero <- integer
                    integer <- integer + 1
                    state <- 1
                | 2 ->
                    fraction <- fraction + 1
                    if c = '0' then minFraction <- fraction
                | _ -> failed <- true
                digits <- true
            | '.' ->
                if state <= 1 then
                    if integer > 0 then scale <- scale - 3 * commas
                    commas <- 0
                    state <- 2
                    // A point writes digits as '#' would, with no placeholder around it.
                    digits <- true
                else
                    failed <- true
            | ',' -> if state = 1 then commas <- commas + 1 elif state = 3 then failed <- true
            | '%' | '‰' ->
                endDigits ()
                scale <- scale + (if c = '%' then 2 else 3)
                text (if c = '%' then nf.PercentSymbol else nf.PerMilleSymbol)
            | ('E' | 'e') when i + 1 < section.Length && "+-0".Contains section.[i + 1] -> failed <- true
            | '\\' ->
                if i + 1 < section.Length then
                    endDigits ()
                    text (string section.[i + 1])
                    i <- i + 1
                else
                    failed <- true
            | '\'' | '"' ->
                match section.IndexOf(c, i + 1) with
                | -1 -> failed <- true
                | close ->
                    endDigits ()
                    text (section.Substring(i + 1, close - i - 1))
                    i <- close
            | other ->
                endDigits ()
                text (string other)
            i <- i + 1
        if state = 1 && integer > 0 then scale <- scale - 3 * commas
        if failed then
            None
        else
            Some
                { Prefix = prefix.ToString(); Suffix = suffix.ToString(); MinInteger = (if firstZero < 0 then 0 else integer - firstZero)
                  MinFraction = minFraction; MaxFraction = fraction; Grouped = grouped; Scale = scale; HasDigits = digits }

    /// `value.ToString(customFormat, culture)` of a number of type `t` ("0.00", "#,##0.##", "0000", "0.0%",
    /// "#,##0.00;(#,##0.00);'-'"): ScalarFunction.CustomNumberText. An empty second or third section is left out (a
    /// negative value takes the first with a sign; zero the first). None for a standard format, another type, or a section
    /// numberSection refuses.
    let tryCustomNumber (culture: CultureInfo) (t: Type) (format: string) (s: ScalarExpr) : ScalarExpr option =
        let t = core t
        let nf = culture.NumberFormat
        if String.IsNullOrEmpty format || isStandardNumberFormat format || not (t = typeof<double> || t = typeof<float32> || t = typeof<decimal> || isInteger t) then
            None
        else
            formatSections format
            |> Option.bind (fun sections ->
                let parsed = sections |> List.map (fun section -> if section = "" then Some None else numberSection nf section |> Option.map Some)
                if parsed |> List.exists Option.isNone then
                    None
                else
                    let parsed = parsed |> List.map Option.get
                    let empty = { Prefix = ""; Suffix = ""; MinInteger = 0; MinFraction = 0; MaxFraction = 0; Grouped = false; Scale = 0; HasDigits = false }
                    let at (i: int) = if i < parsed.Length then parsed.[i] else None
                    let pattern = { Positive = at 0 |> Option.defaultValue empty; Negative = at 1; Zero = at 2 }
                    let grouping = { Separator = nf.NumberGroupSeparator; Sizes = List.ofArray nf.NumberGroupSizes; NegativePattern = nf.NumberNegativePattern }
                    Some(ScalarExpr.Function(ScalarFunction.CustomNumberText(pattern, symbolsOf culture, grouping), [ s ], LogicalTypes.String)))

    /// `value.ToString(format, culture)` of a date or time of type `t`; None where the engine does not write it as .NET.
    let tryFormattedDate (culture: CultureInfo) (t: Type) (format: string) (s: ScalarExpr) : ScalarExpr option =
        if not (isDateOrTime t) then None
        elif String.IsNullOrEmpty format then asDotNetText culture t s
        else tryCustomFormat culture t format |> Option.bind (fun (culture, pattern) -> tryDateText culture pattern s)
