namespace Kaminari.Samidare

open Kaminari.Samidare.IR
open System
open System.Globalization
open System.Text
open System.Reflection
open System.Linq.Expressions
open System.Text.RegularExpressions

[<AutoOpen>]
module internal StringTemporalTranslator =

    /// How a comparison treats case: exactly; as OrdinalIgnoreCase, by .NET's ordinal folding (a kernel's, exact);
    /// or as a culture's comparison ignoring case (the culture ones and the `ignoreCase` overloads), by the engine's
    /// lower case: the culture's linguistic rules are not the engine's (documented).
    [<RequireQualifiedAccess>]
    type private CaseRule =
        | Exact
        | Ordinal
        | Culture

    let private caseRuleOf (comparison: StringComparison) =
        match comparison with
        | StringComparison.OrdinalIgnoreCase -> CaseRule.Ordinal
        | StringComparison.InvariantCultureIgnoreCase
        | StringComparison.CurrentCultureIgnoreCase -> CaseRule.Culture
        | _ -> CaseRule.Exact

    /// The case rule of a comparison argument: a StringComparison, or an `ignoreCase` flag.
    let private tryEvaluateCaseRule (compExpr: Expression) : CaseRule option =
        match PartialEvaluator.tryEvaluate compExpr with
        | Some(:? StringComparison as sc) -> Some(caseRuleOf sc)
        | Some(:? bool as ignoreCase) -> Some(if ignoreCase then CaseRule.Culture else CaseRule.Exact)
        | Some other ->
            try
                Some(caseRuleOf (LanguagePrimitives.EnumOfValue<int, StringComparison>(Convert.ToInt32 other)))
            with ConversionFailure ->
                None
        | None -> None

    /// A text as `rule` compares it.
    let private underRule (rule: CaseRule) (e: ScalarExpr) : ScalarExpr =
        match rule with
        | CaseRule.Exact -> e
        | CaseRule.Ordinal -> ScalarExpr.Function(ScalarFunction.FoldOrdinal, [ e ], LogicalTypes.String)
        | CaseRule.Culture -> ScalarExpr.Function(ScalarFunction.ToLower, [ e ], LogicalTypes.String)

    let private tryExtractCharSet (expr: Expression) : char array option =
        match unwrap expr with
        | :? NewArrayExpression as nae when nae.NodeType = ExpressionType.NewArrayInit ->
            let chars =
                nae.Expressions
                |> Seq.choose (fun e ->
                    match PartialEvaluator.tryEvaluate e with
                    | Some(:? char as c) -> Some c
                    | Some(:? string as s) when s.Length = 1 -> Some s.[0]
                    | _ -> None)
                |> Seq.toArray
            if chars.Length = nae.Expressions.Count then Some chars else None
        | other ->
            match PartialEvaluator.tryEvaluate other with
            | Some(:? (char array) as ca) -> Some ca
            | Some(:? string as s) -> Some(s.ToCharArray())
            | Some(:? (string array) as sa) ->
                let chars = sa |> Array.choose (fun s -> if s.Length = 1 then Some s.[0] else None)
                if chars.Length = sa.Length then Some chars else None
            | _ -> None

    let private buildCharClassRegex (chars: char array) : string =
        let escaped = chars |> Array.map (fun c -> Regex.Escape(string c))
        "(" + String.concat "|" escaped + ")"


    /// Characters of a text that the engine keeps as text: the text, or Take / TakeLast / Reverse of such characters
    /// (translated as text functions). Other operators over characters (Skip, Where) make a list of them.
    let rec internal isTextChars (e: Expression) =
        e.Type = typeof<string>
        || (match e with
            | MethodCall(m, null, [ source; count ]) when
                m.DeclaringType = typeof<System.Linq.Enumerable> && (m.Name = "Take" || m.Name = "TakeLast") && count.Type = typeof<int>
                ->
                isTextChars source
            | MethodCall(m, null, [ source ]) when m.DeclaringType = typeof<System.Linq.Enumerable> && m.Name = "Reverse" -> isTextChars source
            | _ -> false)

    /// The largest `Split` count compiled natively.
    [<Literal>]
    let private maxNativeSplitPieces = 32

    /// Whether an int operand is known not to be negative.
    let private isNotNegative (e: ScalarExpr) =
        match e with
        | ScalarExpr.Literal(LiteralValue.Int32 n) -> n >= 0
        | ScalarExpr.Cast(ScalarExpr.Function(ScalarFunction.LenChars, _, _), _, _) -> true
        | _ -> false

    let private int32 (n: int) = ScalarExpr.Literal(LiteralValue.Int32 n)
    let private atLeastZero (e: ScalarExpr) = ScalarExpr.Binary(BinaryOp.GtEq, e, int32 0)

    /// `text.Substring(start[, length])`, null where `start` or `length` is negative. The engine counts a negative start
    /// from the end and fails on a negative length, also in the rows a guard leaves out
    /// (`s.Contains(",") ? s.Substring(0, s.IndexOf(",")) : s`).
    let private substring (text: ScalarExpr) (start: ScalarExpr) (length: ScalarExpr option) : ScalarExpr =
        let noOffset = ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Int32)
        let checks = start :: Option.toList length |> List.filter (isNotNegative >> not) |> List.map atLeastZero
        let offset =
            if checks.IsEmpty then start
            else ScalarExpr.Conditional(checks |> List.reduce (fun a b -> ScalarExpr.Binary(BinaryOp.And, a, b)), start, noOffset)
        let count =
            match length with
            | None -> ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Int64)
            | Some n when isNotNegative n -> n
            | Some n -> ScalarExpr.Conditional(atLeastZero n, n, int32 0)
        ScalarExpr.Function(ScalarFunction.Slice, [ text; offset; count ], LogicalTypes.String)

    /// A part of a text, null where it starts behind the text's end (.NET throws). One that is longer than what is left is what is left.
    let private partWithin (text: ScalarExpr) (start: ScalarExpr) (length: ScalarExpr option) : ScalarExpr =
        let part = substring text start length
        let orNull (isBehind: ScalarExpr) = ScalarExpr.Conditional(isBehind, ScalarExpr.Literal(LiteralValue.Null LogicalTypes.String), part)
        match start, length with
        | ScalarExpr.Literal(LiteralValue.Int32 0), _ -> part
        // (A part of one character or more that has none.)
        | _, Some(ScalarExpr.Literal(LiteralValue.Int32 n)) when n > 0 -> orNull (ScalarExpr.Binary(BinaryOp.Eq, part, ScalarExpr.Literal(LiteralValue.String "")))
        | _ ->
            let long (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.Int64, false)
            orNull (ScalarExpr.Binary(BinaryOp.Gt, long start, long (ScalarExpr.Function(ScalarFunction.LenChars, [ text ], LogicalTypes.UInt32))))

    /// Where a text was found, or -1 where it was not; null where one of `operands`, the texts and the numbers the search is given, is (.NET throws).
    let private orAbsent (operands: ScalarExpr list) (found: ScalarExpr) : ScalarExpr =
        let absent = int32 -1
        let missing = operands |> List.filter (function ScalarExpr.Literal(LiteralValue.Null _) -> true | ScalarExpr.Literal _ -> false | _ -> true) |> List.map (fun e -> ScalarExpr.Unary(UnaryOp.IsNull, e))
        let otherwise =
            if missing.IsEmpty then absent
            else ScalarExpr.Conditional(missing |> List.reduce (fun a b -> ScalarExpr.Binary(BinaryOp.Or, a, b)), ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Int32), absent)
        ScalarExpr.Function(ScalarFunction.FillNull, [ found; otherwise ], LogicalTypes.Int32)

    /// The count of Take, TakeLast or Skip: less than none is none (the engine counts a negative one from the other end).
    let internal elementCount (count: ScalarExpr) : ScalarExpr =
        if isNotNegative count then count
        else ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Lt, count, int32 0), int32 0, count)

    /// A width to pad to, null (and the padded text with it) where it is negative.
    /// The new value of a String.Replace: text that may be null reads as "" (a char never is).
    let private replacementText (newExpr: Expression) (replacement: ScalarExpr) : ScalarExpr =
        match replacement with
        | ScalarExpr.Literal(LiteralValue.String _) -> replacement
        | _ when newExpr.Type = typeof<string> -> ScalarExpr.Coalesce [ replacement; ScalarExpr.Literal(LiteralValue.String "") ]
        | _ -> replacement

    let private paddedWidth (width: ScalarExpr) : ScalarExpr =
        if isNotNegative width then width
        else ScalarExpr.Conditional(atLeastZero width, width, ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Int32))

    /// A piece of a composite format (string.Format's): text, or the place of an item, the width it is filled up to (below 0: from behind) and its format.
    type private FormatPiece =
        | FormatText of string
        | FormatItem of index: int * width: int * specifier: string option

    /// The pieces of a composite format, its escaped braces read; None for one .NET refuses, or with a brace in an item's format.
    let private formatPieces (format: string) : FormatPiece list option =
        let item (inner: string) =
            let place, specifier =
                match inner.IndexOf ':' with
                | -1 -> inner, None
                | colon -> inner.Substring(0, colon), (if colon + 1 = inner.Length then None else Some(inner.Substring(colon + 1)))
            let index, width =
                match place.IndexOf ',' with
                | -1 -> place, "0"
                | comma -> place.Substring(0, comma), place.Substring(comma + 1)
            match
                Int32.TryParse(index, NumberStyles.AllowTrailingWhite, CultureInfo.InvariantCulture),
                Int32.TryParse(width, NumberStyles.AllowLeadingWhite ||| NumberStyles.AllowLeadingSign ||| NumberStyles.AllowTrailingWhite, CultureInfo.InvariantCulture)
            with
            | (true, index), (true, width) when not (inner.Contains '{') && abs (int64 width) < 1_000_000L -> Some(FormatItem(index, width, specifier))
            | _ -> None
        let rec read (at: int) (text: string) (pieces: FormatPiece list) =
            let ended () = if text = "" then pieces else FormatText text :: pieces
            if at = format.Length then Some(List.rev (ended ()))
            else
                match format.[at] with
                | '{' | '}' as brace when at + 1 < format.Length && format.[at + 1] = brace -> read (at + 2) (text + string brace) pieces
                | '{' ->
                    match format.IndexOf('}', at) with
                    | -1 -> None
                    | close -> item (format.Substring(at + 1, close - at - 1)) |> Option.bind (fun piece -> read (close + 1) "" (piece :: ended ()))
                | '}' -> None
                | other -> read (at + 1) (text + string other) pieces
        read 0 "" []

    let internal translateStringMethod
        (eval: ScalarExprEvaluator)
        (ctx: TranslationContext)
        (m: MethodInfo)
        (target: Expression)
        (args: Expression list)
        : ScalarExpr option =
        let targetS () = eval ctx target
        // An argument as .NET's text of it under `culture` (ToString of its own, unboxed type).
        let textIn (culture: CultureInfo) (e: Expression) = eval ctx e |> Option.bind (asDotNetText culture (operandTextType e))
        // A constant text as one per row where an operand of the row is a column: the text, then an empty slice of the first one.
        let perRow (text: ScalarExpr) (operands: ScalarExpr list) =
            match text, operands |> List.tryFind (function ScalarExpr.Literal _ -> false | _ -> true) with
            | ScalarExpr.Literal _, Some column ->
                let empty = ScalarExpr.Function(ScalarFunction.Slice, [ column; ScalarExpr.Literal(LiteralValue.Int64 0L); ScalarExpr.Literal(LiteralValue.Int64 0L) ], LogicalTypes.String)
                ScalarExpr.Function(ScalarFunction.ConcatString, [ ScalarExpr.Literal(LiteralValue.String ""); text; empty ], LogicalTypes.String)
            | _ -> text
        let text = textIn CultureInfo.CurrentCulture

        match m.Name, args with
        // --- String.CompareOrdinal(a, b), String.Compare(a, b, Ordinal): .NET's value, a kernel's ---
        | "CompareOrdinal", [ a; b ] when isNull target ->
            Option.map2 (fun x y -> ScalarExpr.Function(ScalarFunction.CompareOrdinal, [ x; y ], LogicalTypes.Int32)) (eval ctx a) (eval ctx b)
        | "Compare", [ a; b; comparison ] when
            isNull target && comparison.Type = typeof<StringComparison> && PartialEvaluator.tryEvaluate comparison = Some(box StringComparison.Ordinal) ->
            Option.map2 (fun x y -> ScalarExpr.Function(ScalarFunction.CompareOrdinal, [ x; y ], LogicalTypes.Int32)) (eval ctx a) (eval ctx b)
        | "Compare", [ a; b; comparison ] when
            isNull target && comparison.Type = typeof<StringComparison> && PartialEvaluator.tryEvaluate comparison = Some(box StringComparison.OrdinalIgnoreCase) ->
            Option.map2 (fun x y -> ScalarExpr.Function(ScalarFunction.CompareOrdinalIgnoreCase, [ x; y ], LogicalTypes.Int32)) (eval ctx a) (eval ctx b)
        // --- 1. String.Concat ---
        | "Concat", _ when isNull target ->
            let flatArgs =
                match args with
                | [ single ] ->
                    match unwrap single with
                    | :? NewArrayExpression as nae when nae.NodeType = ExpressionType.NewArrayInit ->
                        nae.Expressions |> Seq.toList
                    | _ -> args
                | other -> other

            if flatArgs.IsEmpty then
                Some(ScalarExpr.Literal(LiteralValue.String ""))
            elif flatArgs.Length = 1 then
                // string.Concat(x) reads a null string as "", and a character sequence (`s.Take(n)`) translates to a
                // string. Other argument types take .NET's ToString, so they run as a UDF.
                let argType = (unwrap flatArgs.Head).Type

                if argType = typeof<string> then
                    eval ctx flatArgs.Head
                    |> Option.map (fun arg ->
                        ScalarExpr.Function(ScalarFunction.FormatString, [ ScalarExpr.Literal(LiteralValue.String "{}"); arg ], LogicalTypes.String))
                elif typeof<System.Collections.Generic.IEnumerable<char>>.IsAssignableFrom argType then
                    eval ctx flatArgs.Head
                elif isTextType (operandTextType flatArgs.Head) then
                    text flatArgs.Head |> Option.map (fun t -> ScalarExpr.Coalesce [ t; ScalarExpr.Literal(LiteralValue.String "") ])
                else
                    None
            else
                let argExprs = flatArgs |> List.choose text
                if argExprs.Length = flatArgs.Length then
                    let rustFmt = String.replicate argExprs.Length "{}"
                    Some(ScalarExpr.Function(ScalarFunction.FormatString, ScalarExpr.Literal(LiteralValue.String rustFmt) :: argExprs, LogicalTypes.String))
                else
                    None

        // --- 1b. String.Join ---
        | "Join", sepExpr :: rawItems when isNull target && not rawItems.IsEmpty ->
            let flatItems =
                match rawItems with
                | [ single ] ->
                    match unwrap single with
                    | :? NewArrayExpression as nae when nae.NodeType = ExpressionType.NewArrayInit ->
                        nae.Expressions |> Seq.toList
                    | _ -> [ single ]
                | other -> other

            let sepStrOpt =
                match PartialEvaluator.tryEvaluate sepExpr with
                | Some(:? string as sep) -> Some sep
                | Some(:? char as sep) -> Some(string sep)
                | _ -> None

            match sepStrOpt with
            | Some sep ->
                let itemExprs = flatItems |> List.choose text
                if itemExprs.Length = flatItems.Length && not itemExprs.IsEmpty then
                    Some(ScalarExpr.Function(ScalarFunction.ConcatString, ScalarExpr.Literal(LiteralValue.String sep) :: itemExprs, LogicalTypes.String))
                else
                    None
            // A separator of the row: for the managed engine the items with it between them, a null one as "".
            | None when managedEngine () && flatItems |> List.forall (fun item -> let t = operandTextType item in t = typeof<string> || not (typeof<Collections.IEnumerable>.IsAssignableFrom t)) ->
                match eval ctx sepExpr, flatItems |> List.choose text with
                | Some separator, first :: others when others.Length = flatItems.Length - 1 ->
                    Some(ScalarExpr.Function(ScalarFunction.ConcatString, ScalarExpr.Literal(LiteralValue.String "") :: first :: List.collect (fun item -> [ separator; item ]) others, LogicalTypes.String))
                | _ -> None
            | None -> None

        // --- 2. String.Format ---
        | "Format", _ when isNull target ->
            // The provider's culture, or the current one; a provider that is not a constant culture runs as a UDF.
            let culture =
                match args with
                | providerExpr :: _ when typeof<IFormatProvider>.IsAssignableFrom(providerExpr.Type) -> tryCultureOf providerExpr
                | _ -> Some CultureInfo.CurrentCulture
            let formatExprOpt, rawItems =
                match args with
                | providerExpr :: formatExpr :: rest when typeof<IFormatProvider>.IsAssignableFrom(providerExpr.Type) ->
                    let items =
                        match rest with
                        | [ :? NewArrayExpression as nae ] when nae.NodeType = ExpressionType.NewArrayInit ->
                            nae.Expressions |> Seq.toList
                        | other -> other
                    Some formatExpr, items
                | formatExpr :: rest ->
                    let items =
                        match rest with
                        | [ :? NewArrayExpression as nae ] when nae.NodeType = ExpressionType.NewArrayInit ->
                            nae.Expressions |> Seq.toList
                        | other -> other
                    Some formatExpr, items
                | [] -> None, []

            let itemText (culture: CultureInfo) (item: Expression, specifier: string option) =
                match specifier with
                | None -> textIn culture item
                | Some specifier ->
                    // A boxed operand is its value's own type (a constant may come boxed whole).
                    let operand =
                        match item with
                        | :? UnaryExpression as u when u.NodeType = ExpressionType.Convert && u.Type = typeof<obj> -> u.Operand
                        | :? ConstantExpression as c when c.Type = typeof<obj> && not (isNull c.Value) -> Expression.Constant(c.Value, c.Value.GetType())
                        | e -> e
                    let value = if isNull (Nullable.GetUnderlyingType operand.Type) then operand else Expression.Property(operand, "Value") :> Expression
                    match value.Type.GetMethod("ToString", [| typeof<string>; typeof<IFormatProvider> |]) with
                    | null -> None
                    | toString ->
                        eval ctx (Expression.Call(value, toString, Expression.Constant specifier, Expression.Constant(culture, typeof<IFormatProvider>)))

            match formatExprOpt with
            | Some formatExpr ->
                match PartialEvaluator.tryEvaluate formatExpr with
                // An alignment or an escaped brace is a piece of its own for the managed engine, and has no native form elsewhere: the call runs as a UDF.
                | Some(:? string as netFormat) when managedEngine () && (netFormat.Contains "{{" || netFormat.Contains "}}" || Regex.IsMatch(netFormat, @"\{\d+\s*,")) ->
                    match culture, formatPieces netFormat with
                    | Some culture, Some pieces ->
                        let literal (text: string) = ScalarExpr.Literal(LiteralValue.String text)
                        let written =
                            pieces
                            |> List.choose (function
                                | FormatText text -> Some(literal text)
                                | FormatItem(index, _, _) when index >= rawItems.Length -> None
                                | FormatItem(index, width, specifier) ->
                                    itemText culture (rawItems.[index], specifier)
                                    |> Option.map (fun text ->
                                        if width = 0 then text
                                        else
                                            let pad = if width > 0 then ScalarFunction.PadStart else ScalarFunction.PadEnd
                                            ScalarExpr.Function(pad, [ ScalarExpr.Coalesce [ text; literal "" ]; ScalarExpr.Literal(LiteralValue.Int32(abs width)); literal " " ], LogicalTypes.String)))
                        if written.Length = pieces.Length then Some(ScalarExpr.Function(ScalarFunction.ConcatString, literal "" :: written, LogicalTypes.String)) else None
                    | _ -> None
                | Some(:? string as netFormat) when
                    netFormat.Contains "{{" || netFormat.Contains "}}" || Regex.IsMatch(netFormat, @"\{\d+\s*,")
                    ->
                    None
                | Some(:? string as netFormat) ->
                    // `{0}`, or `{0:F2}`: the item's ToString(specifier, culture), whose translation decides whether it runs natively.
                    let placeholder = @"\{(\d+)\s*(?::([^{}]*))?\}"
                    let referenced =
                        Regex.Matches(netFormat, placeholder)
                        |> Seq.map (fun m -> Int32.Parse(m.Groups.[1].Value), (if m.Groups.[2].Success && m.Groups.[2].Value <> "" then Some m.Groups.[2].Value else None))
                        |> Seq.toList
                    let referencedIndices = referenced |> List.map fst

                    if referencedIndices.IsEmpty then
                        Some(ScalarExpr.Literal(LiteralValue.String netFormat))
                    elif referencedIndices |> List.forall (fun idx -> idx >= 0 && idx < rawItems.Length) then
                        let orderedExprs = referenced |> List.map (fun (idx, specifier) -> rawItems.[idx], specifier)
                        let argExprs =
                            match culture with
                            | Some culture -> orderedExprs |> List.choose (itemText culture)
                            | None -> []
                        if argExprs.Length = orderedExprs.Length then
                            let rustFmt = Regex.Replace(netFormat, placeholder, "{}")
                            Some(ScalarExpr.Function(ScalarFunction.FormatString, ScalarExpr.Literal(LiteralValue.String rustFmt) :: argExprs, LogicalTypes.String))
                        else
                            None
                    else
                        None
                | _ -> None
            | None -> None

        | "IsNullOrEmpty", [ arg ] when isNull target ->
            eval ctx arg
            |> Option.map (fun expr ->
                let isNull = ScalarExpr.Unary(UnaryOp.IsNull, expr)
                let isEmpty = ScalarExpr.Binary(BinaryOp.Eq, expr, ScalarExpr.Literal(LiteralValue.String ""))
                ScalarExpr.Binary(BinaryOp.Or, isNull, isEmpty))

        | "IsNullOrWhiteSpace", [ arg ] when isNull target ->
            eval ctx arg
            |> Option.map (fun expr ->
                let isNull = ScalarExpr.Unary(UnaryOp.IsNull, expr)
                let stripped = ScalarExpr.Function(ScalarFunction.Strip, [ expr; ScalarExpr.Literal(LiteralValue.Null LogicalTypes.String) ], LogicalTypes.String)
                let isEmpty = ScalarExpr.Binary(BinaryOp.Eq, stripped, ScalarExpr.Literal(LiteralValue.String ""))
                ScalarExpr.Binary(BinaryOp.Or, isNull, isEmpty))

        // --- Contains / StartsWith / EndsWith / IndexOf ---
        | ("Contains" | "StartsWith" | "EndsWith" | "IndexOf") as opName, arg :: rest when
            rest.IsEmpty || opName <> "Contains" || rest.Length = 1 ->
            let applyOp (t: ScalarExpr) (p: ScalarExpr) =
                match opName with
                | "Contains" -> ScalarExpr.Function(ScalarFunction.StrContains, [ t; p; ScalarExpr.Literal(LiteralValue.Bool true) ], LogicalTypes.Boolean)
                | "StartsWith" -> ScalarExpr.Function(ScalarFunction.StartsWith, [ t; p ], LogicalTypes.Boolean)
                | "EndsWith" -> ScalarExpr.Function(ScalarFunction.EndsWith, [ t; p ], LogicalTypes.Boolean)
                | _ ->
                    let findExpr = ScalarExpr.Function(ScalarFunction.StrFind, [ t; p; ScalarExpr.Literal(LiteralValue.Bool true) ], LogicalTypes.Int64)
                    let castedExpr = tryTranslateCast typeof<int> findExpr |> Option.defaultValue findExpr
                    orAbsent [ t; p ] castedExpr

            match rest with
            | [] ->
                match targetS (), eval ctx arg with
                | Some t, Some p -> Some(applyOp t p)
                | _ -> None
            // IndexOf(value, start[, count][, comparison]) searches a slice and adds the start back.
            | startExpr :: tail when opName = "IndexOf" && startExpr.Type = typeof<int> ->
                let countExpr, compExpr =
                    match tail with
                    | [ c ] when c.Type = typeof<int> -> Some c, None
                    | [ c ] -> None, Some c
                    | c :: cmp :: _ -> Some c, Some cmp
                    | [] -> None, None

                let rule =
                    match compExpr with
                    | Some c -> tryEvaluateCaseRule c
                    | None -> Some CaseRule.Exact

                let lengthOpt =
                    match countExpr with
                    | Some c -> eval ctx c
                    | None -> Some(ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Int64))

                match targetS (), eval ctx arg, eval ctx startExpr, lengthOpt, rule with
                | Some t, Some p, Some start, Some length, Some rule ->
                    let sliced = ScalarExpr.Function(ScalarFunction.Slice, [ t; start; length ], LogicalTypes.String)
                    let target, pattern = underRule rule sliced, underRule rule p
                    let findExpr = ScalarExpr.Function(ScalarFunction.StrFind, [ target; pattern; ScalarExpr.Literal(LiteralValue.Bool true) ], LogicalTypes.Int64)
                    let casted = tryTranslateCast typeof<int> findExpr |> Option.defaultValue findExpr
                    let fullIndex = ScalarExpr.Binary(BinaryOp.Add, start, casted)
                    Some(orAbsent [ t; p; start; if countExpr.IsSome then length ] fullIndex)
                | _ -> None
            | compExpr :: _ ->
                match targetS (), eval ctx arg, tryEvaluateCaseRule compExpr with
                | Some t, Some p, Some rule -> Some(applyOp (underRule rule t) (underRule rule p))
                | _ -> None

        // --- LastIndexOf(value[, comparison]) ---
        // The first match in the reversed text is the last one: its start counted from the end, less the value's length.
        | "LastIndexOf", arg :: rest when (arg.Type = typeof<string> || arg.Type = typeof<char>) && rest.Length <= 1 ->
            let rule =
                match rest with
                | [] -> Some CaseRule.Exact
                | [ comparison ] when comparison.Type = typeof<StringComparison> -> tryEvaluateCaseRule comparison
                | _ -> None
            match rule, targetS (), eval ctx arg with
            | Some rule, Some t, Some p ->
                let t, p = underRule rule t, underRule rule p
                let reversed e = ScalarExpr.Function(ScalarFunction.Reverse, [ e ], LogicalTypes.String)
                let length e = ScalarExpr.Cast(ScalarExpr.Function(ScalarFunction.LenChars, [ e ], LogicalTypes.UInt32), LogicalTypes.Int64, false)
                let found = ScalarExpr.Function(ScalarFunction.StrFind, [ reversed t; reversed p; ScalarExpr.Literal(LiteralValue.Bool true) ], LogicalTypes.Int64)
                let last = ScalarExpr.Binary(BinaryOp.Subtract, ScalarExpr.Binary(BinaryOp.Subtract, length t, length p), found)
                Some(orAbsent [ t; p ] (ScalarExpr.Cast(last, LogicalTypes.Int32, false)))
            | _ -> None

        // --- IndexOfAny ---
        | "IndexOfAny", anyOfExpr :: rest ->
            match tryExtractCharSet anyOfExpr with
            | Some chars when chars.Length = 0 ->
                targetS () |> Option.map (fun t -> orAbsent [ t ] (ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Int32)))
            | Some chars ->
                let regexPat = buildCharClassRegex chars
                let patExpr = ScalarExpr.Literal(LiteralValue.String regexPat)

                match rest with
                | [] ->
                    targetS ()
                    |> Option.map (fun t ->
                        let findExpr = ScalarExpr.Function(ScalarFunction.StrFind, [ t; patExpr; ScalarExpr.Literal(LiteralValue.Bool false) ], LogicalTypes.Int64)
                        let casted = tryTranslateCast typeof<int> findExpr |> Option.defaultValue findExpr
                        orAbsent [ t ] casted)

                | [ startExpr ] ->
                    match targetS (), eval ctx startExpr with
                    | Some t, Some startS ->
                        let startInt = tryTranslateCast typeof<int> startS |> Option.defaultValue startS
                        let sliced = ScalarExpr.Function(ScalarFunction.Slice, [ t; startInt; ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Int64) ], LogicalTypes.String)
                        let findExpr = ScalarExpr.Function(ScalarFunction.StrFind, [ sliced; patExpr; ScalarExpr.Literal(LiteralValue.Bool false) ], LogicalTypes.Int64)
                        let casted = tryTranslateCast typeof<int> findExpr |> Option.defaultValue findExpr
                        let fullIdx = ScalarExpr.Binary(BinaryOp.Add, startInt, casted)
                        Some(orAbsent [ t; startInt ] fullIdx)
                    | _ -> None

                | [ startExpr; countExpr ] ->
                    match targetS (), eval ctx startExpr, eval ctx countExpr with
                    | Some t, Some startS, Some countS ->
                        let startInt = tryTranslateCast typeof<int> startS |> Option.defaultValue startS
                        let countInt = tryTranslateCast typeof<int> countS |> Option.defaultValue countS
                        let sliced = ScalarExpr.Function(ScalarFunction.Slice, [ t; startInt; countInt ], LogicalTypes.String)
                        let findExpr = ScalarExpr.Function(ScalarFunction.StrFind, [ sliced; patExpr; ScalarExpr.Literal(LiteralValue.Bool false) ], LogicalTypes.Int64)
                        let casted = tryTranslateCast typeof<int> findExpr |> Option.defaultValue findExpr
                        let fullIdx = ScalarExpr.Binary(BinaryOp.Add, startInt, casted)
                        Some(orAbsent [ t; startInt; countInt ] fullIdx)
                    | _ -> None
                | _ -> None
            | None -> None

        | "ToUpper", []
        | "ToUpperInvariant", [] -> targetS () |> Option.map (fun t -> ScalarExpr.Function(ScalarFunction.ToUpper, [ t ], LogicalTypes.String))
        | "ToLower", []
        | "ToLowerInvariant", [] -> targetS () |> Option.map (fun t -> ScalarExpr.Function(ScalarFunction.ToLower, [ t ], LogicalTypes.String))
        | "Substring", [ startExpr ] ->
            match targetS (), eval ctx startExpr with
            | Some t, Some startS -> Some(partWithin t startS None)
            | _ -> None
        | "Substring", [ startExpr; lenExpr ] ->
            match targetS (), eval ctx startExpr, eval ctx lenExpr with
            | Some t, Some startS, Some lenS -> Some(partWithin t startS (Some lenS))
            | _ -> None

        // --- Replace ---
        // A null new value removes what it replaces, as "" (String.Replace). A constant text whose old or new value the row
        // gives is first one per row (the engine refuses one text with a column of replacements): it is followed by an
        // empty slice of that value.
        | "Replace", [ oldExpr; newExpr ] ->
            match targetS (), eval ctx oldExpr, eval ctx newExpr |> Option.map (replacementText newExpr) with
            | Some t, Some o, Some n -> Some(ScalarExpr.Function(ScalarFunction.ReplaceAll, [ perRow t [ o; n ]; o; n; ScalarExpr.Literal(LiteralValue.Bool true) ], LogicalTypes.String))
            | _ -> None

        | "Replace", [ oldExpr; newExpr; compExpr ] ->
            match targetS (), eval ctx newExpr |> Option.map (replacementText newExpr), tryEvaluateCaseRule compExpr |> Option.map ((<>) CaseRule.Exact) with
            | Some t, Some n, Some false ->
                match eval ctx oldExpr with
                | Some o -> Some(ScalarExpr.Function(ScalarFunction.ReplaceAll, [ perRow t [ o; n ]; o; n; ScalarExpr.Literal(LiteralValue.Bool true) ], LogicalTypes.String))
                | _ -> None
            | Some t, Some n, Some true ->
                match PartialEvaluator.tryEvaluate oldExpr with
                | Some(:? string as oldStr) ->
                    let escapedPattern = "(?i)" + Regex.Escape oldStr
                    Some(ScalarExpr.Function(ScalarFunction.ReplaceAll, [ perRow t [ n ]; ScalarExpr.Literal(LiteralValue.String escapedPattern); n; ScalarExpr.Literal(LiteralValue.Bool false) ], LogicalTypes.String))
                | _ -> None
            | _ -> None

        // --- PadLeft / PadRight ---
        | "PadLeft", [ widthExpr ] ->
            match targetS (), eval ctx widthExpr with
            | Some t, Some w -> Some(ScalarExpr.Function(ScalarFunction.PadStart, [ t; paddedWidth w; ScalarExpr.Literal(LiteralValue.String " ") ], LogicalTypes.String))
            | _ -> None

        | "PadLeft", [ widthExpr; padCharExpr ] ->
            match targetS (), eval ctx widthExpr with
            | Some t, Some w ->
                match PartialEvaluator.tryEvaluate padCharExpr with
                | Some(:? char as c) -> Some(ScalarExpr.Function(ScalarFunction.PadStart, [ t; paddedWidth w; ScalarExpr.Literal(LiteralValue.String(string c)) ], LogicalTypes.String))
                | Some(:? string as s) -> Some(ScalarExpr.Function(ScalarFunction.PadStart, [ t; paddedWidth w; ScalarExpr.Literal(LiteralValue.String s) ], LogicalTypes.String))
                // The row's own character: the managed engine pads by it.
                | None when managedEngine () -> eval ctx padCharExpr |> Option.map (fun pad -> ScalarExpr.Function(ScalarFunction.PadStart, [ t; paddedWidth w; pad ], LogicalTypes.String))
                | _ -> None
            | _ -> None

        | "PadRight", [ widthExpr ] ->
            match targetS (), eval ctx widthExpr with
            | Some t, Some w -> Some(ScalarExpr.Function(ScalarFunction.PadEnd, [ t; paddedWidth w; ScalarExpr.Literal(LiteralValue.String " ") ], LogicalTypes.String))
            | _ -> None

        | "PadRight", [ widthExpr; padCharExpr ] ->
            match targetS (), eval ctx widthExpr with
            | Some t, Some w ->
                match PartialEvaluator.tryEvaluate padCharExpr with
                | Some(:? char as c) -> Some(ScalarExpr.Function(ScalarFunction.PadEnd, [ t; paddedWidth w; ScalarExpr.Literal(LiteralValue.String(string c)) ], LogicalTypes.String))
                | Some(:? string as s) -> Some(ScalarExpr.Function(ScalarFunction.PadEnd, [ t; paddedWidth w; ScalarExpr.Literal(LiteralValue.String s) ], LogicalTypes.String))
                // The row's own character: the managed engine pads by it.
                | None when managedEngine () -> eval ctx padCharExpr |> Option.map (fun pad -> ScalarExpr.Function(ScalarFunction.PadEnd, [ t; paddedWidth w; pad ], LogicalTypes.String))
                | _ -> None
            | _ -> None

        // --- Normalize / IsNormalized ---
        | ("Normalize" | "IsNormalized") as opName, forms when forms.Length <= 1 ->
            let form =
                match forms with
                | [ formExpr ] -> PartialEvaluator.tryEvaluate formExpr
                | _ -> Some(box NormalizationForm.FormC)
            match targetS (), form with
            | Some t, Some(:? NormalizationForm as form) ->
                if opName = "Normalize" then Some(ScalarExpr.Function(ScalarFunction.Normalize form, [ t ], LogicalTypes.String))
                else Some(ScalarExpr.Function(ScalarFunction.IsNormalized form, [ t ], LogicalTypes.Boolean))
            | _ -> None

        // --- Indexer: s[i] (get_Chars) ---
        | "get_Chars", [ idxExpr ] ->
            match targetS (), eval ctx idxExpr with
            | Some t, Some idxS ->
                let found = substring t idxS (Some(int32 1))
                Some(ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Eq, found, ScalarExpr.Literal(LiteralValue.String "")), ScalarExpr.Literal(LiteralValue.Null LogicalTypes.String), found))
            | _ -> None

        // --- Split ---
        // Native for a constant separator with no options. Other options run as a UDF, as does a count beyond
        // maxNativeSplitPieces, because the native form has one field per piece.
        | "Split", sepExpr :: rest when rest.Length <= 2 ->
            let sepOpt =
                match PartialEvaluator.tryEvaluate sepExpr with
                | Some(:? char as c) -> Some(string c)
                | Some(:? string as s) when s <> "" -> Some s
                | Some(:? (char array) as ca) when ca.Length = 1 -> Some(string ca.[0])
                | Some(:? (string array) as sa) when sa.Length = 1 && sa.[0] <> "" -> Some sa.[0]
                | _ -> None

            let hasNoOptions (e: Expression) =
                match PartialEvaluator.tryEvaluate e with
                | Some(:? StringSplitOptions as options) -> options = StringSplitOptions.None
                | _ -> false

            // Some None: no count. Some(Some n): at most n pieces. None: not native.
            let countOpt =
                match rest with
                | [] -> Some None
                | [ options ] when options.Type = typeof<StringSplitOptions> -> if hasNoOptions options then Some None else None
                | countExpr :: tail when countExpr.Type = typeof<int> && List.forall hasNoOptions tail ->
                    match PartialEvaluator.tryEvaluate countExpr with
                    | Some(:? int as n) when n >= 1 && n <= maxNativeSplitPieces -> Some(Some n)
                    | _ -> None
                | _ -> None

            match targetS (), sepOpt, countOpt with
            | Some t, Some s, Some None ->
                Some(ScalarExpr.Function(ScalarFunction.StrSplit, [ t; ScalarExpr.Literal(LiteralValue.String s); ScalarExpr.Literal(LiteralValue.Bool true) ], LogicalTypes.ListOfUnknown))
            | Some t, Some s, Some(Some n) ->
                let split = ScalarExpr.Function(ScalarFunction.StrSplitN, [ t; ScalarExpr.Literal(LiteralValue.String s); ScalarExpr.Literal(LiteralValue.Int32 n) ], LogicalTypes.ListOfUnknown)
                Some(ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, t), ScalarExpr.Literal(LiteralValue.Null(LogicalType.ListOf LogicalTypes.String)), split))
            | _ -> None

        // --- Trim / TrimStart / TrimEnd ---
        | ("Trim" | "TrimStart" | "TrimEnd") as trimOp, ([] | [ _ ]) ->
            let trimFn =
                match trimOp with
                | "TrimStart" -> ScalarFunction.StripStart
                | "TrimEnd" -> ScalarFunction.StripEnd
                | _ -> ScalarFunction.Strip

            match args with
            | [] -> targetS () |> Option.map (fun t -> ScalarExpr.Function(trimFn, [ t; ScalarExpr.Literal(LiteralValue.Null LogicalTypes.String) ], LogicalTypes.String))
            | [ arg ] ->
                match unwrap arg with
                | :? ConstantExpression as ce when isNull ce.Value ->
                    targetS () |> Option.map (fun t -> ScalarExpr.Function(trimFn, [ t; ScalarExpr.Literal(LiteralValue.Null LogicalTypes.String) ], LogicalTypes.String))
                | :? NewArrayExpression as nae when nae.Expressions.Count = 0 ->
                    targetS () |> Option.map (fun t -> ScalarExpr.Function(trimFn, [ t; ScalarExpr.Literal(LiteralValue.Null LogicalTypes.String) ], LogicalTypes.String))
                | other ->
                    let charsOpt =
                        match PartialEvaluator.tryEvaluate other with
                        // No characters are all white space.
                        | Some(:? (char array) as chars) when chars.Length = 0 && managedEngine () -> Some(ScalarExpr.Literal(LiteralValue.Null LogicalTypes.String))
                        | Some(:? (char array) as chars) -> Some(ScalarExpr.Literal(LiteralValue.String(String(chars))))
                        | Some(:? char as c) -> Some(ScalarExpr.Literal(LiteralValue.String(string c)))
                        | Some(:? string as s) -> Some(ScalarExpr.Literal(LiteralValue.String s))
                        | _ -> eval ctx other

                    match targetS (), charsOpt with
                    | Some t, Some p -> Some(ScalarExpr.Function(trimFn, [ t; p ], LogicalTypes.String))
                    | _ -> None
            | _ -> None

        // --- Equals --- (null-safe, as string.Equals: see NullSemantics)
        | "Equals", [ aExpr; bExpr ] when isNull target ->
            match eval ctx aExpr, eval ctx bExpr with
            | Some a, Some b -> Some(NullSemantics.equality true (aExpr.Type, a) (bExpr.Type, b))
            | _ -> None

        | "Equals", [ aExpr; bExpr; compExpr ] when isNull target ->
            match eval ctx aExpr, eval ctx bExpr, tryEvaluateCaseRule compExpr with
            | Some a, Some b, Some rule -> Some(NullSemantics.equality true (aExpr.Type, underRule rule a) (bExpr.Type, underRule rule b))
            | _ -> None

        | "Equals", [ otherExpr ] ->
            match targetS (), eval ctx otherExpr with
            | Some t, Some o -> Some(NullSemantics.equality true (target.Type, t) (otherExpr.Type, o))
            | _ -> None

        | "Equals", [ otherExpr; compExpr ] ->
            match targetS (), eval ctx otherExpr, tryEvaluateCaseRule compExpr with
            | Some t, Some o, Some rule -> Some(NullSemantics.equality true (target.Type, underRule rule t) (otherExpr.Type, underRule rule o))
            | _ -> None

        // --- CompareTo ---
        | "CompareTo", [ otherExpr ] ->
            match targetS (), eval ctx otherExpr with
            | Some t, Some o ->
                let gtCond = ScalarExpr.Binary(BinaryOp.Gt, t, o)
                let ltCond = ScalarExpr.Binary(BinaryOp.Lt, t, o)
                let compared = ScalarExpr.Conditional(gtCond, ScalarExpr.Literal(LiteralValue.Int32 1), ScalarExpr.Conditional(ltCond, ScalarExpr.Literal(LiteralValue.Int32 -1), ScalarExpr.Literal(LiteralValue.Int32 0)))
                // Every string follows null.
                match o with
                | ScalarExpr.Literal(LiteralValue.String _) -> Some compared
                | _ -> Some(ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, o), ScalarExpr.Literal(LiteralValue.Int32 1), compared))
            | _ -> None

        // --- Remove ---
        | "Remove", [ startExpr ] ->
            match targetS (), eval ctx startExpr with
            | Some t, Some startS ->
                Some(substring t (int32 0) (Some startS))
            | _ -> None

        | "Remove", [ startExpr; countExpr ] ->
            match targetS (), eval ctx startExpr, eval ctx countExpr with
            | Some t, Some startS, Some countS ->
                let prefix = substring t (int32 0) (Some startS)
                let suffix = substring t (ScalarExpr.Binary(BinaryOp.Add, startS, countS)) None
                let removed = ScalarExpr.Function(ScalarFunction.FormatString, [ ScalarExpr.Literal(LiteralValue.String "{}{}"); prefix; suffix ], LogicalTypes.String)
                // The pieces read a null as "".
                match [ startS; countS ] |> List.filter (isNotNegative >> not) |> List.map atLeastZero with
                | [] -> Some removed
                | checks ->
                    let valid = checks |> List.reduce (fun a b -> ScalarExpr.Binary(BinaryOp.And, a, b))
                    Some(ScalarExpr.Conditional(valid, removed, ScalarExpr.Literal(LiteralValue.Null LogicalTypes.String)))
            | _ -> None

        | _ -> None

    let private isoDateTimeFormats = ScalarExprOps.isoDateTimeFormats

    /// A Parse of the trimmed text by each ISO 8601 format exactly, else by `inferred` (the engine's parse of a format
    /// inferred from the column's first value). The engine applies an inferred format to every row, so the ISO forms,
    /// which .NET reads alike in every culture, are matched row by row first ("2024-01-02" before
    /// "2023-12-31 10:00:00" lost the time).
    let private isoParses (parse: ScalarFunction) (resultType: LogicalType) (formats: string list) (strS: ScalarExpr) (inferred: ScalarExpr) =
        let trimmed = ScalarExpr.Function(ScalarFunction.Strip, [ strS; ScalarExpr.Literal(LiteralValue.Null LogicalTypes.String) ], LogicalTypes.String)
        let exact (format: string) =
            ScalarExpr.Function(parse, [ trimmed; ScalarExpr.Literal(LiteralValue.String format); ScalarExpr.Literal(LiteralValue.Bool true) ], resultType)
        ScalarExpr.Coalesce [ yield! List.map exact formats; inferred ]

    /// The custom format that reads, in the invariant culture, what ParseExact reads by `format` in `culture`. None where
    /// the engine would read it otherwise: a two-digit year (another century), a date without its year, month or day
    /// (.NET takes today's, or the first), separators of the culture's own.
    let private tryParseFormat (culture: CultureInfo) (t: Type) (format: string) : string option =
        tryCustomFormat culture t format
        |> Option.filter (fun (culture, pattern) ->
            let patterns = culture.DateTimeFormat
            let whole = t = typeof<TimeOnly> || (pattern.Contains "yyyy" && pattern.Contains 'M' && pattern.Contains 'd')
            whole
            && (patterns.DateSeparator = "/" || not (pattern.Contains '/'))
            && (patterns.TimeSeparator = ":" || not (pattern.Contains ':'))
            && (match CompilationScope.TryCurrent with
                | Some scope -> scope.Backend.IsDateTextSupported(pattern, culture.Name)
                | None -> false))
        |> Option.map snd

    let internal translateTemporalMethod
        (eval: ScalarExprEvaluator)
        (ctx: TranslationContext)
        (m: MethodInfo)
        (target: Expression)
        (args: Expression list)
        : ScalarExpr option =
        let targetS () = eval ctx target

        /// The culture of an optional IFormatProvider argument: the current one where there is none, or a null.
        let cultureOf (provider: Expression list) =
            match provider with
            | [] -> Some CultureInfo.CurrentCulture
            | p :: _ ->
                match PartialEvaluator.tryEvaluate p with
                | Some null -> Some CultureInfo.CurrentCulture
                | _ -> tryCultureOf p

        /// `ParseExact(text, format[, provider[, style]])` in a format the engine reads as .NET does; another one leaves
        /// the call to a callback.
        let parsedExactly (parse: ScalarFunction) (resultType: LogicalType) (text: Expression) (formatExpr: Expression) (rest: Expression list) =
            let plainStyle =
                match rest with
                | [ _; style ] ->
                    match PartialEvaluator.tryEvaluate style with
                    | Some(:? DateTimeStyles as s) -> s = DateTimeStyles.None
                    | _ -> false
                | _ -> true
            match cultureOf rest, PartialEvaluator.tryEvaluate formatExpr with
            | Some culture, Some(:? string as format) when plainStyle && format <> "" ->
                tryParseFormat culture m.DeclaringType format
                |> Option.bind (fun pattern ->
                    eval ctx text
                    |> Option.map (fun s ->
                        ScalarExpr.Function(parse, [ s; ScalarExpr.Literal(LiteralValue.String pattern); ScalarExpr.Literal(LiteralValue.Bool true) ], resultType)))
            | _ -> None

        match m.Name, args with
        | "ParseExact", strExpr :: formatExpr :: rest when isNull target && m.DeclaringType = typeof<DateTime> ->
            parsedExactly ScalarFunction.StrToDatetime LogicalTypes.Datetime strExpr formatExpr rest

        | "Parse", [ strExpr ]
        | "Parse", strExpr :: _ when isNull target && m.DeclaringType = typeof<DateTime> ->
            eval ctx strExpr
            |> Option.map (fun strS ->
                isoParses ScalarFunction.StrToDatetime LogicalTypes.Datetime isoDateTimeFormats strS
                    (ScalarExpr.Function(ScalarFunction.StrToDatetime, [ strS; ScalarExpr.Literal(LiteralValue.Null LogicalTypes.String); ScalarExpr.Literal(LiteralValue.Bool false) ], LogicalTypes.Datetime)))

        | "ParseExact", strExpr :: formatExpr :: rest when isNull target && m.DeclaringType = typeof<DateOnly> ->
            parsedExactly ScalarFunction.StrToDate LogicalTypes.Date strExpr formatExpr rest

        | "Parse", [ strExpr ]
        | "Parse", strExpr :: _ when isNull target && m.DeclaringType = typeof<DateOnly> ->
            eval ctx strExpr
            |> Option.map (fun strS ->
                isoParses ScalarFunction.StrToDate LogicalTypes.Date ScalarExprOps.isoDateFormats strS
                    (ScalarExpr.Function(ScalarFunction.StrToDate, [ strS; ScalarExpr.Literal(LiteralValue.Null LogicalTypes.String); ScalarExpr.Literal(LiteralValue.Bool false) ], LogicalTypes.Date)))

        | "ParseExact", strExpr :: formatExpr :: rest when isNull target && m.DeclaringType = typeof<TimeOnly> ->
            parsedExactly ScalarFunction.StrToTime LogicalTypes.Time strExpr formatExpr rest

        | "Parse", [ strExpr ]
        | "Parse", strExpr :: _ when isNull target && m.DeclaringType = typeof<TimeOnly> ->
            eval ctx strExpr
            |> Option.map (fun strS ->
                isoParses ScalarFunction.StrToTime LogicalTypes.Time ScalarExprOps.isoTimeFormats strS
                    (ScalarExpr.Function(ScalarFunction.StrToTime, [ strS; ScalarExpr.Literal(LiteralValue.Null LogicalTypes.String); ScalarExpr.Literal(LiteralValue.Bool true) ], LogicalTypes.Time)))

        | "IsLeapYear", [ yearExpr ] when isNull target && m.DeclaringType = typeof<DateTime> ->
            eval ctx yearExpr |> Option.map TemporalConstruction.isLeapYear

        // A format the engine does not write as .NET does leaves the call to a callback.
        | "ToString", formatExpr :: provider when formatExpr.Type = typeof<string> && provider.Length <= 1 && target.Type <> typeof<TimeSpan> ->
            match targetS (), cultureOf provider, PartialEvaluator.tryEvaluate formatExpr with
            | Some t, Some culture, Some(:? string | null as format) -> tryFormattedDate culture target.Type (string format) t
            | _ -> None

        // --- TimeSpan and TimeOnly of a row's values ---
        // Its constant ("c") text, which "t" and "T" are too, and ToString() is.
        | "ToString", rest when not (isNull target) && target.Type = typeof<TimeSpan> && rest.Length <= 2
                                && (match rest with
                                    | [] -> true
                                    | format :: _ -> format.Type = typeof<string> && (match PartialEvaluator.tryEvaluate format with
                                                                                       | Some(:? string as f) -> f = "c" || f = "t" || f = "T"
                                                                                       | Some null -> true
                                                                                       | _ -> false)) ->
            targetS () |> Option.map TemporalConstruction.spanText
        // "g", "G" and custom formats ("hh\:mm"), under the culture given or the current one.
        | "ToString", formatExpr :: provider when not (isNull target) && target.Type = typeof<TimeSpan> && formatExpr.Type = typeof<string> && provider.Length <= 1 ->
            match targetS (), cultureOf provider, PartialEvaluator.tryEvaluate formatExpr with
            | Some t, Some culture, Some(:? string as format) -> TemporalConstruction.tryFormattedSpan culture format t
            | _ -> None
        | "FromTicks", [ ticks ] when m.DeclaringType = typeof<TimeSpan> ->
            eval ctx ticks |> Option.map (fun t -> ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.TruncatedDivide, TemporalConstruction.asInt64 t, ScalarExpr.Literal(LiteralValue.Int64 10L)), LogicalTypes.Duration, false))
        // TimeSpan.FromDays(double) and its kin.
        | name, [ value ] when m.DeclaringType = typeof<TimeSpan> && name.StartsWith "From" && value.Type = typeof<float> ->
            match (TemporalConstruction.microsOfPart (name.Substring(4).ToLowerInvariant())), eval ctx value with
            | Some micros, Some v -> Some(TemporalConstruction.spanOfReal (micros * 10L) v)
            | _ -> None
        // TimeSpan.FromDays(int[, int, long...]) and its kin (.NET 9): parts in units named by the parameters.
        | name, _ :: _ when
            m.DeclaringType = typeof<TimeSpan>
            && name.StartsWith "From"
            && m.GetParameters() |> Array.forall (fun p -> (p.ParameterType = typeof<int> || p.ParameterType = typeof<int64>) && (TemporalConstruction.microsOfPart p.Name).IsSome)
            ->
            let units = m.GetParameters() |> Array.map (fun p -> (TemporalConstruction.microsOfPart p.Name).Value) |> List.ofArray
            let parts = args |> List.choose (eval ctx)
            if parts.Length = args.Length then Some(TemporalConstruction.spanOfParts units parts) else None
        | "ToTimeSpan", [] when m.DeclaringType = typeof<TimeOnly> -> targetS () |> Option.map TemporalConstruction.spanOfTime
        | "FromTimeSpan", [ span ] when m.DeclaringType = typeof<TimeOnly> -> eval ctx span |> Option.map TemporalConstruction.timeOfSpan
        | "Add", [ span ] when m.DeclaringType = typeof<TimeOnly> && span.Type = typeof<TimeSpan> ->
            Option.map2 (fun t s -> TemporalConstruction.timeLaterBy t (TemporalConstruction.ticksOfSpan s)) (targetS ()) (eval ctx span)
        | "DaysInMonth", [ year; month ] when m.DeclaringType = typeof<DateTime> -> Option.map2 TemporalConstruction.daysInMonth (eval ctx year) (eval ctx month)
        | "AddTicks", [ ticks ] when m.DeclaringType = typeof<DateTime> || m.DeclaringType = typeof<DateTimeOffset> ->
            let resultType = if m.DeclaringType = typeof<DateTime> then LogicalTypes.Datetime else LogicalTypes.DatetimeUtc
            Option.map2 (TemporalConstruction.addTicks resultType) (targetS ()) (eval ctx ticks)

        | "FromDayNumber", [ days ] when m.DeclaringType = typeof<DateOnly> -> eval ctx days |> Option.map (TemporalConstruction.asInt64 >> TemporalConstruction.dateOfDayNumber)

        | "FromDateTime", [ dateTime ] when m.DeclaringType = typeof<DateOnly> ->
            eval ctx dateTime |> Option.map (fun t -> ScalarExpr.Function(ScalarFunction.DtDate, [ t ], LogicalTypes.Date))

        | "FromDateTime", [ dateTime ] when m.DeclaringType = typeof<TimeOnly> ->
            eval ctx dateTime |> Option.map (fun t -> ScalarExpr.Function(ScalarFunction.DtTime, [ t ], LogicalTypes.Time))

        | "ToDateTime", [ time ] when m.DeclaringType = typeof<DateOnly> -> Option.map2 TemporalConstruction.dateTimeOf (targetS ()) (eval ctx time)

        | "AddDays", [ days ] when m.DeclaringType = typeof<DateOnly> && (PartialEvaluator.tryEvaluate days).IsNone ->
            Option.map2 (fun date n -> TemporalConstruction.dateOfDayNumber (TemporalConstruction.plus (TemporalConstruction.asInt64 (TemporalConstruction.dayNumberOf date)) (TemporalConstruction.asInt64 n))) (targetS ()) (eval ctx days)

        | "AddMonths" | "AddYears" as addMethod, [ amount ] when amount.Type = typeof<int> ->
            let monthsPerUnit = if addMethod = "AddYears" then 12 else 1
            let moved resultType value = TemporalConstruction.addMonths eval ctx resultType monthsPerUnit value amount
            if m.DeclaringType = typeof<DateOnly> then targetS () |> Option.bind (moved LogicalTypes.Date)
            elif m.DeclaringType = typeof<DateTime> then targetS () |> Option.bind (moved LogicalTypes.Datetime)
            elif m.DeclaringType = typeof<DateTimeOffset> then
                targetS () |> Option.bind (fun t -> moved LogicalTypes.DatetimeUtc (ScalarExpr.Cast(t, LogicalTypes.DatetimeUtc, false)))
            else None

        // An amount the row gives; AddMilliseconds of a constant too.
        | addMethod, [ amount ] when
            (m.DeclaringType = typeof<DateTime> || m.DeclaringType = typeof<DateTimeOffset>)
            && amount.Type = typeof<float>
            && (TemporalConstruction.ticksOfUnit addMethod).IsSome
            && (addMethod = "AddMilliseconds" || addMethod = "AddMicroseconds" || (PartialEvaluator.tryEvaluate amount).IsNone)
            ->
            let resultType = if m.DeclaringType = typeof<DateTime> then LogicalTypes.Datetime else LogicalTypes.DatetimeUtc
            targetS () |> Option.bind (fun t -> TemporalConstruction.addUnits eval ctx resultType (TemporalConstruction.ticksOfUnit addMethod).Value t amount)

        | ("AddHours" | "AddMinutes") as addMethod, [ amount ] when m.DeclaringType = typeof<TimeOnly> ->
            match targetS (), PartialEvaluator.tryEvaluate amount with
            | Some time, Some(:? float as amount) ->
                Some(TemporalConstruction.timeLater time (int64 (amount * float (TemporalConstruction.ticksOfUnit addMethod).Value)))
            // A row's amount: AddTicks((long)(value * ticks of the unit)); (long)NaN is 0.
            | Some time, None ->
                eval ctx amount
                |> Option.map (fun value ->
                    let unit = ScalarExpr.Literal(LiteralValue.Float64(float (TemporalConstruction.ticksOfUnit addMethod).Value))
                    let ticks = ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.Multiply, value, unit), LogicalTypes.Int64, false)
                    let ticks = ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNan, value), ScalarExpr.Literal(LiteralValue.Int64 0L), ticks)
                    TemporalConstruction.timeLaterBy time ticks)
            | _ -> None

        | "AddDays" | "AddHours" | "AddMinutes" | "AddSeconds" as addOp, [ offsetExpr ] ->
            // .NET's AddUnits: the whole units, then the fraction's ticks cut toward zero (TimeSpan.FromDays rounds); the
            // engine keeps microseconds, below which an instant is floored. None out of range, where .NET throws.
            let offsetOf (amount: float) =
                let ticksPerUnit =
                    match addOp with
                    | "AddDays" -> TimeSpan.TicksPerDay
                    | "AddHours" -> TimeSpan.TicksPerHour
                    | "AddMinutes" -> TimeSpan.TicksPerMinute
                    | _ -> TimeSpan.TicksPerSecond
                if Double.IsNaN amount || Math.Abs amount > float (DateTime.MaxValue.Ticks / ticksPerUnit) then
                    None
                else
                    let whole = Math.Truncate amount
                    let ticks = int64 whole * ticksPerUnit + int64 ((amount - whole) * float ticksPerUnit)
                    let micros = if ticks >= 0L then ticks / 10L else (ticks - 9L) / 10L
                    Some(TimeSpan.FromTicks(micros * 10L))

            let resultType =
                if m.DeclaringType = typeof<DateTimeOffset> then LogicalTypes.DatetimeUtc
                elif m.DeclaringType = typeof<DateOnly> then LogicalTypes.Date
                else LogicalTypes.Datetime

            match targetS (), PartialEvaluator.tryEvaluate offsetExpr with
            | Some t, Some v ->
                offsetOf (Convert.ToDouble v)
                |> Option.map (fun offset -> ScalarExpr.Function(ScalarFunction.DtOffsetBy, [ t; ScalarExpr.Literal(LiteralValue.TimeSpan offset) ], resultType))
            | _ -> None
        | _ -> None