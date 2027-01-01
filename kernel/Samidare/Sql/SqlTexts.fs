namespace Kaminari.Samidare.Sql

open System
open Kaminari.Samidare.IR

/// Texts: parts of them, patterns, formats, what is read out of JSON.
module internal SqlTexts =
    open SqlBinding
    open SqlConversions
    open SqlOperators

    /// Whether a value is a text or has one: none of lists, structs, maps and bytes.
    let hasText (v: SqlValue) =
        match SqlTypes.classify v.Type with
        | SqlTypeClass.List _ | SqlTypeClass.Struct _ | SqlTypeClass.Map _ | SqlTypeClass.Blob | SqlTypeClass.Other -> false
        | _ -> true

    /// A value as text, for || and concat: a number, a date or a time as CAST(... AS VARCHAR) writes it.
    let asText (binder: SqlBinder) (e: SqlExpr) (v: SqlValue) =
        match SqlTypes.classify v.Type with
        | SqlTypeClass.String -> v
        | SqlTypeClass.Null -> nullOf LogicalTypes.String
        | _ when hasText v -> castTo binder e.Span e.Span v LogicalTypes.String false
        | SqlTypeClass.List _ -> fail binder e.Span $"|| and concat take text, and {SqlTypes.display v.Type} is a list" (Some "array_to_string(list, ', ') makes one text of its items.")
        | _ -> fail binder e.Span $"|| and concat take text, and there is none for a {SqlTypes.display v.Type}" (match SqlTypes.classify v.Type with SqlTypeClass.Struct _ -> Some "Name the fields: s.a || s.b." | SqlTypeClass.Blob -> Some "decode(x) gives the text bytes are in UTF-8, hex(x) one of any bytes." | _ -> None)

    /// The functions of regular expressions: `s` the text, the first argument. The pattern, its options and a replacement are literals.
    let byPattern (binder: SqlBinder) (span: SqlSpan) (name: string) (call: SqlFunctionCall) (args: SqlValue list) (s: ScalarExpr) : SqlValue =
        let str (t: string) = lit (LiteralValue.String t)
        let fn (f: ScalarFunction) (args: ScalarExpr list) (t: LogicalType) = ScalarExpr.Function(f, args, t)
        let texts = LogicalType.ListOf LogicalTypes.String
        let most = if name = "regexp_replace" || name.StartsWith("regexp_extract", StringComparison.Ordinal) then 4 else 3
        let least = if name = "regexp_replace" then 3 else 2
        if args.Length < least || args.Length > most then fail binder span $"{name}() takes {least} to {most} arguments, not {args.Length}" None
        // (regexp_extract(x, pattern, 'i'): the options, of the whole match.)
        let optionsAt =
            match name, args with
            | ("regexp_extract" | "regexp_extract_all"), [ _; _; { Expr = ScalarExpr.Literal(LiteralValue.String _) } ] -> 2
            | _ -> most - 1
        let literal (i: int) (what: string) =
            match args.[i].Expr with
            | ScalarExpr.Literal(LiteralValue.String t) -> t
            | _ -> fail binder call.Arguments.[i].Span $"{what} of {name}() must be a text written as a literal" None
        let returned =
            match name with
            | "regexp_matches"
            | "regexp_full_match" -> LogicalTypes.Boolean
            | "regexp_replace"
            | "regexp_extract" -> LogicalTypes.String
            | _ -> texts
        let isExtract = name.StartsWith("regexp_extract", StringComparison.Ordinal)
        if args |> List.exists (fun a -> SqlTypes.isNull a.Type) then nullOf returned
        else
            let options = if args.Length > optionsAt then literal optionsAt "The options" else ""
            let optionsSpan = if args.Length > optionsAt then call.Arguments.[optionsAt].Span else span
            let mutable read = { IgnoresCase = false; DotIsAny = false }
            let mutable isPlain = false
            let mutable everywhere = false
            for c in options do
                match c with
                | 'i' -> read <- { read with IgnoresCase = true }
                | 'c' -> read <- { read with IgnoresCase = false }
                | 's' -> read <- { read with DotIsAny = true }
                | 'm'
                | 'n'
                | 'p' -> read <- { read with DotIsAny = false }
                | 'l' -> isPlain <- true
                | 'g' when name = "regexp_replace" -> everywhere <- true
                | 'g' -> fail binder optionsSpan $"The option g is for regexp_replace(), not {name}()" (Some(if name = "regexp_extract" then "regexp_extract_all() gives every match." else "Leave it out."))
                | _ -> fail binder optionsSpan $"{name}() has no option {c}" (Some "i ignores case, c does not, s has . match a line feed too, l takes the pattern as plain text, and g replaces every match.")
            /// The group asked for: 0 the whole match; or the names several are given.
            let group, names =
                if not isExtract || args.Length < 3 || optionsAt = 2 then 0, []
                else
                    match args.[2].Expr, call.Arguments.[2].Kind with
                    | ScalarExpr.Literal(LiteralValue.Int32 n), _ when n >= 0 -> n, []
                    | _, SqlExprKind.ArrayLiteral items when name = "regexp_extract" ->
                        let named (item: SqlExpr) =
                            match item.Kind with
                            | SqlExprKind.Literal(SqlLiteral.String n) -> n
                            | _ -> fail binder item.Span "The groups' names must be texts written as literals" None
                        items.Length, List.map named items
                    | _ -> fail binder call.Arguments.[2].Span $"The group of {name}() must be a whole number (0 or more) written as a literal" None
            let written = literal 1 "The pattern"
            // (Every group that captures costs: only where one is read.)
            let captures = group > 0 || name = "regexp_replace" && (literal 2 "The replacement").Contains '\\'
            let pattern =
                if isPlain then { Net = SqlPatterns.plain read written; Groups = 0 }
                else
                    match SqlPatterns.translate read captures written with
                    | Ok p -> p
                    | Error what -> fail binder call.Arguments.[1].Span $"The pattern has {what}, which is not supported" (Some "Patterns are those of RE2, as in DuckDB: no lookaround and no backreferences.")
            if group > pattern.Groups then
                fail binder call.Arguments.[2].Span $"The pattern has {pattern.Groups} group(s), and {name}() is asked for {group}" (Some "A group is what stands between parentheses: '([a-z]+)@(.+)'.")
            let regex = str pattern.Net
            let isFalse = lit (LiteralValue.Bool false)
            let orEmpty (group: int) =
                let found = fn ScalarFunction.StrExtract [ s; regex; lit (LiteralValue.Int32 group) ] LogicalTypes.String
                ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, s), lit (LiteralValue.Null LogicalTypes.String), ScalarExpr.Coalesce [ found; str "" ])
            match name with
            | "regexp_matches"
            | "regexp_full_match" ->
                let net = if name = "regexp_full_match" then (SqlPatterns.whole pattern).Net else pattern.Net
                value (PatternShapes.test s net |> Option.defaultValue (fn ScalarFunction.StrContains [ s; str net; isFalse ] LogicalTypes.Boolean)) LogicalTypes.Boolean
            | "regexp_replace" ->
                let put =
                    match SqlPatterns.replacement pattern.Groups (literal 2 "The replacement") with
                    | Ok put -> put
                    | Error what -> fail binder call.Arguments.[2].Span what None
                let replaced =
                    match PatternShapes.plain pattern.Net with
                    | Some plain when everywhere && not (put.Contains '$') -> fn ScalarFunction.ReplaceAll [ s; str plain; str put; lit (LiteralValue.Bool true) ] LogicalTypes.String
                    | _ when everywhere -> fn ScalarFunction.ReplaceAll [ s; regex; str put; isFalse ] LogicalTypes.String
                    | _ -> fn ScalarFunction.Replace [ s; regex; str put; lit (LiteralValue.Int64 1L) ] LogicalTypes.String
                value replaced LogicalTypes.String
            | "regexp_extract" when not names.IsEmpty ->
                let made = structValue (names |> List.mapi (fun i n -> n, value (orEmpty (i + 1)) LogicalTypes.String))
                value (ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, s), lit (LiteralValue.Null made.Type), made.Expr)) made.Type
            | "regexp_extract" -> value (orEmpty group) LogicalTypes.String
            | "regexp_extract_all" -> value (fn ScalarFunction.StrExtractAll [ s; regex; lit (LiteralValue.Int32 group) ] texts) texts
            | _ ->
                // (Between matches of nothing there is no telling where a part ends; of the empty pattern alone it is each character.)
                if written <> "" && SqlPatterns.matchesNothing pattern then
                    fail binder call.Arguments.[1].Span $"The pattern of {name}() matches the empty text too, which separates nothing" (Some "Ask for one character at least: ',+' instead of ',*'.")
                match (if written = "" then Some "" else PatternShapes.plain pattern.Net) with
                | Some separator -> value (fn ScalarFunction.StrSplit [ s; str separator; lit (LiteralValue.Bool true) ] texts) texts
                | None -> value (fn ScalarFunction.StrSplit [ s; regex; isFalse ] texts) texts

    /// `format('{:>8,.2f} ...', x, ...)`, `printf('%8.2f ...', x, ...)`: the format's own text and the values written as it asks for; NULL where one of them is.
    let formatted (binder: SqlBinder) (span: SqlSpan) (name: string) (spans: SqlSpan list) (format: string) (args: SqlValue list) : SqlValue =
        let refuse (message: string) (hint: string option) = fail binder spans.Head $"The format of {name}(): {message}" hint
        let isPrintf = name = "printf"
        let pieces = try (if isPrintf then SqlTextFormats.printf else SqlTextFormats.format) format with SqlTextFormatError(message, hint) -> refuse message hint
        let used = pieces |> List.choose (function SqlTextPiece.Value(i, _, _, _) -> Some i | _ -> None) |> Set.ofList
        args |> List.iteri (fun i _ ->
            if not (used.Contains i) then
                let count = if used.IsEmpty then "no value" elif used.Count = 1 then "1 value" else $"{used.Count} values"
                fail binder spans.[i + 1] $"The format of {name}() asks for {count}, and this one is none of them" None)
        let written (index: int) (spec: SqlTextSpec) (written: string) (at: int) : ScalarExpr =
            if index >= args.Length then refuse $"'{written}' at character {at} is value {index + 1} behind the format, and there are {args.Length}" None
            let v = args.[index]
            let shown = SqlTypes.display v.Type
            let refused (why: string) (hint: string) = refuse $"'{written}' at character {at} {why}" (Some hint)
            let isInteger, isNumber = SqlTypes.isInteger v.Type, SqlTypes.isNumeric v.Type
            /// The value by a notation for numbers, or as a text (`None`).
            let by (notation: ValueNotation option) (e: ScalarExpr) =
                let isText = notation.IsNone
                if isText && (spec.Sign.IsSome || spec.Separator.IsSome || spec.Zeros || spec.Align = Some '=') then
                    refused $"asks for a sign, groups of digits or zeros, and writes a text (its value is of type {shown})" "Those are for numbers."
                let f =
                    { Notation = notation |> Option.defaultValue ValueNotation.Plain
                      Upper = Char.IsAsciiLetterUpper spec.Letter
                      Precision = (match notation with Some(ValueNotation.Fixed | ValueNotation.Scientific | ValueNotation.General) -> Some(spec.Precision |> Option.defaultValue 6) | _ -> spec.Precision)
                      Plus = (match spec.Sign with Some '+' -> "+" | Some ' ' -> " " | _ -> "")
                      Separator = (match spec.Separator with Some c -> string c | None -> "")
                      Width = spec.Width
                      Alignment =
                        (match spec.Align with
                         | _ when spec.Zeros -> ValueAlignment.Inside
                         | Some '<' -> ValueAlignment.Start
                         | Some '>' -> ValueAlignment.End
                         | Some '^' -> ValueAlignment.Center
                         | Some _ -> ValueAlignment.Inside
                         | None -> if isText then ValueAlignment.Start else ValueAlignment.End)
                      Fill = if spec.Zeros then "0" else spec.Fill }
                let isBare = f.Notation = ValueNotation.Plain && f.Width = 0 && f.Precision.IsNone && f.Plus = "" && f.Separator = ""
                if isBare then ScalarExpr.Cast(e, LogicalTypes.String, isText)
                else ScalarExpr.Function(ScalarFunction.FormattedText f, [ e ], LogicalTypes.String)
            let asText () =
                match SqlTypes.classify v.Type with
                | SqlTypeClass.String -> v.Expr
                | _ -> (castTo binder spans.[index + 1] spans.[index + 1] v LogicalTypes.String false).Expr
            /// (An integer has no more than 20 digits.)
            let whole = lazy (match SqlTypes.classify v.Type with SqlTypeClass.Integer(64, _) -> v.Expr | _ -> ScalarExpr.Cast(v.Expr, LogicalTypes.Int64, true))
            let exact = lazy (if isInteger then ScalarExpr.Cast(v.Expr, LogicalTypes.decimalOf 38 0, false) else v.Expr)
            match spec.Letter with
            | _ when SqlTypes.isNull v.Type -> lit (LiteralValue.Null LogicalTypes.String)
            | '\000' when isInteger ->
                if spec.Precision.IsSome then refused $"asks for places of an integer" "With f it has them: {:.2f}."
                by (Some ValueNotation.Plain) whole.Value
            | '\000' when isNumber -> by (Some(if spec.Precision.IsSome then ValueNotation.General else ValueNotation.Plain)) v.Expr
            | '\000'
            | 's' ->
                let text = asText ()
                if spec.Width = 0 && spec.Precision.IsNone && not spec.Zeros && spec.Sign.IsNone && spec.Separator.IsNone && spec.Align <> Some '=' then text else by None text
            | 'd'
            | 'x'
            | 'X' when not isInteger ->
                refused $"writes an integer, not a value of type {shown}" (if isNumber then "Without places: " + (if isPrintf then "%.0f" else "{:.0f}") + "; or convert it: x::BIGINT." elif isPrintf then "%s takes any value." else "{} takes any value.")
            | ('d' | 'x' | 'X') when spec.Precision.IsSome -> refused "asks for places of an integer" (if isPrintf then "Zeros before it: %05d; places behind it: %.2f." else "Zeros before it: {:05d}; places behind it: {:.2f}.")
            | 'd' -> by (Some ValueNotation.Plain) whole.Value
            | 'x'
            | 'X' when spec.Separator.IsSome -> refused "parts hexadecimal digits into groups" "Groups are for the other notations."
            | 'x'
            | 'X' when isPrintf ->
                // (As C has it: the bits of the number, one below 0 in 64 of them.)
                if spec.Sign.IsSome then refused "asks for a sign before hexadecimal digits" "They have none: a number below 0 is written by its 64 bits."
                let digits = ScalarExpr.Function(ScalarFunction.IntegerHex(spec.Letter = 'X'), [ whole.Value ], LogicalTypes.String)
                if spec.Width = 0 then digits
                else
                    let alignment = if spec.Align = Some '<' then ValueAlignment.Start else ValueAlignment.End
                    let f = { Notation = ValueNotation.Plain; Upper = false; Precision = None; Plus = ""; Separator = ""; Width = spec.Width; Alignment = alignment; Fill = (if spec.Zeros then "0" else spec.Fill) }
                    ScalarExpr.Function(ScalarFunction.FormattedText f, [ digits ], LogicalTypes.String)
            | 'x'
            | 'X' -> by (Some ValueNotation.Hexadecimal) whole.Value
            | _ when not isNumber -> refused $"writes a number, not a value of type {shown}" ((if isPrintf then "%s" else "{}") + " takes any value.")
            | 'f'
            | 'F' -> by (Some ValueNotation.Fixed) exact.Value
            | 'e'
            | 'E' -> by (Some ValueNotation.Scientific) exact.Value
            | _ -> by (Some ValueNotation.General) exact.Value
        match pieces |> List.map (function SqlTextPiece.Text s -> lit (LiteralValue.String s) | SqlTextPiece.Value(i, spec, text, at) -> written i spec text at) with
        | [] -> value (lit (LiteralValue.String "")) LogicalTypes.String
        | [ one ] -> value one LogicalTypes.String
        | texts -> joinedTexts texts

    /// The path that a key into JSON says: a member's name, an item's number from 0 (below 0 from the end) or a path (`$.a[0]`), written as a literal. None for NULL.
    let jsonPath (binder: SqlBinder) (name: string) (span: SqlSpan, key: SqlValue) : string option =
        match key.Expr with
        | _ when SqlTypes.isNull key.Type -> None
        | ScalarExpr.Literal(LiteralValue.String "") -> fail binder span "The key is empty" (Some "The whole text is '$', the member with an empty name '$.\"\"'.")
        | ScalarExpr.Literal(LiteralValue.String s) when s.[0] = '/' ->
            fail binder span $"'{s}' is a JSON pointer, which is not supported" (Some $"Write a path: '$.a.b[0]'. A name that begins with a slash is '{Kaminari.Sazanami.Json.JsonPath.OfName s}'.")
        | ScalarExpr.Literal(LiteralValue.String s) when s.[0] = '$' ->
            try Kaminari.Sazanami.Json.JsonPath.Parse s |> ignore
            with :? FormatException as e -> fail binder span $"'{s}' is no path into JSON: {e.Message}" (Some $"A path is '$.name[0]', with names in double quotes where they hold a point: '$.\"a.b\"'. A name that begins with $ is '{Kaminari.Sazanami.Json.JsonPath.OfName s}'.")
            Some s
        | ScalarExpr.Literal(LiteralValue.String s) -> Some(Kaminari.Sazanami.Json.JsonPath.OfName s)
        | ScalarExpr.Literal(LiteralValue.Int32 n) -> Some(Kaminari.Sazanami.Json.JsonPath.OfIndex n)
        | _ ->
            fail binder span $"The key {name} reads a value by is written as a literal or given as a parameter: a name, a number from 0 on, or a path"
                (Some "j -> 'name', j -> 0, j -> '$.a[0]'. A function of each item (x -> ...) stands in list_transform and list_filter alone.")

    /// `reading` of the value at `key` in a JSON text: a member's name, an item's number from 0 (below 0 from the end) or a path (`$.a[0]`), written as a literal; the whole
    /// text's where there is none.
    let jsonRead (binder: SqlBinder) (name: string) (reading: JsonReading) (textSpan: SqlSpan) (text: SqlValue) (key: (SqlSpan * SqlValue) option) : SqlValue =
        let t = match reading with JsonReading.Length -> LogicalTypes.Int64 | JsonReading.Exists -> LogicalTypes.Boolean | JsonReading.Names -> LogicalType.ListOf LogicalTypes.String | JsonReading.Json -> SqlTypes.Json | _ -> LogicalTypes.String
        let json =
            match SqlTypes.classify text.Type with
            | SqlTypeClass.String -> text.Expr
            | SqlTypeClass.Null -> lit (LiteralValue.Null LogicalTypes.String)
            | other ->
                let hint =
                    match other with
                    | SqlTypeClass.Struct _ -> "A struct's field is read as s.a."
                    | SqlTypeClass.Map _ -> "A map's value is read as m['key']."
                    | SqlTypeClass.List _ -> "A list's item is read as l[1], from 1 on."
                    | _ -> "JSON is text: cast it to VARCHAR where it holds JSON."
                fail binder textSpan $"{name} reads JSON, which is a text, not a value of type {SqlTypes.display text.Type}" (Some hint)
        let path =
            match key with
            | None -> Some "$"
            | Some key -> jsonPath binder name key
        match path with
        | None -> nullOf t
        | Some path ->
            // (Of the JSON a step before took: one path, and the text is read once.)
            let json, path =
                match json with
                | ScalarExpr.Function(ScalarFunction.JsonRead(JsonReading.Json, before), [ whole; _ ], _) -> whole, before + path.Substring 1
                | _ -> json, path
            let isMany = Kaminari.Sazanami.Json.JsonPath.Parse(path).IsMany
            match reading with
            | JsonReading.Json
            | JsonReading.Text when isMany ->
                let t = LogicalType.ListOf t
                value (ScalarExpr.Function(ScalarFunction.JsonReadAll(reading, path), [ json; ScalarExprOps.unguarded ], t)) t
            | JsonReading.Exists -> value (ScalarExpr.Function(ScalarFunction.JsonRead(reading, path), [ json; ScalarExprOps.unguarded ], t)) t
            | _ when isMany ->
                let span = match key with Some(span, _) -> span | None -> textSpan
                fail binder span $"{name} tells of one value, and a path with * leads to many" (Some $"Of each of them: list_transform(j -> '$.a[*]', x -> {name.TrimEnd('(', ')')}(x)). As a list of texts they are j ->> '$.a[*]'.")
            | _ -> value (ScalarExpr.Function(ScalarFunction.JsonRead(reading, path), [ json; ScalarExprOps.unguarded ], t)) t

    /// The place of a text's character, numbered from 1, or below 0 from the last one, as a slice's offset: from 0, or below 0
    /// from the end. 0 is before the first.
    let placeInText (number: ScalarExpr) : ScalarExpr =
        match number with
        | ScalarExpr.Literal(LiteralValue.Int64 n) -> lit (LiteralValue.Int64(if n > 0L then n - 1L else n))
        | _ -> ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Gt, number, lit (LiteralValue.Int64 0L)), less number 1L, number)

    /// `s[n]`: a text's character by its number, from 1, or below 0 from the last one, as DuckDB has it; the empty text where it has none there.
    let character (binder: SqlBinder) (text: SqlValue) (span: SqlSpan) (number: SqlValue) : SqlValue =
        let long (v: int64) = lit (LiteralValue.Int64 v)
        match whole binder span "A text's subscript" number with
        | ScalarExpr.Literal(LiteralValue.Null _) -> nullOf LogicalTypes.String
        | n ->
            let count =
                match n with
                | ScalarExpr.Literal(LiteralValue.Int64 n) -> long (if n = 0L then 0L else 1L)
                | _ -> ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Eq, n, long 0L), long 0L, long 1L)
            value (ScalarExpr.Function(ScalarFunction.Slice, [ text.Expr; placeInText n; count ], LogicalTypes.String)) LogicalTypes.String

    /// `s[low:high]`: a text's characters numbered low to high, both in, as DuckDB has it: numbered from 1, or below 0 from the
    /// last one (`s[-3:]`: the last three); a bound left out is the text's end on its side, and what lies outside the text is cut off.
    let textSlice (binder: SqlBinder) (text: SqlValue) (low: (SqlSpan * SqlValue) option) (high: (SqlSpan * SqlValue) option) : SqlValue =
        let long (v: int64) = lit (LiteralValue.Int64 v)
        let bound (span: SqlSpan, v: SqlValue) =
            match whole binder span "A slice's bound" v with
            // (No text is as long: what is worked out of a bound stays in its type.)
            | ScalarExpr.Literal(LiteralValue.Int64 n) -> long (Math.Clamp(n, -(1L <<< 40), 1L <<< 40))
            | e -> e
        let below (e: ScalarExpr) = ScalarExpr.Binary(BinaryOp.Lt, e, long 0L)
        let atLeast0 (e: ScalarExpr) =
            match e with
            | ScalarExpr.Literal(LiteralValue.Int64 n) -> long (max n 0L)
            | _ -> ScalarExpr.Conditional(below e, long 0L, e)
        let part (offset: ScalarExpr) (count: ScalarExpr) = value (ScalarExpr.Function(ScalarFunction.Slice, [ text.Expr; offset; count ], LogicalTypes.String)) LogicalTypes.String
        match low |> Option.map bound |> Option.defaultValue (long 1L), high |> Option.map bound with
        | ScalarExpr.Literal(LiteralValue.Null _), _
        | _, Some(ScalarExpr.Literal(LiteralValue.Null _)) -> nullOf LogicalTypes.String
        | low, None -> part (placeInText low) (lit (LiteralValue.Null LogicalTypes.Int64))
        // Both counted from the last character: the text's length is not asked for.
        | ScalarExpr.Literal(LiteralValue.Int64 first), Some(ScalarExpr.Literal(LiteralValue.Int64 last)) when first < 0L && last < 0L -> part (long first) (long (max 0L (last - first + 1L)))
        | low, Some high ->
            let characters = ScalarExpr.Cast(ScalarExpr.Function(ScalarFunction.LenChars, [ text.Expr ], LogicalTypes.UInt32), LogicalTypes.Int64, false)
            let fromEnd (e: ScalarExpr) = ScalarExpr.Binary(BinaryOp.Add, characters, e)
            // How many characters lie before the slice, and before its end.
            let start =
                match low with
                | ScalarExpr.Literal(LiteralValue.Int64 n) when n >= 0L -> long (max (n - 1L) 0L)
                | ScalarExpr.Literal _ -> atLeast0 (fromEnd low)
                | _ -> atLeast0 (ScalarExpr.Conditional(below low, fromEnd low, less low 1L))
            let stop =
                match high with
                | ScalarExpr.Literal(LiteralValue.Int64 n) when n >= 0L -> high
                | ScalarExpr.Literal(LiteralValue.Int64 n) -> fromEnd (long (n + 1L))
                | _ -> ScalarExpr.Conditional(below high, fromEnd (ScalarExpr.Binary(BinaryOp.Add, high, long 1L)), high)
            let count =
                match stop, start with
                | ScalarExpr.Literal(LiteralValue.Int64 stop), ScalarExpr.Literal(LiteralValue.Int64 start) -> long (stop - start)
                | _, ScalarExpr.Literal(LiteralValue.Int64 0L) -> stop
                | _ -> ScalarExpr.Binary(BinaryOp.Subtract, stop, start)
            part start (atLeast0 count)

    /// `x[low:high]`, `list_slice(x, low, high)`, of a list; of a text `textSlice`: the items numbered low to high, both in, numbered from 1, or below 0
    /// from the last one (`x[-2:]`: the last two), as DuckDB has it. A bound left out is the list's end on its side, and what lies outside the
    /// list is cut off; no item between them: the empty list. NULL for a NULL list or bound.
    let slice (binder: SqlBinder) (span: SqlSpan) (list: SqlValue) (low: (SqlSpan * SqlValue) option) (high: (SqlSpan * SqlValue) option) : SqlValue =
        match SqlTypes.classify list.Type with
        | SqlTypeClass.List _ ->
            let one = lit (LiteralValue.Int64 1L)
            let bound (boundSpan: SqlSpan, v: SqlValue) : ScalarExpr =
                match whole binder boundSpan "A slice's bound" v with
                // (0 and below: before the first item.)
                | ScalarExpr.Literal(LiteralValue.Int64 n) when n >= 0L -> lit (LiteralValue.Int64 n)
                | ScalarExpr.Literal(LiteralValue.Null _) as none -> none
                | e ->
                    let zero = lit (LiteralValue.Int64 0L)
                    let isBelow (e: ScalarExpr) = ScalarExpr.Binary(BinaryOp.Lt, e, zero)
                    let placed = ScalarExpr.Binary(BinaryOp.Add, ScalarExpr.Binary(BinaryOp.Add, itemCount list.Expr, e), one)
                    let fromEnd = ScalarExpr.Conditional(isBelow placed, zero, placed)
                    match e with
                    | ScalarExpr.Literal _ -> fromEnd
                    | _ -> ScalarExpr.Conditional(isBelow e, fromEnd, e)
            let start =
                match low |> Option.map bound with
                | None -> one
                | Some(ScalarExpr.Literal(LiteralValue.Int64 n)) -> lit (LiteralValue.Int64(max n 1L))
                | Some e -> ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Lt, e, one), one, e)
            let length =
                match high |> Option.map bound, start with
                | None, _ -> ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, start), lit (LiteralValue.Null LogicalTypes.Int64), lit (LiteralValue.Int64 Int64.MaxValue))
                | Some(ScalarExpr.Literal(LiteralValue.Int64 last)), ScalarExpr.Literal(LiteralValue.Int64 first) -> lit (LiteralValue.Int64(max 0L (last - first + 1L)))
                | Some last, _ -> ScalarExpr.Binary(BinaryOp.Add, ScalarExpr.Binary(BinaryOp.Subtract, last, start), one)
            value (ScalarExpr.Function(ScalarFunction.ListSlice, [ list.Expr; less start 1L; length ], list.Type)) list.Type
        | SqlTypeClass.String -> textSlice binder list low high
        | SqlTypeClass.Null -> nullOf LogicalTypes.Null
        | _ -> fail binder span $"A slice reads a list's items or a text's characters; {SqlTypes.display list.Type} is neither" None

    /// `x[low:high:step]`, `list_slice(x, low, high, step)`: of the slice each step-th item, its first one on; with a step below 0 from the one
    /// numbered `low` down to the one numbered `high` (`x[:-:-1]`: the list from its end to its beginning).
    let steppedSlice (binder: SqlBinder) (span: SqlSpan) (list: SqlValue) (low: (SqlSpan * SqlValue) option) (high: (SqlSpan * SqlValue) option) (stepSpan: SqlSpan, step: SqlValue) : SqlValue =
        match whole binder stepSpan "A slice's step" step with
        | ScalarExpr.Literal(LiteralValue.Null _) -> nullOf list.Type
        | ScalarExpr.Literal(LiteralValue.Int64 0L) -> fail binder stepSpan "A slice's step is not 0" (Some "1 takes every item, 2 every second one, -1 every one from the last to the first.")
        | ScalarExpr.Literal(LiteralValue.Int64 by) when by <> Int64.MinValue ->
            match SqlTypes.classify list.Type with
            | SqlTypeClass.List itemType ->
                let part = if by > 0L then slice binder span list low high else slice binder span list high low
                let part = if by > 0L then part.Expr else ScalarExpr.Function(ScalarFunction.ListReverse, [ part.Expr ], part.Type)
                if abs by = 1L then value part list.Type
                else
                    let numbered = (sideBySide [ ItemField, part, itemType ] (Some NumberField)).Expr
                    let number = less (fieldOf (ScalarExpr.Column "") (NumberField, LogicalTypes.Int64)) 1L
                    let isTaken = ScalarExpr.Binary(BinaryOp.Eq, ScalarExpr.Binary(BinaryOp.Modulo, number, lit (LiteralValue.Int64(abs by))), lit (LiteralValue.Int64 0L))
                    let taken = ScalarExpr.Function(ScalarFunction.ListFilter, [ numbered; isTaken ], LogicalType.Unknown)
                    value (ScalarExpr.Function(ScalarFunction.ListEval, [ taken; fieldOf (ScalarExpr.Column "") (ItemField, itemType) ], list.Type)) list.Type
            | SqlTypeClass.String -> fail binder stepSpan "A slice of a text has no step" (Some "Take its characters as a list, and join them: array_to_string(string_split(x, '')[1:9:2], '').")
            | _ -> slice binder span list low high
        | _ -> fail binder stepSpan "A slice's step is a whole number written as a literal" None
