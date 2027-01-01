namespace Kaminari.Samidare.Sql

open System
open System.Buffers
open System.Collections.Frozen
open System.Globalization

[<RequireQualifiedAccess>]
type internal SqlTokenKind =
    /// An unquoted word: a keyword or a name.
    | Word
    | QuotedIdentifier
    | Integer
    | Decimal
    | Float
    | String
    /// A number with Spark's type suffix (`10L`, `1.5D`, `2BD`): its text as written.
    | SuffixedNumber
    /// A value given beside the text, its name in `Text`: `@name`, `$name`, `$1`, or `?`, whose name is its number among them; or a hole of an interpolated
    /// text (`{day}`), as written.
    | Parameter
    /// Punctuation or an operator, its text in `Text`.
    | Symbol
    | End

/// A token: for a word or a number its text as written, for a quoted name or a string its value.
[<Struct>]
type internal SqlToken = { Kind: SqlTokenKind; Text: string; Span: SqlSpan }

module internal SqlLexer =

    /// Words that never name a column or table unquoted, so a word after an expression or a table is an alias
    /// only when it is not one of them (`FROM t LEFT JOIN u`, `SELECT x FROM`).
    let reserved: FrozenSet<string> =
        FrozenSet.ToFrozenSet(
            [ "ALL"; "AND"; "AS"; "BETWEEN"; "BY"; "CASE"; "CAST"; "CROSS"; "DISTINCT"; "ELSE"; "END"; "ESCAPE"
              "EXCEPT"; "EXISTS"; "FALSE"; "FETCH"; "FROM"; "FULL"; "GROUP"; "HAVING"; "IN"; "INNER"; "INTERSECT"; "IS"
              "JOIN"; "LATERAL"; "LEFT"; "LIKE"; "LIMIT"; "NATURAL"; "NOT"; "NULL"; "OFFSET"; "ON"; "OR"; "ORDER"
              "OUTER"; "OVER"; "QUALIFY"; "RIGHT"; "SELECT"; "THEN"; "TRUE"; "TRY_CAST"; "UNION"; "USING"; "WHEN"
              "WHERE"; "WINDOW"; "WITH" ],
            StringComparer.OrdinalIgnoreCase)

    /// The functions that take one of each item of a list as their second argument: `list_transform(l, x -> x + 1)`.
    let itemFunctions: FrozenSet<string> = FrozenSet.ToFrozenSet [ "list_transform"; "array_transform"; "list_apply"; "array_apply"; "list_filter"; "array_filter"; "apply"; "filter"; "list_reduce"; "array_reduce"; "reduce" ]

    let isReserved (word: string) = reserved.Contains word

    let private isWordStart (c: char) = Char.IsLetter c || c = '_'
    let private isWordPart (c: char) = Char.IsLetterOrDigit c || c = '_' || c = '$'

    /// A name behind a `$` has no other one in it, which would end the opening of a string: `$tag$`.
    let private isTagPart (c: char) = Char.IsLetterOrDigit c || c = '_'

    let private singles = "(),.;*+-/%=<>[]{}:"
    let private commentMarks = SearchValues.Create("*/")

    /// The operator of two characters or three at `i`, or null.
    let private pairAt (dialect: SqlDialect) (text: string) (i: int) =
        if i + 1 >= text.Length then null
        else
            match text.[i], text.[i + 1] with
            | '<', '=' when i + 2 < text.Length && text.[i + 2] = '>' -> "<=>"
            | '<', '-' when not dialect.IsSpark && i + 2 < text.Length && text.[i + 2] = '>' -> "<->"
            | '<', '<' when not dialect.IsSpark -> "<<"
            | '>', '>' when not dialect.IsSpark -> ">>"
            | '*', '*' when not dialect.IsSpark -> "**"
            | '/', '/' when not dialect.IsSpark -> "//"
            | '<', '>' -> "<>"
            | '!', '=' -> "!="
            | '!', '~' when not dialect.IsSpark -> if i + 2 < text.Length && text.[i + 2] = '*' then "!~*" else "!~"
            | '~', '*' when not dialect.IsSpark -> "~*"
            | '<', '=' -> "<="
            | '>', '=' -> ">="
            | '|', '|' -> "||"
            | '&', '&' when not dialect.IsSpark -> "&&"
            | '@', '>' when not dialect.IsSpark -> "@>"
            // (`x <@low` compares with a parameter; the operator before a name has a space behind it.)
            | '<', '@' when not dialect.IsSpark && not (i + 2 < text.Length && isWordStart text.[i + 2]) -> "<@"
            | ':', ':' when not dialect.IsSpark -> "::"
            | ':', '=' when not dialect.IsSpark -> ":="
            | '-', '>' when not dialect.IsSpark -> if i + 2 < text.Length && text.[i + 2] = '>' then "->>" else "->"
            | '=', '=' when dialect.IsSpark -> "=="
            | _ -> null

    /// Spark's numeric literal suffixes: the type a number with one has.
    let private suffixes = [ "BD"; "Y"; "S"; "L"; "D"; "F" ]

    let private isOctal (c: char) = c >= '0' && c <= '7'

    /// The base a letter behind a number's first 0 says, and its digits.
    let private radixOf (letter: char) : (Numerics.BigInteger * (char -> bool)) option =
        match letter with
        | 'x' | 'X' -> Some(Numerics.BigInteger 16, Char.IsAsciiHexDigit)
        | 'o' | 'O' -> Some(Numerics.BigInteger 8, isOctal)
        | 'b' | 'B' -> Some(Numerics.BigInteger 2, (fun c -> c = '0' || c = '1'))
        | _ -> None

    /// The tokens of a text. `holes` are the places of an interpolated text where a value stands, in order: each is a parameter whatever is written there.
    let tokenizeWith (holes: SqlSpan array) (dialect: SqlDialect) (text: string) : SqlToken array =
        let tokens = ResizeArray<SqlToken>(text.Length / 4 + 1)
        let fail (reason: string) (start: int) (length: int) (suggestion: string option) =
            raise (SqlException(reason, text, { Start = start; Length = length }, suggestion))
        let add kind value start stop = tokens.Add { Kind = kind; Text = value; Span = { Start = start; Length = stop - start } }
        /// Behind the digits from `i` on, among which an underscore may part two of them (`1_000`).
        let digitsOf (isDigit: char -> bool) (i: int) =
            let mutable j = i
            while j < text.Length && (isDigit text.[j] || (not dialect.IsSpark && text.[j] = '_' && j > i && j + 1 < text.Length && isDigit text.[j + 1])) do
                j <- j + 1
            j
        let digitsFrom = digitsOf Char.IsAsciiDigit
        /// A quoted text from `start` (its opening quote) whose quote doubles inside: its value and its end.
        let quoted (start: int) (quote: char) (what: string) =
            let builder = Text.StringBuilder()
            let mutable i = start + 1
            let mutable closed = false
            while not closed do
                match text.IndexOf(quote, i) with
                | -1 -> fail $"Unterminated {what}: no closing {quote}" start 1 (Some $"Close it with {quote}; write {quote}{quote} for a {quote} inside it.")
                | close when close + 1 < text.Length && text.[close + 1] = quote ->
                    builder.Append(text, i, close + 1 - i) |> ignore
                    i <- close + 2
                | close ->
                    builder.Append(text, i, close - i) |> ignore
                    i <- close + 1
                    closed <- true
            builder.ToString(), i
        /// A Spark string from `start` (its opening quote): a doubled quote is one quote, and backslash escapes are read
        /// as Spark reads them: `\ddd` octal, `\uXXXX`, `\UXXXXXXXX`, `\0 \b \n \r \t \Z`, `\%` and `\_` kept whole
        /// (LIKE's escapes), any other character as itself.
        let sparkString (start: int) (quote: char) =
            let builder = Text.StringBuilder()
            let hexAt (from: int) (count: int) =
                if from + count > text.Length then None
                else
                    match Int32.TryParse(text.AsSpan(from, count), NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture) with
                    | true, v -> Some v
                    | _ -> None
            let mutable i = start + 1
            let mutable closed = false
            while not closed do
                if i >= text.Length then
                    fail $"Unterminated string: no closing {quote}" start 1 (Some $"Close it with {quote}; write \\{quote} or {quote}{quote} for a {quote} inside it.")
                let c = text.[i]
                if c = quote then
                    if i + 1 < text.Length && text.[i + 1] = quote then
                        builder.Append quote |> ignore
                        i <- i + 2
                    else
                        closed <- true
                        i <- i + 1
                elif c = '\\' && i + 1 < text.Length then
                    let n = text.[i + 1]
                    if i + 3 < text.Length && n >= '0' && n <= '3' && isOctal text.[i + 2] && isOctal text.[i + 3] then
                        builder.Append(char ((int n - int '0') * 64 + (int text.[i + 2] - int '0') * 8 + (int text.[i + 3] - int '0'))) |> ignore
                        i <- i + 4
                    else
                        match n, hexAt (i + 2) 4, hexAt (i + 2) 8 with
                        | 'u', Some code, _ ->
                            builder.Append(char code) |> ignore
                            i <- i + 6
                        | 'U', _, Some code when code <= 0x10FFFF && (code < 0xD800 || code > 0xDFFF) ->
                            builder.Append(Char.ConvertFromUtf32 code) |> ignore
                            i <- i + 10
                        | _ ->
                            match n with
                            | '0' -> builder.Append '\000' |> ignore
                            | 'b' -> builder.Append '\b' |> ignore
                            | 'n' -> builder.Append '\n' |> ignore
                            | 'r' -> builder.Append '\r' |> ignore
                            | 't' -> builder.Append '\t' |> ignore
                            | 'Z' -> builder.Append '\u001A' |> ignore
                            | '%' | '_' -> builder.Append('\\').Append(n) |> ignore
                            | other -> builder.Append other |> ignore
                            i <- i + 2
                else
                    builder.Append c |> ignore
                    i <- i + 1
            builder.ToString(), i
        /// A Spark raw string (`r'...'`) from its quote: no escapes, up to the next quote.
        let rawString (quoteAt: int) =
            let quote = text.[quoteAt]
            match text.IndexOf(quote, quoteAt + 1) with
            | -1 -> fail $"Unterminated string: no closing {quote}" (quoteAt - 1) 2 None
            | close -> text.Substring(quoteAt + 1, close - quoteAt - 1), close + 1
        let mutable i = 0
        let mutable hole = 0
        /// Whether a text up to `stop` runs over the next hole.
        let holds (stop: int) = hole < holes.Length && holes.[hole].Start < stop
        let noHole (stop: int) (reason: string) (suggestion: string -> string) =
            if holds stop then
                let at = holes.[hole]
                let written = text.Substring(at.Start, at.Length)
                fail $"The value {written} stands {reason}" at.Start at.Length (Some(suggestion written))
        // Values are given by name or by place, and in one way in a text: what else is written would be counted among them, or not.
        let mutable parameters: (string * SqlSpan) option = None
        let mutable places = 0
        let parameter (way: string) (name: string) (start: int) (stop: int) =
            match parameters with
            | Some(other, first) when other <> way ->
                let written, before = text.Substring(start, stop - start), text.Substring(first.Start, first.Length)
                fail $"{written} is {way}, and {before} before it is {other}" start (stop - start) (Some "Give all values of a text in one way: by name (@day), by number ($1) or in their order (?).")
            | Some _ -> ()
            | None -> parameters <- Some(way, { Start = start; Length = stop - start })
            add SqlTokenKind.Parameter name start stop
        /// A string between two tags (`$$...$$`, `$tag$...$tag$`), whose opening is from `start` to `inside`: nothing in it is read, no quote and no backslash.
        let taggedString (start: int) (inside: int) =
            let tag = text.Substring(start, inside - start)
            match text.IndexOf(tag, inside, StringComparison.Ordinal) with
            | -1 -> fail $"Unterminated string: no closing {tag}" start tag.Length (Some $"Close it with {tag}.")
            | close ->
                noHole (close + tag.Length) "inside a string, where it would be its own name" (fun written -> $"Write it outside: ... || {written} || ...")
                add SqlTokenKind.String (text.Substring(inside, close - inside)) start (close + tag.Length)
                close + tag.Length
        while i < text.Length do
            let c = text.[i]
            if holds (i + 1) then
                let at = holes.[hole]
                let written = text.Substring(at.Start, at.Length)
                if i > 0 && isWordPart text.[i - 1] && (hole = 0 || holes.[hole - 1].End < i) || at.End < text.Length && isWordPart text.[at.End] then
                    fail $"The value {written} runs into a name or a number" at.Start at.Length
                        (Some "A value is no part of a name: put the text together without the $ where a name is to be made, and give the values by @name.")
                add SqlTokenKind.Parameter written at.Start at.End
                i <- at.End
                hole <- hole + 1
            elif Char.IsWhiteSpace c then
                i <- i + 1
            elif c = '-' && i + 1 < text.Length && text.[i + 1] = '-' then
                // (A value in a comment is not read; what its hole is written as may hold no line's end.)
                i <- match text.IndexOf('\n', i) with -1 -> text.Length | n -> n + 1
                while holds i do
                    hole <- hole + 1
            elif c = '/' && i + 1 < text.Length && text.[i + 1] = '*' then
                // Bracketed comments nest (ISO SQL).
                let start = i
                let mutable depth = 1
                i <- i + 2
                while depth > 0 do
                    match text.AsSpan(i).IndexOfAny(commentMarks) with
                    | -1 -> fail "Unterminated comment: no closing */" start 2 None
                    | relative ->
                        let j = i + relative
                        if text.[j] = '*' && j + 1 < text.Length && text.[j + 1] = '/' then
                            depth <- depth - 1
                            i <- j + 2
                        elif text.[j] = '/' && j + 1 < text.Length && text.[j + 1] = '*' then
                            depth <- depth + 1
                            i <- j + 2
                        else i <- j + 1
                while holds i do
                    hole <- hole + 1
            elif dialect.IsSpark && (c = 'r' || c = 'R') && i + 1 < text.Length && (text.[i + 1] = '\'' || text.[i + 1] = '"') then
                let value, stop = rawString (i + 1)
                add SqlTokenKind.String value i stop
                i <- stop
            elif isWordStart c then
                let start = i
                i <- i + 1
                while i < text.Length && isWordPart text.[i] do
                    i <- i + 1
                add SqlTokenKind.Word (text.Substring(start, i - start)) start i
            elif c = '@' && not dialect.IsSpark && i + 1 < text.Length && isWordStart text.[i + 1] then
                let start = i
                i <- i + 2
                while i < text.Length && isWordPart text.[i] do
                    i <- i + 1
                parameter "a name" (text.Substring(start + 1, i - start - 1)) start i
            elif (c = '$' || c = '@') && holds (i + 2) then
                let written = text.Substring(i + 1, holes.[hole].Length)
                fail $"The {c} before the value {written} is one too many" i 1 (Some $"A value is written {written} alone in an interpolated text.")
            elif c = '$' && not dialect.IsSpark && i + 1 < text.Length && text.[i + 1] = '$' then i <- taggedString i (i + 2)
            elif c = '$' && not dialect.IsSpark && i + 1 < text.Length && Char.IsAsciiDigit text.[i + 1] then
                let start = i
                i <- i + 1
                while i < text.Length && Char.IsAsciiDigit text.[i] do i <- i + 1
                if i < text.Length && isWordPart text.[i] then
                    fail $"A parameter's number cannot run into a name: '{text.Substring(start, i + 1 - start)}'" start (i + 1 - start) (Some "Put a space between them.")
                if text.[start + 1] = '0' then fail $"There is no parameter {text.Substring(start, i - start)}" start (i - start) (Some "Parameters are numbered from 1 on: $1.")
                parameter "a number" (text.Substring(start + 1, i - start - 1)) start i
            elif c = '$' && not dialect.IsSpark && i + 1 < text.Length && isWordStart text.[i + 1] then
                let start = i
                i <- i + 2
                while i < text.Length && isTagPart text.[i] do i <- i + 1
                if i < text.Length && text.[i] = '$' then i <- taggedString start (i + 1)
                else parameter "a name" (text.Substring(start + 1, i - start - 1)) start i
            elif c = '?' && not dialect.IsSpark then
                if i + 1 < text.Length && Char.IsAsciiDigit text.[i + 1] then
                    fail "A ? has no number: it is the next value" i 2 (Some $"By its number a value is ${text.[i + 1]}.")
                places <- places + 1
                parameter "in order" (string places) i (i + 1)
                i <- i + 1
            elif dialect.IsSpark && (c = '\'' || c = '"') then
                let value, stop = sparkString i c
                add SqlTokenKind.String value i stop
                i <- stop
            elif c = '"' || (c = '`' && dialect.IsSpark) then
                let value, stop = quoted i c "quoted name"
                noHole stop "inside a quoted name" (fun _ -> "A value is never a name: put the text together without the $ where a name is to be made, and give the values by @name.")
                if value.Length = 0 then fail "A quoted name cannot be empty" i (stop - i) None
                add SqlTokenKind.QuotedIdentifier value i stop
                i <- stop
            elif c = '\'' then
                let value, stop = quoted i '\'' "string"
                noHole stop "inside a string, where it would be its own name" (fun written -> $"Write it without quotes: {written}. A pattern around it is LIKE '%%' || {written} || '%%'.")
                add SqlTokenKind.String value i stop
                i <- stop
            elif c = '0' && not dialect.IsSpark && i + 2 < text.Length && (radixOf text.[i + 1]).IsSome && (snd (radixOf text.[i + 1]).Value) text.[i + 2] then
                // `0xFF`, `0o17`, `0b101`: a whole number, from here on as if written with ten digits.
                let start = i
                let radix, isDigit = (radixOf text.[i + 1]).Value
                i <- digitsOf isDigit (i + 2)
                if i < text.Length && isWordPart text.[i] then
                    fail $"A number cannot run into a name: '{text.Substring(start, i + 1 - start)}'" start (i + 1 - start) (Some "Put a space between them.")
                let mutable number = Numerics.BigInteger.Zero
                for digit in text.AsSpan(start + 2, i - start - 2) do
                    if digit <> '_' then number <- number * radix + Numerics.BigInteger(Convert.ToInt32(string digit, 16))
                add SqlTokenKind.Integer (number.ToString CultureInfo.InvariantCulture) start i
            elif Char.IsAsciiDigit c || (c = '.' && i + 1 < text.Length && Char.IsAsciiDigit text.[i + 1]) then
                let start = i
                let mutable kind = SqlTokenKind.Integer
                i <- digitsFrom i
                if i < text.Length && text.[i] = '.' then
                    kind <- SqlTokenKind.Decimal
                    i <- digitsFrom (i + 1)
                if i < text.Length && (text.[i] = 'e' || text.[i] = 'E') then
                    let exponent = if i + 1 < text.Length && (text.[i + 1] = '+' || text.[i + 1] = '-') then i + 2 else i + 1
                    if exponent < text.Length && Char.IsAsciiDigit text.[exponent] then
                        kind <- SqlTokenKind.Float
                        i <- digitsFrom exponent
                let suffix =
                    if not dialect.IsSpark then None
                    else
                        suffixes
                        |> List.tryFind (fun x ->
                            i + x.Length <= text.Length
                            && String.Compare(text, i, x, 0, x.Length, StringComparison.OrdinalIgnoreCase) = 0
                            && (i + x.Length = text.Length || not (isWordPart text.[i + x.Length]))
                            // Integral suffixes only after digits alone.
                            && (kind = SqlTokenKind.Integer || not (x = "Y" || x = "S" || x = "L")))
                match suffix with
                | Some x ->
                    i <- i + x.Length
                    kind <- SqlTokenKind.SuffixedNumber
                | None -> ()
                if i < text.Length && isWordStart text.[i] then
                    fail $"A number cannot run into a name: '{text.Substring(start, i + 1 - start)}'" start (i + 1 - start)
                        (Some "Put a space between them.")
                add kind (text.Substring(start, i - start).Replace("_", "")) start i
            else
                match pairAt dialect text i with
                | null when dialect.IsSpark && c = ':' && i + 1 < text.Length && text.[i + 1] = ':' ->
                    fail "The :: cast is not supported" i 2 (Some "Write CAST(value AS type).")
                | null when singles.Contains c || (c = '!' && dialect.IsSpark) || (not dialect.IsSpark && (c = '&' || c = '|' || c = '~')) ->
                    add SqlTokenKind.Symbol (string c) i (i + 1)
                    i <- i + 1
                | null when dialect.IsSpark && (c = '&' || c = '|' || c = '^' || c = '~') ->
                    fail $"Bitwise operators are not supported: '{c}'" i 1 None
                | null ->
                    let hint =
                        match c with
                        | '`' -> Some "Quote names with double quotes: \"name\"."
                        | '@' | '$' when not dialect.IsSpark -> Some "A value given beside the text is @name or $name, or by its number $1."
                        | '^' -> Some "It is a power in some dialects and the exclusive or of bits in others: write x ** y or xor(x, y)."
                        | _ -> None
                    fail $"Unexpected character '{c}'" i 1 hint
                | pair ->
                    add SqlTokenKind.Symbol pair i (i + pair.Length)
                    i <- i + pair.Length
        tokens.Add { Kind = SqlTokenKind.End; Text = ""; Span = { Start = text.Length; Length = 0 } }
        tokens.ToArray()

    let tokenize (dialect: SqlDialect) (text: string) : SqlToken array = tokenizeWith [||] dialect text
