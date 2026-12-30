namespace Kaminari.Samidare.Sql

open System
open System.Globalization
open System.Text

/// What a format of format() or printf() asks of a value: `{:>8,.2f}`, `%-8.2f`.
type internal SqlTextSpec =
    {
        /// The letter it ends in; the null character where it has none.
        Letter: char
        /// One of `<`, `>`, `^` and `=`, where one is written.
        Align: char option
        Fill: string
        /// One of `+`, `-` and a space, where one is written.
        Sign: char option
        /// Whether it is filled up with zeros behind the sign.
        Zeros: bool
        /// One of `,`, `_` and `'`, where digits are parted into groups.
        Separator: char option
        Width: int
        Precision: int option
    }

/// A piece of such a format.
[<RequireQualifiedAccess>]
type internal SqlTextPiece =
    | Text of string
    /// The argument `index` (from 0), as `spec` asks for; `written` is its text in the format, which begins at the character `at` (from 1).
    | Value of index: int * spec: SqlTextSpec * written: string * at: int

/// What is wrong with a format, and what to write instead.
exception internal SqlTextFormatError of message: string * hint: string option

/// The formats of format() (Python's, and fmt's) and printf() (C's), read while a query is compiled.
module internal SqlTextFormats =

    /// The widest a value is filled up to, and the most places it is written with.
    let private mostWidth, private mostPrecision = 1000, 100

    let private plain = { Letter = '\000'; Align = None; Fill = " "; Sign = None; Zeros = false; Separator = None; Width = 0; Precision = None }

    let private refuse (message: string) (hint: string) = raise (SqlTextFormatError(message, Some hint))

    /// The digits of `s` from `i` on as a number, and the place behind them; None where there are none.
    let private digits (s: string) (i: int) : (int * int) option =
        let mutable at = i
        while at < s.Length && Char.IsAsciiDigit s.[at] do at <- at + 1
        if at = i then None
        else
            match Int32.TryParse(s.AsSpan(i, at - i), NumberStyles.None, CultureInfo.InvariantCulture) with
            | true, n -> Some(n, at)
            | _ -> Some(Int32.MaxValue, at)

    let private widthAndPrecision (written: string) (at: int) (spec: SqlTextSpec) =
        if spec.Width > mostWidth then refuse $"'{written}' at character {at} asks for a width beyond {mostWidth} characters" $"The width is at most {mostWidth}."
        if spec.Precision |> Option.exists (fun p -> p > mostPrecision) then refuse $"'{written}' at character {at} asks for more than {mostPrecision} places" $"The precision is at most {mostPrecision}."
        spec

    /// The pieces, one text for those that follow each other.
    let private joined (pieces: SqlTextPiece seq) : SqlTextPiece list =
        let text = StringBuilder()
        let result = ResizeArray<SqlTextPiece>()
        let flush () =
            if text.Length > 0 then
                result.Add(SqlTextPiece.Text(text.ToString()))
                text.Clear() |> ignore
        for piece in pieces do
            match piece with
            | SqlTextPiece.Text s -> text.Append s |> ignore
            | value ->
                flush ()
                result.Add value
        flush ()
        List.ofSeq result

    /// The number of each value counts on where the format names none: named and counted ones are not mixed.
    let private counting (function': string) (example: string) =
        let mutable next, named = 0, false
        fun (index: int option) (written: string) (at: int) ->
            match index with
            | Some _ when next > 0 -> refuse $"'{written}' at character {at} names its argument, those before it do not" $"Number all of them or none: {example}."
            | None when named -> refuse $"'{written}' at character {at} names no argument, those before it do" $"Number all of them or none: {example}."
            | Some i ->
                named <- true
                i
            | None ->
                next <- next + 1
                next - 1

    let private braces = "Inside the braces: {}, {0}, and behind a colon fill and alignment (<, >, ^, =), a sign (+), 0, a width, a separator (',' or '_'), .places and one of d x X f e g s: {:>10}, {:,.2f}."

    /// The specification behind the colon of `{:...}`.
    let private specOf (written: string) (at: int) (s: string) : SqlTextSpec =
        let isAlign (c: char) = "<>^=".Contains c
        let mutable i = 0
        let mutable spec = plain
        // (A character beyond the 16 bits of a char is two of them.)
        let first = if s.Length > 1 && Char.IsHighSurrogate s.[0] then 2 else 1
        if s.Length > first && isAlign s.[first] then
            spec <- { spec with Fill = s.Substring(0, first); Align = Some s.[first] }
            i <- first + 1
        elif s.Length > 0 && isAlign s.[0] then
            spec <- { spec with Align = Some s.[0] }
            i <- 1
        if i < s.Length && "+- ".Contains s.[i] then
            spec <- { spec with Sign = Some s.[i] }
            i <- i + 1
        if i < s.Length && s.[i] = '0' then
            if spec.Align.IsSome then refuse $"'{written}' at character {at} has both an alignment and a 0 before its width" "Write one of them: {:<5}, {:05}."
            spec <- { spec with Zeros = true }
            i <- i + 1
        match digits s i with
        | Some(width, behind) ->
            spec <- { spec with Width = width }
            i <- behind
        | None -> ()
        if i < s.Length && (s.[i] = ',' || s.[i] = '_') then
            spec <- { spec with Separator = Some s.[i] }
            i <- i + 1
        if i < s.Length && s.[i] = '.' then
            match digits s (i + 1) with
            | Some(precision, behind) ->
                spec <- { spec with Precision = Some precision }
                i <- behind
            | None -> refuse $"'{written}' at character {at} has no number behind its point" "Write the places: {:.2f}."
        if i = s.Length - 1 && "dxXfFeEgGs".Contains s.[i] then
            spec <- { spec with Letter = s.[i] }
            i <- i + 1
        if i < s.Length then refuse $"'{written}' at character {at} is not understood from '{s.Substring i}' on" braces
        widthAndPrecision written at spec

    /// The pieces of a format of format().
    let format (s: string) : SqlTextPiece list =
        let indexOf = counting "format" "{0} {1} {0}"
        let rec go (i: int) (pieces: SqlTextPiece list) =
            if i >= s.Length then List.rev pieces
            else
                match s.[i] with
                | '{' | '}' as c when i + 1 < s.Length && s.[i + 1] = c -> go (i + 2) (SqlTextPiece.Text(string c) :: pieces)
                | '}' -> refuse $"The '}}' at character {i + 1} closes nothing" "A brace of the text itself is written twice: }}."
                | '{' ->
                    match s.IndexOf('}', i + 1) with
                    | -1 -> refuse $"The '{{' at character {i + 1} is not closed" "A brace of the text itself is written twice: {{."
                    | close ->
                        // (A fill of } is not taken: it would close the braces.)
                        let written = s.Substring(i, close - i + 1)
                        let inside = s.Substring(i + 1, close - i - 1)
                        let name, spec = match inside.IndexOf ':' with -1 -> inside, "" | colon -> inside.Substring(0, colon), inside.Substring(colon + 1)
                        let index =
                            match digits name 0 with
                            | _ when name = "" -> None
                            | Some(n, behind) when behind = name.Length -> Some n
                            | _ -> refuse $"'{written}' at character {i + 1} names no argument" "Arguments have numbers, from 0 on: {0}. A brace of the text itself is written twice: {{."
                        let spec = specOf written (i + 1) spec
                        go (close + 1) (SqlTextPiece.Value(indexOf index written (i + 1), spec, written, i + 1) :: pieces)
                | _ ->
                    let next = match s.IndexOfAny([| '{'; '}' |], i) with -1 -> s.Length | at -> at
                    go next (SqlTextPiece.Text(s.Substring(i, next - i)) :: pieces)
        joined (go 0 [])

    let private percent = "Behind the %: the argument's number and $, the flags - + 0 , ' and a space, a width, .places and one of s d i f e g x X: %-10s, %,.2f, %1$s. The sign itself is %%."

    /// The pieces of a format of printf().
    let printf (s: string) : SqlTextPiece list =
        let indexOf = counting "printf" "%1$s %2$s %1$s"
        let rec go (i: int) (pieces: SqlTextPiece list) =
            if i >= s.Length then List.rev pieces
            elif s.[i] <> '%' then
                let next = match s.IndexOf('%', i) with -1 -> s.Length | at -> at
                go next (SqlTextPiece.Text(s.Substring(i, next - i)) :: pieces)
            elif i + 1 < s.Length && s.[i + 1] = '%' then go (i + 2) (SqlTextPiece.Text "%" :: pieces)
            else
                let mutable at = i + 1
                let index =
                    match digits s at with
                    | Some(n, behind) when behind < s.Length && s.[behind] = '$' ->
                        at <- behind + 1
                        if n = 0 then refuse $"'{s.Substring(i, at - i)}' at character {i + 1} names no argument" "printf() counts its arguments from 1 on: %1$s."
                        Some(n - 1)
                    | _ -> None
                let mutable spec = { plain with Align = Some '>' }
                let mutable left = false
                while at < s.Length && "-+0 ,'".Contains s.[at] do
                    spec <-
                        match s.[at] with
                        | '-' ->
                            left <- true
                            { spec with Align = Some '<' }
                        | '0' -> { spec with Zeros = true }
                        | ' ' when spec.Sign = Some '+' -> spec
                        | '+' | ' ' as sign -> { spec with Sign = Some sign }
                        | separator -> { spec with Separator = Some separator }
                    at <- at + 1
                match digits s at with
                | Some(width, behind) ->
                    spec <- { spec with Width = width }
                    at <- behind
                | None -> ()
                if at < s.Length && s.[at] = '.' then
                    // (As in C a point alone asks for no places.)
                    match digits s (at + 1) with
                    | Some(precision, behind) ->
                        spec <- { spec with Precision = Some precision }
                        at <- behind
                    | None ->
                        spec <- { spec with Precision = Some 0 }
                        at <- at + 1
                if at >= s.Length then refuse $"The '{s.Substring i}' at character {i + 1} has no letter at its end" percent
                let written = s.Substring(i, at - i + 1)
                match s.[at] with
                | 's' | 'd' | 'i' | 'f' | 'F' | 'e' | 'E' | 'g' | 'G' | 'x' | 'X' as letter -> spec <- { spec with Letter = (if letter = 'i' then 'd' else letter) }
                | _ -> refuse $"'{written}' at character {i + 1} is not understood" percent
                if left && spec.Zeros then refuse $"'{written}' at character {i + 1} has both a - and a 0 before its width" "Write one of them: %-5d, %05d."
                go (at + 1) (SqlTextPiece.Value(indexOf index written (i + 1), widthAndPrecision written (i + 1) spec, written, i + 1) :: pieces)
        joined (go 0 [])
