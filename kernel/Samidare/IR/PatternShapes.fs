namespace Kaminari.Samidare.IR

open System
open System.Text

/// Regular expressions of .NET's syntax that say no more than a search for plain texts does: `abc`, `^abc`, `abc$`, `^(a|b)$`, `.*abc.*`. Such a
/// test is read as one of bytes, which statistics and filters of files know too, and no text is made UTF-16 for it.
module internal PatternShapes =

    /// Where the texts must end.
    [<RequireQualifiedAccess>]
    type End =
        | Anywhere
        /// At the end of the text (`\z`).
        | Text
        /// There, or before a line feed that ends it (.NET's `$` and `\Z`).
        | LastLine

    /// One of some texts, at the start or anywhere. `Skips`: something (`.*`) may stand around them in a match, which a test does not see.
    type Shape = { Texts: string list; AtStart: bool; End: End; Skips: bool }

    /// The texts a pattern is a search for; None for any other pattern.
    let read (pattern: string) : Shape option =
        let mutable at = 0
        let mutable failed = false
        let starts (s: string) = pattern.AsSpan(at).StartsWith(s.AsSpan(), StringComparison.Ordinal)
        let accept (s: string) =
            if starts s then
                at <- at + s.Length
                true
            else false
        /// Anything up to a line's end, or at all: a test that is not held at that side holds without it as well.
        let skipped () =
            let mutable any = false
            while accept ".*?" || accept ".*" || accept "(?s:.)*" do any <- true
            any
        let isEnd () = at = pattern.Length || starts "$" || starts @"\z" || starts @"\Z"
        let isQuantifier () = at < pattern.Length && (match pattern[at] with '*' | '+' | '?' | '{' -> true | _ -> false)
        let mutable depth = 0
        let mutable alternates = false
        /// The texts between the alternations up to the end of a group or the pattern.
        let rec texts () : string list =
            let found = ResizeArray<string>()
            let mutable go = true
            while go && not failed do
                if accept "(?:" || (not (starts "(?") && accept "(") then
                    depth <- depth + 1
                    found.AddRange(texts ())
                    depth <- depth - 1
                    if not (accept ")") || isQuantifier () then failed <- true
                else
                    let text = StringBuilder()
                    let mutable plain = true
                    while plain && not failed && at < pattern.Length do
                        let c = pattern[at]
                        let taken =
                            match c with
                            | '\\' when at + 1 < pattern.Length ->
                                match pattern[at + 1] with
                                | 'n' -> ValueSome(struct ('\n', 2))
                                | 'r' -> ValueSome(struct ('\r', 2))
                                | 't' -> ValueSome(struct ('\t', 2))
                                | 'u' when at + 6 <= pattern.Length ->
                                    match UInt16.TryParse(pattern.AsSpan(at + 2, 4), Globalization.NumberStyles.AllowHexSpecifier, null) with
                                    | true, unit when not (Char.IsSurrogate(char unit)) -> ValueSome(struct (char unit, 6))
                                    | _ -> ValueNone
                                | e when Char.IsAscii e && not (Char.IsAsciiLetterOrDigit e) -> ValueSome(struct (e, 2))
                                | _ -> ValueNone
                            | '\\' | '^' | '$' | '.' | '|' | '?' | '*' | '+' | '(' | ')' | '[' | ']' | '{' | '}' -> ValueNone
                            | _ -> ValueSome(struct (c, 1))
                        match taken with
                        | ValueSome(struct (c, length)) ->
                            text.Append c |> ignore
                            at <- at + length
                            if isQuantifier () then failed <- true
                        | ValueNone -> plain <- false
                    found.Add(text.ToString())
                go <- accept "|"
                if go && depth = 0 then alternates <- true
            List.ofSeq found
        let atStart = accept "^" || accept @"\A"
        let before = not atStart && skipped ()
        let found = texts ()
        let behind = not failed && skipped ()
        let stop =
            if accept "$" || accept @"\Z" then End.LastLine
            elif accept @"\z" then End.Text
            else End.Anywhere
        // An anchor, and what may stand around, binds before an alternation that no group holds.
        let around = atStart || before || behind || stop <> End.Anywhere
        // (Half a character is in no text of UTF-8.)
        let unsearched (t: string) = t = "" || t.EnumerateRunes() |> Seq.contains Rune.ReplacementChar
        if failed || at < pattern.Length || (behind && stop <> End.Anywhere) || (around && alternates) || found |> List.exists unsearched then None
        else Some { Texts = List.distinct found; AtStart = atStart; End = stop; Skips = before || behind }

    let private lit (v: LiteralValue) = ScalarExpr.Literal v
    let private str (s: string) = lit (LiteralValue.String s)

    /// Whether a text has a match, as tests for plain texts; None where the pattern is no such search.
    /// (With `(?i)` before the whole the text and the texts in lower case: .NET holds two characters for one there where `ToLowerInvariant` makes one of them.)
    let test (text: ScalarExpr) (pattern: string) : ScalarExpr option =
        let ignoresCase = pattern.StartsWith("(?i)", StringComparison.Ordinal)
        let text = if ignoresCase then ScalarExpr.Function(ScalarFunction.ToLower, [ text ], LogicalTypes.String) else text
        let shape =
            if ignoresCase then read (pattern.Substring 4) |> Option.map (fun shape -> { shape with Texts = shape.Texts |> List.map _.ToLowerInvariant() |> List.distinct })
            else read pattern
        match shape with
        | None -> None
        | Some shape ->
            let texts = if shape.End = End.LastLine then shape.Texts @ (shape.Texts |> List.map (fun t -> t + "\n")) else shape.Texts
            let any (one: string -> ScalarExpr) =
                // (Of many texts one automaton is quicker than a search for each.)
                if texts.Length > 4 then None else Some(texts |> List.map one |> List.reduce (fun a b -> ScalarExpr.Binary(BinaryOp.Or, a, b)))
            match shape.AtStart, shape.End, texts with
            | true, End.Anywhere, _ -> any (fun t -> ScalarExpr.Binary(BinaryOp.StartsWith, text, str t))
            | true, _, [ one ] -> Some(ScalarExpr.Binary(BinaryOp.Eq, text, str one))
            | true, _, _ -> Some(ScalarExpr.InList(text, InListSource.Literals(texts |> List.map LiteralValue.String), false, false))
            | false, End.Anywhere, _ -> any (fun t -> ScalarExpr.Function(ScalarFunction.StrContains, [ text; str t; lit (LiteralValue.Bool true) ], LogicalTypes.Boolean))
            | false, _, _ -> any (fun t -> ScalarExpr.Binary(BinaryOp.EndsWith, text, str t))

    /// The one text a pattern matches, wherever it stands; None for any other pattern.
    let plain (pattern: string) : string option =
        match read pattern with
        | Some { Texts = [ one ]; AtStart = false; End = End.Anywhere; Skips = false } -> Some one
        | _ -> None
