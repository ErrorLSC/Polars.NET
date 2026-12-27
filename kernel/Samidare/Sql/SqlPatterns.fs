namespace Kaminari.Samidare.Sql

open System
open System.Collections.Generic
open System.Globalization
open System.Text

/// How a pattern is read beside what it says itself: DuckDB's options `i` (case ignored) and `s` (`.` is a line feed too).
type internal SqlPatternOptions = { IgnoresCase: bool; DotIsAny: bool }

/// A pattern in .NET's syntax, and how many groups it captures.
type internal SqlPattern = { Net: string; Groups: int }

/// SQL's regular expressions, which are DuckDB's (RE2's syntax), written in .NET's: `\d`, `\w`, `\s` and the classes of POSIX are ASCII, `^` and `$` the
/// ends of the text unless `(?m)` says of a line, and a character is a code point (in .NET one beyond U+FFFF is two units, taken together here).
/// `\b` goes by the letters of Unicode, .NET's, where RE2 knows ASCII's.
module internal SqlPatterns =

    [<Literal>]
    let private MostRepeats = 1000

    type private Ranges = (int * int) list

    /// Ranges in order that do not touch.
    let private joined (ranges: Ranges) : Ranges =
        ranges
        |> List.sort
        |> List.fold
            (fun acc (lo, hi) ->
                match acc with
                | (l, h) :: rest when lo <= h + 1 -> (l, max h hi) :: rest
                | _ -> (lo, hi) :: acc)
            []
        |> List.rev

    let private others (ranges: Ranges) : Ranges =
        let gaps, next = joined ranges |> List.fold (fun (acc, from) (lo, hi) -> (if lo > from then (from, lo - 1) :: acc else acc), hi + 1) ([], 0)
        List.rev (if next <= 0x10FFFF then (next, 0x10FFFF) :: gaps else gaps)

    let private within (lo: int, hi: int) (ranges: Ranges) : Ranges = ranges |> List.choose (fun (l, h) -> if h < lo || l > hi then None else Some(max l lo, min h hi))

    let private digit: Ranges = [ int '0', int '9' ]
    let private upper: Ranges = [ int 'A', int 'Z' ]
    let private lower: Ranges = [ int 'a', int 'z' ]
    let private word: Ranges = digit @ upper @ lower @ [ int '_', int '_' ]
    let private space: Ranges = [ 9, 10; 12, 13; 32, 32 ]

    let private posix =
        dict [ "alnum", digit @ upper @ lower; "alpha", upper @ lower; "ascii", [ 0, 127 ]; "blank", [ 9, 9; 32, 32 ]; "cntrl", [ 0, 31; 127, 127 ]; "digit", digit
               "graph", [ 33, 126 ]; "lower", lower; "print", [ 32, 126 ]; "punct", [ 33, 47; 58, 64; 91, 96; 123, 126 ]; "space", [ 9, 13; 32, 32 ]; "upper", upper
               "word", word; "xdigit", digit @ [ int 'A', int 'F'; int 'a', int 'f' ] ]

    let private categories =
        dict [ "Lu", UnicodeCategory.UppercaseLetter; "Ll", UnicodeCategory.LowercaseLetter; "Lt", UnicodeCategory.TitlecaseLetter; "Lm", UnicodeCategory.ModifierLetter
               "Lo", UnicodeCategory.OtherLetter; "Mn", UnicodeCategory.NonSpacingMark; "Mc", UnicodeCategory.SpacingCombiningMark; "Me", UnicodeCategory.EnclosingMark
               "Nd", UnicodeCategory.DecimalDigitNumber; "Nl", UnicodeCategory.LetterNumber; "No", UnicodeCategory.OtherNumber; "Pc", UnicodeCategory.ConnectorPunctuation
               "Pd", UnicodeCategory.DashPunctuation; "Ps", UnicodeCategory.OpenPunctuation; "Pe", UnicodeCategory.ClosePunctuation; "Pi", UnicodeCategory.InitialQuotePunctuation
               "Pf", UnicodeCategory.FinalQuotePunctuation; "Po", UnicodeCategory.OtherPunctuation; "Sm", UnicodeCategory.MathSymbol; "Sc", UnicodeCategory.CurrencySymbol
               "Sk", UnicodeCategory.ModifierSymbol; "So", UnicodeCategory.OtherSymbol; "Zs", UnicodeCategory.SpaceSeparator; "Zl", UnicodeCategory.LineSeparator
               "Zp", UnicodeCategory.ParagraphSeparator; "Cc", UnicodeCategory.Control; "Cf", UnicodeCategory.Format; "Co", UnicodeCategory.PrivateUse ]

    /// The code points of a category (`Lu`) or of all that begin with a letter (`L`); None for another name.
    let private ofCategory (name: string) : Ranges option =
        let wanted = [ for c in categories do if c.Key = name || name.Length = 1 && c.Key[0] = name[0] then c.Value ]
        if name = "Any" then Some [ 0, 0x10FFFF ]
        elif wanted.IsEmpty then None
        else
            let wanted = HashSet wanted
            let ranges = ResizeArray<struct (int * int)>()
            let mutable from = -1
            for c in 0 .. 0x110000 do
                let is = c < 0x110000 && not (c >= 0xD800 && c <= 0xDFFF) && wanted.Contains(CharUnicodeInfo.GetUnicodeCategory c)
                if is && from < 0 then from <- c
                elif not is && from >= 0 then
                    ranges.Add(struct (from, c - 1))
                    from <- -1
            Some [ for struct (lo, hi) in ranges -> lo, hi ]

    let private unit (c: int) = @"\u" + c.ToString("X4", CultureInfo.InvariantCulture)

    let private units (ranges: Ranges) =
        String.Concat(ranges |> List.map (fun (lo, hi) -> if lo = hi then unit lo else unit lo + "-" + unit hi))

    /// The characters beyond U+FFFF in ranges, each as its two units.
    let private pairs (ranges: Ranges) : string list =
        let high c = 0xD800 + ((c - 0x10000) >>> 10)
        let low c = 0xDC00 + ((c - 0x10000) &&& 0x3FF)
        [ for lo, hi in ranges do
              let pair h h' l l' = "[" + units [ h, h' ] + "][" + units [ l, l' ] + "]"
              if high lo = high hi then pair (high lo) (high lo) (low lo) (low hi)
              else
                  // The first and the last thousand may be there in part, those between them are whole.
                  let from, until = (if low lo = 0xDC00 then high lo else high lo + 1), (if low hi = 0xDFFF then high hi else high hi - 1)
                  if from > high lo then pair (high lo) (high lo) (low lo) 0xDFFF
                  if from <= until then pair from until 0xDC00 0xDFFF
                  if until < high hi then pair (high hi) (high hi) 0xDC00 (low hi) ]

    /// One character of a class. (One turned around stays so written: where case is ignored it is the letters named that count.)
    let private classOf (negated: bool) (ranges: Ranges) : string =
        let ranges = joined ranges
        let near = ranges |> within (0, 0xFFFF)
        let far = (if negated then others ranges else ranges) |> within (0x10000, 0x10FFFF)
        let one =
            if negated then "[^" + units near + @"\uD800-\uDFFF]"
            elif near.IsEmpty then ""
            else "[" + units near + "]"
        match (if one = "" then [] else [ one ]) @ pairs far with
        // (No character at all.)
        | [] -> @"[^\u0000-\uFFFF]"
        | [ single ] when far.IsEmpty -> single
        | parts -> "(?:" + String.Join("|", parts) + ")"

    [<Struct>]
    type private Flags = { I: bool; S: bool; M: bool }

    /// A pattern of DuckDB's in .NET's syntax, its groups capturing or not; or what of it is not supported or wrong.
    let translate (options: SqlPatternOptions) (captures: bool) (pattern: string) : Result<SqlPattern, string> =
        let out = StringBuilder()
        let mutable error = None
        let refuse (what: string) = if error.IsNone then error <- Some what
        let mutable i = 0
        let mutable groups = 0
        let mutable flags = { I = options.IgnoresCase; S = options.DotIsAny; M = false }
        /// Where the last thing a quantifier may stand behind begins; -1: there is none, -2: it has one.
        let mutable atom = -1
        /// Of each open group the flags around it, and where it begins.
        let opened = Stack<struct (Flags * int)>()
        let next (k: int) = if i + k < pattern.Length then pattern[i + k] else '\000'
        let codePoint () =
            match Rune.TryGetRuneAt(pattern, i) with
            | true, rune ->
                i <- i + rune.Utf16SequenceLength
                rune.Value
            | _ ->
                i <- i + 1
                refuse "half of a character"
                0xFFFD
        let literal (c: int) =
            atom <- out.Length
            let isPlain = c < 128 && (Char.IsAsciiLetterOrDigit(char c) || " \"'%&,/:;<=>@_`~!-".Contains(char c)) || c >= 0xA1 && c < 0xD800
            if c >= 0x10000 then
                let pair = Rune(c).ToString()
                // (Its two units are one thing to repeat.)
                out.Append("(?:").Append(unit (int pair[0])).Append(unit (int pair[1])).Append(')') |> ignore
            elif isPlain then out.Append(char c) |> ignore
            elif c < 128 && Char.IsPunctuation(char c) || c < 128 && Char.IsSymbol(char c) then out.Append('\\').Append(char c) |> ignore
            else out.Append(unit c) |> ignore
        let oneOf (negated: bool) (ranges: Ranges) =
            atom <- out.Length
            out.Append(classOf negated ranges) |> ignore
        /// The number behind `\x`, or an octal one; `i` is at its first digit.
        let hex () =
            let digits (text: string) =
                match Int32.TryParse(text, NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture) with
                | true, n when n >= 0 && n <= 0x10FFFF && not (n >= 0xD800 && n <= 0xDFFF) -> n
                | _ ->
                    refuse @"a \x without the number of a character"
                    0
            if next 0 = '{' then
                match pattern.IndexOf('}', i) with
                | -1 ->
                    refuse @"a \x{ without its }"
                    0
                | close ->
                    let text = pattern.Substring(i + 1, close - i - 1)
                    i <- close + 1
                    digits text
            elif i + 2 <= pattern.Length then
                i <- i + 2
                digits (pattern.Substring(i - 2, 2))
            else
                refuse @"a \x without the number of a character"
                0
        /// The characters of `\p{..}`, `\pL` or their opposites; `i` is behind the p.
        let category (isOther: bool) : Ranges =
            let name =
                if next 0 = '{' then
                    match pattern.IndexOf('}', i) with
                    | -1 ->
                        refuse @"a \p{ without its }"
                        ""
                    | close ->
                        let name = pattern.Substring(i + 1, close - i - 1)
                        i <- close + 1
                        name
                elif i < pattern.Length then
                    i <- i + 1
                    pattern.Substring(i - 1, 1)
                else ""
            let isOther, name = if name.StartsWith '^' then not isOther, name.Substring 1 else isOther, name
            match ofCategory name with
            | Some ranges -> if isOther then others ranges else ranges
            | None ->
                refuse $@"\p{{{name}}} (the categories of Unicode are supported, L, Lu, Nd and so on, not its scripts)"
                []
        /// What a backslash and the letter behind it (taken already) mean in and out of a class: a character, or some of them.
        let escaped (c: char) : Choice<int, bool * Ranges> =
            match c with
            | 'd' -> Choice2Of2(false, digit)
            | 'D' -> Choice2Of2(true, digit)
            | 'w' -> Choice2Of2(false, word)
            | 'W' -> Choice2Of2(true, word)
            | 's' -> Choice2Of2(false, space)
            | 'S' -> Choice2Of2(true, space)
            | 'p' -> Choice2Of2(false, category false)
            | 'P' -> Choice2Of2(false, category true)
            | 'n' -> Choice1Of2 10
            | 'r' -> Choice1Of2 13
            | 't' -> Choice1Of2 9
            | 'f' -> Choice1Of2 12
            | 'v' -> Choice1Of2 11
            | 'a' -> Choice1Of2 7
            | 'x' -> Choice1Of2(hex ())
            | _ when c >= '0' && c <= '7' && (c = '0' || next 0 >= '0' && next 0 <= '7') ->
                let mutable n = int c - int '0'
                let mutable digits = 1
                while digits < 3 && next 0 >= '0' && next 0 <= '7' do
                    n <- n * 8 + int (next 0) - int '0'
                    i <- i + 1
                    digits <- digits + 1
                Choice1Of2 n
            | _ when Char.IsAsciiDigit c ->
                refuse $@"a backreference (\{c})"
                Choice1Of2 0
            | _ when Char.IsAsciiLetter c || c > '\127' ->
                refuse $@"\{c}"
                Choice1Of2 0
            | _ -> Choice1Of2(int c)
        let characterClass () =
            i <- i + 1
            let negated = next 0 = '^'
            if negated then i <- i + 1
            let ranges = ResizeArray<int * int>()
            let mutable first = true
            let mutable go = true
            while go && error.IsNone do
                if i >= pattern.Length then refuse "a [ without its ]"
                elif next 0 = ']' && not first then
                    i <- i + 1
                    go <- false
                elif next 0 = '[' && next 1 = ':' then
                    match pattern.IndexOf(":]", i + 2, StringComparison.Ordinal) with
                    | -1 -> refuse "a [: without its :]"
                    | close ->
                        let name = pattern.Substring(i + 2, close - i - 2)
                        let isOther, name = if name.StartsWith '^' then true, name.Substring 1 else false, name
                        match posix.TryGetValue name with
                        | true, set -> ranges.AddRange(if isOther then others set else set)
                        | _ -> refuse $"the class [:{name}:]"
                        i <- close + 2
                else
                    let single () =
                        if next 0 = '\\' then
                            if i + 1 >= pattern.Length then
                                refuse "a pattern that ends in a backslash"
                                Choice1Of2 0
                            else
                                i <- i + 2
                                escaped pattern[i - 1]
                        else Choice1Of2(codePoint ())
                    match single () with
                    | Choice2Of2(isOther, set) -> ranges.AddRange(if isOther then others set else set)
                    | Choice1Of2 lo when next 0 = '-' && next 1 <> ']' && i + 1 < pattern.Length ->
                        i <- i + 1
                        match single () with
                        | Choice1Of2 hi when hi >= lo -> ranges.Add((lo, hi))
                        | _ -> refuse "a range in a class that ends before it starts"
                    | Choice1Of2 c -> ranges.Add((c, c))
                first <- false
            if error.IsNone then oneOf negated (List.ofSeq ranges)
        /// `(?i)`, `(?s:`: the letters behind the question mark, on or behind a minus off, up to `)` or `:`.
        let setFlags () =
            let mutable on = true
            let mutable set = flags
            while i < pattern.Length && next 0 <> ')' && next 0 <> ':' && error.IsNone do
                match next 0 with
                | '-' -> on <- false
                | 'i' -> set <- { set with I = on }
                | 's' -> set <- { set with S = on }
                | 'm' -> set <- { set with M = on }
                | c -> refuse $"the flag (?{c})"
                i <- i + 1
            if i >= pattern.Length then refuse "a ( without its )"
            set
        let openGroup () =
            i <- i + 1
            let start = out.Length
            let capture () =
                groups <- groups + 1
                opened.Push(struct (flags, start))
                out.Append(if captures then "(" else "(?:") |> ignore
            if next 0 <> '?' then capture ()
            elif next 1 = 'P' && next 2 = '<' || next 1 = '<' && next 2 <> '=' && next 2 <> '!' then
                // (A name is not asked for: .NET would count the named groups behind the others.)
                match pattern.IndexOf('>', i) with
                | -1 -> refuse "a group's name without its >"
                | close ->
                    i <- close + 1
                    capture ()
            elif next 1 = '=' || next 1 = '!' || next 1 = '<' then refuse ("lookaround ((?" + (if next 1 = '<' then "<" + string (next 2) else string (next 1)) + ")")
            else
                i <- i + 1
                let before = flags
                let set = setFlags ()
                if error.IsNone then
                    let isGroup = next 0 = ':'
                    i <- i + 1
                    flags <- set
                    if isGroup then
                        opened.Push(struct (before, start))
                        out.Append(if set.I = before.I then "(?:" elif set.I then "(?i:" else "(?-i:") |> ignore
                    // Up to the end of the group around.
                    elif set.I <> before.I then out.Append(if set.I then "(?i)" else "(?-i)") |> ignore
            atom <- -1
        let quantifier () =
            let start = i
            let mutable written = ""
            match next 0 with
            | '{' ->
                let close = pattern.IndexOf('}', i)
                let parts = if close < 0 then [||] else pattern.Substring(i + 1, close - i - 1).Split(',')
                let number (text: string) = if text <> "" && text |> Seq.forall Char.IsAsciiDigit then (match Int32.TryParse text with | true, n -> Some n | _ -> Some Int32.MaxValue) else None
                match parts |> Array.map number with
                | [| Some n |] -> written <- (if n > MostRepeats then "!" else "{" + string n + "}")
                | [| Some n; Some m |] -> written <- (if n > MostRepeats || m > MostRepeats || m < n then "!" else "{" + string n + "," + string m + "}")
                | [| Some n; None |] when parts[1] = "" -> written <- (if n > MostRepeats then "!" else "{" + string n + ",}")
                | _ -> ()
                if written <> "" then i <- close + 1
            | c ->
                written <- string c
                i <- i + 1
            if written = "" then
                // (A brace that counts nothing is itself.)
                i <- i + 1
                literal (int '{')
            elif written = "!" then refuse $"{pattern.Substring(start, i - start)}: something is repeated {MostRepeats} times at most, from the fewer to the more"
            elif atom = -1 then refuse $"{pattern.Substring(start, i - start)} with nothing before it to repeat"
            elif atom = -2 then refuse $"{pattern.Substring(start, i - start)} behind another repetition"
            else
                out.Append written |> ignore
                if next 0 = '?' then
                    out.Append '?' |> ignore
                    i <- i + 1
                atom <- -2
        if options.IgnoresCase then out.Append "(?i)" |> ignore
        while i < pattern.Length && error.IsNone do
            match pattern[i] with
            | '\\' when i + 1 >= pattern.Length -> refuse "a pattern that ends in a backslash"
            | '\\' ->
                let c = pattern[i + 1]
                i <- i + 2
                match c with
                | 'A' ->
                    atom <- out.Length
                    out.Append @"\A" |> ignore
                | 'z' ->
                    atom <- out.Length
                    out.Append @"\z" |> ignore
                | 'b'
                | 'B' ->
                    atom <- out.Length
                    out.Append('\\').Append c |> ignore
                | 'Q' ->
                    let close = match pattern.IndexOf(@"\E", i, StringComparison.Ordinal) with -1 -> pattern.Length | at -> at
                    while i < close do literal (codePoint ())
                    i <- min pattern.Length (close + 2)
                | _ ->
                    match escaped c with
                    | Choice1Of2 single -> literal single
                    | Choice2Of2(negated, set) -> oneOf negated set
            | '[' -> characterClass ()
            | '(' -> openGroup ()
            | ')' ->
                i <- i + 1
                if opened.Count = 0 then refuse "a ) without its ("
                else
                    let struct (before, start) = opened.Pop()
                    flags <- before
                    atom <- start
                    out.Append ')' |> ignore
            | '|' ->
                i <- i + 1
                atom <- -1
                out.Append '|' |> ignore
            | '.' ->
                i <- i + 1
                atom <- out.Length
                // (As many as there are take both units of each, whichever they count.)
                let all = next 0 = '*' || next 0 = '+'
                match flags.S, all with
                | false, true -> out.Append '.' |> ignore
                | true, true -> out.Append "(?s:.)" |> ignore
                | false, false -> out.Append(classOf true [ 10, 10 ]) |> ignore
                | true, false -> out.Append(classOf true []) |> ignore
            | '^' ->
                i <- i + 1
                atom <- out.Length
                out.Append(if flags.M then "(?m:^)" else @"\A") |> ignore
            | '$' ->
                i <- i + 1
                atom <- out.Length
                out.Append(if flags.M then "(?m:$)" else @"\z") |> ignore
            | '*'
            | '+'
            | '?'
            | '{' -> quantifier ()
            | _ -> literal (codePoint ())
        if opened.Count > 0 then refuse "a ( without its )"
        match error with
        | Some what -> Error what
        | None ->
            let net = out.ToString()
            try
                Kaminari.Sazanami.Text.TextPattern(net, false) |> ignore
                Ok { Net = net; Groups = groups }
            with
            | :? NotSupportedException -> Error "more repetitions within repetitions than can be matched in linear time"
            | :? ArgumentException as e -> Error e.Message

    /// A text as a pattern of itself.
    let plain (options: SqlPatternOptions) (text: string) : string =
        (if options.IgnoresCase then "(?i)" else "") + RegularExpressions.Regex.Escape text

    /// Whether a pattern has a match in the empty text.
    let matchesNothing (p: SqlPattern) : bool = 
        use reader = new Kaminari.Sazanami.Text.TextPattern.Reader(Kaminari.Sazanami.Text.TextPattern(p.Net, false))
        reader.IsMatch("".AsSpan())

    /// The whole text, not a part of it.
    let whole (p: SqlPattern) : SqlPattern =
        // (An option before the whole stays there.)
        let options, net = if p.Net.StartsWith("(?i)", StringComparison.Ordinal) then "(?i)", p.Net.Substring 4 else "", p.Net
        { p with Net = options + @"\A(?:" + net + @")\z" }

    /// The text put in place of a match, `\1` the first group and `\0` the match, in .NET's writing; or what is wrong with it.
    let replacement (groups: int) (text: string) : Result<string, string> =
        let out = StringBuilder()
        let rec go (at: int) =
            if at = text.Length then Ok(out.ToString())
            else
                match text[at] with
                | '\\' when at + 1 < text.Length && Char.IsAsciiDigit text[at + 1] ->
                    let n = int text[at + 1] - int '0'
                    if n > groups then Error $@"\{n} names a group, and the pattern has {groups}"
                    else
                        out.Append("${").Append(n).Append('}') |> ignore
                        go (at + 2)
                | '\\' when at + 1 < text.Length && text[at + 1] = '\\' ->
                    out.Append '\\' |> ignore
                    go (at + 2)
                | '\\' -> Error @"a \ in the replacement stands before a group's number or another \"
                | '$' ->
                    out.Append "$$" |> ignore
                    go (at + 1)
                | c ->
                    out.Append c |> ignore
                    go (at + 1)
        go 0
