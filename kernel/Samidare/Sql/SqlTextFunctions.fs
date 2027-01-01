namespace Kaminari.Samidare.Sql

open System
open System.Text
open System.Text.RegularExpressions
open Kaminari.Samidare.IR

/// Functions of texts and bytes.
module internal SqlTextFunctions =
    open SqlBinding
    open SqlConversions
    open SqlTimes
    open SqlTexts
    open SqlScalarCalls

    /// Their names.
    let names =
        set [ "trim"; "ltrim"; "rtrim"; "replace"; "repeat"; "chr"; "ascii"; "unicode"; "ord"; "normalize"; "is_normalized"; "nfc_normalize"; "translate"; "md5"
              "sha1"; "sha256"; "hex"; "to_hex"; "unhex"; "from_hex"; "from_base64"; "to_base64"; "base64"; "encode"; "decode"; "levenshtein"; "editdist3"; "hash"
              "strpos"; "instr"; "lpad"; "rpad"; "reverse"; "starts_with"; "ends_with"; "prefix"; "suffix"; "contains"; "concat_ws"; "split_part"; "substring_index"
              "string_split"; "str_split"; "split"; "string_to_array"; "regexp_escape"; "regexp_extract"; "regexp_extract_all"; "regexp_full_match"; "regexp_matches"
              "regexp_replace"; "regexp_split_to_array"; "str_split_regex"; "string_split_regex"; "octet_length"; "strlen"; "format"; "printf"; "bit_length"; "upper"
              "lower"; "ucase"; "lcase"; "length"; "char_length"; "character_length"; "substr"; "substring"; "left"; "right"; "concat" ]

    /// The value of a call of one of them.
    let bind (f: SqlScalarCall) : SqlValue =
        let binder = f.Binder
        let span = f.Span
        let name = f.Name
        let call = f.Call
        let args = f.Args
        let arity = f.Arity
        let integerLiteral = f.IntegerLiteral
        let textArg = f.TextArg
        let stringLiteral = f.StringLiteral
        let bytesArg = f.BytesArg
        match name with
        | "trim"
        | "ltrim"
        | "rtrim" ->
            // Spaces are trimmed, or the characters of the second argument.
            arity [ 1; 2 ]
            let s = textArg 0
            let characters = if args.Length = 2 then stringLiteral 1 else " "
            let f =
                match name with
                | "trim" -> ScalarFunction.Strip
                | "ltrim" -> ScalarFunction.StripStart
                | _ -> ScalarFunction.StripEnd
            if characters = "" then text s else text (fn f [ s; str characters ] LogicalTypes.String)
        | "replace" ->
            arity [ 3 ]
            match args.[1].Expr with
            | ScalarExpr.Literal(LiteralValue.String "") -> text (textArg 0)
            | _ -> text (fn ScalarFunction.ReplaceAll [ textArg 0; textArg 1; textArg 2; lit (LiteralValue.Bool true) ] LogicalTypes.String)
        | "repeat" ->
            // So many times: the empty text for 0 and below.
            arity [ 2 ]
            text (fn ScalarFunction.StrRepeat [ textArg 0; whole binder call.Arguments.[1].Span "The count of repeat()" args.[1] ] LogicalTypes.String)
        | "chr" ->
            // The character with a number of Unicode's: one that has none fails the query.
            arity [ 1 ]
            let code = whole binder call.Arguments.[0].Span "The number of chr()" args.[0]
            let message = "chr() takes the number of a character of Unicode, not {}: 0 to 1114111 (0x10FFFF), without the surrogates (55296 to 57343)"
            text (fn (ScalarFunction.RequirePresent message) [ fn ScalarFunction.TextOfCodePoint [ code ] LogicalTypes.String; code; ScalarExprOps.unguarded ] LogicalTypes.String)
        | "ascii"
        | "unicode"
        | "ord" ->
            // The number of the first character, whatever it is: of the empty text 0 (ascii), or -1.
            arity [ 1 ]
            let s = textArg 0
            let none = lit (LiteralValue.Int32(if name = "ascii" then 0 else -1))
            value (ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Eq, s, str ""), none, fn ScalarFunction.CodePoint [ s ] LogicalTypes.Int32)) LogicalTypes.Int32
        | "normalize"
        | "is_normalized"
        | "nfc_normalize" ->
            // In a normalization form of Unicode's, NFC where none is named: NORMALIZE(x, NFKC), x IS NFKC NORMALIZED.
            arity (if name = "nfc_normalize" then [ 1 ] else [ 1; 2 ])
            let form =
                match (if args.Length = 2 then (stringLiteral 1).ToUpperInvariant() else "NFC") with
                | "NFC" -> System.Text.NormalizationForm.FormC
                | "NFD" -> System.Text.NormalizationForm.FormD
                | "NFKC" -> System.Text.NormalizationForm.FormKC
                | "NFKD" -> System.Text.NormalizationForm.FormKD
                | other -> fail binder call.Arguments.[1].Span $"'{other}' is no normalization form" (Some "The forms are NFC, NFD, NFKC and NFKD: NORMALIZE(x, NFKC).")
            if name = "is_normalized" then value (fn (ScalarFunction.IsNormalized form) [ textArg 0 ] LogicalTypes.Boolean) LogicalTypes.Boolean
            else text (fn (ScalarFunction.Normalize form) [ textArg 0 ] LogicalTypes.String)
        | "translate" ->
            arity [ 3 ]
            text (fn ScalarFunction.StrTranslate [ textArg 0; str (stringLiteral 1); str (stringLiteral 2) ] LogicalTypes.String)
        | "md5"
        | "sha1"
        | "sha256" ->
            // In hexadecimal digits, in lower case.
            arity [ 1 ]
            let algorithm = match name with "md5" -> DigestAlgorithm.Md5 | "sha1" -> DigestAlgorithm.Sha1 | _ -> DigestAlgorithm.Sha256
            text (fn ScalarFunction.HexEncode [ fn (ScalarFunction.Digest algorithm) [ bytesArg 0 ] LogicalTypes.Binary ] LogicalTypes.String)
        | "hex"
        | "to_hex" ->
            // Digits in upper case: of a text's or a BLOB's bytes two each, of a whole number without zeros before them (one below 0 in 64 bits).
            arity [ 1 ]
            match SqlTypes.classify args.[0].Type with
            | SqlTypeClass.Integer(64, false) -> text (fn (ScalarFunction.IntegerHex true) [ args.[0].Expr ] LogicalTypes.String)
            | SqlTypeClass.Integer _ -> text (fn (ScalarFunction.IntegerHex true) [ ScalarExpr.Cast(args.[0].Expr, LogicalTypes.Int64, true) ] LogicalTypes.String)
            | _ -> text (fn ScalarFunction.ToUpper [ fn ScalarFunction.HexEncode [ bytesArg 0 ] LogicalTypes.String ] LogicalTypes.String)
        | "unhex"
        | "from_hex"
        | "from_base64" ->
            arity [ 1 ]
            let s = textArg 0
            let read, what =
                if name = "from_base64" then fn ScalarFunction.Base64Decode [ s ] LogicalTypes.Binary, "no Base64 (four characters for three bytes, filled up with =)"
                else
                    // (With a digit too few the first byte has one alone.)
                    let isOdd = ScalarExpr.Binary(BinaryOp.Eq, ScalarExpr.Binary(BinaryOp.Modulo, ScalarExpr.Cast(fn ScalarFunction.LenBytes [ s ] LogicalTypes.UInt32, LogicalTypes.Int64, false), lit (LiteralValue.Int64 2L)), lit (LiteralValue.Int64 1L))
                    let digits = ScalarExpr.Conditional(isOdd, ScalarExpr.Binary(BinaryOp.StringConcat, str "0", s), s)
                    fn ScalarFunction.HexDecode [ digits ] LogicalTypes.Binary, "not made of hexadecimal digits alone"
            value (fn (ScalarFunction.RequirePresent $"{name}('{{}}'): the text is {what}") [ read; s; ScalarExprOps.unguarded ] LogicalTypes.Binary) LogicalTypes.Binary
        | "to_base64"
        | "base64" ->
            arity [ 1 ]
            text (fn ScalarFunction.Base64Encode [ bytesArg 0 ] LogicalTypes.String)
        | "encode" ->
            // The bytes of a text, in UTF-8, and back.
            arity [ 1 ]
            value (ScalarExpr.Cast(textArg 0, LogicalTypes.Binary, false)) LogicalTypes.Binary
        | "decode" ->
            arity [ 1 ]
            match SqlTypes.classify args.[0].Type with
            | SqlTypeClass.Blob ->
                let bytes = args.[0].Expr
                let shown = fn ScalarFunction.ToUpper [ fn ScalarFunction.HexEncode [ bytes ] LogicalTypes.String ] LogicalTypes.String
                text (fn (ScalarFunction.RequirePresent "decode(): the bytes {} are no text in UTF-8") [ ScalarExpr.Cast(bytes, LogicalTypes.String, false); shown; ScalarExprOps.unguarded ] LogicalTypes.String)
            | SqlTypeClass.Null -> nullOf LogicalTypes.String
            | _ -> fail binder call.Arguments.[0].Span $"decode() takes a BLOB, not a value of type {SqlTypes.display args.[0].Type}" (Some "encode(x) makes one of a text, unhex(x) of hexadecimal digits.")
        | "levenshtein"
        | "editdist3" ->
            // Counted in characters (DuckDB counts bytes: levenshtein('é', 'e') is 2 there).
            arity [ 2 ]
            value (fn ScalarFunction.EditDistance [ textArg 0; textArg 1 ] LogicalTypes.Int64) LogicalTypes.Int64
        | "hash" ->
            // A function of our own: other numbers than DuckDB's.
            if args.IsEmpty then fail binder span "hash() takes the values to hash, one or more" None
            let hashed =
                List.map2 (fun (e: SqlExpr) (v: SqlValue) ->
                    match SqlTypes.classify v.Type with
                    | SqlTypeClass.List _ | SqlTypeClass.Map _ | SqlTypeClass.Struct _ | SqlTypeClass.Other ->
                        fail binder e.Span $"hash() takes no value of type {SqlTypes.display v.Type}" (Some "Hash what it is made of: hash(s.a, s.b).")
                    | _ -> v.Expr) call.Arguments args
            value (fn ScalarFunction.HashValues hashed LogicalTypes.UInt64) LogicalTypes.UInt64
        | "strpos"
        | "instr" ->
            arity [ 2 ]
            positionOf (textArg 0) (textArg 1)
        | "lpad"
        | "rpad" ->
            arity [ 2; 3 ]
            let s = textArg 0
            let n = integerLiteral 1
            let pad = if args.Length = 3 then stringLiteral 2 else " "
            if pad.Length <> 1 then fail binder call.Arguments.[2].Span $"{name}() pads with one character, not with '{pad}'" None
            text (SqlFunctions.padded (name = "lpad") s (max 0 n) pad)
        | "reverse" ->
            arity [ 1 ]
            text (fn ScalarFunction.Reverse [ textArg 0 ] LogicalTypes.String)
        | "starts_with"
        | "ends_with"
        | "prefix"
        | "suffix" ->
            arity [ 2 ]
            value (fn (if name = "starts_with" || name = "prefix" then ScalarFunction.StartsWith else ScalarFunction.EndsWith) [ textArg 0; textArg 1 ] LogicalTypes.Boolean) LogicalTypes.Boolean
        | "contains" ->
            arity [ 2 ]
            value (fn ScalarFunction.StrContains [ textArg 0; textArg 1; lit (LiteralValue.Bool true) ] LogicalTypes.Boolean) LogicalTypes.Boolean
        | "concat_ws" ->
            if args.Length < 2 then fail binder span "concat_ws() takes a separator and at least one text" None
            let separator = stringLiteral 0
            text (SqlFunctions.joinedSkippingNulls separator (List.map2 (fun e v -> (asText binder e v).Expr) call.Arguments.Tail args.Tail))
        | "split_part" ->
            // The n-th part, below 0 from the last; one the text does not have is the empty text.
            arity [ 3 ]
            text (fn ScalarFunction.SplitPart [ textArg 0; textArg 1; whole binder call.Arguments.[2].Span "The part of split_part()" args.[2] ] LogicalTypes.String)
        | "substring_index" ->
            // MySQL's: the text before the n-th separator, or behind the n-th from the end.
            arity [ 3 ]
            text (fn ScalarFunction.SubstringIndex [ textArg 0; textArg 1; whole binder call.Arguments.[2].Span "The count of substring_index()" args.[2] ] LogicalTypes.String)
        | "string_split"
        | "str_split"
        | "split"
        | "string_to_array" ->
            // The parts between a separator (no pattern), or each character where it is the empty text.
            arity [ 2 ]
            let t = LogicalType.ListOf LogicalTypes.String
            value (fn ScalarFunction.StrSplit [ textArg 0; textArg 1; lit (LiteralValue.Bool true) ] t) t
        | "regexp_escape" ->
            arity [ 1 ]
            match args.[0].Expr with
            | ScalarExpr.Literal(LiteralValue.String s) -> text (str (Regex.Replace(s, @"[^\w\s]", @"\$0")))
            | _ -> fail binder call.Arguments.[0].Span "regexp_escape() takes a text written as a literal" None
        | _ when name.StartsWith("regexp_", StringComparison.Ordinal) || name.EndsWith("split_regex", StringComparison.Ordinal) -> byPattern binder span name call args (textArg 0)
        | "octet_length"
        | "strlen" ->
            arity [ 1 ]
            let of' = if name = "octet_length" && SqlTypes.classify args.[0].Type = SqlTypeClass.Blob then args.[0].Expr else textArg 0
            value (ScalarExpr.Cast(fn ScalarFunction.LenBytes [ of' ] LogicalTypes.UInt32, LogicalTypes.Int64, false)) LogicalTypes.Int64
        | "format"
        | "printf" ->
            if args.IsEmpty then fail binder span $"{name}() takes a format and the values it writes" (Some(if name = "format" then "format('{}: {:.2f}', name, price)" else "printf('%s: %.2f', name, price)"))
            formatted binder span name (call.Arguments |> List.map (fun a -> a.Span)) (stringLiteral 0) args.Tail
        | "bit_length" ->
            arity [ 1 ]
            let bytes = ScalarExpr.Cast(fn ScalarFunction.LenBytes [ textArg 0 ] LogicalTypes.UInt32, LogicalTypes.Int64, false)
            value (ScalarExpr.Binary(BinaryOp.Multiply, bytes, lit (LiteralValue.Int64 8L))) LogicalTypes.Int64
        | "upper"
        | "lower"
        | "ucase"
        | "lcase" ->
            arity [ 1 ]
            let s = asText binder call.Arguments.[0] args.[0]
            value (ScalarExpr.Function((if name = "upper" || name = "ucase" then ScalarFunction.ToUpper else ScalarFunction.ToLower), [ s.Expr ], LogicalTypes.String)) LogicalTypes.String
        | "length"
        | "char_length"
        | "character_length" ->
            arity [ 1 ]
            let s = asText binder call.Arguments.[0] args.[0]
            value (ScalarExpr.Cast(ScalarExpr.Function(ScalarFunction.LenChars, [ s.Expr ], LogicalTypes.UInt32), LogicalTypes.Int64, false)) LogicalTypes.Int64
        | "substr"
        | "substring" ->
            arity [ 2; 3 ]
            // Characters from 1 on; a start below 0 counts from the end, and 0 is the place before the first, which holds none.
            let s = asText binder call.Arguments.[0] args.[0]
            let long (v: int64) = lit (LiteralValue.Int64 v)
            let start = whole binder call.Arguments.[1].Span $"The start of {name}()" args.[1]
            let length = if args.Length = 3 then Some(whole binder call.Arguments.[2].Span $"The length of {name}()" args.[2]) else None
            let negative = $"The length of {name}() cannot be negative"
            match length with
            | Some(ScalarExpr.Literal(LiteralValue.Int64 n)) when n < 0L -> fail binder call.Arguments.[2].Span negative None
            | _ -> ()
            let error = { Kind = QueryErrorKind.InvalidOperation; Message = negative }
            let is (op: BinaryOp) = ScalarExpr.Binary(op, start, long 0L)
            let offset, length =
                match start, length with
                | ScalarExpr.Literal(LiteralValue.Int64 0L), Some n -> long 0L, Some(less n 1L)
                | ScalarExpr.Literal(LiteralValue.Int64 n), length -> long (if n > 0L then n - 1L else n), length
                | _, length -> ScalarExpr.Conditional(is BinaryOp.Gt, less start 1L, start), length |> Option.map (fun n -> ScalarExpr.Conditional(is BinaryOp.Eq, less n 1L, n))
            let part = ScalarExpr.Function(ScalarFunction.Slice, [ s.Expr; offset; length |> Option.defaultValue (lit (LiteralValue.Null LogicalTypes.Int64)) ], LogicalTypes.String)
            match args with
            // (A slice without a length goes to the end; one of a NULL length is NULL.)
            | [ _; _; { Expr = ScalarExpr.Literal(LiteralValue.Null _) } ] -> nullOf LogicalTypes.String
            | [ _; _; { Expr = ScalarExpr.Literal _ } ]
            | [ _; _ ] -> value part LogicalTypes.String
            | _ ->
                let check = { Min = 0L; Max = None; TooFew = error; TooMany = error }
                value (fn (ScalarFunction.AssertCount check) [ whole binder call.Arguments.[2].Span "" args.[2]; part; ScalarExprOps.unguarded ] LogicalTypes.String) LogicalTypes.String
        | "left"
        | "right" ->
            arity [ 2 ]
            let s = asText binder call.Arguments.[0] args.[0]
            let long (v: int64) = lit (LiteralValue.Int64 v)
            let toEnd = lit (LiteralValue.Null LogicalTypes.Int64)
            let slice (offset: ScalarExpr) (length: ScalarExpr) = ScalarExpr.Function(ScalarFunction.Slice, [ s.Expr; offset; length ], LogicalTypes.String)
            // The first n characters, or the last n (a slice from the end, which a string shorter than n gives whole); n below 0: all but
            // the last -n, or all but the first -n.
            let n = whole binder call.Arguments.[1].Span $"The length of {name}()" args.[1]
            let characters = ScalarExpr.Cast(fn ScalarFunction.LenChars [ s.Expr ] LogicalTypes.UInt32, LogicalTypes.Int64, false)
            let is (op: BinaryOp) = ScalarExpr.Binary(op, n, long 0L)
            let part =
                match name, n with
                | "left", ScalarExpr.Literal(LiteralValue.Int64 k) when k >= 0L -> slice (long 0L) n
                | "left", _ -> slice (long 0L) (ScalarExpr.Conditional(is BinaryOp.Lt, ScalarExpr.Binary(BinaryOp.Add, characters, n), n))
                | _, ScalarExpr.Literal(LiteralValue.Int64 0L) -> slice (long 0L) n
                | _, ScalarExpr.Literal(LiteralValue.Int64 k) when k <> Int64.MinValue -> slice (long -k) toEnd
                | _ -> slice (ScalarExpr.Unary(UnaryOp.Negate, n)) (ScalarExpr.Conditional(is BinaryOp.Eq, n, long Int64.MaxValue))
            match n with
            | ScalarExpr.Literal(LiteralValue.Null _) -> nullOf LogicalTypes.String
            | _ -> value part LogicalTypes.String
        | "concat" ->
            if args.IsEmpty then fail binder span "concat() needs arguments" None
            // concat skips NULL arguments (DuckDB, PostgreSQL), as the IR's ConcatString does.
            let items = List.map2 (asText binder) call.Arguments args |> List.map (fun v -> v.Expr)
            value (ScalarExpr.Function(ScalarFunction.ConcatString, lit (LiteralValue.String "") :: items, LogicalTypes.String)) LogicalTypes.String
        | _ -> f.NotHere()
