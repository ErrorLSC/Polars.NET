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
              "lower"; "ucase"; "lcase"; "length"; "char_length"; "character_length"; "substr"; "substring"; "left"; "right"; "concat"
              "damerau_levenshtein"; "hamming"; "mismatches"; "jaccard"; "jaro_similarity"; "jaro_winkler_similarity"; "length_grapheme"; "substring_grapheme"; "left_grapheme"
              "right_grapheme"; "strip_accents"; "overlay"; "url_encode"; "url_decode"; "from_binary"; "unbin"; "md5_number"; "md5_number_lower"; "md5_number_upper"; "format_bytes"
              "pg_size_pretty"; "parse_formatted_bytes"; "parse_path"; "parse_filename"; "parse_dirname"; "parse_dirpath"; "path_join"; "uuidv7"; "uuid_extract_version"
              "uuid_extract_timestamp" ]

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
        // A value that fails the query where it is NULL and none of `shown` is, each of which the message shows at a {}.
        let present (message: string) (made: ScalarExpr) (shown: ScalarExpr list) (t: LogicalType) = value (fn (ScalarFunction.RequirePresent message) (made :: shown @ [ ScalarExprOps.unguarded ]) t) t
        let uuidArg (i: int) =
            match SqlTypes.classify args.[i].Type with
            | SqlTypeClass.Uuid -> args.[i].Expr
            | SqlTypeClass.String
            | SqlTypeClass.Null -> (castTo binder call.Arguments.[i].Span call.Arguments.[i].Span args.[i] LogicalTypes.Uuid false).Expr
            | _ -> fail binder call.Arguments.[i].Span $"Argument {i + 1} of {name}() is a UUID, not a value of type {SqlTypes.display args.[i].Type}" None
        // What separates the names of a path: both slashes, where nothing else is said.
        let separatorsArg (i: int) =
            let both = "/\\"
            if args.Length <= i || SqlTypes.isNull args.[i].Type then both
            else
                match stringLiteral i with
                | "both_slash" -> both
                | "forward_slash"
                | "system" -> "/"
                | "backslash" -> "\\"
                | other -> fail binder call.Arguments.[i].Span $"'{other}' is no separator of {name}()" (Some "The separators are 'both_slash' (without one it is that), 'forward_slash', 'backslash' and 'system', which is the forward slash on every system.")
        // Characters as a reader sees them (an emoji, a letter with its accents), where the others count code points.
        let isGraphemes = name.EndsWith("_grapheme", StringComparison.Ordinal)
        let sliced = if isGraphemes then ScalarFunction.GraphemeSlice else ScalarFunction.Slice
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
            // So many times: the empty text for 0 and below. Of a list its items, one list behind the other.
            arity [ 2 ]
            let times = whole binder call.Arguments.[1].Span "The count of repeat()" args.[1]
            match SqlTypes.classify args.[0].Type with
            | SqlTypeClass.List _ ->
                let list, t = args.[0].Expr, args.[0].Type
                let longs = LogicalType.ListOf LogicalTypes.Int64
                let none = lit (LiteralValue.Int64 0L)
                let times =
                    match times with
                    | ScalarExpr.Literal(LiteralValue.Int64 n) -> lit (LiteralValue.Int64(max 0L n))
                    | n -> ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Lt, n, none), none, n)
                let first = fn ScalarFunction.ListEval [ fn ScalarFunction.ListIndices [ times ] longs; ScalarExpr.Cast(lit (LiteralValue.Int64 1L), LogicalTypes.Int64, true) ] longs
                match list with
                | ScalarExpr.Literal(LiteralValue.EmptyList _) -> value (ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, times), lit (LiteralValue.Null t), list)) t
                | _ ->
                    let lists = fn ScalarFunction.ListSelect [ (listValue [ list ] t).Expr; first ] (LogicalType.ListOf t)
                    value (ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, list), lit (LiteralValue.Null t), fn ScalarFunction.ListFlatten [ lists ] t)) t
            | _ ->
            text (fn ScalarFunction.StrRepeat [ textArg 0; times ] LogicalTypes.String)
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
            // Counted in characters: levenshtein('é', 'e') is 1.
            arity [ 2 ]
            value (fn ScalarFunction.EditDistance [ textArg 0; textArg 1 ] LogicalTypes.Int64) LogicalTypes.Int64
        | "damerau_levenshtein"
        | "hamming"
        | "mismatches"
        | "jaccard" ->
            // In characters too.
            arity [ 2 ]
            let a, b = textArg 0, textArg 1
            match name with
            | "damerau_levenshtein" -> value (fn (ScalarFunction.TextSimilarity TextMeasure.DamerauLevenshtein) [ a; b ] LogicalTypes.Int64) LogicalTypes.Int64
            | "jaccard" ->
                present "jaccard('{}', '{}'): neither text may be empty" (fn (ScalarFunction.TextSimilarity TextMeasure.Jaccard) [ a; b ] LogicalTypes.Float64) [ a; b ] LogicalTypes.Float64
            | _ ->
                let counted = fn (ScalarFunction.TextSimilarity TextMeasure.Mismatches) [ a; b ] LogicalTypes.Int64
                present $"{name}('{{}}', '{{}}'): the texts must have the same number of characters, one or more (levenshtein() takes any)" counted [ a; b ] LogicalTypes.Int64
        | "jaro_similarity"
        | "jaro_winkler_similarity" ->
            // The third argument: what is less gives 0.
            arity [ 2; 3 ]
            let measure = if name = "jaro_similarity" then TextMeasure.Jaro else TextMeasure.JaroWinkler
            double (fn (ScalarFunction.TextSimilarity measure) ([ textArg 0; textArg 1 ] @ (if args.Length = 3 then [ f.DoubleArg 2 ] else [])) LogicalTypes.Float64)
        | "strip_accents" ->
            arity [ 1 ]
            text (fn ScalarFunction.StripAccents [ textArg 0 ] LogicalTypes.String)
        | "overlay" ->
            // OVERLAY(text PLACING new FROM start [FOR length]) too; without a length, and with one below 0, as many characters as the new text has.
            arity [ 3; 4 ]
            let numbers = [ for i in 2 .. args.Length - 1 -> whole binder call.Arguments.[i].Span (if i = 2 then "The start of overlay()" else "The length of overlay()") args.[i] ]
            text (fn ScalarFunction.Overlay (textArg 0 :: textArg 1 :: numbers) LogicalTypes.String)
        | "url_encode" ->
            arity [ 1 ]
            text (fn ScalarFunction.UrlEncode [ textArg 0 ] LogicalTypes.String)
        | "url_decode" ->
            arity [ 1 ]
            let s = textArg 0
            present "url_decode('{}'): the bytes it stands for are no text in UTF-8" (fn ScalarFunction.UrlDecode [ s ] LogicalTypes.String) [ s ] LogicalTypes.String
        | "from_binary"
        | "unbin" ->
            arity [ 1 ]
            let s = textArg 0
            present $"{name}('{{}}'): the text is not made of the binary digits 0 and 1 alone" (fn ScalarFunction.BinaryDecode [ s ] LogicalTypes.Binary) [ s ] LogicalTypes.Binary
        | "md5_number" -> fail binder span "md5_number() gives a number of 128 bits (UHUGEINT), which no type holds here" (Some "md5_number_lower(x) and md5_number_upper(x) give its halves as UBIGINT, md5(x) its bytes as hexadecimal digits.")
        | "md5_number_lower"
        | "md5_number_upper" ->
            // The digest's bytes are a number with the lowest first: which half DuckDB calls the lower is its last eight bytes.
            arity [ 1 ]
            let digest = fn (ScalarFunction.Digest DigestAlgorithm.Md5) [ bytesArg 0 ] LogicalTypes.Binary
            value (fn (ScalarFunction.NumberOfBytes(if name = "md5_number_lower" then 8 else 0)) [ digest ] LogicalTypes.UInt64) LogicalTypes.UInt64
        | "format_bytes"
        | "pg_size_pretty" ->
            arity [ 1 ]
            text (fn ScalarFunction.ByteSizeText [ whole binder call.Arguments.[0].Span $"The bytes of {name}()" args.[0] ] LogicalTypes.String)
        | "parse_formatted_bytes" ->
            arity [ 1 ]
            let s = textArg 0
            let message = "parse_formatted_bytes('{}'): the text is no number of bytes from 0 to 18446744073709551615 with a unit: '16 KiB', '1.5 GB', '100 bytes'; KB, MB, GB and TB count by 1000, KiB, MiB, GiB and TiB by 1024"
            present message (fn ScalarFunction.ParsedByteSize [ s ] LogicalTypes.UInt64) [ s ] LogicalTypes.UInt64
        | "parse_path" ->
            arity [ 1; 2 ]
            let t = LogicalType.ListOf LogicalTypes.String
            value (fn (ScalarFunction.PathNames(separatorsArg 1)) [ textArg 0 ] t) t
        | "parse_dirname"
        | "parse_dirpath" ->
            arity [ 1; 2 ]
            let part = if name = "parse_dirname" then PathPart.TopDirectory else PathPart.Directory
            text (fn (ScalarFunction.PathPart(part, separatorsArg 1)) [ textArg 0 ] LogicalTypes.String)
        | "parse_filename" ->
            // parse_filename(path[, trim_extension][, separator]); a NULL is as if it were not there.
            arity [ 1; 2; 3 ]
            let trims = args.Length > 1 && SqlTypes.classify args.[1].Type = SqlTypeClass.Boolean
            if args.Length = 3 && not trims && not (SqlTypes.isNull args.[1].Type) then
                fail binder call.Arguments.[1].Span $"Argument 2 of parse_filename() says whether the extension is left out, and is TRUE or FALSE, not a value of type {SqlTypes.display args.[1].Type}" (Some "parse_filename(path, true, 'forward_slash')")
            let separators = separatorsArg (if trims || args.Length = 3 then 2 else 1)
            let part (part: PathPart) = fn (ScalarFunction.PathPart(part, separators)) [ textArg 0 ] LogicalTypes.String
            match trims, args with
            | true, _ :: { Expr = ScalarExpr.Literal(LiteralValue.Bool true) } :: _ -> text (part PathPart.FileStem)
            | true, _ :: { Expr = flag } :: _ -> text (ScalarExpr.Conditional(flag, part PathPart.FileStem, part PathPart.FileName))
            | _ -> text (part PathPart.FileName)
        | "path_join" ->
            if args.IsEmpty then fail binder span "path_join() takes the paths to join, one or more" (Some "path_join('dir', 'file.csv')")
            let paths = [ for i in 0 .. args.Length - 1 -> textArg i ]
            let holes = String.Join(", ", paths |> List.map (fun _ -> "'{}'"))
            present $"path_join({holes}): a path from a root of its own, as /a or s3://bucket/a, is joined only to one it starts with (and file:// names no other computer)" (fn ScalarFunction.PathJoin paths LogicalTypes.String) paths LogicalTypes.String
        | "uuidv7" ->
            // Another one for each row, and for each place it is written at.
            arity [ 0 ]
            value (fn (ScalarFunction.AscendingUuid(Threading.Interlocked.Increment(&SqlRandom.places))) [] LogicalTypes.Uuid) LogicalTypes.Uuid
        | "uuid_extract_version" ->
            arity [ 1 ]
            value (fn ScalarFunction.UuidVersion [ uuidArg 0 ] LogicalTypes.UInt32) LogicalTypes.UInt32
        | "uuid_extract_timestamp" ->
            arity [ 1 ]
            let uuid = uuidArg 0
            let message = "uuid_extract_timestamp('{}'): only a UUID of version 7 holds a time, here one up to the year 9999 (uuid_extract_version() gives the version)"
            present message (fn ScalarFunction.UuidTime [ uuid ] LogicalTypes.DatetimeUtc) [ ScalarExpr.Cast(uuid, LogicalTypes.String, true) ] LogicalTypes.DatetimeUtc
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
        | "length_grapheme" ->
            arity [ 1 ]
            value (fn ScalarFunction.GraphemeCount [ textArg 0 ] LogicalTypes.Int64) LogicalTypes.Int64
        | "substr"
        | "substring"
        | "substring_grapheme" ->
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
            let part = ScalarExpr.Function(sliced, [ s.Expr; offset; length |> Option.defaultValue (lit (LiteralValue.Null LogicalTypes.Int64)) ], LogicalTypes.String)
            match args with
            // (A slice without a length goes to the end; one of a NULL length is NULL.)
            | [ _; _; { Expr = ScalarExpr.Literal(LiteralValue.Null _) } ] -> nullOf LogicalTypes.String
            | [ _; _; { Expr = ScalarExpr.Literal _ } ]
            | [ _; _ ] -> value part LogicalTypes.String
            | _ ->
                let check = { Min = 0L; Max = None; TooFew = error; TooMany = error }
                value (fn (ScalarFunction.AssertCount check) [ whole binder call.Arguments.[2].Span "" args.[2]; part; ScalarExprOps.unguarded ] LogicalTypes.String) LogicalTypes.String
        | "left"
        | "right"
        | "left_grapheme"
        | "right_grapheme" ->
            arity [ 2 ]
            let s = asText binder call.Arguments.[0] args.[0]
            let long (v: int64) = lit (LiteralValue.Int64 v)
            let toEnd = lit (LiteralValue.Null LogicalTypes.Int64)
            let slice (offset: ScalarExpr) (length: ScalarExpr) = ScalarExpr.Function(sliced, [ s.Expr; offset; length ], LogicalTypes.String)
            // The first n characters, or the last n (a slice from the end, which a string shorter than n gives whole); n below 0: all but
            // the last -n, or all but the first -n.
            let n = whole binder call.Arguments.[1].Span $"The length of {name}()" args.[1]
            let characters =
                if isGraphemes then fn ScalarFunction.GraphemeCount [ s.Expr ] LogicalTypes.Int64
                else ScalarExpr.Cast(fn ScalarFunction.LenChars [ s.Expr ] LogicalTypes.UInt32, LogicalTypes.Int64, false)
            let is (op: BinaryOp) = ScalarExpr.Binary(op, n, long 0L)
            let part =
                match name.StartsWith("left", StringComparison.Ordinal), n with
                | true, ScalarExpr.Literal(LiteralValue.Int64 k) when k >= 0L -> slice (long 0L) n
                | true, _ -> slice (long 0L) (ScalarExpr.Conditional(is BinaryOp.Lt, ScalarExpr.Binary(BinaryOp.Add, characters, n), n))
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
