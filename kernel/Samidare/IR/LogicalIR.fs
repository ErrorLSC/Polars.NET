namespace Kaminari.Samidare.IR

open System
open System.Linq.Expressions
open Kaminari.Samidare.Config

/// Strongly-typed literal representation eliminating heap boxing and type ambiguity
[<RequireQualifiedAccess>]
type LiteralValue =
    | Null of LogicalType
    | Bool of bool
    | Int8 of sbyte
    | Int16 of int16
    | Int32 of int
    | Int64 of int64
    | UInt8 of byte
    | UInt16 of uint16
    | UInt32 of uint32
    | UInt64 of uint64
    | Float16 of Half
    | Float32 of float32
    | Float64 of double
    | Decimal of decimal
    | String of string
    | Date of DateOnly
    | DateTime of DateTime
    | DateTimeOffset of DateTimeOffset
    | TimeSpan of TimeSpan
    | TimeOnly of TimeOnly
    /// The 16 bytes .NET keeps, as a column of Guids has them.
    | Guid of Guid
    /// The 16 bytes big end first: a value of `LogicalTypes.Uuid`.
    | Uuid of Guid
    /// An empty list whose elements have the given type (the value of a list aggregate over no rows).
    | EmptyList of element: LogicalType
    with
        /// Returns the exact engine data type for this literal value.
        member this.DataType: LogicalType =
            match this with
            | Null dt -> dt
            | Bool _ -> LogicalTypes.Boolean
            | Int8 _ -> LogicalTypes.Int8
            | Int16 _ -> LogicalTypes.Int16
            | Int32 _ -> LogicalTypes.Int32
            | Int64 _ -> LogicalTypes.Int64
            | UInt8 _ -> LogicalTypes.UInt8
            | UInt16 _ -> LogicalTypes.UInt16
            | UInt32 _ -> LogicalTypes.UInt32
            | Float16 _ -> LogicalTypes.Float16
            | UInt64 _ -> LogicalTypes.UInt64
            | Float32 _ -> LogicalTypes.Float32
            | Float64 _ -> LogicalTypes.Float64
            // At its own places, as the engine's literal of it.
            | Decimal d -> LogicalTypes.decimalOf 38 (int d.Scale)
            | String _ -> LogicalTypes.String
            | Date _ -> LogicalTypes.Date
            | DateTime _ -> LogicalTypes.Datetime
            | DateTimeOffset _ -> LogicalTypes.DatetimeUtc
            | TimeSpan _ -> LogicalTypes.Duration
            | TimeOnly _ -> LogicalTypes.Time
            | Guid _ -> LogicalTypes.Binary
            | Uuid _ -> LogicalTypes.Uuid
            | EmptyList element -> LogicalType.ListOf element

        /// Extracts the boxed object representation on demand for FFI boundaries.
        member this.BoxedValue: obj =
            match this with
            | Null _ -> null
            | Bool b -> box b
            | Int8 i -> box i
            | Int16 i -> box i
            | Int32 i -> box i
            | Int64 i -> box i
            | UInt8 u -> box u
            | UInt16 u -> box u
            | UInt32 u -> box u
            | UInt64 u -> box u
            | Float16 h -> box h
            | Float32 f -> box f
            | Float64 f -> box f
            | Decimal m -> box m
            | String s -> box s
            | Date d -> box d
            | DateTime dt -> box dt
            | DateTimeOffset dto -> box dto
            | TimeSpan ts -> box ts
            | TimeOnly to' -> box to'
            | Guid g
            | Uuid g -> box g
            | EmptyList _ -> box ([||]: obj array)

        /// Converts a dynamic runtime object into a strongly-typed LiteralValue.
        static member OfObject(raw: obj) : LiteralValue =
            match LiteralValue.TryOfObject raw with
            | Some literal -> literal
            | None -> failwith $"Unsupported literal value type: {raw.GetType().FullName}"

        /// Converts a dynamic runtime object into a strongly-typed LiteralValue, or None for a value of a type
        /// without a literal form.
        static member TryOfObject(raw: obj) : LiteralValue option =
            match raw with
            | null -> Some(LiteralValue.Null LogicalTypes.Null)
            | :? bool as b -> Some(LiteralValue.Bool b)
            | :? int as i -> Some(LiteralValue.Int32 i)
            | :? int64 as i -> Some(LiteralValue.Int64 i)
            | :? double as d -> Some(LiteralValue.Float64 d)
            | :? float32 as f -> Some(LiteralValue.Float32 f)
            | :? Half as h -> Some(LiteralValue.Float16 h)
            | :? string as s -> Some(LiteralValue.String s)
            | :? decimal as m -> Some(LiteralValue.Decimal m)
            | :? sbyte as b -> Some(LiteralValue.Int8 b)
            | :? int16 as s -> Some(LiteralValue.Int16 s)
            | :? byte as b -> Some(LiteralValue.UInt8 b)
            | :? uint16 as u -> Some(LiteralValue.UInt16 u)
            | :? uint32 as u -> Some(LiteralValue.UInt32 u)
            | :? uint64 as u -> Some(LiteralValue.UInt64 u)
            | :? DateOnly as d -> Some(LiteralValue.Date d)
            | :? DateTime as dt -> Some(LiteralValue.DateTime dt)
            | :? DateTimeOffset as dto -> Some(LiteralValue.DateTimeOffset dto)
            | :? TimeSpan as ts -> Some(LiteralValue.TimeSpan ts)
            | :? TimeOnly as to' -> Some(LiteralValue.TimeOnly to')
            | :? Guid as g -> Some(LiteralValue.Guid g)
            | _ -> None

/// Threads whose stack is large, each for one call: see Depth.guarded.
[<AbstractClass; Sealed>]
type internal LargeStacks private () =

    [<ThreadStatic; DefaultValue>]
    static val mutable private isOnOne: bool

    static member IsOnOne : bool = LargeStacks.isOnOne

    /// `run` on such a thread, waited for; what it throws is thrown here.
    static member Run(run: unit -> 'T) : 'T =
        let outcome = [| Unchecked.defaultof<'T> |]
        let failure: System.Runtime.ExceptionServices.ExceptionDispatchInfo array = [| null |]
        let body () =
            LargeStacks.isOnOne <- true
            try
                outcome.[0] <- run ()
            with e ->
                failure.[0] <- System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture e
        let thread = System.Threading.Thread(body, LargeStacks.Bytes, IsBackground = true, Name = "deep query")
        thread.Start()
        thread.Join()
        if not (isNull failure.[0]) then failure.[0].Throw()
        outcome.[0]

    /// Eight times what a program's first thread has, for some twenty thousand queries within queries. (Memory is taken as it is used.)
    static member private Bytes = 64 <<< 20

/// How deep a plan or an expression may be: as deep as the stack of the thread that works on it is.
module Depth =

    /// Called by what goes down a tree by calling itself: fails while there is stack left for it (InsufficientExecutionStackException), where a deeper call would end the process.
    let inline check () = System.Runtime.CompilerServices.RuntimeHelpers.EnsureSufficientExecutionStack()

    /// What is told of a tree too deep for the stack.
    let tooDeep () : exn =
        NotSupportedException "The query is too deep: a great many of its parts hang on one another (conditions joined by AND or OR, sums, set operations, queries within queries). Split it, or give many values as a list or a table (x IN @values)."

    /// `run`, once more on a thread with a large stack where that of the caller's does not hold it (a program's first thread has 8 MB on Linux, 1 on Windows; others less), and a tree too deep for that told as such.
    /// (What `run` changes outside of itself it is to change twice alike, and a cache of the thread's it is to open itself.)
    let guarded (run: unit -> 'T) : 'T =
        try
            if LargeStacks.IsOnOne then run ()
            else
                try
                    run ()
                with :? InsufficientExecutionStackException -> LargeStacks.Run run
        with :? InsufficientExecutionStackException ->
            raise (tooDeep ())

/// Binary operations supported in ScalarExpr
[<RequireQualifiedAccess>]
type BinaryOp =
    // Comparison
    | Eq
    | NotEq
    /// C# equality: null equals null (as eq_missing). Used where both operands may be null.
    | EqMissing
    /// C# inequality: null equals null (as ne_missing).
    | NotEqMissing
    | Lt
    | LtEq
    | Gt
    | GtEq
    // Logical
    | And
    | Or
    /// Over booleans, exclusive or; over integers, their bitwise one.
    | Xor
    /// The bitwise AND of two integers (C# `&` of integers): both operands are computed, the result is of their type.
    /// Never a condition: guards and predicate rules take it as a value.
    | BitAnd
    /// The bitwise OR of two integers (C# `|` of integers), as BitAnd.
    | BitOr
    // Arithmetic: both operands of one type, the result's (the frontend casts; SEMANTICS.md, Arithmetic). Integers
    // wrap; an integer division or remainder by zero is null; MinValue / -1 is MinValue and MinValue % -1 is 0.
    | Add
    | Subtract
    | Multiply
    /// Division; over integers the engine's (floor) division, so the frontend emits TruncatedDivide for .NET `/`.
    | Divide
    /// .NET remainder (`%`): truncated, the sign of the dividend (-7 % 2 = -1, -7.5 % 2 = -1.5).
    | Modulo
    /// .NET integer division (`/` over integers): truncates toward zero (-7 / 2 = -3).
    | TruncatedDivide
    | FloorDivide
    | Power
    // String & Pattern
    /// .NET string concatenation (`a + b` over strings): a null operand concatenates as the empty string.
    | StringConcat
    | Like
    | Contains
    | StartsWith
    | EndsWith
    | RegexMatch

/// Unary operations supported in ScalarExpr
[<RequireQualifiedAccess>]
type UnaryOp =
    | Not
    | Negate
    | IsNull
    | IsNotNull
    /// Whether a floating value is NaN (null for null).
    | IsNan
    | Abs

/// What an aggregate says of pairs of numbers (y, x) (`AggKind.Regression`): SQL's covar_pop, covar_samp, corr, regr_slope, regr_intercept,
/// regr_r2, regr_avgx, regr_avgy, regr_sxx, regr_syy and regr_sxy, in this order.
[<RequireQualifiedAccess>]
type PairMeasure =
    | Covariance
    | SampleCovariance
    | Correlation
    | Slope
    | Intercept
    | Determination
    | MeanX
    | MeanY
    | SquaresX
    | SquaresY
    | Products

/// What an aggregate says of numbers taken one by one (`AggKind.Numbers`): SQL's skewness, kurtosis, kurtosis_pop, fsum, favg and product, in this order.
[<RequireQualifiedAccess>]
type NumberMeasure =
    | Skewness
    | Kurtosis
    | PopulationKurtosis
    | CarefulSum
    | CarefulMean
    | Product

/// What an aggregate says of how often each value comes (`AggKind.Counts`): SQL's entropy, histogram and approx_top_k.
[<RequireQualifiedAccess>]
type CountMeasure =
    | Entropy
    /// A map of each value to how often it comes, in the order of the values.
    | Histogram
    /// A list of the `most` values that come most often, of those as often the one that came first.
    | MostFrequent of most: int

/// Aggregation kinds supported in ScalarExpr and GroupBy/Window nodes
[<RequireQualifiedAccess>]
type AggKind =
    | Sum
    /// SQL's SUM: the total of the non-null values, null when there are none (where Sum gives 0). The IR holds each
    /// frontend's meaning (SEMANTICS.md, "Frontends"): SQL sums with it, LINQ with Sum (checked: see "Checked sums").
    | SumOrNull
    | Mean
    /// .NET Min: over floating values, NaN as soon as one value is NaN (Max skips NaN unless every value is NaN).
    | Min
    | Max
    /// SQL's MIN: the engine's total order, NaN above every number, so NaN only when every value is NaN.
    | MinNanLargest
    /// SQL's MAX: the engine's total order, NaN above every number, so NaN as soon as one value is NaN.
    | MaxNanLargest
    | Count
    | First
    | Last
    /// The first non-null value in the input's order, null when there is none (SQL's first_value IGNORE NULLS).
    | FirstNonNull
    /// The last non-null value in the input's order, null when there is none (SQL's last_value IGNORE NULLS).
    | LastNonNull
    | Median
    | Std of ddof: byte
    | Var of ddof: byte
    | Quantile of prob: double * interpolation: QuantileMethod
    /// The value that comes most often, nulls passed over: of several that come as often the least, or with `greatest` the
    /// greatest, in the order of values inside a value (SQL's mode). Null over no values.
    | Mode of greatest: bool
    /// What `measure` says of pairs of numbers: over a struct of two doubles, y first and x second. Pairs without either are passed
    /// over; null over none (SEMANTICS.md, "Aggregates").
    | Regression of measure: PairMeasure
    /// What `measure` says of doubles; null over none (SEMANTICS.md, "Aggregates").
    | Numbers of measure: NumberMeasure
    /// The median of the distances of doubles from their median (SQL's mad).
    | MedianDeviation
    /// What `measure` says of the values that are not null, counted each; null over none.
    | Counts of measure: CountMeasure
    /// The bits that every integer has (SQL's bit_and), nulls passed over; null over no values.
    | BitAnd
    /// The bits that any of the integers has, as BitAnd.
    | BitOr
    /// The bits that an odd number of the integers has, as BitAnd.
    | BitXor
    | List
    | Len

/// Single field representation within a LogicalSchema
type LogicalField =
    {
        Name: string
        DataType: LogicalType
        /// Whether a row may have a null here. In a source's schema false is a promise the optimizer leans on (NeverNull): a column that may have one
        /// although its type says otherwise is true. In an inferred schema it says nothing sure: ask NeverNull.
        Nullable: bool
    }

/// The fields of a wide schema by name, made at the first question and kept with the list they are.
module internal FieldIndex =
    /// The fields looked through one by one before an index is worth it.
    [<Literal>]
    let FewFields = 16

    let private known = System.Runtime.CompilerServices.ConditionalWeakTable<obj, System.Collections.Generic.Dictionary<string, LogicalField>>()

    let private make =
        System.Runtime.CompilerServices.ConditionalWeakTable<obj, System.Collections.Generic.Dictionary<string, LogicalField>>.CreateValueCallback(fun fields ->
            let byName = System.Collections.Generic.Dictionary<string, LogicalField>(StringComparer.Ordinal)
            for field in unbox<LogicalField list> fields do
                byName.TryAdd(field.Name, field) |> ignore // the first of those of one name
            byName)

    let Of (fields: LogicalField list) : System.Collections.Generic.Dictionary<string, LogicalField> = known.GetValue(box fields, make)

/// Relational schema description for logical plan nodes
type LogicalSchema =
    {
        Fields: LogicalField list
    }
    with
        static member Empty = { Fields = [] }

        static member OfNames(names: string seq) =
            {
                Fields =
                    names
                    |> Seq.map (fun n ->
                        {
                            Name = n
                            DataType = LogicalType.Unknown
                            Nullable = true
                        })
                    |> Seq.toList
            }

        static member OfFields(fields: (string * LogicalType) seq) =
            {
                Fields =
                    fields
                    |> Seq.map (fun (n, dt) ->
                        {
                            Name = n
                            DataType = dt
                            Nullable = true
                        })
                    |> Seq.toList
            }

        member this.ColumnNames: string list = this.Fields |> List.map (fun f -> f.Name)

        member this.FieldCount: int = this.Fields.Length

        /// The first field of that name. (Asked for every column an expression names: of many fields an index is made once.)
        member this.TryFindField(name: string) : LogicalField option =
            let rec find (fields: LogicalField list) looked =
                match fields with
                | [] -> None
                | field :: _ when field.Name = name -> Some field
                | _ when looked = FieldIndex.FewFields ->
                    match (FieldIndex.Of this.Fields).TryGetValue name with
                    | true, field -> Some field
                    | _ -> None
                | _ :: rest -> find rest (looked + 1)
            find this.Fields 0

        member this.Contains(name: string) : bool = (this.TryFindField name).IsSome

        member this.AddField(field: LogicalField) : LogicalSchema =
            {
                Fields = this.Fields @ [ field ]
            }

        member this.Merge(other: LogicalSchema) : LogicalSchema =
            let existing = this.ColumnNames |> Set.ofList

            let uniqueOther =
                other.Fields |> List.filter (fun f -> not (existing.Contains f.Name))

            {
                Fields = this.Fields @ uniqueOther
            }

/// The kind of error a failed check raises, in the vocabulary of the query language (LINQ's exceptions).
[<RequireQualifiedAccess>]
type QueryErrorKind =
    | InvalidOperation
    | ArgumentOutOfRange
    /// .NET's OverflowException (checked arithmetic, as Enumerable.Sum).
    | Overflow
    /// .NET's DivideByZeroException (ScalarFunction.CheckedDivide by zero).
    | DivideByZero
    /// .NET's InvalidCastException (ScalarFunction.CheckedCast of a value that does not convert).
    | InvalidCast
    /// .NET's ArgumentNullException (a key LINQ takes no null for, as CountBy's); the message is the parameter's name.
    | ArgumentNull

/// An error a query raises when a check fails while it runs. An empty message stands for the error kind's
/// default message; the message of an ArgumentOutOfRange or ArgumentNull error is the parameter's name.
type QueryError =
    { Kind: QueryErrorKind; Message: string }

    /// The .NET exception a caller sees.
    member e.ToException() : exn =
        match e.Kind, e.Message with
        | QueryErrorKind.InvalidOperation, message -> InvalidOperationException message
        | QueryErrorKind.ArgumentOutOfRange, "" -> ArgumentOutOfRangeException "index"
        | QueryErrorKind.ArgumentOutOfRange, parameter -> ArgumentOutOfRangeException parameter
        | QueryErrorKind.Overflow, "" -> OverflowException()
        | QueryErrorKind.Overflow, message -> OverflowException message
        | QueryErrorKind.DivideByZero, "" -> DivideByZeroException()
        | QueryErrorKind.DivideByZero, message -> DivideByZeroException message
        | QueryErrorKind.InvalidCast, "" -> InvalidCastException()
        | QueryErrorKind.InvalidCast, message -> InvalidCastException message
        | QueryErrorKind.ArgumentNull, parameter -> ArgumentNullException parameter

/// A key that LINQ takes no null for (CountBy's, as Dictionary's): the frontend writes `NonNullKey.Of(key)` around it.
/// Translated, it is the key checked in the engine (ScalarExprOps.nonNull); run as is, the key or LINQ's exception.
[<AbstractClass; Sealed>]
type NonNullKey =
    static member Of<'T>(key: 'T) : 'T = if isNull (box key) then raise (ArgumentNullException "key") else key

/// An integer .NET takes no negative of (`int.Log2`'s): the frontend writes `NonNegative.Of(value)` around it. Translated,
/// it is the value checked in the engine (ScalarExprOps.nonNegative); run as is, the value or .NET's exception.
[<AbstractClass; Sealed>]
type NonNegative =
    static member Of(value: int) : int = if value < 0 then raise (ArgumentOutOfRangeException "value") else value
    static member Of(value: int64) : int64 = if value < 0L then raise (ArgumentOutOfRangeException "value") else value

/// A required range for a row count (`Single` needs exactly one row, `First` at least one, `ElementAt(n)`
/// at least one after skipping n), and the error each side of the range raises.
type CountCheck =
    {
        Min: int64
        Max: int64 option
        TooFew: QueryError
        TooMany: QueryError
    }

/// The culture symbols a number's text is written with (System.Globalization.NumberFormatInfo).
type NumberTextSymbols =
    {
        NegativeSign: string
        PositiveSign: string
        DecimalSeparator: string
        NaN: string
        PositiveInfinity: string
        NegativeInfinity: string
    }

/// One section of a .NET custom numeric format ("#,##0.00"): literal text before and after the digits (the culture's
/// percent and per mille symbols in it), the least integer digits, the least and most fraction digits, whether the
/// integer digits are grouped, the power of ten the value is scaled by (2 per '%', 3 per '‰', -3 per scaling ','), and
/// whether it has any digit placeholder.
type NumberSection =
    {
        Prefix: string
        Suffix: string
        MinInteger: int
        MinFraction: int
        MaxFraction: int
        Grouped: bool
        Scale: int
        HasDigits: bool
    }

/// A .NET custom numeric format of one to three sections: for positive values, negative ones (None: the first with the
/// negative sign) and zero (None: the first).
type NumberPattern =
    {
        Positive: NumberSection
        Negative: NumberSection option
        Zero: NumberSection option
    }

/// How .NET's "P" format lays out a percentage (NumberFormatInfo's PercentSymbol, PercentGroupSeparator,
/// PercentGroupSizes, PercentPositivePattern 0 to 3 and PercentNegativePattern 0 to 11).
type PercentLayout =
    {
        Symbol: string
        GroupSeparator: string
        Sizes: int list
        PositivePattern: int
        NegativePattern: int
    }

/// How .NET's "N" format writes the digits before the decimal point and a negative value (NumberFormatInfo's
/// NumberGroupSeparator, NumberGroupSizes and NumberNegativePattern: 0 "(n)", 1 "-n", 2 "- n", 3 "n-", 4 "n -").
type NumberGrouping =
    {
        Separator: string
        Sizes: int list
        NegativePattern: int
    }

/// Strongly-typed built-in scalar functions for intermediate representation
[<RequireQualifiedAccess>]
type ScalarFunction =
    // --- Math / Numeric ---
    | Abs
    | Round of mode: RoundMode
    | Floor
    | Ceil
    | Truncate
    | Sign
    | Sqrt
    | Cbrt
    | Exp
    | Log
    | Pow
    | Sin
    | Cos
    | Tan
    | Asin
    | Acos
    | Atan
    | Atan2
    | Sinh
    | Cosh
    | Tanh
    | Clamp

    // --- String ---
    // A pattern argument of Replace, ReplaceAll, StrContains, StrSplit, StrExtract, StrExtractGroups, StrExtractAll and
    // StrCountMatches that is not literal is a .NET regular expression, its RegexOptions written inline as `(?imsx:...)`:
    // a backend runs it natively only where its own engine reads it alike (IBackendCapabilities.IsRegexPatternSupported).
    | ToUpper
    | ToLower
    /// `[text]`: .NET's TextInfo.ToTitleCase of it, of the invariant culture: the first letter of each word a capital, the others small; a word
    /// all in capitals stays as it is. Null for null.
    | ToTitlecase
    | LenChars
    | LenBytes
    | Reverse
    | Slice
    | SplitExact
    | Replace
    | ReplaceAll
    | Strip
    | StripStart
    | StripEnd
    /// Fills the `{}` holes of a format literal with its arguments, as String.Format / String.Concat: a null
    /// argument formats as the empty string.
    | FormatString
    /// Concatenates its items (after a separator literal), as String.Concat / String.Join over values: a null
    /// item contributes the empty string, never a null result.
    | ConcatString
    | PadStart
    | PadEnd
    /// The text in a normalization form of Unicode's (UAX #15), as String.Normalize gives it; null where it is.
    | Normalize of form: System.Text.NormalizationForm
    /// Whether the text is in the form already: the text is equal to itself normalized. A Boolean, null where the text is.
    | IsNormalized of form: System.Text.NormalizationForm
    /// `[text]`: without its accents: decomposed (NFD), its marks left out, and composed again. Needs no ICU. Null for null.
    | StripAccents
    | StrContains
    | StartsWith
    | EndsWith
    | StrFind
    /// The place of the first occurrence of the second argument (a text) in the first, counted in characters (code
    /// points) from 1: 0 where it has none, 1 for the empty text; null where either is null. An Int64.
    | StrPosition
    /// `[text; replacement; start]`, or with a count behind them (Int64 both): the characters from `start` (from 1) on, as many as the count says (below 0, or without
    /// one: as many as the replacement has), changed to the replacement. Null where one of them is.
    | Overlay
    /// `[text]`: how many characters as a reader sees them (grapheme clusters) it has, an Int64. Null for null.
    | GraphemeCount
    /// `[text; start; count]`: Slice of a text, counted in grapheme clusters.
    | GraphemeSlice
    /// `[path]`: a part of a path, whose names one of the characters `separators` (one or two of ASCII) separates; the empty text where it has none such. Null for null.
    | PathPart of part: PathPart * separators: string
    /// `[path]`: its names as a list, before them the separator where it starts with one. Null for null.
    | PathNames of separators: string
    /// `[path; ...]`: the paths joined by '/', `.` and `..` worked out; null where they do not go together, and where one is null.
    | PathJoin
    /// The n-th (the third argument, counted from 1, below 0 from the last) of the parts of the first argument that the second (a separator)
    /// lies between, the characters where that is empty: the empty text where it has fewer parts, and for n = 0; null where one of them is.
    | SplitPart
    /// `[text; separator; n]`, the last two each row's own (n an integer): the text up to the end of the n-th of the parts the separator lies between, or
    /// with n below 0 from the start of the n-th from the last on; the whole text where it has fewer, the empty one for n = 0 and for an empty
    /// separator (MySQL's substring_index). Null where one of them is.
    | SubstringIndex
    /// `[text; count]`: the text so many times (an Int64) one behind another, the empty one for 0 and below; null where either is.
    | StrRepeat
    /// `[text; from; to]`, `from` and `to` texts that are the same for every row: each character that is one of `from` as the one at the same place of
    /// `to`, or left out where that has fewer (SQL's translate). Null for null.
    | StrTranslate
    /// `[text]`: the first character (code point) of a text as its number, an Int32; null for the empty text and for null.
    | CodePoint
    /// `[code]` over Int64: the character with that number as a text; null where Unicode has none (below 0, a surrogate, above 10FFFF) and for null.
    | TextOfCodePoint
    | StrSplit
    | StrSplitN
    | StrExtract
    | StrExtractGroups
    /// `[text; pattern]`, or with a group's number behind them (an Int32): every match as a list, or what the group captured of each, null
    /// where it took no part.
    | StrExtractAll
    | StrCountMatches
    /// `[text]`: Regex.Escape of it.
    | RegexEscape
    | Head
    | Tail
    /// `[bytes]` over binaries: their hexadecimal digits in lower case. Null for null. (A text's bytes are its Cast to a binary, in UTF-8.)
    | HexEncode
    /// `[value]`: of a binary its digits to the base 2, eight a byte; of an integer those of its two's complement without zeros before them. Null for null.
    | BinaryEncode
    /// `[number; radix; length]` over Int64: the digits (0 to 9, A to Z) of a number from 0 on to a base from 2 to 36, with zeros before them up to a length from 0 to 64;
    /// null for values outside of these, and where one is null.
    | NumberInBase
    /// `[x; least; greatest; width]` over Float64: a bar of blocks (█, its last an eighth part of one or more) as much of a width of 1 to 1000 characters as x is of the way, with
    /// spaces behind it up to the width; null for another width, and where one is null.
    | BarText
    /// `[text]`: the bytes its hexadecimal digits of either case say; null where it is none such, and for null.
    | HexDecode
    /// `[text]`: the bytes its binary digits say, the first of fewer bits where they are no multiple of eight; null where one is no 0 or 1, and for null.
    | BinaryDecode
    /// `[text]`: percent-encoded (RFC 3986), all but letters and digits of ASCII and -_.~ . Null for null.
    | UrlEncode
    /// `[text]`: the text it encodes so; null where its bytes are no UTF-8, and for null.
    | UrlDecode
    /// `[count]` over Int64: a count of bytes as people read it, in powers of 1024 (15.6 KiB). Null for null.
    | ByteSizeText
    /// `[text]`: the bytes it says (16 KiB, 1.5 GB), a UInt64; null where it says none, and for null.
    | ParsedByteSize
    /// `[bytes]` over binaries: eight of them from `from` on as a UInt64, the lowest first; null where there are fewer, and for null.
    | NumberOfBytes of from: int
    /// `[bytes]` over binaries: their Base64. Null for null.
    | Base64Encode
    /// `[text]`: the bytes it says in Base64; null where it is none, and for null.
    | Base64Decode
    /// `[bytes]` over binaries: their digest, a binary. Null for null.
    | Digest of algorithm: DigestAlgorithm
    /// `[a; b]` over texts: their Levenshtein distance, in characters (code points) put in, left out or changed: an Int64. Null where either is null.
    | EditDistance
    /// `[a; b]` over texts: how far they are from each other or how alike, as `measure` says. Over Jaro and JaroWinkler a third argument may follow (a Float64): what is less gives 0. Null where one of them is.
    | TextSimilarity of measure: TextMeasure
    /// `[a; b; ...]` over values without items (lists, maps, structs): a UInt64 made of them all, in their order. The same for equal values from run to run;
    /// integers of any width are hashed alike, a null has a hash of its own: never null.
    | HashValues
    | StrToInteger of targetType: LogicalType
    | StrToDecimal
    /// `[text]`, or `[text; base]` (an integer) for TextReading.Digits: the value of the return type (an integer, a Float32, a Float64, a
    /// date, a time of day, a date-time without a zone or in UTC, a duration, a Guid's bytes) .NET's own method reads of it; null where that throws, where the value is beyond what
    /// the type holds, and for null. Of the managed engine's plans alone.
    | ParsedText of reading: TextReading
    /// `[text; guard]`: the decimal .NET's decimal.Parse(text, styles, culture) reads, as the function's decimal type; null where that throws, for null, and on every
    /// row whose guard is not true. On a guarded row a number .NET reads and the type does not hold (more places, or digits before them) fails the query with
    /// `QueryErrorKind.Overflow`. See SEMANTICS.md, Guards. It has an effect, as AssertCount. Of the managed engine's plans alone.
    | ParsedDecimal of styles: System.Globalization.NumberStyles * culture: string

    // --- Temporal ---
    | DtYear
    | DtMonth
    | DtDay
    | DtOrdinalDay
    | DtWeekday
    | DtHour
    | DtMinute
    | DtSecond
    | DtMillisecond
    | DtMicrosecond
    | DtNanosecond
    | DtDate
    | DtTime
    | DtTotalDays
    | DtTotalHours
    | DtTotalMinutes
    | DtTotalSeconds
    | DtTotalMilliseconds
    | DtTotalMicroseconds
    | DtTotalNanoseconds
    /// The format argument is a .NET date and time format string.
    | StrToDatetime
    /// The format argument is a .NET date and time format string.
    | StrToDate
    /// The format argument is a .NET date and time format string.
    | StrToTime
    /// `[text]` read as the return type (a date, a timestamp or a time of day) by the ISO 8601 forms of that type, after
    /// trimming it; null where it is none of them: what a non-strict Cast of text to a temporal type means
    /// (SEMANTICS.md, Casts). A backend with no such reader parses the forms one by one (TextShapes.isoTextAs).
    | StrIsoTemporal
    /// `[time]` over date-times without a zone: its text by a format of strftime (chrono's specifiers), with English names.
    | StrFTime of format: string
    /// `[text]`: the date-time it says by a format of strptime (the specifiers of Sazanami's TimeReader), in microseconds; null where it says none and for null.
    | StrPTime of format: string
    /// `[year; month; day]` (integers): the date, null where a part is null or .NET's constructor would throw.
    | DtFromParts
    | DtIsLeapYear
    /// The format argument is a .NET date and time format string.
    | DtToString
    /// `[value]` over dates, times and date-times: its text by the .NET custom format `format` under the culture named
    /// `culture` (`""` the invariant one), as `value.ToString(format, CultureInfo.GetCultureInfo(culture))`. Emitted
    /// where the backend writes it natively (IBackendCapabilities.IsDateTextSupported).
    | DtToText of format: string * culture: string
    /// `[value]` over floating values (Float32 or Float64): .NET's ToString() of it, the shortest digits that round-trip
    /// laid out as .NET does (`1E+17`, `1E-05`, `-0`), with these symbols.
    | FloatToText of symbols: NumberTextSymbols
    /// `[value]` over Float32, Float64 or Decimal values: .NET's ToString("F<digits>") (`grouping` None) or ("N<digits>"),
    /// with these symbols. A floating value is its exact binary value rounded to the digits, ties to even, its sign the sign
    /// bit's (-0.001 is "-0.00"); a decimal is written at its scale, rounded by the caller. Null for null.
    | FixedText of digits: int * symbols: NumberTextSymbols * grouping: NumberGrouping option
    /// `[value]` over floating values (Float32 or Float64): .NET's ToString("E<precision>") (`letter` 'E' or 'e': one
    /// digit, `precision` after the separator, an exponent of three digits at least) or ("G<precision>") ('G' or 'g':
    /// `precision` significant digits without trailing zeros, scientific where the exponent is below -4 or not below
    /// the precision; 0 the shortest round-trip form), with these symbols. The digits are the exact binary value's, ties to
    /// even; the sign is the sign bit's. Null for null.
    | FloatScientific of letter: char * precision: int * symbols: NumberTextSymbols
    /// `[value]` over Float32, Float64 or Decimal values: .NET's ToString("P<digits>") with these symbols (the decimal
    /// separator the percent one) and layout. A floating value is its exact binary value times 100 rounded to the digits,
    /// ties to even, its sign the sign bit's; a decimal is the percentage itself, rounded by the caller, at its scale.
    /// Null for null.
    | PercentText of digits: int * symbols: NumberTextSymbols * layout: PercentLayout
    /// `[value]` over numbers: .NET's ToString(custom format) by `pattern`, with these symbols and group separator and
    /// sizes. A double is its value rounded to 15 significant digits and a float to 7 (ties to even), a decimal or an
    /// integer exact; then rounded half away from zero at the section's fraction digits. The sign and the section follow
    /// .NET (see native_shim's dotnet_custom_number.rs). Null for null.
    | CustomNumberText of pattern: NumberPattern * symbols: NumberTextSymbols * grouping: NumberGrouping
    /// `[value]` over a text, an integer, a Float32, a Float64 or a Decimal: its text by a format as SQL's format() and printf() take them. A floating
    /// number's digits are its exact binary value's, ties to even; a decimal is rounded half away from zero and is never -0. Null for null.
    | FormattedText of format: ValueFormat
    /// The offset argument is a TimeSpan literal.
    | DtOffsetBy
    /// A date or time moved by whole calendar months (the second argument, an Int32 literal), its day kept unless the
    /// month is shorter, then the month's last day (January 31 plus one month is February 28 or 29).
    | DtOffsetMonths
    /// `[value]` over date-times with a time zone (instants): the wall-clock date-time of the instant in the time zone
    /// `zone` (an IANA name, or `UTC`), as a date-time without a zone. Null stays null.
    | DtInZone of zone: string
    /// `[value]` over date-times without a time zone: the instant (in UTC, microseconds) at which the clocks of `zone` show it. One they show
    /// twice is the later instant, the one in standard time; one they skip is as many hours behind the offset before the gap. Null stays null.
    | DtFromZone of zone: string
    /// `[]`: the instant a run of the query begins, one for all of its rows (in UTC, microseconds): written into the plan by ClockReads as it is run.
    | Now

    // --- Null & Conditional ---
    | FillNull
    | Coalesce

    // --- Struct & List ---
    | StructFieldByIndex
    | StructFieldByName
    | AsStruct
    | ListGet
    /// The value of a key in a map: null when the map lacks it (or is null); a key repeated: its first entry.
    | MapGet
    /// Whether a map holds a key (null for a null map; a null key is never held).
    | MapContainsKey
    /// The number of entries of a map (UInt32).
    | MapLen
    /// The keys of a map as a list, in entry order.
    | MapKeys
    /// The values of a map as a list, in entry order.
    | MapValues
    /// A map of the entries given as arguments (key, value, key, value, ..., guard): a key repeated keeps its first
    /// position and its last value; a null key fails where the guard is true, and where it is not the map is null.
    | MapOf
    /// `[entries; guard]`: a map of a list of structs of two fields, each a key and its value; a key that comes again keeps its first
    /// position and its last value. Null for a null list and where the guard is not true. An entry that is null, or whose key is,
    /// fails the query where the guard is true.
    | MapOfEntries
    /// A list of the arguments, each row's (`new[] { x.A, x.B }`, F#'s `[ x.A; x.B ]`), as the function's list type: an
    /// argument that is a literal is the same in every row, a null one a null element. No argument is a list (an engine
    /// would concatenate it).
    | ListOf
    /// Whether a list holds an item; `nullsEqual` decides whether a null item matches a null element.
    | ListContains of nullsEqual: bool
    | ListLen
    /// Whether a value is in a list value; `nullsEqual` decides whether a null value matches a null element.
    | IsIn of nullsEqual: bool
    | ListSum
    | ListMean
    | ListMin
    | ListMax
    /// Joins a list of strings with a separator, one of the row or a literal (null where it is). As String.Join, a null element contributes the empty string; with
    /// `skipNulls` (SQL's array_to_string and string_agg) it is left out, with its separator.
    | ListJoin of skipNulls: bool
    | ListHead
    | ListTail
    | ListSlice
    | ListUnique
    /// `[list; keys]`, the keys a list as long, a key for each item: the items whose key no item before has, in their order, keys equal as `ListUnique`'s
    /// items are (LINQ's DistinctBy). Null for a null list.
    | ListUniqueBy
    /// `[list; keys]`, as `ListUniqueBy`: the items of equal keys together, a list for each key, in the order of its first item, the items of each in the
    /// order they had (LINQ's GroupBy). A list of lists; null for a null list.
    | ListGroupBy
    | ListReverse
    | ListSort
    | ListIntersection
    | ListUnion
    | ListDifference
    /// `[first; second]`, lists of items of one type: the items of the first and behind them those of the second, every
    /// one (SQL's `a || b` of lists, list_concat). Null where either list is null.
    | ListConcat
    /// Lists side by side, each argument named by its alias: a list of structs of their first items, of their second ones and so on, as long as the
    /// longest of them (null items for what a list lacks), with `shortest` as the shortest. A null list is one without items beside another; null where every one is.
    | ListZip of shortest: bool
    /// The item of a list that comes most often, equal as values inside a value are, null items passed over; of several that
    /// come as often the least, or with `greatest` the greatest. Null without an item, and for a null list.
    | ListMode of greatest: bool
    /// The numbers of a list's items, from 1 (Int64): `[1, 2, 3]` of a list of three. Null for a null list.
    | ListNumbers
    /// `[count]` over Int64: the whole numbers from 0 up to the count, without it (Int64), as a list: `[0, 1, 2]` of 3, none of 0. Null for a null.
    /// A list has room for so many; an Explode of it needs none.
    | ListIndices
    /// `[least; greatest; bins]`, two Int64 or two Float64 and an Int64: the upper ends of so many bins of one width between the two, in order, as a list; with `isNice`
    /// of a width that is 1, 2 or 5 times a power of ten, by which there are more bins or fewer. Null where greatest is below least or one is not finite, for bins outside of 1 to
    /// 1,000,000, and where one is null.
    | EquiWidthBins of isNice: bool
    /// The items of a list's lists, one behind another, as one list: one level alone. A null list in it has no items; null for a null list.
    | ListFlatten
    /// `[list; item]`: the number, from 1 (Int64), of the first item equal to the value, as `ListContains` compares and a null
    /// equal to a null item; null where the list has none, and for a null list.
    | ListPosition
    /// `[list; numbers]`, the numbers a list of Int64: the items of the first that these numbers name, counted from 1 as `ListPosition` has them, in the order
    /// of the numbers, one as often as it is named. A number that names no item (or is null) gives a null item. Null where either list is.
    | ListSelect
    /// `[first; second; guard]` over two lists of Float32 or two of Float64 items, the vectors: what the metric says of
    /// them, of the items' type. Null where either is null, and on every row whose guard is not true (false or null). On a
    /// guarded row two vectors of different lengths, or one with a null item, fail the query with
    /// `QueryErrorKind.InvalidOperation`. See SEMANTICS.md, Vectors and Guards. It has an effect, as AssertCount.
    | VectorDistance of metric: VectorMetric
    | ListAny
    | ListAll
    /// The elements of a list (the first argument) a condition of each (the second, read as `Column ""`) holds for.
    | ListFilter
    | ListEval
    /// `[struct of a list and a state; body]`: the state a list's items lead to, one after another. The body is worked out for each item, of a struct (read as `Column ""`) of the item, the state
    /// and the item's number from 1 (`ScalarExprOps.FoldItem`, `FoldState`, `FoldNumber`), and is the next state, of the first one's type. The state in the first argument (`FoldState` beside `FoldItems`)
    /// is what a list without items gives; without one the first item is the first state, and a list without items gives null. Null for a null list.
    | ListFold

    // --- JSON ---
    | StrJsonPathMatch
    | StructJsonEncode
    | StrJsonDecode of targetType: JsonDataType
    /// `[text; guard]`: `reading` of the value at `path` (Sazanami's JsonPath: `$.a[0]`) in a text that is JSON: null for null and where the path leads to nothing. A text that is
    /// no JSON fails the query where `guard` is true (RaisingGuards); elsewhere there is null.
    | JsonRead of reading: JsonReading * path: string
    /// `[text; guard]`: the values a path with wildcards (`$.a[*].b`: every item, `$.*`: every member) leads to in a text that is JSON, as `reading` (Json or Text) tells of
    /// each: a list of texts, an empty one where it leads to nothing. Null for null; a text that is no JSON fails as JsonRead's does.
    | JsonReadAll of reading: JsonReading * path: string
    /// `[text]`: whether it is JSON, as strictly as RFC 8259 has it. Null for null.
    | JsonValid
    /// `[value; ...]`: the JSON text of values of any type, one `writing` for each; instants as the clocks of `zone` show them. Null for one value that is null, never for an array or an object of some.
    | JsonMade of making: JsonMaking * writings: JsonWriting list * zone: string
    /// `[text; guard]` or `[text; other; guard]`: what `change` makes of a text that is JSON, without blanks (but for Pretty): a text. Null where one of them is, but for the first of a
    /// merge or a difference: the other is what is made then. Null where nothing is left. A text that is no JSON fails as JsonRead's does.
    | JsonChanged of change: JsonChange
    /// `[text; guard]`: what the value at `path` in a text that is JSON holds, or with `isTree` itself and all in it, a list of structs: key, value, type, atom, id, parent, fullkey and path
    /// (SEMANTICS.md, JSON). Empty where there is no value, null for null; a text that is no JSON fails as JsonRead's does.
    | JsonEntries of path: string * isTree: bool

    // --- Window & Series ---
    | Shift
    /// The value of the n-th row before this one (after it for a negative n) whose value is not null, in the order of
    /// the window it stands in; null where there are fewer. The arguments are the value and n, a literal; 0 is the row's
    /// own value. SQL's lag and lead with IGNORE NULLS.
    | ShiftNonNull
    | Diff of nullBehavior: NullBehavior
    /// The rank of a value among those of the rows (arguments: the value, and whether the greatest is first), null for a
    /// null, which does not count. Without arguments, the rank of the row in the order of the window it stands in, whose
    /// nulls rank where the order puts them: SQL's rank, dense_rank and row_number.
    | Rank of method: RankMethod * seed: uint64 option
    /// An aggregate (the first argument) over a frame of rows by an index (the second, an Int64 column ascending in
    /// the window's order): for each row, the aggregate over the rows of its partition whose index lies in
    /// (index + offset, index + offset + length]. SQL's bounded window frames (ROWS: the row number; RANGE: the
    /// order key).
    | RollingWindow of offset: int64 * length: int64
    | PctChange
    | Interpolate of method: InterpolationMethod
    | InterpolateBy
    | CumSum
    | CumMin
    | CumMax
    | CumProd
    | CumCount
    /// The last non-null value at or before each row, in the input's order (in a window, its partition in the
    /// window's order); null before the first. With a cumulative function under it, a running aggregate that skips
    /// nulls, as SQL's (the engine's cumulative functions are null where their input is).
    | ForwardFill

    // --- Bitwise ---
    /// `[value; count]`: an integer's bits moved to the left by an Int32, those past its width lost (.NET's `<<`); a count outside of 0
    /// to the type's width less one is taken modulo the width.
    | BitLeftShift
    /// As BitLeftShift, to the right: a negative value keeps its sign (`>>`).
    | BitRightShift
    | BitwiseCountOnes
    | BitwiseLeadingZeros
    | BitwiseTrailingZeros

    // --- Group / Sequence Expression Modifiers ---
    | Implode
    | NUnique
    | Unique
    /// Whether a value is the first of its equals among the rows (null equals null).
    | IsFirstDistinct
    /// The rows of a column in reverse order.
    | ReverseRows
    /// The elements of each row's list as rows, in order; a null or empty list gives none.
    | ListElements
    /// The rows of a column in a random order, another one each time the plan runs.
    | ShuffleRows
    | MinBy
    | MaxBy
    | Filter
    | Quantile of method: QuantileMethod
    | SeriesGet
    /// Maps each value listed in `oldValues` to the value at the same position of `newValues`. A value not
    /// listed takes the optional second argument, or is an error without one.
    | ReplaceStrict of oldValues: LiteralValue list * newValues: LiteralValue list
    /// `[value]` over floating values: an integer whose order is .NET's order of them (Comparer<T>.Default): NaN
    /// before every number, -0.0 equal to 0.0; null for null. A sort by it is a .NET sort by the value.
    | FloatOrderKey
    /// `[value]` over Guids: bytes whose order is .NET's order of them (Guid.CompareTo), where their own bytes, the first
    /// eight of which .NET stores group by group from the last, have another. Its own inverse: the key of a key is the
    /// Guid. Null for null.
    | GuidOrderKey
    /// `[value]` over Guids: .NET's text of each, `value.ToString(format)`, `format` one of 'D', 'N', 'B', 'P' (hex digits in
    /// lower case). Null for null.
    | GuidText of format: char
    /// `[value]` over Guids as .NET keeps them: each as a UUID, its bytes big end first (`LogicalTypes.Uuid`). Null for null.
    | UuidOfGuid
    /// `[value]` over UUIDs: each as a column of Guids holds it. Null for null.
    | GuidOfUuid
    /// `[]`: a random UUID (version 4) for each row, another one at each evaluation. `place` tells the calls written in a query apart, which are
    /// not one value.
    | RandomUuid of place: int64
    /// `[]`: a UUID of version 7 for each row, greater than all made before it; `place` as RandomUuid's.
    | AscendingUuid of place: int64
    /// `[uuid]`: its version, a UInt32 of 0 to 15. Null for null.
    | UuidVersion
    /// `[uuid]`: the instant one of version 7 was made at; null for another version, beyond the year 9999, and for null.
    | UuidTime
    /// `[]`: a random Float64 from 0 to 1, without 1, for each row, another one at each evaluation; `place` as RandomUuid's.
    | RandomNumber of place: int64
    /// `[value]` over .NET chars (stored as text of one character): the UTF-16 code of each, an Int32. Null for null.
    | CharCode
    /// `[code]` over integers from 0 to 65535: the char of each, as text (a surrogate alone is U+FFFD, as .NET writes it to
    /// a column). Null for null and outside that range.
    | CharOfCode
    /// `[value]` over integers: .NET's ToString("X") (upper) or ("x"): the hexadecimal digits without leading zeros, a
    /// negative value as its two's complement in its type's width (-1 of an Int32 is FFFFFFFF). Null for null.
    | IntegerHex of upper: bool
    /// `[a; b]` over texts: String.CompareOrdinal(a, b), an Int32 (UTF-16 units; null before any text, as in .NET).
    | CompareOrdinal
    /// `[value]` over texts: each character as .NET's OrdinalIgnoreCase compares it (its invariant upper case, U+017F
    /// kept): texts equal ignoring case fold alike, and one starts, ends or holds another where their folds do. A fold
    /// keeps the text's length. Null for null.
    | FoldOrdinal
    /// `[a; b]` over texts: String.Compare(a, b, OrdinalIgnoreCase), an Int32 (.NET 11's value; null before any text).
    | CompareOrdinalIgnoreCase
    /// `[a; b]` of one type: the greater of the two values of a row, or the lesser; of nulls, NaN and the two zeros as the rule
    /// says (SEMANTICS.md, The greater of two values). .NET's rule over floating values has the floating type as its result type.
    | Extremum of greatest: bool * rule: ExtremumRule
    /// `[value]` over floating values: whether the sign bit is set (double.IsNegative: -0.0 too). Null for null.
    | SignBit
    /// `[value]` over doubles: Math.Log10, Log2, Asinh, Acosh, Atanh, as .NET computes them (the C runtime's).
    | Log10
    | Log2
    | Asinh
    | Acosh
    | Atanh
    /// `[x]` over floating values: the gamma function; infinity of its sign for a zero, NaN for a negative whole number.
    | Gamma
    /// `[x]` over floating values: the natural logarithm of the magnitude of Gamma; infinity for 0 and a negative whole number.
    | LogGamma
    /// `[x]` over floating values: the nearest even whole number that is no nearer to zero (SQL's even).
    | EvenFromZero
    /// `[x; y]` of one floating type: what is left of x by the multiple of y at or below it, of y's sign (SQL's fmod); 0.0 where nothing is, NaN by 0.
    | FloorRemainder
    /// `[x; y]` of one floating type: the value next to x on the way to y (C's nextafter); NaN beside NaN.
    | NextAfter
    /// `[a; b]` over Int64: the greatest number that divides both, 0 of two zeros, and the least above 0 that both divide, 0 where one is 0; null where Int64 does not
    /// hold it. Pure.
    | GreatestCommonDivisor
    | LeastCommonMultiple
    /// `[n]` over Int64: n!, and `[n; k]` in how many ways k of n things are chosen (0 where k is above n): exact, a DECIMAL(38, 0); null below 0 and where that does not hold it. Pure.
    | Factorial
    | Combinations
    /// `[x; y]` over doubles: Math.IEEERemainder(x, y), as .NET computes it.
    | IEEERemainder
    /// `[x; n]`, a double and an Int32: Math.ScaleB(x, n), x × 2^n rounded once.
    | ScaleB
    /// `[a; b; c]` over doubles: Math.FusedMultiplyAdd(a, b, c), a × b + c rounded once.
    | FusedMultiplyAdd
    /// `[x]` over doubles: Math.ILogB(x), an Int32 (int.MinValue for zero, int.MaxValue for NaN and the infinities).
    | ILogB
    /// `[value; guard]`: the value when it is null or one of `values`; otherwise the query fails with `message`, its
    /// first "{}" replaced by the value. Null on every row whose guard is not true (false or null), which never fails;
    /// see SEMANTICS.md, Guards. It has an effect, as AssertCount.
    | RequireListed of values: LiteralValue list * message: string
    /// `[value; shown; ...; guard]`: the value. A row whose guard is true, whose value is null and where none of `shown` is fails the query with
    /// `QueryErrorKind.InvalidOperation` and the message, each "{}" in it the next one of `shown` (texts and integers): there is no value for them. A row whose
    /// guard is not true gives null and never fails; see SEMANTICS.md, Guards. It has an effect, as AssertCount.
    | RequirePresent of message: string
    /// `[count; value; guard]`: the value when the count lies in the check's range; otherwise the query fails with
    /// the check's error. A row whose guard is not true (false or null) is not checked: the language around never reads
    /// the value there; see SEMANTICS.md, Guards. It has an effect, so it must be evaluated wherever its value is used, never folded
    /// or reordered past the computation of its count.
    | AssertCount of check: CountCheck
    /// `[value; guard]` over integers, decimals or floating values (both truncated toward zero): the value as the
    /// function's integer type, its result type; the query fails with `QueryErrorKind.Overflow` when a value leaves that
    /// type's range on a row where the guard is true (.NET's checked conversion; over an exact wide sum, a checked sum
    /// per group). Null stays null, and so does every row whose guard is not true (false or null), which never fails.
    /// The guard is a Boolean in the value's context (literal true over aggregates); see SEMANTICS.md, Guards. It has
    /// an effect, as AssertCount.
    | CheckedNarrow
    /// `[dividend; divisor; guard]`, ANSI SQL's division: the operands have one numeric type (Divide: floating values or
    /// decimals; IntegerDivide: integers; Remainder: any), the result has the function's type (the operands' type,
    /// except a decimal Divide, whose result type the frontend chooses). Null when an operand is null, and on every
    /// row whose guard is not true (false or null). On a guarded row with a non-null dividend, a zero divisor (0, -0.0)
    /// fails the query with `QueryErrorKind.DivideByZero`, and a quotient beyond the result type (MinValue div -1, a
    /// decimal beyond its precision) with `QueryErrorKind.Overflow`; MinValue % -1 is 0. The guard is a Boolean in
    /// the operands' context; see SEMANTICS.md, Guards. It has an effect, as AssertCount.
    | CheckedDivide of kind: DivisionKind
    /// `[first; stop; step; guard]` over Int64: how many of the numbers `first`, `first + step`, ... come before `stop`, or with
    /// `includesStop` up to it (Int64): none where the step leads away from it. Null where one of them is, and on every row whose guard is not
    /// true (false or null). On a guarded row a step of 0 fails the query with `QueryErrorKind.InvalidOperation`, and more numbers than
    /// Int64 counts with `QueryErrorKind.Overflow`. See SEMANTICS.md, Guards. It has an effect, as AssertCount.
    | SeriesCount of includesStop: bool
    /// `[value; guard]` over decimals: the value as the function's decimal type, rounded half away from
    /// zero at its scale (ANSI SQL's CAST to DECIMAL); the query fails with `QueryErrorKind.Overflow` where the result
    /// leaves the type's precision on a row where the guard is true. Null stays null, and so does every row whose guard
    /// is not true (false or null), which never fails. See SEMANTICS.md, Guards. It has an effect, as AssertCount.
    | CheckedRescale
    /// `[value]` over decimals or floating values: the value as the function's decimal type, rounded once (of a floating value the
    /// exact binary value), half away from zero, or null where it leaves the type's precision (or is NaN): SQL's TRY_CAST to DECIMAL. Pure.
    | RescaleOrNull
    /// `[value; guard]`: the value as the function's type, as a strict Cast converts it, failing the query with
    /// `QueryErrorKind.InvalidCast` on a guarded row whose value does not convert (text that is no number or date, a
    /// value beyond the target's range). Null stays null, and so does every row whose guard is not true. A frontend
    /// emits it for a conversion that may fail, and a strict Cast only where it cannot. See SEMANTICS.md, Casts and
    /// Guards. It has an effect, as AssertCount.
    | CheckedCast
    /// `[value]` over integers, decimals or floating values (both truncated toward zero): the value as the function's
    /// integer type, its result type, or null when it leaves that type's range (or is NaN). A row conversion that
    /// .NET checks (checked((int)x), (int)decimal, Convert.ToInt32): an engine evaluates both sides of `&&` and `?:`
    /// and merges filters, so a conversion that failed would fail rows a guard excludes; a null in a non-nullable
    /// result still fails materialization. Pure.
    | NarrowOrNull
    /// `[value]` over decimals: the value as the function's floating type (Float32 or Float64), correctly rounded
    /// once to it, as .NET 11's (float)decimal and (double)decimal. Null stays null.
    | DecimalToFloating
    /// `[left; right]` over decimals: .NET's product of System.Decimal values, which keeps the places of both operands
    /// (to 18). Translators emit it; EnumResolution, which knows the operands' scales, makes it a product the engine
    /// computes at that scale (an engine keeps the larger of the two). Null stays null. Pure.
    | DecimalProduct
    /// `[dividend; divisor]` over decimals: .NET's quotient of System.Decimal values, to 18 places where the dividend's
    /// integer digits leave room for them. EnumResolution widens the dividend to that scale (an engine keeps the larger
    /// of the operands' scales). A zero divisor is the translator's: null. Pure.
    | DecimalQuotient
    /// `[value]` over floating values: .NET 11's (decimal)value (the exact binary value, rounded half to even where
    /// System.Decimal's 28-29 significant digits end) as the function's decimal type, rounded half to even at its
    /// scale; null on NaN, an infinity or a value beyond its precision, where .NET throws (see NarrowOrNull). Null
    /// stays null. Pure.
    | FloatingToDecimal
    /// `[value; guard]`: as FloatingToDecimal, null on every row whose guard is not true; on a guarded row a value .NET has a decimal for and the function's type does
    /// not hold (1e25) fails the query with `QueryErrorKind.Overflow`. See SEMANTICS.md, Guards. It has an effect, as AssertCount. Of the managed engine's plans alone.
    | CheckedFloatingToDecimal

    // --- Custom / Extension Function ---
    | Custom of name: string

    member this.Name: string =
        match this with
        | ScalarFunction.Abs -> "abs"
        | ScalarFunction.Round _ -> "round"
        | ScalarFunction.Floor -> "floor"
        | ScalarFunction.Ceil -> "ceil"
        | ScalarFunction.Truncate -> "truncate"
        | ScalarFunction.Sign -> "sign"
        | ScalarFunction.Sqrt -> "sqrt"
        | ScalarFunction.Cbrt -> "cbrt"
        | ScalarFunction.Exp -> "exp"
        | ScalarFunction.Log -> "log"
        | ScalarFunction.Pow -> "pow"
        | ScalarFunction.Sin -> "sin"
        | ScalarFunction.Cos -> "cos"
        | ScalarFunction.Tan -> "tan"
        | ScalarFunction.Asin -> "asin"
        | ScalarFunction.Acos -> "acos"
        | ScalarFunction.Atan -> "atan"
        | ScalarFunction.Atan2 -> "atan2"
        | ScalarFunction.Sinh -> "sinh"
        | ScalarFunction.Cosh -> "cosh"
        | ScalarFunction.Tanh -> "tanh"
        | ScalarFunction.Clamp -> "clamp"
        | ScalarFunction.ToUpper -> "to_upper"
        | ScalarFunction.ToLower -> "to_lower"
        | ScalarFunction.ToTitlecase -> "to_titlecase"
        | ScalarFunction.LenChars -> "len_chars"
        | ScalarFunction.LenBytes -> "len_bytes"
        | ScalarFunction.Reverse -> "reverse"
        | ScalarFunction.Slice -> "slice"
        | ScalarFunction.SplitExact -> "split_exact"
        | ScalarFunction.Replace -> "replace"
        | ScalarFunction.ReplaceAll -> "replace_all"
        | ScalarFunction.Strip -> "strip"
        | ScalarFunction.StripStart -> "strip_start"
        | ScalarFunction.StripEnd -> "strip_end"
        | ScalarFunction.FormatString -> "format_string"
        | ScalarFunction.ConcatString -> "concat_str"
        | ScalarFunction.PadStart -> "pad_start"
        | ScalarFunction.PadEnd -> "pad_end"
        | ScalarFunction.Normalize _ -> "normalize"
        | ScalarFunction.IsNormalized _ -> "is_normalized"
        | ScalarFunction.StripAccents -> "strip_accents"
        | ScalarFunction.StrContains -> "str_contains"
        | ScalarFunction.StartsWith -> "starts_with"
        | ScalarFunction.EndsWith -> "ends_with"
        | ScalarFunction.StrFind -> "str_find"
        | ScalarFunction.StrPosition -> "str_position"
        | ScalarFunction.Overlay -> "overlay"
        | ScalarFunction.GraphemeCount -> "grapheme_count"
        | ScalarFunction.GraphemeSlice -> "grapheme_slice"
        | ScalarFunction.PathPart _ -> "path_part"
        | ScalarFunction.PathNames _ -> "path_names"
        | ScalarFunction.PathJoin -> "path_join"
        | ScalarFunction.SplitPart -> "split_part"
        | ScalarFunction.SubstringIndex -> "substring_index"
        | ScalarFunction.StrRepeat -> "str_repeat"
        | ScalarFunction.StrTranslate -> "str_translate"
        | ScalarFunction.CodePoint -> "code_point"
        | ScalarFunction.TextOfCodePoint -> "text_of_code_point"
        | ScalarFunction.StrSplit -> "str_split"
        | ScalarFunction.StrSplitN -> "str_split_n"
        | ScalarFunction.StrExtract -> "str_extract"
        | ScalarFunction.StrExtractGroups -> "str_extract_groups"
        | ScalarFunction.StrExtractAll -> "str_extract_all"
        | ScalarFunction.StrCountMatches -> "str_count_matches"
        | ScalarFunction.RegexEscape -> "regex_escape"
        | ScalarFunction.Head -> "head"
        | ScalarFunction.Tail -> "tail"
        | ScalarFunction.HexEncode -> "hex_encode"
        | ScalarFunction.BinaryEncode -> "binary_encode"
        | ScalarFunction.NumberInBase -> "number_in_base"
        | ScalarFunction.BarText -> "bar_text"
        | ScalarFunction.HexDecode -> "hex_decode"
        | ScalarFunction.Base64Encode -> "base64_encode"
        | ScalarFunction.Base64Decode -> "base64_decode"
        | ScalarFunction.Digest DigestAlgorithm.Md5 -> "digest_md5"
        | ScalarFunction.Digest DigestAlgorithm.Sha1 -> "digest_sha1"
        | ScalarFunction.Digest DigestAlgorithm.Sha256 -> "digest_sha256"
        | ScalarFunction.EditDistance -> "edit_distance"
        | ScalarFunction.TextSimilarity TextMeasure.DamerauLevenshtein -> "damerau_levenshtein"
        | ScalarFunction.TextSimilarity TextMeasure.Mismatches -> "mismatches"
        | ScalarFunction.TextSimilarity TextMeasure.Jaccard -> "jaccard"
        | ScalarFunction.TextSimilarity TextMeasure.Jaro -> "jaro"
        | ScalarFunction.TextSimilarity TextMeasure.JaroWinkler -> "jaro_winkler"
        | ScalarFunction.BinaryDecode -> "binary_decode"
        | ScalarFunction.UrlEncode -> "url_encode"
        | ScalarFunction.UrlDecode -> "url_decode"
        | ScalarFunction.ByteSizeText -> "byte_size_text"
        | ScalarFunction.ParsedByteSize -> "parsed_byte_size"
        | ScalarFunction.NumberOfBytes _ -> "number_of_bytes"
        | ScalarFunction.HashValues -> "hash_values"
        | ScalarFunction.StrToInteger _ -> "str_to_integer"
        | ScalarFunction.StrToDecimal -> "str_to_decimal"
        | ScalarFunction.ParsedText _ -> "parsed_text"
        | ScalarFunction.ParsedDecimal _ -> "parsed_decimal"
        | ScalarFunction.DtYear -> "dt_year"
        | ScalarFunction.DtMonth -> "dt_month"
        | ScalarFunction.DtDay -> "dt_day"
        | ScalarFunction.DtOrdinalDay -> "dt_ordinal_day"
        | ScalarFunction.DtWeekday -> "dt_weekday"
        | ScalarFunction.DtHour -> "dt_hour"
        | ScalarFunction.DtMinute -> "dt_minute"
        | ScalarFunction.DtSecond -> "dt_second"
        | ScalarFunction.DtMillisecond -> "dt_millisecond"
        | ScalarFunction.DtMicrosecond -> "dt_microsecond"
        | ScalarFunction.DtNanosecond -> "dt_nanosecond"
        | ScalarFunction.DtDate -> "dt_date"
        | ScalarFunction.DtTime -> "dt_time"
        | ScalarFunction.DtTotalDays -> "dt_total_days"
        | ScalarFunction.DtTotalHours -> "dt_total_hours"
        | ScalarFunction.DtTotalMinutes -> "dt_total_minutes"
        | ScalarFunction.DtTotalSeconds -> "dt_total_seconds"
        | ScalarFunction.DtTotalMilliseconds -> "dt_total_milliseconds"
        | ScalarFunction.DtTotalMicroseconds -> "dt_total_microseconds"
        | ScalarFunction.DtTotalNanoseconds -> "dt_total_nanoseconds"
        | ScalarFunction.StrToDatetime -> "str_to_datetime"
        | ScalarFunction.StrToDate -> "str_to_date"
        | ScalarFunction.StrToTime -> "str_to_time"
        | ScalarFunction.StrIsoTemporal -> "str_iso_temporal"
        | ScalarFunction.DtFromParts -> "dt_from_parts"
        | ScalarFunction.StrFTime _ -> "strftime"
        | ScalarFunction.StrPTime _ -> "strptime"
        | ScalarFunction.DtIsLeapYear -> "dt_is_leap_year"
        | ScalarFunction.DtToString -> "dt_to_string"
        | ScalarFunction.DtToText _ -> "dt_to_text"
        | ScalarFunction.FloatToText _ -> "float_to_text"
        | ScalarFunction.FixedText _ -> "fixed_text"
        | ScalarFunction.FloatScientific _ -> "float_scientific"
        | ScalarFunction.PercentText _ -> "percent_text"
        | ScalarFunction.FormattedText _ -> "formatted_text"
        | ScalarFunction.CustomNumberText _ -> "custom_number_text"
        | ScalarFunction.DtOffsetBy -> "dt_offset_by"
        | ScalarFunction.DtOffsetMonths -> "dt_offset_months"
        | ScalarFunction.DtInZone _ -> "dt_in_zone"
        | ScalarFunction.DtFromZone _ -> "dt_from_zone"
        | ScalarFunction.Now -> "now"
        | ScalarFunction.FillNull -> "fill_null"
        | ScalarFunction.Coalesce -> "coalesce"
        | ScalarFunction.StructFieldByIndex -> "struct_field_by_index"
        | ScalarFunction.StructFieldByName -> "struct_field_by_name"
        | ScalarFunction.AsStruct -> "as_struct"
        | ScalarFunction.ListGet -> "list_get"
        | ScalarFunction.MapGet -> "map_get"
        | ScalarFunction.MapContainsKey -> "map_contains_key"
        | ScalarFunction.MapLen -> "map_len"
        | ScalarFunction.MapKeys -> "map_keys"
        | ScalarFunction.MapValues -> "map_values"
        | ScalarFunction.MapOf -> "map_of"
        | ScalarFunction.MapOfEntries -> "map_of_entries"
        | ScalarFunction.ListOf -> "list_of"
        | ScalarFunction.ListContains _ -> "list_contains"
        | ScalarFunction.ListLen -> "list_len"
        | ScalarFunction.IsIn _ -> "is_in"
        | ScalarFunction.ListSum -> "list_sum"
        | ScalarFunction.ListMean -> "list_mean"
        | ScalarFunction.ListMin -> "list_min"
        | ScalarFunction.ListMax -> "list_max"
        | ScalarFunction.ListJoin _ -> "list_join"
        | ScalarFunction.ListHead -> "list_head"
        | ScalarFunction.ListTail -> "list_tail"
        | ScalarFunction.ListSlice -> "list_slice"
        | ScalarFunction.ListUnique -> "list_unique"
        | ScalarFunction.ListUniqueBy -> "list_unique_by"
        | ScalarFunction.ListGroupBy -> "list_group_by"
        | ScalarFunction.ListReverse -> "list_reverse"
        | ScalarFunction.ListSort -> "list_sort"
        | ScalarFunction.ListIntersection -> "list_intersection"
        | ScalarFunction.ListUnion -> "list_union"
        | ScalarFunction.ListConcat -> "list_concat"
        | ScalarFunction.ListZip shortest -> if shortest then "list_zip_shortest" else "list_zip"
        | ScalarFunction.ListNumbers -> "list_numbers"
        | ScalarFunction.ListIndices -> "list_indices"
        | ScalarFunction.EquiWidthBins isNice -> if isNice then "nice_equi_width_bins" else "equi_width_bins"
        | ScalarFunction.SeriesCount includesStop -> if includesStop then "series_count_with_stop" else "series_count"
        | ScalarFunction.ListMode greatest -> if greatest then "list_mode_greatest" else "list_mode"
        | ScalarFunction.ListFlatten -> "list_flatten"
        | ScalarFunction.ListPosition -> "list_position"
        | ScalarFunction.ListSelect -> "list_select"
        | ScalarFunction.VectorDistance VectorMetric.Euclidean -> "vector_distance"
        | ScalarFunction.VectorDistance VectorMetric.CosineSimilarity -> "vector_cosine_similarity"
        | ScalarFunction.VectorDistance VectorMetric.InnerProduct -> "vector_inner_product"
        | ScalarFunction.ListDifference -> "list_difference"
        | ScalarFunction.ListAny -> "list_any"
        | ScalarFunction.ListAll -> "list_all"
        | ScalarFunction.ListFilter -> "list_filter"
        | ScalarFunction.ListEval -> "list_eval"
        | ScalarFunction.ListFold -> "list_fold"
        | ScalarFunction.StrJsonPathMatch -> "str_json_path_match"
        | ScalarFunction.StructJsonEncode -> "struct_json_encode"
        | ScalarFunction.StrJsonDecode _ -> "str_json_decode"
        | ScalarFunction.JsonRead _ -> "json_read"
        | ScalarFunction.JsonReadAll _ -> "json_read_all"
        | ScalarFunction.JsonValid -> "json_valid"
        | ScalarFunction.JsonMade _ -> "json_made"
        | ScalarFunction.JsonChanged _ -> "json_changed"
        | ScalarFunction.JsonEntries _ -> "json_entries"
        | ScalarFunction.Shift -> "shift"
        | ScalarFunction.ShiftNonNull -> "shift_non_null"
        | ScalarFunction.Diff _ -> "diff"
        | ScalarFunction.Rank _ -> "rank"
        | ScalarFunction.RollingWindow _ -> "rolling_window"
        | ScalarFunction.PctChange -> "pct_change"
        | ScalarFunction.Interpolate _ -> "interpolate"
        | ScalarFunction.InterpolateBy -> "interpolate_by"
        | ScalarFunction.CumSum -> "cum_sum"
        | ScalarFunction.CumMin -> "cum_min"
        | ScalarFunction.CumMax -> "cum_max"
        | ScalarFunction.ForwardFill -> "forward_fill"
        | ScalarFunction.CumProd -> "cum_prod"
        | ScalarFunction.CumCount -> "cum_count"
        | ScalarFunction.BitLeftShift -> "bit_left_shift"
        | ScalarFunction.BitRightShift -> "bit_right_shift"
        | ScalarFunction.BitwiseCountOnes -> "bitwise_count_ones"
        | ScalarFunction.BitwiseLeadingZeros -> "bitwise_leading_zeros"
        | ScalarFunction.BitwiseTrailingZeros -> "bitwise_trailing_zeros"
        | ScalarFunction.Implode -> "implode"
        | ScalarFunction.NUnique -> "n_unique"
        | ScalarFunction.Unique -> "unique"
        | ScalarFunction.IsFirstDistinct -> "is_first_distinct"
        | ScalarFunction.ReverseRows -> "reverse_rows"
        | ScalarFunction.ListElements -> "list_elements"
        | ScalarFunction.ShuffleRows -> "shuffle_rows"
        | ScalarFunction.MinBy -> "min_by"
        | ScalarFunction.MaxBy -> "max_by"
        | ScalarFunction.Filter -> "filter"
        | ScalarFunction.Quantile _ -> "quantile"
        | ScalarFunction.SeriesGet -> "series_get"
        | ScalarFunction.ReplaceStrict _ -> "replace_strict"
        | ScalarFunction.AssertCount _ -> "assert_count"
        | ScalarFunction.CheckedNarrow -> "checked_narrow"
        | ScalarFunction.CheckedDivide _ -> "checked_divide"
        | ScalarFunction.CheckedRescale -> "checked_rescale"
        | ScalarFunction.RescaleOrNull -> "rescale_or_null"
        | ScalarFunction.CheckedCast -> "checked_cast"
        | ScalarFunction.NarrowOrNull -> "narrow_or_null"
        | ScalarFunction.DecimalToFloating -> "decimal_to_floating"
        | ScalarFunction.DecimalProduct -> "decimal_product"
        | ScalarFunction.DecimalQuotient -> "decimal_quotient"
        | ScalarFunction.FloatingToDecimal -> "floating_to_decimal"
        | ScalarFunction.CheckedFloatingToDecimal -> "checked_floating_to_decimal"
        | ScalarFunction.RequireListed _ -> "require_listed"
        | ScalarFunction.RequirePresent _ -> "require_present"
        | ScalarFunction.FloatOrderKey -> "float_order_key"
        | ScalarFunction.GuidOrderKey -> "guid_order_key"
        | ScalarFunction.GuidText _ -> "guid_text"
        | ScalarFunction.UuidOfGuid -> "uuid_of_guid"
        | ScalarFunction.GuidOfUuid -> "guid_of_uuid"
        | ScalarFunction.RandomUuid _ -> "random_uuid"
        | ScalarFunction.AscendingUuid _ -> "ascending_uuid"
        | ScalarFunction.UuidVersion -> "uuid_version"
        | ScalarFunction.UuidTime -> "uuid_time"
        | ScalarFunction.RandomNumber _ -> "random_number"
        | ScalarFunction.CharCode -> "char_code"
        | ScalarFunction.CharOfCode -> "char_of_code"
        | ScalarFunction.IntegerHex _ -> "integer_hex"
        | ScalarFunction.CompareOrdinal -> "compare_ordinal"
        | ScalarFunction.FoldOrdinal -> "fold_ordinal"
        | ScalarFunction.CompareOrdinalIgnoreCase -> "compare_ordinal_ignore_case"
        | ScalarFunction.Extremum(greatest, ExtremumRule.DotNet) -> if greatest then "max" else "min"
        | ScalarFunction.Extremum(greatest, ExtremumRule.DotNetMagnitude) -> if greatest then "max_magnitude" else "min_magnitude"
        | ScalarFunction.Extremum(greatest, ExtremumRule.Sql) -> if greatest then "greatest" else "least"
        | ScalarFunction.SignBit -> "sign_bit"
        | ScalarFunction.Log10 -> "log10"
        | ScalarFunction.Log2 -> "log2"
        | ScalarFunction.Asinh -> "asinh"
        | ScalarFunction.Acosh -> "acosh"
        | ScalarFunction.Atanh -> "atanh"
        | ScalarFunction.Gamma -> "gamma"
        | ScalarFunction.LogGamma -> "log_gamma"
        | ScalarFunction.EvenFromZero -> "even_from_zero"
        | ScalarFunction.FloorRemainder -> "floor_remainder"
        | ScalarFunction.NextAfter -> "next_after"
        | ScalarFunction.GreatestCommonDivisor -> "greatest_common_divisor"
        | ScalarFunction.LeastCommonMultiple -> "least_common_multiple"
        | ScalarFunction.Factorial -> "factorial"
        | ScalarFunction.Combinations -> "combinations"
        | ScalarFunction.IEEERemainder -> "ieee_remainder"
        | ScalarFunction.ScaleB -> "scale_b"
        | ScalarFunction.FusedMultiplyAdd -> "fused_multiply_add"
        | ScalarFunction.ILogB -> "ilogb"
        | ScalarFunction.Custom name -> name

    static member FromString(str: string) : ScalarFunction =
        match str.ToLowerInvariant() with
        | "abs" -> ScalarFunction.Abs
        | "round" -> ScalarFunction.Round RoundMode.HalfToEven
        | "floor" -> ScalarFunction.Floor
        | "ceil" | "ceiling" -> ScalarFunction.Ceil
        | "truncate" -> ScalarFunction.Truncate
        | "sign" -> ScalarFunction.Sign
        | "sqrt" -> ScalarFunction.Sqrt
        | "cbrt" -> ScalarFunction.Cbrt
        | "exp" -> ScalarFunction.Exp
        | "log" -> ScalarFunction.Log
        | "pow" -> ScalarFunction.Pow
        | "sin" -> ScalarFunction.Sin
        | "cos" -> ScalarFunction.Cos
        | "tan" -> ScalarFunction.Tan
        | "asin" -> ScalarFunction.Asin
        | "acos" -> ScalarFunction.Acos
        | "atan" -> ScalarFunction.Atan
        | "atan2" -> ScalarFunction.Atan2
        | "sinh" -> ScalarFunction.Sinh
        | "cosh" -> ScalarFunction.Cosh
        | "tanh" -> ScalarFunction.Tanh
        | "clamp" | "clip" -> ScalarFunction.Clamp
        | "to_upper" -> ScalarFunction.ToUpper
        | "to_lower" -> ScalarFunction.ToLower
        | "to_titlecase" -> ScalarFunction.ToTitlecase
        | "len_chars" -> ScalarFunction.LenChars
        | "len_bytes" -> ScalarFunction.LenBytes
        | "reverse" -> ScalarFunction.Reverse
        | "slice" | "str_slice" -> ScalarFunction.Slice
        | "split_exact" | "str_split_exact" -> ScalarFunction.SplitExact
        | "replace" | "str_replace" -> ScalarFunction.Replace
        | "replace_all" | "str_replace_all" -> ScalarFunction.ReplaceAll
        | "strip" | "str_strip" -> ScalarFunction.Strip
        | "trim_start" | "str_strip_start" -> ScalarFunction.StripStart
        | "trim_end" | "str_strip_end" -> ScalarFunction.StripEnd
        | "format_string" -> ScalarFunction.FormatString
        | "concat_str" -> ScalarFunction.ConcatString
        | "fill_null" -> ScalarFunction.FillNull
        | "coalesce" -> ScalarFunction.Coalesce
        | "pad_start" -> ScalarFunction.PadStart
        | "pad_end" -> ScalarFunction.PadEnd
        | "normalize" -> ScalarFunction.Normalize System.Text.NormalizationForm.FormC
        | "is_normalized" -> ScalarFunction.IsNormalized System.Text.NormalizationForm.FormC
        | "str_contains" -> ScalarFunction.StrContains
        | "starts_with" -> ScalarFunction.StartsWith
        | "ends_with" -> ScalarFunction.EndsWith
        | "str_find" -> ScalarFunction.StrFind
        | "str_position" -> ScalarFunction.StrPosition
        | "split_part" -> ScalarFunction.SplitPart
        | "substring_index" -> ScalarFunction.SubstringIndex
        | "str_repeat" -> ScalarFunction.StrRepeat
        | "str_translate" -> ScalarFunction.StrTranslate
        | "code_point" -> ScalarFunction.CodePoint
        | "text_of_code_point" -> ScalarFunction.TextOfCodePoint
        | "str_split" -> ScalarFunction.StrSplit
        | "str_split_n" -> ScalarFunction.StrSplitN
        | "str_extract" -> ScalarFunction.StrExtract
        | "str_extract_groups" -> ScalarFunction.StrExtractGroups
        | "str_extract_all" -> ScalarFunction.StrExtractAll
        | "str_count_matches" -> ScalarFunction.StrCountMatches
        | "regex_escape" -> ScalarFunction.RegexEscape
        | "head" -> ScalarFunction.Head
        | "tail" -> ScalarFunction.Tail
        | "hex_encode" -> ScalarFunction.HexEncode
        | "binary_encode" -> ScalarFunction.BinaryEncode
        | "number_in_base" -> ScalarFunction.NumberInBase
        | "bar_text" -> ScalarFunction.BarText
        | "hex_decode" -> ScalarFunction.HexDecode
        | "base64_encode" -> ScalarFunction.Base64Encode
        | "base64_decode" -> ScalarFunction.Base64Decode
        | "digest_md5" -> ScalarFunction.Digest DigestAlgorithm.Md5
        | "digest_sha1" -> ScalarFunction.Digest DigestAlgorithm.Sha1
        | "digest_sha256" -> ScalarFunction.Digest DigestAlgorithm.Sha256
        | "edit_distance" -> ScalarFunction.EditDistance
        | "hash_values" -> ScalarFunction.HashValues
        | "str_to_integer" -> ScalarFunction.StrToInteger LogicalTypes.Int64
        | "str_to_decimal" -> ScalarFunction.StrToDecimal
        | "dt_year" -> ScalarFunction.DtYear
        | "dt_month" -> ScalarFunction.DtMonth
        | "dt_day" -> ScalarFunction.DtDay
        | "dt_ordinal_day" -> ScalarFunction.DtOrdinalDay
        | "dt_weekday" -> ScalarFunction.DtWeekday
        | "dt_hour" -> ScalarFunction.DtHour
        | "dt_minute" -> ScalarFunction.DtMinute
        | "dt_second" -> ScalarFunction.DtSecond
        | "dt_millisecond" -> ScalarFunction.DtMillisecond
        | "dt_microsecond" -> ScalarFunction.DtMicrosecond
        | "dt_nanosecond" -> ScalarFunction.DtNanosecond
        | "dt_date" -> ScalarFunction.DtDate
        | "dt_time" -> ScalarFunction.DtTime
        | "dt_total_days" -> ScalarFunction.DtTotalDays
        | "dt_total_hours" -> ScalarFunction.DtTotalHours
        | "dt_total_minutes" -> ScalarFunction.DtTotalMinutes
        | "dt_total_seconds" -> ScalarFunction.DtTotalSeconds
        | "dt_total_milliseconds" -> ScalarFunction.DtTotalMilliseconds
        | "dt_total_microseconds" -> ScalarFunction.DtTotalMicroseconds
        | "dt_total_nanoseconds" -> ScalarFunction.DtTotalNanoseconds
        | "str_to_datetime" -> ScalarFunction.StrToDatetime
        | "str_to_date" -> ScalarFunction.StrToDate
        | "str_to_time" -> ScalarFunction.StrToTime
        | "str_iso_temporal" -> ScalarFunction.StrIsoTemporal
        | "dt_from_parts" -> ScalarFunction.DtFromParts
        | "dt_is_leap_year" -> ScalarFunction.DtIsLeapYear
        | "dt_to_string" -> ScalarFunction.DtToString
        | "dt_offset_by" -> ScalarFunction.DtOffsetBy
        | "dt_offset_months" -> ScalarFunction.DtOffsetMonths
        | "struct_field_by_index" -> ScalarFunction.StructFieldByIndex
        | "struct_field_by_name" -> ScalarFunction.StructFieldByName
        | "as_struct" -> ScalarFunction.AsStruct
        | "list_get" -> ScalarFunction.ListGet
        | "map_get" -> ScalarFunction.MapGet
        | "map_contains_key" -> ScalarFunction.MapContainsKey
        | "map_len" -> ScalarFunction.MapLen
        | "map_keys" -> ScalarFunction.MapKeys
        | "map_values" -> ScalarFunction.MapValues
        | "map_of" -> ScalarFunction.MapOf
        | "map_of_entries" -> ScalarFunction.MapOfEntries
        | "list_of" -> ScalarFunction.ListOf
        | "list_contains" -> ScalarFunction.ListContains true
        | "list_len" -> ScalarFunction.ListLen
        | "is_in" -> ScalarFunction.IsIn false
        | "list_sum" -> ScalarFunction.ListSum
        | "list_mean" -> ScalarFunction.ListMean
        | "list_min" -> ScalarFunction.ListMin
        | "list_max" -> ScalarFunction.ListMax
        | "list_join" -> ScalarFunction.ListJoin false
        | "list_head" -> ScalarFunction.ListHead
        | "list_tail" -> ScalarFunction.ListTail
        | "list_slice" -> ScalarFunction.ListSlice
        | "list_unique" -> ScalarFunction.ListUnique
        | "list_unique_by" -> ScalarFunction.ListUniqueBy
        | "list_group_by" -> ScalarFunction.ListGroupBy
        | "list_reverse" -> ScalarFunction.ListReverse
        | "list_sort" -> ScalarFunction.ListSort
        | "list_intersection" -> ScalarFunction.ListIntersection
        | "list_union" -> ScalarFunction.ListUnion
        | "list_concat" -> ScalarFunction.ListConcat
        | "list_zip" -> ScalarFunction.ListZip false
        | "list_zip_shortest" -> ScalarFunction.ListZip true
        | "list_numbers" -> ScalarFunction.ListNumbers
        | "list_indices" -> ScalarFunction.ListIndices
        | "equi_width_bins" -> ScalarFunction.EquiWidthBins false
        | "nice_equi_width_bins" -> ScalarFunction.EquiWidthBins true
        | "series_count" -> ScalarFunction.SeriesCount false
        | "series_count_with_stop" -> ScalarFunction.SeriesCount true
        | "list_mode" -> ScalarFunction.ListMode false
        | "list_mode_greatest" -> ScalarFunction.ListMode true
        | "list_flatten" -> ScalarFunction.ListFlatten
        | "list_position" -> ScalarFunction.ListPosition
        | "list_select" -> ScalarFunction.ListSelect
        | "vector_distance" -> ScalarFunction.VectorDistance VectorMetric.Euclidean
        | "vector_cosine_similarity" -> ScalarFunction.VectorDistance VectorMetric.CosineSimilarity
        | "vector_inner_product" -> ScalarFunction.VectorDistance VectorMetric.InnerProduct
        | "list_difference" -> ScalarFunction.ListDifference
        | "list_any" -> ScalarFunction.ListAny
        | "list_all" -> ScalarFunction.ListAll
        | "list_filter" -> ScalarFunction.ListFilter
        | "list_eval" -> ScalarFunction.ListEval
        | "list_fold" -> ScalarFunction.ListFold
        | "str_json_path_match" -> ScalarFunction.StrJsonPathMatch
        | "struct_json_encode" -> ScalarFunction.StructJsonEncode
        | "str_json_decode" -> raise (NotSupportedException "str_json_decode carries its target schema and cannot be created from a function name.")
        | "shift" -> ScalarFunction.Shift
        | "shift_non_null" -> ScalarFunction.ShiftNonNull
        | "diff" -> ScalarFunction.Diff NullBehavior.Ignore
        | "rank" -> ScalarFunction.Rank(RankMethod.Average, None)
        | "pct_change" -> ScalarFunction.PctChange
        | "interpolate" -> ScalarFunction.Interpolate InterpolationMethod.Linear
        | "interpolate_by" -> ScalarFunction.InterpolateBy
        | "cum_sum" -> ScalarFunction.CumSum
        | "cum_min" -> ScalarFunction.CumMin
        | "cum_max" -> ScalarFunction.CumMax
        | "forward_fill" -> ScalarFunction.ForwardFill
        | "cum_prod" -> ScalarFunction.CumProd
        | "cum_count" -> ScalarFunction.CumCount
        | "bit_left_shift" -> ScalarFunction.BitLeftShift
        | "bit_right_shift" -> ScalarFunction.BitRightShift
        | "bitwise_count_ones" | "popcnt" | "popcount" -> ScalarFunction.BitwiseCountOnes
        | "bitwise_leading_zeros" | "leading_zeros" | "leadingzerocount" -> ScalarFunction.BitwiseLeadingZeros
        | "bitwise_trailing_zeros" | "trailing_zeros" | "trailingzerocount" -> ScalarFunction.BitwiseTrailingZeros
        | "implode" -> ScalarFunction.Implode
        | "n_unique" -> ScalarFunction.NUnique
        | "unique" -> ScalarFunction.Unique
        | "is_first_distinct" -> ScalarFunction.IsFirstDistinct
        | "reverse_rows" -> ScalarFunction.ReverseRows
        | "list_elements" -> ScalarFunction.ListElements
        | "shuffle_rows" -> ScalarFunction.ShuffleRows
        | "min_by" -> ScalarFunction.MinBy
        | "max_by" -> ScalarFunction.MaxBy
        | "filter" -> ScalarFunction.Filter
        | "quantile" -> ScalarFunction.Quantile QuantileMethod.Nearest
        | "series_get" -> ScalarFunction.SeriesGet
        | other -> ScalarFunction.Custom other

/// What a parameter of a method the query calls is given.
[<RequireQualifiedAccess>]
type UserArgument =
    /// The value of one of the call's inputs (ScalarExpr.Udf's args).
    | Input of index: int
    /// One value for every row.
    | Value of value: obj

/// A call of .NET on each row, which a backend makes its own way: by a callback, or by the method in a loop of its own.
[<ReferenceEquality>]
type UserCall =
    {
        Method: System.Reflection.MethodInfo
        /// What each parameter of `Method` is given (the first one what it is called on, where it is not static), where the call is one of a method over the inputs as they are, and the backend does not call back.
        Arguments: UserArgument list option
        /// The whole call, over a parameter for each of its inputs, in their order. (No lambda: the type of its delegate may not exist without dynamic code.)
        Body: System.Linq.Expressions.Expression
        Parameters: System.Linq.Expressions.ParameterExpression list
        /// The type the result is stored as: an enum's numbers, a character's text.
        ResultType: Type
        /// Whether a last input, a boolean, says on which rows the call is reached: on the others it is not made, and gives null.
        IsGuarded: bool
    }

/// Strongly-typed descriptor for managed UDF execution strategies
[<RequireQualifiedAccess>]
type UdfInvoker =
    | Call of UserCall
    /// A method that goes over the rows of a window in their order with a state, its first parameter, by reference: read of a partition's first row, handed on from row
    /// to row. Without a `Method` the next state is `Body`, over `Parameters` (the state the first), and is what the row gets. It stands within a Window alone.
    | Scan of UserCall
    | SingleBatch of callback: obj * clrReturnType: Type
    | MultiBatch of callback: obj * clrReturnType: Type
    | GroupSingleBatch of callback: obj * clrReturnType: Type * returnsScalar: bool
    | GroupMultiBatch of callback: obj * clrReturnType: Type * returnsScalar: bool
    | StringPredicate of predicate: Func<string, bool>
    | StringTransform of transform: Func<string, string>
    | StringToList of mapper: Func<string, seq<string>>

/// In-memory collection source for IN predicates. Without nullsEqual, a null among literals is SQL's (a value not
/// found is null: it may be the null's), one in a collection matches nothing (a value not found is false).
[<RequireQualifiedAccess>]
type InListSource =
    | Literals of LiteralValue list
    | Collection of values: System.Collections.IEnumerable * elementType: Type

/// How a .NET enum maps to an engine Enum: its categories (member names) and their underlying values, both in
/// category order, and the underlying integer type.
type EnumMapping =
    {
        /// The enum type's full name, for error messages.
        Name: string
        Categories: string list
        Values: LiteralValue list
        /// The members that name the value of another (aliases, which Categories leave out), with their values.
        Aliases: (string * LiteralValue) list
        Underlying: LogicalType
    }

/// A conversion involving a .NET enum whose column representation is not known when it is translated: an Enum
/// column (categories), a column of member names (strings, a dictionary of strings) or an integer column (underlying
/// values). EnumResolution picks the form from the schema.
[<RequireQualifiedAccess>]
type EnumConversion =
    /// The underlying value of an enum (`(int)e`, and enum comparisons, which C# performs on underlying values).
    | ToValue
    /// The enum holding an underlying value (`(E)i`, and enum constants, which arrive as their underlying value).
    | FromValue
    /// The member name of an enum (`e.ToString()`); an undefined value gives its number, as in .NET.
    | ToName
    /// An enum where its order counts (a sort key, the operand of Min / Max): the enum itself, ordered as its
    /// underlying values, which a column of names is not.
    | Ordered
    /// Whether an enum is one of its members (`Enum.IsDefined`): a boolean.
    | IsDefined

/// What the ends of a window's frame are counted in. Peers are rows the window's order leaves tied: all rows of the
/// partition without an order.
[<RequireQualifiedAccess>]
type FrameUnit =
    /// Rows, in the window's order.
    | Rows
    /// Groups of peers, in the window's order.
    | Groups
    /// Values of the window's one order key: an integer's, a decimal's in its last place, a date's in days, a timestamp's
    /// in its unit. A null's peers are the nulls, whatever the distance. The distance 0 is the row's peers, and needs
    /// neither one key nor a key of numbers.
    | Range

/// The rows around a row that are left out of its frame.
[<RequireQualifiedAccess>]
type FrameExclusion =
    /// The row itself.
    | CurrentRow
    /// The row and its peers.
    | Group
    /// Its peers, not the row itself.
    | Ties

/// The rows of a row's partition that the aggregates of a window read (SEMANTICS.md, Frames).
[<RequireQualifiedAccess>]
type WindowFrame =
    /// All of them.
    | Partition
    /// Those from `start` to `finish`, both with it, as distances from the row in the direction of the window's order
    /// (negative before it, 0 the row itself or its peers); None is the partition's end on that side.
    | Between of unit: FrameUnit * start: int64 option * finish: int64 option
    /// Those of a frame of the other two kinds without some around the row.
    | Excluding of frame: WindowFrame * excluded: FrameExclusion

/// Pure symbolic scalar and column expression tree
type [<RequireQualifiedAccess>] ScalarExpr =
    | Column of name: string
    | Literal of value: LiteralValue
    | Binary of op: BinaryOp * left: ScalarExpr * right: ScalarExpr
    | Unary of op: UnaryOp * expr: ScalarExpr
    | Cast of expr: ScalarExpr * targetType: LogicalType * isStrict: bool
    | Function of func: ScalarFunction * args: ScalarExpr list * returnType: LogicalType
    | Aggregation of kind: AggKind * expr: ScalarExpr option * isDistinct: bool
    /// `expr` over the rows of each row's partition (all rows without `partitionBy`), in the order `orderBy` gives them.
    /// Its aggregates read the rows of `frame`; functions of the order (ranks, shifts, cumulative ones) read the
    /// partition, and stand in a window of the Partition frame alone.
    | Window of expr: ScalarExpr * partitionBy: ScalarExpr list * orderBy: SortOrder list * frame: WindowFrame
    | SortBy of expr: ScalarExpr * by: SortOrder list
    | Conditional of test: ScalarExpr * ifTrue: ScalarExpr * ifFalse: ScalarExpr
    | Coalesce of exprs: ScalarExpr list
    | Slice of target: ScalarExpr * offset: int64 * length: uint32
    /// A subquery: `plan` evaluated once for each row of the node holding the expression (a Filter, Project or
    /// WithColumns, or another subquery's plan), with every `OuterColumn(scope, ..)` inside it reading that row.
    /// `kind` says what the rows give (SEMANTICS.md, Subqueries). No backend evaluates it: the Decorrelation pass
    /// replaces it by joins before a plan is optimized or lowered.
    | Subquery of scope: int * plan: LogicalPlan * kind: SubqueryKind
    /// Inside a subquery's plan: the column `name` (of type `dataType`) of the row the subquery with this `scope`
    /// is evaluated for.
    | OuterColumn of scope: int * name: string * dataType: LogicalType
    | Alias of expr: ScalarExpr * alias: string
    | Udf of name: string * args: ScalarExpr list * returnType: LogicalType * invoker: UdfInvoker
    /// Whether a value is in an in-memory collection. With `nullsEqual` a null value is in a collection holding
    /// null (.NET Contains); without, a null value gives null, as SQL IN.
    | InList of expr: ScalarExpr * source: InListSource * negated: bool * nullsEqual: bool
    /// An enum conversion awaiting EnumResolution, which replaces it before the plan is lowered.
    | EnumConvert of conversion: EnumConversion * expr: ScalarExpr * mapping: EnumMapping

/// What a subquery's rows give. Negation is `Unary Not` around the subquery.
and [<RequireQualifiedAccess>] SubqueryKind =
    /// The value of the plan's single column: null for no row, the row's value for one row; more rows fail the query.
    | Scalar
    /// Whether the plan yields a row; never null.
    | Exists
    /// Whether `target` equals a value of the plan's single column. With `nullsEqual` a null matches a null and the
    /// result is never null (.NET Contains); without, as SQL IN: true on a match, otherwise null when `target` is
    /// null or the column holds a null (and the plan yields a row), otherwise false.
    | In of target: ScalarExpr * nullsEqual: bool

/// Ordering specification for sorting and window operations
and SortOrder =
    {
        Expr: ScalarExpr
        Descending: bool
        NullsLast: bool
    }

/// Abstract representation of external or physical table scan sources
and ILogicalTableSource =
    abstract member Name: string
    abstract member Schema: LogicalSchema

/// Input source for Leaf Scan nodes
and [<RequireQualifiedAccess>] LogicalPlanSource =
    /// Index into the source bindings of the compiled query that owns the plan.
    | Slot of index: int
    | SubqueryRef of subqueryId: string
    | Empty

/// Data a Scan slot reads at execution time. Bindings live beside the plan, never inside it,
/// so a LogicalPlan carries no source instances.
and [<RequireQualifiedAccess>] SourceBinding =
    | Table of source: ILogicalTableSource
    /// Snapshot of an in-memory .NET collection (typed array of elementType). Materialized by the backend at lowering time.
    | InMemory of rows: Array * elementType: Type

/// Specification for multi-dimensional Grouping Sets (ROLLUP, CUBE, GROUPING SETS). The result is one block of
/// rows per level, in Levels order: a level groups by its subset of KeyAliases (by index; groups in first-key
/// order where MaintainOrder says so, else in any, an empty subset giving one grand-total row), leaves the keys outside the subset null, and sets the
/// columns its literal map names. OutputColumns lists the result's columns.
and LogicalGroupingSetsSpec =
    {
        KeyAliases: (string * ScalarExpr) list
        Aggs: (string * ScalarExpr) list
        Levels: (int list * Map<string, ScalarExpr>) list
        OutputColumns: string list
        /// Whether the groups of a level come in order of first appearance, as a GroupBy's do. The levels always come in theirs.
        MaintainOrder: bool
        /// How to compute each aggregate of a level from the same aggregates of a level with more keys, reading the
        /// finer level's columns by alias, when every aggregate allows it. None computes every level from the input.
        LevelMerges: (string * ScalarExpr) list option
    }

/// Specification for Logical AsOf join operations: each left row has at most one match, the right row nearest by its `on`
/// key among those with equal `by` keys. A null `on` or `by` key never matches (on either side). Of right rows equal in all
/// keys Forward takes the first that came, Backward and Nearest the last.
and LogicalAsOfJoinSpec =
    {
        How: AsofKind
        LeftOn: ScalarExpr
        RightOn: ScalarExpr
        LeftBy: ScalarExpr list
        RightBy: ScalarExpr list
        Strategy: AsofStrategy
        Tolerance: AsofTolerance option
        /// Whether a right row whose `on` key equals the left's is one of those to choose from
        AllowEq: bool
        /// Whether both inputs are known to come ascending by their `on` keys, nulls first: a promise of whoever made the
        /// plan, which a backend that sorts them otherwise need not check. Nothing in the result depends on it.
        InputsInOrder: bool
        /// Whether the rows come in the left's order (those of the right alone behind them, in the right's); else in any
        MaintainOrder: bool
        /// For a right column whose name the left has; every column of both sides is kept, the keys too
        Suffix: string option
    }

/// Pure relational algebra logical plan tree. Every backend implements the semantics stated here and in
/// IR/SEMANTICS.md; the conformance tests check them on each backend.
/// Rows are ordered: a node keeps its input's order unless stated otherwise.
///
/// Two plans are equal when their nodes are, field by field; the same object is equal to itself without a look at it. (Plans hold Shared
/// subplans that others hold again: compared or hashed at each of its readers, one deep in a query is come upon by any number of ways.)
and [<RequireQualifiedAccess; CustomEquality; NoComparison>] LogicalPlan =
    | Scan of source: LogicalPlanSource * schema: LogicalSchema
    /// Keeps the rows whose predicate is true; a null predicate drops the row, as false does.
    | Filter of input: LogicalPlan * predicate: ScalarExpr
    /// One row per input row, with exactly the listed columns; when every projection aggregates, one row.
    /// An expression that reads other rows (window, rank, cumulative) sees this node's whole input.
    | Project of input: LogicalPlan * projections: (string * ScalarExpr) list
    /// The input columns plus (or replaced by) the listed ones, evaluated as in Project.
    | WithColumns of input: LogicalPlan * columns: (string * ScalarExpr) list
    /// With `maintainOrder`, Inner / Left / Full: left order, then right order among a row's matches; Semi / Anti:
    /// left order; Cross: left order, then right order. Without it the rows come in no order (nothing observes it:
    /// GroupOrderRelaxation clears it). A null key matches a null key exactly when `nullsEqual`.
    | Join of
        left: LogicalPlan *
        right: LogicalPlan *
        leftOn: ScalarExpr list *
        rightOn: ScalarExpr list *
        how: JoinKind *
        suffix: string option *
        coalesce: JoinKeyCoalescing *
        nullsEqual: bool *
        maintainOrder: bool
    | JoinAsOf of left: LogicalPlan * right: LogicalPlan * spec: LogicalAsOfJoinSpec
    /// For each left row, the rows of `right`, whose OuterColumns of `scope` read that row: left order, then right
    /// order. With `keepsUnmatched` a left row without any comes once, the right columns null. The columns are those of
    /// a Join with this suffix. `right` is evaluated per row, as a Subquery's plan, and is no input of the node; the
    /// Decorrelation pass replaces the node, so no optimizer pass or backend sees it.
    | Lateral of left: LogicalPlan * scope: int * right: LogicalPlan * keepsUnmatched: bool * suffix: string option
    /// One row per distinct key; `having` (an aggregate predicate over a group's rows) keeps the groups for
    /// which it is true. With `maintainOrder` groups appear in the order their keys first appear, otherwise
    /// in no order. Keys are equal as LINQ's GroupBy takes them: null equals null (component by component),
    /// every NaN is one value and -0.0 equals 0.0 (SEMANTICS.md, Grouping keys).
    | GroupBy of
        input: LogicalPlan *
        keys: ScalarExpr list *
        aggs: (string * ScalarExpr) list *
        having: ScalarExpr option *
        maintainOrder: bool
    | GroupingSets of input: LogicalPlan * spec: LogicalGroupingSetsSpec
    /// A stable sort: rows with equal keys keep their input order. Nulls go first or last by NullsLast.
    /// (SamidareConfig.AllowUnstableOrdering lets a backend drop the stability, by user choice.)
    | Sort of input: LogicalPlan * orderings: SortOrder list
    /// `count` rows after skipping `offset`.
    | Limit of input: LogicalPlan * offset: int64 * count: uint32
    /// One row per distinct value of `subset` (all columns when None), the one `keep` names (None: only the rows
    /// whose value no other row has). With `maintainOrder` the rows kept come in input order, each at its own place
    /// (the last of equal rows where that one stood, and with Any the first); otherwise in no order. Values are equal as
    /// GroupBy's keys are.
    | Distinct of input: LogicalPlan * subset: string list option * keep: DistinctKeep * maintainOrder: bool
    | Explode of input: LogicalPlan * columns: string list * emptyAsNull: bool * keepNulls: bool
    /// Each row as many times as a list of `cells` has items: the columns `index` of the input, then a column for each of `cells` (a name
    /// and its values, one for each of those times; as many in every list, at least one, of one type), row by row. A value is a column of
    /// the input or a literal: what is computed is computed beneath.
    | Unpivot of input: LogicalPlan * index: string list * cells: (string * ScalarExpr list) list
    /// The left rows, then the right rows; without `isAll`, duplicates removed.
    | Union of left: LogicalPlan * right: LogicalPlan * isAll: bool
    | WithRowIndex of input: LogicalPlan * name: string * offset: uint32 option
    | Rename of input: LogicalPlan * existingNames: string list * newNames: string list
    | Reverse of input: LogicalPlan
    | SkipLast of input: LogicalPlan * count: uint32
    | HorizontalConcat of inputs: LogicalPlan list
    /// A common subplan (a CTE): every Shared node with the same `id` in one plan has an equal input, whose
    /// rows (in order) it yields. A backend computes the input once and feeds every such node from it: computed
    /// twice, an input whose rows come in no order could number them differently.
    /// Rewrites treat it as a barrier: nothing from a consumer moves into the input, so all occurrences stay
    /// equal. Only a complete optimized plan holds Shared nodes; grafting a plan into another unwraps them.
    | Shared of id: int * input: LogicalPlan
    | Empty of schema: LogicalSchema

    member this.Equals(other: LogicalPlan) : bool =
        obj.ReferenceEquals(this, other)
        || (Depth.check ()
            match this with
            | LogicalPlan.Scan(source, schema) -> (match other with LogicalPlan.Scan(source', schema') -> source = source' && schema = schema' | _ -> false)
            | LogicalPlan.Filter(input, predicate) -> (match other with LogicalPlan.Filter(input', predicate') -> predicate = predicate' && input.Equals input' | _ -> false)
            | LogicalPlan.Project(input, projections) -> (match other with LogicalPlan.Project(input', projections') -> projections = projections' && input.Equals input' | _ -> false)
            | LogicalPlan.WithColumns(input, columns) -> (match other with LogicalPlan.WithColumns(input', columns') -> columns = columns' && input.Equals input' | _ -> false)
            | LogicalPlan.Join(left, right, leftOn, rightOn, how, suffix, coalesce, nullsEqual, maintainOrder) -> (match other with LogicalPlan.Join(left', right', leftOn', rightOn', how', suffix', coalesce', nullsEqual', maintainOrder') -> leftOn = leftOn' && rightOn = rightOn' && how = how' && suffix = suffix' && coalesce = coalesce' && nullsEqual = nullsEqual' && maintainOrder = maintainOrder' && left.Equals left' && right.Equals right' | _ -> false)
            | LogicalPlan.JoinAsOf(left, right, spec) -> (match other with LogicalPlan.JoinAsOf(left', right', spec') -> spec = spec' && left.Equals left' && right.Equals right' | _ -> false)
            | LogicalPlan.Lateral(left, scope, right, keepsUnmatched, suffix) -> (match other with LogicalPlan.Lateral(left', scope', right', keepsUnmatched', suffix') -> scope = scope' && keepsUnmatched = keepsUnmatched' && suffix = suffix' && left.Equals left' && right.Equals right' | _ -> false)
            | LogicalPlan.GroupBy(input, keys, aggs, having, maintainOrder) -> (match other with LogicalPlan.GroupBy(input', keys', aggs', having', maintainOrder') -> keys = keys' && aggs = aggs' && having = having' && maintainOrder = maintainOrder' && input.Equals input' | _ -> false)
            | LogicalPlan.GroupingSets(input, spec) -> (match other with LogicalPlan.GroupingSets(input', spec') -> spec = spec' && input.Equals input' | _ -> false)
            | LogicalPlan.Sort(input, orderings) -> (match other with LogicalPlan.Sort(input', orderings') -> orderings = orderings' && input.Equals input' | _ -> false)
            | LogicalPlan.Limit(input, offset, count) -> (match other with LogicalPlan.Limit(input', offset', count') -> offset = offset' && count = count' && input.Equals input' | _ -> false)
            | LogicalPlan.Distinct(input, subset, keep, maintainOrder) -> (match other with LogicalPlan.Distinct(input', subset', keep', maintainOrder') -> subset = subset' && keep = keep' && maintainOrder = maintainOrder' && input.Equals input' | _ -> false)
            | LogicalPlan.Explode(input, columns, emptyAsNull, keepNulls) -> (match other with LogicalPlan.Explode(input', columns', emptyAsNull', keepNulls') -> columns = columns' && emptyAsNull = emptyAsNull' && keepNulls = keepNulls' && input.Equals input' | _ -> false)
            | LogicalPlan.Unpivot(input, index, cells) -> (match other with LogicalPlan.Unpivot(input', index', cells') -> index = index' && cells = cells' && input.Equals input' | _ -> false)
            | LogicalPlan.Union(left, right, isAll) -> (match other with LogicalPlan.Union(left', right', isAll') -> isAll = isAll' && left.Equals left' && right.Equals right' | _ -> false)
            | LogicalPlan.WithRowIndex(input, name, offset) -> (match other with LogicalPlan.WithRowIndex(input', name', offset') -> name = name' && offset = offset' && input.Equals input' | _ -> false)
            | LogicalPlan.Rename(input, existingNames, newNames) -> (match other with LogicalPlan.Rename(input', existingNames', newNames') -> existingNames = existingNames' && newNames = newNames' && input.Equals input' | _ -> false)
            | LogicalPlan.Reverse(input) -> (match other with LogicalPlan.Reverse(input') -> input.Equals input' | _ -> false)
            | LogicalPlan.SkipLast(input, count) -> (match other with LogicalPlan.SkipLast(input', count') -> count = count' && input.Equals input' | _ -> false)
            | LogicalPlan.HorizontalConcat(inputs) -> (match other with LogicalPlan.HorizontalConcat(inputs') -> inputs = inputs' | _ -> false)
            | LogicalPlan.Shared(id, input) -> (match other with LogicalPlan.Shared(id', input') -> id = id' && input.Equals input' | _ -> false)
            | LogicalPlan.Empty(schema) -> (match other with LogicalPlan.Empty(schema') -> schema = schema' | _ -> false))

    override this.Equals(other: obj) : bool =
        match other with
        | :? LogicalPlan as other -> this.Equals other
        | _ -> false

    override this.GetHashCode() : int =
        Depth.check ()
        match this with
        | LogicalPlan.Scan(source, schema) -> HashCode.Combine(0, hash source, hash schema)
        | LogicalPlan.Filter(input, predicate) -> HashCode.Combine(1, input.GetHashCode(), hash predicate)
        | LogicalPlan.Project(input, projections) -> HashCode.Combine(2, input.GetHashCode(), hash projections)
        | LogicalPlan.WithColumns(input, columns) -> HashCode.Combine(3, input.GetHashCode(), hash columns)
        | LogicalPlan.Join(left, right, leftOn, rightOn, how, suffix, coalesce, nullsEqual, maintainOrder) -> HashCode.Combine(4, left.GetHashCode(), right.GetHashCode(), hash leftOn, hash rightOn, hash how, hash suffix, HashCode.Combine(hash coalesce, hash nullsEqual, hash maintainOrder))
        | LogicalPlan.JoinAsOf(left, right, spec) -> HashCode.Combine(5, left.GetHashCode(), right.GetHashCode(), hash spec)
        | LogicalPlan.Lateral(left, scope, right, keepsUnmatched, suffix) -> HashCode.Combine(6, left.GetHashCode(), hash scope, right.GetHashCode(), hash keepsUnmatched, hash suffix)
        | LogicalPlan.GroupBy(input, keys, aggs, having, maintainOrder) -> HashCode.Combine(7, input.GetHashCode(), hash keys, hash aggs, hash having, hash maintainOrder)
        | LogicalPlan.GroupingSets(input, spec) -> HashCode.Combine(8, input.GetHashCode(), hash spec)
        | LogicalPlan.Sort(input, orderings) -> HashCode.Combine(9, input.GetHashCode(), hash orderings)
        | LogicalPlan.Limit(input, offset, count) -> HashCode.Combine(10, input.GetHashCode(), hash offset, hash count)
        | LogicalPlan.Distinct(input, subset, keep, maintainOrder) -> HashCode.Combine(11, input.GetHashCode(), hash subset, hash keep, hash maintainOrder)
        | LogicalPlan.Explode(input, columns, emptyAsNull, keepNulls) -> HashCode.Combine(12, input.GetHashCode(), hash columns, hash emptyAsNull, hash keepNulls)
        | LogicalPlan.Unpivot(input, index, cells) -> HashCode.Combine(13, input.GetHashCode(), hash index, hash cells)
        | LogicalPlan.Union(left, right, isAll) -> HashCode.Combine(14, left.GetHashCode(), right.GetHashCode(), hash isAll)
        | LogicalPlan.WithRowIndex(input, name, offset) -> HashCode.Combine(15, input.GetHashCode(), hash name, hash offset)
        | LogicalPlan.Rename(input, existingNames, newNames) -> HashCode.Combine(16, input.GetHashCode(), hash existingNames, hash newNames)
        | LogicalPlan.Reverse(input) -> HashCode.Combine(17, input.GetHashCode())
        | LogicalPlan.SkipLast(input, count) -> HashCode.Combine(18, input.GetHashCode(), hash count)
        | LogicalPlan.HorizontalConcat(inputs) -> HashCode.Combine(19, hash inputs)
        | LogicalPlan.Shared(id, _) -> HashCode.Combine(20, id)
        | LogicalPlan.Empty(schema) -> HashCode.Combine(21, hash schema)

    interface IEquatable<LogicalPlan> with
        member this.Equals other = this.Equals other

/// A table source that can read less when told which rows the query keeps: a table format kernel skips files or
/// partitions whose statistics rule the rows out. The filter is a hint, never a promise to filter: the plan keeps
/// its Filter and still runs it on whatever the source yields.
type IFilterAwareSource =
    inherit ILogicalTableSource
    /// A source that yields at least every row of this one for which `predicate` is true (over this source's
    /// columns). Return this source itself to ignore the hint.
    abstract WithFilterHint: predicate: ScalarExpr -> ILogicalTableSource

/// One managed row operation applied after the native plan, in pipeline order.
[<RequireQualifiedAccess>]
type ClientRowOp =
    /// Keeps the rows for which the compiled predicate holds.
    | Filter of Predicate: Func<obj, bool> * Source: LambdaExpression
    /// Replaces each row with the compiled selector's result.
    | Map of Selector: Func<obj, obj> * Source: LambdaExpression

    /// The LINQ lambda the operation was compiled from.
    member this.Lambda: LambdaExpression =
        match this with
        | Filter(_, lambda)
        | Map(_, lambda) -> lambda

/// Managed work that remains after the native LogicalPlan has been executed.
[<RequireQualifiedAccess>]
type ClientResidual =
    /// The whole pipeline runs natively.
    | None
    /// Native rows are materialized as the first operation's input type, then the operations
    /// are applied in pipeline order, row by row.
    | RowOps of Ops: ClientRowOp list
    /// The remaining pipeline needs LINQ-to-Objects (ordering, paging, chunking, ... after a client step).
    | LinqToObjects

/// Shared evaluation of ClientResidual row operations; every execution path applies them through here.
module ClientResidualOps =

    /// Element type the native rows are materialized as before the first operation.
    let rowType (ops: ClientRowOp list) : Type =
        match ops with
        | first :: _ -> first.Lambda.Parameters.[0].Type
        | [] -> invalidArg (nameof ops) "ClientResidual.RowOps requires at least one operation."

    /// Applies the operations to the materialized rows, in pipeline order.
    let apply (ops: ClientRowOp list) (rows: System.Collections.IEnumerable) : seq<obj> =
        ops
        |> List.fold
            (fun (acc: seq<obj>) op ->
                match op with
                | ClientRowOp.Filter(predicate, _) -> Seq.filter predicate.Invoke acc
                | ClientRowOp.Map(selector, _) -> Seq.map selector.Invoke acc)
            (Seq.cast<obj> rows)

    /// The client predicates (with their source lambdas) the residual evaluates, for policy checks and diagnostics.
    let filters (residual: ClientResidual) : (Func<obj, bool> * LambdaExpression) list =
        match residual with
        | ClientResidual.RowOps ops ->
            ops |> List.choose (function ClientRowOp.Filter(p, l) -> Some(p, l) | ClientRowOp.Map _ -> Option.None)
        | _ -> []

    /// When the residual only projects (no filtering, no fallback), the composed projection over the native rows.
    let tryProjectionOnly (residual: ClientResidual) : (Type * Func<obj, obj>) option =
        match residual with
        | ClientResidual.RowOps ops when ops |> List.forall (function ClientRowOp.Map _ -> true | _ -> false) ->
            let selectors = ops |> List.map (function ClientRowOp.Map(f, _) -> f | ClientRowOp.Filter _ -> null)
            Some(rowType ops, Func<obj, obj>(fun row -> selectors |> List.fold (fun acc f -> f.Invoke acc) row))
        | _ -> Option.None

    let isNative (residual: ClientResidual) : bool =
        match residual with
        | ClientResidual.None -> true
        | _ -> false

/// A compiled logical query: the native LogicalPlan, the sources its Scan slots refer to,
/// and the managed residual evaluated on its rows.
type CompiledLogicalQuery =
    {
        Plan: LogicalPlan
        Sources: SourceBinding array
        Residual: ClientResidual
        /// Join scopes still in effect over the plan's rows: (scope, member) -> physical column. Non-empty when
        /// the rows are a transparent identifier whose entities are kept as flat columns; a consumer that
        /// materializes the elements packs those entities first (EntityPacking.packRow), while one that grafts
        /// the plan reads the flat columns.
        RowShape: RowShape
        /// Whether a row whose columns are all null may stand for a missing element (an outer join's other side), which
        /// is read as null. Where it may not, such a row is an object of nulls (`new { x.Optional }`).
        RowsMayBeMissing: bool
        /// The slots of the sources whose said order (ISourceOrdering) the plan leans on, for a backend that has sources check it (ChecksSourceOrder):
        /// a Sort was left out for it. None for another backend, and in a plan that is not optimized yet.
        InOrder: int array
    }

/// One key of a merge join: a pair of the join's key columns, one of each input, that both inputs are sorted by at
/// the same place of their orders (KnownOrder.mergeKeys). Declared before ColumnOrder, whose fields of the same names
/// the code that names no type means.
type internal MergeKey =
    {
        /// The key column of the left input.
        Left: string
        /// The key column of the right input.
        Right: string
        Descending: bool
        /// Where the nulls of both columns are, as a SortOrder's NullsLast: what the input that holds nulls says;
        /// ValueNone when neither column holds a null.
        NullsLast: bool voption
    }

/// One key of a row order: a column the rows are sorted by, compared as a Sort compares it (numbers by value, NaN above
/// every number; text and binaries by their bytes; false before true).
type internal ColumnOrder =
    {
        Column: string
        Descending: bool
        /// Where the column's nulls are, as a SortOrder's NullsLast; ValueNone when the column holds no null, which is in
        /// order with either place.
        NullsLast: bool voption
    }

/// A table source that says the order its rows come in. Apart from the statistics below: a statistic steers a choice,
/// an order changes results (a Sort of rows said to be in its order is taken out of the plan), so it is never
/// derived from an estimate. A backend that leans on it (IBackendCapabilities.ChecksSourceOrder) tells the source so
/// when it opens it: a source that checks what it says then fails the read, naming the row, before it gives a row
/// that another one it gives later sorts before. A source may be set to be trusted instead, by whoever answers for
/// what it says: then a wrong order gives wrong rows.
type internal ISourceOrdering =
    /// The columns the rows are sorted by, the first one first, rows equal on it by the second, and so on; empty when
    /// none is known. The same for every read of the source: of some of its columns or rows too.
    abstract member RowOrder: ColumnOrder list

/// A table source whose values are made as they are read (decoded from a file), each time they are: read twice, it is worked for twice. One that has
/// them in memory is not such a source.
type ISourceDecoding =
    /// What a row costs each time the source is read before any value of it is decoded, a value of 64 bits decoded being 1: none where the columns lie apart, each found at once;
    /// where rows are text or records one behind another, every column of theirs is gone through to find the next, whatever is read of them and whichever rows are left out.
    abstract member RowCost: float

/// Statistics a table source may offer the optimizer. They steer plan choices only, never results.
type ISourceStatistics =
    /// The source's row count, or None when it is not known cheaply.
    abstract member EstimatedRows: int64 option

/// How a statistic was obtained.
[<RequireQualifiedAccess>]
type StatisticsOrigin =
    /// Computed from every row or read from file metadata.
    | Exact
    /// Computed from a sample of the rows.
    | Sampled
    /// Observed while a query ran.
    | Observed

/// What is known about one column. Every field may be missing; the optimizer falls back to fixed selectivities.
/// Numbers and dates are compared as doubles, dates as days since 1970-01-01.
type ColumnStatistics =
    {
        /// The share of rows that are null, from 0 to 1.
        NullFraction: float option
        /// The number of distinct non-null values.
        DistinctCount: float option
        Min: LiteralValue option
        Max: LiteralValue option
        /// The most common values, each with its share of all the rows.
        FrequentValues: (LiteralValue * float) list
        /// Ascending bucket boundaries of an equi-depth histogram over the non-null numbers and dates: each pair of
        /// neighbours holds the same share of them. A range without one is taken as uniform between Min and Max.
        Histogram: float[] option
        Origin: StatisticsOrigin
    }

/// A table source that knows about its columns. It answers from what it has at hand or can obtain cheaply.
type IColumnStatisticsSource =
    abstract member TryGetColumnStatistics: column: string -> ColumnStatistics option
    /// The column's smallest and largest values, which a source can usually afford even for a table too large to summarize.
    abstract member TryGetColumnRange: column: string -> (LiteralValue * LiteralValue) option

/// Statistics supplied from outside a source, for example by the component that reads the data or by an engine.
/// They are consulted before the source's own, and steer plan choices only, never results.
type IStatisticsProvider =
    abstract member TryGetRowCount: source: ILogicalTableSource -> int64 option
    abstract member TryGetColumnStatistics: source: ILogicalTableSource * column: string -> ColumnStatistics option
    abstract member TryGetColumnRange: source: ILogicalTableSource * column: string -> (LiteralValue * LiteralValue) option
    /// Changes when the statistics change enough for cached plans to be replanned.
    abstract member Generation: int64

/// A table source that can be recognized from one query to the next. A source without an identity, such as an in-memory
/// frame, has nothing to attach an observation to.
type ISourceIdentity =
    /// Equal for sources reading the same data, or None when the source has no lasting identity.
    abstract member SourceIdentity: string option

/// What runtime feedback is keyed by: a subplan with its scans numbered by first appearance, and the identities of the
/// sources they read in that order. The same subplan compares equal whichever query it appears in.
type ObservedPlan =
    {
        Plan: LogicalPlan
        Sources: string list
    }

/// The rows a subplan produced when it ran.
type ObservedCardinality =
    {
        Rows: float
        /// How many runs the value reflects.
        Runs: int
    }

/// Cardinalities reported by the engines that run the plans. Like statistics, they steer plan choices only, never results.
type ICardinalityFeedback =
    abstract member TryGetObserved: plan: ObservedPlan -> ObservedCardinality option
    abstract member Record: plan: ObservedPlan * rows: int64 -> unit
    /// Changes when the observations change enough for cached plans to be replanned.
    abstract member Generation: int64

/// The statistics providers and cardinality feedback of this process.
[<AbstractClass; Sealed>]
type QueryStatistics private () =
    static let mutable providers: IStatisticsProvider list = []
    static let mutable feedback: ICardinalityFeedback list = []
    static let gate = obj ()

    /// Adds a feedback store, consulted before those added earlier and told of every report, until the result is disposed.
    static member RegisterFeedback(store: ICardinalityFeedback) : IDisposable =
        lock gate (fun () -> feedback <- store :: feedback)
        { new IDisposable with
            member _.Dispose() =
                lock gate (fun () -> feedback <- feedback |> List.filter (fun f -> not (obj.ReferenceEquals(f, store)))) }

    static member internal HasFeedback = not feedback.IsEmpty

    static member internal Observed(plan: ObservedPlan) : ObservedCardinality option =
        feedback |> List.tryPick (fun store -> store.TryGetObserved plan)

    static member internal Report(plan: ObservedPlan, rows: int64) : unit =
        for store in feedback do
            store.Record(plan, rows)

    /// Adds a provider, consulted before those added earlier, until the result is disposed.
    static member Register(provider: IStatisticsProvider) : IDisposable =
        lock gate (fun () -> providers <- provider :: providers)
        { new IDisposable with
            member _.Dispose() =
                lock gate (fun () -> providers <- providers |> List.filter (fun p -> not (obj.ReferenceEquals(p, provider)))) }

    static member internal Generation =
        (providers |> List.sumBy (fun p -> p.Generation)) + (feedback |> List.sumBy (fun store -> store.Generation))

    static member internal RowCount(source: ILogicalTableSource) : int64 option =
        providers
        |> List.tryPick (fun p -> p.TryGetRowCount source)
        |> Option.orElseWith (fun () ->
            match box source with
            | :? ISourceStatistics as statistics -> statistics.EstimatedRows
            | _ -> None)

    static member internal ColumnRange(source: ILogicalTableSource, column: string) : (LiteralValue * LiteralValue) option =
        providers
        |> List.tryPick (fun p -> p.TryGetColumnRange(source, column))
        |> Option.orElseWith (fun () ->
            match box source with
            | :? IColumnStatisticsSource as statistics -> statistics.TryGetColumnRange column
            | _ -> None)

    static member internal Column(source: ILogicalTableSource, column: string) : ColumnStatistics option =
        providers
        |> List.tryPick (fun p -> p.TryGetColumnStatistics(source, column))
        |> Option.orElseWith (fun () ->
            match box source with
            | :? IColumnStatisticsSource as statistics -> statistics.TryGetColumnStatistics column
            | _ -> None)

/// Internal interface implemented by queryables to expose IR compilation for testing, inspection, and subtree grafting.
type IInternalQueryExplainable =
    abstract member CompileLogicalQuery: unit -> CompiledLogicalQuery
    abstract member TryGetPureLogicalPlan: unit -> (LogicalPlan * SourceBinding array) option
    /// Whether the query's rows can be produced by a native plan, without full LINQ-to-Objects fallback.
    abstract member IsNativelyExecutable: unit -> bool
    /// The table this query's root reads (shared by every query derived from the same root).
    abstract member RootTable: ILogicalTableSource
    /// The query's expression as it is compiled: after the rewrites of its language (F#'s query shapes), which another
    /// query takes when it inlines this one.
    abstract member CompiledExpression: System.Linq.Expressions.Expression
