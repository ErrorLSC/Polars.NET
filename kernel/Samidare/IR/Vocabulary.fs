namespace Kaminari.Samidare.IR

/// Relational join semantics
[<RequireQualifiedAccess>]
type JoinKind =
    | Inner
    | Left
    | Full
    | Cross
    | Semi
    | Anti

/// Which rows an as-of join gives. A row "with a match" is a left row that has a nearest right one.
[<RequireQualifiedAccess>]
type AsofKind =
    /// The left rows with a match, beside it
    | Inner
    /// Every left row, beside its match or nulls
    | Left
    /// The rows of `Inner`, then the right rows that are no left row's match, beside nulls
    | Right
    /// The rows of `Left`, then the right rows that are no left row's match, beside nulls
    | Full
    /// The left rows with a match, alone
    | Semi
    /// The left rows without a match, alone
    | Anti

/// How equi-join key columns appear in the join output
[<RequireQualifiedAccess>]
type JoinKeyCoalescing =
    /// As `Coalesce` for inner and left joins, as `KeepBoth` for full ones
    | Default
    /// Merge left and right key columns into one, under the left one's name; computed keys are never merged
    | Coalesce
    /// Keep both key columns (right side suffixed)
    | KeepBoth

/// Which row to keep among duplicates in Distinct
[<RequireQualifiedAccess>]
type DistinctKeep =
    | First
    | Last
    | Any
    | None

/// Matching direction of an AsOf join
[<RequireQualifiedAccess>]
type AsofStrategy =
    | Backward
    | Forward
    | Nearest

/// Midpoint rounding behavior for Round
[<RequireQualifiedAccess>]
type RoundMode =
    | HalfToEven
    | HalfAwayFromZero
    | ToZero

/// What a ScalarFunction.CheckedDivide computes. Every kind truncates toward zero where it truncates.
[<RequireQualifiedAccess>]
type DivisionKind =
    /// The quotient: over floating values the IEEE quotient, over decimals the exact quotient rounded half away from
    /// zero at the result's scale (SQL `/`).
    | Divide
    /// The integer quotient truncated toward zero (-7 div 2 = -3; Spark's `div`).
    | IntegerDivide
    /// The remainder of the truncated division: it carries the dividend's sign (-7 % 2 = -1, 7 % -3 = 1).
    | Remainder

/// What a ScalarFunction.VectorDistance computes of two vectors.
[<RequireQualifiedAccess>]
type VectorMetric =
    /// The root of the sum of the squares of the differences (L2).
    | Euclidean
    /// The inner product over the product of the lengths, from -1 to 1.
    | CosineSimilarity
    /// The sum of the products (the dot product).
    | InnerProduct

/// A hash function of cryptography, as ScalarFunction.Digest computes it.
[<RequireQualifiedAccess>]
type DigestAlgorithm =
    /// 16 bytes.
    | Md5
    /// 20 bytes.
    | Sha1
    /// 32 bytes.
    | Sha256

/// How ScalarFunction.TextSimilarity compares two texts, in characters (code points).
[<RequireQualifiedAccess>]
type TextMeasure =
    /// The Damerau-Levenshtein distance: of characters put in, left out, changed, or two that change places: an Int64.
    | DamerauLevenshtein
    /// The places that hold other characters (the Hamming distance), an Int64; null for texts of two lengths and for empty ones.
    | Mismatches
    /// The characters both have among those either has, a Float64 of 0 to 1; null where either text is empty.
    | Jaccard
    /// The Jaro similarity, a Float64 of 0 to 1.
    | Jaro
    /// The Jaro-Winkler similarity, a Float64 of 0 to 1.
    | JaroWinkler

/// What ScalarFunction.PathPart gives of a path.
[<RequireQualifiedAccess>]
type PathPart =
    /// The first directory, or the separator the path starts with.
    | TopDirectory
    /// All before the last separator.
    | Directory
    /// What is behind it.
    | FileName
    /// The same without the last dot and what is behind it.
    | FileStem

/// What ScalarFunction.JsonRead tells of the value it finds in a JSON text.
[<RequireQualifiedAccess>]
type JsonReading =
    /// The value as it is written, JSON again: a text.
    | Json
    /// The text of a string, any other value as it is written; null for a JSON null.
    | Text
    /// The same of a value alone: null for an object or an array too.
    | Scalar
    /// What it is, as a text: OBJECT, ARRAY, VARCHAR, BOOLEAN, NULL, UBIGINT, BIGINT (a whole number below 0) or DOUBLE.
    | Type
    /// How many items its array has, an Int64; 0 for another value.
    | Length
    /// The names of its object's members, a list of texts; an empty one for another value.
    | Names
    /// Whether there is one at all, a JSON null among them: never null but for a null text.
    | Exists

/// What of values beside each other ScalarFunction.JsonMade makes one JSON text.
[<RequireQualifiedAccess>]
type JsonMaking =
    /// The one value: null for null.
    | Value
    /// An array of them.
    | Array
    /// An object of names (texts) and values, one behind the other.
    | Object

/// How ScalarFunction.JsonMade writes a value, where its type does not say it.
[<RequireQualifiedAccess>]
type JsonWriting =
    /// By its type, and all in it by theirs.
    | ByType
    /// A text that is JSON, which goes in as such and not as a string.
    | Json
    /// A list whose items are written so.
    | Items of JsonWriting
    /// A struct whose fields are, in their order.
    | Fields of JsonWriting list
    /// A map, or a list of structs of a name and a value, as an object, whose values are written so.
    | Entries of JsonWriting

/// What ScalarFunction.JsonChanged makes of a JSON text, or of two. A path leads to one value (`$.a[0]`, `$.a[#]`: behind the last item).
[<RequireQualifiedAccess>]
type JsonChange =
    /// The same without the blanks between its values.
    | Compact
    /// The same over several lines.
    | Pretty
    /// The same without blanks, the members of each object in the order of their names.
    | Sorted
    /// The same without the members that are null.
    | WithoutNulls
    /// The types of what is in it, as JSON.
    | Structure
    /// Whether the second is in the first: a Boolean.
    | Contains
    /// The first changed by the second, in which a null takes a member away (RFC 7396).
    | MergePatch
    /// The same where a null leaves it.
    | DeepMerge
    /// The patch that makes the second of the first.
    | Difference
    /// The second put at a path of the first; `inserts`: where there is no value yet, `replaces`: where there is one.
    | Put of path: string * inserts: bool * replaces: bool
    /// What is at a path taken away.
    | Remove of path: string

/// What of .NET's reads a text as a value in ScalarFunction.ParsedText. A culture is named ("": the invariant one).
[<RequireQualifiedAccess>]
type TextReading =
    /// A number: T.Parse(text, styles, culture).
    | Number of styles: System.Globalization.NumberStyles * culture: string
    /// A date, a time of day or a date-time: T.Parse(text, culture, styles), or where there are formats T.ParseExact(text, formats, culture, styles).
    | Time of formats: string list * styles: System.Globalization.DateTimeStyles * culture: string
    /// An integer in the digits of the base that stands behind the text: Convert.ToInt32(text, base) and its kin.
    | Digits
    /// A length of time: TimeSpan.Parse(text, culture), or where there are formats TimeSpan.ParseExact(text, formats, culture, styles).
    | Span of formats: string list * styles: System.Globalization.TimeSpanStyles * culture: string
    /// A Guid's 16 bytes as .NET keeps them: Guid.ParseExact(text, format), or Guid.Parse(text) in any of its formats ("").
    | Guid of format: string
    /// An enum's number, one of its own integers: Enum.Parse(text, ignoreCase). Its members (the bits of each one's number), several of them behind commas, or a number.
    | Member of members: (string * int64) list * ignoreCase: bool

/// How ScalarFunction.FormattedText writes a value.
[<RequireQualifiedAccess>]
type ValueNotation =
    /// All of it: a text, or the digits of a number as its Cast to a text has them.
    | Plain
    /// A number with `precision` places: C's %f.
    | Fixed
    /// One digit, `precision` places and an exponent: C's %e.
    | Scientific
    /// `precision` digits without zeros at their end, with an exponent below 1e-4 and from 10^precision on: C's %g.
    | General
    /// An integer in hexadecimal digits, one below 0 behind its sign.
    | Hexadecimal

/// Where ScalarFunction.FormattedText puts a value in a width it does not fill.
[<RequireQualifiedAccess>]
type ValueAlignment =
    | Start
    | End
    | Center
    /// Filled up between the sign of a number and its digits.
    | Inside

/// What ScalarFunction.FormattedText does of a value.
type ValueFormat =
    {
        Notation: ValueNotation
        /// Whether hexadecimal digits and an exponent's letter are capitals.
        Upper: bool
        /// The places or digits of a number; of a text the most characters taken of it. None: all.
        Precision: int option
        /// What stands before a number not below 0.
        Plus: string
        /// What parts groups of three digits before the point.
        Separator: string
        /// In characters.
        Width: int
        Alignment: ValueAlignment
        /// The character a value is filled up with to the width.
        Fill: string
    }

/// Which of two values a ScalarFunction.Extremum gives where they are not simply one above the other.
[<RequireQualifiedAccess>]
type ExtremumRule =
    /// .NET's Math.Max and Math.Min: NaN as soon as one value is, 0.0 above -0.0. Null as soon as one is, as any call on a null.
    | DotNet
    /// .NET's Math.MaxMagnitude and MinMagnitude: NaN as soon as one value is, else the one farther from zero (nearer to it), and of
    /// two as far the greater (the lesser), 0.0 above -0.0. Null as soon as one is.
    | DotNetMagnitude
    /// SQL's greatest and least: a null is passed over (null of two), NaN is above every number, and of equal values (0.0 and -0.0)
    /// it is the first.
    | Sql

/// Tie-breaking method for Rank
[<RequireQualifiedAccess>]
type RankMethod =
    | Average
    | Min
    | Max
    | Dense
    | Ordinal
    | Random

/// Fill method for Interpolate
[<RequireQualifiedAccess>]
type InterpolationMethod =
    | Linear
    | Nearest

/// Interpolation method for Quantile
[<RequireQualifiedAccess>]
type QuantileMethod =
    | Nearest
    | Higher
    | Lower
    | Midpoint
    | Linear
    | Equiprobable

/// Null handling for Diff
[<RequireQualifiedAccess>]
type NullBehavior =
    | Ignore
    | Drop

/// The largest distance at which an as-of join still matches.
[<RequireQualifiedAccess>]
type AsofTolerance =
    | Duration of System.TimeSpan
    | Integer of int64
    | Float of double
    /// Text in the syntax of the execution engine. The IR does not read it; a backend may reject it.
    | BackendText of string
