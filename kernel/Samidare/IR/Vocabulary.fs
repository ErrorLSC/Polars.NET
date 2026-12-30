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
