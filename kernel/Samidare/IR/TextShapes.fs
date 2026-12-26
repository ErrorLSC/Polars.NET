namespace Kaminari.Samidare.IR

open System.ComponentModel

/// `StrPosition` and `SplitPart` written in the IR's older functions (patterns, lists), for a backend that has no
/// kernel of theirs: the same values, by more work.
[<EditorBrowsable(EditorBrowsableState.Never)>]
module TextShapes =

    let private lit (v: LiteralValue) = ScalarExpr.Literal v
    let private int64 (n: int64) = lit (LiteralValue.Int64 n)
    let private str (s: string) = lit (LiteralValue.String s)
    let private isNull (e: ScalarExpr) = ScalarExpr.Unary(UnaryOp.IsNull, e)

    /// The place of the first `sub` in a text, counted in characters from 1; 0 where it has none.
    let position (s: ScalarExpr) (sub: string) : ScalarExpr =
        if sub = "" then
            ScalarExpr.Conditional(isNull s, lit (LiteralValue.Null LogicalTypes.Int64), int64 1L)
        else
            let found = ScalarExpr.Function(ScalarFunction.StrContains, [ s; str sub; lit (LiteralValue.Bool true) ], LogicalTypes.Boolean)
            // The text before the first occurrence: the occurrence and all after it taken away.
            let pattern = "(?s:" + System.Text.RegularExpressions.Regex.Escape sub + ".*)"
            let before = ScalarExpr.Function(ScalarFunction.Replace, [ s; str pattern; str ""; int64 1L ], LogicalTypes.String)
            let place = ScalarExpr.Binary(BinaryOp.Add, ScalarExpr.Cast(ScalarExpr.Function(ScalarFunction.LenChars, [ before ], LogicalTypes.UInt32), LogicalTypes.Int64, false), int64 1L)
            let absent = ScalarExpr.Conditional(isNull found, lit (LiteralValue.Null LogicalTypes.Int64), int64 0L)
            ScalarExpr.Conditional(found, place, absent)

    /// The n-th part (from 1) of a text between separators; the empty text where it has fewer.
    let splitPart (s: ScalarExpr) (separator: string) (n: int64) : ScalarExpr =
        let parts = ScalarExpr.Function(ScalarFunction.StrSplit, [ s; str separator; lit (LiteralValue.Bool true) ], LogicalType.ListOf LogicalTypes.String)
        let part = ScalarExpr.Function(ScalarFunction.ListGet, [ parts; int64 (n - 1L) ], LogicalTypes.String)
        ScalarExpr.Conditional(isNull s, lit (LiteralValue.Null LogicalTypes.String), ScalarExpr.Coalesce [ part; str "" ])
