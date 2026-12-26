namespace Kaminari.Samidare.IR

open System.ComponentModel

/// `StrPosition`, `SplitPart` and `StrIsoTemporal` written in the IR's older functions (patterns, lists, parses by a
/// format), for a backend that has no kernel of theirs: the same values, by more work.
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

    /// `StrIsoTemporal` as the parses of each form in turn: the text as `target` (a date, a timestamp or a time of day), read by
    /// the ISO 8601 forms of that type row by row after trimming it, null where none matches.
    /// A timestamp is read as a naive one, then cast to the target's unit and time zone; a date is the date of a
    /// timestamp's text (a date alone, or with a time). None for any other target.
    let isoTextAs (target: LogicalType) (text: ScalarExpr) : ScalarExpr option =
        let trimmed = ScalarExpr.Function(ScalarFunction.Strip, [ text; ScalarExpr.Literal(LiteralValue.Null LogicalTypes.String) ], LogicalTypes.String)
        let parses (parse: ScalarFunction) (resultType: LogicalType) (formats: string list) =
            let exact (format: string) =
                ScalarExpr.Function(parse, [ trimmed; ScalarExpr.Literal(LiteralValue.String format); ScalarExpr.Literal(LiteralValue.Bool true) ], resultType)
            match formats with
            | [ format ] -> exact format
            | _ -> ScalarExpr.Coalesce(List.map exact formats)
        match target with
        | LogicalType.Arrow(:? Apache.Arrow.Types.Date32Type) ->
            Some(ScalarExpr.Cast(parses ScalarFunction.StrToDatetime LogicalTypes.Datetime ScalarExprOps.isoDateTimeFormats, LogicalTypes.Date, false))
        | LogicalType.Arrow(:? Apache.Arrow.Types.Time64Type) ->
            let time = parses ScalarFunction.StrToTime LogicalTypes.Time ScalarExprOps.isoTimeFormats
            Some(if target = LogicalTypes.Time then time else ScalarExpr.Cast(time, target, false))
        | LogicalType.Arrow(:? Apache.Arrow.Types.TimestampType) ->
            let naive = parses ScalarFunction.StrToDatetime LogicalTypes.Datetime ScalarExprOps.isoDateTimeFormats
            Some(if target = LogicalTypes.Datetime then naive else ScalarExpr.Cast(naive, target, false))
        | _ -> None
