namespace Kaminari.Samidare.Sql

open Kaminari.Samidare.IR

/// IR expressions of functions that mean the same to the SQL binder and to the Spark expression profile: each profile
/// checks its own arguments and types, and builds the value here.
module internal SqlFunctions =

    let private lit (v: LiteralValue) = ScalarExpr.Literal v
    let private i32 (n: int) = lit (LiteralValue.Int32 n)
    let private i64 (n: int64) = lit (LiteralValue.Int64 n)
    let private str (s: string) = lit (LiteralValue.String s)
    let private fn (f: ScalarFunction) (args: ScalarExpr list) (t: LogicalType) = ScalarExpr.Function(f, args, t)
    let private cast (e: ScalarExpr) (t: LogicalType) = ScalarExpr.Cast(e, t, false)
    let private bin (op: BinaryOp) (a: ScalarExpr) (b: ScalarExpr) = ScalarExpr.Binary(op, a, b)
    let private isNull (e: ScalarExpr) = ScalarExpr.Unary(UnaryOp.IsNull, e)

    /// The days of a date since 1970-01-01.
    let daysOf (date: ScalarExpr) = cast date LogicalTypes.Int32

    /// The date this many days after 1970-01-01.
    let dateOfDays (days: ScalarExpr) = cast days LogicalTypes.Date

    /// A part of a date (its year, month, day ...) as an INTEGER.
    let datePart (f: ScalarFunction) (e: ScalarExpr) = cast (fn f [ e ] LogicalTypes.Int32) LogicalTypes.Int32

    /// A format of DuckDB's strftime as one of chrono's, which ScalarFunction.StrFTime takes; the specifier there is no form for otherwise. `offset` and `zone` are what
    /// %z and %Z write (of a timestamp without a zone +00 and nothing); None where they are not one for all rows, which refuses them.
    let chronoFormat (offset: string option) (zone: string option) (format: string) : Result<string, string> =
        let out = System.Text.StringBuilder()
        let rec go (i: int) =
            if i >= format.Length then Ok(out.ToString())
            elif format.[i] <> '%' then
                out.Append format.[i] |> ignore
                go (i + 1)
            else
                let unpadded = i + 1 < format.Length && format.[i + 1] = '-'
                let at = if unpadded then i + 2 else i + 1
                let put (specifiers: string) =
                    out.Append specifiers |> ignore
                    go (at + 1)
                match (if at < format.Length then format.[at] else '\000'), unpadded with
                | ('d' | 'm' | 'y' | 'H' | 'I' | 'M' | 'S' | 'j' as c), true -> put $"%%-{c}"
                | ('a' | 'A' | 'b' | 'B' | 'd' | 'm' | 'y' | 'Y' | 'G' | 'H' | 'I' | 'p' | 'M' | 'S' | 'j' | 'u' | 'w' | 'U' | 'W' | 'V' | '%' as c), false -> put $"%%{c}"
                | 'h', false -> put "%b"
                | 'c', false -> put "%Y-%m-%d %H:%M:%S"
                | 'x', false -> put "%Y-%m-%d"
                | ('X' | 'T'), false -> put "%H:%M:%S"
                | 'g', false -> put "%3f"
                | 'f', false -> put "%6f"
                | 'n', false -> put "%9f"
                | 'z', false when offset.IsSome -> put offset.Value
                | 'Z', false when zone.IsSome -> put zone.Value
                | _ -> Error(format.Substring(i, min 2 (format.Length - i)))
        go 0

    /// The first day of a date's `YEAR`, `QUARTER`, `MONTH` or `WEEK` (its Monday); None for another unit.
    let truncateDate (unit: string) (date: ScalarExpr) : ScalarExpr option =
        let back (f: ScalarFunction) = dateOfDays (bin BinaryOp.Subtract (daysOf date) (bin BinaryOp.Subtract (datePart f date) (i32 1)))
        match unit with
        | "YEAR" -> Some(back ScalarFunction.DtOrdinalDay)
        | "MONTH" -> Some(back ScalarFunction.DtDay)
        | "WEEK" -> Some(back ScalarFunction.DtWeekday)
        | "QUARTER" ->
            let monthStart = back ScalarFunction.DtDay
            let intoQuarter = bin BinaryOp.Modulo (bin BinaryOp.Subtract (datePart ScalarFunction.DtMonth date) (i32 1)) (i32 3)
            let back' (months: int) = fn ScalarFunction.DtOffsetMonths [ monthStart; i32 -months ] LogicalTypes.Date
            Some(
                ScalarExpr.Conditional(bin BinaryOp.Eq intoQuarter (i32 0), monthStart,
                    ScalarExpr.Conditional(bin BinaryOp.Eq intoQuarter (i32 1), back' 1, back' 2)))
        | _ -> None

    /// The whole number at or below (`floor`) or at or above a DECIMAL(p, s), and its type, DECIMAL(p - s + 1, 0).
    let wholeDecimal (floor: bool) (e: ScalarExpr) (p: int) (s: int) : ScalarExpr * LogicalType =
        let t = SqlTypes.decimal (min SqlTypes.maxPrecision (p - s + 1), 0)
        // The nearest whole number (the engine's cast rounds), then one step down (floor) or up (ceil) where it lies on
        // the other side; compared at the value's scale, one digit wider.
        let whole = cast e t
        let wider = SqlTypes.decimal (min SqlTypes.maxPrecision (p + 1), s)
        let past = bin (if floor then BinaryOp.Gt else BinaryOp.Lt) (cast whole wider) (cast e wider)
        if p + 1 <= SqlTypes.maxPrecision || s = 0 then
            let step = bin (if floor then BinaryOp.Subtract else BinaryOp.Add) (cast whole wider) (ScalarExpr.Cast(lit (LiteralValue.Decimal 1m), wider, false))
            ScalarExpr.Conditional(past, cast step t, whole), t
        else
            // No digit to spare at the widest precision: a value rounded to the next power of ten does not fit the
            // value's own type (the comparison is null), and lies past the value on the side it was rounded to; the step
            // is taken among whole numbers.
            let zero = ScalarExpr.Cast(lit (LiteralValue.Decimal 0m), t, false)
            let past = ScalarExpr.Coalesce [ past; bin (if floor then BinaryOp.Gt else BinaryOp.Lt) whole zero ]
            let step = bin (if floor then BinaryOp.Subtract else BinaryOp.Add) whole (ScalarExpr.Cast(lit (LiteralValue.Decimal 1m), t, false))
            ScalarExpr.Conditional(past, cast step t, whole), t

    /// The greatest (or least) of values of one type: nulls are skipped (null when all are), and NaN is above every
    /// number, as the engine's comparisons order it.
    let extreme (greatest: bool) (values: ScalarExpr list) : ScalarExpr =
        let pick (a: ScalarExpr) (b: ScalarExpr) =
            let ordered = ScalarExpr.Conditional(bin (if greatest then BinaryOp.GtEq else BinaryOp.LtEq) a b, a, b)
            ScalarExpr.Conditional(isNull a, b, ScalarExpr.Conditional(isNull b, a, ordered))
        values |> List.reduce pick

    /// Texts joined with a separator between them: null ones are skipped (all null: the empty text).
    let joinedSkippingNulls (separator: string) (items: ScalarExpr list) : ScalarExpr =
        let joined =
            items
            |> List.fold
                (fun (acc: ScalarExpr) (x: ScalarExpr) ->
                    ScalarExpr.Conditional(isNull x, acc,
                        ScalarExpr.Conditional(isNull acc, x, bin BinaryOp.StringConcat (bin BinaryOp.StringConcat acc (str separator)) x)))
                (lit (LiteralValue.Null LogicalTypes.String))
        ScalarExpr.Coalesce [ joined; str "" ]

    /// A text of exactly `n` characters: padded with the character `pad` at its start (or end), a longer one cut to
    /// its first n characters.
    let padded (atStart: bool) (s: ScalarExpr) (n: int) (pad: string) : ScalarExpr =
        let cut = fn ScalarFunction.Slice [ s; i64 0L; i64 (int64 n) ] LogicalTypes.String
        let filled = fn (if atStart then ScalarFunction.PadStart else ScalarFunction.PadEnd) [ s; i32 n; str pad ] LogicalTypes.String
        let long = bin BinaryOp.GtEq (cast (fn ScalarFunction.LenChars [ s ] LogicalTypes.UInt32) LogicalTypes.Int64) (i64 (int64 n))
        ScalarExpr.Conditional(long, cut, filled)
