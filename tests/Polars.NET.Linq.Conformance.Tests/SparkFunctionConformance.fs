/// Contract (SEMANTICS.md, Casts, Checked rescale; Date and time): the nodes the SQL frontends bind conversions to.
/// CheckedRescale is ANSI SQL's CAST to a decimal: rounded half away from zero at the target's scale, failing with
/// Overflow beyond its precision on a guarded row, null elsewhere. CheckedCast fails with InvalidCast, naming the
/// value, on a guarded row that does not convert. DtInZone reads an instant as a zone's wall clock.
module Polars.NET.Linq.Conformance.Tests.SparkFunctionConformance

open System
open Xunit
open Kaminari.Samidare.IR

type RD = { K: int64; D: Nullable<decimal> }

/// The overflow of a decimal that does not fit its target, as the checked kernels name it.
let private decimalOverflow (value: string) (precision: int) (scale: int) =
    $"The decimal {value} does not fit Decimal({precision}, {scale}), the type the query gives it ({precision - scale} integer digits and {scale} places), "
    + "where System.Decimal holds up to 7.9e28: the engine's decimals are fixed-point. Compute it as a double, or scale the values down first."
let private rescale p s guard value = ScalarExprOps.checkedRescale (LogicalTypes.decimalOf p s) guard value
let private asDecimal p s e = ScalarExpr.Cast(e, LogicalTypes.decimalOf p s, false)

let private rows: RD array =
    [|
        { K = 1L; D = Nullable 2.5m }
        { K = 2L; D = Nullable -2.5m }
        { K = 3L; D = Nullable 2.4999m }
        { K = 4L; D = Nullable() }
        { K = 5L; D = Nullable 99.9949m }
    |]

[<Fact>]
let ``CheckedRescale rounds half away from zero at the target's scale`` () =
    let t = Tables()
    let d = asDecimal 6 4 (col "D")
    let plan = project (t.Scan rows) [ "r0", rescale 3 0 ScalarExprOps.unguarded d; "r2", rescale 4 2 ScalarExprOps.unguarded d; "up", rescale 9 6 ScalarExprOps.unguarded d ]
    Conformance.rowsInOrder t plan [
        [ 3m; 2.50m; 2.500000m ]
        [ -3m; -2.50m; -2.500000m ]
        [ 2m; 2.50m; 2.499900m ]
        [ null; null; null ]
        [ 100m; 99.99m; 99.994900m ]
    ]

[<Fact>]
let ``CheckedRescale fails beyond the target's precision on a guarded row only`` () =
    let d = asDecimal 6 4 (col "D")
    for plan, message in [ (fun (t: Tables) -> project (t.Scan rows) [ "r", rescale 2 0 ScalarExprOps.unguarded d ]), decimalOverflow "99.9949" 2 0
                           // 99.9949 rounds to 99.995 at scale 3: five digits, beyond DECIMAL(4, 3).
                           (fun (t: Tables) -> project (t.Scan rows) [ "r", rescale 4 3 ScalarExprOps.unguarded d ]), decimalOverflow "99.9949" 4 3 ] do
        let t = Tables()
        Conformance.raises<OverflowException> t (plan t) message
        let t2 = Tables()
        Conformance.raises<OverflowException> t2 (LogicalOptimizer.optimize (plan t2)) message
    let t = Tables()
    let small = bin BinaryOp.Lt (ScalarExpr.Unary(UnaryOp.Abs, col "D")) (ScalarExpr.Literal(LiteralValue.Decimal 10m))
    let guarded = RaisingGuards.ofExpr (ScalarExpr.Conditional(small, rescale 2 0 ScalarExprOps.unguarded d, ScalarExpr.Literal(LiteralValue.Null(LogicalTypes.decimalOf 2 0))))
    Conformance.rowsInOrder t (project (t.Scan rows) [ "r", guarded ]) [ [ 3m ]; [ -3m ]; [ 2m ]; [ null ]; [ null ] ]

type TZ = { K: int64; T: Nullable<DateTimeOffset> }

[<Fact>]
let ``DtInZone reads an instant as the zone's wall clock`` () =
    let t = Tables()
    let instants: TZ array =
        [|
            { K = 1L; T = Nullable(DateTimeOffset(2021, 3, 5, 4, 0, 0, TimeSpan.Zero)) }
            // Daylight saving time in Los Angeles: UTC-7.
            { K = 2L; T = Nullable(DateTimeOffset(2021, 7, 1, 6, 30, 0, TimeSpan.Zero)) }
            { K = 3L; T = Nullable() }
        |]
    let inZone zone = ScalarExpr.Function(ScalarFunction.DtInZone zone, [ col "T" ], LogicalTypes.Datetime)
    let la = inZone "America/Los_Angeles"
    let plan =
        project (t.Scan instants) [
            "d", ScalarExpr.Function(ScalarFunction.DtDay, [ la ], LogicalTypes.Int32)
            "h", ScalarExpr.Function(ScalarFunction.DtHour, [ la ], LogicalTypes.Int32)
            "utc", ScalarExpr.Function(ScalarFunction.DtHour, [ inZone "UTC" ], LogicalTypes.Int32)
        ]
    Conformance.rowsInOrder t plan [ [ 4; 20; 4 ]; [ 30; 23; 6 ]; [ null; null; null ] ]

type CT = { K: int64; S: string }

let private invalidCast = ScalarExprOps.checkedCast LogicalTypes.Int32

[<Fact>]
let ``CheckedCast converts, and fails naming the value that does not convert`` () =
    let t = Tables()
    let texts: CT array = [| { K = 1L; S = "12" }; { K = 2L; S = null }; { K = 3L; S = "-7" } |]
    Conformance.rowsInOrder t (project (t.Scan texts) [ "v", invalidCast ScalarExprOps.unguarded (col "S") ]) [ [ 12L ]; [ null ]; [ -7L ] ]
    let bad: CT array = [| { K = 1L; S = "12" }; { K = 2L; S = "x1" } |]
    for plan in [ (fun (t: Tables) -> project (t.Scan bad) [ "v", invalidCast ScalarExprOps.unguarded (col "S") ]); (fun t -> LogicalOptimizer.optimize (project (t.Scan bad) [ "v", invalidCast ScalarExprOps.unguarded (col "S") ])) ] do
        let t = Tables()
        // Each engine says it in its own words: the managed one also what converts, and what to write instead.
        Conformance.raisesEach<InvalidCastException> t (plan t) (fun engine ->
            if engine :? InazumaEngine then
                "The text 'x1' is no Int32: a whole number converts, as 12, 1e3 or 1.0 (to round a number with places, cast it to DOUBLE first; TRY_CAST gives null instead): checked_cast(col(\"S\"), true)"
            else
                "The value \"x1\" of type str cannot be converted to i32.")
    // Off its guard a value is never converted.
    let t2 = Tables()
    let guarded = RaisingGuards.ofExpr (ScalarExpr.Conditional(bin BinaryOp.Eq (col "K") (i64 1L), invalidCast ScalarExprOps.unguarded (col "S"), ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Int32)))
    Conformance.rowsInOrder t2 (project (t2.Scan bad) [ "v", guarded ]) [ [ 12L ]; [ null ] ]
