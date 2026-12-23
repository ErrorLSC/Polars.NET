module Polars.NET.Linq.Conformance.Tests.DecimalConformance

open System
open Xunit
open Kaminari.Samidare.IR
open Polars.NET.Core.Linq.Backend

/// Decimal arithmetic, casts and comparisons (SEMANTICS.md, Decimals): the scale of a result, its rounding, and what a
/// value without room in its type gives.

type D = { A: Nullable<decimal>; B: Nullable<decimal>; I: Nullable<int> }

let private rows: D array =
    [|
        { A = Nullable 0.05m; B = Nullable 0.50m; I = Nullable 2 }
        { A = Nullable 0.15m; B = Nullable 0.50m; I = Nullable -7 }
        { A = Nullable -0.05m; B = Nullable 0.50m; I = Nullable 3 }
        { A = Nullable 1234567.89m; B = Nullable -8.25m; I = Nullable 1000 }
        { A = Nullable(); B = Nullable 1.00m; I = Nullable() }
    |]

let private decimalLiteral (v: decimal) = ScalarExpr.Literal(LiteralValue.Decimal v)
let private cast strict target e = ScalarExpr.Cast(e, target, strict)
let private dec p s = LogicalTypes.decimalOf p s
let private a = cast false (dec 15 2) (col "A")
let private b = cast false (dec 15 2) (col "B")
let private b4 = cast false (dec 15 4) (col "B")

[<Fact>]
let ``Decimal arithmetic keeps the larger scale and rounds half to even`` () =
    let t = Tables()
    let plan =
        project (t.Scan rows) [
            "sum", bin BinaryOp.Add a b4
            "difference", bin BinaryOp.Subtract (decimalLiteral 1m) a
            "product", bin BinaryOp.Multiply a b
            "quotient", bin BinaryOp.Divide a b
            "with an integer", bin BinaryOp.Multiply a (col "I")
            "negated", ScalarExpr.Unary(UnaryOp.Negate, a)
        ]
    Conformance.rowsInOrder t plan [
        [ 0.55m; 0.95m; 0.02m; 0.10m; 0.10m; -0.05m ]
        [ 0.65m; 0.85m; 0.08m; 0.30m; -1.05m; -0.15m ]
        [ 0.45m; 1.05m; -0.02m; -0.10m; -0.15m; 0.05m ]
        [ 1234559.64m; -1234566.89m; -10185185.09m; -149644.59m; 1234567890.00m; -1234567.89m ]
        [ null; null; null; null; null; null ]
    ]

let private round mode (digits: int) e = fn (ScalarFunction.Round mode) [ e; ScalarExpr.Literal(LiteralValue.Int32 digits) ]

[<Fact>]
let ``A rounded decimal keeps its scale`` () =
    let t = Tables()
    let plan =
        project (t.Scan rows) [
            "even", round RoundMode.HalfToEven 1 a
            "away", round RoundMode.HalfAwayFromZero 1 a
            "cut", round RoundMode.ToZero 1 a
            "whole", round RoundMode.HalfAwayFromZero 0 b
            "as it is", round RoundMode.HalfAwayFromZero 5 a
        ]
    Conformance.rowsInOrder t plan [
        [ 0m; 0.1m; 0m; 1m; 0.05m ]
        [ 0.2m; 0.2m; 0.1m; 1m; 0.15m ]
        [ 0m; -0.1m; 0m; 1m; -0.05m ]
        [ 1234567.9m; 1234567.9m; 1234567.8m; -8m; 1234567.89m ]
        [ null; null; null; 1m; null ]
    ]

/// Rounding may carry into a digit more: 9.99, of 3 digits, is 10.00.
[<Fact>]
let ``A decimal that loses places has a digit more, in the engine's type too`` () =
    let t = Tables()
    let modes = [ "even", RoundMode.HalfToEven; "away", RoundMode.HalfAwayFromZero; "cut", RoundMode.ToZero ]
    let values = [ "small", dec 3 2; "full", dec 38 2; "whole", dec 5 0 ]
    let plan =
        project (t.Scan [| { A = Nullable 9.99m; B = Nullable(); I = Nullable() } |]) [
            for value, target in values do
                let e = cast false target (col "A")
                for mode, m in modes do
                    for digits in 0 .. 3 -> $"{value}, {mode} to {digits}", round m digits e
                yield $"{value}, floor", fn ScalarFunction.Floor [ e ]
                yield $"{value}, ceil", fn ScalarFunction.Ceil [ e ]
        ]
    let expected = PolarsPhysicalLowerer.SchemaOfLazyFrame(PolarsPhysicalLowerer.LowerPlan(t.Sources, plan)).Fields
    let actual = (SchemaInference.inferPlanSchema plan).Fields
    Assert.Equal<(string * string) list>([ for f in expected -> f.Name, f.DataType.Display ], [ for f in actual -> f.Name, f.DataType.Display ])
    let carried = project (t.Scan [| { A = Nullable 9.99m; B = Nullable(); I = Nullable() } |]) [ "x", round RoundMode.HalfAwayFromZero 1 (cast false (dec 3 2) (col "A")) ]
    Conformance.rowsInOrder t carried [ [ 10m ] ]

[<Fact>]
let ``A product widened to the places of both operands is exact`` () =
    let t = Tables()
    let wide = dec 38 4
    let sql = bin BinaryOp.Multiply (cast false wide a) (cast false wide (bin BinaryOp.Subtract (decimalLiteral 1m) b)) |> cast true (dec 32 4) |> cast false wide
    let linq = bin BinaryOp.Multiply (cast true wide a) (bin BinaryOp.Subtract (decimalLiteral 1m) b)
    let plan = project (t.Scan rows) [ "sql", sql; "linq", linq ]
    Conformance.rowsInOrder t plan [
        for v in [ box 0.0250m; 0.0750m; -0.0250m; 11419752.9825m; null ] -> [ v; v ]
    ]

[<Fact>]
let ``A cast to a decimal or an integer without room for the value is null`` () =
    let t = Tables()
    let plan =
        project (t.Scan rows) [
            "places", cast false (dec 15 1) a
            "digits", cast false (dec 3 2) a
            "integer", cast false LogicalTypes.Int16 a
            "of an integer", cast false (dec 5 2) (col "I")
        ]
    Conformance.rowsInOrder t plan [
        [ 0.0m; 0.05m; 0L; 2.00m ]
        [ 0.2m; 0.15m; 0L; -7.00m ]
        [ 0.0m; -0.05m; 0L; 3.00m ]
        [ 1234567.9m; null; null; null ]
        [ null; null; null; null ]
    ]

/// A of 38 digits (without places), whose values have none left at a larger scale.
let private large = bin BinaryOp.Multiply (cast false (dec 38 0) (col "I")) (cast false (dec 38 0) (decimalLiteral 10000000000000000000000000000m))

[<Fact>]
let ``Decimals of two scales compare by value, however many digits`` () =
    let t = Tables()
    let huge = bin BinaryOp.Multiply large (cast false (dec 38 0) (decimalLiteral 1000000m)) // 2e34 to 1e37: beyond 38 digits at 4 places
    let plan =
        project (t.Scan rows) [
            "lt", bin BinaryOp.Lt a b4
            "gt", bin BinaryOp.Gt huge b4
            "eq", bin BinaryOp.Eq huge b4
            "integer", bin BinaryOp.GtEq (col "I" |> cast false (dec 10 0)) a
        ]
    Conformance.rowsInOrder t plan [
        [ true; true; false; true ]
        [ true; false; false; false ]
        [ true; true; false; true ]
        [ false; true; false; false ]
        [ null; null; null; null ]
    ]

[<Fact>]
let ``Branches and operands of two scales have the larger`` () =
    let t = Tables()
    let positive = bin BinaryOp.Gt (col "I") (ScalarExpr.Literal(LiteralValue.Int32 0))
    let plan =
        project (t.Scan rows) [
            "case", bin BinaryOp.Multiply (ScalarExpr.Conditional(positive, a, b4)) (decimalLiteral 0.5m)
            "coalesce", bin BinaryOp.Multiply (ScalarExpr.Coalesce [ a; b4 ]) (decimalLiteral 0.05m)
        ]
    Conformance.rowsInOrder t plan [
        [ 0.0250m; 0.0025m ]
        [ 0.2500m; 0.0075m ]
        [ -0.0250m; -0.0025m ]
        [ 617283.9450m; 61728.3945m ]
        [ 0.5000m; 0.0500m ]
    ]
