namespace Polars.FSharp.Tests

open Apache.Arrow
open Apache.Arrow.Types
open Xunit
open Kaminari.Samidare.IR

/// The scales the IR infers for decimals that come from more than one place (a union's sides, a choice's branches, a
/// fallback): the larger, also for the fields of structs and the elements of lists. A product or quotient is widened to
/// what the IR reports, so a scale below a value's would round it away.
module DecimalScaleInferenceTests =

    let private dec p s = LogicalTypes.decimalOf p s
    let private arrowOf (t: LogicalType) = match t with LogicalType.Arrow a -> a | other -> failwithf "not Arrow: %A" other
    let private structOf (t: LogicalType) = LogicalType.Arrow(StructType([ Field("a", arrowOf t, true); Field("b", Int32Type.Default, true) ]))
    let private listOf (t: LogicalType) = LogicalType.Arrow(ListType(Field("item", arrowOf t, true)))

    [<Fact>]
    let ``Decimals of two scales hold both`` () =
        Assert.Equal(dec 38 4, SchemaInference.wider (dec 15 2) (dec 38 4))
        Assert.Equal(dec 15 4, SchemaInference.wider (dec 15 4) (dec 7 2))
        Assert.Equal(structOf (dec 38 4), SchemaInference.wider (structOf (dec 15 2)) (structOf (dec 38 4)))
        Assert.Equal(listOf (dec 38 4), SchemaInference.wider (listOf (dec 15 2)) (listOf (dec 38 4)))
        Assert.Equal(LogicalType.ListOf(dec 38 4), SchemaInference.wider (LogicalType.ListOf(dec 15 2)) (LogicalType.ListOf(dec 38 4)))
        Assert.Equal(
            LogicalType.StructOf [ "a", dec 38 4 ],
            SchemaInference.wider (LogicalType.StructOf [ "a", dec 15 2 ]) (LogicalType.StructOf [ "a", dec 38 4 ]))
        // Other types: the first.
        Assert.Equal(LogicalTypes.Float64, SchemaInference.wider LogicalTypes.Float64 LogicalTypes.Int64)

    [<Fact>]
    let ``Integers of two types take one that holds both`` () =
        let both a b expected =
            Assert.Equal(expected, SchemaInference.wider a b)
            Assert.Equal(expected, SchemaInference.wider b a)
        both LogicalTypes.Int32 LogicalTypes.Int64 LogicalTypes.Int64
        both LogicalTypes.UInt8 LogicalTypes.UInt32 LogicalTypes.UInt32
        both LogicalTypes.UInt32 LogicalTypes.Int64 LogicalTypes.Int64
        both LogicalTypes.UInt32 LogicalTypes.Int32 LogicalTypes.Int64
        both LogicalTypes.UInt32 LogicalTypes.Int8 LogicalTypes.Int64
        both LogicalTypes.UInt8 LogicalTypes.Int8 LogicalTypes.Int16
        both LogicalTypes.UInt16 LogicalTypes.Int16 LogicalTypes.Int32
        // None holds these: the first.
        Assert.Equal(LogicalTypes.UInt64, SchemaInference.wider LogicalTypes.UInt64 LogicalTypes.Int64)
        Assert.Equal(LogicalTypes.Int64, SchemaInference.wider LogicalTypes.Int64 LogicalTypes.UInt64)

    /// A count is a UInt32, as the engine's; beside a signed integer the type holds both. A total has the type it is added in.
    [<Fact>]
    let ``Counts and totals infer the types they are computed in`` () =
        let schema =
            LogicalSchema.OfFields [ ("d", dec 15 2); ("s", LogicalTypes.Int16); ("b", LogicalTypes.Boolean); ("i", LogicalTypes.Int32); ("l", LogicalTypes.Int64) ]
        let infer = SchemaInference.inferScalarType schema
        let column = ScalarExpr.Column
        let sum name = ScalarExpr.Aggregation(AggKind.Sum, Some(column name), false)
        let len = ScalarExpr.Aggregation(AggKind.Len, None, false)
        let minusOne = ScalarExpr.Literal(LiteralValue.Int64 -1L)
        Assert.Equal(LogicalTypes.UInt32, infer len)
        Assert.Equal(LogicalTypes.UInt32, infer (ScalarExpr.Aggregation(AggKind.Count, Some(column "d"), false)))
        Assert.Equal(LogicalTypes.Int64, infer (ScalarExpr.Coalesce [ len; minusOne ]))
        Assert.Equal(LogicalTypes.Int64, infer (ScalarExpr.Conditional(column "b", len, column "l")))
        Assert.Equal(LogicalTypes.Int64, infer (ScalarExpr.Binary(BinaryOp.Subtract, len, column "i")))
        Assert.Equal(dec 38 2, infer (sum "d"))
        Assert.Equal(dec 38 2, infer (ScalarExpr.Aggregation(AggKind.SumOrNull, Some(column "d"), false)))
        Assert.Equal(LogicalTypes.Int64, infer (sum "s"))
        Assert.Equal(LogicalTypes.UInt32, infer (sum "b"))
        Assert.Equal(LogicalTypes.Int32, infer (sum "i"))

    [<Fact>]
    let ``Choices, fallbacks and unions infer the larger scale`` () =
        let schema = LogicalSchema.OfFields [ ("p", dec 15 2); ("q", dec 38 4); ("c", LogicalTypes.Boolean) ]
        let infer = SchemaInference.inferScalarType schema
        let p, q = ScalarExpr.Column "p", ScalarExpr.Column "q"
        Assert.Equal(dec 38 4, infer (ScalarExpr.Conditional(ScalarExpr.Column "c", p, q)))
        Assert.Equal(dec 38 4, infer (ScalarExpr.Coalesce [ p; q ]))
        Assert.Equal(dec 38 4, infer (ScalarExpr.Binary(BinaryOp.Add, p, q)))
        Assert.Equal(dec 38 3, infer (ScalarExpr.Literal(LiteralValue.Decimal 0.125m)))
        let scan slot = LogicalPlan.Scan(LogicalPlanSource.Slot slot, schema)
        let union = LogicalPlan.Union(LogicalPlan.Project(scan 0, [ "v", p ]), LogicalPlan.Project(scan 1, [ "v", q ]), true)
        Assert.Equal(dec 38 4, (SchemaInference.inferPlanSchema union).TryFindField("v").Value.DataType)
