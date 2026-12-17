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
        Assert.Equal(LogicalTypes.Int32, SchemaInference.wider LogicalTypes.Int32 LogicalTypes.Int64)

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
