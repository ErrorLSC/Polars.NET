namespace Polars.FSharp.Tests

open Xunit
open Kaminari.Samidare.IR
open Kaminari.Samidare.IR.ScalarExprOps
open Kaminari.Samidare.IR.Passes

/// OuterJoinSimplification over hand-built plans: which left joins become inner joins.
module OuterJoinSimplificationTests =

    let private factSchema = LogicalSchema.OfFields [ ("f_k", LogicalTypes.Int32); ("f_t", LogicalTypes.Int32) ]
    let private returnSchema = LogicalSchema.OfFields [ ("r_k", LogicalTypes.Int32); ("r_x", LogicalTypes.Int32) ]
    let private dimSchema = LogicalSchema.OfFields [ ("d_k", LogicalTypes.Int32) ]

    let private facts = LogicalPlan.Scan(LogicalPlanSource.Slot 0, factSchema)
    let private returns = LogicalPlan.Scan(LogicalPlanSource.Slot 1, returnSchema)
    let private dims = LogicalPlan.Scan(LogicalPlanSource.Slot 2, dimSchema)

    let private join how nullsEqual left right leftKey rightKey =
        LogicalPlan.Join(left, right, [ col leftKey ], [ col rightKey ], how, None, JoinKeyCoalescing.KeepBoth, nullsEqual, true)

    let private left = join JoinKind.Left false facts returns "f_k" "r_k"
    let private inner = join JoinKind.Inner false facts returns "f_k" "r_k"

    [<Fact>]
    let ``An inner join on a right column makes the left join inner`` () =
        let plan = join JoinKind.Inner false left dims "r_x" "d_k"

        Assert.Equal(join JoinKind.Inner false inner dims "r_x" "d_k", OuterJoinSimplification.apply plan)

    [<Fact>]
    let ``An inner join on a left column keeps the left join`` () =
        let plan = join JoinKind.Inner false left dims "f_t" "d_k"
        Assert.Equal(plan, OuterJoinSimplification.apply plan)

    [<Fact>]
    let ``A null-safe inner join keeps the left join`` () =
        let plan = join JoinKind.Inner true left dims "r_x" "d_k"
        Assert.Equal(plan, OuterJoinSimplification.apply plan)

    [<Fact>]
    let ``A left join above keeps the left join`` () =
        let plan = join JoinKind.Left false left dims "r_x" "d_k"
        Assert.Equal(plan, OuterJoinSimplification.apply plan)

    let private daySchema = LogicalSchema.OfFields [ ("t_k", LogicalTypes.Int32) ]
    let private days = LogicalPlan.Scan(LogicalPlanSource.Slot 3, daySchema)

    [<Fact>]
    let ``An inner join on a right column beyond an inner join and a filter makes the left join inner`` () =
        let between left = LogicalPlan.Filter(join JoinKind.Inner false left days "f_t" "t_k", ScalarExpr.Binary(BinaryOp.Gt, col "f_t", lit 1))
        let plan = join JoinKind.Inner false (between left) dims "r_x" "d_k"

        Assert.Equal(join JoinKind.Inner false (between inner) dims "r_x" "d_k", OuterJoinSimplification.apply plan)

    [<Fact>]
    let ``A filter between that reads other rows or may fail keeps the left join`` () =
        let overOthers = ScalarExpr.Binary(BinaryOp.Gt, col "f_t", ScalarExpr.Aggregation(AggKind.Mean, Some(col "f_t"), false))
        let failing = ScalarExpr.Binary(BinaryOp.Gt, ScalarExprOps.checkedNarrow LogicalTypes.Int8 ScalarExprOps.unguarded (col "f_t"), lit 1)
        for predicate in [ overOthers; failing ] do
            let plan = join JoinKind.Inner false (LogicalPlan.Filter(left, predicate)) dims "r_x" "d_k"
            Assert.Equal(plan, OuterJoinSimplification.apply plan)

    [<Fact>]
    let ``An inner join between whose key may fail keeps the left join`` () =
        let failingKey = ScalarExprOps.checkedNarrow LogicalTypes.Int8 ScalarExprOps.unguarded (col "f_t")
        let between = LogicalPlan.Join(left, days, [ failingKey ], [ col "t_k" ], JoinKind.Inner, None, JoinKeyCoalescing.KeepBoth, false, true)
        let plan = join JoinKind.Inner false between dims "r_x" "d_k"
        Assert.Equal(plan, OuterJoinSimplification.apply plan)
