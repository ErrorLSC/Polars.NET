namespace Polars.FSharp.Tests

open Xunit
open Kaminari.Samidare.IR
open Kaminari.Samidare.IR.ScalarExprOps
open Kaminari.Samidare.IR.Passes

/// PredicatePushdown over hand-built plans: how far a predicate moves, and what stops it.
module PredicatePushdownTests =

    let private leftSchema = LogicalSchema.OfFields [ ("k", LogicalTypes.Int32); ("v", LogicalTypes.Int32) ]
    let private rightSchema = LogicalSchema.OfFields [ ("rk", LogicalTypes.Int32); ("w", LogicalTypes.Int32) ]
    let private left = LogicalPlan.Scan(LogicalPlanSource.Slot 0, leftSchema)
    let private right = LogicalPlan.Scan(LogicalPlanSource.Slot 1, rightSchema)

    let private gt name (value: int) = ScalarExpr.Binary(BinaryOp.Gt, col name, ScalarExpr.Literal(LiteralValue.Int32 value))
    let private join how l r =
        LogicalPlan.Join(l, r, [ col "k" ], [ col "rk" ], how, None, JoinKeyCoalescing.Default, false, true)
    let private sum = ScalarExpr.Aggregation(AggKind.Sum, Some(col "v"), false)
    let private windowed = ScalarExpr.Window(sum, [ col "k" ], [], WindowFrame.Partition)

    [<Fact>]
    let ``An inner join takes a predicate down the side that has its columns`` () =
        Assert.Equal(
            join JoinKind.Inner (LogicalPlan.Filter(left, gt "v" 1)) right,
            PredicatePushdown.apply (LogicalPlan.Filter(join JoinKind.Inner left right, gt "v" 1)))
        Assert.Equal(
            join JoinKind.Inner left (LogicalPlan.Filter(right, gt "w" 1)),
            PredicatePushdown.apply (LogicalPlan.Filter(join JoinKind.Inner left right, gt "w" 1)))

    [<Fact>]
    let ``A predicate over both sides of a join stays above it`` () =
        let both = ScalarExpr.Binary(BinaryOp.Gt, col "v", col "w")
        let plan = LogicalPlan.Filter(join JoinKind.Inner left right, both)
        Assert.Equal(plan, PredicatePushdown.apply plan)

    [<Fact>]
    let ``A left join takes only predicates on its left side`` () =
        Assert.Equal(
            join JoinKind.Left (LogicalPlan.Filter(left, gt "v" 1)) right,
            PredicatePushdown.apply (LogicalPlan.Filter(join JoinKind.Left left right, gt "v" 1)))
        let onRight = LogicalPlan.Filter(join JoinKind.Left left right, gt "w" 1)
        Assert.Equal(onRight, PredicatePushdown.apply onRight)

    [<Fact>]
    let ``Semi and anti joins take predicates on their left side`` () =
        for how in [ JoinKind.Semi; JoinKind.Anti ] do
            Assert.Equal(
                join how (LogicalPlan.Filter(left, gt "v" 1)) right,
                PredicatePushdown.apply (LogicalPlan.Filter(join how left right, gt "v" 1)))

    [<Fact>]
    let ``A predicate reading other rows is not pushed`` () =
        let plan = LogicalPlan.Filter(join JoinKind.Inner left right, ScalarExpr.Binary(BinaryOp.Gt, windowed, ScalarExpr.Literal(LiteralValue.Int32 1)))
        Assert.Equal(plan, PredicatePushdown.apply plan)

    [<Fact>]
    let ``A predicate does not pass a filter or added column reading other rows`` () =
        let throughFilter = LogicalPlan.Filter(LogicalPlan.Filter(left, ScalarExpr.Binary(BinaryOp.Gt, windowed, ScalarExpr.Literal(LiteralValue.Int32 1))), gt "v" 1)
        Assert.Equal(throughFilter, PredicatePushdown.apply throughFilter)

        let throughColumn = LogicalPlan.Filter(LogicalPlan.WithColumns(left, [ "t", windowed ]), gt "v" 1)
        Assert.Equal(throughColumn, PredicatePushdown.apply throughColumn)

    [<Fact>]
    let ``A grouping takes predicates on its keys, under the key's own expression, and no others`` () =
        let grouped = LogicalPlan.GroupBy(left, [ ScalarExpr.Alias(col "k", "key") ], [ "s", sum ], None, true)
        Assert.Equal(
            LogicalPlan.GroupBy(LogicalPlan.Filter(left, gt "k" 1), [ ScalarExpr.Alias(col "k", "key") ], [ "s", sum ], None, true),
            PredicatePushdown.apply (LogicalPlan.Filter(grouped, gt "key" 1)))

        let onAggregate = LogicalPlan.Filter(grouped, gt "s" 1)
        Assert.Equal(onAggregate, PredicatePushdown.apply onAggregate)

    [<Fact>]
    let ``A disjunction testing keys in every branch takes what it implies about them past a grouping`` () =
        let grouped = LogicalPlan.GroupBy(left, [ ScalarExpr.Alias(col "k", "key") ], [ "s", sum ], None, true)
        let eq name (value: int) = ScalarExpr.Binary(BinaryOp.Eq, col name, ScalarExpr.Literal(LiteralValue.Int32 value))
        let orOf a b = ScalarExpr.Binary(BinaryOp.Or, a, b)
        let andOf a b = ScalarExpr.Binary(BinaryOp.And, a, b)
        // (key = 1 AND s > 0) OR key = 2 OR key = 1: the keys are 1 or 2, each test once.
        let predicate = orOf (orOf (andOf (eq "key" 1) (gt "s" 0)) (eq "key" 2)) (eq "key" 1)
        let expected =
            LogicalPlan.Filter(
                LogicalPlan.GroupBy(LogicalPlan.Filter(left, orOf (eq "k" 1) (eq "k" 2)), [ ScalarExpr.Alias(col "k", "key") ], [ "s", sum ], None, true),
                predicate)
        let once = PredicatePushdown.apply (LogicalPlan.Filter(grouped, predicate))
        Assert.Equal(expected, once)
        // Optimizing again adds no second copy of the implied filter.
        Assert.Equal(expected, PredicatePushdown.apply once)
        // A branch with nothing on the keys implies nothing.
        let unbounded = LogicalPlan.Filter(grouped, orOf (eq "key" 1) (gt "s" 0))
        Assert.Equal(unbounded, PredicatePushdown.apply unbounded)

    [<Fact>]
    let ``A test every branch of a disjunction makes goes down on its own`` () =
        // (v > 1 AND w > 2) OR (v > 1 AND w > 3): v > 1 filters the left side, the rest stays above the join.
        let branch other = ScalarExpr.Binary(BinaryOp.And, gt "v" 1, gt "w" other)
        let plan = LogicalPlan.Filter(join JoinKind.Inner left right, ScalarExpr.Binary(BinaryOp.Or, branch 2, branch 3))
        let expected = join JoinKind.Inner (LogicalPlan.Filter(left, gt "v" 1)) (LogicalPlan.Filter(right, ScalarExpr.Binary(BinaryOp.Or, gt "w" 2, gt "w" 3)))
        Assert.Equal(expected, PredicatePushdown.apply plan)
        // A branch that is the shared test alone makes the disjunction true: (v > 1) OR (v > 1 AND w > 2) is v > 1.
        let absorbed = LogicalPlan.Filter(join JoinKind.Inner left right, ScalarExpr.Binary(BinaryOp.Or, gt "v" 1, branch 2))
        Assert.Equal(join JoinKind.Inner (LogicalPlan.Filter(left, gt "v" 1)) right, PredicatePushdown.apply absorbed)

    [<Fact>]
    let ``A disjunction over both sides of a join filters each side by what it implies about it`` () =
        // (v > 1 AND w > 2) OR (v > 3 AND w > 4), the shape of TPC-H's Q7 and Q19.
        let both v w = ScalarExpr.Binary(BinaryOp.And, gt "v" v, gt "w" w)
        let pred = ScalarExpr.Binary(BinaryOp.Or, both 1 2, both 3 4)
        let keptLeft = LogicalPlan.Filter(left, ScalarExpr.Binary(BinaryOp.Or, gt "v" 1, gt "v" 3))
        let keptRight = LogicalPlan.Filter(right, ScalarExpr.Binary(BinaryOp.Or, gt "w" 2, gt "w" 4))
        let check kind l r =
            let once = PredicatePushdown.apply (LogicalPlan.Filter(join kind left right, pred))
            Assert.Equal(LogicalPlan.Filter(join kind l r, pred), once)
            Assert.Equal(once, PredicatePushdown.apply once)
        check JoinKind.Inner keptLeft keptRight
        // An unmatched left row passes with a null right side, so nothing is known of the right one's rows.
        check JoinKind.Left keptLeft right
        // Beside another filter it keeps its place, however often the pass runs.
        let once = PredicatePushdown.apply (LogicalPlan.Filter(LogicalPlan.Filter(join JoinKind.Inner left right, pred), ScalarExpr.Binary(BinaryOp.Gt, col "v", col "w")))
        Assert.Equal(once, PredicatePushdown.apply once)

    [<Fact>]
    let ``Sort and distinct let a predicate through, a distinct only on its subset`` () =
        let order = [ { SortOrder.Expr = col "k"; Descending = false; NullsLast = false } ]
        Assert.Equal(
            LogicalPlan.Sort(LogicalPlan.Filter(left, gt "v" 1), order),
            PredicatePushdown.apply (LogicalPlan.Filter(LogicalPlan.Sort(left, order), gt "v" 1)))

        let distinct subset = LogicalPlan.Distinct(left, subset, DistinctKeep.First, true)
        Assert.Equal(
            LogicalPlan.Distinct(LogicalPlan.Filter(left, gt "k" 1), Some [ "k" ], DistinctKeep.First, true),
            PredicatePushdown.apply (LogicalPlan.Filter(distinct (Some [ "k" ]), gt "k" 1)))
        let offSubset = LogicalPlan.Filter(distinct (Some [ "k" ]), gt "v" 1)
        Assert.Equal(offSubset, PredicatePushdown.apply offSubset)

    [<Fact>]
    let ``Lists taken apart let a predicate through that reads no item`` () =
        let listed = LogicalPlan.Scan(LogicalPlanSource.Slot 0, LogicalSchema.OfFields [ ("k", LogicalTypes.Int32); ("l", LogicalType.ListOf LogicalTypes.Int32); ("m", LogicalType.ListOf LogicalTypes.Int32) ])
        for keepsUnmatched in [ false; true ] do
            let exploded input = LogicalPlan.Explode(input, [ "l"; "m" ], keepsUnmatched, keepsUnmatched)
            Assert.Equal(exploded (LogicalPlan.Filter(listed, gt "k" 1)), PredicatePushdown.apply (LogicalPlan.Filter(exploded listed, gt "k" 1)))
            for ofItems in [ gt "l" 1; gt "m" 1; ScalarExpr.Binary(BinaryOp.Gt, col "k", col "m") ] do
                let plan = LogicalPlan.Filter(exploded listed, ofItems)
                Assert.Equal(plan, PredicatePushdown.apply plan)

    [<Fact>]
    let ``Optimizing again changes nothing: filters at one depth keep their order`` () =
        // Subplans optimized a different number of times must stay equal, or they are not recognized as common.
        let stacked = LogicalPlan.Filter(LogicalPlan.Filter(left, gt "v" 1), gt "v" 2)
        Assert.Equal(stacked, PredicatePushdown.apply stacked)

        let overJoin = LogicalPlan.Filter(LogicalPlan.Filter(join JoinKind.Inner left right, gt "v" 1), gt "v" 2)
        let once = PredicatePushdown.apply overJoin
        Assert.Equal(once, PredicatePushdown.apply once)
