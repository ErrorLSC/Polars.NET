namespace Polars.FSharp.Tests

open Xunit
open Kaminari.Samidare.IR
open Kaminari.Samidare.IR.ScalarExprOps
open Kaminari.Samidare.IR.Passes

/// GroupOrderRelaxation over hand-built plans: which order guarantees it drops, and which it must keep.
module GroupOrderRelaxationTests =

    let private schema = LogicalSchema.OfFields [ ("k", LogicalTypes.Int32); ("v", LogicalTypes.Int32) ]
    let private scan = LogicalPlan.Scan(LogicalPlanSource.Empty, schema)
    let private sum = ScalarExpr.Aggregation(AggKind.Sum, Some(col "v"), false)
    let private first = ScalarExpr.Aggregation(AggKind.First, Some(col "v"), false)
    let private len = ScalarExpr.Aggregation(AggKind.Len, None, false)
    let private asc name = { SortOrder.Expr = col name; Descending = false; NullsLast = false }

    let private groupBy input aggs = LogicalPlan.GroupBy(input, [ col "k" ], aggs, None, true)

    /// The maintainOrder flags of the plan's GroupBys, outermost first.
    let rec private groupFlags (plan: LogicalPlan) : bool list =
        let own =
            match plan with
            | LogicalPlan.GroupBy(_, _, _, _, maintain) -> [ maintain ]
            | _ -> []
        own @ (LogicalPlanOps.getInputs plan |> List.collect groupFlags)

    let rec private hasSort (plan: LogicalPlan) =
        match plan with
        | LogicalPlan.Sort _ -> true
        | other -> LogicalPlanOps.getInputs other |> List.exists hasSort

    [<Fact>]
    let ``Groups whose order is observed keep it`` () =
        let plan = groupBy scan [ "s", sum ]
        Assert.Equal<bool list>([ true ], groupFlags (GroupOrderRelaxation.apply plan))

    [<Fact>]
    let ``A sort over all keys frees the group order, a sort that can tie does not`` () =
        let byKey = LogicalPlan.Sort(groupBy scan [ "s", sum ], [ asc "k" ])
        Assert.Equal<bool list>([ false ], groupFlags (GroupOrderRelaxation.apply byKey))

        let byAggregate = LogicalPlan.Sort(groupBy scan [ "s", sum ], [ asc "s" ])
        Assert.Equal<bool list>([ true ], groupFlags (GroupOrderRelaxation.apply byAggregate))

    /// The groups of a level have keys of their own, and the levels come in their order whatever the groups do.
    [<Fact>]
    let ``Groups of several levels keep their order where it is observed`` () =
        let sets aggs =
            LogicalPlan.GroupingSets(
                LogicalPlan.Sort(scan, [ asc "v" ]),
                { KeyAliases = [ "k", col "k" ]; Aggs = aggs; Levels = [ [ 0 ], Map.empty; [], Map.empty ]; OutputColumns = [ "k"; "s" ]; MaintainOrder = true; LevelMerges = None })
        let flags plan =
            match GroupOrderRelaxation.apply plan with
            | LogicalPlan.Sort(LogicalPlan.GroupingSets(input, spec), _)
            | LogicalPlan.Project(LogicalPlan.GroupingSets(input, spec), _)
            | LogicalPlan.GroupingSets(input, spec) -> spec.MaintainOrder, hasSort input
            | _ -> failwith "no grouping sets"
        Assert.Equal((true, true), flags (sets [ "s", sum ]))
        Assert.Equal((false, false), flags (LogicalPlan.Sort(sets [ "s", sum ], [ asc "k" ])))
        Assert.Equal((true, true), flags (LogicalPlan.Sort(sets [ "s", sum ], [ asc "s" ])))
        Assert.Equal((false, false), flags (LogicalPlan.Project(sets [ "s", sum ], [ "len", len ])))
        // A first row's value reads the order of the rows, whatever that of the groups.
        Assert.Equal((false, true), flags (LogicalPlan.Project(sets [ "s", first ], [ "len", len ])))

    [<Fact>]
    let ``Counting groups frees their order`` () =
        let count = LogicalPlan.Project(groupBy scan [ "s", sum ], [ "len", len ])
        Assert.Equal<bool list>([ false ], groupFlags (GroupOrderRelaxation.apply count))

    [<Fact>]
    let ``An order-free aggregate removes a sort beneath it`` () =
        let total = LogicalPlan.Project(LogicalPlan.Sort(scan, [ asc "v" ]), [ "total", sum ])
        Assert.False(hasSort (GroupOrderRelaxation.apply total))

    /// A group's rank of its values (`g.Count(z => z.V > x.V)` per element) gives ties one rank, so no order of the rows
    /// is read: summed, the sort beneath it goes. An ordinal rank numbers ties in order, which the sort decides.
    [<Fact>]
    let ``A rank that gives ties one rank reads no order, an ordinal rank does`` () =
        let summedRanks (method: RankMethod) =
            let rank = ScalarExpr.Function(ScalarFunction.Rank(method, None), [ col "v"; ScalarExpr.Literal(LiteralValue.Bool false) ], LogicalTypes.UInt32)
            let ranked = LogicalPlan.WithColumns(LogicalPlan.Sort(scan, [ asc "k"; asc "v" ]), [ "r", ScalarExpr.Window(rank, [ col "k" ], [], WindowFrame.Partition) ])
            LogicalPlan.Project(ranked, [ "total", ScalarExpr.Aggregation(AggKind.Sum, Some(col "r"), false) ])
        for method in [ RankMethod.Average; RankMethod.Min; RankMethod.Max; RankMethod.Dense ] do
            Assert.False(hasSort (GroupOrderRelaxation.apply (summedRanks method)), $"{method}")
        Assert.True(hasSort (GroupOrderRelaxation.apply (summedRanks RankMethod.Ordinal)))
        Assert.True(hasSort (GroupOrderRelaxation.apply (summedRanks RankMethod.Random)))

    /// Which rows a frame of rows holds depends on the order of those tied; frames of peers hold them all.
    [<Fact>]
    let ``A frame of rows reads the order beneath it, frames of peers do not`` () =
        let running unit =
            let window = ScalarExpr.Window(sum, [ col "k" ], [ asc "v" ], WindowFrame.Between(unit, None, Some 0L))
            LogicalPlan.Project(LogicalPlan.WithColumns(LogicalPlan.Sort(scan, [ asc "k"; asc "v" ]), [ "r", window ]), [ "total", ScalarExpr.Aggregation(AggKind.Sum, Some(col "r"), false) ])
        Assert.True(hasSort (GroupOrderRelaxation.apply (running FrameUnit.Rows)))
        Assert.False(hasSort (GroupOrderRelaxation.apply (running FrameUnit.Groups)))
        Assert.False(hasSort (GroupOrderRelaxation.apply (running FrameUnit.Range)))

    /// Whether a union without its duplicates still states an order, beneath any nodes of one input.
    let rec private unionKeepsOrder (plan: LogicalPlan) =
        match plan with
        | LogicalPlan.Union(_, _, false) -> true
        | LogicalPlan.Distinct(LogicalPlan.Union(_, _, true), None, DistinctKeep.Any, false) -> false
        | other -> LogicalPlanOps.getInputs other |> List.exactlyOne |> unionKeepsOrder

    let private union = LogicalPlan.Union(scan, scan, false)

    [<Fact>]
    let ``A union without duplicates keeps its order only where it is observed`` () =
        let keeps plan = unionKeepsOrder (GroupOrderRelaxation.apply plan)
        Assert.True(keeps union)
        Assert.True(keeps (LogicalPlan.Limit(union, 0L, 1u)))
        Assert.True(keeps (LogicalPlan.Sort(union, [ asc "k" ])))
        Assert.False(keeps (LogicalPlan.Sort(union, [ asc "k"; asc "v" ])))
        Assert.False(keeps (LogicalPlan.Project(union, [ "len", len ])))

    [<Fact>]
    let ``Order-dependent aggregates and slices keep the order beneath them`` () =
        let firstOfSorted = LogicalPlan.Project(LogicalPlan.Sort(scan, [ asc "v" ]), [ "first", first ])
        Assert.True(hasSort (GroupOrderRelaxation.apply firstOfSorted))

        let firstRow = LogicalPlan.Project(LogicalPlan.Limit(groupBy scan [ "s", sum ], 0L, 1u), [ "len", len ])
        Assert.Equal<bool list>([ true ], groupFlags (GroupOrderRelaxation.apply firstRow))

    [<Fact>]
    let ``A relaxed group with order-free aggregates frees its input, one with First does not`` () =
        let inner = groupBy (LogicalPlan.Sort(scan, [ asc "v" ])) [ "s", sum ]
        let relaxed = GroupOrderRelaxation.apply (LogicalPlan.Project(inner, [ "len", len ]))
        Assert.Equal<bool list>([ false ], groupFlags relaxed)
        Assert.False(hasSort relaxed)

        let withFirst = groupBy (LogicalPlan.Sort(scan, [ asc "v" ])) [ "f", first ]
        let kept = GroupOrderRelaxation.apply (LogicalPlan.Project(withFirst, [ "len", len ]))
        Assert.Equal<bool list>([ false ], groupFlags kept)
        Assert.True(hasSort kept)

    [<Fact>]
    let ``A grouping on a constant frees its input only with column statistics`` () =
        let schema = LogicalSchema.OfFields [ ("v", LogicalTypes.Int64) ]
        let table = LogicalPlan.Scan(LogicalPlanSource.Slot 0, schema)
        let sum = ScalarExpr.Aggregation(AggKind.Sum, Some(ScalarExpr.Column "v"), false)
        let plan = LogicalPlan.GroupBy(table, [ ScalarExpr.Alias(ScalarExpr.Literal(LiteralValue.Int32 1), "k") ], [ "total", sum ], None, true)

        Assert.Equal<bool list>([ true ], groupFlags (GroupOrderRelaxation.applyCollectingUnorderedJoins false false plan |> fst))
        Assert.Equal<bool list>([ false ], groupFlags (GroupOrderRelaxation.applyCollectingUnorderedJoins false true plan |> fst))

    let private rightSchema = LogicalSchema.OfFields [ ("rk", LogicalTypes.Int32); ("w", LogicalTypes.Int32) ]
    let private rightScan = LogicalPlan.Scan(LogicalPlanSource.Empty, rightSchema)
    let private joinOf how = LogicalPlan.Join(scan, rightScan, [ col "k" ], [ col "rk" ], how, None, JoinKeyCoalescing.Default, false, true)

    /// The maintainOrder flags of the plan's joins, outermost first.
    let rec private joinFlags (plan: LogicalPlan) : bool list =
        let own =
            match plan with
            | LogicalPlan.Join(_, _, _, _, _, _, _, _, maintain) -> [ maintain ]
            | _ -> []
        own @ (LogicalPlanOps.getInputs plan |> List.collect joinFlags)

    [<Fact>]
    let ``A join keeps its order only where it is observed`` () =
        for how in [ JoinKind.Inner; JoinKind.Left; JoinKind.Semi; JoinKind.Anti ] do
            // The rows themselves: observed.
            Assert.Equal<bool list>([ true ], joinFlags (GroupOrderRelaxation.apply (joinOf how)))
            // Grouped in no order (a sort over the key): nothing observes the join's order.
            let byKey = LogicalPlan.Sort(groupBy (joinOf how) [ "s", sum ], [ asc "k" ])
            Assert.Equal<bool list>([ false ], joinFlags (GroupOrderRelaxation.apply byKey))
            // Groups in their order of first appearance: the join's order decides it.
            Assert.Equal<bool list>([ true ], joinFlags (GroupOrderRelaxation.apply (groupBy (joinOf how) [ "s", sum ])))
        // A join a relaxation freed keeps its order again where a later plan observes it.
        let freed = LogicalPlan.Join(scan, rightScan, [ col "k" ], [ col "rk" ], JoinKind.Inner, None, JoinKeyCoalescing.Default, false, false)
        Assert.Equal<bool list>([ true ], joinFlags (GroupOrderRelaxation.apply freed))

    /// Behind each left row come its matches in the right's order: of groups by the join's key there is one at most.
    [<Fact>]
    let ``The right side of a join keeps an order only among the matches of a row`` () =
        let join kind left right key = LogicalPlan.Join(left, right, [ col "k" ], [ col key ], kind, Some "_right", JoinKeyCoalescing.Default, false, true)
        let groups = groupBy scan [ "s", sum ]
        let flags plan = groupFlags (GroupOrderRelaxation.apply plan)
        for kind in [ JoinKind.Inner; JoinKind.Left ] do
            Assert.Equal<bool list>([ false ], flags (join kind scan groups "k"))
            // Several groups may have one sum.
            Assert.Equal<bool list>([ true ], flags (join kind scan groups "s"))
            // The left's order is that of the rows.
            Assert.Equal<bool list>([ true; false ], flags (join kind groups groups "k"))
            // Sorted by the left's key, which no two rows of the join have both: nothing is left to tie.
            Assert.Equal<bool list>([ false; false ], flags (LogicalPlan.Sort(join kind groups groups "k", [ asc "k" ])))
            Assert.Equal<bool list>([ true; false ], flags (LogicalPlan.Sort(join kind groups groups "k", [ asc "s" ])))
            // The right's column of that name is not the left's.
            Assert.Equal<bool list>([ true; false ], flags (LogicalPlan.Sort(join kind groups groups "k", [ asc "k_right" ])))
        // The rows of a full join that met none come in the right's order.
        Assert.Equal<bool list>([ true ], flags (join JoinKind.Full scan groups "k"))

    [<Fact>]
    let ``Distinct rows matched by all their columns keep no order`` () =
        let distinct columns = LogicalPlan.Distinct(LogicalPlan.Project(scan, columns |> List.map (fun c -> c, col c)), None, DistinctKeep.First, true)
        let keeps right =
            match GroupOrderRelaxation.apply (LogicalPlan.Join(scan, right, [ col "k" ], [ col "k" ], JoinKind.Inner, Some "_right", JoinKeyCoalescing.Default, false, true)) with
            | LogicalPlan.Join(_, LogicalPlan.Distinct(_, _, _, maintain), _, _, _, _, _, _, _) -> maintain
            | _ -> failwith "no distinct rows"
        Assert.False(keeps (distinct [ "k" ]))
        Assert.True(keeps (distinct [ "k"; "v" ]))

    /// What the readers of a shared subplan observe is what one of them does.
    [<Fact>]
    let ``Shared groups keep the order that one of their readers observes`` () =
        let shared = LogicalPlan.Shared(1, groupBy scan [ "s", sum ])
        let join left = LogicalPlan.Join(left, shared, [ col "k" ], [ col "k" ], JoinKind.Inner, Some "_right", JoinKeyCoalescing.Default, false, true)
        let flags plan = groupFlags (GroupOrderRelaxation.apply plan)
        Assert.Equal<bool list>([ false; false ], flags (join (join scan)))
        Assert.Equal<bool list>([ true; true ], flags (join shared))
        // By the key, and by the key and the sum: groups of either are one at most.
        Assert.Equal<bool list>([ false; false ], flags (join (LogicalPlan.Project(LogicalPlan.Sort(shared, [ asc "s"; asc "k" ]), [ "k", col "k" ]))))
