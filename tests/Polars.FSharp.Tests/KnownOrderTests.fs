namespace Polars.FSharp.Tests

open Xunit
open Kaminari.Samidare.IR
open Kaminari.Samidare.IR.Passes

/// The order a plan's rows are known to have (KnownOrder), rule by rule over hand-built plans, and what is counted
/// from it. That rows do come in the order derived is checked by running plans, in the conformance tests.
module KnownOrderTests =

    let private ints (names: string list) = LogicalSchema.OfFields(names |> List.map (fun n -> n, LogicalTypes.Int32))
    let private scan slot names = LogicalPlan.Scan(LogicalPlanSource.Slot slot, ints names)
    let private key column = { Column = column; Descending = false; NullsLast = ValueNone }
    let private sorted column = { Column = column; Descending = false; NullsLast = ValueSome false }
    let private by column = { SortOrder.Expr = col column; Descending = false; NullsLast = false }

    /// Slot 0 says it is in order of a, b, c (no nulls); every other source says nothing.
    let private facts =
        {
            SourceOrder = (fun source -> if source = LogicalPlanSource.Slot 0 then [ key "a"; key "b"; key "c" ] else [])
            StableSorts = true
            UnorderedJoinsKeepLeft = false
            KeepsOrder = fun _ -> false
            LeftOut = fun _ -> false
        }

    let private t = scan 0 [ "a"; "b"; "c"; "v" ]
    let private other = scan 1 [ "k"; "w" ]
    let private order plan = KnownOrder.ofPlan facts plan
    let private columns plan = order plan |> List.map (fun o -> o.Column)
    let private plus name = ScalarExpr.Binary(BinaryOp.Add, col name, ScalarExpr.Literal(LiteralValue.Int32 1))
    let private sum name = ScalarExpr.Aggregation(AggKind.Sum, Some(col name), false)
    let private join how maintainOrder = LogicalPlan.Join(t, other, [ col "a" ], [ col "k" ], how, None, JoinKeyCoalescing.Default, false, maintainOrder)

    [<Fact>]
    let ``A scan is in its source's order, up to the first column it does not read`` () =
        Assert.Equal<string list>([ "a"; "b"; "c" ], columns t)
        Assert.Equal<string list>([ "a" ], columns (scan 0 [ "a"; "c"; "v" ]))
        Assert.Equal<string list>([], columns (scan 0 [ "b"; "c" ]))
        Assert.Equal<string list>([], columns other)

    [<Fact>]
    let ``Nodes that take rows away keep the order`` () =
        let filter = LogicalPlan.Filter(t, ScalarExpr.Binary(BinaryOp.Gt, col "v", ScalarExpr.Literal(LiteralValue.Int32 1)))
        for plan in
            [ filter
              LogicalPlan.Limit(t, 3L, 5u)
              LogicalPlan.Limit(t, -3L, 3u)
              LogicalPlan.SkipLast(t, 2u)
              LogicalPlan.Shared(7, t)
              LogicalPlan.Distinct(t, Some [ "v" ], DistinctKeep.First, true)
              LogicalPlan.Distinct(t, None, DistinctKeep.Any, true)
              LogicalPlan.Distinct(t, Some [ "v" ], DistinctKeep.Last, true)
              LogicalPlan.Distinct(t, Some [ "v" ], DistinctKeep.None, true) ] do
            Assert.Equal<ColumnOrder list>(order t, order plan)

    [<Fact>]
    let ``A distinct that maintains no order gives none`` () =
        for keep in [ DistinctKeep.First; DistinctKeep.Any; DistinctKeep.Last; DistinctKeep.None ] do
            Assert.Empty(order (LogicalPlan.Distinct(t, Some [ "v" ], keep, false)))

    [<Fact>]
    let ``A projection carries the order under its names and ends it at the first key it drops`` () =
        Assert.Equal<string list>([ "x"; "b" ], columns (LogicalPlan.Project(t, [ "b", col "b"; "x", col "a"; "c2", plus "c" ])))
        // b is dropped: c, though carried, is no key any more.
        Assert.Equal<string list>([ "a" ], columns (LogicalPlan.Project(t, [ "a", col "a"; "c", col "c" ])))
        // Names swapped: the column called a holds b.
        Assert.Equal<string list>([ "b"; "a"; "c" ], columns (LogicalPlan.Project(t, [ "a", col "b"; "b", col "a"; "c", col "c" ])))
        Assert.Equal<string list>([ "z" ], columns (LogicalPlan.Project(t, [ "z", ScalarExpr.Alias(col "a", "inner") ])))
        Assert.Empty(order (LogicalPlan.Project(t, [ "a", plus "a"; "b", col "b" ])))
        // A name given twice: which of the two the column is, is not said.
        Assert.Empty(order (LogicalPlan.Project(t, [ "a", col "a"; "a", col "v" ])))

    [<Fact>]
    let ``Added columns keep the order unless they overwrite a key`` () =
        Assert.Equal<string list>([ "a"; "b"; "c" ], columns (LogicalPlan.WithColumns(t, [ "n", plus "v" ])))
        Assert.Equal<string list>([ "a" ], columns (LogicalPlan.WithColumns(t, [ "b", plus "b" ])))
        // The key overwritten lives on under the name of its copy.
        Assert.Equal<string list>([ "a"; "b2"; "c" ], columns (LogicalPlan.WithColumns(t, [ "b", plus "b"; "b2", col "b" ])))
        Assert.Equal<string list>([ "a"; "b"; "c" ], columns (LogicalPlan.WithColumns(t, [ "b", col "b" ])))
        Assert.Empty(order (LogicalPlan.WithColumns(t, [ "a", col "a"; "a", col "v" ])))
        Assert.Empty(order (LogicalPlan.WithColumns(t, [ "n", col "a"; "n", col "v" ])))

    [<Fact>]
    let ``Expressions that may move, drop or repeat rows end the order; windows and running values do not`` () =
        let window inner = ScalarExpr.Window(inner, [ col "a" ], [ by "v" ], WindowFrame.Partition)
        let rank = ScalarExpr.Function(ScalarFunction.Rank(RankMethod.Ordinal, None), [], LogicalTypes.Int64)
        let call fn = ScalarExpr.Function(fn, [ col "v" ], LogicalTypes.Int32)
        let keeps expr = Assert.Equal<string list>([ "a"; "b"; "c" ], columns (LogicalPlan.WithColumns(t, [ "n", expr ])))
        let ends expr = Assert.Empty(order (LogicalPlan.WithColumns(t, [ "n", expr ])))
        keeps (window (sum "v"))
        keeps (window rank)
        keeps (call ScalarFunction.CumSum)
        keeps (call ScalarFunction.Shift)
        keeps (window (call ScalarFunction.NUnique))
        ends (sum "v")
        ends (call ScalarFunction.Filter)
        ends (call ScalarFunction.Unique)
        ends (call ScalarFunction.ReverseRows)
        ends (call ScalarFunction.ShuffleRows)
        ends (call ScalarFunction.NUnique)
        ends (ScalarExpr.SortBy(col "v", [ by "b" ]))
        ends (ScalarExpr.Slice(col "v", 0L, 2u))
        ends (plus "v" |> fun e -> ScalarExpr.Binary(BinaryOp.Add, e, call ScalarFunction.Unique))
        // In a projection as in added columns: beside a key that is carried, too.
        Assert.Empty(order (LogicalPlan.Project(t, [ "a", col "a"; "n", call ScalarFunction.Unique ])))
        Assert.Empty(order (LogicalPlan.Project(t, [ "a", col "a"; "s", sum "v" ])))
        Assert.Equal<string list>([ "a" ], columns (LogicalPlan.Project(t, [ "a", col "a"; "s", window (sum "v") ])))
        // One row of aggregates.
        Assert.Empty(order (LogicalPlan.Project(t, [ "a", ScalarExpr.Aggregation(AggKind.Min, Some(col "a"), false) ])))

    [<Fact>]
    let ``The order a side is to face the other one in is that one's, by its own names`` () =
        let at column descending nullsLast : ColumnOrder = { Column = column; Descending = descending; NullsLast = nullsLast }
        let wanted column descending nullsLast : SortOrder = { Expr = col column; Descending = descending; NullsLast = nullsLast }
        let up column = at column false (ValueSome true)
        let down column = at column true (ValueSome false)
        let same (expected: SortOrder list) (actual: SortOrder list) =
            Assert.Equal<(string * bool * bool) list>(
                expected |> List.map (fun o -> o.Expr.ToString(), o.Descending, o.NullsLast),
                actual |> List.map (fun o -> o.Expr.ToString(), o.Descending, o.NullsLast))
        same [ wanted "x" false true ] (KnownOrder.facing [ "a" ] [ "x" ] [ up "a"; up "b" ] [ down "x" ])
        // In the order of the other side, whichever way the keys are written.
        same [ wanted "x" false true; wanted "y" true false ] (KnownOrder.facing [ "b"; "a" ] [ "y"; "x" ] [ up "a"; down "b" ] [ down "x"; down "y" ])
        // No null of the key there: they stay where they are here, turned round with the key; none here either: at the end.
        same [ wanted "x" false true ] (KnownOrder.facing [ "a" ] [ "x" ] [ at "a" false ValueNone ] [ at "x" true (ValueSome false) ])
        same [ wanted "x" false false ] (KnownOrder.facing [ "a" ] [ "x" ] [ at "a" false ValueNone ] [ at "x" true (ValueSome true) ])
        same [ wanted "x" true true ] (KnownOrder.facing [ "a" ] [ "x" ] [ at "a" true ValueNone ] [ at "x" true (ValueSome true) ])
        same [ wanted "x" false true ] (KnownOrder.facing [ "a" ] [ "x" ] [ at "a" false ValueNone ] [ at "x" true ValueNone ])
        // The keys lead neither order, or one has two partners.
        same [] (KnownOrder.facing [ "b" ] [ "x" ] [ up "a"; up "b" ] [ down "x" ])
        same [] (KnownOrder.facing [ "a" ] [ "y" ] [ up "a" ] [ down "x"; down "y" ])
        same [] (KnownOrder.facing [ "a"; "a" ] [ "x"; "y" ] [ up "a"; up "b" ] [ down "x"; down "y" ])

    [<Fact>]
    let ``A rename carries the order, all names at once`` () =
        Assert.Equal<string list>([ "b"; "a"; "c" ], columns (LogicalPlan.Rename(t, [ "a"; "b" ], [ "b"; "a" ])))
        Assert.Equal<string list>([ "a"; "y"; "c" ], columns (LogicalPlan.Rename(t, [ "b" ], [ "y" ])))
        // Another column takes a key's name: the name no longer tells the key.
        Assert.Empty(order (LogicalPlan.Rename(t, [ "v" ], [ "a" ])))
        Assert.Equal<string list>([ "a" ], columns (LogicalPlan.Rename(t, [ "v" ], [ "b" ])))

    [<Fact>]
    let ``A row index is the last key`` () =
        Assert.Equal<string list>([ "a"; "b"; "c"; "i" ], columns (LogicalPlan.WithRowIndex(t, "i", None)))
        Assert.Equal<string list>([ "i" ], columns (LogicalPlan.WithRowIndex(other, "i", None)))

    [<Fact>]
    let ``A sort gives its keys, then the input's order among their ties`` () =
        let descending = { by "v" with Descending = true; NullsLast = true }
        Assert.Equal<ColumnOrder list>(
            [ { Column = "v"; Descending = true; NullsLast = ValueSome true }; key "a"; key "b"; key "c" ],
            order (LogicalPlan.Sort(t, [ descending ])))
        // A key of the sort is not repeated behind it: b orders the rows equal on v, then a those equal on both.
        Assert.Equal<ColumnOrder list>([ sorted "v"; key "b"; key "a"; key "c" ], order (LogicalPlan.Sort(t, [ by "v"; by "b" ])))
        Assert.Equal<ColumnOrder list>([ sorted "w" ], order (LogicalPlan.Sort(other, [ by "w"; { by "w" with Descending = true } ])))
        // A key the input knows to hold no null (a row index) is in order with nulls at either end, sorted or not.
        let indexed = LogicalPlan.WithRowIndex(other, "i", None)
        Assert.Equal<ColumnOrder list>([ key "i" ], order (LogicalPlan.Sort(indexed, [ { by "i" with NullsLast = true } ])))
        Assert.Equal<ColumnOrder list>(
            [ { Column = "i"; Descending = true; NullsLast = ValueNone } ],
            KnownOrder.ofPlan { facts with StableSorts = false } (LogicalPlan.Sort(indexed, [ { by "i" with Descending = true } ])))
        Assert.True(KnownOrder.isRedundantSort facts (LogicalPlan.Sort(LogicalPlan.Sort(indexed, [ by "i" ]), [ { by "i" with NullsLast = true } ])))

    [<Fact>]
    let ``A sort key that is an expression ends the order there`` () =
        let computed = { by "v" with Expr = plus "v" }
        Assert.Equal<ColumnOrder list>([ sorted "v" ], order (LogicalPlan.Sort(t, [ by "v"; computed; by "b" ])))
        Assert.Empty(order (LogicalPlan.Sort(t, [ computed; by "a" ])))

    [<Fact>]
    let ``An unstable sort gives its keys alone`` () =
        let unstable = { facts with StableSorts = false }
        Assert.Equal<ColumnOrder list>([ sorted "v" ], KnownOrder.ofPlan unstable (LogicalPlan.Sort(t, [ by "v" ])))

    [<Fact>]
    let ``A join that maintains order is in its left input's, a full join and one that does not in none`` () =
        for how in [ JoinKind.Inner; JoinKind.Left; JoinKind.Semi; JoinKind.Anti; JoinKind.Cross ] do
            Assert.Equal<string list>([ "a"; "b"; "c" ], columns (join how true))
            Assert.Empty(order (join how false))
        Assert.Empty(order (join JoinKind.Full true))
        // The right input's order is never the join's.
        let flipped = LogicalPlan.Join(other, t, [ col "k" ], [ col "a" ], JoinKind.Inner, None, JoinKeyCoalescing.Default, false, true)
        Assert.Empty(order flipped)

    [<Fact>]
    let ``The hypothesis that joins keep their left order holds for all but full and cross joins`` () =
        let hypothesis = { facts with UnorderedJoinsKeepLeft = true }
        for how in [ JoinKind.Inner; JoinKind.Left; JoinKind.Semi; JoinKind.Anti ] do
            Assert.Equal(3, (KnownOrder.ofPlan hypothesis (join how false)).Length)
        Assert.Empty(KnownOrder.ofPlan hypothesis (join JoinKind.Cross false))
        Assert.Empty(KnownOrder.ofPlan hypothesis (join JoinKind.Full false))

    [<Fact>]
    let ``Groups that maintain order are in order of the leading keys they group by`` () =
        let group keys maintainOrder = LogicalPlan.GroupBy(t, keys, [ "s", sum "v" ], None, maintainOrder)
        Assert.Equal<string list>([ "a"; "b" ], columns (group [ col "b"; col "a" ] true))
        Assert.Equal<string list>([ "a" ], columns (group [ col "a"; col "c" ] true))
        Assert.Equal<string list>([ "g" ], columns (group [ ScalarExpr.Alias(col "a", "g") ] true))
        Assert.Empty(order (group [ col "b" ] true))
        Assert.Empty(order (group [ ScalarExpr.Alias(plus "a", "a") ] true))
        Assert.Empty(order (group [ col "a"; col "b" ] false))
        // An aggregate under a key's name: the column is not the key.
        Assert.Empty(order (LogicalPlan.GroupBy(t, [ ScalarExpr.Alias(col "a", "g") ], [ "g", sum "v" ], None, true)))

    [<Fact>]
    let ``Nodes without a rule give no order`` () =
        for plan in
            [ LogicalPlan.Union(t, t, true)
              LogicalPlan.Reverse t
              LogicalPlan.Explode(t, [ "v" ], false, false)
              LogicalPlan.Unpivot(t, [ "a" ], [ "value", [ col "v"; col "a" ] ])
              LogicalPlan.HorizontalConcat [ t; other ]
              LogicalPlan.Empty(ints [ "a" ]) ] do
            Assert.Empty(order plan)

    [<Fact>]
    let ``A sort is redundant when its keys lead its input's order, with direction and null place`` () =
        let redundant orderings = KnownOrder.isRedundantSort facts (LogicalPlan.Sort(t, orderings))
        Assert.True(redundant [ by "a" ])
        Assert.True(redundant [ by "a"; by "b"; by "c" ])
        // The source has no nulls: either place is in order.
        Assert.True(redundant [ { by "a" with NullsLast = true } ])
        Assert.False(redundant [ by "b" ])
        Assert.False(redundant [ by "a"; by "c" ])
        Assert.False(redundant [ { by "a" with Descending = true } ])
        Assert.False(redundant [ by "a"; by "b"; by "c"; by "v" ])
        Assert.False(redundant [ { by "a" with Expr = plus "a" } ])
        // Sorted with nulls first is not sorted with nulls last.
        let nullsFirst = LogicalPlan.Sort(other, [ by "k" ])
        Assert.True(KnownOrder.isRedundantSort facts (LogicalPlan.Sort(nullsFirst, [ by "k" ])))
        Assert.False(KnownOrder.isRedundantSort facts (LogicalPlan.Sort(nullsFirst, [ { by "k" with NullsLast = true } ])))
        Assert.Equal(2, KnownOrder.knownPrefix (order t) [ by "a"; by "b"; by "v" ])
        Assert.False(KnownOrder.isRedundantSort facts t)

    [<Fact>]
    let ``A sort by the leading keys the other way round, and the next as they are, is had from the end`` () =
        let turned orderings = KnownOrder.turnedPrefix (order t) orderings
        let down name = { by name with Descending = true; NullsLast = true }
        Assert.Equal(1, turned [ down "a" ])
        Assert.Equal(1, turned [ down "a"; by "b" ])
        Assert.Equal(1, turned [ down "a"; by "b"; by "c" ])
        Assert.Equal(2, turned [ down "a"; down "b"; by "c" ])
        Assert.Equal(3, turned [ down "a"; down "b"; down "c" ])
        // The source has no nulls: either place is in order.
        Assert.Equal(1, turned [ { down "a" with NullsLast = false } ])
        // In order as they are, a key left out, one turned behind one that is not, one nothing is known of, one twice, an expression.
        for orderings in
            [ []
              [ by "a" ]
              [ down "b" ]
              [ down "a"; by "c" ]
              [ by "a"; down "b" ]
              [ down "a"; by "b"; down "c" ]
              [ down "a"; by "b"; by "c"; by "v" ]
              [ down "a"; down "a" ]
              [ { down "a" with Expr = plus "a" } ] ] do
            Assert.Equal(0, turned orderings)
        // Of rows with their nulls first the last are the greatest, and the nulls come at the end.
        let nullsFirst = order (LogicalPlan.Sort(other, [ by "k" ]))
        Assert.Equal(1, KnownOrder.turnedPrefix nullsFirst [ down "k" ])
        Assert.Equal(0, KnownOrder.turnedPrefix nullsFirst [ { down "k" with NullsLast = false } ])

    let rec private sorts (plan: LogicalPlan) : SortOrder list list =
        (match plan with
         | LogicalPlan.Sort(_, orderings) -> [ orderings ]
         | _ -> [])
        @ (LogicalPlanOps.getInputs plan |> List.collect sorts)

    let private positive = ScalarExpr.Binary(BinaryOp.Gt, col "w", ScalarExpr.Literal(LiteralValue.Int32 0))

    [<Fact>]
    let ``A sort of rows in its order is taken out, whatever stands above it`` () =
        let inner = LogicalPlan.Sort(other, [ by "k"; by "w" ])
        let between = LogicalPlan.Limit(LogicalPlan.Filter(inner, positive), 1L, 5u)
        Assert.Equal(between, KnownOrder.dropRedundantSorts true (LogicalPlan.Sort(between, [ by "k" ])))
        Assert.Equal(between, KnownOrder.dropRedundantSorts true (LogicalPlan.Sort(between, [ by "k"; by "w" ])))
        let above = LogicalPlan.Project(LogicalPlan.Sort(between, [ by "k" ]), [ "k", col "k" ])
        Assert.Equal(LogicalPlan.Project(between, [ "k", col "k" ]), KnownOrder.dropRedundantSorts true above)
        // Two of them, one above the other: both go, the sort that made the order stays.
        let twice = LogicalPlan.Sort(LogicalPlan.Limit(LogicalPlan.Sort(between, [ by "k"; by "w" ]), 0L, 2u), [ by "k" ])
        Assert.Equal(LogicalPlan.Limit(between, 0L, 2u), KnownOrder.dropRedundantSorts true twice)
        Assert.Equal<SortOrder list list>([ [ by "k"; by "w" ] ], sorts (KnownOrder.dropRedundantSorts true twice))

    [<Fact>]
    let ``A sort that orders anything stays, and a plan without one to take out is the same object`` () =
        let inner = LogicalPlan.Sort(other, [ by "k"; by "w" ])
        for orderings in
            [ [ by "w" ]
              [ { by "k" with Descending = true } ]
              [ { by "k" with NullsLast = true } ]
              [ by "k"; { by "w" with Descending = true } ]
              [ by "k"; by "w"; { by "k" with Expr = plus "k" } ]
              [ { by "k" with Expr = plus "k" } ] ] do
            let plan = LogicalPlan.Sort(LogicalPlan.Filter(inner, positive), orderings)
            Assert.Same(plan, KnownOrder.dropRedundantSorts true plan)
        // No source says an order here: a sort over a scan always sorts.
        Assert.Equal(1, (sorts (KnownOrder.dropRedundantSorts true (LogicalPlan.Sort(t, [ by "a" ])))).Length)
        let sortless = LogicalPlan.Filter(other, positive)
        Assert.Same(sortless, KnownOrder.dropRedundantSorts true sortless)
        // A node that keeps no order between the two sorts.
        let union = LogicalPlan.Sort(LogicalPlan.Union(inner, inner, true), [ by "k" ])
        Assert.Equal(union, KnownOrder.dropRedundantSorts true union)
        let unordered = LogicalPlan.Sort(LogicalPlan.Distinct(inner, Some [ "w" ], DistinctKeep.First, false), [ by "k" ])
        Assert.Equal(unordered, KnownOrder.dropRedundantSorts true unordered)

    [<Fact>]
    let ``Where sorts may be unstable, only a sort's own keys are known`` () =
        // The lower sort's order survives the upper one among its ties only when that one is stable.
        let lower = LogicalPlan.Sort(other, [ by "w" ])
        let upper = LogicalPlan.Sort(lower, [ by "k" ])
        let top = LogicalPlan.Sort(LogicalPlan.Limit(upper, 0L, 5u), [ by "k"; by "w" ])
        Assert.Equal(LogicalPlan.Limit(upper, 0L, 5u), KnownOrder.dropRedundantSorts true top)
        Assert.Equal(top, KnownOrder.dropRedundantSorts false top)
        let keysAlone = LogicalPlan.Sort(LogicalPlan.Limit(upper, 0L, 5u), [ by "k" ])
        Assert.Equal(LogicalPlan.Limit(upper, 0L, 5u), KnownOrder.dropRedundantSorts false keysAlone)

    [<Fact>]
    let ``The occurrences of a shared subplan stay equal`` () =
        let body = LogicalPlan.Sort(LogicalPlan.Limit(LogicalPlan.Sort(other, [ by "k"; by "w" ]), 0L, 5u), [ by "k" ])
        let shared = LogicalPlan.Shared(3, body)
        match KnownOrder.dropRedundantSorts true (LogicalPlan.Union(shared, LogicalPlan.Filter(shared, positive), true)) with
        | LogicalPlan.Union(LogicalPlan.Shared(3, left), LogicalPlan.Filter(LogicalPlan.Shared(3, right), _), true) ->
            Assert.Equal(left, right)
            Assert.Equal(LogicalPlan.Limit(LogicalPlan.Sort(other, [ by "k"; by "w" ]), 0L, 5u), left)
        | result -> Assert.Fail(LogicalPlanOps.formatPlan result)

    [<Fact>]
    let ``The complete optimizer takes the sort out, last, and says so`` () =
        let plan = LogicalPlan.Sort(LogicalPlan.Limit(LogicalPlan.Sort(other, [ by "k"; by "w" ]), 0L, 5u), [ by "k" ])
        let sources = [| SourceBinding.InMemory([| 1 |], typeof<int>); SourceBinding.InMemory([| 1 |], typeof<int>) |]
        let fired = ResizeArray<string>()
        // Another observer (a tool that counts) keeps being told.
        let before = OptimizerProbe.observer
        OptimizerProbe.observer <-
            System.Action<_>(fun name ->
                lock fired (fun () -> fired.Add name)
                if not (isNull before) then before.Invoke name)
        try
            Assert.Equal<SortOrder list list>([ [ by "k"; by "w" ] ], sorts (LogicalOptimizer.optimizeComplete false false sources plan))
            Assert.Contains("RedundantSorts", lock fired (fun () -> List.ofSeq fired))
            Assert.Equal<SortOrder list list>([ [ by "k"; by "w" ] ], sorts (LogicalOptimizer.optimizeComplete true false sources plan))
        finally
            OptimizerProbe.observer <- before
        // What only the rest of the optimizer does stays as it was.
        Assert.Equal(2, (sorts (LogicalOptimizer.optimize plan)).Length)

    let private counted name plan =
        let counts = KnownOrder.count facts plan
        counts.[System.Array.IndexOf(KnownOrder.counters, name)]

    [<Fact>]
    let ``Sorts and limits over them are counted by how much of their order is known`` () =
        let full = LogicalPlan.Limit(LogicalPlan.Project(LogicalPlan.Sort(t, [ by "a"; by "b" ]), [ "a", col "a" ]), 0L, 5u)
        Assert.Equal(1, counted "sorts" full)
        Assert.Equal(1, counted "sorts of rows in order" full)
        Assert.Equal(0, counted "sorts with leading keys in order" full)
        Assert.Equal(1, counted "limits over a sort" full)
        Assert.Equal(1, counted "limits over a sort of rows in order" full)
        let partly = LogicalPlan.Limit(LogicalPlan.Sort(t, [ by "a"; by "v" ]), 0L, 5u)
        Assert.Equal(0, counted "sorts of rows in order" partly)
        Assert.Equal(1, counted "sorts with leading keys in order" partly)
        Assert.Equal(1, counted "limits over a sort with leading keys in order" partly)
        // A filter between them: the limit is not of the sort's first rows. One from the end is no early stop either.
        let filtered = LogicalPlan.Limit(LogicalPlan.Filter(LogicalPlan.Sort(t, [ by "a" ]), col "v"), 0L, 5u)
        Assert.Equal(0, counted "limits over a sort" filtered)
        Assert.Equal(0, counted "limits over a sort" (LogicalPlan.Limit(LogicalPlan.Sort(t, [ by "a" ]), -5L, 5u)))
        Assert.Equal(1, counted "scans in a known order" full)
        Assert.Equal(1, counted "plans" full)

    [<Fact>]
    let ``Joins are counted by the sides that are in key order`` () =
        let sortedOther = LogicalPlan.Sort(other, [ by "k" ])
        let on left right leftKeys rightKeys =
            LogicalPlan.Join(left, right, leftKeys |> List.map col, rightKeys |> List.map col, JoinKind.Inner, None, JoinKeyCoalescing.Default, false, false)
        Assert.Equal(1, counted "joins with both inputs in key order" (on t sortedOther [ "a" ] [ "k" ]))
        Assert.Equal(1, counted "joins with the left in key order alone" (on t other [ "a" ] [ "k" ]))
        Assert.Equal(1, counted "joins with the right in key order alone" (on (scan 2 [ "x" ]) sortedOther [ "x" ] [ "k" ]))
        // Keys in another order than written still lead the left's order; b alone does not.
        Assert.Equal(1, counted "joins with the left in key order alone" (on t (scan 2 [ "x"; "y" ]) [ "b"; "a" ] [ "x"; "y" ]))
        Assert.Equal(0, counted "joins with the left in key order alone" (on t other [ "b" ] [ "k" ]))
        // Both sides led by their keys, but paired crosswise (a with y, b with x while the right is by x, y): no merge.
        let right = LogicalPlan.Sort(scan 2 [ "x"; "y" ], [ by "x"; by "y" ])
        Assert.Equal(1, counted "joins with both inputs in key order" (on t right [ "a"; "b" ] [ "x"; "y" ]))
        let crosswise = on t right [ "a"; "b" ] [ "y"; "x" ]
        Assert.Equal(0, counted "joins with both inputs in key order" crosswise)
        Assert.Equal(1, counted "joins with both inputs in key orders that differ" crosswise)
        Assert.Equal(0, counted "joins with the left in key order alone" crosswise)
        // A key paired with two of the other side (a = x and a = y): counted, as no merge.
        let twice = on t right [ "a"; "a" ] [ "x"; "y" ]
        Assert.Equal(1, counted "joins on columns" twice)
        Assert.Equal(1, counted "joins with both inputs in key orders that differ" twice)
        Assert.Equal(1, counted "joins with the left in key order alone" (on t (scan 2 [ "x"; "y" ]) [ "a"; "a" ] [ "x"; "y" ]))
        // Directions differ.
        let descending = LogicalPlan.Sort(other, [ { by "k" with Descending = true } ])
        Assert.Equal(0, counted "joins with both inputs in key order" (on t descending [ "a" ] [ "k" ]))
        Assert.Equal(1, counted "joins with both inputs in key orders that differ" (on t descending [ "a" ] [ "k" ]))
        Assert.Equal(0, counted "joins on columns" (LogicalPlan.Join(t, other, [ plus "a" ], [ col "k" ], JoinKind.Inner, None, JoinKeyCoalescing.Default, false, false)))

    /// The counters of joins, as `count` gives them: on columns, both inputs in key order, in key orders that differ,
    /// the left alone, the right alone.
    let private joinCounts plan =
        let counts = KnownOrder.count facts plan
        let first = System.Array.IndexOf(KnownOrder.counters, "joins on columns")
        List.ofArray counts.[first .. first + 4]

    [<Fact>]
    let ``The counters of joins are those of the rule as it stood inside the count`` () =
        // Recorded from `count` while it held the pairing rule itself, before `mergeKeys` took it over.
        let on how left right leftKeys rightKeys =
            LogicalPlan.Join(left, right, leftKeys |> List.map col, rightKeys |> List.map col, how, None, JoinKeyCoalescing.Default, false, true)
        let sortedOther = LogicalPlan.Sort(other, [ by "k" ])
        let right = LogicalPlan.Sort(scan 2 [ "x"; "y" ], [ by "x"; by "y" ])
        let nullsLast = LogicalPlan.Sort(scan 2 [ "x"; "y" ], [ { by "x" with NullsLast = true } ])
        let descending = LogicalPlan.Sort(other, [ { by "k" with Descending = true } ])
        for expected, plan in
            [ [ 1; 1; 0; 0; 0 ], on JoinKind.Inner t sortedOther [ "a" ] [ "k" ]
              [ 1; 1; 0; 0; 0 ], on JoinKind.Full t sortedOther [ "a" ] [ "k" ]
              [ 0; 0; 0; 0; 0 ], on JoinKind.Cross t sortedOther [ "a" ] [ "k" ]
              [ 1; 1; 0; 0; 0 ], on JoinKind.Inner t right [ "b"; "a" ] [ "y"; "x" ]
              [ 1; 0; 1; 0; 0 ], on JoinKind.Inner t right [ "a"; "b" ] [ "y"; "x" ]
              [ 1; 0; 1; 0; 0 ], on JoinKind.Left t right [ "a"; "a" ] [ "x"; "y" ]
              [ 1; 1; 0; 0; 0 ], on JoinKind.Semi t sortedOther [ "a"; "a" ] [ "k"; "k" ]
              [ 1; 0; 1; 0; 0 ], on JoinKind.Anti t descending [ "a" ] [ "k" ]
              // The left holds no null: in order with the right's nulls at either end. Two places that differ are not.
              [ 1; 1; 0; 0; 0 ], on JoinKind.Inner t nullsLast [ "a" ] [ "x" ]
              [ 1; 0; 1; 0; 0 ], on JoinKind.Inner sortedOther nullsLast [ "k" ] [ "x" ]
              [ 1; 0; 0; 1; 0 ], on JoinKind.Inner t other [ "a" ] [ "k" ]
              [ 1; 0; 0; 0; 1 ], on JoinKind.Inner t sortedOther [ "b" ] [ "k" ]
              [ 0; 0; 0; 0; 0 ], LogicalPlan.Join(t, sortedOther, [ plus "a" ], [ col "k" ], JoinKind.Inner, None, JoinKeyCoalescing.Default, false, true)
              // A join that keeps its left's order, joined again on it.
              [ 2; 2; 0; 0; 0 ], on JoinKind.Inner (on JoinKind.Inner t sortedOther [ "a" ] [ "k" ]) right [ "a" ] [ "x" ]
              [ 2; 1; 1; 0; 0 ], on JoinKind.Inner (on JoinKind.Inner t sortedOther [ "a" ] [ "k" ]) right [ "a"; "b" ] [ "y"; "x" ] ] do
            Assert.Equal<int list>(expected, joinCounts plan)

    [<Fact>]
    let ``Groupings, distincts and windows are counted when their keys lead the order`` () =
        let group keys = LogicalPlan.GroupBy(t, keys |> List.map col, [ "s", sum "v" ], None, false)
        Assert.Equal(1, counted "groupings of rows in key order" (group [ "b"; "a" ]))
        Assert.Equal(1, counted "groupings with a leading key in order" (group [ "a"; "v" ]))
        Assert.Equal(0, counted "groupings with a leading key in order" (group [ "b" ]))
        Assert.Equal(1, counted "groupings on columns" (group [ "b" ]))
        Assert.Equal(1, counted "distincts of rows in key order" (LogicalPlan.Distinct(t, Some [ "a" ], DistinctKeep.First, false)))
        Assert.Equal(0, counted "distincts of rows in key order" (LogicalPlan.Distinct(t, Some [ "b" ], DistinctKeep.First, false)))
        // Without a subset the keys are all the columns.
        let whole = LogicalPlan.Distinct(LogicalPlan.Project(t, [ "b", col "b"; "a", col "a" ]), None, DistinctKeep.Any, false)
        Assert.Equal(1, counted "distincts on columns" whole)
        Assert.Equal(1, counted "distincts of rows in key order" whole)
        Assert.Equal(0, counted "distincts of rows in key order" (LogicalPlan.Distinct(t, None, DistinctKeep.Any, false)))
        let window partitionBy orderBy =
            LogicalPlan.WithColumns(t, [ "n", ScalarExpr.Window(sum "v", partitionBy |> List.map col, orderBy |> List.map by, WindowFrame.Partition) ])
        Assert.Equal(1, counted "windows with partitions and rows in order" (window [ "a" ] [ "b" ]))
        Assert.Equal(1, counted "windows with partitions and rows in order" (window [ "a"; "b" ] []))
        Assert.Equal(1, counted "windows with partitions and rows in order" (window [] [ "a"; "b" ]))
        Assert.Equal(1, counted "windows with partitions in order" (window [ "a" ] [ "v" ]))
        Assert.Equal(0, counted "windows with partitions in order" (window [ "b" ] [ "c" ]))
        Assert.Equal(0, counted "windows with partitions and rows in order" (window [ "b" ] [ "c" ]))
        // Nothing to sort: all the rows as they come.
        Assert.Equal(0, counted "windows with partitions and rows in order" (window [] []))
        Assert.Equal(1, counted "windows" (window [] []))

    [<Fact>]
    let ``A shared subplan is counted once`` () =
        let shared = LogicalPlan.Shared(1, LogicalPlan.Sort(t, [ by "a" ]))
        let both = LogicalPlan.Union(shared, shared, true)
        Assert.Equal(1, counted "sorts" both)
        Assert.Equal(1, counted "scans" both)

    [<Fact>]
    let ``An observer is told a completed plan, which stays as it is`` () =
        let plan = LogicalPlan.Sort(t, [ by "a" ])
        let sources = [| SourceBinding.InMemory([| 1 |], typeof<int>) |]
        Assert.Same(plan, OptimizerProbe.tellCompleted sources plan)
        let seen = ResizeArray<LogicalPlan>()
        // Another observer (a run that counts) keeps being told.
        let before = OptimizerProbe.completed
        OptimizerProbe.completed <-
            System.Action<_, _>(fun told toldSources ->
                if obj.ReferenceEquals(toldSources, sources) then lock seen (fun () -> seen.Add told)
                if not (isNull before) then before.Invoke(told, toldSources))
        try
            Assert.Same(plan, OptimizerProbe.tellCompleted sources plan)
        finally
            OptimizerProbe.completed <- before
        Assert.Same(plan, Assert.Single(seen))

    [<Fact>]
    let ``Facts as if sources said an order name the first declared list a table has all the columns of`` () =
        let table names =
            SourceBinding.Table
                { new ILogicalTableSource with
                    member _.Name = "t"
                    member _.Schema = ints names }
        let sources = [| table [ "a"; "b"; "v" ]; table [ "k" ]; SourceBinding.InMemory([| 1 |], typeof<int>) |]
        let asIf = KnownOrder.factsAsIf sources [| [| "x" |]; [| "a"; "b" |]; [| "a" |] |] false
        Assert.Equal<ColumnOrder list>([ key "a"; key "b" ], asIf.SourceOrder(LogicalPlanSource.Slot 0))
        Assert.Empty(asIf.SourceOrder(LogicalPlanSource.Slot 1))
        Assert.Empty(asIf.SourceOrder(LogicalPlanSource.Slot 2))
        Assert.Empty(asIf.SourceOrder(LogicalPlanSource.Slot 9))
        Assert.Empty(asIf.SourceOrder LogicalPlanSource.Empty)
        Assert.Empty((KnownOrder.factsAsIf sources [||] false).SourceOrder(LogicalPlanSource.Slot 0))

    // -------------------------------------------------------------------------------------------------------------
    // What sources say of their order

    /// A table that says the order of its rows.
    let private saying (names: string list) (order: ColumnOrder list) =
        SourceBinding.Table
            { new ILogicalTableSource with
                member _.Name = "said"
                member _.Schema = ints names
              interface ISourceOrdering with
                  member _.RowOrder = order }

    let private leaning plan = KnownOrder.dropRedundantSortsLeaning true facts.SourceOrder plan

    [<Fact>]
    let ``A sort by what a source says is taken out, and the source comes with the plan`` () =
        Assert.Equal((t, [ 0 ]), leaning (LogicalPlan.Sort(t, [ by "a"; by "b" ])))
        // Through what keeps the order, on the left of a join that maintains it.
        let joined maintain = LogicalPlan.Join(LogicalPlan.Filter(t, plus "v"), other, [ col "a" ], [ col "k" ], JoinKind.Inner, None, JoinKeyCoalescing.Default, false, maintain)
        Assert.Equal((joined true, [ 0 ]), leaning (LogicalPlan.Sort(joined true, [ by "a" ])))
        Assert.Equal((LogicalPlan.Sort(joined false, [ by "a" ]), []), leaning (LogicalPlan.Sort(joined false, [ by "a" ])))
        // The right side's order is no one's to lean on.
        let right = LogicalPlan.Join(other, t, [ col "k" ], [ col "a" ], JoinKind.Inner, None, JoinKeyCoalescing.Default, false, true)
        Assert.Equal((LogicalPlan.Sort(right, [ by "a" ]), []), leaning (LogicalPlan.Sort(right, [ by "a" ])))
        // Another order, or more than is said: the Sort stays and no source is leaned on.
        for orderings in [ [ by "v" ]; [ by "b" ]; [ { by "a" with Descending = true } ]; [ by "a"; by "v" ] ] do
            let plan = LogicalPlan.Sort(t, orderings)
            let without, slots = leaning plan
            Assert.Same(plan, without)
            Assert.Empty slots

    [<Fact>]
    let ``A sort the plan alone shows to be redundant leans on no source`` () =
        let inner = LogicalPlan.Sort(t, [ by "v" ])
        Assert.Equal((LogicalPlan.Filter(inner, plus "v"), []), leaning (LogicalPlan.Sort(LogicalPlan.Filter(inner, plus "v"), [ by "v" ])))
        // The rows a stable Sort ties stay in the source's order: that part is leaned on.
        Assert.Equal((inner, [ 0 ]), leaning (LogicalPlan.Sort(inner, [ by "v"; by "a" ])))
        // Both slots, each for a Sort of its own; a slot once.
        let saidToo = { facts with SourceOrder = (fun source -> if source = LogicalPlanSource.Slot 1 then [ key "k" ] else facts.SourceOrder source) }
        let both = LogicalPlan.Union(LogicalPlan.Project(LogicalPlan.Sort(t, [ by "a" ]), [ "k", col "a" ]), LogicalPlan.Project(LogicalPlan.Sort(other, [ by "k" ]), [ "k", col "k" ]), true)
        let twice = LogicalPlan.Union(both, LogicalPlan.Project(LogicalPlan.Sort(t, [ by "a"; by "b" ]), [ "k", col "a" ]), true)
        let without, slots = KnownOrder.dropRedundantSortsLeaning true saidToo.SourceOrder twice
        Assert.Empty(sorts without)
        Assert.Equal<int list>([ 0; 1 ], slots)
        // Without what sources say, nothing of it.
        Assert.Same(twice, KnownOrder.dropRedundantSorts true twice)

    [<Fact>]
    let ``What a source says of its order is read through its slot`` () =
        let said = [ key "a"; { Column = "b"; Descending = true; NullsLast = ValueSome true } ]
        let sources = [| saying [ "a"; "b"; "v" ] said; SourceBinding.InMemory([| 1 |], typeof<int>); saying [ "k" ] [] |]
        Assert.Equal<ColumnOrder list>(said, KnownOrder.saidBy sources (LogicalPlanSource.Slot 0))
        for source in [ LogicalPlanSource.Slot 1; LogicalPlanSource.Slot 2; LogicalPlanSource.Slot 3; LogicalPlanSource.Slot -1; LogicalPlanSource.Empty ] do
            Assert.Empty(KnownOrder.saidBy sources source)
        // The same rules for an engine to choose by, and the source to have checked.
        let orders = Kaminari.Samidare.RowOrders sources
        let table = scan 0 [ "a"; "b"; "v" ]
        Assert.Equal<ColumnOrder list>(said, orders.Of(LogicalPlan.Filter(table, plus "v")))
        Assert.Equal(0, orders.Source(LogicalPlan.Filter(table, plus "v")))
        Assert.Equal<ColumnOrder list>([ sorted "v"; key "a"; { said.[1] with Column = "b" } ], orders.Of(LogicalPlan.Sort(table, [ by "v" ])))
        Assert.Empty(orders.Of(scan 2 [ "k" ]))
        Assert.Equal(-1, orders.Source(scan 2 [ "k" ]))
        Assert.Equal(-1, orders.Source(scan 1 [ "k" ]))
        Assert.Equal(-1, orders.Source(LogicalPlan.Union(table, table, true)))

    [<Fact>]
    let ``The complete optimizer leans on what sources say only where it is asked to`` () =
        let sources = [| saying [ "a"; "b"; "v" ] [ key "a"; key "b" ] |]
        let table = scan 0 [ "a"; "b"; "v" ]
        let plan = LogicalPlan.Sort(LogicalPlan.Filter(table, ScalarExpr.Binary(BinaryOp.Gt, col "v", ScalarExpr.Literal(LiteralValue.Int32 0))), [ by "a"; by "b" ])
        // A backend that checks no order, and a plan kept for other sources: the Sort stays.
        Assert.Equal<SortOrder list list>([ [ by "a"; by "b" ] ], sorts (LogicalOptimizer.optimizeComplete false false sources plan))
        let optimized, slots = LogicalOptimizer.optimizeCompleteInOrder false false sources plan
        Assert.Empty(sorts optimized)
        Assert.Equal<int list>([ 0 ], slots)
        // Nothing to lean on: nothing comes with the plan.
        let silent = [| saying [ "a"; "b"; "v" ] [] |]
        let kept, none = LogicalOptimizer.optimizeCompleteInOrder false false silent plan
        Assert.Equal<SortOrder list list>([ [ by "a"; by "b" ] ], sorts kept)
        Assert.Empty none

    /// A backend for the SQL front end that has sources check their order, or does not.
    let private backend (checks: bool) =
        { new IQueryBackend with
            member _.CreatePushdownFailure(_, _, feature) = System.NotSupportedException feature :> exn
          interface IBackendCapabilities with
              member _.IsRegexPatternSupported _ = true
              member _.IsDateTextSupported(_, _) = true
              member _.SupportsAssertions = true
              member _.RunsWindowFrames = true
              member _.ChecksSourceOrder = checks
              member _.CountsDistinctByGrouping = false
              member _.SharesRepeatedSubplanItself _ = false
              member _.RepeatsSubplans = false
              member _.GroupsFasterByNumbers = false
              member _.HasEnumType = true
              member _.CallsBack = true
              member _.IsEngineType _ = false
          interface ISourceBinder with
              member _.TryBindExternalSource _ = None }

    [<Fact>]
    let ``A SQL query's plan comes with the sources it leans on, for a backend that has them checked`` () =
        let catalog = Kaminari.Samidare.Sql.SqlCatalog()
        match saying [ "a"; "b"; "v" ] [ key "a"; key "b" ] with
        | SourceBinding.Table table -> catalog.Register("said", table)
        | _ -> ()
        let text = "select a, v from said where v > 0 order by a, b"
        let struct (plan, sources, inOrder) = Kaminari.Samidare.SqlFrontend.Plan(catalog, backend true, text)
        Assert.Empty(sorts plan)
        Assert.Equal<int array>([| 0 |], inOrder)
        Assert.Single sources |> ignore
        let struct (sorting, _, none) = Kaminari.Samidare.SqlFrontend.Plan(catalog, backend false, text)
        Assert.Single(sorts sorting) |> ignore
        Assert.Empty none
        // Another order than the one said is sorted for either.
        let struct (other, _, slots) = Kaminari.Samidare.SqlFrontend.Plan(catalog, backend true, "select a, v from said order by v")
        Assert.Single(sorts other) |> ignore
        Assert.Empty slots

    // -------------------------------------------------------------------------------------------------------------
    // The keys a merge join reads its inputs by

    let private pair left right = { Left = left; Right = right; Descending = false; NullsLast = ValueNone }
    let private nullsAt (last: bool) column = { Column = column; Descending = false; NullsLast = ValueSome last }
    let private down column = { Column = column; Descending = true; NullsLast = ValueNone }

    [<Fact>]
    let ``Merge keys come in the order of the inputs, not in the one they are written in`` () =
        let known = [ key "a"; key "b"; key "c" ], [ key "x"; key "y" ]
        for leftKeys, rightKeys in [ [ "a"; "b" ], [ "x"; "y" ]; [ "b"; "a" ], [ "y"; "x" ] ] do
            Assert.Equal<MergeKey list>([ pair "a" "x"; pair "b" "y" ], KnownOrder.mergeKeys leftKeys rightKeys (fst known) (snd known))
        // More of an order than the keys take is no matter; a leading key alone pairs alone.
        Assert.Equal<MergeKey list>([ pair "a" "x" ], KnownOrder.mergeKeys [ "a" ] [ "x" ] (fst known) (snd known))
        // The same pairs at other places of the two orders: a with y, b with x while the right is by x, then y.
        Assert.Empty(KnownOrder.mergeKeys [ "a"; "b" ] [ "y"; "x" ] (fst known) (snd known))
        Assert.Empty(KnownOrder.mergeKeys [ "a"; "b" ] [ "x"; "y" ] [ key "a"; key "b" ] [ key "y"; key "x" ])
        Assert.Equal<MergeKey list>([ pair "b" "y"; pair "a" "x" ], KnownOrder.mergeKeys [ "a"; "b" ] [ "x"; "y" ] [ key "b"; key "a" ] [ key "y"; key "x" ])

    [<Fact>]
    let ``Orders that do not lead with the keys give no merge keys`` () =
        // The order's second column as the only key.
        Assert.Empty(KnownOrder.mergeKeys [ "b" ] [ "x" ] [ key "a"; key "b" ] [ key "x" ])
        Assert.Empty(KnownOrder.mergeKeys [ "a" ] [ "y" ] [ key "a" ] [ key "x"; key "y" ])
        // Fewer known columns than keys, on either side; a column that is no key among the leading ones.
        Assert.Empty(KnownOrder.mergeKeys [ "a"; "b" ] [ "x"; "y" ] [ key "a" ] [ key "x"; key "y" ])
        Assert.Empty(KnownOrder.mergeKeys [ "a"; "b" ] [ "x"; "y" ] [ key "a"; key "b" ] [ key "x" ])
        Assert.Empty(KnownOrder.mergeKeys [ "a"; "c" ] [ "x"; "y" ] [ key "a"; key "b"; key "c" ] [ key "x"; key "y" ])
        Assert.Empty(KnownOrder.mergeKeys [ "a" ] [ "x" ] [] [ key "x" ])
        Assert.Empty(KnownOrder.mergeKeys [ "a" ] [ "x" ] [ key "a" ] [])
        Assert.Empty(KnownOrder.mergeKeys [] [] [ key "a" ] [ key "x" ])

    [<Fact>]
    let ``Merge keys have one direction on both sides`` () =
        Assert.Empty(KnownOrder.mergeKeys [ "a" ] [ "x" ] [ key "a" ] [ down "x" ])
        Assert.Empty(KnownOrder.mergeKeys [ "a" ] [ "x" ] [ down "a" ] [ key "x" ])
        Assert.Equal<MergeKey list>([ { pair "a" "x" with Descending = true } ], KnownOrder.mergeKeys [ "a" ] [ "x" ] [ down "a" ] [ down "x" ])
        // Key by key: the second pair's directions differ.
        Assert.Empty(KnownOrder.mergeKeys [ "a"; "b" ] [ "x"; "y" ] [ key "a"; key "b" ] [ key "x"; down "y" ])
        Assert.Equal<MergeKey list>(
            [ pair "a" "x"; { pair "b" "y" with Descending = true } ],
            KnownOrder.mergeKeys [ "a"; "b" ] [ "x"; "y" ] [ key "a"; down "b" ] [ key "x"; down "y" ])

    [<Fact>]
    let ``Merge keys have their nulls at one end, the one said by the side that holds nulls`` () =
        let keys left right = KnownOrder.mergeKeys [ "a" ] [ "x" ] [ left "a" ] [ right "x" ]
        Assert.Empty(keys (nullsAt false) (nullsAt true))
        Assert.Empty(keys (nullsAt true) (nullsAt false))
        for last in [ false; true ] do
            let said = [ { pair "a" "x" with NullsLast = ValueSome last } ]
            Assert.Equal<MergeKey list>(said, keys (nullsAt last) (nullsAt last))
            // A side without nulls is in order with either end.
            Assert.Equal<MergeKey list>(said, keys key (nullsAt last))
            Assert.Equal<MergeKey list>(said, keys (nullsAt last) key)
        Assert.Equal<MergeKey list>([ pair "a" "x" ], keys key key)
        // Key by key: each takes the end said for it.
        Assert.Equal<MergeKey list>(
            [ { pair "a" "x" with NullsLast = ValueSome true }; { pair "b" "y" with NullsLast = ValueSome false } ],
            KnownOrder.mergeKeys [ "a"; "b" ] [ "x"; "y" ] [ key "a"; nullsAt false "b" ] [ nullsAt true "x"; key "y" ])
        Assert.Empty(KnownOrder.mergeKeys [ "a"; "b" ] [ "x"; "y" ] [ key "a"; nullsAt false "b" ] [ key "x"; nullsAt true "y" ])

    [<Fact>]
    let ``A pair written twice is one merge key, a column paired with two is none`` () =
        Assert.Equal<MergeKey list>([ pair "a" "x" ], KnownOrder.mergeKeys [ "a"; "a" ] [ "x"; "x" ] [ key "a"; key "b" ] [ key "x"; key "y" ])
        Assert.Equal<MergeKey list>(
            [ pair "a" "x"; pair "b" "y" ],
            KnownOrder.mergeKeys [ "b"; "a"; "b" ] [ "y"; "x"; "y" ] [ key "a"; key "b" ] [ key "x"; key "y" ])
        // a = x and a = y; a = x and b = x.
        Assert.Empty(KnownOrder.mergeKeys [ "a"; "a" ] [ "x"; "y" ] [ key "a"; key "b" ] [ key "x"; key "y" ])
        Assert.Empty(KnownOrder.mergeKeys [ "a"; "b" ] [ "x"; "x" ] [ key "a"; key "b" ] [ key "x"; key "y" ])
        // An order that names a column twice orders the rows by one pair, not by the two.
        Assert.Empty(KnownOrder.mergeKeys [ "a"; "b" ] [ "x"; "y" ] [ key "a"; key "a" ] [ key "x"; key "x" ])

    /// Slot 0 says a, b, c and slot 1 x, y (no nulls); slot 2 says nothing; slot 3 says w, slot 4 x with nulls last.
    let private said =
        [| saying [ "a"; "b"; "c"; "v" ] [ key "a"; key "b"; key "c" ]
           saying [ "x"; "y"; "w" ] [ key "x"; key "y" ]
           saying [ "k"; "w" ] []
           saying [ "k"; "w" ] [ key "w" ]
           saying [ "x"; "y" ] [ nullsAt true "x" ] |]

    let private abc = scan 0 [ "a"; "b"; "c"; "v" ]
    let private xy = scan 1 [ "x"; "y"; "w" ]

    /// What RowOrders.Merge gives for a plan over `said`: the keys, the left's slot, the right's.
    let private merged (plan: LogicalPlan) =
        let keys, leftSlot, rightSlot = (Kaminari.Samidare.RowOrders said).Merge plan
        List.ofArray keys, leftSlot, rightSlot

    let private joined how left right (leftOn: ScalarExpr list) (rightOn: ScalarExpr list) =
        LogicalPlan.Join(left, right, leftOn, rightOn, how, None, JoinKeyCoalescing.Default, false, false)

    let private unmerged: MergeKey list * int * int = [], -1, -1

    [<Fact>]
    let ``A join of two sources in the order of its keys is one to merge, leaning on both`` () =
        for how in [ JoinKind.Inner; JoinKind.Left; JoinKind.Semi; JoinKind.Anti ] do
            Assert.Equal(([ pair "a" "x" ], 0, 1), merged (joined how abc xy [ col "a" ] [ col "x" ]))
        Assert.Equal(([ pair "a" "x"; pair "b" "y" ], 0, 1), merged (joined JoinKind.Inner abc xy [ col "b"; col "a" ] [ col "y"; col "x" ]))
        Assert.Equal(([ pair "x" "a"; pair "y" "b" ], 1, 0), merged (joined JoinKind.Inner xy abc [ col "x"; col "y" ] [ col "a"; col "b" ]))
        // The same source on both sides.
        Assert.Equal(([ pair "a" "a" ], 0, 0), merged (joined JoinKind.Inner abc abc [ col "a" ] [ col "a" ]))
        Assert.Equal(([ pair "a" "x" ], 0, 1), merged (joined JoinKind.Inner abc xy [ col "a"; col "a" ] [ col "x"; col "x" ]))
        // The nulls place the right's source says.
        Assert.Equal(([ { pair "a" "x" with NullsLast = ValueSome true } ], 0, 4), merged (joined JoinKind.Inner abc (scan 4 [ "x"; "y" ]) [ col "a" ] [ col "x" ]))

    [<Fact>]
    let ``Joins of other kinds, on other keys or in other orders are not ones to merge`` () =
        Assert.Equal(unmerged, merged (joined JoinKind.Full abc xy [ col "a" ] [ col "x" ]))
        Assert.Equal(unmerged, merged (joined JoinKind.Cross abc xy [ col "a" ] [ col "x" ]))
        Assert.Equal(unmerged, merged (joined JoinKind.Cross abc xy [] []))
        Assert.Equal(unmerged, merged (joined JoinKind.Inner abc xy [] []))
        // A computed key, on either side, and one under the name of an ordered column.
        Assert.Equal(unmerged, merged (joined JoinKind.Inner abc xy [ plus "a" ] [ col "x" ]))
        Assert.Equal(unmerged, merged (joined JoinKind.Inner abc xy [ col "a" ] [ plus "x" ]))
        Assert.Equal(unmerged, merged (joined JoinKind.Inner abc xy [ ScalarExpr.Alias(plus "a", "a") ] [ col "x" ]))
        Assert.Equal(unmerged, merged (joined JoinKind.Inner (LogicalPlan.WithColumns(abc, [ "a", plus "a" ])) xy [ col "a" ] [ col "x" ]))
        // The order's second column as the only key; pairs at other places; a column paired with two.
        Assert.Equal(unmerged, merged (joined JoinKind.Inner abc xy [ col "b" ] [ col "x" ]))
        Assert.Equal(unmerged, merged (joined JoinKind.Inner abc xy [ col "a"; col "b" ] [ col "y"; col "x" ]))
        Assert.Equal(unmerged, merged (joined JoinKind.Inner abc xy [ col "a"; col "a" ] [ col "x"; col "y" ]))
        // A source that says nothing, on either side; a side in no order (a union).
        Assert.Equal(unmerged, merged (joined JoinKind.Inner abc (scan 2 [ "k"; "w" ]) [ col "a" ] [ col "k" ]))
        Assert.Equal(unmerged, merged (joined JoinKind.Inner (scan 2 [ "k"; "w" ]) xy [ col "k" ] [ col "x" ]))
        Assert.Equal(unmerged, merged (joined JoinKind.Inner (LogicalPlan.Union(abc, abc, true)) xy [ col "a" ] [ col "x" ]))
        // Directions and nulls places that differ.
        let descending = LogicalPlan.Sort(xy, [ { by "x" with Descending = true } ])
        Assert.Equal(unmerged, merged (joined JoinKind.Inner abc descending [ col "a" ] [ col "x" ]))
        let nullsFirst = LogicalPlan.Sort(scan 2 [ "k"; "w" ], [ by "k" ])
        Assert.Equal(unmerged, merged (joined JoinKind.Inner nullsFirst (scan 4 [ "x"; "y" ]) [ col "k" ] [ col "x" ]))
        // No join.
        Assert.Equal(unmerged, merged abc)
        Assert.Equal(unmerged, merged (LogicalPlan.Filter(joined JoinKind.Inner abc xy [ col "a" ] [ col "x" ], plus "v")))

    [<Fact>]
    let ``Keys under an alias and orders carried under other names are merged by`` () =
        Assert.Equal(([ pair "a" "x" ], 0, 1), merged (joined JoinKind.Inner abc xy [ ScalarExpr.Alias(col "a", "q") ] [ ScalarExpr.Alias(col "x", "q") ]))
        let carried =
            LogicalPlan.Filter(
                LogicalPlan.Project(LogicalPlan.Rename(abc, [ "a" ], [ "a2" ]), [ "v", col "v"; "p", col "a2"; "q", ScalarExpr.Alias(col "b", "inner") ]),
                plus "v")
        Assert.Equal(([ pair "p" "x" ], 0, 1), merged (joined JoinKind.Inner carried xy [ col "p" ] [ col "x" ]))
        Assert.Equal(([ pair "x" "p"; pair "y" "q" ], 1, 0), merged (joined JoinKind.Inner xy carried [ col "y"; col "x" ] [ col "q"; col "p" ]))
        // The left of a join that keeps its order, and what stands above it.
        let kept = LogicalPlan.Limit(LogicalPlan.Join(abc, scan 2 [ "k"; "w" ], [ col "v" ], [ col "k" ], JoinKind.Left, None, JoinKeyCoalescing.Default, false, true), 0L, 9u)
        Assert.Equal(([ pair "a" "x" ], 0, 1), merged (joined JoinKind.Inner kept xy [ col "a" ] [ col "x" ]))
        // The name the key had is another column's now.
        Assert.Equal(unmerged, merged (joined JoinKind.Inner (LogicalPlan.Rename(abc, [ "a"; "v" ], [ "v"; "a" ])) xy [ col "a" ] [ col "x" ]))

    [<Fact>]
    let ``A side in order by a sort of its own leans on no source`` () =
        // Slot 3 says another order (w): the sort's key is known without it, with the place the sort gives nulls.
        let sortedK = LogicalPlan.Sort(scan 3 [ "k"; "w" ], [ by "k" ])
        Assert.Equal(([ { pair "a" "k" with NullsLast = ValueSome false } ], 0, -1), merged (joined JoinKind.Inner abc sortedK [ col "a" ] [ col "k" ]))
        Assert.Equal(([ { pair "k" "a" with NullsLast = ValueSome false } ], -1, 0), merged (joined JoinKind.Inner sortedK abc [ col "k" ] [ col "a" ]))
        // Both sides sorted in the plan, over sources that say nothing or another order.
        let sortedSilent = LogicalPlan.Filter(LogicalPlan.Sort(scan 2 [ "k"; "w" ], [ { by "k" with NullsLast = true } ]), plus "w")
        let nullsLast = LogicalPlan.Sort(scan 3 [ "k"; "w" ], [ { by "k" with NullsLast = true } ])
        Assert.Equal(([ { pair "k" "k" with NullsLast = ValueSome true } ], -1, -1), merged (joined JoinKind.Semi sortedSilent nullsLast [ col "k" ] [ col "k" ]))
        // The sort's own key first, then, among its ties, the source's: the second pair is by what slots 3 and 1 say.
        let both = joined JoinKind.Inner sortedK (LogicalPlan.Sort(xy, [ by "y" ])) [ col "k"; col "w" ] [ col "y"; col "x" ]
        Assert.Equal(([ { pair "k" "y" with NullsLast = ValueSome false }; pair "w" "x" ], 3, 1), merged both)

    [<Fact>]
    let ``A sorted side whose order takes what its source says leans on it`` () =
        // Sorted by v, then, among its ties, in the source's order (a): the second pair is by what slot 0 says.
        let sortedBoth = LogicalPlan.Sort(scan 2 [ "k"; "w" ], [ by "k"; by "w" ])
        let twoKeys = joined JoinKind.Inner (LogicalPlan.Sort(abc, [ by "v" ])) sortedBoth [ col "v"; col "a" ] [ col "k"; col "w" ]
        Assert.Equal(([ { pair "v" "k" with NullsLast = ValueSome false }; { pair "a" "w" with NullsLast = ValueSome false } ], 0, -1), merged twoKeys)
        // That the key holds no null is the source's say too: a sort by the key the source is in order of leans on it.
        let resorted = LogicalPlan.Sort(abc, [ { by "a" with NullsLast = true } ])
        Assert.Equal(([ pair "a" "x" ], 0, 1), merged (joined JoinKind.Inner resorted xy [ col "a" ] [ col "x" ]))
        // Sorted against what the source says: the sort's own order, the source not leaned on.
        let reversed = LogicalPlan.Sort(abc, [ { by "v" with Descending = true } ])
        let down = LogicalPlan.Sort(scan 2 [ "k"; "w" ], [ { by "k" with Descending = true } ])
        Assert.Equal(([ { Left = "v"; Right = "k"; Descending = true; NullsLast = ValueSome false } ], -1, -1), merged (joined JoinKind.Inner reversed down [ col "v" ] [ col "k" ]))

    // -------------------------------------------------------------------------------------------------------------
    // Nodes said to keep an order they do not state, columns equal in every row, and keys behind a cast

    let private keepBoth how nullsEqual left right (leftOn: string list) (rightOn: string list) =
        LogicalPlan.Join(left, right, leftOn |> List.map col, rightOn |> List.map col, how, None, JoinKeyCoalescing.KeepBoth, nullsEqual, false)

    let private classes plan = KnownOrder.equalColumns plan |> List.map Set.toList |> List.sort

    [<Fact>]
    let ``A node said to keep its order has the one it would state`` () =
        let loose = joined JoinKind.Inner abc xy [ col "a" ] [ col "x" ]
        let equal = joined JoinKind.Inner abc xy [ col "a" ] [ col "x" ]
        let said = { facts with KeepsOrder = fun node -> obj.ReferenceEquals(node, loose) }
        Assert.Empty(KnownOrder.ofPlan facts loose)
        Assert.Equal<string list>([ "a"; "b"; "c" ], KnownOrder.ofPlan said loose |> List.map (fun o -> o.Column))
        Assert.Equal<string list>([ "a"; "b"; "c" ], KnownOrder.ofPlan said (LogicalPlan.Filter(loose, plus "v")) |> List.map (fun o -> o.Column))
        // The node itself, not one equal to it.
        Assert.Empty(KnownOrder.ofPlan said equal)
        // No kind is said to keep what no kind that maintains order keeps.
        let all = { facts with KeepsOrder = fun _ -> true }
        for how in [ JoinKind.Full; JoinKind.Cross ] do
            Assert.Empty(KnownOrder.ofPlan all (LogicalPlan.Join(abc, xy, [ col "a" ], [ col "x" ], how, None, JoinKeyCoalescing.Default, false, false)))
        // Groups: the keys the input's order leads with.
        let groups = LogicalPlan.GroupBy(abc, [ col "a"; col "b" ], [ "n", sum "v" ], None, false)
        Assert.Empty(KnownOrder.ofPlan facts groups)
        Assert.Equal<string list>([ "a"; "b" ], KnownOrder.ofPlan all groups |> List.map (fun o -> o.Column))

    [<Fact>]
    let ``RowOrders is told of the joins merged, and the joins above them follow`` () =
        let orders = Kaminari.Samidare.RowOrders said
        let lower = joined JoinKind.Left abc (scan 2 [ "k"; "w" ]) [ col "v" ] [ col "k" ]
        let upper = joined JoinKind.Inner (LogicalPlan.Filter(lower, plus "v")) xy [ col "a" ] [ col "x" ]
        let none, _, _ = orders.Merge upper
        Assert.Empty none
        orders.Keeps lower
        let keys, leftSlot, rightSlot = orders.Merge upper
        Assert.Equal(([ pair "a" "x" ], 0, 1), (List.ofArray keys, leftSlot, rightSlot))
        // What the plan alone gives is told with it: a kept join over a sort of its own leans on no source.
        let sortedLower = joined JoinKind.Inner (LogicalPlan.Sort(scan 3 [ "k"; "w" ], [ by "k" ])) (scan 2 [ "k"; "w" ]) [ col "w" ] [ col "k" ]
        let above = joined JoinKind.Semi sortedLower xy [ col "k" ] [ col "x" ]
        orders.Keeps sortedLower
        let keys, leftSlot, rightSlot = orders.Merge above
        Assert.Equal(([ { pair "k" "x" with NullsLast = ValueSome false } ], -1, 1), (List.ofArray keys, leftSlot, rightSlot))

    [<Fact>]
    let ``The keys of an inner join are equal in every row, and so are what carries them`` () =
        let inner = keepBoth JoinKind.Inner false abc xy [ "a" ] [ "x" ]
        Assert.Equal<string list list>([ [ "a"; "x" ] ], classes inner)
        Assert.Equal<string list list>([ [ "a"; "x" ]; [ "b"; "y" ] ], classes (keepBoth JoinKind.Inner false abc xy [ "a"; "b" ] [ "x"; "y" ]))
        // Not where a null matches a null, nor for rows without a match, nor for a key that is merged into the left's.
        Assert.Empty(classes (keepBoth JoinKind.Inner true abc xy [ "a" ] [ "x" ]))
        for how in [ JoinKind.Left; JoinKind.Full; JoinKind.Semi; JoinKind.Anti ] do
            Assert.Empty(classes (keepBoth how false abc xy [ "a" ] [ "x" ]))
        Assert.Empty(classes (joined JoinKind.Inner abc xy [ col "a" ] [ col "x" ]))
        // A right column under the name the join gives it.
        let suffixed = LogicalPlan.Join(abc, scan 0 [ "a"; "v" ], [ col "a" ], [ col "a" ], JoinKind.Inner, Some "_r", JoinKeyCoalescing.KeepBoth, false, false)
        Assert.Equal<string list list>([ [ "a"; "a_r" ] ], classes suffixed)
        // Carried as an order is, and by a sort; a column written over leaves its class.
        Assert.Equal<string list list>([ [ "a"; "x" ] ], classes (LogicalPlan.Sort(LogicalPlan.Filter(inner, plus "v"), [ by "v" ])))
        Assert.Equal<string list list>([ [ "p"; "q" ] ], classes (LogicalPlan.Project(inner, [ "p", col "a"; "q", col "x"; "v", col "v" ])))
        Assert.Empty(classes (LogicalPlan.Project(inner, [ "p", col "a"; "v", col "v" ])))
        Assert.Equal<string list list>([ [ "a"; "k" ] ], classes (LogicalPlan.Rename(inner, [ "x" ], [ "k" ])))
        Assert.Empty(classes (LogicalPlan.WithColumns(inner, [ "x", plus "x" ])))
        Assert.Equal<string list list>([ [ "a"; "x"; "z" ] ], classes (LogicalPlan.WithColumns(inner, [ "z", col "x" ])))
        Assert.Empty(classes (LogicalPlan.GroupBy(inner, [ col "a"; col "x" ], [ "n", sum "v" ], None, true)))
        // Through joins above: the left's by any that keeps left rows, both sides' and one class of two by an inner one.
        let third = scan 4 [ "x"; "y" ] |> fun t -> LogicalPlan.Rename(t, [ "x"; "y" ], [ "m"; "n" ])
        Assert.Equal<string list list>([ [ "a"; "x" ] ], classes (keepBoth JoinKind.Left false inner third [ "v" ] [ "m" ]))
        Assert.Equal<string list list>([ [ "a"; "m"; "x" ] ], classes (keepBoth JoinKind.Inner false inner third [ "x" ] [ "m" ]))
        Assert.Equal<string list list>([ [ "a"; "x" ] ], classes (keepBoth JoinKind.Inner false third inner [ "n" ] [ "v" ]) |> List.filter (fun c -> c <> [ "n"; "v" ]))

    [<Fact>]
    let ``An order is read by the key a column of it equals`` () =
        let classes = [ Set.ofList [ "a"; "x" ] ]
        Assert.Equal<ColumnOrder list>([ key "x"; key "b" ], KnownOrder.inTermsOf [ "x" ] classes [ key "a"; key "b" ])
        // A column that is a key stays; one equal to a column before it orders nothing more.
        Assert.Equal<ColumnOrder list>([ key "a"; key "b" ], KnownOrder.inTermsOf [ "a" ] classes [ key "a"; key "b" ])
        Assert.Equal<ColumnOrder list>([ key "x"; key "b" ], KnownOrder.inTermsOf [ "x"; "b" ] classes [ key "a"; key "x"; key "b" ])
        Assert.Equal<ColumnOrder list>([ key "a"; key "x" ], KnownOrder.inTermsOf [ "a"; "x" ] classes [ key "a"; key "x" ])
        // Direction and the place of nulls are the order's.
        Assert.Equal<ColumnOrder list>([ { down "x" with NullsLast = ValueSome true } ], KnownOrder.inTermsOf [ "x" ] classes [ { down "a" with NullsLast = ValueSome true } ])
        Assert.Equal<ColumnOrder list>([ key "a" ], KnownOrder.inTermsOf [ "y" ] classes [ key "a" ])

    [<Fact>]
    let ``A join above an inner join merges by either of its keys`` () =
        let orders = Kaminari.Samidare.RowOrders said
        let lower = keepBoth JoinKind.Inner false abc (LogicalPlan.Rename(scan 4 [ "x"; "y" ], [ "x"; "y" ], [ "m"; "n" ])) [ "a" ] [ "m" ]
        let byRight = joined JoinKind.Inner lower xy [ col "m" ] [ col "x" ]
        let none, _, _ = orders.Merge byRight
        Assert.Empty none
        orders.Keeps lower
        let keys, leftSlot, rightSlot = orders.Merge byRight
        Assert.Equal(([ pair "m" "x" ], 0, 1), (List.ofArray keys, leftSlot, rightSlot))
        // As the right side: its order is still the first table's.
        let keys, leftSlot, rightSlot = orders.Merge(joined JoinKind.Semi xy lower [ col "x" ] [ col "m" ])
        Assert.Equal(([ pair "x" "m" ], 1, 0), (List.ofArray keys, leftSlot, rightSlot))
        // A left join's right key holds nulls among the left's keys in order.
        let left = keepBoth JoinKind.Left false abc (LogicalPlan.Rename(scan 4 [ "x"; "y" ], [ "x"; "y" ], [ "m"; "n" ])) [ "a" ] [ "m" ]
        orders.Keeps left
        let unpaired, _, _ = orders.Merge(joined JoinKind.Inner left xy [ col "m" ] [ col "x" ])
        Assert.Empty unpaired

    [<Fact>]
    let ``A key is in the order of the column it casts to a wider integer`` () =
        let typed = LogicalSchema.OfFields [ "s", LogicalTypes.Int16; "i", LogicalTypes.Int32; "u", LogicalTypes.UInt32; "l", LogicalTypes.Int64; "w", LogicalTypes.UInt64; "f", LogicalTypes.Float32; "t", LogicalTypes.String ]
        let cast name target = ScalarExpr.Cast(col name, target, false)
        let column key = KnownOrder.keyColumn typed key
        Assert.Equal(Some "i", column (col "i"))
        Assert.Equal(Some "i", column (ScalarExpr.Alias(col "i", "k")))
        Assert.Equal(Some "i", column (cast "i" LogicalTypes.Int64))
        Assert.Equal(Some "s", column (ScalarExpr.Alias(ScalarExpr.Cast(cast "s" LogicalTypes.Int32, LogicalTypes.Int64, true), "k")))
        Assert.Equal(Some "u", column (cast "u" LogicalTypes.Int64))
        Assert.Equal(Some "l", column (cast "l" LogicalTypes.Int64))
        // A cast that may change a value, or to no integer, is in no order known.
        Assert.Equal(None, column (cast "l" LogicalTypes.Int32))
        Assert.Equal(None, column (cast "u" LogicalTypes.Int32))
        Assert.Equal(None, column (cast "i" LogicalTypes.UInt64))
        Assert.Equal(None, column (cast "w" LogicalTypes.Int64))
        Assert.Equal(None, column (cast "f" LogicalTypes.Float64))
        Assert.Equal(None, column (cast "i" LogicalTypes.Float64))
        Assert.Equal(None, column (cast "t" LogicalTypes.Int64))
        Assert.Equal(None, column (cast "missing" LogicalTypes.Int64))
        Assert.Equal(None, column (plus "i"))
        Assert.Equal(Some [ "i"; "s" ], KnownOrder.keyColumns typed [ cast "i" LogicalTypes.Int64; col "s" ])
        // Keys written as such casts are equal in the rows of an inner join, as the columns are; one cast to fewer values says nothing.
        let ints = LogicalPlan.Scan(LogicalPlanSource.Slot 0, LogicalSchema.OfFields [ "i", LogicalTypes.Int32; "v", LogicalTypes.Int32 ])
        let longs = LogicalPlan.Scan(LogicalPlanSource.Slot 1, LogicalSchema.OfFields [ "l", LogicalTypes.Int64 ])
        let on (leftKey: ScalarExpr) (rightKey: ScalarExpr) = LogicalPlan.Join(ints, longs, [ leftKey ], [ rightKey ], JoinKind.Inner, None, JoinKeyCoalescing.KeepBoth, false, false)
        Assert.Equal<string list list>([ [ "i"; "l" ] ], KnownOrder.equalColumns (on (cast "i" LogicalTypes.Int64) (col "l")) |> List.map Set.toList)
        Assert.Empty(KnownOrder.equalColumns (on (col "i") (cast "l" LogicalTypes.Int32)))
        Assert.Equal(None, KnownOrder.keyColumns typed [ col "i"; plus "s" ])
        // A join whose keys are written so is one to merge, named by the columns.
        let orders = Kaminari.Samidare.RowOrders said
        let keys, leftSlot, rightSlot = orders.Merge(joined JoinKind.Inner abc xy [ cast "a" LogicalTypes.Int64 ] [ ScalarExpr.Alias(cast "x" LogicalTypes.Int64, "k") ])
        Assert.Equal(([ pair "a" "x" ], 0, 1), (List.ofArray keys, leftSlot, rightSlot))
        Assert.Equal("a", orders.KeyColumn(abc, cast "a" LogicalTypes.Int64))
        Assert.Null(orders.KeyColumn(abc, plus "a"))
        let narrowed, _, _ = orders.Merge(joined JoinKind.Inner abc xy [ cast "a" LogicalTypes.Int16 ] [ cast "x" LogicalTypes.Int16 ])
        Assert.Empty narrowed

    // -------------------------------------------------------------------------------------------------------------
    // Groupings of rows that come group after group, and sorts of rows that come in their order

    let private groupedBy (keys: ScalarExpr list) input = LogicalPlan.GroupBy(input, keys, [ "n", sum "v" ], None, false)

    /// What RowOrders.Grouping gives for a plan over `said`: the columns, and the slot leaned on.
    let private grouping (plan: LogicalPlan) =
        let order, slot = (Kaminari.Samidare.RowOrders said).Grouping plan
        List.ofArray order, slot

    let private ungrouped: ColumnOrder list * int = [], -1

    [<Fact>]
    let ``A grouping by the columns that lead its rows' order is one to do as they come`` () =
        Assert.Equal(([ key "a" ], 0), grouping (groupedBy [ col "a" ] abc))
        // In the order of the rows, not the one the keys are written in; under an alias, and written twice.
        Assert.Equal(([ key "a"; key "b" ], 0), grouping (groupedBy [ col "b"; col "a" ] abc))
        Assert.Equal(([ key "a" ], 0), grouping (groupedBy [ ScalarExpr.Alias(col "a", "k"); col "a" ] abc))
        Assert.Equal(([ key "a"; key "b"; key "c" ], 0), grouping (groupedBy [ col "c"; col "a"; col "b" ] (LogicalPlan.Filter(abc, plus "v"))))
        // With the end its nulls are said to be at.
        Assert.Equal(([ nullsAt true "x" ], 4), grouping (LogicalPlan.GroupBy(scan 4 [ "x"; "y" ], [ col "x" ], [], None, true)))
        // All the keys, and nothing between them: rows equal in a and c do not stand together in an order by a, b, c.
        Assert.Equal(ungrouped, grouping (groupedBy [ col "b" ] abc))
        Assert.Equal(ungrouped, grouping (groupedBy [ col "a"; col "c" ] abc))
        Assert.Equal(ungrouped, grouping (groupedBy [ col "a"; col "v" ] abc))
        Assert.Equal(ungrouped, grouping (groupedBy [ plus "a" ] abc))
        Assert.Equal(ungrouped, grouping (groupedBy [ col "k" ] (scan 2 [ "k"; "w" ])))
        Assert.Equal(ungrouped, grouping (LogicalPlan.GroupBy(abc, [], [ "n", sum "v" ], None, false)))
        Assert.Equal(ungrouped, grouping abc)

    [<Fact>]
    let ``A grouping of rows a sort of the plan puts in order leans on no source`` () =
        Assert.Equal(([ { key "k" with NullsLast = ValueSome false } ], -1), grouping (groupedBy [ col "k" ] (LogicalPlan.Sort(scan 2 [ "k"; "w"; "v" ], [ by "k" ]))))
        // By a column an inner join makes equal to the one the rows are in order of.
        let orders = Kaminari.Samidare.RowOrders said
        let lower = keepBoth JoinKind.Inner false abc xy [ "a" ] [ "x" ]
        orders.Keeps lower
        let order, slot = orders.Grouping(groupedBy [ col "x" ] lower)
        Assert.Equal(([ key "x" ], 0), (List.ofArray order, slot))
        // Told of a grouping done so, what is above it follows: its groups come in the order of its keys.
        let groups = groupedBy [ col "a"; col "b" ] abc
        let above = joined JoinKind.Inner groups xy [ col "a"; col "b" ] [ col "x"; col "y" ]
        let before, _, _ = orders.Merge above
        Assert.Empty before
        orders.Keeps groups
        let keys, leftSlot, rightSlot = orders.Merge above
        Assert.Equal(([ pair "a" "x"; pair "b" "y" ], 0, 1), (List.ofArray keys, leftSlot, rightSlot))

    [<Fact>]
    let ``A sort of rows known to come in its order is told, with the source that says so`` () =
        let orders = Kaminari.Samidare.RowOrders said
        let sorted (plan: LogicalPlan) =
            let inOrder, slot = orders.Sorted plan
            inOrder, slot
        Assert.Equal((true, 0), sorted (LogicalPlan.Sort(abc, [ by "a"; by "b" ])))
        Assert.Equal((false, -1), sorted (LogicalPlan.Sort(abc, [ by "b" ])))
        Assert.Equal((false, -1), sorted (LogicalPlan.Sort(abc, [ { by "a" with Descending = true } ])))
        Assert.Equal((false, -1), sorted (LogicalPlan.Sort(scan 2 [ "k"; "w" ], [ by "k" ])))
        // By what the plan alone tells: a sort of its own beneath.
        Assert.Equal((true, -1), sorted (LogicalPlan.Sort(LogicalPlan.Sort(scan 2 [ "k"; "w" ], [ by "k" ]), [ by "k" ])))
        // Groups in no order the plan states, until the grouping is said to be done as its rows come.
        let groups = groupedBy [ col "a" ] abc
        Assert.Equal((false, -1), sorted (LogicalPlan.Sort(groups, [ by "a" ])))
        orders.Keeps groups
        Assert.Equal((true, 0), sorted (LogicalPlan.Sort(groups, [ by "a" ])))
        Assert.Equal((false, -1), sorted (LogicalPlan.Sort(groups, [ by "n" ])))
        Assert.Equal((false, -1), sorted groups)

    [<Fact>]
    let ``A sort left out orders nothing: what is above it leans on what its input's order rests on`` () =
        let orders = Kaminari.Samidare.RowOrders said
        // (Slot 4 says x with nulls last: the sort asks for what the source says.)
        let rows = scan 4 [ "x"; "y"; "v" ]
        let last = { by "x" with NullsLast = true }
        let sort = LogicalPlan.Sort(rows, [ last ])
        let groups = groupedBy [ col "x" ] sort
        let join = joined JoinKind.Inner sort xy [ col "x" ] [ col "x" ]
        let grouping () = let order, slot = orders.Grouping groups in List.ofArray order |> List.map (fun o -> o.Column), slot
        let merge () = let keys, leftSlot, rightSlot = orders.Merge join in keys.Length, leftSlot, rightSlot
        let sorted () = let inOrder, slot = orders.Sorted(LogicalPlan.Sort(sort, [ last ])) in inOrder, slot
        // While the sort sorts, the plan alone gives the order.
        Assert.Equal(([ "x" ], -1), grouping ())
        Assert.Equal((1, -1, 1), merge ())
        Assert.Equal((true, -1), sorted ())
        // Left out, the rows come as the source gives them: it is the one to check.
        orders.LeavesOut sort
        Assert.Equal(([ "x" ], 4), grouping ())
        Assert.Equal((1, 4, 1), merge ())
        Assert.Equal((true, 4), sorted ())
        // The node itself: an equal one still sorts.
        let order, slot = orders.Grouping(groupedBy [ col "x" ] (LogicalPlan.Sort(rows, [ last ])))
        Assert.Equal(([ "x" ], -1), (List.ofArray order |> List.map (fun o -> o.Column), slot))
        // A sort of rows in no order, left out by mistake, would leave none: nothing is made up for it.
        let unsorted = LogicalPlan.Sort(scan 2 [ "k"; "w"; "v" ], [ by "k" ])
        orders.LeavesOut unsorted
        Assert.Empty(orders.Of unsorted)

    [<Fact>]
    let ``A rename that leaves two columns with one name says no order`` () =
        // b is the column that was a, the rows' order, and the one that was there before: a name does not say which.
        let twice = LogicalPlan.Rename(scan 0 [ "b"; "a"; "v" ], [ "a" ], [ "b" ])
        Assert.Empty(order twice)
        Assert.Empty(order (LogicalPlan.Project(twice, [ "k", col "b"; "v", col "v" ])))
        Assert.False(KnownOrder.isRedundantSort facts (LogicalPlan.Sort(twice, [ by "b" ])))
        // One that swaps two names leaves each once.
        Assert.Equal<string list>([ "b"; "a" ], columns (LogicalPlan.Rename(scan 0 [ "a"; "b"; "v" ], [ "a"; "b" ], [ "b"; "a" ])))
        Assert.Equal<string list>([ "k"; "b"; "c" ], columns (LogicalPlan.Rename(t, [ "a" ], [ "k" ])))
