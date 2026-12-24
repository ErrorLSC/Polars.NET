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
              LogicalPlan.Unpivot(t, [ "a" ], Some [ "v" ], "variable", "value")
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
              member _.SharesRepeatedSubplanItself _ = false
              member _.IsEngineAssembly _ = false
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

