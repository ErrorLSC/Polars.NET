namespace Kaminari.Samidare.IR.Passes

open System.Collections.Generic
open Kaminari.Samidare.IR

/// Drops order guarantees whose effect cannot be observed.
///
/// LINQ groups come out in the order their keys first appear, so every GroupBy keeps its order by default, which
/// costs about 10% on high-cardinality groupings. Order is relaxed only where it provably does not matter:
/// - A GroupBy beneath a sort over all of its keys: each group has a distinct position, so the sort leaves no ties
///   for the (stable) sort to break by input order.
/// - Rows feeding order-free aggregations (Sum, Count, Min, Max, Mean, ...; not First, Last or List): a projection
///   made only of such aggregations, and a GroupBy whose order is relaxed and whose aggregations are all order-free.
///   Beneath them a GroupBy keeps no order and a Sort is dead and removed.
/// - Windows read order only inside their partitions, so a sort that, with the partition columns, covers a GroupBy's
///   keys leaves its groups' order unobserved. A window of order-free aggregations or of a rank that gives ties one
///   rank reads no order at all.
/// - The inputs of a join, union or order-free grouping-sets node whose own order is not observed.
/// - A Union without its duplicates, which keeps the first of equal rows at its place: a Distinct of both sides in no order.
/// - A shared subplan, as far as none of its consumers observes its order.
/// - With unstable sorts allowed (the query's optimization option), the input of any sort.
/// - The right side of an inner or left join whose rows are unique on the join's keys (groups by them, distinct ones):
///   its order is observed only among the matches of one left row, of which there is one at most.
/// - The right side of a semi or anti join (an EXISTS / IN subquery): only which keys it holds is observed.
/// - A Distinct whose order is not observed. Its input is freed too when the kept row cannot depend on order
///   (whole-row distinct, or keep Any / None).
/// Anything else keeps its order. A GroupBy's input keeps its order unless the rules above free it, since
/// aggregations such as First and Last read it.
module internal GroupOrderRelaxation =

    /// What the consumer of a plan observes of its row order.
    [<RequireQualifiedAccess>]
    type private OrderNeed =
        /// The rows' order is observed.
        | Ordered
        /// Only the rows themselves are observed, not their order.
        | Unordered
        /// Their order is observed only among rows equal on these columns (by which they are sorted, or matched): not at all when the rows are unique on them.
        | SortedBy of columns: Set<string>

    /// The output column of a group key, when it is a plain or aliased column.
    let private keyName (key: ScalarExpr) =
        match key with
        | ScalarExpr.Column name -> Some name
        | ScalarExpr.Alias(_, name) -> Some name
        | _ -> None

    let private isOrderFreeAgg (kind: AggKind) =
        match kind with
        | AggKind.First
        | AggKind.Last
        | AggKind.FirstNonNull
        | AggKind.LastNonNull
        | AggKind.List
        | AggKind.Counts(CountMeasure.MostFrequent _) -> false
        | _ -> true

    /// Whether an expression is a function of order-free aggregations of its input only (every column read inside
    /// such an aggregation), so its value does not depend on the order of the input rows.
    let rec private isOrderFreeAggregate (insideAgg: bool) (expr: ScalarExpr) =
        let recurse = isOrderFreeAggregate insideAgg
        match expr with
        | ScalarExpr.Column _ -> insideAgg
        | ScalarExpr.Literal _ -> true
        | ScalarExpr.Aggregation(kind, inner, _) ->
            not insideAgg && isOrderFreeAgg kind && (inner |> Option.forall (isOrderFreeAggregate true))
        | ScalarExpr.Alias(inner, _)
        | ScalarExpr.Unary(_, inner)
        | ScalarExpr.Cast(inner, _, _)
        | ScalarExpr.EnumConvert(_, inner, _) -> recurse inner
        | ScalarExpr.Binary(_, left, right) -> recurse left && recurse right
        // Of the functions that read other rows, these give the same rows or the same value in any order.
        | ScalarExpr.Function((ScalarFunction.Filter | ScalarFunction.Unique | ScalarFunction.NUnique | ScalarFunction.Quantile _), args, _) -> args |> List.forall recurse
        | ScalarExpr.Function(fn, args, _) -> not (ScalarExprOps.isFrameFunction fn) && args |> List.forall recurse
        | ScalarExpr.Conditional(test, ifTrue, ifFalse) -> recurse test && recurse ifTrue && recurse ifFalse
        | ScalarExpr.Coalesce exprs -> exprs |> List.forall recurse
        | _ -> false

    /// Whether an expression is a rank whose value does not depend on the order of the rows: ties share a rank (all
    /// methods but Ordinal, which numbers them in order, and Random), of a value read from the row alone.
    let private isOrderFreeRank (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.Function(ScalarFunction.Rank((RankMethod.Average | RankMethod.Min | RankMethod.Max | RankMethod.Dense), _), args, _) ->
            args |> List.forall (not << ScalarExprOps.dependsOnOtherRows)
        | _ -> false

    /// Whether a projection may read the rows' order (windows, aggregations over the whole input, cumulative functions).
    let private readsOrder (expr: ScalarExpr) = ScalarExprOps.dependsOnOtherRows expr

    /// The partitions in which an expression reads its input's order: one column set per window whose value depends
    /// on order inside its partition. None when it reads order some other way (a frame function, an aggregation over
    /// the whole input, a partition by a computed value). A window of order-free aggregations reads no order.
    let rec private orderReadingPartitions (expr: ScalarExpr) : Set<string> list option =
        let all (exprs: ScalarExpr list) =
            let parts = exprs |> List.map orderReadingPartitions
            if parts |> List.forall Option.isSome then Some(parts |> List.collect Option.get) else None
        match expr with
        | ScalarExpr.Window(inner, partitionBy, _, frame) ->
            let columns =
                partitionBy
                |> List.choose (function
                    | ScalarExpr.Column name -> Some name
                    | _ -> None)
            if partitionBy.IsEmpty || columns.Length <> partitionBy.Length then None
            // Which rows a frame of rows holds depends on the order of those the window's leaves tied.
            elif (match frame with WindowFrame.Between(FrameUnit.Rows, _, _) | WindowFrame.Excluding _ -> false | _ -> isOrderFreeAggregate false inner || isOrderFreeRank inner) then Some []
            else Some [ Set.ofList columns ]
        | ScalarExpr.Column _
        | ScalarExpr.Literal _ -> Some []
        | ScalarExpr.Alias(inner, _)
        | ScalarExpr.Unary(_, inner)
        | ScalarExpr.Cast(inner, _, _)
        | ScalarExpr.EnumConvert(_, inner, _) -> orderReadingPartitions inner
        | ScalarExpr.Binary(_, left, right) -> all [ left; right ]
        | ScalarExpr.Conditional(test, ifTrue, ifFalse) -> all [ test; ifTrue; ifFalse ]
        | ScalarExpr.Coalesce exprs -> all exprs
        | ScalarExpr.Function(_, args, _) when not (ScalarExprOps.dependsOnOtherRows expr) || ScalarExprOps.containsWindow expr ->
            all args
        | _ -> None

    /// The need below a projection-like node: sort columns are traced to the columns they copy; a column
    /// computed by the node does not identify input rows, so it is dropped from the set. Windows read order only
    /// among rows of one partition, which `SortedBy` expresses; several partitionings observe at least the rows
    /// equal on their common columns.
    let private throughProjection (need: OrderNeed) (columns: (string * ScalarExpr) list) (passThrough: bool) =
        let traced =
            match need with
            | OrderNeed.SortedBy sortColumns ->
                let defined = columns |> Map.ofList
                sortColumns
                |> Seq.choose (fun c ->
                    match defined.TryFind c with
                    | Some(ScalarExpr.Column source) -> Some source
                    | Some _ -> None
                    | None -> if passThrough then Some c else None)
                |> Set.ofSeq
                |> OrderNeed.SortedBy
            | other -> other

        if columns |> List.exists (snd >> readsOrder) then
            let partitions = columns |> List.map (snd >> orderReadingPartitions)
            if partitions |> List.forall Option.isSome then
                match partitions |> List.collect Option.get with
                | [] -> traced
                | first :: rest ->
                    let common = rest |> List.fold Set.intersect first
                    match traced with
                    | OrderNeed.Ordered -> OrderNeed.Ordered
                    | OrderNeed.Unordered -> OrderNeed.SortedBy common
                    | OrderNeed.SortedBy observed -> OrderNeed.SortedBy(Set.intersect observed common)
            else
                OrderNeed.Ordered
        else
            traced

    /// What two consumers of the same rows observe together: two that sort, the order among rows equal on the columns both sort by.
    let private bothNeeds (one: OrderNeed) (other: OrderNeed) =
        match one, other with
        | OrderNeed.Unordered, need
        | need, OrderNeed.Unordered -> need
        | OrderNeed.SortedBy a, OrderNeed.SortedBy b -> OrderNeed.SortedBy(Set.intersect a b)
        | _ -> OrderNeed.Ordered

    /// Whether nothing observes the order of a Distinct's rows: no two are equal on columns that hold those it goes by.
    let private isUnobservedDistinct (need: OrderNeed) (input: LogicalPlan) (subset: string list option) =
        match need with
        | OrderNeed.Ordered -> false
        | OrderNeed.Unordered -> true
        | OrderNeed.SortedBy columns ->
            subset |> Option.defaultWith (fun () -> (SchemaInference.inferPlanSchema input).ColumnNames) |> List.forall columns.Contains

    /// What one run over a plan knows and collects.
    type private RelaxRun =
        {
            UnorderedJoins: HashSet<LogicalPlan>
            /// Ties of a sort are unspecified, so nothing observes the order of a sort's input.
            AllowUnstableSort: bool
            /// A grouping on constants has one group, so its order is not observed. Only with column statistics: it
            /// frees the join order beneath, and with fixed selectivities reordering such a query can make it slower.
            RelaxConstantGroups: bool
            /// What the consumers of each Shared subplan observe together, as the run before found it; of one missing, its order.
            SharedNeeds: Map<int, OrderNeed>
            /// What the occurrences of each Shared id met so far observe together.
            FoundNeeds: Dictionary<int, OrderNeed>
            /// The Shared subplans relaxed, by id.
            Relaxed: Dictionary<int, LogicalPlan>
        }

    let rec private relax (run: RelaxRun) (need: OrderNeed) (plan: LogicalPlan) : LogicalPlan =
        let made = relaxNode run need plan
        let kept = LogicalPlanOps.kept plan made
        if not (obj.ReferenceEquals(kept, made)) && run.UnorderedJoins.Remove made then run.UnorderedJoins.Add kept |> ignore
        kept

    and private relaxNode (run: RelaxRun) (need: OrderNeed) (plan: LogicalPlan) : LogicalPlan =
        let relax = relax run
        match plan with
        | LogicalPlan.GroupBy(input, keys, aggs, having, maintainOrder) ->
            let isConstant key =
                match key with
                | ScalarExpr.Literal _
                | ScalarExpr.Alias(ScalarExpr.Literal _, _) -> true
                | _ -> false
            let unobserved =
                match need with
                | _ when run.RelaxConstantGroups && not keys.IsEmpty && keys |> List.forall isConstant -> true
                | OrderNeed.Ordered -> false
                | OrderNeed.Unordered -> true
                | OrderNeed.SortedBy sortColumns ->
                    let names = keys |> List.map keyName
                    not keys.IsEmpty
                    && names |> List.forall Option.isSome
                    && names |> List.forall (fun n -> sortColumns.Contains n.Value)
            let keepsOrder = maintainOrder && not unobserved
            let inputNeed =
                if not keepsOrder && aggs |> List.forall (snd >> isOrderFreeAggregate false) then
                    OrderNeed.Unordered
                else
                    OrderNeed.Ordered
            LogicalPlan.GroupBy(relax inputNeed input, keys, aggs, having, keepsOrder)

        // Nothing downstream observes the order this sort produces.
        | LogicalPlan.Sort(input, _) when need = OrderNeed.Unordered -> relax OrderNeed.Unordered input

        | LogicalPlan.Sort(input, orderings) ->
            let sortColumns =
                orderings
                |> List.choose (fun o ->
                    match o.Expr with
                    | ScalarExpr.Column name -> Some name
                    | _ -> None)
                |> Set.ofList
            // Rows the sort leaves tied keep their input order, observed among rows equal on the consumer's columns too.
            let observed =
                match need with
                | OrderNeed.SortedBy consumerColumns -> Set.union consumerColumns sortColumns
                | _ -> sortColumns
            let inputNeed = if run.AllowUnstableSort then OrderNeed.Unordered else OrderNeed.SortedBy observed
            LogicalPlan.Sort(relax inputNeed input, orderings)

        | LogicalPlan.Filter(input, predicate) ->
            let inputNeed = if readsOrder predicate then OrderNeed.Ordered else need
            LogicalPlan.Filter(relax inputNeed input, predicate)

        // A single row of order-free aggregates: the input's order is not observed.
        | LogicalPlan.Project(input, projections) when
            not projections.IsEmpty && projections |> List.forall (snd >> isOrderFreeAggregate false)
            ->
            LogicalPlan.Project(relax OrderNeed.Unordered input, projections)

        | LogicalPlan.Project(input, projections) ->
            LogicalPlan.Project(relax (throughProjection need projections false) input, projections)

        | LogicalPlan.WithColumns(input, columns) ->
            LogicalPlan.WithColumns(relax (throughProjection need columns true) input, columns)

        | LogicalPlan.Rename(input, existing, renamed) ->
            let inputNeed =
                match need with
                | OrderNeed.SortedBy sortColumns ->
                    let back = List.zip renamed existing |> Map.ofList
                    sortColumns |> Set.map (fun c -> back.TryFind c |> Option.defaultValue c) |> OrderNeed.SortedBy
                | other -> other
            LogicalPlan.Rename(relax inputNeed input, existing, renamed)

        // The result is the left rows in their order; the right side only decides which of them survive. The left order
        // is kept unless nothing observes it.
        | LogicalPlan.Join(left, right, leftOn, rightOn, (JoinKind.Semi | JoinKind.Anti as how), suffix, coalescing, nullsEqual, _) ->
            LogicalPlan.Join(relax need left, relax OrderNeed.Unordered right, leftOn, rightOn, how, suffix, coalescing, nullsEqual, need <> OrderNeed.Unordered)

        // One without its duplicates states an order: where none is observed it is the distinct rows of both, in any.
        | LogicalPlan.Union(left, right, false) when isUnobservedDistinct need plan None ->
            LogicalPlan.Distinct(LogicalPlan.Union(relax OrderNeed.Unordered left, relax OrderNeed.Unordered right, true), None, DistinctKeep.Any, false)

        | LogicalPlan.Union(left, right, isAll) when need = OrderNeed.Unordered ->
            LogicalPlan.Union(relax OrderNeed.Unordered left, relax OrderNeed.Unordered right, isAll)

        // As of a GroupBy: within a level every group has keys of its own, and the levels come in their order anyway.
        | LogicalPlan.GroupingSets(input, spec) ->
            let unobserved =
                match need with
                | OrderNeed.Ordered -> false
                | OrderNeed.Unordered -> true
                | OrderNeed.SortedBy sortColumns -> not spec.KeyAliases.IsEmpty && spec.KeyAliases |> List.forall (fst >> sortColumns.Contains)
            let keepsOrder = spec.MaintainOrder && not unobserved
            let inputNeed =
                if not keepsOrder && spec.Aggs |> List.forall (snd >> isOrderFreeAggregate false) then
                    OrderNeed.Unordered
                else
                    OrderNeed.Ordered
            LogicalPlan.GroupingSets(relax inputNeed input, { spec with MaintainOrder = keepsOrder })

        // Every occurrence gets the same need, that of all its consumers, so all stay equal.
        | LogicalPlan.Shared(id, input) ->
            match run.FoundNeeds.TryGetValue id with
            | true, soFar -> run.FoundNeeds.[id] <- bothNeeds soFar need
            | _ -> run.FoundNeeds.[id] <- need
            match run.Relaxed.TryGetValue id with
            | true, relaxed -> relaxed
            | _ ->
                let relaxed = LogicalPlan.Shared(id, relax (run.SharedNeeds.TryFind id |> Option.defaultValue OrderNeed.Ordered) input)
                run.Relaxed.[id] <- relaxed
                relaxed

        // Nothing observes the join's order, so neither its inputs' order: the join keeps none.
        | LogicalPlan.Join(left, right, leftOn, rightOn, how, suffix, coalescing, nullsEqual, _) when need = OrderNeed.Unordered ->
            let join =
                LogicalPlan.Join(relax OrderNeed.Unordered left, relax OrderNeed.Unordered right, leftOn, rightOn, how, suffix, coalescing, nullsEqual, false)
            run.UnorderedJoins.Add join |> ignore
            join

        | LogicalPlan.Distinct(input, subset, keep, _) when isUnobservedDistinct need input subset ->
            let keptRowIgnoresOrder =
                subset.IsNone
                || (match keep with
                    | DistinctKeep.Any
                    | DistinctKeep.None -> true
                    | DistinctKeep.First
                    | DistinctKeep.Last -> false)
            let inputNeed = if keptRowIgnoresOrder then OrderNeed.Unordered else OrderNeed.Ordered
            LogicalPlan.Distinct(relax inputNeed input, subset, keep, false)

        // The left rows in their order, and behind each its matches in the right's: that order is observed only among the right rows of one key.
        // (Rows equal on a consumer's columns are of left rows equal on those that are the left's.)
        | LogicalPlan.Join(left, right, leftOn, rightOn, (JoinKind.Inner | JoinKind.Left as how), suffix, coalescing, nullsEqual, _) when not rightOn.IsEmpty ->
            let keys = rightOn |> List.choose (function ScalarExpr.Column name -> Some name | _ -> None) |> Set.ofList
            let leftNeed =
                match need with
                | OrderNeed.SortedBy columns ->
                    let own = (SchemaInference.inferPlanSchema left).ColumnNames |> Set.ofList
                    OrderNeed.SortedBy(Set.intersect columns own)
                | _ -> OrderNeed.Ordered
            LogicalPlan.Join(relax leftNeed left, relax (OrderNeed.SortedBy keys) right, leftOn, rightOn, how, suffix, coalescing, nullsEqual, true)

        // As of a join: the left rows in their order (those of the right alone behind them, in the right's). The order of the right rows
        // decides among those equal in all keys, whatever the join's own is worth.
        | LogicalPlan.JoinAsOf(left, right, spec) when not spec.InputsInOrder ->
            let keys = spec.RightOn :: spec.RightBy |> List.choose (function ScalarExpr.Column name -> Some name | _ -> None) |> Set.ofList
            let givesRightRows = match spec.How with AsofKind.Right | AsofKind.Full -> true | _ -> false
            let leftNeed =
                match need with
                | OrderNeed.SortedBy columns ->
                    let own = (SchemaInference.inferPlanSchema left).ColumnNames |> Set.ofList
                    OrderNeed.SortedBy(Set.intersect columns own)
                | other -> other
            let rightNeed = if givesRightRows && need <> OrderNeed.Unordered then OrderNeed.Ordered else OrderNeed.SortedBy keys
            LogicalPlan.JoinAsOf(relax leftNeed left, relax rightNeed right, { spec with MaintainOrder = (need <> OrderNeed.Unordered) })

        // The join's order is observed: it keeps it (a pass may have cleared it on a plan where it was not).
        | LogicalPlan.Join(left, right, leftOn, rightOn, how, suffix, coalescing, nullsEqual, _) ->
            LogicalPlan.Join(relax OrderNeed.Ordered left, relax OrderNeed.Ordered right, leftOn, rightOn, how, suffix, coalescing, nullsEqual, true)

        | other -> LogicalPlanOps.mapInputs (relax OrderNeed.Ordered) other

    /// Relaxes the order guarantees that the plan's consumers cannot observe. The plan's own rows are observed
    /// in order (a single row of order-free aggregates aside).
    /// Runs until what is known of the shared subplans' consumers stays as it is: freeing one can free another nested in it.
    let private relaxToFixpoint (allowUnstableSort: bool) (relaxConstantGroups: bool) (rootNeed: OrderNeed) (plan: LogicalPlan) =
        let rec loop (needs: Map<int, OrderNeed>) =
            let run =
                {
                    UnorderedJoins = HashSet<LogicalPlan>(HashIdentity.Reference)
                    AllowUnstableSort = allowUnstableSort
                    RelaxConstantGroups = relaxConstantGroups
                    SharedNeeds = needs
                    FoundNeeds = Dictionary<int, OrderNeed>()
                    Relaxed = Dictionary<int, LogicalPlan>()
                }
            let result = relax run rootNeed plan
            let found = run.FoundNeeds |> Seq.filter (fun kv -> kv.Value <> OrderNeed.Ordered) |> Seq.map (fun kv -> kv.Key, kv.Value) |> Map.ofSeq
            if found = needs then result, run.UnorderedJoins else loop found
        loop Map.empty

    let apply (plan: LogicalPlan) : LogicalPlan = relaxToFixpoint false false OrderNeed.Ordered plan |> fst

    /// `apply` for a plan of which only the rows are observed, not their order: whether it has any.
    let applyToRowsAlone (plan: LogicalPlan) : LogicalPlan = relaxToFixpoint false false OrderNeed.Unordered plan |> fst

    /// `apply`, or with `rowsAlone` `applyToRowsAlone`, and the join nodes of its result whose output order nothing observes. With `allowUnstableSort` the
    /// plan's sorts leave ties unspecified, so their inputs' order is not observed.
    let applyCollecting (rowsAlone: bool) (allowUnstableSort: bool) (relaxConstantGroups: bool) (plan: LogicalPlan) : LogicalPlan * HashSet<LogicalPlan> =
        relaxToFixpoint allowUnstableSort relaxConstantGroups (if rowsAlone then OrderNeed.Unordered else OrderNeed.Ordered) plan

    let applyCollectingUnorderedJoins (allowUnstableSort: bool) (relaxConstantGroups: bool) (plan: LogicalPlan) : LogicalPlan * HashSet<LogicalPlan> =
        applyCollecting false allowUnstableSort relaxConstantGroups plan
