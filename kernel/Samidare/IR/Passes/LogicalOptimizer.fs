namespace Kaminari.Samidare.IR

open Kaminari.Samidare.IR.Passes

/// Which passes change a plan, for a tool that checks its queries exercise them (the LINQ fuzzer counts them). Off, at no
/// cost, unless the tool sets an observer; one thread at a time.
module internal OptimizerProbe =

    /// Told the name of each observed pass that changed the plan it was given.
    let mutable observer: System.Action<string> = null

    /// Told the optimized plan of every query a frontend compiles, with its sources: for a tool that counts over the
    /// plans of a test run. Called on the threads that compile, at once.
    let mutable completed: System.Action<LogicalPlan, SourceBinding array> = null

    /// `plan`, an optimized query's, after telling the observer of completed plans.
    let tellCompleted (sources: SourceBinding array) (plan: LogicalPlan) : LogicalPlan =
        match completed with
        | null -> ()
        | tell -> tell.Invoke(plan, sources)
        plan

    /// `pass plan`, telling the observer when `changed plan result`.
    let watchedBy (name: string) (changed: LogicalPlan -> LogicalPlan -> bool) (pass: LogicalPlan -> LogicalPlan) (plan: LogicalPlan) : LogicalPlan =
        let result = pass plan
        match observer with
        | null -> ()
        | observe -> if not (obj.ReferenceEquals(result, plan)) && changed plan result then observe.Invoke name
        result

    /// `pass plan`, telling the observer when it changed the plan.
    let watched (name: string) (pass: LogicalPlan -> LogicalPlan) (plan: LogicalPlan) : LogicalPlan = watchedBy name (<>) pass plan

    /// Whether the plan holds more shared subplans than before: a pass that shares them also renumbers the slots of one source.
    let sharesMore (before: LogicalPlan) (after: LogicalPlan) : bool =
        let rec shared (plan: LogicalPlan) =
            (match plan with
             | LogicalPlan.Shared _ -> 1
             | _ -> 0)
            + (LogicalPlanOps.getInputs plan |> List.sumBy shared)
        shared after > shared before

/// Coordinates and executes rule-based relational optimization passes over a LogicalPlan tree.
module internal LogicalOptimizer =

    /// Runs all middle-end optimization passes sequentially on the logical plan.
    let optimize (plan: LogicalPlan) : LogicalPlan =
        plan
        |> FilterNullSimplification.apply
        |> OptimizerProbe.watched "StructFieldFolding" StructFieldFolding.apply
        |> OptimizerProbe.watched "MissingSideGuards" MissingSideGuards.apply
        |> PredicatePushdown.apply
        |> OptimizerProbe.watched "StructFieldFolding" StructFieldFolding.apply
        |> ConstantFilterFolding.apply
        |> JoinKeyPredicateTransfer.apply
        |> ProjectionPruning.apply
        |> OptimizerProbe.watched "OuterJoinSimplification" OuterJoinSimplification.apply
        |> OptimizerProbe.watched "AntiJoinRecognition" AntiJoinRecognition.apply
        |> SortSliceFusion.apply
        |> GroupOrderRelaxation.apply

    /// Optimizes the plan of a complete query, reading statistics of its sources. A plan that will be grafted into
    /// another is left to `optimize`: join order is chosen once the whole query is known. With `allowUnstableSort`
    /// ties of the plan's sorts are unspecified, which frees the order beneath them. `columnStatistics` says that the
    /// sources may have column statistics. With `sourceOrders`, what the sources say of their rows' order is leaned on
    /// too: the slots of those a Sort was taken out by come with the plan, for the backend to have them check it. With
    /// `rowsAlone` nobody reads the order of the plan's own rows.
    let complete (rowsAlone: bool) (allowUnstableSort: bool) (columnStatistics: bool) (sourceOrders: bool) (sources: SourceBinding array) (plan: LogicalPlan) : LogicalPlan * int list =
        let relaxed, unorderedJoins =
            plan
            |> optimize
            |> OptimizerProbe.watched "RedundantDistincts" RedundantDistincts.apply
            |> OptimizerProbe.watched "KeysReduced" GroupingRewrites.reduceKeys
            |> OptimizerProbe.watched "EagerAggregation" (EagerAggregation.apply sources)
            |> OptimizerProbe.watched "UnionAggregateFlattening" UnionAggregateFlattening.apply
            |> OptimizerProbe.watched "GroupingSetsCascade" GroupingSetsCascade.apply
            |> GroupOrderRelaxation.applyCollecting rowsAlone allowUnstableSort columnStatistics
        let mutable leaned = []
        let sourceOrder = if sourceOrders then KnownOrder.saidBy sources else (fun _ -> [])
        let withoutRedundantSorts (plan: LogicalPlan) =
            let without, slots = KnownOrder.dropRedundantSortsLeaning (not allowUnstableSort) sourceOrder plan
            leaned <- slots
            without
        // Repeats the passes' substitutions made (chained projections collapsed into one).
        let optimized =
            relaxed
            |> OptimizerProbe.watched "JoinReordering" (JoinReordering.apply sources unorderedJoins)
            |> OptimizerProbe.watched "SemiJoinReduction" (SemiJoinReduction.apply sources)
            |> CommonSubexpressions.apply
            // Last: it reads the order each node keeps, which the passes above decide.
            |> OptimizerProbe.watched "RedundantSorts" withoutRedundantSorts
        optimized, leaned

    /// `complete` by what the plan alone tells of its rows' order: for a backend that cannot have a source check the
    /// order it says, and for plans kept to be run over other sources of the same columns (the LINQ plan cache).
    let optimizeComplete (allowUnstableSort: bool) (columnStatistics: bool) (sources: SourceBinding array) (plan: LogicalPlan) : LogicalPlan =
        fst (complete false allowUnstableSort columnStatistics false sources plan)

    /// `complete` leaning on the order the sources say their rows come in: the plan, and the slots of the sources to be
    /// read with that order checked.
    let optimizeCompleteInOrder (allowUnstableSort: bool) (columnStatistics: bool) (sources: SourceBinding array) (plan: LogicalPlan) : LogicalPlan * int list =
        complete false allowUnstableSort columnStatistics true sources plan
