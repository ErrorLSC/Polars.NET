namespace Kaminari.Samidare.IR.Passes

open System.Collections.Generic
open System.Runtime.CompilerServices
open Kaminari.Samidare.IR

/// Relational optimization pass that pushes Filter predicates down through
/// projections, joins, unions, and renames toward the scan leaf nodes.
module internal PredicatePushdown =

    /// Decomposes a ScalarExpr conjunction into a list of independent conjuncts.
    let splitConjuncts (expr: ScalarExpr) : ScalarExpr list = FilterShapes.conjuncts expr

    /// Recombines a list of conjuncts into a single conjunction expression.
    let combineConjuncts (conjuncts: ScalarExpr list) : ScalarExpr option =
        match conjuncts with
        | [] -> None
        | [ single ] -> Some single
        | head :: tail ->
            Some(tail |> List.fold (fun acc c -> ScalarExpr.Binary(BinaryOp.And, acc, c)) head)

    /// Whether an expression reads only the row it is evaluated on, so its value does not change when other rows
    /// are removed.
    let private isRowLocal (expr: ScalarExpr) =
        not (
            ScalarExprOps.containsAggregation expr
            || ScalarExprOps.containsWindow expr
            || ScalarExprOps.containsSubquery expr
            || ScalarExprOps.dependsOnOtherRows expr
        )

    /// A predicate over the columns `allowed` says yes to that holds wherever `pred` does, as strong as its AND / OR shape gives:
    /// `(k = 1 AND sum > 0) OR k = 2` implies `k = 1 OR k = 2`. None when a branch of an OR has no part over them.
    let rec private impliedOn (allowed: string -> bool) (pred: ScalarExpr) : ScalarExpr option =
        match pred with
        | ScalarExpr.Binary(BinaryOp.Or, _, _) ->
            // (All branches at once: taken two and two, those of each would be told apart again at every OR above them.)
            let branches = FilterShapes.disjuncts pred |> List.map (impliedOn allowed)
            if branches |> List.contains None then None
            else branches |> List.collect (Option.get >> FilterShapes.disjuncts) |> List.distinct |> List.reduce (fun a b -> ScalarExpr.Binary(BinaryOp.Or, a, b)) |> Some
        | ScalarExpr.Binary(BinaryOp.And, left, right) ->
            match impliedOn allowed left, impliedOn allowed right with
            | Some l, Some r -> Some(ScalarExpr.Binary(BinaryOp.And, l, r))
            | Some one, None
            | None, Some one -> Some one
            | None, None -> None
        | _ ->
            let columns = ScalarExprOps.collectColumns pred
            if not columns.IsEmpty && Set.forall allowed columns && isRowLocal pred then Some pred else None

    /// The conjuncts of a predicate, with the tests every branch of a disjunction makes on their own.
    let private factored (pred: ScalarExpr) = splitConjuncts pred |> FilterShapes.factorDisjunctions

    /// What a row-local predicate over a projection's columns is beneath it; None where it stays above.
    let private beneathProjection (projs: (string * ScalarExpr) list) : ScalarExpr -> ScalarExpr option =
        // σ_p(π_rank(R)) ≠ π_rank(σ_p(R)): a projection whose values depend on other rows sees a
        // different input once the filter moves below it.
        if projs |> List.exists (snd >> ScalarExprOps.dependsOnOtherRows) then
            fun _ -> None
        else
            let projMap = projs |> Map.ofList
            // Beneath it, a predicate of one of these would call back for a value the projection calls back for as well: twice the work, and
            // another value where the method does not give the same one again.
            let callbacks = projs |> List.filter (snd >> ScalarExprOps.containsCallback) |> List.map fst |> Set.ofList
            let growsTooLarge = ScalarExprOps.growsTooLarge projMap
            let holdsMore expr = ScalarExprOps.containsAggregation expr || ScalarExprOps.containsWindow expr || ScalarExprOps.containsSubquery expr
            fun pred ->
                let refCols = ScalarExprOps.collectColumns pred
                if holdsMore pred
                   || refCols |> Set.exists callbacks.Contains
                   || refCols |> Set.exists (projMap.ContainsKey >> not)
                   || growsTooLarge [ pred ] then
                    None
                else
                    let beneath = ScalarExprOps.substitute (fun col -> projMap.TryFind col) pred
                    if holdsMore beneath then None else Some beneath

    let private projections = ConditionalWeakTable<obj, ScalarExpr -> ScalarExpr option>()
    let private lookInto = ConditionalWeakTable<obj, ScalarExpr -> ScalarExpr option>.CreateValueCallback(fun projs -> beneathProjection (unbox<(string * ScalarExpr) list> projs))

    /// `beneathProjection`, the projection looked into once: each predicate of each query around a wide one passes it on its own.
    let private throughProjection (projs: (string * ScalarExpr) list) : ScalarExpr -> ScalarExpr option = projections.GetValue(box projs, lookInto)

    /// Attempts to push a single conjunct predicate down into a target plan.
    let rec pushdownConjunct (pred: ScalarExpr) (plan: LogicalPlan) : LogicalPlan =
        match pred with
        // Trivial true: no-op, eliminate
        | ScalarExpr.Literal(LiteralValue.Bool true) -> plan

        // Trivial false: no rows, but the plan's columns, which the stages above read.
        | ScalarExpr.Literal(LiteralValue.Bool false) -> LogicalPlan.Limit(plan, 0L, 0u)

        // A predicate reading other rows would see fewer of them beneath this point; one that may fail the query would
        // see rows the filters and joins beneath remove (the engine merges a filter into those below it). One that reads
        // such a projected value or grouping key stops right beneath the projection or grouping, on the same rows.
        | _ when not (isRowLocal pred) || ScalarExprOps.raises pred -> LogicalPlan.Filter(plan, pred)

        | _ ->
            let refCols = ScalarExprOps.collectColumns pred

            match plan with
            // 1. Pushdown through Union: σ_p(R ∪ S) ≡ σ_p(R) ∪ σ_p(S)
            | LogicalPlan.Union(left, right, isAll) ->
                let leftPushed = pushdownConjunct pred left
                let rightPushed = pushdownConjunct pred right
                LogicalPlan.Union(leftPushed, rightPushed, isAll)

            // 2. Pushdown through Rename: invert column names and push down
            | LogicalPlan.Rename(input, existingNames, newNames) ->
                let renameMap = List.zip newNames existingNames |> Map.ofList
                let revertedPred = ScalarExprOps.renameColumns renameMap pred
                let pushedInput = pushdownConjunct revertedPred input
                LogicalPlan.Rename(pushedInput, existingNames, newNames)

            // 3. Pushdown through Projection: substitute aliases and push below Project
            | LogicalPlan.Project(input, projs) ->
                match throughProjection projs pred with
                | Some beneath -> LogicalPlan.Project(pushdownConjunct beneath input, projs)
                | None -> LogicalPlan.Filter(plan, pred)

            // 4. Pushdown through Join
            | LogicalPlan.Join(left, right, lOn, rOn, how, suffix, coalesce, nullEq, joinOrdered) ->
                let ofLeft = (SchemaInference.inferPlanSchema left).Contains
                let ofRight = (SchemaInference.inferPlanSchema right).Contains
                let ofRightAlone column = ofRight column && not (ofLeft column)

                // A predicate over both sides stays above; what it implies about one side alone filters that side:
                // `(l.n = 1 AND r.n = 2) OR (l.n = 2 AND r.n = 1)` keeps of the left the rows with `l.n = 1 OR l.n = 2`.
                let withImplied (leftImplied: ScalarExpr option) (rightImplied: ScalarExpr option) =
                    let into side implied = implied |> Option.toList |> List.collect factored |> List.fold (fun plan p -> pushdownConjunct p plan) side
                    match leftImplied, rightImplied with
                    | None, None -> LogicalPlan.Filter(plan, pred)
                    | _ ->
                        LogicalPlan.Filter(
                            LogicalPlan.Join(into left leftImplied, into right rightImplied, lOn, rOn, how, suffix, coalesce, nullEq, joinOrdered),
                            pred
                        )

                match how with
                | JoinKind.Inner
                | JoinKind.Cross ->
                    if not refCols.IsEmpty && Set.forall ofLeft refCols then
                        let pushedLeft = pushdownConjunct pred left
                        LogicalPlan.Join(pushedLeft, right, lOn, rOn, how, suffix, coalesce, nullEq, joinOrdered)
                    elif not refCols.IsEmpty && Set.forall ofRightAlone refCols then
                        let pushedRight = pushdownConjunct pred right
                        LogicalPlan.Join(left, pushedRight, lOn, rOn, how, suffix, coalesce, nullEq, joinOrdered)
                    else
                        withImplied (impliedOn ofLeft pred) (impliedOn ofRightAlone pred)

                // The result is left rows only (Semi, Anti), or every left row at least once (Left).
                | JoinKind.Left
                | JoinKind.Semi
                | JoinKind.Anti ->
                    if not refCols.IsEmpty && Set.forall ofLeft refCols then
                        let pushedLeft = pushdownConjunct pred left
                        LogicalPlan.Join(pushedLeft, right, lOn, rOn, how, suffix, coalesce, nullEq, joinOrdered)
                    else
                        withImplied (impliedOn ofLeft pred) None

                | _ ->
                    LogicalPlan.Filter(plan, pred)

            // 4b. Into the left side of an as-of join, whose rows each find their match alone. (Fewer right rows would be other matches.)
            | LogicalPlan.JoinAsOf(left, right, ({ How = (AsofKind.Inner | AsofKind.Left | AsofKind.Semi | AsofKind.Anti) } as spec)) when
                not refCols.IsEmpty && Set.forall (SchemaInference.inferPlanSchema left).Contains refCols
                ->
                LogicalPlan.JoinAsOf(pushdownConjunct pred left, right, spec)

            // 5. Past other filters, unless one reads other rows, and only to go deeper: swapping two
            //    filters at the same depth would flip their order on every run, and subplans that the optimizer
            //    ran over a different number of times would stop being equal. (All that lie on one another at once: thousands of
            //    conditions joined by AND are as many filters, each of which goes past those before it.)
            | LogicalPlan.Filter _ ->
                // Those it goes past, the nearest to the input first, and what is beneath them; None where one holds it already (pushed down by an
                // earlier run of the pass).
                let rec past (passed: ScalarExpr list) (plan: LogicalPlan) =
                    match plan with
                    | LogicalPlan.Filter(_, existing) when (match existing with ScalarExpr.Binary(BinaryOp.And, _, _) -> splitConjuncts existing |> List.contains pred | _ -> existing = pred) -> None
                    | LogicalPlan.Filter(input, other) when isRowLocal other -> past (other :: passed) input
                    | _ -> Some(passed, plan)
                match past [] plan with
                | None -> plan
                | Some([], _) -> LogicalPlan.Filter(plan, pred) // the nearest one reads other rows
                | Some(passed, input) ->
                    let pushed = match input with LogicalPlan.Filter _ -> LogicalPlan.Filter(input, pred) | _ -> pushdownConjunct pred input
                    let over (input: LogicalPlan) = passed |> List.fold (fun input other -> LogicalPlan.Filter(input, other)) input
                    match pushed with
                    // Held beneath already.
                    | pushed when obj.ReferenceEquals(pushed, input) -> plan
                    // It stayed right above the input (what it implies may have gone on).
                    | LogicalPlan.Filter(beneath, kept) when kept = pred -> LogicalPlan.Filter((if obj.ReferenceEquals(beneath, input) then plan else over beneath), pred)
                    | pushed -> over pushed

            // 6. Past a stable sort.
            | LogicalPlan.Sort(input, orderings) ->
                LogicalPlan.Sort(pushdownConjunct pred input, orderings)

            // 7. Past a distinct, when rows it treats as duplicates agree on the predicate.
            | LogicalPlan.Distinct(input, subset, keep, maintainOrder) when
                subset |> Option.forall (fun columns -> Set.isSubset refCols (Set.ofList columns))
                ->
                LogicalPlan.Distinct(pushdownConjunct pred input, subset, keep, maintainOrder)

            // 8. Past added columns it does not read, when they do not read other rows.
            | LogicalPlan.WithColumns(input, columns) when
                not refCols.IsEmpty
                && columns |> List.forall (snd >> isRowLocal)
                && columns |> List.forall (fun (name, _) -> not (refCols.Contains name))
                ->
                LogicalPlan.WithColumns(pushdownConjunct pred input, columns)

            // 9. Past a grouping, when it reads only group keys: it keeps or drops whole groups.
            | LogicalPlan.GroupBy(input, keys, aggs, having, maintainOrder) when not keys.IsEmpty ->
                let keyExprs =
                    keys
                    |> List.choose (function
                        | ScalarExpr.Column name as key -> Some(name, key)
                        | ScalarExpr.Alias(key, name) -> Some(name, key)
                        | _ -> None)
                    |> Map.ofList

                let onInput (keyPred: ScalarExpr) = ScalarExprOps.substitute (fun column -> keyExprs.TryFind column) keyPred
                if not refCols.IsEmpty && refCols |> Set.forall keyExprs.ContainsKey then
                    LogicalPlan.GroupBy(pushdownConjunct (onInput pred) input, keys, aggs, having, maintainOrder)
                else
                    // A disjunction whose every branch tests keys (beside aggregates) still drops whole groups by
                    // what it implies about the keys; the predicate itself stays above.
                    match impliedOn keyExprs.ContainsKey pred with
                    | Some keyPred ->
                        let filtered = factored keyPred |> List.fold (fun plan p -> pushdownConjunct (onInput p) plan) input
                        LogicalPlan.Filter(LogicalPlan.GroupBy(filtered, keys, aggs, having, maintainOrder), pred)
                    | None -> LogicalPlan.Filter(plan, pred)

            // 10. Past lists taken apart, when it reads none of the items: the rows of one list stay or go together.
            | LogicalPlan.Explode(input, columns, emptyAsNull, keepNulls) when
                not refCols.IsEmpty && columns |> List.forall (refCols.Contains >> not)
                ->
                LogicalPlan.Explode(pushdownConjunct pred input, columns, emptyAsNull, keepNulls)

            // 11. Past an unpivot, when it reads the columns every row made of a row has: those stay or go together.
            | LogicalPlan.Unpivot(input, index, cells) when not refCols.IsEmpty && refCols |> Set.forall (fun c -> List.contains c index) ->
                LogicalPlan.Unpivot(pushdownConjunct pred input, index, cells)

            // Base case: cannot push down further
            | _ ->
                LogicalPlan.Filter(plan, pred)

    /// Where a predicate over a node goes: into one of its inputs, as it is read there; no further than right above the node; or as `pushdownConjunct` has it.
    [<RequireQualifiedAccess>]
    type private Way =
        | Into of input: int * beneath: ScalarExpr
        | IntoBoth
        | Above
        | Asked

    /// The ways of predicates over a node, and the node over its inputs with what went into each: for nodes that let one through by what it reads alone,
    /// whatever went before it.
    let private waysOver (plan: LogicalPlan) : struct ((ScalarExpr -> Way) * (((ScalarExpr list) -> LogicalPlan -> LogicalPlan) -> ScalarExpr list array -> LogicalPlan)) voption =
        match plan with
        | LogicalPlan.Project(input, projs) ->
            let through = throughProjection projs
            ValueSome(struct (
                (fun pred -> match through pred with Some beneath -> Way.Into(0, beneath) | None -> Way.Above),
                (fun push into ->
                    match push into.[0] input with
                    | pushed when obj.ReferenceEquals(pushed, input) -> plan
                    | pushed -> LogicalPlan.Project(pushed, projs))))
        | LogicalPlan.Join(left, right, lOn, rOn, how, suffix, coalesce, nullEq, joinOrdered) when not how.IsFull ->
            let ofLeft = (SchemaInference.inferPlanSchema left).Contains
            let ofRight = (SchemaInference.inferPlanSchema right).Contains
            let ofRightAlone column = ofRight column && not (ofLeft column)
            let isInner = how.IsInner || how.IsCross
            ValueSome(struct (
                (fun pred ->
                    let refCols = ScalarExprOps.collectColumns pred
                    if refCols.IsEmpty then Way.Asked
                    elif Set.forall ofLeft refCols then Way.Into(0, pred)
                    elif isInner && Set.forall ofRightAlone refCols then Way.Into(1, pred)
                    // One over both sides stays above; what it implies of one goes on into that.
                    elif (impliedOn ofLeft pred).IsSome || isInner && (impliedOn ofRightAlone pred).IsSome then Way.Asked
                    else Way.Above),
                (fun push into ->
                    let l, r = push into.[0] left, push into.[1] right
                    if obj.ReferenceEquals(l, left) && obj.ReferenceEquals(r, right) then plan
                    else LogicalPlan.Join(l, r, lOn, rOn, how, suffix, coalesce, nullEq, joinOrdered))))
        | LogicalPlan.JoinAsOf(left, right, ({ How = (AsofKind.Inner | AsofKind.Left | AsofKind.Semi | AsofKind.Anti) } as spec)) ->
            let ofLeft = (SchemaInference.inferPlanSchema left).Contains
            ValueSome(struct (
                (fun pred ->
                    let refCols = ScalarExprOps.collectColumns pred
                    if not refCols.IsEmpty && Set.forall ofLeft refCols then Way.Into(0, pred) else Way.Above),
                (fun push into ->
                    match push into.[0] left with
                    | pushed when obj.ReferenceEquals(pushed, left) -> plan
                    | pushed -> LogicalPlan.JoinAsOf(pushed, right, spec))))
        | LogicalPlan.Union(left, right, isAll) ->
            ValueSome(struct (
                (fun _ -> Way.IntoBoth),
                (fun push into ->
                    let l, r = push into.[0] left, push into.[1] right
                    if obj.ReferenceEquals(l, left) && obj.ReferenceEquals(r, right) then plan else LogicalPlan.Union(l, r, isAll))))
        | LogicalPlan.Unpivot(input, index, cells) ->
            let index' = Set.ofList index
            ValueSome(struct (
                (fun pred ->
                    let refCols = ScalarExprOps.collectColumns pred
                    if not refCols.IsEmpty && Set.isSubset refCols index' then Way.Into(0, pred) else Way.Above),
                (fun push into ->
                    match push into.[0] input with
                    | pushed when obj.ReferenceEquals(pushed, input) -> plan
                    | pushed -> LogicalPlan.Unpivot(pushed, index, cells))))
        | _ -> ValueNone

    /// The predicates over the plan, each pushed down as `pushdownConjunct` does, one after another. (Thousands of conditions joined by AND: one by one each would go
    /// past all that went before it, at every node on its way.)
    let rec private pushdownAll (preds: ScalarExpr list) (plan: LogicalPlan) : LogicalPlan =
        match preds with
        | [] -> plan
        | [ pred ] -> pushdownConjunct pred plan
        | _ ->
            // Those right above what is beneath, the last one first: what is there already, down to one that reads other rows, and what comes to stay.
            let staying: ScalarExpr list ref = ref []
            let beneath = ref plan
            let known = HashSet<ScalarExpr>(HashIdentity.Structural)
            let ways = ref ValueNone
            let into = [| []; [] |] // the last one first
            let rec peel (held: ScalarExpr list) (plan: LogicalPlan) =
                match plan with
                | LogicalPlan.Filter(input, pred) when isRowLocal pred -> peel (pred :: held) input
                | _ -> held, plan
            let look () =
                let held, input = peel [] beneath.Value
                for pred in held do
                    staying.Value <- pred :: staying.Value
                    for conjunct in splitConjuncts pred do known.Add conjunct |> ignore
                beneath.Value <- input
                ways.Value <- waysOver input
            look ()
            let changed = ref false
            /// What went into the inputs is pushed on there.
            let arrive () =
                match ways.Value with
                | ValueSome(struct (_, rebuilt)) when not (into.[0].IsEmpty && into.[1].IsEmpty) ->
                    let now = rebuilt pushdownAll [| List.rev into.[0]; List.rev into.[1] |]
                    into.[0] <- []
                    into.[1] <- []
                    if not (obj.ReferenceEquals(now, beneath.Value)) then
                        changed.Value <- true
                        beneath.Value <- now
                        ways.Value <- waysOver now
                | _ -> ()
            let above () = List.foldBack (fun pred plan -> LogicalPlan.Filter(plan, pred)) staying.Value beneath.Value
            /// All there is so far, put together for a predicate that nothing goes past.
            let close (over: LogicalPlan -> LogicalPlan) =
                arrive ()
                beneath.Value <- over (above ())
                changed.Value <- true
                staying.Value <- []
                known.Clear()
                look ()
            let stay (pred: ScalarExpr) =
                changed.Value <- true
                staying.Value <- pred :: staying.Value
            for pred in preds do
                match pred with
                | ScalarExpr.Literal(LiteralValue.Bool true) -> ()
                | ScalarExpr.Literal(LiteralValue.Bool false) -> close (pushdownConjunct pred)
                | _ when not (isRowLocal pred) -> close (fun plan -> LogicalPlan.Filter(plan, pred))
                | _ when ScalarExprOps.raises pred -> stay pred
                | _ when known.Contains pred -> ()
                | _ ->
                    match (match ways.Value with ValueSome(struct (way, _)) -> way pred | _ -> Way.Asked) with
                    | Way.Into(input, read) -> into.[input] <- read :: into.[input]
                    | Way.IntoBoth ->
                        into.[0] <- pred :: into.[0]
                        into.[1] <- pred :: into.[1]
                    | Way.Above ->
                        stay pred
                        known.Add pred |> ignore
                    | Way.Asked ->
                        arrive ()
                        match pushdownConjunct pred beneath.Value with
                        | pushed when obj.ReferenceEquals(pushed, beneath.Value) -> () // held there already
                        // It stayed right above (what it implies may have gone on).
                        | LogicalPlan.Filter(input, kept) when kept = pred ->
                            stay pred
                            known.Add pred |> ignore
                            if not (obj.ReferenceEquals(input, beneath.Value)) then
                                beneath.Value <- input
                                ways.Value <- waysOver input
                        | pushed ->
                            beneath.Value <- pushed
                            changed.Value <- true
                            ways.Value <- waysOver pushed
            arrive ()
            if changed.Value then above () else plan

    /// Main recursive pass applying predicate pushdown across the entire logical tree.
    let private pushdown (apply: LogicalPlan -> LogicalPlan) (plan: LogicalPlan) : LogicalPlan =
        match plan with
        | LogicalPlan.Filter _ ->
            // All the filters that lie on one another, the nearest to the input first.
            let rec chain (above: ScalarExpr list) (plan: LogicalPlan) =
                match plan with
                | LogicalPlan.Filter(input, pred) -> chain (pred :: above) input
                | input -> above, input
            let predicates, input = chain [] plan
            // A test every branch of a disjunction makes goes down on its own (a common subplan's filter is the
            // disjunction of its consumers' filters, which often share all but one test: TPC-DS Q88).
            // A conjunct reading other rows is evaluated on the filter's whole input, so it goes first: it stays here,
            // and the row-local conjuncts stop above it (case 5) rather than move beneath and change its input.
            let conjuncts =
                predicates
                |> List.collect (fun pred ->
                    let otherRows, rowLocal = factored pred |> List.partition (isRowLocal >> not)
                    otherRows @ rowLocal)
            pushdownAll conjuncts (apply input)

        | other ->
            LogicalPlanOps.mapInputs apply other

    let apply (plan: LogicalPlan) : LogicalPlan = LogicalPlanOps.sharedOnce pushdown plan
