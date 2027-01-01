namespace Kaminari.Samidare.IR

open System
open System.Collections.Generic
open System.Text

/// What a walk of a plan made of its Shared subplans: each is walked once, and what came of it holds for all who read it. (Plans that
/// each read the one before twice have twice as many paths a level: a walk of every path never ends.) For a walk whose answer
/// hangs on the subplan alone, not on its reader; one of these for each walk.
[<Sealed>]
type internal SharedOnce<'T>() =
    let known = Dictionary<int, 'T>()

    /// `visit plan`, or what it gave for the Shared subplan that `plan` is.
    member inline this.Of(plan: LogicalPlan, [<InlineIfLambda>] visit: LogicalPlan -> 'T) : 'T =
        match plan with
        | LogicalPlan.Shared(id, _) ->
            match this.TryFind id with
            | true, found -> found
            | _ ->
                let found = visit plan
                this.Add(id, found)
                found
        | _ -> visit plan

    member _.TryFind(id: int, [<System.Runtime.InteropServices.Out>] found: byref<'T>) : bool = known.TryGetValue(id, &found)
    member _.Add(id: int, found: 'T) : unit = known.[id] <- found

/// Construction helpers, visitors, and graph visualization for LogicalPlan
module internal LogicalPlanOps =

    // =========================================================================
    // 1. Direct Child & Subplan Navigation
    // =========================================================================

    /// Extracts the immediate child inputs of a logical plan node.
    let getInputs (plan: LogicalPlan) : LogicalPlan list =
        Depth.check ()
        match plan with
        | LogicalPlan.Scan _
        | LogicalPlan.Empty _ -> []
        | LogicalPlan.Filter(input, _)
        | LogicalPlan.Project(input, _)
        | LogicalPlan.WithColumns(input, _)
        | LogicalPlan.GroupBy(input, _, _, _, _)
        | LogicalPlan.GroupingSets(input, _)
        | LogicalPlan.Sort(input, _)
        | LogicalPlan.Limit(input, _, _)
        | LogicalPlan.Distinct(input, _, _, _)
        | LogicalPlan.Explode(input, _, _, _)
        | LogicalPlan.Unpivot(input, _, _)
        | LogicalPlan.WithRowIndex(input, _, _)
        | LogicalPlan.Rename(input, _, _)
        | LogicalPlan.Reverse input
        | LogicalPlan.SkipLast(input, _)
        | LogicalPlan.Shared(_, input) -> [ input ]
        // The right side is evaluated per left row, as a subquery's plan (`perRowPlans`).
        | LogicalPlan.Lateral(left, _, _, _, _) -> [ left ]
        | LogicalPlan.HorizontalConcat inputs -> inputs
        | LogicalPlan.Join(left, right, _, _, _, _, _, _, _)
        | LogicalPlan.JoinAsOf(left, right, _)
        | LogicalPlan.Union(left, right, _) -> [ left; right ]

    /// The plan a node evaluates for each row of its input, with the scope its OuterColumns read that row by (the
    /// plans of the subqueries in its expressions are not among them).
    let perRowPlans (plan: LogicalPlan) : (int * LogicalPlan) list =
        match plan with
        | LogicalPlan.Lateral(_, scope, right, _, _) -> [ scope, right ]
        | _ -> []

    /// `visit` of a plan, given itself for the plans beneath, each Shared subplan visited once (SharedOnce).
    let sharedOnce (visit: (LogicalPlan -> 'T) -> LogicalPlan -> 'T) (plan: LogicalPlan) : 'T =
        let known = SharedOnce<'T>()
        let rec go (plan: LogicalPlan) : 'T = known.Of(plan, fun plan -> visit go plan)
        go plan

    /// Transforms immediate child subplans of a logical plan node. A node whose children all come back
    /// unchanged (the same objects) is returned itself, so passes that change nothing keep the plan's node
    /// identities (and their memoized schemas) and do not reallocate the tree.
    let mapInputs (f: LogicalPlan -> LogicalPlan) (plan: LogicalPlan) : LogicalPlan =
        Depth.check ()
        let inline same (a: LogicalPlan) (b: LogicalPlan) = obj.ReferenceEquals(a, b)
        match plan with
        | LogicalPlan.Scan _
        | LogicalPlan.Empty _ -> plan
        | LogicalPlan.Filter(input, pred) -> let i = f input in if same i input then plan else LogicalPlan.Filter(i, pred)
        | LogicalPlan.Project(input, projs) -> let i = f input in if same i input then plan else LogicalPlan.Project(i, projs)
        | LogicalPlan.WithColumns(input, cols) -> let i = f input in if same i input then plan else LogicalPlan.WithColumns(i, cols)
        | LogicalPlan.Join(left, right, lOn, rOn, how, sfx, coal, nullEq, joinOrdered) ->
            let l = f left
            let r = f right
            if same l left && same r right then plan else LogicalPlan.Join(l, r, lOn, rOn, how, sfx, coal, nullEq, joinOrdered)
        | LogicalPlan.JoinAsOf(left, right, spec) ->
            let l = f left
            let r = f right
            if same l left && same r right then plan else LogicalPlan.JoinAsOf(l, r, spec)
        | LogicalPlan.Lateral(left, scope, right, keepsUnmatched, sfx) ->
            let l = f left in if same l left then plan else LogicalPlan.Lateral(l, scope, right, keepsUnmatched, sfx)
        | LogicalPlan.GroupBy(input, keys, aggs, having, ord) ->
            let i = f input in if same i input then plan else LogicalPlan.GroupBy(i, keys, aggs, having, ord)
        | LogicalPlan.GroupingSets(input, spec) -> let i = f input in if same i input then plan else LogicalPlan.GroupingSets(i, spec)
        | LogicalPlan.Sort(input, orderings) -> let i = f input in if same i input then plan else LogicalPlan.Sort(i, orderings)
        | LogicalPlan.Limit(input, off, cnt) -> let i = f input in if same i input then plan else LogicalPlan.Limit(i, off, cnt)
        | LogicalPlan.Distinct(input, sub, keep, ord) ->
            let i = f input in if same i input then plan else LogicalPlan.Distinct(i, sub, keep, ord)
        | LogicalPlan.Explode(input, cols, emAsNull, kpNulls) ->
            let i = f input in if same i input then plan else LogicalPlan.Explode(i, cols, emAsNull, kpNulls)
        | LogicalPlan.Unpivot(input, index, cells) ->
            let i = f input in if same i input then plan else LogicalPlan.Unpivot(i, index, cells)
        | LogicalPlan.Union(left, right, isAll) ->
            let l = f left
            let r = f right
            if same l left && same r right then plan else LogicalPlan.Union(l, r, isAll)
        | LogicalPlan.WithRowIndex(input, name, off) -> let i = f input in if same i input then plan else LogicalPlan.WithRowIndex(i, name, off)
        | LogicalPlan.Rename(input, existing, newN) -> let i = f input in if same i input then plan else LogicalPlan.Rename(i, existing, newN)
        | LogicalPlan.Reverse input -> let i = f input in if same i input then plan else LogicalPlan.Reverse i
        | LogicalPlan.SkipLast(input, count) -> let i = f input in if same i input then plan else LogicalPlan.SkipLast(i, count)
        | LogicalPlan.Shared(id, input) -> let i = f input in if same i input then plan else LogicalPlan.Shared(id, i)
        | LogicalPlan.HorizontalConcat inputs ->
            let mapped = inputs |> List.map f
            if List.forall2 same mapped inputs then plan else LogicalPlan.HorizontalConcat mapped

    /// Stands for a node's inputs where the node alone is looked at.
    let placeholder = LogicalPlan.Empty LogicalSchema.Empty

    /// What a pass made of a node: the node itself where that is the same over the same inputs (the same objects), whose schema, known already, is then that of every node above it too.
    let kept (plan: LogicalPlan) (made: LogicalPlan) : LogicalPlan =
        if obj.ReferenceEquals(plan, made) then plan
        else
            let inputs, others = getInputs plan, getInputs made
            if inputs.Length = others.Length && List.forall2 (fun (a: LogicalPlan) (b: LogicalPlan) -> obj.ReferenceEquals(a, b)) inputs others && plan = made then plan else made

    let private mapEach (f: ScalarExpr -> ScalarExpr) (plan: LogicalPlan) : LogicalPlan =
        match plan with
        | LogicalPlan.Scan _
        | LogicalPlan.Empty _ -> plan
        | LogicalPlan.Filter(input, pred) -> LogicalPlan.Filter(input, f pred)
        | LogicalPlan.Project(input, projs) ->
            LogicalPlan.Project(input, projs |> List.map (fun (name, e) -> name, f e))
        | LogicalPlan.WithColumns(input, cols) ->
            LogicalPlan.WithColumns(input, cols |> List.map (fun (name, e) -> name, f e))
        | LogicalPlan.Join(left, right, lOn, rOn, how, sfx, coal, nullEq, joinOrdered) ->
            LogicalPlan.Join(left, right, lOn |> List.map f, rOn |> List.map f, how, sfx, coal, nullEq, joinOrdered)
        | LogicalPlan.JoinAsOf(left, right, spec) ->
            LogicalPlan.JoinAsOf(
                left,
                right,
                { spec with
                    LeftOn = f spec.LeftOn
                    RightOn = f spec.RightOn
                    LeftBy = spec.LeftBy |> List.map f
                    RightBy = spec.RightBy |> List.map f
                }
            )
        | LogicalPlan.GroupBy(input, keys, aggs, having, ord) ->
            LogicalPlan.GroupBy(
                input,
                keys |> List.map f,
                aggs |> List.map (fun (name, e) -> name, f e),
                having |> Option.map f,
                ord
            )
        | LogicalPlan.GroupingSets(input, spec) ->
            LogicalPlan.GroupingSets(
                input,
                { spec with
                    KeyAliases = spec.KeyAliases |> List.map (fun (name, e) -> name, f e)
                    Aggs = spec.Aggs |> List.map (fun (name, e) -> name, f e)
                    Levels = spec.Levels |> List.map (fun (idxs, m) -> idxs, m |> Map.map (fun _ e -> f e))
                }
            )
        | LogicalPlan.Sort(input, orderings) ->
            LogicalPlan.Sort(
                input,
                orderings
                |> List.map (fun o ->
                    { o with
                        Expr = f o.Expr
                    })
            )
        | LogicalPlan.Unpivot(input, index, cells) -> LogicalPlan.Unpivot(input, index, cells |> List.map (fun (name, values) -> name, values |> List.map f))
        | LogicalPlan.Lateral _
        | LogicalPlan.Limit _
        | LogicalPlan.Distinct _
        | LogicalPlan.Explode _
        | LogicalPlan.Union _
        | LogicalPlan.WithRowIndex _
        | LogicalPlan.Rename _
        | LogicalPlan.Reverse _
        | LogicalPlan.SkipLast _
        | LogicalPlan.Shared _
        | LogicalPlan.HorizontalConcat _ -> plan

    /// Transforms all scalar expressions embedded in the current logical plan node (non-recursively); the node itself where `f` gives back each as it is.
    let mapExpressions (f: ScalarExpr -> ScalarExpr) (plan: LogicalPlan) : LogicalPlan =
        let changed = ref false
        let f (e: ScalarExpr) =
            let made = f e
            if not (obj.ReferenceEquals(made, e)) then changed.Value <- true
            made
        let mapped = mapEach f plan
        if changed.Value then mapped else plan

    // =========================================================================
    // 2. Tree Folding & Transformation
    // =========================================================================

    /// Post-order recursive traversal over the entire logical plan tree.
    let rewrite (rule: LogicalPlan -> LogicalPlan option) : LogicalPlan -> LogicalPlan =
        sharedOnce (fun rewrite plan ->
            let rewrittenChildren = mapInputs rewrite plan
            match rule rewrittenChildren with
            | Some newPlan -> newPlan
            | None -> rewrittenChildren)

    /// Collects all column names required by operators at or above this plan node.
    let rec collectReferencedColumns (plan: LogicalPlan) : Set<string> =
        let currentCols =
            match plan with
            | LogicalPlan.Scan _
            | LogicalPlan.Empty _ -> Set.empty
            | LogicalPlan.Filter(_, pred) -> ScalarExprOps.collectColumns pred
            | LogicalPlan.Project(_, projs) ->
                projs |> List.map (snd >> ScalarExprOps.collectColumns) |> Set.unionMany
            | LogicalPlan.WithColumns(_, cols) ->
                cols |> List.map (snd >> ScalarExprOps.collectColumns) |> Set.unionMany
            | LogicalPlan.Join(_, _, lOn, rOn, _, _, _, _, joinOrdered) ->
                let lCols = lOn |> List.map ScalarExprOps.collectColumns |> Set.unionMany
                let rCols = rOn |> List.map ScalarExprOps.collectColumns |> Set.unionMany
                Set.union lCols rCols
            | LogicalPlan.JoinAsOf(_, _, spec) ->
                let lCols = ScalarExprOps.collectColumns spec.LeftOn
                let rCols = ScalarExprOps.collectColumns spec.RightOn
                let lBy = spec.LeftBy |> List.map ScalarExprOps.collectColumns |> Set.unionMany
                let rBy = spec.RightBy |> List.map ScalarExprOps.collectColumns |> Set.unionMany
                Set.unionMany [ lCols; rCols; lBy; rBy ]
            | LogicalPlan.GroupBy(_, keys, aggs, having, _) ->
                let kCols = keys |> List.map ScalarExprOps.collectColumns |> Set.unionMany
                let aCols = aggs |> List.map (snd >> ScalarExprOps.collectColumns) |> Set.unionMany
                let hCols = having |> Option.map ScalarExprOps.collectColumns |> Option.defaultValue Set.empty
                Set.unionMany [ kCols; aCols; hCols ]
            | LogicalPlan.GroupingSets(_, spec) ->
                let kCols = spec.KeyAliases |> List.map (snd >> ScalarExprOps.collectColumns) |> Set.unionMany
                let aCols = spec.Aggs |> List.map (snd >> ScalarExprOps.collectColumns) |> Set.unionMany
                Set.union kCols aCols
            | LogicalPlan.Sort(_, orderings) ->
                orderings |> List.map (fun o -> ScalarExprOps.collectColumns o.Expr) |> Set.unionMany
            | LogicalPlan.Distinct(_, subsetOpt, _, _) ->
                subsetOpt |> Option.map Set.ofList |> Option.defaultValue Set.empty
            | LogicalPlan.Explode(_, cols, _, _) -> Set.ofList cols
            | LogicalPlan.Unpivot(_, index, cells) ->
                cells |> List.collect (snd >> List.map ScalarExprOps.collectColumns) |> Set.unionMany |> Set.union (Set.ofList index)
            | LogicalPlan.Rename(_, existing, _) -> Set.ofList existing
            | LogicalPlan.Lateral _ -> invalidOp "[Samidare Bug] A lateral join reached the optimizer."
            | LogicalPlan.Limit _
            | LogicalPlan.Union _
            | LogicalPlan.WithRowIndex _
            | LogicalPlan.Reverse _
            | LogicalPlan.SkipLast _
            | LogicalPlan.Shared _
            | LogicalPlan.HorizontalConcat _ -> Set.empty

        let childCols =
            getInputs plan |> List.map collectReferencedColumns |> Set.unionMany

        Set.union currentCols childCols

    /// The scalar expressions of a plan node (not of its inputs).
    /// The same expressions, in the same order, as `mapExpressions` visits them, without rebuilding the node.
    let expressionsOf (plan: LogicalPlan) : ScalarExpr list =
        match plan with
        | LogicalPlan.Filter(_, pred) -> [ pred ]
        | LogicalPlan.Project(_, projs)
        | LogicalPlan.WithColumns(_, projs) -> projs |> List.map snd
        | LogicalPlan.Join(_, _, lOn, rOn, _, _, _, _, joinOrdered) -> lOn @ rOn
        | LogicalPlan.JoinAsOf(_, _, spec) -> [ spec.LeftOn; spec.RightOn ] @ spec.LeftBy @ spec.RightBy
        | LogicalPlan.GroupBy(_, keys, aggs, having, _) -> keys @ (aggs |> List.map snd) @ Option.toList having
        | LogicalPlan.GroupingSets(_, spec) ->
            (spec.KeyAliases |> List.map snd) @ (spec.Aggs |> List.map snd) @ (spec.Levels |> List.collect (fun (_, m) -> m |> Map.toList |> List.map snd))
        | LogicalPlan.Sort(_, orderings) -> orderings |> List.map (fun o -> o.Expr)
        | LogicalPlan.Unpivot(_, _, cells) -> cells |> List.collect snd
        | _ -> []

    /// `containsSubqueries`, `known` holding what was found of the Shared subplans of these very ids before.
    let rec containsSubqueriesKnown (known: SharedOnce<bool>) (plan: LogicalPlan) : bool =
        known.Of(plan, fun plan ->
            not (perRowPlans plan).IsEmpty
            || expressionsOf plan |> List.exists ScalarExprOps.containsSubquery
            || getInputs plan |> List.exists (containsSubqueriesKnown known))

    /// Whether any node of the plan holds a subquery, or is a lateral join: what the Decorrelation pass replaces.
    let containsSubqueries (plan: LogicalPlan) : bool = containsSubqueriesKnown (SharedOnce()) plan

    /// The names of the OuterColumns of `scope` read anywhere in the plan, nested subquery plans included.
    let outerColumns (scope: int) (plan: LogicalPlan) : Set<string> =
        let known = SharedOnce<Set<string>>()
        let rec ofExpr (e: ScalarExpr) : Set<string> =
            let own =
                match e with
                | ScalarExpr.OuterColumn(s, name, _) when s = scope -> Set.singleton name
                | ScalarExpr.Subquery(_, inner, _) -> ofPlan inner
                | _ -> Set.empty
            Set.unionMany (own :: (ScalarExprOps.children e |> List.map ofExpr))
        and ofPlan (p: LogicalPlan) : Set<string> =
            known.Of(p, fun p -> Set.unionMany ((expressionsOf p |> List.map ofExpr) @ (perRowPlans p |> List.map (snd >> ofPlan)) @ (getInputs p |> List.map ofPlan)))
        ofPlan plan

    /// Whether an OuterColumn anywhere in the plan, nested subquery plans included, is one `outside` says yes to, by its scope.
    let readsOuter (outside: int -> bool) (plan: LogicalPlan) : bool =
        let known = SharedOnce<bool>()
        let rec ofExpr (e: ScalarExpr) =
            match e with
            | ScalarExpr.OuterColumn(scope, _, _) when outside scope -> true
            | ScalarExpr.Subquery(_, inner, _) when ofPlan inner -> true
            | _ -> ScalarExprOps.children e |> List.exists ofExpr
        and ofPlan (p: LogicalPlan) =
            known.Of(p, fun p -> expressionsOf p |> List.exists ofExpr || perRowPlans p |> List.exists (snd >> ofPlan) || getInputs p |> List.exists ofPlan)
        ofPlan plan

    /// Whether a subquery in what is worked out for each element of a list reads the element: it is another for each.
    let rec subqueryReadsElement (body: ScalarExpr) : bool =
        match body with
        | ScalarExpr.Subquery(scope, plan, _) when outerColumns scope plan |> Set.exists (function ScalarExprOps.Element _ -> true | _ -> false) -> true
        | ScalarExpr.Subquery(_, _, SubqueryKind.In(target, _)) when ScalarExprOps.readsElement target -> true
        | _ -> ScalarExprOps.children body |> List.exists subqueryReadsElement

    /// The plan with each OuterColumn of `scope` replaced, nested subquery plans included.
    let mapOuterColumns (scope: int) (replace: string -> LogicalType -> ScalarExpr) (plan: LogicalPlan) : LogicalPlan =
        let known = SharedOnce<LogicalPlan>()
        let rec onExpr (e: ScalarExpr) =
            match e with
            | ScalarExpr.OuterColumn(s, name, t) when s = scope -> replace name t
            | ScalarExpr.Subquery(s, inner, _) ->
                match ScalarExprOps.mapChildren onExpr e with
                | ScalarExpr.Subquery(_, _, kind) -> ScalarExpr.Subquery(s, onPlan inner, kind)
                | other -> other
            | _ -> ScalarExprOps.mapChildren onExpr e
        and onPlan (plan: LogicalPlan) : LogicalPlan =
            known.Of(plan, fun plan ->
                match plan |> mapInputs onPlan |> mapExpressions onExpr with
                | LogicalPlan.Lateral(left, s, right, keepsUnmatched, suffix) -> LogicalPlan.Lateral(left, s, onPlan right, keepsUnmatched, suffix)
                | mapped -> mapped)
        onPlan plan

    /// The scopes of the OuterColumns in an expression and in the plans nested in it; `within` makes those of a nested plan, whose own scope it is
    /// given, those of what holds it.
    let rec private scopesOfExpr (within: int -> Set<int> -> Set<int>) (known: SharedOnce<Set<int>>) (expr: ScalarExpr) : Set<int> =
        let own =
            match expr with
            | ScalarExpr.OuterColumn(s, _, _) -> Set.singleton s
            | ScalarExpr.Subquery(s, inner, _) -> within s (scopesOfPlan within known inner)
            | _ -> Set.empty
        ScalarExprOps.children expr |> List.fold (fun all child -> Set.union all (scopesOfExpr within known child)) own

    and private scopesOfPlan (within: int -> Set<int> -> Set<int>) (known: SharedOnce<Set<int>>) (plan: LogicalPlan) : Set<int> =
        known.Of(plan, fun plan ->
            Set.unionMany (
                (expressionsOf plan |> List.map (scopesOfExpr within known))
                @ (perRowPlans plan |> List.map (fun (s, right) -> within s (scopesOfPlan within known right)))
                @ (getInputs plan |> List.map (scopesOfPlan within known))
            ))

    /// The scope numbers a plan's nodes and expressions mention: its subqueries' and OuterColumns', nested plans included.
    let planScopes (plan: LogicalPlan) : Set<int> = scopesOfPlan Set.add (SharedOnce()) plan

    /// Those an expression mentions.
    let scopesOf (expr: ScalarExpr) : Set<int> = scopesOfExpr Set.add (SharedOnce()) expr

    /// `rewrite` over every plan there is in this one: its nodes, those of the subqueries in its expressions, and those of
    /// the right sides of its lateral joins.
    let rewriteNested (rule: LogicalPlan -> LogicalPlan option) : LogicalPlan -> LogicalPlan =
        sharedOnce (fun rewriteNested plan ->
            let rec onExpr (e: ScalarExpr) =
                match ScalarExprOps.mapChildren onExpr e with
                | ScalarExpr.Subquery(scope, inner, kind) -> ScalarExpr.Subquery(scope, rewriteNested inner, kind)
                | mapped -> mapped
            let holdsPlans = expressionsOf plan |> List.exists ScalarExprOps.containsSubquery
            let mapped =
                match mapInputs rewriteNested plan with
                | LogicalPlan.Lateral(left, scope, right, keepsUnmatched, suffix) ->
                    LogicalPlan.Lateral(left, scope, rewriteNested right, keepsUnmatched, suffix)
                | node when holdsPlans -> mapExpressions onExpr node
                | node -> node
            rule mapped |> Option.defaultValue mapped)

    /// Whether the plan reads the row of a query around it: an OuterColumn whose subquery is not in the plan.
    let readsEnclosingRow (plan: LogicalPlan) : bool = not (scopesOfPlan Set.remove (SharedOnce()) plan).IsEmpty

    /// The same of an expression: itself, or a subquery in it that reads further out than its own row.
    let expressionReadsEnclosingRow (expr: ScalarExpr) : bool = not (scopesOfExpr Set.remove (SharedOnce()) expr).IsEmpty

    /// How deep the plan is: the most nodes, and parts of an expression within one another, that lie on one path down.
    let private depthOf (plan: LogicalPlan) : int =
        let parts = Dictionary<ScalarExpr, int>(HashIdentity.Reference) // (a value read twice at each of k levels is one object, but 2^k paths)
        let deepest (depth: 'T -> int) (all: 'T list) = all |> List.fold (fun most one -> max most (depth one)) 0
        let rec ofExpr (expr: ScalarExpr) : int =
            match expr with
            | ScalarExpr.Column _
            | ScalarExpr.Literal _ -> 1
            | _ ->
                match parts.TryGetValue expr with
                | true, known -> known
                | _ ->
                    let depth = 1 + deepest ofExpr (ScalarExprOps.children expr)
                    parts.[expr] <- depth
                    depth
        plan |> sharedOnce (fun ofPlan plan -> 1 + max (deepest ofExpr (expressionsOf plan)) (max (deepest ofPlan (getInputs plan)) (deepest (snd >> ofPlan) (perRowPlans plan))))

    /// Fails (InsufficientExecutionStackException, for `Depth.guarded` to run it again on a large stack or to refuse it) where the plan is deeper than whatever goes down it on this thread should have to:
    /// not each of those asks for the stack that is left (`Depth.check`), and one that finds none ends the process.
    let expectDepth (plan: LogicalPlan) : unit =
        if depthOf plan > (if LargeStacks.IsOnOne then 10_000 else 256) then raise (InsufficientExecutionStackException())

    /// How many nodes the plan has with every Shared subplan written out at each of its readers (at most `Int32.MaxValue`): what a pass that writes them out may make.
    let sizeWrittenOut (plan: LogicalPlan) : int64 =
        plan |> sharedOnce (fun size plan -> min (int64 Int32.MaxValue) (1L + (getInputs plan |> List.sumBy size)))

    /// The largest `sizeWrittenOut` of a Shared subplan that a pass writes out for one of its readers.
    [<Literal>]
    let MostWrittenOut = 10_000L

    // =========================================================================
    // 3. Plan Graph Formatter / Pretty Printer
    // =========================================================================

    // Text is written with interpolation and explicit names, never `sprintf` with a value or a union's own text
    // (`%A`, ToString, an interpolated union): under Native AOT the first fails and the second fails or loses its fields.

    let private aggregationName (kind: AggKind) : string =
        match kind with
        | AggKind.Sum -> "Sum"
        | AggKind.SumOrNull -> "SumOrNull"
        | AggKind.Mean -> "Mean"
        | AggKind.Min -> "Min"
        | AggKind.Max -> "Max"
        | AggKind.MinNanLargest -> "MinNanLargest"
        | AggKind.MaxNanLargest -> "MaxNanLargest"
        | AggKind.Count -> "Count"
        | AggKind.First -> "First"
        | AggKind.Last -> "Last"
        | AggKind.FirstNonNull -> "FirstNonNull"
        | AggKind.LastNonNull -> "LastNonNull"
        | AggKind.Median -> "Median"
        | AggKind.Std ddof -> $"Std {ddof}"
        | AggKind.Var ddof -> $"Var {ddof}"
        | AggKind.Quantile(prob, interpolation) ->
            let method =
                match interpolation with
                | QuantileMethod.Nearest -> "Nearest"
                | QuantileMethod.Higher -> "Higher"
                | QuantileMethod.Lower -> "Lower"
                | QuantileMethod.Midpoint -> "Midpoint"
                | QuantileMethod.Linear -> "Linear"
                | QuantileMethod.Equiprobable -> "Equiprobable"
            $"Quantile ({prob}, {method})"
        | AggKind.Regression measure ->
            let name =
                match measure with
                | PairMeasure.Covariance -> "Covariance"
                | PairMeasure.SampleCovariance -> "SampleCovariance"
                | PairMeasure.Correlation -> "Correlation"
                | PairMeasure.Slope -> "Slope"
                | PairMeasure.Intercept -> "Intercept"
                | PairMeasure.Determination -> "Determination"
                | PairMeasure.MeanX -> "MeanX"
                | PairMeasure.MeanY -> "MeanY"
                | PairMeasure.SquaresX -> "SquaresX"
                | PairMeasure.SquaresY -> "SquaresY"
                | PairMeasure.Products -> "Products"
            $"Regression ({name})"
        | AggKind.Numbers measure ->
            match measure with
            | NumberMeasure.Skewness -> "Skewness"
            | NumberMeasure.Kurtosis -> "Kurtosis"
            | NumberMeasure.PopulationKurtosis -> "PopulationKurtosis"
            | NumberMeasure.CarefulSum -> "CarefulSum"
            | NumberMeasure.CarefulMean -> "CarefulMean"
            | NumberMeasure.Product -> "Product"
        | AggKind.MedianDeviation -> "MedianDeviation"
        | AggKind.Counts measure ->
            match measure with
            | CountMeasure.Entropy -> "Entropy"
            | CountMeasure.Histogram -> "Histogram"
            | CountMeasure.MostFrequent most -> $"MostFrequent {most}"
        | AggKind.BitAnd -> "BitAnd"
        | AggKind.BitOr -> "BitOr"
        | AggKind.BitXor -> "BitXor"
        | AggKind.Mode greatest -> if greatest then "Mode (greatest)" else "Mode"
        | AggKind.List -> "List"
        | AggKind.Len -> "Len"

    let private joinKindName (kind: JoinKind) : string =
        match kind with
        | JoinKind.Inner -> "Inner"
        | JoinKind.Left -> "Left"
        | JoinKind.Full -> "Full"
        | JoinKind.Cross -> "Cross"
        | JoinKind.Semi -> "Semi"
        | JoinKind.Anti -> "Anti"

    let private distinctKeepName (keep: DistinctKeep) : string =
        match keep with
        | DistinctKeep.First -> "First"
        | DistinctKeep.Last -> "Last"
        | DistinctKeep.Any -> "Any"
        | DistinctKeep.None -> "None"

    let private asofKindName (how: AsofKind) : string =
        match how with
        | AsofKind.Inner -> "Inner"
        | AsofKind.Left -> "Left"
        | AsofKind.Right -> "Right"
        | AsofKind.Full -> "Full"
        | AsofKind.Semi -> "Semi"
        | AsofKind.Anti -> "Anti"

    let private asofToleranceText (tolerance: AsofTolerance) : string =
        match tolerance with
        | AsofTolerance.Duration span -> span.ToString("c", System.Globalization.CultureInfo.InvariantCulture)
        | AsofTolerance.Integer value -> value.ToString(System.Globalization.CultureInfo.InvariantCulture)
        | AsofTolerance.Float value -> value.ToString("R", System.Globalization.CultureInfo.InvariantCulture)
        | AsofTolerance.BackendText text -> "\"" + text + "\""

    let private asofStrategyName (strategy: AsofStrategy) : string =
        match strategy with
        | AsofStrategy.Backward -> "Backward"
        | AsofStrategy.Forward -> "Forward"
        | AsofStrategy.Nearest -> "Nearest"

    let private enumConversionName (conversion: EnumConversion) : string =
        match conversion with
        | EnumConversion.ToValue -> "TOVALUE"
        | EnumConversion.FromValue -> "FROMVALUE"
        | EnumConversion.ToName -> "TONAME"
        | EnumConversion.Ordered -> "ORDERED"
        | EnumConversion.IsDefined -> "ISDEFINED"

    /// A window's frame as SQL writes it, a RANGE distance in the units of its key; nothing for the whole partition.
    let rec formatFrame (frame: WindowFrame) : string =
        match frame with
        | WindowFrame.Partition -> ""
        | WindowFrame.Excluding(frame, excluded) ->
            let text =
                match excluded with
                | FrameExclusion.CurrentRow -> "CURRENT ROW"
                | FrameExclusion.Group -> "GROUP"
                | FrameExclusion.Ties -> "TIES"
            $"{formatFrame frame} EXCLUDE {text}"
        | WindowFrame.Between(unit, start, finish) ->
            let name =
                match unit with
                | FrameUnit.Rows -> "ROWS"
                | FrameUnit.Groups -> "GROUPS"
                | FrameUnit.Range -> "RANGE"
            let bound (side: string) (distance: int64 option) =
                match distance with
                | None -> "UNBOUNDED " + side
                | Some 0L -> "CURRENT ROW"
                | Some n when n < 0L -> $"{-n} PRECEDING"
                | Some n -> $"{n} FOLLOWING"
            " " + name + " BETWEEN " + bound "PRECEDING" start + " AND " + bound "FOLLOWING" finish

    let private boolText (value: bool) : string = if value then "true" else "false"
    let private nameList (names: string list) : string = "[" + (names |> List.map (fun n -> "\"" + n + "\"") |> String.concat "; ") + "]"
    let private optional (text: 'T -> string) (value: 'T option) : string =
        match value with
        | Some v -> "Some " + text v
        | None -> "None"
    let private quoted (text: string) : string = "\"" + text + "\""

    /// Formats a ScalarExpr purely symbolically into a human-readable algebraic representation.
    let rec formatScalar (expr: ScalarExpr) : string =
        match expr with
        | ScalarExpr.Column name -> $"col(\"{name}\")"
        | ScalarExpr.Literal lit ->
            match lit with
            | LiteralValue.Null dt -> $"null({dt.Display})"
            | LiteralValue.Bool b -> boolText b
            | LiteralValue.Int8 sb -> $"{sb}y"
            | LiteralValue.Int16 s -> $"{s}s"
            | LiteralValue.Int32 i -> $"{i}"
            | LiteralValue.Int64 l -> $"{l}L"
            | LiteralValue.UInt8 b -> $"{b}uy"
            | LiteralValue.UInt16 us -> $"{us}us"
            | LiteralValue.UInt32 ui -> $"{ui}u"
            | LiteralValue.UInt64 ul -> $"{ul}UL"
            | LiteralValue.Float16 h -> $"{h}h"
            | LiteralValue.Float32 f -> $"{f}f"
            | LiteralValue.Float64 d -> $"{d}"
            | LiteralValue.Decimal m -> $"{m}M"
            | LiteralValue.String s -> quoted s
            | LiteralValue.Date d -> "date(" + quoted (d.ToString "yyyy-MM-dd") + ")"
            | LiteralValue.DateTime dt -> "datetime(" + quoted (dt.ToString "o") + ")"
            | LiteralValue.DateTimeOffset dto -> "datetimeoffset(" + quoted (dto.ToString "o") + ")"
            | LiteralValue.TimeSpan ts -> $"timespan(\"{ts}\")"
            | LiteralValue.TimeOnly to' -> "time(" + quoted (to'.ToString "o") + ")"
            | LiteralValue.Guid g -> $"guid(\"{g}\")"
            | LiteralValue.Uuid g -> $"uuid(\"{g}\")"
            | LiteralValue.EmptyList element -> $"[]<{element.Display}>"

        | ScalarExpr.Binary(op, left, right) ->
            let opStr =
                match op with
                | BinaryOp.Eq -> "=="
                | BinaryOp.NotEq -> "!="
                | BinaryOp.EqMissing -> "<=>"
                | BinaryOp.NotEqMissing -> "!<=>"
                | BinaryOp.Lt -> "<"
                | BinaryOp.LtEq -> "<="
                | BinaryOp.Gt -> ">"
                | BinaryOp.GtEq -> ">="
                | BinaryOp.And -> "AND"
                | BinaryOp.Or -> "OR"
                | BinaryOp.Xor -> "XOR"
                | BinaryOp.BitAnd -> "&"
                | BinaryOp.BitOr -> "|"
                | BinaryOp.Add -> "+"
                | BinaryOp.Subtract -> "-"
                | BinaryOp.Multiply -> "*"
                | BinaryOp.Divide -> "/"
                | BinaryOp.Modulo -> "%"
                | BinaryOp.TruncatedDivide -> "div"
                | BinaryOp.FloorDivide -> "//"
                | BinaryOp.Power -> "**"
                | BinaryOp.StringConcat -> "+"
                | BinaryOp.Like -> "LIKE"
                | BinaryOp.Contains -> "CONTAINS"
                | BinaryOp.StartsWith -> "STARTS_WITH"
                | BinaryOp.EndsWith -> "ENDS_WITH"
                | BinaryOp.RegexMatch -> "MATCHES"

            $"({formatScalar left} {opStr} {formatScalar right})"

        | ScalarExpr.Unary(op, inner) ->
            match op with
            | UnaryOp.Not -> $"NOT({formatScalar inner})"
            | UnaryOp.Negate -> $"-({formatScalar inner})"
            | UnaryOp.IsNull -> $"({formatScalar inner} IS NULL)"
            | UnaryOp.IsNotNull -> $"({formatScalar inner} IS NOT NULL)"
            | UnaryOp.IsNan -> $"({formatScalar inner} IS NAN)"
            | UnaryOp.Abs -> $"ABS({formatScalar inner})"

        | ScalarExpr.Cast(inner, targetType, isStrict) ->
            let strict = if isStrict then " STRICT" else ""
            $"CAST({formatScalar inner} AS {targetType.Display}{strict})"

        | ScalarExpr.Function(fn, args, _) ->
            let argsStr = args |> List.map formatScalar |> String.concat ", "
            $"{fn.Name}({argsStr})"

        | ScalarExpr.Aggregation(kind, exprOpt, isDistinct) ->
            let innerStr =
                match exprOpt with
                | Some e -> (if isDistinct then "DISTINCT " else "") + formatScalar e
                | None -> "*"
            $"{aggregationName kind}({innerStr})"

        | ScalarExpr.Window(inner, partitionBy, orderBy, frame) ->
            let partStr =
                if partitionBy.IsEmpty then ""
                else " PARTITION BY " + (partitionBy |> List.map formatScalar |> String.concat ", ")
            let orderStr =
                if orderBy.IsEmpty then ""
                else " ORDER BY " + (orderBy |> List.map (fun o -> formatScalar o.Expr + (if o.Descending then " DESC" else " ASC")) |> String.concat ", ")
            $"{formatScalar inner} OVER ({partStr}{orderStr}{formatFrame frame})"

        | ScalarExpr.SortBy(inner, orderBy) ->
            let orderStr =
                orderBy
                |> List.map (fun o -> formatScalar o.Expr + (if o.Descending then " DESC" else " ASC"))
                |> String.concat ", "
            $"{formatScalar inner}.sort_by([{orderStr}])"

        | ScalarExpr.Conditional(test, ifTrue, ifFalse) ->
            $"CASE WHEN {formatScalar test} THEN {formatScalar ifTrue} ELSE {formatScalar ifFalse} END"

        | ScalarExpr.Coalesce exprs ->
            "COALESCE(" + (exprs |> List.map formatScalar |> String.concat ", ") + ")"

        | ScalarExpr.Slice(target, offset, length) ->
            $"{formatScalar target}[{offset}:{offset + int64 length}]"

        | ScalarExpr.Alias(inner, alias) ->
            $"{formatScalar inner} AS {alias}"

        | ScalarExpr.EnumConvert(conversion, inner, _) ->
            $"ENUM_{enumConversionName conversion}({formatScalar inner})"

        | ScalarExpr.Subquery(scope, _, kind) ->
            match kind with
            | SubqueryKind.Scalar -> $"SCALAR#{scope}"
            | SubqueryKind.Exists -> $"EXISTS#{scope}"
            | SubqueryKind.In(target, nullsEqual) ->
                let nulls = if nullsEqual then " (nulls equal)" else ""
                $"{formatScalar target} IN#{scope}{nulls}"
        | ScalarExpr.OuterColumn(scope, name, _) -> $"outer#{scope}.col(\"{name}\")"

        | ScalarExpr.Udf(name, args, _, _) ->
            let argsStr = args |> List.map formatScalar |> String.concat ", "
            $"UDF:{name}({argsStr})"

        | ScalarExpr.InList(target, _, negated, _) ->
            let op = if negated then "NOT IN" else "IN"
            $"({formatScalar target} {op} [...])"

    let formatPlan (root: LogicalPlan) : string =
        let sb = StringBuilder()
        let named (columns: (string * ScalarExpr) list) = columns |> List.map (fun (n, e) -> n + "=" + formatScalar e) |> String.concat ", "

        let rec formatNode (indent: string) (isLast: bool) (plan: LogicalPlan) =
            let marker = if isLast then "└── " else "├── "
            sb.Append(indent).Append(marker) |> ignore

            let nextIndent = indent + (if isLast then "    " else "│   ")

            let line =
                match plan with
                | LogicalPlan.Scan(source, schema) ->
                    let srcDesc =
                        match source with
                        | LogicalPlanSource.Slot index -> $"Source[{index}]"
                        | LogicalPlanSource.SubqueryRef id -> $"SubqueryRef({id})"
                        | LogicalPlanSource.Empty -> "Empty"
                    "Scan: " + srcDesc + " columns=[" + String.concat ", " schema.ColumnNames + "]"
                | LogicalPlan.Filter(_, pred) -> "Filter: " + formatScalar pred
                | LogicalPlan.Project(_, projs) ->
                    "Project: [" + named projs + "]"
                | LogicalPlan.WithColumns(_, cols) ->
                    "WithColumns: [" + named cols + "]"
                | LogicalPlan.Join(_, _, lOn, rOn, how, sfx, _, nullsEqual, joinOrdered) ->
                    let lStr = lOn |> List.map formatScalar |> String.concat ", "
                    let rStr = rOn |> List.map formatScalar |> String.concat ", "
                    let nullsStr = if nullsEqual then " nullsEqual" else ""
                    let orderStr = if joinOrdered then "" else " unordered"
                    $"Join: how={joinKindName how} suffix={optional quoted sfx} leftOn=[{lStr}] rightOn=[{rStr}]{nullsStr}{orderStr}"
                | LogicalPlan.JoinAsOf(_, _, spec) ->
                    let keys (by: ScalarExpr list) = by |> List.map formatScalar |> String.concat ", "
                    let byStr = if spec.LeftBy.IsEmpty then "" else $" leftBy=[{keys spec.LeftBy}] rightBy=[{keys spec.RightBy}]"
                    let strictStr = if spec.AllowEq then "" else " strict"
                    let toleranceStr = match spec.Tolerance with Some tolerance -> $" tolerance={asofToleranceText tolerance}" | None -> ""
                    let inputsStr = if spec.InputsInOrder then " inputsInOrder" else ""
                    let orderStr = if spec.MaintainOrder then "" else " unordered"
                    $"JoinAsOf: how={asofKindName spec.How} strategy={asofStrategyName spec.Strategy} leftOn={formatScalar spec.LeftOn} rightOn={formatScalar spec.RightOn}{byStr}{strictStr}{toleranceStr}{inputsStr}{orderStr}"
                | LogicalPlan.Lateral(_, scope, _, keepsUnmatched, sfx) -> $"Lateral: #{scope} keepsUnmatched={boolText keepsUnmatched} suffix={optional quoted sfx}"
                | LogicalPlan.GroupBy(_, keys, aggs, having, ord) ->
                    let keyStr = keys |> List.map formatScalar |> String.concat ", "
                    let aggStr = named aggs
                    let havingStr = having |> Option.map formatScalar |> Option.defaultValue "None"
                    $"GroupBy: keys=[{keyStr}] aggs=[{aggStr}] having={havingStr} maintainOrder={boolText ord}"
                | LogicalPlan.GroupingSets(_, spec) ->
                    let keyStr = spec.KeyAliases |> List.map fst |> String.concat ", "
                    let aggStr = named spec.Aggs
                    $"GroupingSets: keys=[{keyStr}] aggs=[{aggStr}] levels={spec.Levels.Length} maintainOrder={boolText spec.MaintainOrder}"
                | LogicalPlan.Sort(_, orderings) ->
                    "Sort: [" + (orderings |> List.map (fun o -> formatScalar o.Expr + (if o.Descending then " DESC" else " ASC")) |> String.concat ", ") + "]"
                | LogicalPlan.Limit(_, off, cnt) -> $"Limit: offset={off} count={cnt}"
                | LogicalPlan.Distinct(_, subOpt, keep, ord) -> $"Distinct: subset={optional nameList subOpt} keep={distinctKeepName keep} maintainOrder={boolText ord}"
                | LogicalPlan.Explode(_, cols, _, _) -> "Explode: columns=" + nameList cols
                | LogicalPlan.Unpivot(_, index, cells) ->
                    let column (name, values: ScalarExpr list) = name + "=[" + String.concat ", " (values |> List.map formatScalar) + "]"
                    $"Unpivot: index={nameList index} " + String.concat " " (List.map column cells)
                | LogicalPlan.Union(_, _, isAll) -> "Union: isAll=" + boolText isAll
                | LogicalPlan.WithRowIndex(_, name, off) -> "WithRowIndex: name=" + name + " offset=" + optional (fun (o: uint32) -> $"{o}u") off
                | LogicalPlan.Rename(_, existing, newN) -> $"Rename: existing={nameList existing} new={nameList newN}"
                | LogicalPlan.Reverse _ -> "Reverse"
                | LogicalPlan.SkipLast(_, count) -> $"SkipLast: count={count}"
                | LogicalPlan.Shared(id, _) -> $"Shared: id={id}"
                | LogicalPlan.HorizontalConcat inputs -> $"HorizontalConcat: inputs={inputs.Length}"
                | LogicalPlan.Empty schema -> "Empty: columns=[" + String.concat ", " schema.ColumnNames + "]"

            sb.AppendLine line |> ignore

            // A node's subquery plans are printed as its first children, each under its scope.
            let subqueryPlans =
                expressionsOf plan
                |> List.collect ScalarExprOps.subqueries
                |> List.distinctBy (fun (scope, _, _) -> scope)
            let inputs = getInputs plan
            let perRow = perRowPlans plan
            let count = subqueryPlans.Length + inputs.Length + perRow.Length
            subqueryPlans
            |> List.iteri (fun i (scope, subPlan, kind) ->
                let last = i = count - 1
                let kindStr =
                    match kind with
                    | SubqueryKind.Scalar -> "Scalar"
                    | SubqueryKind.Exists -> "Exists"
                    | SubqueryKind.In(_, nullsEqual) -> if nullsEqual then "In (nulls equal)" else "In"
                sb.Append(nextIndent).Append(if last then "└── " else "├── ").AppendLine($"Subquery #{scope}: {kindStr}") |> ignore
                formatNode (nextIndent + (if last then "    " else "│   ")) true subPlan)
            inputs @ List.map snd perRow |> List.iteri (fun i input -> formatNode nextIndent (subqueryPlans.Length + i = count - 1) input)

        formatNode "" true root
        sb.ToString()

