namespace Kaminari.Samidare.IR

open System
open System.Linq.Expressions
open Kaminari.Samidare
open Kaminari.Sazanami.Marshalling
open Kaminari.Samidare.IR.StageContext

/// Constructs pure symbolic LogicalPlan relational trees from LINQ query stages.
module internal TreeBuilder =

    /// Compiles a sequence of LinqStages into a CompiledLogicalQuery, determining pure symbolic
    /// pushdown into LogicalPlan versus client-side fallback boundaries (client predicates, projections, full fallback).
    /// The root source is registered as slot 0; every other source the pipeline reads gets the next slot.
    /// Runs in the caller's compilation scope, which supplies the backend and collects the diagnostics.
    let rec buildCompiledQuery
        (root: SourceBinding)
        (rootSchema: LogicalSchema)
        (isGrouping: bool)
        (stages: LinqStage list)
        : CompiledLogicalQuery =
        let stages = stages |> EntityKeys.writeOut |> ConstructedRows.refuseAltered |> HeldElements.hold
        let backend = CompilationScope.Current.Backend
        let sources = SourceRegistry()
        let initialPlan = sources.Scan(root, rootSchema)

        let env: StageEnv =
            {
                Sources = sources
                ResolveSequence = SourceResolver.resolveSequencePlan backend sources
                IsGrouping = isGrouping
            }
        // Subqueries met while translating resolve their sequences over this compilation's sources.
        CompilationScope.Current.ResolveSequence <- Some env.ResolveSequence
        CompilationScope.Current.Sources <- Some sources.ToArray
        CompilationScope.Current.ElementsMayBeMissing <- Some MissingRows.mayBeIn

        let initState: CompiledLogicalQuery =
            {
                Plan = initialPlan
                Sources = [||]
                Residual = ClientResidual.None
                RowShape = RowShape.Empty
                RowsMayBeMissing = true
            }

        /// Whether the elements before the stage that `tail` follows may be missing.
        let mayBeMissingBefore (tail: LinqStage list) =
            MissingRows.mayBeRows false ClientResidual.None (List.take (max 0 (stages.Length - tail.Length - 1)) stages)

        /// The row beside its key (`x => (x, key)`), and the key and the element (the row, or `element` of it) over that pair.
        let keyApart (key: LambdaExpression) (element: LambdaExpression option) : LambdaExpression * LambdaExpression * LambdaExpression =
            let row = key.Parameters.[0]
            let pairType = typedefof<ValueTuple<_, _>>.MakeGenericType(row.Type, key.ReturnType)
            let made = Expression.Lambda(Expression.New(pairType.GetConstructor [| row.Type; key.ReturnType |], row, key.Body), row)
            let pair = Expression.Parameter(pairType, "__withKey")
            let ofRow = Expression.Field(pair, "Item1") :> Expression
            let element = match element with Some e -> inlineRows [ ofRow ] e | None -> ofRow
            made, Expression.Lambda(Expression.Field(pair, "Item2"), pair), Expression.Lambda(element, pair)

        /// The row beside its element (`x => (x, element)`), and the key and the element over that pair.
        let elementApart (key: LambdaExpression) (element: LambdaExpression) : LambdaExpression * LambdaExpression * LambdaExpression =
            let row = element.Parameters.[0]
            let pairType = typedefof<ValueTuple<_, _>>.MakeGenericType(row.Type, element.ReturnType)
            let made = Expression.Lambda(Expression.New(pairType.GetConstructor [| row.Type; element.ReturnType |], row, element.Body), row)
            let pair = Expression.Parameter(pairType, "__withElement")
            made, Expression.Lambda(inlineRows [ Expression.Field(pair, "Item1") ] key, pair), Expression.Lambda(Expression.Field(pair, "Item2"), pair)

        /// Compiles the remaining stages onto the state: natively while the rows stay native, as client row
        /// operations once a client step has run, and not at all once LINQ-to-Objects has taken over.
        let rec processStages (state: CompiledLogicalQuery) (rowShape: RowShape) (remainingStages: LinqStage list) : CompiledLogicalQuery =
            match remainingStages with
            | [] ->
                match state.Residual with
                | ClientResidual.None -> { state with RowShape = rowShape }
                | _ -> state
            | stage :: tail ->
                match state.Residual with
                | ClientResidual.LinqToObjects ->
                    // The remaining stages are evaluated by LINQ-to-Objects; nothing more to record.
                    processStages state rowShape tail
                | ClientResidual.RowOps _ ->
                    match stage with
                    | LinqStage.Filter lam -> processStages (clientFilter rowShape lam state) rowShape tail
                    | LinqStage.Project lam -> processStages (clientMap rowShape lam state) rowShape tail
                    // Handled at materialization; the end-of-build check below escalates combinations the row-op
                    // executor cannot express.
                    | LinqStage.Cast _ | LinqStage.OfType _ | LinqStage.DefaultIfEmpty _ | LinqStage.Chunk _ | LinqStage.AggregateBy _ ->
                        processStages state rowShape tail
                    | _ -> processStages (fallback state) rowShape tail
                | ClientResidual.None when rowShape.HasComposites && not (CompositeKeys.isReadBy stage) ->
                    CompilationScope.Current.FallbackReason <- Some "The operator does not read a row holding an object a let builds (let key = new { .. })"
                    processStages (fallback state) rowShape tail
                | ClientResidual.None ->
                    match CompositeKeys.writeOut rowShape stage with
                    | LinqStage.Unsupported operatorCall ->
                        CompilationScope.Current.FallbackReason <-
                            Some(sprintf "Query operator not translated (an overload with a comparer, a count read from a row, or an unknown operator): %s" operatorCall)
                        processStages (fallback state) rowShape tail

                    | LinqStage.Refused reason ->
                        CompilationScope.Current.FallbackReason <- Some reason
                        processStages (fallback state) rowShape tail

                    | LinqStage.Filter lam ->
                        RowStages.filter env processStages state rowShape tail lam

                    | LinqStage.TakeWhile lam | LinqStage.SkipWhile lam as sStage ->
                        RowStages.takeSkipWhile env processStages state rowShape tail sStage lam

                    | LinqStage.Project lam ->
                        RowStages.project env processStages state rowShape tail lam

                    | LinqStage.Positional(operator, lam) ->
                        RowStages.positional processStages state rowShape tail operator lam

                    | LinqStage.Sort(lam, isDesc, nullsLast, breaksTies) ->
                        RowStages.sort env processStages state rowShape tail lam isDesc nullsLast breaksTies

                    | LinqStage.SortDefault(isDesc, nullsLast) ->
                        RowStages.sortDefault env processStages state rowShape tail isDesc nullsLast

                    | LinqStage.Take count ->
                        processStages { state with Plan = LogicalPlan.Limit(state.Plan, 0L, count) } rowShape tail

                    | LinqStage.Skip count ->
                        processStages { state with Plan = LogicalPlan.Limit(state.Plan, int64 count, UInt32.MaxValue) } rowShape tail

                    | LinqStage.TakeLast count ->
                        processStages { state with Plan = LogicalPlan.Limit(state.Plan, -int64 count, count) } rowShape tail

                    | LinqStage.SkipLast count ->
                        processStages { state with Plan = LogicalPlan.SkipLast(state.Plan, count) } rowShape tail

                    | LinqStage.TakeLastUntil(last, until) ->
                        processStages { state with Plan = RowStages.takeLastUntil state.Plan last until } rowShape tail

                    | LinqStage.CountFromRow(operator, count) ->
                        RowStages.countFromRow processStages state rowShape tail operator count

                    | LinqStage.Distinct ->
                        RowStages.distinct processStages state rowShape tail

                    | LinqStage.DistinctBy lam ->
                        RowStages.distinctBy env processStages state rowShape tail lam

                    | LinqStage.Reverse ->
                        processStages { state with Plan = LogicalPlan.Reverse state.Plan } rowShape tail

                    // A key that holds a subquery, made beside the row first; the rows are then grouped by it.
                    | LinqStage.GroupByKey keyLam when SubqueryPatterns.containsSubquery keyLam.Body ->
                        let made, key, element = keyApart keyLam None
                        processStages state rowShape (LinqStage.Project made :: LinqStage.GroupByWithResult(key, element) :: tail)

                    | LinqStage.GroupByWithResult(keyLam, elemLam) when elemLam.Parameters.Count = 1 && SubqueryPatterns.containsSubquery keyLam.Body ->
                        let made, key, element = keyApart keyLam (Some elemLam)
                        processStages state rowShape (LinqStage.Project made :: LinqStage.GroupByWithResult(key, element) :: tail)

                    | LinqStage.GroupByWithElementAndResult(keyLam, elemLam, resLam) when elemLam.Parameters.Count = 1 && SubqueryPatterns.containsSubquery keyLam.Body ->
                        let made, key, element = keyApart keyLam (Some elemLam)
                        processStages state rowShape (LinqStage.Project made :: LinqStage.GroupByWithElementAndResult(key, element, resLam) :: tail)

                    // An element of each row that holds a subquery (`GroupBy(x => x.K, x => orders.Count(o => o.Id == x.Id))`): made
                    // beside the row first, as a `let` is, then grouped.
                    | LinqStage.GroupByWithResult(keyLam, elemLam) when elemLam.Parameters.Count = 1 && SubqueryPatterns.containsSubquery elemLam.Body ->
                        let made, key, element = elementApart keyLam elemLam
                        processStages state rowShape (LinqStage.Project made :: LinqStage.GroupByWithResult(key, element) :: tail)

                    | LinqStage.GroupByWithElementAndResult(keyLam, elemLam, resLam) when elemLam.Parameters.Count = 1 && SubqueryPatterns.containsSubquery elemLam.Body ->
                        let made, key, element = elementApart keyLam elemLam
                        processStages state rowShape (LinqStage.Project made :: LinqStage.GroupByWithElementAndResult(key, element, resLam) :: tail)

                    | LinqStage.GroupByKey keyLambda ->
                        GroupStages.groupByKey env processStages state rowShape tail keyLambda

                    | LinqStage.GroupByWithResult(keyLam, resLam) ->
                        GroupStages.groupByWithResult env processStages state rowShape tail keyLam resLam

                    | LinqStage.GroupByWithElementAndResult(keyLam, elemLam, resLam) ->
                        GroupStages.groupByWithElementAndResult env processStages state rowShape tail keyLam elemLam resLam

                    | LinqStage.GroupByRollup(keyLambda, resLambda) ->
                        GroupStages.rollup env processStages state rowShape tail keyLambda resLambda

                    | LinqStage.GroupByCube(keyLambda, resLambda) ->
                        GroupStages.cube env processStages state rowShape tail keyLambda resLambda

                    | LinqStage.GroupByGroupingSets(keyLambda, setsExpr, resLambda) ->
                        GroupStages.groupingSets env processStages state rowShape tail keyLambda setsExpr resLambda

                    | LinqStage.GroupPartitionSlice(keySelector, innerStages, resSelOpt, elementOpt, groups) ->
                        GroupStages.partitionSlice env processStages state rowShape tail keySelector innerStages resSelOpt elementOpt groups

                    // A join of the groups of another query: of the values of each group its stages read.
                    | LinqStage.Join _ when (GroupRows.tryInnerGroups stage tail).IsSome ->
                        match (GroupRows.tryInnerGroups stage tail).Value with
                        | Ok(stage, tail) -> processStages state rowShape (stage :: tail)
                        | Error reason ->
                            CompilationScope.Current.FallbackReason <- Some reason
                            processStages (fallback state) rowShape tail

                    | LinqStage.Join(methodInfo, innerExpr, outerKey, innerKey, resSelOpt) ->
                        JoinStages.join env processStages state rowShape tail methodInfo innerExpr outerKey innerKey resSelOpt

                    | LinqStage.GroupJoin(m, innerExpr, outerKey, innerKey, resSelOpt) ->
                        JoinStages.groupJoin env processStages state rowShape tail m innerExpr outerKey innerKey resSelOpt

                    | LinqStage.CrossJoin(innerExpr, resSelOpt) ->
                        JoinStages.crossJoin env processStages state rowShape tail innerExpr resSelOpt

                    | LinqStage.Lateral(sequence, keepsUnmatched, unmatched, resSelOpt) ->
                        JoinStages.lateral processStages state rowShape tail sequence keepsUnmatched unmatched resSelOpt

                    | LinqStage.JoinAsOf(_, inner, outerKey, innerKey, outerByOpt, innerByOpt, resSelOpt, tolerance, strategy) ->
                        JoinStages.joinAsOf env processStages state rowShape tail inner outerKey innerKey outerByOpt innerByOpt resSelOpt tolerance strategy

                    | LinqStage.SetOp(methodInfo, secondExpr, key1Opt, key2Opt) ->
                        SetStages.setOp env processStages state rowShape tail methodInfo secondExpr key1Opt key2Opt

                    | LinqStage.Union(secondExpr, keyLambdaOpt) ->
                        SetStages.union env processStages state rowShape tail secondExpr keyLambdaOpt

                    | LinqStage.Concat secondExpr ->
                        SetStages.concat env processStages state rowShape tail secondExpr

                    | LinqStage.Append elemExpr ->
                        SetStages.append env processStages state rowShape tail elemExpr

                    | LinqStage.Prepend elemExpr ->
                        SetStages.prepend env processStages state rowShape tail elemExpr

                    | LinqStage.Zip(secondExpr, resSelOpt) ->
                        JoinStages.zip env processStages state rowShape tail secondExpr resSelOpt

                    | LinqStage.Unpivot(colLam, resLambdaOpt) ->
                        SetStages.unpivot env processStages state rowShape tail colLam resLambdaOpt

                    | LinqStage.Explode(colLam, resSelOpt) ->
                        SetStages.explode env processStages state rowShape tail colLam resSelOpt

                    | LinqStage.OfType(sourceType, targetType) ->
                        let core (t: Type) = match Nullable.GetUnderlyingType t with null -> t | u -> u
                        if not ((core targetType).IsAssignableFrom(core sourceType) || (core sourceType).IsAssignableFrom(core targetType)) then
                            processStages { state with Plan = LogicalPlan.Filter(state.Plan, ScalarExpr.Literal(LiteralValue.Bool false)) } rowShape tail
                        elif not (ClrTypeHelper.AcceptsNull sourceType) then
                            processStages state rowShape tail
                        else
                            // A null is of no type.
                            let element = Expression.Parameter(sourceType, "x")
                            let isThere = Expression.NotEqual(element, Expression.Constant(null, sourceType))
                            match ExprTranslator.tryTranslateToScalar (StageContext.makeCtx rowShape sourceType element.Name state.Plan) isThere with
                            | Some isThere -> processStages { state with Plan = LogicalPlan.Filter(state.Plan, isThere) } rowShape tail
                            // Rows that do not tell whether they stand for a missing element.
                            | None when mayBeMissingBefore tail -> processStages (fallback state) rowShape tail
                            | None -> processStages state rowShape tail

                    | LinqStage.Cast _ -> processStages state rowShape tail

                    | LinqStage.DefaultIfEmpty(elementType, value) ->
                        SetStages.defaultIfEmpty env processStages state rowShape tail elementType value

                    | LinqStage.Shuffle ->
                        processStages { state with Plan = RowStages.shuffle state.Plan } rowShape tail

                    // Their elements are made while the rows are read: the plan ends here, and later steps run over them.
                    | LinqStage.Chunk _
                    | LinqStage.AggregateBy _ ->
                        if not tail.IsEmpty then
                            CompilationScope.Current.StepsOverGroups <- true
                            CompilationScope.Current.FallbackReason <-
                                Some $"The steps after '{LinqStageTraits.operatorName stage}' run over the elements it makes, which are .NET objects."
                        processStages (if tail.IsEmpty then state else fallback state) rowShape tail

        let finalState =
            if not isGrouping then
                processStages initState RowShape.Empty stages
            else
                match GroupSteps.split stages with
                | Some(grouped, []) -> processStages initState RowShape.Empty grouped
                | Some(grouped, steps) ->
                    // The rows of the groups that steps in the engine choose.
                    let before, grouping = List.take (grouped.Length - 1) grouped, List.last grouped
                    let rows = processStages initState RowShape.Empty before
                    let reason = CompilationScope.Current.FallbackReason
                    match GroupRows.tryChosenGroups processStages rows rows.RowShape grouping steps with
                    | Some chosen -> { chosen with RowShape = rows.RowShape }
                    | None ->
                        CompilationScope.Current.FallbackReason <- reason
                        let groups = processStages initState RowShape.Empty grouped
                        if groups.Residual = ClientResidual.None then
                            let scope = CompilationScope.Current
                            // In a scope of its own: the plan is thrown away, and its diagnostics with it.
                            let translates (stages: LinqStage list) =
                                use _scope = CompilationScope.Enter backend
                                (buildCompiledQuery root rootSchema false stages).Residual = ClientResidual.None
                            // The steps that the engine runs: the longest start of them that does.
                            let leading = steps |> List.takeWhile GroupRows.isStep
                            let inEngine =
                                seq { leading.Length .. -1 .. 1 }
                                |> Seq.tryFind (fun n -> (GroupRows.tryChosenGroups processStages rows rows.RowShape grouping (List.take n steps)).IsSome)
                                |> Option.defaultValue 0
                            let refusal = GroupSteps.tryRefuse translates grouped (List.skip inEngine steps)
                            scope.StepsOverGroups <- refusal.IsNone
                            scope.FallbackReason <- refusal |> Option.orElse (Some "The query's elements are groups: the steps after the grouping run over the materialized groups.")
                        fallback groups
                | None -> fallback (processStages initState RowShape.Empty stages)

        let needsLinqToObjects = stages |> List.exists LinqStageTraits.breaksRowStream

        let completed =
            match finalState.Residual with
            | ClientResidual.RowOps _ when needsLinqToObjects -> fallback finalState
            | _ -> finalState

        // Groups chosen in the engine: the plan's rows are those to group.
        let rowStages = if isGrouping then GroupSteps.split stages |> Option.map fst |> Option.defaultValue stages else stages
        { completed with
            Sources = sources.ToArray()
            RowsMayBeMissing = MissingRows.mayBeRows isGrouping completed.Residual rowStages }

    /// The presence marker of root rows that are an entity none of whose members tells it (a join's side that may be
    /// missing, projected whole: `(x, k) => k`), which a projection of the side keeps: named as `name` gives
    /// (RowPresence.Column, by which the rows are read; a fresh name of the query a plan is grafted into), or dropped
    /// where it gives None (a frame). Several (a side's own and a join's) make one, there where all are.
    let rootPresence (name: unit -> string option) (compiled: CompiledLogicalQuery) : CompiledLogicalQuery =
        if not compiled.RowShape.IsEmpty || compiled.Residual = ClientResidual.LinqToObjects then
            compiled
        else
            let columns = (SchemaInference.inferPlanSchema compiled.Plan).ColumnNames
            match columns |> List.filter ColumnResolver.isPresenceColumn with
            | [] -> compiled
            | markers ->
                let kept = name ()
                if kept.IsSome && markers = [ kept.Value ] then compiled else
                let presence =
                    match markers with
                    | [ only ] -> ScalarExpr.Column only
                    | _ ->
                        let all = markers |> List.map (fun c -> ScalarExpr.Unary(UnaryOp.IsNotNull, ScalarExpr.Column c)) |> List.reduce (fun a b -> ScalarExpr.Binary(BinaryOp.And, a, b))
                        ScalarExpr.Conditional(all, ScalarExpr.Literal(LiteralValue.Bool true), ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Boolean))
                let projected =
                    [ for c in columns do
                          if not (ColumnResolver.isPresenceColumn c) then c, ScalarExpr.Column c
                      match kept with
                      | Some name -> name, presence
                      | None -> () ]
                { compiled with Plan = LogicalPlan.Project(compiled.Plan, projected) }
