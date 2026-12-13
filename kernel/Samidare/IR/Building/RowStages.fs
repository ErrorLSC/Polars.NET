namespace Kaminari.Samidare.IR

open System
open System.Linq.Expressions
open Kaminari.Samidare
open Kaminari.Samidare.IR.TransparentScopes
open Kaminari.Samidare.IR.ProjectionExtraction
open Kaminari.Samidare.IR.StageContext

/// Row-level stages: filters, projections, ordering and distinct-by.
/// Each handler compiles one stage onto the query state and continues with the remaining stages.
module internal RowStages =

    /// Filter: a native predicate, a decorrelated subquery predicate, or a client predicate.
    let filter (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (lam: LambdaExpression) : CompiledLogicalQuery =
        let makeCtx = StageContext.makeCtx rowShape
        let irPlan =
            let p = lam.Parameters.[0]
            tryWithSubqueries
                lam.Body
                (fun () -> ExprTranslator.tryTranslateToScalar (makeCtx p.Type p.Name state.Plan) lam.Body)
                (fun pred -> LogicalPlan.Filter(state.Plan, pred))
        match irPlan with
        | Some plan -> continueWith { state with Plan = plan } rowShape tail
        | None ->
        let p = lam.Parameters.[0]
        let ctx = makeCtx p.Type p.Name state.Plan
        match ExprTranslator.tryTranslateToScalar ctx lam.Body with
        | Some pred ->
            continueWith { state with Plan = LogicalPlan.Filter(state.Plan, pred) } rowShape tail
        | None ->
            if isUnmaterializableClientRow p.Type then
                continueWith (fallback state) rowShape tail
            else
                continueWith (clientFilter rowShape lam state) rowShape tail

    /// TakeWhile / SkipWhile: a cumulative predicate over the rows in order.
    let takeSkipWhile (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (sStage: LinqStage) (lam: LambdaExpression) : CompiledLogicalQuery =
        let makeCtx = StageContext.makeCtx rowShape
        let isSkip = match sStage with LinqStage.SkipWhile _ -> true | _ -> false
        let p = lam.Parameters.[0]
        let ctx = makeCtx p.Type p.Name state.Plan
        match ExprTranslator.tryTranslateToScalar ctx lam.Body with
        | Some boolExpr ->
            let mask =
                if isSkip then
                    ScalarExpr.Function(ScalarFunction.CumMax, [ ScalarExpr.Unary(UnaryOp.Not, boolExpr) ], LogicalTypes.Boolean)
                else
                    ScalarExpr.Function(ScalarFunction.CumMin, [ boolExpr ], LogicalTypes.Boolean)
            continueWith { state with Plan = LogicalPlan.Filter(state.Plan, mask) } rowShape tail
        | None ->
            continueWith (clientFilter rowShape lam state) rowShape tail

    /// Select: a native projection, an entity reshaping, or a client projection.
    let project (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (lam: LambdaExpression) : CompiledLogicalQuery =
        let makeCtx = StageContext.makeCtx rowShape
        match ExpressionPatterns.unwrap lam.Body with
        | :? ParameterExpression as p when p.Name = lam.Parameters.[0].Name ->
            continueWith state rowShape tail
        | _ ->
            let p = lam.Parameters.[0]
            let ctx = makeCtx p.Type p.Name state.Plan
            // A projection that keeps the row's entities (a `let`, or F#'s re-wrapping of its
            // tuple rows) leaves their columns in place: it appends the computed members and
            // moves the entities to their new paths in the row. Tried first: as a projection of its members alone, the
            // row would lose the columns of its entities.
            let transparentRowOpt =
                match tryExtractMemberBindings lam.Body with
                | Some bindings when EntityPacking.isTransparentRowType lam.ReturnType ->
                    let rowCols = (SchemaInference.inferPlanSchema state.Plan).ColumnNames
                    let named = registerLetScopes rowShape state.Plan lam
                    let sides = [ p.Name, EntityPacking.rowSideOf rowShape rowCols ]
                    // A member naming several values at once (`let key = new { x.A, B = x.B + 1 }`) is an entity of the row as
                    // well: its members are the columns they read, or computed columns under names of their own.
                    let composites, bindings = bindings |> List.partition (fun (_, e) -> EntityPacking.isCompositeValue e)
                    let compositeMembers =
                        composites
                        |> List.collect (fun (name, e) ->
                            tryExtractMemberBindings (ExpressionPatterns.unwrap e)
                            |> Option.defaultValue []
                            |> List.map (fun (memberName, value) ->
                                match ColumnResolver.tryResolveColumnNameWithContext ctx value with
                                | Some column when List.contains column rowCols -> name, memberName, column, None
                                | _ -> name, memberName, CompilationScope.Current.FreshName memberName, Some value))
                    let addComposites (shape: RowShape) =
                        compositeMembers
                        |> List.groupBy (fun (name, _, _, _) -> name)
                        |> List.fold (fun (shape: RowShape) (name, members) ->
                            shape.AddComposite([ name ], members |> List.map (fun (_, memberName, column, _) -> memberName, column))) shape
                    let ownBindings = bindings |> List.filter (fun (_, e) -> not (EntityPacking.holdsEntities e))
                    let computedBindings =
                        ownBindings @ (compositeMembers |> List.choose (fun (_, _, column, value) -> value |> Option.map (fun v -> column, v)))
                    // A computed member replacing an existing column would change the entity
                    // that column belongs to.
                    let shadowsColumn = computedBindings |> List.exists (fun (name, _) -> List.contains name rowCols)

                    if ownBindings.Length = bindings.Length || shadowsColumn then
                        None
                    else
                        match EntityPacking.tryReshapeRow named sides bindings with
                        | Some reshaped ->
                            let translate () =
                                let translated =
                                    computedBindings
                                    |> List.choose (fun (name, expr) ->
                                        ExprTranslator.tryTranslateToScalar ctx expr |> Option.map (fun s -> name, s))
                                if translated.Length = computedBindings.Length then Some translated else None
                            let shape =
                                // Each value is a column under its member's name.
                                ownBindings
                                |> List.fold (fun (shape: RowShape) (name, _) -> shape.Add(RowScope.Path [], name, name)) (addComposites reshaped)
                            // The columns of an entity the row no longer holds go: a Distinct would tell rows apart by them.
                            let held = shape.PathEntries |> List.map snd |> Set.ofList
                            let append (columns: (string * ScalarExpr) list) =
                                let plan = if columns.IsEmpty then state.Plan else LogicalPlan.WithColumns(state.Plan, columns)
                                if rowCols |> List.forall held.Contains then
                                    plan
                                else
                                    let kept = (rowCols |> List.filter held.Contains) @ (columns |> List.map fst)
                                    LogicalPlan.Project(plan, kept |> List.map (fun c -> c, ScalarExpr.Column c))
                            tryWithSubqueries lam.Body translate append
                            |> Option.orElseWith (fun () -> translate () |> Option.map append)
                            |> Option.map (fun plan -> plan, shape)
                        | None -> None
                | _ -> None

            match transparentRowOpt with
            | Some(plan, reshaped) -> continueWith { state with Plan = plan } reshaped tail
            | None ->
            let irPlan =
                tryWithSubqueries lam.Body (fun () -> extractProjections ctx state.Plan lam.Body) (fun projs -> LogicalPlan.Project(state.Plan, projs))
            match irPlan with
            | Some plan -> continueWith { state with Plan = plan } RowShape.Empty tail
            | None ->
                match extractProjections ctx state.Plan lam.Body with
                | Some projs ->
                    continueWith { state with Plan = LogicalPlan.Project(state.Plan, projs) } RowShape.Empty tail
                | None ->
                    continueWith (clientMap rowShape lam state) RowShape.Empty tail

    /// OrderBy / ThenBy over a key selector (ignored while the rows are groups).
    let sort (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (lam: LambdaExpression) (isDesc: bool) (nullsLast: bool) : CompiledLogicalQuery =
        let makeCtx = StageContext.makeCtx rowShape
        if env.IsGrouping then
            continueWith state rowShape tail
        else
            let p = lam.Parameters.[0]
            let ctx = makeCtx p.Type p.Name state.Plan
            match ExprTranslator.tryTranslateToScalar ctx lam.Body with
            | Some s ->
                // An enum key sorts by its underlying values (a column of its names does not).
                let s =
                    match ScalarExprOps.tryEnumMapping lam.Body.Type with
                    | Some mapping -> ScalarExpr.EnumConvert(EnumConversion.Ordered, s, mapping)
                    | None -> s
                // A floating key sorts NaN as .NET does (see NaNSemantics.sortOrders).
                let newOrders =
                    NaNSemantics.sortOrders lam.Body.Type { SortOrder.Expr = s; Descending = isDesc; NullsLast = nullsLast }
                let newPlan =
                    match state.Plan with
                    | LogicalPlan.Sort(input, prevOrders) ->
                        LogicalPlan.Sort(input, prevOrders @ newOrders)
                    | _ ->
                        LogicalPlan.Sort(state.Plan, newOrders)
                continueWith { state with Plan = newPlan } rowShape tail
            | None ->
                continueWith (fallback state) rowShape tail

    /// Order() / OrderDescending(): sorts by the first column.
    let sortDefault (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (isDesc: bool) (nullsLast: bool) : CompiledLogicalQuery =
        let cols = (SchemaInference.inferPlanSchema state.Plan).ColumnNames
        let targetCol = if cols.Length > 0 then cols.[0] else ""
        let newOrder = { SortOrder.Expr = ScalarExpr.Column targetCol; Descending = isDesc; NullsLast = nullsLast }
        let newPlan =
            match state.Plan with
            | LogicalPlan.Sort(input, prevOrders) ->
                LogicalPlan.Sort(input, prevOrders @ [ newOrder ])
            | _ ->
                LogicalPlan.Sort(state.Plan, [ newOrder ])
        continueWith { state with Plan = newPlan } rowShape tail

    /// DistinctBy over plain columns.
    let distinctBy (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (lam: LambdaExpression) : CompiledLogicalQuery =
        match PipelineStageParser.extractDistinctColumns lam with
        | Some cols ->
            continueWith { state with Plan = LogicalPlan.Distinct(state.Plan, Some (Array.toList cols), DistinctKeep.First, true) } rowShape tail
        | None ->
            continueWith (fallback state) rowShape tail
