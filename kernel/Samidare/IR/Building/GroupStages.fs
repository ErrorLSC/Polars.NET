namespace Kaminari.Samidare.IR

open System
open System.Collections.Generic
open System.Linq.Expressions
open Kaminari.Samidare
open Kaminari.Samidare.IR.ProjectionExtraction
open Kaminari.Samidare.IR.GroupByPlanning
open Kaminari.Samidare.IR.GroupingSetsPlanning
open Kaminari.Samidare.IR.StageContext

/// Grouping stages: group-bys (plain, with selectors, rollup / cube / grouping sets), per-group slices, and the fold of the stages that follow a group-by into it.
/// Each handler compiles one stage onto the query state and continues with the remaining stages.
module internal GroupStages =

    /// Replaces the parameters of `from`'s type that no lambda inside the visited expression declares.
    type private FreeParameterReplacer(from: Type, replacement: ParameterExpression) =
        inherit ExpressionVisitor()
        let declared = HashSet<ParameterExpression>(HashIdentity.Reference)

        override this.VisitLambda<'D>(node: Expression<'D>) =
            for p in node.Parameters do declared.Add p |> ignore
            base.VisitLambda node

        override this.VisitParameter(node: ParameterExpression) =
            if node.Type = from && not (declared.Contains node) then replacement :> Expression else node

    /// The stages that follow a group-by with one parameter for the group. Each `where`, ordering and selection names the
    /// group in its own lambda (`.Where(g => ..).Select(x => ..)`; F# names the one of a `let` itself, `_arg3`), and the
    /// planner knows it by name: where the names differ, all take one that no query can hold.
    let private withOneGroupParameter (stages: LinqStage list) : LinqStage list =
        let lambdaOf =
            function
            | LinqStage.Filter l
            | LinqStage.Sort(l, _, _)
            | LinqStage.Project l when l.Parameters.Count = 1 -> Some l
            | _ -> None
        let withLambda stage l =
            match stage with
            | LinqStage.Filter _ -> LinqStage.Filter l
            | LinqStage.Sort(_, isDesc, nullsLast) -> LinqStage.Sort(l, isDesc, nullsLast)
            | LinqStage.Project _ -> LinqStage.Project l
            | other -> other
        // The stages over the groups themselves: up to the first selection, which may carry the group in its row.
        let rec overGroups acc =
            function
            | stage :: rest ->
                match lambdaOf stage with
                | Some l when isGroupingType l.Parameters.[0].Type ->
                    match stage with
                    | LinqStage.Project _ -> List.rev (l :: acc), rest
                    | _ -> overGroups (l :: acc) rest
                | _ -> List.rev acc, stage :: rest
            | [] -> List.rev acc, []
        match overGroups [] stages with
        | (first :: _ as lambdas), after when lambdas |> List.exists (fun l -> l.Parameters.[0].Name <> first.Parameters.[0].Name) ->
            let group = Expression.Parameter(first.Parameters.[0].Type, "<>group")
            let replaceIn (e: Expression) = FreeParameterReplacer(group.Type, group).Visit e
            let leading = List.map2 (fun stage (l: LambdaExpression) -> withLambda stage (Expression.Lambda(replaceIn l.Body, group))) (List.take lambdas.Length stages) lambdas
            // Values bound by `let` can be inlined into the later stages, with the group they read.
            let later =
                after
                |> List.map (fun stage ->
                    match lambdaOf stage with
                    | Some l -> withLambda stage (replaceIn l :?> LambdaExpression)
                    | None -> stage)
            leading @ later
        | _ -> stages

    /// A part of a group (`g.Where(..)`, not materialized): no column can hold it, so it is inlined where it is read.
    let private isGroupPart (e: Expression) =
        e.Type.IsGenericType
        && (let definition = e.Type.GetGenericTypeDefinition()
            definition = typedefof<IEnumerable<_>> || definition = typedefof<System.Linq.IOrderedEnumerable<_>>)

    /// Whether a stage reads the group a row carries (`row.Item1`) for more than its key or to pass it on in its own row.
    let private readsGroupOfRow (groupType: Type) (stages: LinqStage list) =
        let mutable found = false
        let isRowsGroup (e: Expression) =
            match ExpressionPatterns.unwrap e with
            | MemberAccess(_, m) as member' -> member'.Type = groupType && isTupleOrAnonType m.DeclaringType
            | _ -> false
        let visitor =
            { new ExpressionVisitor() with
                override this.VisitMember(node) =
                    if isRowsGroup node then
                        found <- true
                        node :> Expression
                    elif node.Member.Name = "Key" && isRowsGroup node.Expression then
                        node :> Expression
                    else
                        base.VisitMember node
                override this.VisitNew(node) =
                    if isTupleOrAnonType node.Type then
                        for argument in node.Arguments do
                            if not (isRowsGroup argument) then this.Visit argument |> ignore
                        node :> Expression
                    else
                        base.VisitNew node }
        for stage in stages do
            match stage with
            | LinqStage.Filter l
            | LinqStage.Sort(l, _, _)
            | LinqStage.Project l -> visitor.Visit l |> ignore
            | _ -> ()
        found

    /// The values a `let` row holds, those of nested rows (F# nests the members after the seventh) included.
    let rec private rowValues (e: Expression) : Expression list =
        match e with
        | :? NewExpression as row when isTupleOrAnonType row.Type -> row.Arguments |> Seq.toList |> List.collect rowValues
        | value -> [ value ]

    /// Folds the stages that follow a group-by (having filters, orderings, transparent lets) into the grouped plan,
    /// up to the projection that reads the groups.
    let rec slurp
        (env: StageEnv)
        (continueWith: StageContinuation)
        (state: CompiledLogicalQuery)
        (s: LinqStage list)
        (ctx: GroupFoldContext)
        (letBindings: Map<string, Expression>)
        (rowShape: RowShape)
        : CompiledLogicalQuery =
        let substituteLet (expr: Expression) =
            if letBindings.IsEmpty then expr
            else
                { new ExpressionVisitor() with
                    override self.VisitMember(node: MemberExpression) =
                        let visitedInner = self.Visit(node.Expression)
                        let memberOfRow =
                            match visitedInner with
                            | :? NewExpression as row when isTupleOrAnonType row.Type ->
                                tryExtractMemberBindings row |> Option.bind (List.tryFind (fun (name, _) -> name = node.Member.Name))
                            | _ -> None
                        let rec isTransparentTarget (e: Expression) =
                            match ExpressionPatterns.unwrap e with
                            | :? ParameterExpression as p ->
                                isTupleOrAnonType p.Type || (not (isNull p.Name) && p.Name.Contains "TransparentIdentifier")
                            | MemberAccess(_, m) when isNavigationMember m || isTupleOrAnonType m.DeclaringType ->
                                true
                            | MemberAccess(target, _) ->
                                isTransparentTarget target
                            | _ -> false
                        if memberOfRow.IsSome then
                            snd memberOfRow.Value
                        elif isTransparentTarget visitedInner then
                            match letBindings.TryFind node.Member.Name with
                            | Some boundExpr -> boundExpr
                            | None -> node.Update(visitedInner) :> Expression
                        else
                            node.Update(visitedInner) :> Expression
                }.Visit(expr)

        match s with
        | LinqStage.Filter pred :: next ->
            let newBody = substituteLet pred.Body
            let newPred = Expression.Lambda(newBody, pred.Parameters)
            slurp env continueWith state next { ctx with HavingPreds = ctx.HavingPreds @ [ newPred ] } letBindings rowShape
        | LinqStage.Sort(sortLambda, isDesc, nullsLast) :: next ->
            let newBody = substituteLet sortLambda.Body
            let newSort = Expression.Lambda(newBody, sortLambda.Parameters)
            slurp env continueWith state next { ctx with SortStages = ctx.SortStages @ [ (newSort, isDesc, nullsLast) ] } letBindings rowShape
        | LinqStage.Project projLambda :: next ->
            let param = projLambda.Parameters.[0]
            let isTransparentGroupLet =
                // The row of an F# selection becomes columns, where a group it carries (a `let`) leaves its key. A part of
                // the group has no column, and a group the next stages aggregate again is needed whole.
                let isFSharpRowOfColumns =
                    not (isNull projLambda.Body.Type.FullName)
                    && projLambda.Body.Type.FullName.StartsWith "Microsoft.FSharp."
                    && not (rowValues projLambda.Body |> List.exists (fun value -> isGroupPart value || (isGroupingType value.Type && readsGroupOfRow value.Type next)))
                if isFSharpRowOfColumns then
                    None
                else
                    match tryExtractMemberBindings projLambda.Body with
                    | Some bindings when not next.IsEmpty ->
                        let hasGroupingNav =
                            bindings
                            |> List.exists (fun (propName, expr) ->
                                if propName.Contains "TransparentIdentifier" then
                                    true
                                else
                                    match ExpressionPatterns.unwrap expr with
                                    | :? ParameterExpression as p when
                                        (isGroupingType p.Type)
                                        || isTupleOrAnonType p.Type
                                        || (not (isNull p.Name) && p.Name.Contains "TransparentIdentifier") ->
                                        true
                                    | MemberAccess(_, m) when isNavigationMember m ->
                                        true
                                    | _ -> false)
                        if hasGroupingNav then
                            Some bindings
                        else
                            None
                    | _ -> None

            match isTransparentGroupLet with
            | Some bindings ->
                let gParamOpt =
                    bindings
                    |> List.tryPick (fun (name, expr) ->
                        match ExpressionPatterns.unwrap expr with
                        | :? ParameterExpression as p when p.Name = param.Name && isGroupingType p.Type ->
                            Some(name, p :> Expression)
                        | _ -> None)
                let updatedBindings =
                    bindings
                    |> List.fold (fun m (name, expr) ->
                        let subExpr = substituteLet expr
                        let normalizedExpr =
                            match gParamOpt with
                            | Some(_, gParamExpr) ->
                                { new ExpressionVisitor() with
                                    override _.VisitParameter(p: ParameterExpression) =
                                        if p.Name = param.Name then gParamExpr
                                        else base.VisitParameter p
                                }.Visit(subExpr)
                            | None -> subExpr
                        match ExpressionPatterns.unwrap normalizedExpr with
                        | :? ParameterExpression as p when p.Name = param.Name && isTupleOrAnonType p.Type ->
                            m
                        | _ ->
                            Map.add name normalizedExpr m) letBindings
                let ctx =
                    if ctx.HavingPreds.IsEmpty then
                        { ctx with PreFilterLets = updatedBindings |> Map.toList |> List.collect (fun (_, value) -> value :: rowValues value) }
                    else
                        ctx
                slurp env continueWith state next ctx updatedBindings rowShape
            | None ->
                let finalProjBody = substituteLet projLambda.Body
                let isKeyArg (e: Expression) =
                    match ExpressionPatterns.unwrap e with
                    | MemberAccess(p, m) when
                        not (isNull p) && (p.NodeType = ExpressionType.Parameter || isNavigationMember (match p with :? MemberExpression as me -> me.Member | _ -> null)) && m.Name = "Key"
                        ->
                        true
                    // A bare projection parameter bound as a member value stands for the key: F# `let` after
                    // groupBy carries the grouping as Item1 and only reads Item1.Key afterwards.
                    | :? ParameterExpression as p when p.Name = projLambda.Parameters.[0].Name ->
                        true
                    | _ -> false

                let gParamName =
                    match letBindings |> Map.tryPick (fun _ v -> match ExpressionPatterns.unwrap v with :? ParameterExpression as p when isGroupingType p.Type -> Some p.Name | _ -> None) with
                    | Some name -> name
                    | None -> projLambda.Parameters.[0].Name

                match buildUnifiedGroupByPlan state.Plan ctx finalProjBody gParamName isKeyArg rowShape with
                | Some nextPlan ->
                    continueWith { state with Plan = nextPlan } RowShape.Empty next
                | None ->
                    continueWith (fallback state) rowShape next
        | [] ->
            if env.IsGrouping then
                // The rows are the grouped elements, materialized as the key selector's input type; the
                // residual having predicates run over the groups.
                let grouped = { state with RowShape = rowShape }
                ctx.HavingPreds |> List.fold (fun acc havingPred -> clientFilter RowShape.Empty havingPred acc) grouped
            else
                (fallback state)
        | otherHead :: otherTail ->
            match otherHead with
            | LinqStage.Lateral _ ->
                // The stage parser turns the groups into rows of their keys and aggregates where the lambdas read no more.
                CompilationScope.Current.FallbackReason <-
                    Some "A SelectMany from groups to another query reads the group itself (its elements, the whole group kept for a later step, or more than 7 of its values). Select what is needed first: .Select(g => new { g.Key, Count = g.Count() }), in query syntax 'select new { g.Key, Count = g.Count() } into g'."
            | _ -> ()
            continueWith (fallback state) rowShape (otherHead :: otherTail)

    /// CountBy: a group-by with a row count per key.
    let countBy (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (lam: LambdaExpression) : CompiledLogicalQuery =
        let makeCtx = StageContext.makeCtx rowShape
        let p = lam.Parameters.[0]
        let ctx = makeCtx p.Type p.Name state.Plan
        match ExprTranslator.tryTranslateToScalar ctx lam.Body with
        | Some keyExpr ->
            let groupPlan = LogicalPlan.GroupBy(state.Plan, [ keyExpr ], [ ("Value", ScalarExpr.Aggregation(AggKind.Len, None, false)) ], None, true)
            let keyCol = match keyExpr with ScalarExpr.Column c -> c | _ -> "Key"
            let projs = [ ("Key", ScalarExpr.Column keyCol); ("Value", ScalarExpr.Column "Value") ]
            continueWith { state with Plan = LogicalPlan.Project(groupPlan, projs) } RowShape.Empty tail
        | None ->
            continueWith (fallback state) rowShape tail

    /// GroupBy(key): the start of a grouped pipeline.
    let groupByKey (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (keyLambda: LambdaExpression) : CompiledLogicalQuery =
        if env.IsGrouping then
            continueWith state rowShape tail
        else
            slurp env continueWith state (withOneGroupParameter tail) { KeyLambda = keyLambda; ElemLambdaOpt = None; HavingPreds = []; SortStages = []; PreFilterLets = [] } Map.empty rowShape

    /// GroupBy(key, resultSelector).
    let groupByWithResult (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (keyLam: LambdaExpression) (resLam: LambdaExpression) : CompiledLogicalQuery =
        let makeCtx = StageContext.makeCtx rowShape
        if resLam.Parameters.Count < 2 then
            if env.IsGrouping then
                continueWith state rowShape tail
            else
                slurp env continueWith state (withOneGroupParameter tail) { KeyLambda = keyLam; ElemLambdaOpt = Some resLam; HavingPreds = []; SortStages = []; PreFilterLets = [] } Map.empty rowShape
        else
            let keyP = keyLam.Parameters.[0]
            let keyCtx = makeCtx keyP.Type keyP.Name state.Plan
            let keyExprs = tryExtractKeyScalars keyCtx keyLam |> Option.defaultValue [ ScalarExpr.Column "Key" ]
            match tryExtractGroupByResult state.Plan keyExprs resLam with
            | Some plan -> continueWith { state with Plan = plan } RowShape.Empty tail
            | None ->
                let resKeyParamName = if resLam.Parameters.Count >= 1 then resLam.Parameters.[0].Name else keyP.Name
                let isKeyArg (e: Expression) =
                    match ExpressionPatterns.unwrap e with
                    | :? ParameterExpression as p when p.Name = resKeyParamName || p.Name = keyP.Name -> true
                    | MemberAccess(:? ParameterExpression as p, _) when p.Name = resKeyParamName || p.Name = keyP.Name -> true
                    | _ -> false
                let ctx: GroupFoldContext = { KeyLambda = keyLam; ElemLambdaOpt = None; HavingPreds = []; SortStages = []; PreFilterLets = [] }
                let groupParamName = if resLam.Parameters.Count >= 2 then resLam.Parameters.[1].Name else resLam.Parameters.[0].Name
                match buildUnifiedGroupByPlan state.Plan ctx resLam.Body groupParamName isKeyArg rowShape with
                | Some nextPlan ->
                    continueWith { state with Plan = nextPlan } RowShape.Empty tail
                | None ->
                    continueWith (fallback state) rowShape tail

    /// GroupBy(key, elementSelector, resultSelector): always planned whole, since the result selector alone
    /// (tryExtractGroupByResult) would read the source's columns for the element's members.
    let groupByWithElementAndResult (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (keyLam: LambdaExpression) (elemLam: LambdaExpression) (resLam: LambdaExpression) : CompiledLogicalQuery =
        let keyP = keyLam.Parameters.[0]
        let resKeyParamName = if resLam.Parameters.Count >= 1 then resLam.Parameters.[0].Name else keyP.Name
        let isKeyArg (e: Expression) =
            match ExpressionPatterns.unwrap e with
            | :? ParameterExpression as p when p.Name = resKeyParamName || p.Name = keyP.Name -> true
            | MemberAccess(:? ParameterExpression as p, _) when p.Name = resKeyParamName || p.Name = keyP.Name -> true
            | _ -> false
        let ctx: GroupFoldContext = { KeyLambda = keyLam; ElemLambdaOpt = Some elemLam; HavingPreds = []; SortStages = []; PreFilterLets = [] }
        let groupParamName = if resLam.Parameters.Count >= 2 then resLam.Parameters.[1].Name else resLam.Parameters.[0].Name
        match buildUnifiedGroupByPlan state.Plan ctx resLam.Body groupParamName isKeyArg rowShape with
        | Some nextPlan ->
            continueWith { state with Plan = nextPlan } RowShape.Empty tail
        | None ->
            continueWith (fallback state) rowShape tail

    /// GroupBy ... Rollup.
    let rollup (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (keyLambda: LambdaExpression) (resLambda: LambdaExpression) : CompiledLogicalQuery =
        match buildUnifiedGroupingSetsPlan state.Plan GroupingKind.Rollup keyLambda resLambda rowShape with
        | Some nextPlan ->
            continueWith { state with Plan = nextPlan } RowShape.Empty tail
        | None ->
            continueWith (fallback state) rowShape tail

    /// GroupBy ... Cube.
    let cube (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (keyLambda: LambdaExpression) (resLambda: LambdaExpression) : CompiledLogicalQuery =
        match buildUnifiedGroupingSetsPlan state.Plan GroupingKind.Cube keyLambda resLambda rowShape with
        | Some nextPlan ->
            continueWith { state with Plan = nextPlan } RowShape.Empty tail
        | None ->
            continueWith (fallback state) rowShape tail

    /// GroupBy ... GroupingSets.
    let groupingSets (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (keyLambda: LambdaExpression) (setsExpr: Expression) (resLambda: LambdaExpression) : CompiledLogicalQuery =
        match buildUnifiedGroupingSetsPlan state.Plan (GroupingKind.GroupingSets setsExpr) keyLambda resLambda rowShape with
        | Some nextPlan ->
            continueWith { state with Plan = nextPlan } RowShape.Empty tail
        | None ->
            continueWith (fallback state) rowShape tail

    /// A per-group slice (Take / Skip / ordering inside each group).
    let partitionSlice (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (keySelector: LambdaExpression) (innerStages: LinqStage list) (resSelOpt: LambdaExpression option) : CompiledLogicalQuery =
        match buildGroupPartitionSlicePlan state.Plan keySelector innerStages resSelOpt with
        | Some nextPlan ->
            continueWith { state with Plan = nextPlan } RowShape.Empty tail
        | None ->
            continueWith (fallback state) rowShape tail
