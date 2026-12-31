namespace Kaminari.Samidare.IR

open System
open System.Collections.Generic
open System.Linq.Expressions
open Kaminari.Samidare.Config
open Kaminari.Samidare
open Kaminari.Samidare.IR.ProjectionExtraction
open Kaminari.Samidare.IR.GroupByPlanning
open Kaminari.Samidare.IR.GroupingSetsPlanning
open Kaminari.Samidare.IR.StageContext
open Kaminari.Sazanami.Marshalling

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
            | LinqStage.Sort(l, _, _, _)
            | LinqStage.Project l when l.Parameters.Count = 1 -> Some l
            | _ -> None
        let withLambda stage l =
            match stage with
            | LinqStage.Filter _ -> LinqStage.Filter l
            | LinqStage.Sort(_, isDesc, nullsLast, breaksTies) -> LinqStage.Sort(l, isDesc, nullsLast, breaksTies)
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
            | LinqStage.Sort(l, _, _, _)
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
        | LinqStage.Sort(sortLambda, isDesc, nullsLast, breaksTies) :: next ->
            let newBody = substituteLet sortLambda.Body
            let newSort = Expression.Lambda(newBody, sortLambda.Parameters)
            let key = newSort, isDesc, nullsLast
            let sorted =
                if breaksTies then { ctx with SortStages = ctx.SortStages @ [ key ] }
                else { ctx with SortStages = [ key ]; EarlierSorts = ctx.SortStages @ ctx.EarlierSorts }
            slurp env continueWith state next sorted letBindings rowShape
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
                let gParamName =
                    match letBindings |> Map.tryPick (fun _ v -> match ExpressionPatterns.unwrap v with :? ParameterExpression as p when isGroupingType p.Type -> Some p.Name | _ -> None) with
                    | Some name -> name
                    | None -> projLambda.Parameters.[0].Name

                // The row of a query around this one has members too, a Key among them.
                let rec isOfThisRow (e: Expression) =
                    match ExpressionPatterns.unwrap e with
                    | :? ParameterExpression as p -> p.Name = gParamName || p.Name = projLambda.Parameters.[0].Name
                    | MemberAccess(inner, _) when not (isNull inner) -> isOfThisRow inner
                    | _ -> false
                let isKeyArg (e: Expression) =
                    match ExpressionPatterns.unwrap e with
                    | MemberAccess(p, m) when
                        not (isNull p) && isOfThisRow p && (p.NodeType = ExpressionType.Parameter || isNavigationMember (match p with :? MemberExpression as me -> me.Member | _ -> null)) && m.Name = "Key"
                        ->
                        true
                    // A bare projection parameter bound as a member value stands for the key: F# `let` after
                    // groupBy carries the grouping as Item1 and only reads Item1.Key afterwards.
                    | :? ParameterExpression as p when p.Name = projLambda.Parameters.[0].Name ->
                        true
                    | _ -> false

                // A group as a value of the result: the planner would read its key for it.
                let holdsGroup = next.IsEmpty && rowValues finalProjBody |> List.exists (fun value -> isGroupingType value.Type)
                if holdsGroup then
                    CompilationScope.Current.FallbackReason <-
                        Some "The result holds a whole group, which no column can. Select its elements, .Select(g => new { g.Key, Rows = g.ToList() }), or the groups alone."
                    fallback state
                elif GroupRows.isElementOfGroup finalProjBody then
                    match buildUnifiedGroupByPlan true state.Plan ctx (GroupRows.rowOfElement finalProjBody) gParamName isKeyArg rowShape with
                    | Some plan -> GroupRows.overElements continueWith { state with Plan = plan } finalProjBody next
                    | None -> continueWith (fallback state) rowShape next
                else
                    match buildUnifiedGroupByPlan true state.Plan ctx finalProjBody gParamName isKeyArg rowShape with
                    | Some nextPlan -> continueWith { state with Plan = nextPlan } RowShape.Empty next
                    | None -> continueWith (fallback state) rowShape next
        // The groups themselves, after steps over them.
        | [] -> fallback state
        | otherHead :: otherTail ->
            match otherHead with
            | LinqStage.Lateral _ ->
                // The stage parser turns the groups into rows of their keys and aggregates where the lambdas read no more.
                CompilationScope.Current.FallbackReason <-
                    Some "A SelectMany from groups to another query reads the group itself (its elements, the whole group in the result, or more than 7 of its values). Select what is needed first: .Select(g => new { g.Key, Count = g.Count() }), in query syntax 'select new { g.Key, Count = g.Count() } into g'."
            | _ -> ()
            continueWith (fallback state) rowShape (otherHead :: otherTail)

    /// The stages after a grouping folded into it, or, where a condition or an order does not translate so (a method of the
    /// user's own), run over a row for each group.
    let private foldOrRows (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (key: LambdaExpression) (element: LambdaExpression option) : CompiledLogicalQuery =
        let scope = CompilationScope.Current
        let isTranslated (query: CompiledLogicalQuery) = query.Residual <> ClientResidual.LinqToObjects
        // The first of the attempts that translates, else the first one, refused for its own reason.
        let rec firstOf (attempts: (unit -> CompiledLogicalQuery) list) =
            let attempt = attempts.Head ()
            if isTranslated attempt || attempts.Tail.IsEmpty then
                attempt
            else
                let reason = scope.FallbackReason
                scope.FallbackReason <- None
                let next = firstOf attempts.Tail
                if isTranslated next then
                    next
                else
                    scope.FallbackReason <- reason |> Option.orElse scope.FallbackReason
                    attempt
        let rows () = GroupRows.compile continueWith state rowShape key element tail
        let fold () = slurp env continueWith state (withOneGroupParameter tail) { KeyLambda = key; ElemLambdaOpt = element; HavingPreds = []; SortStages = []; EarlierSorts = []; PreFilterLets = [] } Map.empty rowShape
        let forms = if GroupRows.isNeeded tail then [ rows ] elif GroupRows.buildsObjects tail then [ rows; fold ] elif GroupRows.isPossible tail || GroupRows.carries tail then [ fold; rows ] else [ fold ]
        // What the engine has no expression for, a callback computes of the group's elements.
        let withCallbacks (form: unit -> CompiledLogicalQuery) () =
            scope.WholeGroupCallbacks <- true
            try form () finally scope.WholeGroupCallbacks <- false
        let compiled = firstOf (if scope.WholeGroupCallbacks || SamidareConfig.DisallowUdfPushdown then forms else forms @ List.map withCallbacks forms)
        if not (scope.Backend.CallsBack || isTranslated compiled) then
            GroupRows.whyNotCalled tail |> Option.iter (fun reason -> scope.FallbackReason <- Some reason)
        compiled

    /// GroupBy(key): the start of a grouped pipeline.
    let groupByKey (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (keyLambda: LambdaExpression) : CompiledLogicalQuery =
        if env.IsGrouping && tail.IsEmpty then
            continueWith state rowShape tail
        else
            foldOrRows env continueWith state rowShape tail keyLambda None

    /// A result selector over the key and the rows of a group (`(k, g) => g.First()`) as a selection over the group.
    let private overGroup (key: LambdaExpression) (element: Type) (result: LambdaExpression) : LambdaExpression =
        let group = Expression.Parameter(typedefof<System.Linq.IGrouping<_, _>>.MakeGenericType(key.ReturnType, element), "g")
        Expression.Lambda(inlineRows [ Expression.Property(group, "Key"); group ] result, group)

    /// GroupBy(key, elementSelector), or GroupBy(key, resultSelector): the selection over the groups.
    let groupByWithResult (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (keyLam: LambdaExpression) (resLam: LambdaExpression) : CompiledLogicalQuery =
        if resLam.Parameters.Count >= 2 then
            groupByKey env continueWith state rowShape (LinqStage.Project(overGroup keyLam keyLam.Parameters.[0].Type resLam) :: tail) keyLam
        elif env.IsGrouping && tail.IsEmpty then
            continueWith state rowShape tail
        else
            foldOrRows env continueWith state rowShape tail keyLam (Some resLam)

    /// GroupBy(key, elementSelector, resultSelector).
    let groupByWithElementAndResult (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (keyLam: LambdaExpression) (elemLam: LambdaExpression) (resLam: LambdaExpression) : CompiledLogicalQuery =
        foldOrRows env continueWith state rowShape (LinqStage.Project(overGroup keyLam elemLam.ReturnType resLam) :: tail) keyLam (Some elemLam)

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

    /// The rows of each group after the operators of a SelectMany over it (`groups.SelectMany(g => g.OrderBy(..).Take(3))`):
    /// group after group in the order of the groups, those of one in the order the operators leave them, with the columns of
    /// `plan`. Also the last selection of the operators (`g.Select(x => x.V)`), left to the caller. None when an operator
    /// does not translate.
    let private tryRowsOfGroups (plan: LogicalPlan) (rowShape: RowShape) (keySelector: LambdaExpression) (operators: LinqStage list) : (LogicalPlan * LambdaExpression option) option =
        let columns = (SchemaInference.inferPlanSchema plan).ColumnNames
        let contextOf (l: LambdaExpression) = StageContext.makeCtx rowShape l.Parameters.[0].Type l.Parameters.[0].Name plan
        let row, group = CompilationScope.Current.FreshName "row", CompilationScope.Current.FreshName "group"
        let ascending column = { SortOrder.Expr = ScalarExpr.Column column; Descending = false; NullsLast = false }
        let ofGroup (value: ScalarExpr) (orders: SortOrder list) =
            ScalarExpr.Cast(ScalarExpr.Window(value, [ ScalarExpr.Column group ], orders, WindowFrame.Partition), LogicalTypes.Int64, false)
        let count = ofGroup (ScalarExpr.Aggregation(AggKind.Len, None, false)) []
        // `run` are the keys of the last OrderBy and its ThenBys, `ties` the order of the rows before it; `placed`, the column
        // of the rows' places in their group in that order, when a Take or Skip computed them (a filter keeps them in order).
        let rec apply (plan: LogicalPlan) (run: SortOrder list) (ties: SortOrder list) (placed: string option) (selection: LambdaExpression option) (operators: LinqStage list) =
            // The row's place in its group, from 1. The row number, the last key, counts down under a descending one: a window
            // by keys of one direction is several times faster than one by mixed directions.
            let place () =
                let orders =
                    match run with
                    | { Descending = true; NullsLast = true } :: _ ->
                        let down = ScalarExpr.Unary(UnaryOp.Negate, ScalarExpr.Cast(ScalarExpr.Column row, LogicalTypes.Int64, false))
                        run @ List.take (ties.Length - 1) ties @ [ { Expr = down; Descending = true; NullsLast = true } ]
                    | _ -> run @ ties
                ofGroup (ScalarExpr.Function(ScalarFunction.CumCount, [ ScalarExpr.Column row; ScalarExpr.Literal(LiteralValue.Bool false) ], LogicalTypes.UInt32)) orders
            // The rows whose place (`within` the place column) compares to `n`; the places stay as a column, the sort key at the end.
            let keep (comparison: BinaryOp) (within: ScalarExpr -> ScalarExpr) (n: uint32) rest =
                let column = CompilationScope.Current.FreshName "place"
                let placedPlan = LogicalPlan.WithColumns(plan, [ column, place () ])
                let condition = ScalarExpr.Binary(comparison, within (ScalarExpr.Column column), ScalarExpr.Literal(LiteralValue.Int64(int64 n)))
                apply (LogicalPlan.Filter(placedPlan, condition)) run ties (Some column) selection rest
            match operators with
            | [] ->
                // One key where the order within a group is one integer (the rows' places, or the rows themselves): the group's
                // first row in the high half and that integer in the low half (both below 2^32), unique, so no tie is left to the
                // sort. An engine sorts by one integer several times faster than by several keys.
                let packed (within: string) =
                    let wide (column: string) = ScalarExpr.Cast(ScalarExpr.Column column, LogicalTypes.UInt64, false)
                    let high = ScalarExpr.Binary(BinaryOp.Multiply, wide group, ScalarExpr.Literal(LiteralValue.UInt64(1UL <<< 32)))
                    [ { SortOrder.Expr = ScalarExpr.Binary(BinaryOp.Add, high, wide within); Descending = false; NullsLast = false } ]
                let orders =
                    match placed, run, ties with
                    | Some place, _, _ -> packed place
                    | None, [], [ { Expr = ScalarExpr.Column tie } ] when tie = row -> packed row
                    | _ -> ascending group :: run @ ties
                let ordered = LogicalPlan.Sort(plan, orders)
                Some(LogicalPlan.Project(ordered, columns |> List.map (fun c -> c, ScalarExpr.Column c)), selection)
            | LinqStage.Filter predicate :: rest when selection.IsNone ->
                let translate () = ExprTranslator.tryTranslateToScalar (contextOf predicate) predicate.Body
                let filtered (condition: ScalarExpr) = LogicalPlan.Filter(plan, condition)
                tryWithSubqueries predicate.Body translate filtered
                |> Option.orElseWith (fun () -> translate () |> Option.map filtered)
                |> Option.bind (fun plan -> apply plan run ties placed None rest)
            | LinqStage.Sort(key, isDesc, nullsLast, breaksTies) :: rest when selection.IsNone ->
                RowStages.sortOrders (contextOf key) key isDesc nullsLast
                |> Option.bind (fun orders ->
                    if breaksTies then apply plan (run @ orders) ties None None rest
                    else apply plan orders (run @ ties) None None rest)
            | LinqStage.Project selector :: rest when selection.IsNone -> apply plan run ties placed (Some selector) rest
            | LinqStage.Take n :: rest -> keep BinaryOp.LtEq id n rest
            | LinqStage.Skip n :: rest -> keep BinaryOp.Gt id n rest
            | LinqStage.TakeLast n :: rest -> keep BinaryOp.Lt (fun place -> ScalarExpr.Binary(BinaryOp.Subtract, count, place)) n rest
            | LinqStage.SkipLast n :: rest -> keep BinaryOp.GtEq (fun place -> ScalarExpr.Binary(BinaryOp.Subtract, count, place)) n rest
            | _ -> None
        let key = keySelector.Parameters.[0]
        tryExtractKeyScalars (StageContext.makeCtx rowShape key.Type key.Name plan) keySelector
        |> Option.bind (fun keys ->
            // A group is known by its first row: the groups come in that order.
            let numbered = LogicalPlan.WithRowIndex(plan, row, Some 0u)
            let grouped =
                LogicalPlan.WithColumns(numbered, [ group, ScalarExpr.Window(ScalarExpr.Aggregation(AggKind.Min, Some(ScalarExpr.Column row), false), keys, [], WindowFrame.Partition) ])
            apply grouped [] [ ascending row ] None None operators)

    /// A lambda over a group and one of its rows as a lambda over the row alone, which gives the group's key. None when it
    /// reads more of the group.
    let private tryOverRow (keySelector: LambdaExpression) (selection: LambdaExpression option) (group: ParameterExpression) (element: ParameterExpression) (body: Expression) : LambdaExpression option =
        let row = keySelector.Parameters.[0]
        let elementValue, elementMembers =
            match selection with
            | Some s ->
                let value = { new ExpressionVisitor() with override _.VisitParameter p = if obj.ReferenceEquals(p, s.Parameters.[0]) then row else p }.Visit s.Body
                value, tryExtractMemberBindings value |> Option.defaultValue []
            | None -> row :> Expression, []
        let keyMembers = tryExtractMemberBindings keySelector.Body |> Option.defaultValue []
        let isKey (e: Expression) =
            match ExpressionPatterns.unwrap e with
            | MemberAccess(target, m) -> m.Name = "Key" && obj.ReferenceEquals(target, group)
            | _ -> false
        let memberOf (members: (string * Expression) list) (name: string) = members |> List.tryFind (fun (n, _) -> n = name) |> Option.map snd
        let mutable readsGroup = false
        let visitor =
            { new ExpressionVisitor() with
                override _.VisitMember node =
                    let known =
                        if isNull node.Expression then None
                        elif isKey node then Some keySelector.Body
                        elif isKey node.Expression then memberOf keyMembers node.Member.Name
                        elif obj.ReferenceEquals(node.Expression, element) then memberOf elementMembers node.Member.Name
                        else None
                    match known with
                    | Some value -> value
                    | None -> base.VisitMember node
                override _.VisitMethodCall node =
                    match node with
                    | MethodCall(m, null, [ pair ]) when (m.Name = "Fst" || m.Name = "Snd") && isKey pair && keyMembers.Length = 2 ->
                        snd keyMembers.[if m.Name = "Fst" then 0 else 1]
                    | _ -> base.VisitMethodCall node
                override _.VisitParameter p =
                    if obj.ReferenceEquals(p, element) then
                        elementValue
                    else
                        if obj.ReferenceEquals(p, group) then readsGroup <- true
                        p }
        let body = visitor.Visit body
        if readsGroup then None else Some(Expression.Lambda(body, row))

    /// A SelectMany over the rows of each group: `(g, x) => ..` selects from the row and the key of its group.
    let partitionSlice (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (keySelector: LambdaExpression) (innerStages: LinqStage list) (resSelOpt: LambdaExpression option) (elementOpt: LambdaExpression option) (groups: GroupReading) : CompiledLogicalQuery =
        let columns = (SchemaInference.inferPlanSchema state.Plan).ColumnNames
        let groupValues = ResizeArray groups.Values
        let row = keySelector.Parameters.[0]
        // The lambdas of the operators, over the rows like theirs where they read the elements of the group.
        let overElements (l: LambdaExpression) =
            GroupSource.readingElements groups keySelector l.Parameters.[0] groups.Group l.Body |> Option.map (fun body -> Expression.Lambda(body, l.Parameters))
        let innerStages =
            innerStages
            |> List.map (fun stage ->
                let written =
                    match stage with
                    | LinqStage.Filter l -> overElements l |> Option.map LinqStage.Filter
                    | LinqStage.Project l -> overElements l |> Option.map LinqStage.Project
                    | LinqStage.Sort(l, isDesc, nullsLast, breaksTies) -> overElements l |> Option.map (fun l -> LinqStage.Sort(l, isDesc, nullsLast, breaksTies))
                    | other -> Some other
                written |> Option.defaultValue (LinqStage.Unsupported(LinqStageTraits.operatorCall stage)))
        let scalarColumn = match columns with [ column ] when ClrTypeHelper.IsSupportedSimpleType row.Type -> Some column | _ -> None
        // Beside the values of the group, the one column of rows that are a single value needs its name.
        let named (l: LambdaExpression) =
            match scalarColumn with
            | Some column when groupValues.Count > 0 ->
                let value = Expression.Parameter(row.Type, $"__key_col_{column}")
                Expression.Lambda(inlineRows [ value ] l, l.Parameters)
            | _ -> l
        let selection = innerStages |> List.tryPick (function LinqStage.Project l -> Some l | _ -> None)
        // The selection of the rows, the result selector written into it, and the stages after it. A row holding the group
        // (`new { g, x }`, which query syntax makes for a later clause) is read part by part up to the selection that drops
        // it; the values of the group these stages read are then members of the rows they run over.
        let selected =
            match resSelOpt with
            | None -> Some(selection, tail)
            | Some result ->
                let group, element = result.Parameters.[0], result.Parameters.[1]
                let group, overRows =
                    match elementOpt with
                    | Some made ->
                        let rows = Expression.Parameter(typedefof<System.Linq.IGrouping<_, _>>.MakeGenericType(keySelector.ReturnType, row.Type), "__group")
                        rows, PipelineStageParser.readingRows made group rows
                    | None -> group, Some
                let overRow (body: Expression) =
                    let known = groupValues.Count
                    let written =
                        overRows body
                        |> Option.map (PipelineStageParser.readingGroup groupValues group None)
                        |> Option.bind (GroupSource.readingElements groups keySelector row group)
                        |> Option.bind (tryOverRow keySelector selection group element)
                    if written.IsNone then groupValues.RemoveRange(known, groupValues.Count - known)
                    written |> Option.map EntityKeys.reduced
                match overRow result.Body with
                | Some selector -> Some(Some selector, tail)
                | None ->
                    // Groups as the result are made of the rows the last stage reads, as it is written: none that hold a group.
                    let keepsLast (stages: LinqStage list) = not env.IsGrouping || (not stages.IsEmpty && obj.ReferenceEquals(List.last stages, List.last tail))
                    let writeOverParts finish row tail = writeOverParts finish row tail |> Option.filter keepsLast
                    writeOverParts overRow result.Body tail
                    |> Option.bind (fun stages ->
                        if groupValues.Count = 0 then
                            Some(None, stages)
                        elif groupValues.Count > 16 then
                            CompilationScope.Current.FallbackReason <-
                                Some "The clauses after the rows of a group read more than 16 values of it. Select the values with the rows first: from x in g select new { x, Total = g.Sum(..), .. }."
                            None
                        else
                            let columnOf (name: string, value: LambdaExpression) = Expression.Parameter(value.ReturnType, "__key_col_" + name)
                            let values = groupValues |> Seq.map columnOf |> Array.ofSeq
                            let types = [| yield row.Type; for value in values do yield value.Type |]
                            let isTuple = types.Length <= 7
                            let rowType =
                                if isTuple then Type.GetType($"System.ValueTuple`{types.Length}").MakeGenericType types
                                else typedefof<GroupTransparentIdentifier<_, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _>>.MakeGenericType(Array.append types (Array.create (17 - types.Length) typeof<bool>))
                            let made = Expression.Parameter(rowType, "__row")
                            let overMade (body: Expression) =
                                overRow body
                                |> Option.map (fun l ->
                                    let body =
                                        { new ExpressionVisitor() with
                                            override _.VisitParameter p =
                                                if obj.ReferenceEquals(p, row) then
                                                    memberNamed made "Item1"
                                                else
                                                    match values |> Array.tryFindIndex (fun value -> value.Name = p.Name) with
                                                    | Some i -> memberNamed made $"Item{i + 2}"
                                                    | None -> p }.Visit l.Body
                                    Expression.Lambda(body, made))
                            let held = [| yield row :> Expression; for value in values do yield value :> Expression |]
                            let make: Expression =
                                if isTuple then Expression.New(rowType.GetConstructor types, held)
                                else Expression.MemberInit(Expression.New rowType, held |> Array.mapi (fun i value -> Expression.Bind(rowType.GetProperty($"Item{i + 1}", System.Reflection.BindingFlags.Instance ||| System.Reflection.BindingFlags.Public ||| System.Reflection.BindingFlags.NonPublic), value) :> MemberBinding))
                            writeOverParts overMade result.Body tail |> Option.map (fun stages -> Some(Expression.Lambda(make, row)), stages))
        // The values of whole groups, beside each of their rows before any operator takes rows away.
        let withGroupValues () =
            if groupValues.Count = 0 then
                Some state.Plan
            else
                let element = ColumnResolver.tryWholeRowStruct row.Type columns
                // The key inside a lambda over the group (`g.Count(x => x.V > g.Key)`) is what its rows are grouped by.
                let keyColumn (i: int) = $"__group_key_{i}"
                let withKeys (value: LambdaExpression) =
                    let group = value.Parameters.[0]
                    let valueOfKey (i: int) (t: Type) = Expression.Parameter(t, "__key_col_" + keyColumn i) :> Expression
                    if ClrTypeHelper.IsScalarType keySelector.ReturnType then
                        Some(
                            { new ExpressionVisitor() with
                                override _.VisitMember node =
                                    match node with
                                    | MemberAccess(target, m) when m.Name = "Key" && obj.ReferenceEquals(target, group) -> valueOfKey 0 node.Type
                                    | _ -> base.VisitMember node }.Visit value.Body)
                    else
                        EntityKeys.overValues keySelector group valueOfKey value.Body
                tryExtractKeyScalars (StageContext.makeCtx rowShape row.Type row.Name state.Plan) (EntityKeys.flat keySelector)
                |> Option.bind (fun keys ->
                    let values =
                        List.ofSeq groupValues
                        |> List.map (fun (name, value) ->
                            withKeys value
                            |> Option.bind (fun body -> AggTranslator.tryTranslateAggWithScalarColAndScope value.Parameters.[0].Name scalarColumn element rowShape body "")
                            |> Option.map (ScalarExprOps.substitute (fun column -> keys |> List.indexed |> List.tryPick (fun (i, key) -> if column = keyColumn i then Some key else None)))
                            |> Option.bind (fun s -> if (ScalarExprOps.tryEnumUnderlyingType value.ReturnType).IsSome then Some s else ScalarExprOps.tryTranslateCast value.ReturnType s)
                            |> Option.map (fun s -> name, ScalarExpr.Window(s, keys, [], WindowFrame.Partition)))
                    if values |> List.forall Option.isSome then Some(LogicalPlan.WithColumns(state.Plan, values |> List.map Option.get)) else None)
        // After the selection the rows no longer have the values of their group, nor do whole rows.
        let compile (plan: LogicalPlan) (selection: LambdaExpression option) (stages: LinqStage list) =
            let rows = { state with Plan = plan }
            let rowsOnly () = Some(continueWith { state with Plan = LogicalPlan.Project(plan, columns |> List.map (fun c -> c, ScalarExpr.Column c)) } rowShape stages)
            match selection with
            | _ when groupValues.Count = 0 -> Some(continueWith rows rowShape ((selection |> Option.map LinqStage.Project |> Option.toList) @ stages))
            | None -> rowsOnly ()
            | Some l when obj.ReferenceEquals(ExpressionPatterns.unwrap l.Body, row) -> rowsOnly ()
            | Some l -> RowStages.tryProject rows rowShape columns (named l) |> Option.map (fun (plan, shape) -> continueWith { state with Plan = plan } shape stages)
        let planned =
            selected
            |> Option.bind (fun (selection, stages) ->
                let operators =
                    innerStages
                    |> List.map (function
                        | LinqStage.Filter l -> LinqStage.Filter(named (EntityKeys.reduced l))
                        | LinqStage.Sort(l, isDesc, nullsLast, breaksTies) -> LinqStage.Sort(named (EntityKeys.reduced l), isDesc, nullsLast, breaksTies)
                        | other -> other)
                withGroupValues ()
                |> Option.bind (fun plan -> tryRowsOfGroups plan rowShape (named (EntityKeys.flat keySelector)) operators)
                |> Option.bind (fun (plan, _) -> compile plan selection stages))
        match planned with
        | Some compiled -> compiled
        | None ->
            if CompilationScope.Current.FallbackReason.IsNone then
                CompilationScope.Current.FallbackReason <-
                    Some "A SelectMany over the elements of a group translates with Where, OrderBy / ThenBy, Take, Skip, TakeLast, SkipLast and a last Select inside, and a result that reads the element, the group's key and aggregates of the group."
            continueWith (fallback state) rowShape tail
