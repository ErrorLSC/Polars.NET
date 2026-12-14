namespace Kaminari.Samidare.IR

open System
open System.Reflection
open System.Linq.Expressions
open Kaminari.Samidare
open Kaminari.Samidare.IR.ProjectionExtraction

/// GroupBy plans: aggregations over groups, per-group slices and result selector decomposition.
module internal GroupByPlanning =

    /// Helper to translate a single group-by reduction/aggregation into a pure ScalarExpr.
    let tryTranslateGroupByAggScalar
        (groupParamName: string)
        (targetColExprOpt: ScalarExpr option)
        (scalarColOpt: string option)
        (wholeRowStructOpt: ScalarExpr option)
        (rowShape: RowShape)
        (cols: string list)
        (rawArgExpr: Expression)
        : ScalarExpr option =

        let argExpr = ExpressionPatterns.unwrap rawArgExpr

        let isGroupParam (e: Expression) =
            match ExpressionPatterns.unwrap e with
            | :? ParameterExpression as p -> p.Name = groupParamName
            | _ -> false

        let isGroupReductionCall (targetObj: Expression) (callArgs: Expression list) =
            isNull targetObj && callArgs.Length = 1 && isGroupParam callArgs.Head
            || not (isNull targetObj) && callArgs.IsEmpty && isGroupParam targetObj

        let isGroupCountCall (m: MethodInfo) (targetObj: Expression) (callArgs: Expression list) =
            (m.Name = "Count" || m.Name = "LongCount") && isGroupReductionCall targetObj callArgs

        let tryMatchNestedListAgg (e: Expression) =
            match e with
            | MethodCall(mList, null, [ MethodCall(mSel, null, [ gArg; CleanLambda selLambda ]) ])
            | MethodCall(mList, MethodCall(mSel, null, [ gArg; CleanLambda selLambda ]), [])
            | MethodCall(mList, MethodCall(mSel, gArg, [ CleanLambda selLambda ]), []) when
                (mList.Name = "ToList" || mList.Name = "ToArray")
                && mSel.Name = "Select"
                && isGroupParam gArg
                ->
                Some selLambda
            | _ -> None

        match argExpr with
        | MethodCall(m, target, callArgs) when isGroupCountCall m target callArgs ->
            let core =
                if m.Name = "LongCount" then
                    ScalarExpr.Cast(ScalarExpr.Aggregation(AggKind.Len, None, false), LogicalTypes.Int64, false)
                else
                    ScalarExpr.Aggregation(AggKind.Len, None, false)
            Some core

        | MethodCall(m, target, callArgs) when
            isGroupReductionCall target callArgs && targetColExprOpt.IsSome && m.Name <> "Any"
            ->
            ScalarExprOps.translateReduction m targetColExprOpt.Value

        | _ ->
            match tryMatchNestedListAgg argExpr with
            | Some selLambda ->
                let selParam = selLambda.Parameters.[0]
                let selCtx = PipelineStageParser.createContextWithScopeAndCols rowShape selParam.Type cols selParam.Name
                match ColumnResolver.tryResolveColumnNameWithContext selCtx selLambda.Body with
                | Some cName -> Some(ScalarExpr.Column cName)
                | None ->
                    ExprTranslator.tryTranslateToScalar selCtx selLambda.Body
                    |> Option.map (fun value ->
                        // The engine lists a group's rows by itself, but not a constant, which reads none.
                        if (ScalarExprOps.collectColumns value).IsEmpty then
                            ScalarExpr.Function(ScalarFunction.Implode, [ value; ScalarExpr.Literal(LiteralValue.Bool true) ], LogicalTypes.ListOfUnknown)
                        else
                            value)
            | None ->
                AggTranslator.tryTranslateAggWithScalarColAndScope
                    groupParamName
                    scalarColOpt
                    wholeRowStructOpt
                    rowShape
                    argExpr
                    ""

    /// Pure symbolic GroupBy builder powering both single-key and multi-key GroupBy pipelines (C# LINQ & F# QueryBuilder).
    let buildUnifiedGroupByPlan
        (basePlan: LogicalPlan)
        (ctx: GroupFoldContext)
        (projBody: Expression)
        (groupParamName: string)
        (isKeyArg: Expression -> bool)
        (rowShape: RowShape)
        : LogicalPlan option =

        let sourceCols = (SchemaInference.inferPlanSchema basePlan).ColumnNames
        let keyParam = ctx.KeyLambda.Parameters.[0]
        let keyCtx = PipelineStageParser.createContextWithScopeAndCols rowShape keyParam.Type sourceCols keyParam.Name

        // The members of a row element (`x => new { V = x.A * 2 }`) that are no column of the source: each is computed
        // before the grouping, in a column of its own, which the aggregates read. A member left out would be looked up
        // by its name, and a source column that happens to have it taken instead.
        let computedElements: (string * string * ScalarExpr option) list =
            ctx.ElemLambdaOpt
            |> Option.bind (fun el -> tryExtractMemberBindings el.Body |> Option.map (fun bindings -> el.Parameters.[0], bindings))
            |> Option.map (fun (elParam, bindings) ->
                let elCtx = PipelineStageParser.createContextWithScopeAndCols rowShape elParam.Type sourceCols elParam.Name
                bindings
                |> List.choose (fun (name, expr) ->
                    if (ColumnResolver.tryResolveColumnNameWithContext elCtx expr).IsSome then
                        None
                    else
                        match ExpressionPatterns.unwrap expr, ExprTranslator.tryTranslateToScalar elCtx expr with
                        // A whole entity: its members are found by their scope.
                        | :? ParameterExpression, _ -> None
                        | MemberAccess _, None -> None
                        | _, scalar -> Some(name, "__group_elem_" + name, scalar)))
            |> Option.orElseWith (fun () ->
                // The element is an entity held in a struct column: its members become columns.
                ctx.ElemLambdaOpt
                |> Option.bind (fun el ->
                    let elParam = el.Parameters.[0]
                    let elCtx = PipelineStageParser.createContextWithScopeAndCols rowShape elParam.Type sourceCols elParam.Name
                    ColumnResolver.tryHeldEntity elCtx el.Body
                    |> Option.map (fun _ ->
                        [ for p in Kaminari.Sazanami.Marshalling.ClrTypeHelper.GetModelProperties el.Body.Type ->
                            p.Name, "__group_elem_" + p.Name, ExprTranslator.tryTranslateToScalar elCtx (Expression.Property(el.Body, p)) ])))
            |> Option.defaultValue []

        let basePlan =
            match computedElements |> List.choose (fun (_, column, scalar) -> scalar |> Option.map (fun s -> column, s)) with
            | [] -> basePlan
            | columns -> LogicalPlan.WithColumns(basePlan, columns)
        let cols = sourceCols @ (computedElements |> List.map (fun (_, column, _) -> column))

        let elemExprOpt =
            ctx.ElemLambdaOpt
            |> Option.bind (fun el ->
                let elParam = el.Parameters.[0]
                let elCtx = PipelineStageParser.createContextWithScopeAndCols rowShape elParam.Type cols elParam.Name
                ExprTranslator.tryTranslateToScalar elCtx el.Body)

        let elemScoreMapOpt =
            ctx.ElemLambdaOpt
            |> Option.bind (fun el ->
                let elParam = el.Parameters.[0]
                match tryExtractMemberBindings el.Body with
                | Some bindings ->
                    let elCtx = PipelineStageParser.createContextWithScopeAndCols rowShape elParam.Type cols elParam.Name
                    let resolvedBindings =
                        bindings
                        |> List.choose (fun (propName, expr) ->
                            match ColumnResolver.tryResolveColumnNameWithContext elCtx expr with
                            | Some cName -> Some((propName, cName))
                            | None ->
                                computedElements
                                |> List.tryPick (fun (name, column, _) -> if name = propName then Some(propName, column) else None))
                    let updatedFromEntities =
                        bindings
                        |> List.fold (fun (m: RowShape) (propName, expr) ->
                            let subScopeOpt =
                                match ExpressionPatterns.unwrap expr with
                                | :? ParameterExpression as p -> Some p.Name
                                | MemberAccess(_, m) -> Some m.Name
                                | _ -> None
                            match subScopeOpt with
                            | Some s when s <> propName ->
                                rowShape.Members(RowScope.Named s)
                                |> List.fold (fun (acc: RowShape) (kCol, physCol) -> acc.Add(RowScope.Named propName, kCol, physCol)) m
                            | _ -> m) rowShape
                    let combined =
                        resolvedBindings
                        |> List.fold (fun (m: RowShape) (propName, colName) ->
                            m.Add(RowScope.Unqualified, propName, colName).Add(RowScope.Named elParam.Name, propName, colName)) updatedFromEntities
                    Some combined
                | None ->
                    let subScopeOpt =
                        match ExpressionPatterns.unwrap el.Body with
                        | :? ParameterExpression as p -> Some p.Name
                        | MemberAccess(_, m) -> Some m.Name
                        | _ -> None
                    match subScopeOpt with
                    | Some s ->
                        let updated =
                            rowShape.Members(RowScope.Named s)
                            |> List.fold (fun (acc: RowShape) (kCol, physCol) ->
                                acc.Add(RowScope.Named elParam.Name, kCol, physCol).Add(RowScope.Unqualified, kCol, physCol)) rowShape
                        Some updated
                    | None -> None)

        // The shape of the group's elements: the row's, or that of the rows an element selector makes of it, whose paths are
        // their own.
        let effectiveRowShape =
            let named = elemScoreMapOpt |> Option.defaultValue rowShape
            ctx.ElemLambdaOpt
            |> Option.bind (fun el ->
                EntityPacking.elementShape rowShape sourceCols (computedElements |> List.map (fun (name, column, _) -> name, column)) el)
            |> Option.map (fun element -> element.Union named.WithoutPathScopes)
            |> Option.defaultValue named
        let elemType = keyParam.Type

        let wholeRowStructOpt = ColumnResolver.tryWholeRowStruct elemType sourceCols

        let translateKeyPart (e: Expression) : ScalarExpr option =
            match ExprTranslator.tryTranslateToScalar keyCtx e with
            | Some s -> Some s
            | None ->
                match e with
                | MemberAccess(:? ParameterExpression as p, mem) when p.Name = keyParam.Name ->
                    Some(ScalarExpr.Column mem.Name)
                | _ -> None

        let keyPairsOpt: (string * Expression) list option =
            match ExpressionPatterns.unwrap ctx.KeyLambda.Body with
            | :? NewExpression as ne when
                ne.Type.IsGenericType && (ne.Type.Name.StartsWith "Tuple`" || ne.Type.Name.StartsWith "ValueTuple`") ->
                let names =
                    ne.Arguments
                    |> Seq.mapi (fun i arg ->
                        match ExpressionPatterns.unwrap arg with
                        | ExtractColumnName col -> col
                        | MemberAccess(_, m) -> m.Name
                        | _ -> sprintf "Item%d" (i + 1))
                    |> Seq.toList
                let args = ne.Arguments |> Seq.toList
                Some(List.zip names args)
            | _ ->
                match tryExtractMemberBindings ctx.KeyLambda.Body with
                | Some pairs -> Some pairs
                | None ->
                    let name =
                        match ctx.KeyLambda.Body with
                        | ExtractColumnName col -> col
                        | _ -> "Key"
                    Some [ (name, ctx.KeyLambda.Body) ]

        let keyDefinitionsOpt: (string * ScalarExpr) list option =
            // A member with no translation: no plan, rather than one that reads another column for it.
            if computedElements |> List.exists (fun (_, _, scalar) -> scalar.IsNone) then None else keyPairsOpt
            |> Option.bind (fun pairs ->
                let translated =
                    pairs
                    |> List.choose (fun (name, expr) -> translateKeyPart expr |> Option.map (fun s -> (name, s)))
                if translated.Length = pairs.Length then
                    Some translated
                else
                    None)

        match keyDefinitionsOpt with
        | None -> None
        | Some keyDefs ->
            let isKeyExpression (e: Expression) : bool =
                let cleanE = ExpressionPatterns.unwrap e
                if isKeyArg cleanE then
                    true
                else
                    match cleanE with
                    | MemberAccess(target, _) when isKeyArg target -> true
                    | MemberAccess(MemberAccess(p, keyProp), _) when
                        not (isNull p) && p.NodeType = ExpressionType.Parameter && keyProp.Name = "Key"
                        ->
                        true
                    | _ -> false

            let memberBindingsOpt =
                match tryExtractMemberBindings projBody with
                | Some bindings -> Some bindings
                | None ->
                    let cleanProj = ExpressionPatterns.unwrap projBody
                    if isKeyExpression cleanProj then
                        let name =
                            match cleanProj with
                            | MemberAccess(_, m) when m.Name <> "Key" -> m.Name
                            | _ ->
                                if keyDefs.Length = 1 then fst keyDefs.[0] else "Key"
                        Some [ (name, projBody) ]
                    else
                        let defaultName =
                            match cleanProj with
                            | MethodCall(m, _, _) -> m.Name
                            | _ -> "Value"
                        Some [ (defaultName, projBody) ]

            match memberBindingsOpt with
            | None -> None
            | Some memberBindings ->
                let memberNames = memberBindings |> List.map fst
                let args = memberBindings |> List.map snd

                let keyNameToOutputAliasMap =
                    keyDefs
                    |> List.mapi (fun keyIdx (origKeyName, _) ->
                        let outputColName =
                            List.zip memberNames args
                            |> List.tryPick (fun (memName, rawArg) ->
                                let arg = ExpressionPatterns.unwrap rawArg
                                match arg with
                                | MemberAccess(MemberAccess(_, k), m) when k.Name = "Key" ->
                                    if m.Name = origKeyName then Some memName
                                    elif m.Name = sprintf "Item%d" (keyIdx + 1) || (m.Name = "Fst" && keyIdx = 0) || (m.Name = "Snd" && keyIdx = 1) then Some memName
                                    else None
                                | MemberAccess(p, m) when isKeyArg p ->
                                    if m.Name = origKeyName then Some memName
                                    elif m.Name = "Key" && keyDefs.Length = 1 then Some memName
                                    elif m.Name = sprintf "Item%d" (keyIdx + 1) || (m.Name = "Fst" && keyIdx = 0) || (m.Name = "Snd" && keyIdx = 1) then Some memName
                                    else None
                                | _ when isKeyArg arg && keyDefs.Length = 1 -> Some memName
                                | _ -> None)
                        origKeyName, outputColName)
                    // A key no result member holds keeps its own name, unless a result member of that name holds
                    // something else (`GroupBy(x => new { x.B }).Select(g => new { B = g.Sum(..) })`).
                    |> List.map (fun (origKeyName, outputColName) ->
                        match outputColName with
                        | Some name -> origKeyName, name
                        | None when List.contains origKeyName memberNames -> origKeyName, "__group_key_" + origKeyName
                        | None -> origKeyName, origKeyName)
                    |> Map.ofList

                let keyAliasedExprs =
                    keyDefs
                    |> List.map (fun (origKeyName, rawKeyExpr) ->
                        let outputColName = keyNameToOutputAliasMap.[origKeyName]
                        ScalarExpr.Alias(rawKeyExpr, outputColName))

                let nonKeyArgs =
                    List.zip memberNames args
                    |> List.filter (fun (_, argExpr) -> not (isKeyExpression argExpr))

                let scalarColOpt =
                    match ctx.ElemLambdaOpt with
                    | Some el ->
                        match el.Body with
                        | ExtractColumnName c -> Some c
                        | _ -> None
                    | None ->
                        PipelineStageParser.tryGetScalarColumnNameFromCols keyParam.Type cols

                let targetColExprOpt =
                    elemExprOpt |> Option.orElse (scalarColOpt |> Option.map ScalarExpr.Column)

                let tryResolveKeyPropertyCol (e: Expression) : string option =
                    let cleanE = ExpressionPatterns.unwrap e
                    match cleanE with
                    | MemberAccess(_, m) when m.Name = "Key" && keyDefs.Length = 1 ->
                        Some keyNameToOutputAliasMap.[fst keyDefs.[0]]
                    | MemberAccess(MemberAccess(_, k), m) when k.Name = "Key" ->
                        let idxOpt =
                            if m.Name = "Item1" || m.Name = "Fst" then Some 0
                            elif m.Name = "Item2" || m.Name = "Snd" then Some 1
                            elif m.Name.StartsWith "Item" then
                                match Int32.TryParse(m.Name.Substring 4) with
                                | true, i -> Some(i - 1)
                                | _ -> None
                            else None
                        match idxOpt with
                        | Some idx when idx >= 0 && idx < keyDefs.Length ->
                            Some keyNameToOutputAliasMap.[fst keyDefs.[idx]]
                        | _ ->
                            keyNameToOutputAliasMap.TryFind m.Name |> Option.orElse (Some m.Name)
                    | MemberAccess(p, m) when isKeyArg p ->
                        let idxOpt =
                            if m.Name = "Item1" || m.Name = "Fst" then Some 0
                            elif m.Name = "Item2" || m.Name = "Snd" then Some 1
                            elif m.Name.StartsWith "Item" then
                                match Int32.TryParse(m.Name.Substring 4) with
                                | true, i -> Some(i - 1)
                                | _ -> None
                            else None
                        match idxOpt with
                        | Some idx when idx >= 0 && idx < keyDefs.Length ->
                            Some keyNameToOutputAliasMap.[fst keyDefs.[idx]]
                        | _ ->
                            keyNameToOutputAliasMap.TryFind m.Name |> Option.orElse (Some m.Name)
                    | _ when isKeyArg cleanE && keyDefs.Length = 1 ->
                        Some keyNameToOutputAliasMap.[fst keyDefs.[0]]
                    | _ -> None

                /// A parameter that stands for the group key, rewritten as a reference to the key column.
                /// Inside a larger expression a grouping parameter is its rows (g.Distinct().Count()), never its key.
                let tryKeyColumnParameter (node: ParameterExpression) : Expression option =
                    if isGroupingType node.Type then
                        None
                    else
                        tryResolveKeyPropertyCol node
                        |> Option.map (fun colName -> Expression.Parameter(node.Type, sprintf "__key_col_%s" colName) :> Expression)

                let tryTranslateDerivedKeyExpr (rawArgExpr: Expression) : ScalarExpr option =
                    let rewritten =
                        { new ExpressionVisitor() with
                            override _.VisitMember(node: MemberExpression) =
                                match tryResolveKeyPropertyCol node with
                                | Some colName ->
                                    Expression.Parameter(node.Type, sprintf "__key_col_%s" colName) :> Expression
                                | None -> base.VisitMember node
                            override _.VisitParameter(node: ParameterExpression) =
                                match tryKeyColumnParameter node with
                                | Some rewritten -> rewritten
                                | None -> base.VisitParameter node
                        }.Visit(rawArgExpr)
                    ExprTranslator.tryTranslateToScalar (TranslationContext.Entity groupParamName) rewritten

                /// The group's key read inside a lambda over its rows (`g.Sum(fun r -> r.N * g.Key)`), as a placeholder
                /// column per part of the key: each row of the group has the key's value, so withInnerKeys then puts the
                /// expression the rows are grouped by in its place.
                let innerKeyColumn (index: int) = sprintf "__group_key_value_%d" index
                let rewriteInnerKeys (expr: Expression) : Expression =
                    let isComposite = keyPairsOpt |> Option.exists (function [ (_, part) ] -> not (obj.ReferenceEquals(part, ctx.KeyLambda.Body)) | _ -> true)
                    let placeholder (t: Type) index = Expression.Parameter(t, "__key_col_" + innerKeyColumn index) :> Expression
                    // The parameters of the lambdas around a node: one of them may share the key parameter's name.
                    let bound = Collections.Generic.Stack<ParameterExpression>()
                    let isKey (e: Expression) =
                        match ExpressionPatterns.unwrap e with
                        | :? ParameterExpression as p -> not (bound.Contains p) && not (isGroupingType p.Type) && isKeyArg p
                        | MemberAccess(target, m) when m.Name = "Key" ->
                            match ExpressionPatterns.unwrap target with
                            | :? ParameterExpression as p -> p.Name = groupParamName && isGroupingType p.Type && not (bound.Contains p)
                            | _ -> false
                        | _ -> false
                    let partIndex (memberName: string) =
                        match keyDefs |> List.tryFindIndex (fun (name, _) -> name = memberName) with
                        | Some index -> Some index
                        | None when memberName.StartsWith "Item" ->
                            match Int32.TryParse(memberName.Substring 4) with
                            | true, i when i >= 1 && i <= keyDefs.Length -> Some(i - 1)
                            | _ -> None
                        | None -> None
                    { new ExpressionVisitor() with
                        override _.VisitLambda<'D>(node: Expression<'D>) =
                            for p in node.Parameters do bound.Push p
                            let body = base.Visit node.Body
                            for _ in node.Parameters do bound.Pop() |> ignore
                            if obj.ReferenceEquals(body, node.Body) then node :> Expression
                            else Expression.Lambda<'D>(body, node.Parameters) :> Expression
                        override _.VisitMember(node: MemberExpression) =
                            if bound.Count = 0 then base.VisitMember node
                            elif isKey node then
                                if isComposite then node :> Expression else placeholder node.Type 0
                            elif isComposite && not (isNull node.Expression) && isKey node.Expression then
                                match partIndex node.Member.Name with
                                | Some index -> placeholder node.Type index
                                | None -> node :> Expression
                            else base.VisitMember node
                        override _.VisitParameter(node: ParameterExpression) =
                            if bound.Count > 0 && not isComposite && isKey node then placeholder node.Type 0 else node :> Expression
                    }.Visit expr
                let withInnerKeys (scalar: ScalarExpr) : ScalarExpr =
                    let values = keyDefs |> List.mapi (fun index (_, value) -> innerKeyColumn index, value) |> Map.ofList
                    ScalarExprOps.substitute values.TryFind scalar

                let tryTranslateSingleAgg (rawArgExpr: Expression) : ScalarExpr option =
                    let translate expr =
                        tryTranslateGroupByAggScalar
                            groupParamName
                            targetColExprOpt
                            scalarColOpt
                            wholeRowStructOpt
                            effectiveRowShape
                            cols
                            expr
                    let rewritten = rewriteInnerKeys rawArgExpr
                    if obj.ReferenceEquals(rewritten, rawArgExpr) then
                        translate rawArgExpr
                    else
                        translate rewritten
                        |> Option.map withInnerKeys
                        |> Option.orElseWith (fun () -> translate rawArgExpr)

                let windowAggs = ResizeArray<Expression * string * ScalarExpr>()

                let findOrAddWindowAgg (node: Expression) : string option =
                    let unwrappedNode = ExpressionPatterns.unwrap node
                    let existingProjectedColOpt =
                        List.zip memberNames args
                        |> List.tryPick (fun (colName, argExpr) ->
                            if ExpressionEqualityComparer.Instance.Equals(ExpressionPatterns.unwrap argExpr, unwrappedNode) then
                                Some colName
                            else
                                None)
                    match existingProjectedColOpt with
                    | Some colName when (tryTranslateSingleAgg node).IsSome ->
                        Some colName
                    | _ ->
                        match windowAggs |> Seq.tryPick (fun (expr, c, _) -> if ExpressionEqualityComparer.Instance.Equals(expr, unwrappedNode) then Some c else None) with
                        | Some c -> Some c
                        | None ->
                            let colName = sprintf "__win_agg_%d" windowAggs.Count
                            match tryTranslateSingleAgg node with
                            | Some aggS ->
                                windowAggs.Add((unwrappedNode, colName, aggS))
                                Some colName
                            | None -> None

                let isGroupAggCall (node: MethodCallExpression) =
                    let targetOpt =
                        if not (isNull node.Object) then Some node.Object
                        elif node.Arguments.Count > 0 then Some node.Arguments.[0]
                        else None
                    match targetOpt with
                    | Some target ->
                        let unwrapped = ExpressionPatterns.unwrap target
                        let t = unwrapped.Type
                        isGroupingType t
                        || (match unwrapped with
                            | :? ParameterExpression as p -> p.Name = groupParamName
                            | _ -> false)
                    | None -> false

                let rec rewriteWindowExpr (derivedColsOpt: Map<string, ScalarExpr> option) (expr: Expression) : Expression =
                    { new ExpressionVisitor() with
                        override self.Visit(node: Expression) =
                            if isNull node then null
                            else
                                match derivedColsOpt with
                                | Some derivedMap ->
                                    let unwrappedNode = ExpressionPatterns.unwrap node
                                    let matchingColOpt =
                                        List.zip memberNames args
                                        |> List.tryPick (fun (colName, argExpr) ->
                                            if derivedMap.ContainsKey colName && ExpressionEqualityComparer.Instance.Equals(ExpressionPatterns.unwrap argExpr, unwrappedNode) then
                                                Some colName
                                            else
                                                None)
                                    match matchingColOpt with
                                    | Some colName ->
                                        Expression.Parameter(node.Type, sprintf "__key_col_%s" colName) :> Expression
                                    | None ->
                                        base.Visit node
                                | None ->
                                    base.Visit node
                        override _.VisitMethodCall(node: MethodCallExpression) =
                            if isGroupAggCall node then
                                match findOrAddWindowAgg node with
                                | Some colName ->
                                    Expression.Parameter(node.Type, sprintf "__key_col_%s" colName) :> Expression
                                | None ->
                                    base.VisitMethodCall node
                            else
                                base.VisitMethodCall node
                        override _.VisitMember(node: MemberExpression) =
                            match tryResolveKeyPropertyCol node with
                            | Some colName ->
                                Expression.Parameter(node.Type, sprintf "__key_col_%s" colName) :> Expression
                            | None ->
                                match findOrAddWindowAgg node with
                                | Some colName ->
                                    Expression.Parameter(node.Type, sprintf "__key_col_%s" colName) :> Expression
                                | None ->
                                    base.VisitMember node
                        override _.VisitParameter(node: ParameterExpression) =
                            match tryKeyColumnParameter node with
                            | Some rewritten -> rewritten
                            | None -> base.VisitParameter node
                    }.Visit(expr)

                let tryTranslatePostGroupExpr (derivedColsOpt: Map<string, ScalarExpr> option) (rawArgExpr: Expression) : ScalarExpr option =
                    let beforeCount = windowAggs.Count
                    let rewritten = rewriteWindowExpr derivedColsOpt rawArgExpr
                    match ExprTranslator.tryTranslateToScalar (TranslationContext.Entity groupParamName) rewritten with
                    | Some s -> Some s
                    | None ->
                        while windowAggs.Count > beforeCount do
                            windowAggs.RemoveAt(windowAggs.Count - 1)
                        None

                let classifiedNonKeyArgs =
                    nonKeyArgs
                    |> List.map (fun (colName, argExpr) ->
                        match tryTranslateSingleAgg argExpr with
                        | Some aggS -> Choice1Of3(colName, aggS)
                        | None ->
                            match tryTranslatePostGroupExpr None argExpr with
                            | Some derivedS -> Choice2Of3(colName, derivedS)
                            | None -> Choice3Of3 colName)

                if classifiedNonKeyArgs |> List.exists (function Choice3Of3 _ -> true | _ -> false) then
                    None
                else
                    let derivedKeyColMap =
                        classifiedNonKeyArgs
                        |> List.choose (function Choice2Of3(c, s) -> Some(c, s) | _ -> None)
                        |> Map.ofList

                    let resolveResultColName (e: Expression) : string option =
                        let cleanE = ExpressionPatterns.unwrap e
                        match tryResolveKeyPropertyCol cleanE with
                        | Some colName -> Some colName
                        | None ->
                            match cleanE with
                            | MemberAccess(p, m) when not (isNull p) && p.NodeType = ExpressionType.Parameter -> Some m.Name
                            | resultExpr ->
                                // Any expression equal to a result member (an aggregate call, or a composite
                                // such as `cond ? g.Sum() : null` inlined from a `let`) reuses that column.
                                let unwrappedAgg = ExpressionPatterns.unwrap resultExpr
                                List.zip memberNames args
                                |> List.tryPick (fun (colName, argExpr) ->
                                    if ExpressionEqualityComparer.Instance.Equals(ExpressionPatterns.unwrap argExpr, unwrappedAgg) then
                                        Some colName
                                    else
                                        None)

                    let extraHavingAggs = ResizeArray<Expression * string * ScalarExpr>()

                    let resolveHavingAggColName (aggCall: MethodCallExpression) : string option =
                        match resolveResultColName aggCall with
                        | Some colName -> Some colName
                        | None ->
                            let unwrappedAgg = ExpressionPatterns.unwrap aggCall
                            match extraHavingAggs |> Seq.tryPick (fun (expr, c, _) -> if ExpressionEqualityComparer.Instance.Equals(expr, unwrappedAgg) then Some c else None) with
                            | Some c -> Some c
                            | None ->
                                let colName = sprintf "__having_agg_%d" extraHavingAggs.Count
                                match tryTranslateSingleAgg aggCall with
                                | Some s ->
                                    extraHavingAggs.Add((unwrappedAgg, colName, s))
                                    Some colName
                                | None -> None

                    let rec translateHaving (expr: Expression) : ScalarExpr option =
                        // Inside a subquery: a part reading only an enclosing query's row, whose members are no columns of
                        // the groups.
                        match SubqueryTranslator.tryTranslateOuterReference ExprTranslator.tryTranslateToScalar TranslationContext.Empty expr with
                        | Some s -> Some s
                        | None ->
                        // A subquery of the having predicate (uncorrelated: it reads no group) is an IR subquery, replaced
                        // by the Decorrelation pass on the having filter below.
                        let irSubquery =
                            if SubqueryPatterns.containsSubquery expr then
                                let scope = CompilationScope.Current
                                let saved = scope.AllowSubqueries
                                scope.AllowSubqueries <- true
                                try
                                    ExprTranslator.tryTranslateToScalar TranslationContext.Empty expr
                                finally
                                    scope.AllowSubqueries <- saved
                            else
                                None
                        match irSubquery with
                        | Some s -> Some s
                        | None ->
                        match expr with
                        | Binary(op, left, right) ->
                            match translateHaving left, translateHaving right with
                            | Some l, Some r ->
                                OperatorAndUdfTranslator.combineBinary op (left.Type, Some l) (right.Type, Some r) expr.Type
                            | _ ->
                                tryTranslatePostGroupExpr (Some derivedKeyColMap) expr
                        | Unary(op, inner) when op = ExpressionType.Convert || op = ExpressionType.ConvertChecked ->
                            match translateHaving inner with
                            | Some innerS ->
                                match ScalarExprOps.tryTranslateCast (match expr with :? UnaryExpression as u -> u.Type | _ -> typeof<obj>) innerS with
                                | Some castS -> Some castS
                                | None -> Some innerS
                            | None -> tryTranslatePostGroupExpr (Some derivedKeyColMap) expr
                        | Unary(op, inner) ->
                            match translateHaving inner with
                            | Some innerS -> OperatorAndUdfTranslator.translateUnary op innerS
                            | None -> tryTranslatePostGroupExpr (Some derivedKeyColMap) expr
                        | Constant _ -> ExprTranslator.tryTranslateToScalar TranslationContext.Empty expr
                        | other ->
                            match resolveResultColName other with
                            | Some colName -> Some(ScalarExpr.Column colName)
                            | None ->
                                match ExpressionPatterns.unwrap other with
                                | :? MethodCallExpression as aggCall ->
                                    match resolveHavingAggColName aggCall with
                                    | Some c -> Some(ScalarExpr.Column c)
                                    | None -> tryTranslatePostGroupExpr (Some derivedKeyColMap) expr
                                | _ ->
                                    tryTranslatePostGroupExpr (Some derivedKeyColMap) expr

                    let havingFilterOpt =
                        ctx.HavingPreds
                        |> List.map (fun havingPred -> translateHaving havingPred.Body)

                    // A derived column whose value depends on other groups (rank, cumulative, window) is computed
                    // where LINQ evaluates it: a `let` bound before the first `where` sees all groups, while the
                    // final `select` (or a later `let`) sees only the groups that survive the having filters.
                    let isPreFilterLet (colName: string) =
                        List.zip memberNames args
                        |> List.exists (fun (memName, argExpr) ->
                            memName = colName
                            && ctx.PreFilterLets
                               |> List.exists (fun letExpr ->
                                   ExpressionEqualityComparer.Instance.Equals(ExpressionPatterns.unwrap letExpr, ExpressionPatterns.unwrap argExpr)))

                    let preFilterDerivedCols, postFilterDerivedCols =
                        derivedKeyColMap
                        |> Map.toList
                        |> List.partition (fun (c, s) -> not (ScalarExprOps.dependsOnOtherRows s) || isPreFilterLet c)

                    let postFilterDerivedNames = postFilterDerivedCols |> List.map fst |> Set.ofList

                    let havingReadsPostFilterCol =
                        havingFilterOpt
                        |> List.exists (function
                            | Some s -> not (Set.intersect (ScalarExprOps.collectColumns s) postFilterDerivedNames).IsEmpty
                            | None -> false)

                    if not (havingFilterOpt |> List.forall Option.isSome) || havingReadsPostFilterCol then
                        None
                    else
                        let havingFilterExprs = havingFilterOpt |> List.choose id
                        let sortStages = fuseSortPairs ctx.SortStages

                        let hasLateSort =
                            sortStages
                            |> List.exists (fun (sortLambda, _, _) ->
                                match resolveResultColName sortLambda.Body with
                                | Some colName when derivedKeyColMap.ContainsKey colName -> true
                                | None ->
                                    match tryTranslateDerivedKeyExpr sortLambda.Body with
                                    | Some _ -> false
                                    | None -> true
                                | _ -> false)

                        // A floating key sorts NaN as .NET does (see NaNSemantics.sortOrders).
                        let expandSort (sortLambda: LambdaExpression) (order: SortOrder option) =
                            order |> Option.map (NaNSemantics.sortOrders sortLambda.Body.Type) |> Option.defaultValue []

                        let allSortOrders =
                            sortStages
                            |> List.collect (fun (sortLambda, isDesc, nullsLast) ->
                                expandSort sortLambda <|
                                match resolveResultColName sortLambda.Body with
                                | Some colName ->
                                    Some
                                        {
                                            SortOrder.Expr = ScalarExpr.Column colName
                                            Descending = isDesc
                                            NullsLast = nullsLast
                                        }
                                | None ->
                                    tryTranslateDerivedKeyExpr sortLambda.Body
                                    |> Option.orElseWith (fun () -> tryTranslatePostGroupExpr (Some derivedKeyColMap) sortLambda.Body)
                                    |> Option.map (fun exprS ->
                                        {
                                            SortOrder.Expr = exprS
                                            Descending = isDesc
                                            NullsLast = nullsLast
                                        }))

                        let earlySortOrders =
                            if hasLateSort then
                                sortStages
                                |> List.collect (fun (sortLambda, isDesc, nullsLast) ->
                                    expandSort sortLambda <|
                                    match resolveResultColName sortLambda.Body with
                                    | Some colName when not (derivedKeyColMap.ContainsKey colName) ->
                                        Some
                                            {
                                                SortOrder.Expr = ScalarExpr.Column colName
                                                Descending = isDesc
                                                NullsLast = nullsLast
                                            }
                                    | None ->
                                        tryTranslateDerivedKeyExpr sortLambda.Body
                                        |> Option.map (fun exprS ->
                                            {
                                                SortOrder.Expr = exprS
                                                Descending = isDesc
                                                NullsLast = nullsLast
                                            })
                                    | _ -> None)
                            else
                                allSortOrders

                        let lateSortOrders = if hasLateSort then allSortOrders else []

                        // Taken after the sort keys are translated: they can add window aggregates too.
                        let allAggs =
                            (classifiedNonKeyArgs |> List.choose (function Choice1Of3(c, s) -> Some(c, s) | _ -> None))
                            @ (windowAggs |> Seq.map (fun (_, c, s) -> c, s) |> Seq.toList)
                            @ (extraHavingAggs |> Seq.map (fun (_, c, s) -> c, s) |> Seq.toList)

                        let groupPlan = LogicalPlan.GroupBy(basePlan, keyAliasedExprs, allAggs, None, true)

                        let afterEarlySortPlan =
                            if earlySortOrders.IsEmpty then groupPlan
                            else LogicalPlan.Sort(groupPlan, earlySortOrders)

                        let afterDerivedColsPlan =
                            if preFilterDerivedCols.IsEmpty then afterEarlySortPlan
                            else LogicalPlan.WithColumns(afterEarlySortPlan, preFilterDerivedCols)

                        let afterFilterPlanOpt =
                            havingFilterExprs
                            |> List.fold
                                (fun planOpt f ->
                                    planOpt
                                    |> Option.bind (fun p ->
                                        let node = LogicalPlan.Filter(p, f)
                                        if ScalarExprOps.containsSubquery f then
                                            let scope = CompilationScope.Current
                                            let options: Passes.Decorrelation.Options =
                                                { Fresh = scope.FreshName; SupportsAssertions = scope.Backend.SupportsAssertions }
                                            match Passes.Decorrelation.tryNode options node with
                                            | Ok plan -> Some plan
                                            | Error _ -> None
                                        else
                                            Some node))
                                (Some afterDerivedColsPlan)

                        match afterFilterPlanOpt with
                        | None -> None
                        | Some afterFilterPlan ->

                        let afterHavingPlan =
                            if postFilterDerivedCols.IsEmpty then afterFilterPlan
                            else LogicalPlan.WithColumns(afterFilterPlan, postFilterDerivedCols)

                        let afterLateSortPlan =
                            if lateSortOrders.IsEmpty then afterHavingPlan
                            else LogicalPlan.Sort(afterHavingPlan, lateSortOrders)

                        let orderedColProjs =
                            List.zip memberNames args
                            |> List.collect (fun (memName, rawArg) ->
                                let arg = ExpressionPatterns.unwrap rawArg
                                // One part of a composite key given whole to a result selector (`(k, g) => new { k.A }`).
                                let isKeyPart =
                                    match arg with
                                    | MemberAccess(key, m) when keyDefs.Length > 1 ->
                                        not (isNull key) && not (isGroupingType key.Type) && keyDefs |> List.exists (fun (name, _) -> name = m.Name)
                                    | _ -> false
                                if isKeyArg arg && not isKeyPart then
                                    if keyDefs.Length = 1 then
                                        let c = keyNameToOutputAliasMap.[fst keyDefs.[0]]
                                        [ (c, ScalarExpr.Column c) ]
                                    else
                                        keyDefs |> List.map (fun (kName, _) ->
                                            let c = keyNameToOutputAliasMap.[kName]
                                            (c, ScalarExpr.Column c))
                                else
                                    [ (memName, ScalarExpr.Column memName) ])

                        Some(LogicalPlan.Project(afterLateSortPlan, orderedColProjs))

    /// Pure symbolic GroupPartitionSlice builder (window ranking over partitions + slice filter + projection).
    let buildGroupPartitionSlicePlan
        (basePlan: LogicalPlan)
        (keySelector: LambdaExpression)
        (innerStages: LinqStage list)
        (resSelOpt: LambdaExpression option)
        : LogicalPlan option =

        let cols = (SchemaInference.inferPlanSchema basePlan).ColumnNames
        let keyParam = keySelector.Parameters.[0]
        let keyCtx = PipelineStageParser.createContextWithScopeAndCols RowShape.Empty keyParam.Type cols keyParam.Name

        match tryExtractKeyScalars keyCtx keySelector with
        | None -> None
        | Some partitionKeys ->
            let filteredPlan =
                innerStages
                |> List.fold (fun plan stage ->
                    match stage with
                    | LinqStage.Filter l ->
                        let ctx = PipelineStageParser.createContextWithScopeAndCols RowShape.Empty l.Parameters.[0].Type cols l.Parameters.[0].Name
                        match ExprTranslator.tryTranslateToScalar ctx l.Body with
                        | Some pred -> LogicalPlan.Filter(plan, pred)
                        | None -> plan
                    | _ -> plan) basePlan

            let sortInfoOpt =
                innerStages
                |> List.tryPick (function
                    | LinqStage.Sort(l, isDesc, _) ->
                        let ctx = PipelineStageParser.createContextWithScopeAndCols RowShape.Empty l.Parameters.[0].Type cols l.Parameters.[0].Name
                        ExprTranslator.tryTranslateToScalar ctx l.Body
                        |> Option.map (fun s -> s, isDesc)
                    | _ -> None)

            let takeOpt =
                innerStages
                |> List.tryPick (function
                    | LinqStage.Take n -> Some(int64 n)
                    | _ -> None)

            let skipOpt =
                innerStages
                |> List.tryPick (function
                    | LinqStage.Skip n -> Some(int64 n)
                    | _ -> None)

            let rankExprOpt =
                match sortInfoOpt with
                | Some(sortS, isDesc) ->
                    let rankS =
                        ScalarExpr.Function(
                            ScalarFunction.Rank(RankMethod.Ordinal, None),
                            [ sortS; ScalarExpr.Literal(LiteralValue.Bool isDesc) ],
                            LogicalTypes.UInt32
                        )
                    Some(ScalarExpr.Window(rankS, partitionKeys, []))
                | None when takeOpt.IsSome || skipOpt.IsSome ->
                    if not cols.IsEmpty then
                        let col0 = ScalarExpr.Column cols.[0]
                        let cumCountS =
                            ScalarExpr.Function(
                                ScalarFunction.CumCount,
                                [ col0; ScalarExpr.Literal(LiteralValue.Bool false) ],
                                LogicalTypes.UInt32
                            )
                        Some(ScalarExpr.Window(cumCountS, partitionKeys, []))
                    else
                        None
                | _ -> None

            let slicedPlanOpt =
                rankExprOpt
                |> Option.map (fun rankS ->
                    let cond =
                        match skipOpt, takeOpt with
                        | Some skip, Some take ->
                            ScalarExpr.Binary(
                                BinaryOp.And,
                                ScalarExpr.Binary(BinaryOp.Gt, rankS, ScalarExpr.Literal(LiteralValue.Int64 skip)),
                                ScalarExpr.Binary(BinaryOp.LtEq, rankS, ScalarExpr.Literal(LiteralValue.Int64(skip + take)))
                            )
                        | None, Some take ->
                            ScalarExpr.Binary(BinaryOp.LtEq, rankS, ScalarExpr.Literal(LiteralValue.Int64 take))
                        | Some skip, None ->
                            ScalarExpr.Binary(BinaryOp.Gt, rankS, ScalarExpr.Literal(LiteralValue.Int64 skip))
                        | None, None ->
                            ScalarExpr.Literal(LiteralValue.Bool true)
                    LogicalPlan.Filter(filteredPlan, cond))

            let singleKeyColOpt =
                match keySelector.Body with
                | ExtractColumnName col -> Some col
                | MemberAccess(_, m) -> Some m.Name
                | _ -> None

            let keyColBindings =
                match tryExtractMemberBindings keySelector.Body with
                | Some bindings ->
                    bindings
                    |> List.choose (fun (propName, expr) ->
                        match ExpressionPatterns.unwrap expr with
                        | ExtractColumnName col -> Some(propName, col)
                        | MemberAccess(_, m) -> Some(propName, m.Name)
                        | _ -> None)
                | None -> []

            let keyColMap = Map.ofList keyColBindings

            let selectProjsOpt =
                match resSelOpt with
                | Some resSel when resSel.Parameters.Count >= 2 ->
                    let topParam = resSel.Parameters.[1]
                    let baseCtx = PipelineStageParser.createContextWithScopeAndCols RowShape.Empty topParam.Type cols topParam.Name

                    let translateArg (arg: Expression) : ScalarExpr option =
                        let cleanArg = ExpressionPatterns.unwrap arg
                        match cleanArg with
                        | MemberAccess(p, m) when p.NodeType = ExpressionType.Parameter && isGroupingType p.Type && m.Name = "Key" ->
                            singleKeyColOpt |> Option.map ScalarExpr.Column
                        | MemberAccess(MemberAccess(p, k), m) when p.NodeType = ExpressionType.Parameter && k.Name = "Key" ->
                            let colName =
                                if (m.Name = "Item1" || m.Name = "Fst") && keyColBindings.Length > 0 then
                                    snd keyColBindings.[0]
                                elif (m.Name = "Item2" || m.Name = "Snd") && keyColBindings.Length > 1 then
                                    snd keyColBindings.[1]
                                else
                                    keyColMap.TryFind m.Name |> Option.defaultValue m.Name
                            Some(ScalarExpr.Column colName)
                        | MethodCall(m, _, [ MemberAccess(_, k) ]) when (m.Name = "Fst" || m.Name = "fst") && k.Name = "Key" && keyColBindings.Length > 0 ->
                            Some(ScalarExpr.Column(snd keyColBindings.[0]))
                        | MethodCall(m, _, [ MemberAccess(_, k) ]) when (m.Name = "Snd" || m.Name = "snd") && k.Name = "Key" && keyColBindings.Length > 1 ->
                            Some(ScalarExpr.Column(snd keyColBindings.[1]))
                        | MemberAccess(p, m) when p.NodeType = ExpressionType.Parameter && (match p with :? ParameterExpression as pe -> pe.Name = topParam.Name | _ -> false) ->
                            Some(ScalarExpr.Column m.Name)
                        | _ ->
                            ExprTranslator.tryTranslateToScalar baseCtx cleanArg

                    match tryExtractMemberBindings resSel.Body with
                    | Some bindings ->
                        let exprOpts =
                            bindings
                            |> List.choose (fun (name, argExpr) ->
                                translateArg argExpr
                                |> Option.map (fun s -> name, s))
                        if exprOpts.Length = bindings.Length then
                            Some exprOpts
                        else
                            None
                    | None -> None
                | _ -> None

            match slicedPlanOpt, selectProjsOpt with
            | Some slicedPlan, Some projs -> Some(LogicalPlan.Project(slicedPlan, projs))
            | Some slicedPlan, None -> Some slicedPlan
            | None, Some projs -> Some(LogicalPlan.Project(filteredPlan, projs))
            | None, None -> None

    /// Extracts group aggregations and projections from a GroupBy result selector LambdaExpression.
    let tryExtractGroupByResult
        (currentPlan: LogicalPlan)
        (keyExprs: ScalarExpr list)
        (resLam: LambdaExpression)
        : LogicalPlan option =

        let keyParam = resLam.Parameters.[0]
        let groupParamOpt = if resLam.Parameters.Count >= 2 then Some resLam.Parameters.[1] else None

        let isKeyArg (e: Expression) =
            match ExpressionPatterns.unwrap e with
            | :? ParameterExpression as p when p.Name = keyParam.Name -> true
            | MemberAccess(target, _) when
                (match ExpressionPatterns.unwrap target with :? ParameterExpression as p -> p.Name = keyParam.Name | _ -> false) -> true
            | _ -> false

        let tryTranslateGroupExpr (expr: Expression) : (bool * ScalarExpr) option =
            let clean = ExpressionPatterns.unwrap expr
            if isKeyArg clean then
                match clean with
                | MemberAccess(_, m) -> Some(true, ScalarExpr.Column m.Name)
                | _ ->
                    if keyExprs.Length = 1 then Some(true, keyExprs.[0])
                    else None
            else
                match groupParamOpt with
                | Some gp ->
                    let isGroupTarget (e: Expression) =
                        match ExpressionPatterns.unwrap e with
                        | :? ParameterExpression as p -> p.Name = gp.Name
                        | MethodCall(innerM, _, innerArgs) when innerM.Name = "Select" && innerArgs.Length >= 1 ->
                            match ExpressionPatterns.unwrap innerArgs.[0] with
                            | :? ParameterExpression as p -> p.Name = gp.Name
                            | _ -> false
                        | _ -> false

                    match clean with
                    | MethodCall(m, _, args) when args.Length >= 1 && isGroupTarget args.[0] ->
                        match m.Name with
                        | "Count" | "LongCount" when args.Length = 1 ->
                            Some(false, ScalarExpr.Aggregation(AggKind.Len, None, false))
                        | "Count" | "LongCount" when args.Length = 2 ->
                            match args.[1] with
                            | CleanLambda lam ->
                                let ctx = TranslationContext.Entity lam.Parameters.[0].Name
                                ExprTranslator.tryTranslateToScalar ctx lam.Body
                                |> Option.map (fun s -> false, ScalarExpr.Aggregation(AggKind.Sum, Some (ScalarExpr.Cast(s, LogicalTypes.Int64, false)), false))
                            | _ -> None
                        | "Sum" | "Average" | "Mean" | "Min" | "Max" | "Median"
                        | "First" | "FirstOrDefault" | "Last" | "LastOrDefault"
                        | "Std" | "StdDev" | "Var" | "Variance" ->
                            if args.Length = 2 then
                                match args.[1] with
                                | CleanLambda lam ->
                                    let ctx = TranslationContext.Entity lam.Parameters.[0].Name
                                    ExprTranslator.tryTranslateToScalar ctx lam.Body
                                    |> Option.bind (fun s -> ScalarExprOps.translateReduction m s)
                                    |> Option.map (fun s -> false, s)
                                | _ -> None
                            elif args.Length = 1 then
                                match args.[0] with
                                | MethodCall(sm, _, [ _; CleanLambda lam ]) when sm.Name = "Select" ->
                                    let ctx = TranslationContext.Entity lam.Parameters.[0].Name
                                    ExprTranslator.tryTranslateToScalar ctx lam.Body
                                    |> Option.bind (fun s -> ScalarExprOps.translateReduction m s)
                                    |> Option.map (fun s -> false, s)
                                | _ -> None
                            else
                                None
                        | "ToList" | "ToArray" ->
                            Some(false, ScalarExpr.Aggregation(AggKind.List, None, false))
                        | _ -> None
                    | _ ->
                        let ctx = TranslationContext.Entity keyParam.Name
                        ExprTranslator.tryTranslateToScalar ctx clean |> Option.map (fun s -> false, s)
                | None ->
                    let ctx = TranslationContext.Entity keyParam.Name
                    ExprTranslator.tryTranslateToScalar ctx clean |> Option.map (fun s -> false, s)

        let bindingsOpt =
            match ExpressionPatterns.unwrap resLam.Body with
            | :? MemberInitExpression as mie ->
                let b =
                    mie.Bindings
                    |> Seq.choose (function
                        | :? MemberAssignment as ma ->
                            tryTranslateGroupExpr ma.Expression
                            |> Option.map (fun (isK, s) -> ma.Member.Name, isK, s)
                        | _ -> None)
                    |> Seq.toList
                if b.Length = mie.Bindings.Count then Some b else None

            | :? NewExpression as ne when not (isValueConstruction ne) ->
                let names =
                    if not (isNull ne.Members) && ne.Members.Count = ne.Arguments.Count then
                        ne.Members |> Seq.map (fun m -> m.Name) |> Seq.toList
                    elif not (isNull ne.Constructor) then
                        ne.Constructor.GetParameters() |> Seq.map (fun p -> p.Name) |> Seq.toList
                    else
                        []

                let b =
                    ne.Arguments
                    |> Seq.mapi (fun i arg ->
                        let name = if i < names.Length then names.[i] else sprintf "col_%d" i
                        tryTranslateGroupExpr arg |> Option.map (fun (isK, s) -> name, isK, s))
                    |> Seq.toList

                if b |> List.forall Option.isSome then
                    Some(b |> List.map Option.get)
                else
                    None

            | other ->
                tryTranslateGroupExpr other
                |> Option.map (fun (isK, s) -> [ ("value", isK, s) ])

        match bindingsOpt with
        | Some bindings ->
            let aggs =
                bindings
                |> List.choose (fun (name, isKey, s) ->
                    if isKey then None
                    else Some(name, s))

            let groupPlan = LogicalPlan.GroupBy(currentPlan, keyExprs, aggs, None, true)

            let finalProjs =
                bindings
                |> List.map (fun (name, isKey, s) ->
                    if isKey then
                        match s with
                        | ScalarExpr.Column cName -> name, ScalarExpr.Column cName
                        | _ -> name, s
                    else
                        name, ScalarExpr.Column name)

            Some (LogicalPlan.Project(groupPlan, finalProjs))
        | None ->
            None
