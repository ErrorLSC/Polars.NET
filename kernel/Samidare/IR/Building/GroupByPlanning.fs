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
        (plan: LogicalPlan)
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
            Some(ScalarExprOps.typedCount m.ReturnType (ScalarExpr.Aggregation(AggKind.Len, None, false)))

        | MethodCall(m, target, callArgs) when
            isGroupReductionCall target callArgs && targetColExprOpt.IsSome && (ScalarExprOps.translateReduction m targetColExprOpt.Value).IsSome
            ->
            ScalarExprOps.translateReduction m targetColExprOpt.Value

        | _ ->
            let listed =
                tryMatchNestedListAgg argExpr
                |> Option.bind (fun selLambda ->
                    let selParam = selLambda.Parameters.[0]
                    let selCtx = PipelineStageParser.createContextWithScopeAndCols rowShape selParam.Type cols selParam.Name
                    match ColumnResolver.tryResolveColumnNameWithContext selCtx selLambda.Body with
                    | Some cName -> Some(ScalarExpr.Column cName)
                    // An entity of the grouped rows whole (`g.Select(t => t.x).ToList()` of joined rows): its struct.
                    | None when EntityPacking.holdsEntities selLambda.Body -> EntityPacking.tryTranslateMember selCtx plan selLambda.Body
                    | None ->
                        ExprTranslator.tryTranslateToScalar selCtx selLambda.Body
                        |> Option.map (fun value ->
                            // The engine lists a group's rows by itself, but not a constant, which reads none.
                            if (ScalarExprOps.collectColumns value).IsEmpty then
                                ScalarExpr.Function(ScalarFunction.Implode, [ value; ScalarExpr.Literal(LiteralValue.Bool true) ], LogicalTypes.ListOfUnknown)
                            else
                                value))
            // The group's values as a list is an aggregate of its own (`List`), never a bare value among the aggregates.
            listed
            |> Option.map (fun value ->
                if ScalarExprOps.containsAggregation value || (match value with ScalarExpr.Function(ScalarFunction.Implode, _, _) -> true | _ -> false) then value
                else ScalarExpr.Aggregation(AggKind.List, Some value, false))
            |> Option.orElseWith (fun () ->
                AggTranslator.tryTranslateAggWithScalarColAndScope groupParamName scalarColOpt wholeRowStructOpt rowShape argExpr "")

    /// Pure symbolic GroupBy builder powering both single-key and multi-key GroupBy pipelines (C# LINQ & F# QueryBuilder).
    /// Whether an expression reads a part of it under a condition alone.
    let private isConditional (expr: Expression) : bool =
        let found = ref false
        { new ExpressionVisitor() with
            override _.VisitConditional node =
                found.Value <- true
                node :> Expression
            override _.VisitBinary node =
                match node.NodeType with
                | ExpressionType.AndAlso | ExpressionType.OrElse | ExpressionType.Coalesce ->
                    found.Value <- true
                    node :> Expression
                | _ -> base.VisitBinary node }.Visit expr |> ignore
        found.Value

    /// With `isChecked`, an element that a group must have (First after a Where) and has not fails the query, once the groups
    /// that the conditions over them leave out are gone.
    let buildUnifiedGroupByPlan
        (isChecked: bool)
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
                // An entity of the row (`t => t.x`) is no column: wholeRowStructOpt packs it.
                if EntityPacking.holdsEntities el.Body then None else ExprTranslator.tryTranslateToScalar elCtx el.Body)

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
        // An element as one value: a struct of the row's columns, or of what the element selector makes of them.
        let wholeRowStructOpt =
            match ctx.ElemLambdaOpt with
            | None -> ColumnResolver.tryWholeRowStruct keyParam.Type sourceCols |> Option.orElseWith (fun () -> EntityPacking.tryTranslateMember keyCtx basePlan keyParam)
            | Some el ->
                let elParam = el.Parameters.[0]
                let elCtx = PipelineStageParser.createContextWithScopeAndCols rowShape elParam.Type cols elParam.Name
                let valueOf (e: Expression) =
                    match ExpressionPatterns.unwrap e with
                    | :? ParameterExpression -> ColumnResolver.tryWholeRowStruct elParam.Type sourceCols |> Option.orElseWith (fun () -> EntityPacking.tryTranslateMember elCtx basePlan e)
                    | _ -> EntityPacking.tryTranslateMember elCtx basePlan e
                match tryExtractMemberBindings (ExpressionPatterns.unwrap el.Body) with
                | Some members ->
                    let fields = members |> List.map (fun (name, value) -> valueOf value |> Option.map (fun s -> ScalarExpr.Alias(s, name)))
                    if fields |> List.forall Option.isSome then Some(ScalarExpr.Function(ScalarFunction.AsStruct, fields |> List.map Option.get, LogicalType.Unknown)) else None
                | None -> valueOf el.Body

        let translateKeyPart (e: Expression) : ScalarExpr option =
            match ExprTranslator.tryTranslateToScalar keyCtx e with
            | Some s -> Some s
            | None ->
                match e with
                | MemberAccess(:? ParameterExpression as p, mem) when p.Name = keyParam.Name ->
                    Some(ScalarExpr.Column mem.Name)
                // A list written out of objects (an F# list of records; arrays are refused as keys before).
                | _ when (ListTranslator.tryObjectListLiteral (ExpressionPatterns.unwrap e)).IsSome -> EntityPacking.tryTranslateMember keyCtx basePlan e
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
                        | _ -> $"Item{i + 1}")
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
            // A key of one value is a column; an object, also of one member, is its members'.
            let keyIsComposite = keyPairsOpt |> Option.exists (function [ (_, part) ] -> not (obj.ReferenceEquals(part, ctx.KeyLambda.Body)) | _ -> true)

            // What `.Key` is read of: this group, by itself or in a row that holds it, not a group or a pair made of its
            // elements (`g.CountBy(x => x.V).First().Key`, `g.GroupBy(x => x.V).Select(h => h.Key)`).
            let isThisGroup (owner: Expression) : bool =
                let rec isMemberOfRow (e: Expression) =
                    match ExpressionPatterns.unwrap e with
                    | :? ParameterExpression -> true
                    | MemberAccess(inner, _) when not (isNull inner) -> isMemberOfRow inner
                    | _ -> false
                match ExpressionPatterns.unwrap owner with
                | :? ParameterExpression as p -> p.Name = groupParamName
                | MemberAccess(inner, _) when not (isNull inner) -> isMemberOfRow inner
                | _ -> false

            // A part of a composite key, by its name or its position; a property the key's type computes is none.
            let isKeyPartName (name: string) =
                keyDefs |> List.exists (fun (keyName, _) -> keyName = name)
                || name = "Fst" || name = "Snd"
                || (name.StartsWith "Item" && fst (Int32.TryParse(name.Substring 4)))
            let isKeyExpression (e: Expression) : bool =
                let cleanE = ExpressionPatterns.unwrap e
                if isKeyArg cleanE then
                    true
                // A member of a key of one value (`g.Key.Year`) is computed from it.
                elif not keyIsComposite then
                    false
                else
                    match cleanE with
                    | MemberAccess(target, m) when isKeyArg target -> isKeyPartName m.Name
                    | MemberAccess(MemberAccess(p, keyProp), m) when
                        not (isNull p) && p.NodeType = ExpressionType.Parameter && keyProp.Name = "Key" && isThisGroup p
                        ->
                        isKeyPartName m.Name
                    | _ -> false

            // A property the key's type computes (`g.Key.B` where B => A * 2) has no column and no expression to translate.
            let readsComputedKeyMember =
                let mutable found = None
                { new ExpressionVisitor() with
                    override _.VisitMember(node: MemberExpression) =
                        match node with
                        | MemberAccess(MemberAccess(owner, k), m) when
                            keyIsComposite && k.Name = "Key" && isThisGroup owner && not (isKeyPartName m.Name) && found.IsNone
                            ->
                            found <- Some(m.DeclaringType.Name, m.Name)
                        | _ -> ()
                        base.VisitMember node }.Visit projBody |> ignore
                match found with
                | Some(keyType, memberName) ->
                    let parts = keyDefs |> List.map (fun (name, _) -> $"g.Key.{name}") |> String.concat ", "
                    CompilationScope.Current.FallbackReason <-
                        Some $"g.Key.{memberName} is a property {keyType} computes, not a part of the key ({parts}): compute it from the parts in the query, or select g.Key and read {memberName} after it."
                    true
                | None -> false

            let memberBindingsOpt =
                if readsComputedKeyMember then None else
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
                                | MemberAccess(MemberAccess(owner, k), m) when keyIsComposite && k.Name = "Key" && isThisGroup owner ->
                                    if m.Name = origKeyName then Some memName
                                    elif m.Name = $"Item{keyIdx + 1}" || (m.Name = "Fst" && keyIdx = 0) || (m.Name = "Snd" && keyIdx = 1) then Some memName
                                    else None
                                | MemberAccess(p, m) when keyIsComposite && isKeyArg p ->
                                    if m.Name = origKeyName then Some memName
                                    elif m.Name = $"Item{keyIdx + 1}" || (m.Name = "Fst" && keyIdx = 0) || (m.Name = "Snd" && keyIdx = 1) then Some memName
                                    else None
                                | _ when isKeyArg arg && not keyIsComposite -> Some memName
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
                        | ExtractColumnName c when not (EntityPacking.holdsEntities el.Body) -> Some c
                        | _ -> None
                    | None ->
                        PipelineStageParser.tryGetScalarColumnNameFromCols keyParam.Type cols

                let targetColExprOpt =
                    elemExprOpt |> Option.orElse (scalarColOpt |> Option.map ScalarExpr.Column)

                let tryResolveKeyPropertyCol (e: Expression) : string option =
                    let cleanE = ExpressionPatterns.unwrap e
                    match cleanE with
                    | MemberAccess(owner, m) when m.Name = "Key" && not keyIsComposite && isThisGroup owner ->
                        Some keyNameToOutputAliasMap.[fst keyDefs.[0]]
                    | MemberAccess(MemberAccess(owner, k), m) when keyIsComposite && k.Name = "Key" && isThisGroup owner ->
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
                        // A member that is no part of the key (a property the key's type computes) has no column.
                        | _ -> keyNameToOutputAliasMap.TryFind m.Name
                    | MemberAccess(p, m) when keyIsComposite && isKeyArg p ->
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
                        // A member that is no part of the key (a property the key's type computes) has no column.
                        | _ -> keyNameToOutputAliasMap.TryFind m.Name
                    | _ when isKeyArg cleanE && not keyIsComposite ->
                        Some keyNameToOutputAliasMap.[fst keyDefs.[0]]
                    | _ -> None

                /// A parameter that stands for the group key, rewritten as a reference to the key column.
                /// Inside a larger expression a grouping parameter is its rows (g.Distinct().Count()), never its key.
                let tryKeyColumnParameter (node: ParameterExpression) : Expression option =
                    if isGroupingType node.Type then
                        None
                    else
                        tryResolveKeyPropertyCol node
                        |> Option.map (fun colName -> Expression.Parameter(node.Type, $"__key_col_{colName}") :> Expression)

                let tryTranslateDerivedKeyExpr (rawArgExpr: Expression) : ScalarExpr option =
                    let rewritten =
                        { new ExpressionVisitor() with
                            override _.VisitMember(node: MemberExpression) =
                                match tryResolveKeyPropertyCol node with
                                | Some colName ->
                                    Expression.Parameter(node.Type, $"__key_col_{colName}") :> Expression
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
                let innerKeyColumn (index: int) = $"__group_key_value_{index}"
                let rewriteInnerKeys (expr: Expression) : Expression =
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
                                if keyIsComposite then node :> Expression else placeholder node.Type 0
                            elif keyIsComposite && not (isNull node.Expression) && isKey node.Expression then
                                match partIndex node.Member.Name with
                                | Some index -> placeholder node.Type index
                                | None -> node :> Expression
                            else base.VisitMember node
                        override _.VisitParameter(node: ParameterExpression) =
                            if bound.Count > 0 && not keyIsComposite && isKey node then placeholder node.Type 0 else node :> Expression
                    }.Visit expr
                let withInnerKeys (scalar: ScalarExpr) : ScalarExpr =
                    let values = keyDefs |> List.mapi (fun index (_, value) -> innerKeyColumn index, value) |> Map.ofList
                    ScalarExprOps.substitute values.TryFind scalar

                let tryTranslateCheckedAgg (rawArgExpr: Expression) : ScalarExpr option =
                    let translate expr =
                        tryTranslateGroupByAggScalar
                            groupParamName
                            targetColExprOpt
                            scalarColOpt
                            wholeRowStructOpt
                            effectiveRowShape
                            basePlan
                            cols
                            expr
                    let rewritten = rewriteInnerKeys rawArgExpr
                    if obj.ReferenceEquals(rewritten, rawArgExpr) then
                        translate rawArgExpr
                    else
                        translate rewritten
                        |> Option.map withInnerKeys
                        |> Option.orElseWith (fun () -> translate rawArgExpr)

                let tryTranslateSingleAgg = tryTranslateCheckedAgg >> Option.map ScalarExprOps.withoutCountChecks

                // The checks of a result member's value: the column of what is counted, the count, and its range.
                let countChecks = ResizeArray<string * string * ScalarExpr * CountCheck>()
                let addChecks (memberName: string) (value: ScalarExpr) =
                    if isChecked && CompilationScope.Current.Backend.SupportsAssertions then
                        for count, check in ScalarExprOps.countChecks (RaisingGuards.ofExpr value) do
                            countChecks.Add(memberName, $"__group_count_{countChecks.Count}", count, check)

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
                            let colName = $"__win_agg_{windowAggs.Count}"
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
                                        Expression.Parameter(node.Type, $"__key_col_{colName}") :> Expression
                                    | None ->
                                        base.Visit node
                                | None ->
                                    base.Visit node
                        override _.VisitMethodCall(node: MethodCallExpression) =
                            if isGroupAggCall node then
                                match findOrAddWindowAgg node with
                                | Some colName ->
                                    Expression.Parameter(node.Type, $"__key_col_{colName}") :> Expression
                                | None ->
                                    base.VisitMethodCall node
                            else
                                base.VisitMethodCall node
                        override _.VisitMember(node: MemberExpression) =
                            match tryResolveKeyPropertyCol node with
                            | Some colName ->
                                Expression.Parameter(node.Type, $"__key_col_{colName}") :> Expression
                            | None ->
                                match findOrAddWindowAgg node with
                                | Some colName ->
                                    Expression.Parameter(node.Type, $"__key_col_{colName}") :> Expression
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
                        match tryTranslateCheckedAgg argExpr with
                        | Some aggS ->
                            addChecks colName aggS
                            Choice1Of3(colName, ScalarExprOps.withoutCountChecks aggS)
                        | None ->
                            match tryTranslatePostGroupExpr None argExpr with
                            | Some derivedS ->
                                // What it is computed from is there, unless a condition decides whether it is read.
                                if not (isConditional argExpr) then
                                    let read = ScalarExprOps.collectColumns derivedS
                                    for aggregate, column, _ in List.ofSeq windowAggs do
                                        if read.Contains column then tryTranslateCheckedAgg aggregate |> Option.iter (addChecks colName)
                                Choice2Of3(colName, derivedS)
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
                                let colName = $"__having_agg_{extraHavingAggs.Count}"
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
                        | Unary(op, inner) ->
                            OperatorAndUdfTranslator.translateUnaryExpr (fun _ e -> translateHaving e) TranslationContext.Empty op inner expr.Type
                            |> Option.orElseWith (fun () -> tryTranslatePostGroupExpr (Some derivedKeyColMap) expr)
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
                        let sortStages = fuseSortPairs ctx.SortStages @ fuseSortPairs ctx.EarlierSorts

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

                        let translatedSorts =
                            sortStages
                            |> List.map (fun (sortLambda, isDesc, nullsLast) ->
                                sortLambda,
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

                        // An order that does not translate is none to leave out.
                        if translatedSorts |> List.exists (snd >> Option.isNone) then None else

                        let allSortOrders = translatedSorts |> List.collect (fun (sortLambda, order) -> expandSort sortLambda order)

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
                            @ (countChecks |> Seq.map (fun (_, column, count, _) -> column, count) |> Seq.toList)

                        // A key the engine computes without reading a column (a list operation over constants that .NET
                        // could not evaluate before, as it throws) is one value, which a grouping of no rows would take
                        // for one group: it is a column of the rows first, as many as they are.
                        let rec readsRow (e: ScalarExpr) =
                            match e with
                            | ScalarExpr.Column c -> c <> ""
                            | ScalarExpr.OuterColumn _ | ScalarExpr.Subquery _ -> true
                            | _ -> ScalarExprOps.children e |> List.exists readsRow
                        let keyBase, groupKeys =
                            let unread =
                                keyAliasedExprs
                                |> List.mapi (fun i key ->
                                    match key with
                                    | ScalarExpr.Alias(value, name) when (match value with ScalarExpr.Literal _ -> false | _ -> not (readsRow value)) ->
                                        Some($"__group_key_unread_{i}", value, name)
                                    | _ -> None)
                            if unread |> List.forall Option.isNone then
                                basePlan, keyAliasedExprs
                            else
                                LogicalPlan.WithColumns(basePlan, unread |> List.choose (Option.map (fun (column, value, _) -> column, value))),
                                List.map2 (fun key made -> match made with Some(column, _, name) -> ScalarExpr.Alias(ScalarExpr.Column column, name) | None -> key) keyAliasedExprs unread
                        let groupPlan = LogicalPlan.GroupBy(keyBase, groupKeys, allAggs, None, true)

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
                                                { Fresh = scope.FreshName; SupportsAssertions = scope.Backend.SupportsAssertions; CanonicalSlot = Passes.Decorrelation.slotsAlike (fun () -> match scope.Sources with Some sources -> sources () | None -> [||]) }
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
                                    | MemberAccess(key, m) when keyIsComposite ->
                                        not (isNull key) && not (isGroupingType key.Type) && keyDefs |> List.exists (fun (name, _) -> name = m.Name)
                                    | _ -> false
                                if isKeyArg arg && not isKeyPart then
                                    let parts = keyDefs |> List.map (fun (name, _) -> name, keyNameToOutputAliasMap.[name])
                                    // A row that carries the group itself (F#'s `let`) is read for its key's columns.
                                    if keyIsComposite && not (isGroupingType arg.Type) && not (obj.ReferenceEquals(arg, ExpressionPatterns.unwrap projBody)) then
                                        // A member of the result: the object, its members named as its type names them.
                                        let isTuple = typeof<Runtime.CompilerServices.ITuple>.IsAssignableFrom arg.Type
                                        let fields = parts |> List.mapi (fun i (name, column) -> ScalarExpr.Alias(ScalarExpr.Column column, (if isTuple then $"Item{i + 1}" else name)))
                                        [ (memName, ScalarExpr.Function(ScalarFunction.AsStruct, fields, LogicalType.Unknown)) ]
                                    else
                                        parts |> List.map (fun (name, column) -> (if keyIsComposite then name else column), ScalarExpr.Column column)
                                else
                                    let value =
                                        countChecks
                                        |> Seq.filter (fun (name, _, _, _) -> name = memName)
                                        |> Seq.fold
                                            (fun value (_, column, _, check) ->
                                                ScalarExpr.Function(ScalarFunction.AssertCount check, [ ScalarExpr.Column column; value; ScalarExprOps.unguarded ], LogicalType.Unknown))
                                            (ScalarExpr.Column memName)
                                    [ (memName, value) ])

                        Some(LogicalPlan.Project(afterLateSortPlan, orderedColProjs))
