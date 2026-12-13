namespace Kaminari.Samidare.IR

open System
open System.Reflection
open System.Linq.Expressions
open Kaminari.Samidare
open Kaminari.Samidare.IR.TransparentScopes
open Kaminari.Samidare.IR.ProjectionExtraction
open Kaminari.Samidare.IR.GroupJoinAndZipPlanning
open Kaminari.Samidare.IR.StageContext
open Kaminari.Sazanami.Marshalling

/// Join stages: equi joins, group joins, cross joins and as-of joins.
/// Each handler compiles one stage onto the query state and continues with the remaining stages.
module internal JoinStages =

    /// The first of `base`, `base2`, `base3`, ... that gives none of the right's columns a name the left has.
    let private uniqueJoinSuffix (baseSuffix: string) (leftColSet: Set<string>) (rightCols: string list) =
        let rec find (cnt: int) =
            let candidate = if cnt = 1 then baseSuffix else sprintf "%s%d" baseSuffix cnt
            if rightCols |> List.exists (fun rc -> leftColSet.Contains(rc + candidate)) then find (cnt + 1) else candidate
        find 1

    /// True when every member of a result selector is a path over its parameters (a parameter, a member chain,
    /// or a nested tuple / anonymous row of such paths). Downstream stages resolve such a row through its path
    /// scopes even when it cannot be projected as columns here (F# AnonymousObject rows, for instance).
    let private isPathOnlySelector (resSel: LambdaExpression) =
        let names = resSel.Parameters |> Seq.map (fun p -> p.Name) |> Set.ofSeq
        let rec isPath (e: Expression) =
            match ExpressionPatterns.unwrap e with
            | :? ParameterExpression as p -> names.Contains p.Name
            | MemberAccess(target, _) when not (isNull target) -> isPath target
            | :? NewExpression as ne when ScopeNavigation.isTupleOrAnonType ne.Type -> ne.Arguments |> Seq.forall isPath
            | _ -> false
        match tryExtractMemberBindings resSel.Body with
        | Some bindings -> bindings |> List.forall (snd >> isPath)
        | None -> isPath resSel.Body

    /// Whether the rows of a result selector may be left to their paths: all its members are paths, or those that are not
    /// (F# rows carry the groups and the `let`s of the steps before) are read by no later stage, up to one that makes
    /// other rows. A stage that takes the row whole reads them all.
    let private keepsRowPaths (resSel: LambdaExpression) (tail: LinqStage list) =
        isPathOnlySelector resSel
        || (let rowType = resSel.ReturnType
            let computed =
                tryExtractMemberBindings resSel.Body
                |> Option.defaultValue []
                |> List.choose (fun (name, e) -> if isPathOnlySelector (Expression.Lambda(e, resSel.Parameters)) then None else Some name)
                |> Set.ofList
            let mutable isRead = false
            let visitor =
                { new ExpressionVisitor() with
                    override this.Visit(node) =
                        match node with
                        | null -> null
                        | MemberAccess(target, m) when not (isNull target) && target.Type = rowType ->
                            if computed.Contains m.Name then isRead <- true
                            match target with
                            | :? ParameterExpression -> node
                            | MemberAccess(inner, _) when not (isNull inner) ->
                                this.Visit inner |> ignore
                                node
                            | _ ->
                                isRead <- true
                                node
                        | :? ParameterExpression as p when p.Type = rowType ->
                            isRead <- true
                            node
                        | _ when node.Type = rowType && not (node :? LambdaExpression) ->
                            isRead <- true
                            node
                        | _ -> base.Visit node
                    // The parameters a lambda declares are no reading of them.
                    override this.VisitLambda<'T>(node: Expression<'T>) =
                        this.Visit node.Body |> ignore
                        node :> Expression }
            let lambdasOf =
                function
                | LinqStage.Filter l | LinqStage.Project l | LinqStage.TakeWhile l | LinqStage.SkipWhile l | LinqStage.Sort(l, _, _)
                | LinqStage.GroupByKey l -> Some [ l ]
                | LinqStage.GroupByWithResult(k, r) -> Some [ k; r ]
                | LinqStage.GroupByWithElementAndResult(k, e, r) -> Some [ k; e; r ]
                | LinqStage.Join(_, _, outerKey, _, Some r) | LinqStage.GroupJoin(_, _, outerKey, _, Some r) -> Some [ outerKey; r ]
                | LinqStage.CrossJoin(_, Some r) -> Some [ r ]
                | LinqStage.Explode(c, Some r) -> Some [ c; r ]
                | LinqStage.Take _ | LinqStage.Skip _ | LinqStage.TakeLast _ | LinqStage.SkipLast _ | LinqStage.Reverse -> Some []
                | _ -> None
            let lambdas = tail |> List.map lambdasOf
            let makesOtherRows = tail |> List.exists (function LinqStage.Project _ | LinqStage.GroupByWithElementAndResult _ -> true | _ -> false)
            makesOtherRows
            && lambdas |> List.forall Option.isSome
            && (for l in lambdas |> List.collect Option.get do visitor.Visit l |> ignore
                not isRead))

    /// Splits a join result selector `(o, i) => body` that cannot be projected natively into a transparent
    /// `(o, i) => (o, i)` join followed by `t => body[o := t.Item1, i := t.Item2]`. The projection stage then
    /// runs it natively where it can and as a client map otherwise, instead of the selector being dropped.
    let private splitResultSelector (resSel: LambdaExpression) : LambdaExpression * LambdaExpression =
        let o, i = resSel.Parameters.[0], resSel.Parameters.[1]
        let tupleType = typedefof<ValueTuple<_, _>>.MakeGenericType(o.Type, i.Type)
        let tupleSel = Expression.Lambda(Expression.New(tupleType.GetConstructor([| o.Type; i.Type |]), o, i), [| o; i |])
        let row = Expression.Parameter(tupleType, "__joinRow")
        let item1 = Expression.Field(row, "Item1") :> Expression
        let item2 = Expression.Field(row, "Item2") :> Expression
        let body =
            { new ExpressionVisitor() with
                override _.VisitParameter(p: ParameterExpression) =
                    if obj.ReferenceEquals(p, o) then item1
                    elif obj.ReferenceEquals(p, i) then item2
                    else p :> Expression
            }.Visit(resSel.Body)
        tupleSel, Expression.Lambda(body, [| row |])

    /// The (column, default) pairs an unmatched value-type side of an outer join must read as `default(T)`:
    /// its non-nullable value members, or its single column for a scalar element. Reference and Nullable
    /// members stay null, as in LINQ. Empty when the side is not a non-nullable value type, or when a default
    /// has no literal form.
    let private valueSideDefaults (sideType: Type) (sideCols: string list) : (string * ScalarExpr) list =
        let isPlainValueType (t: Type) = t.IsValueType && isNull (Nullable.GetUnderlyingType t)
        let defaultOf (t: Type) =
            match tryToLiteral (Activator.CreateInstance t) t, LogicalTypes.tryOfClrType t with
            | Some lit, Some lt -> Some(ScalarExpr.Cast(lit, lt, false))
            | _ -> None
        if not (isPlainValueType sideType) then
            []
        elif ClrTypeHelper.IsSupportedSimpleType sideType then
            match sideCols, defaultOf sideType with
            | [ col ], Some d -> [ col, d ]
            | _ -> []
        else
            let cols = Set.ofList sideCols
            ClrTypeHelper.GetModelProperties sideType
            |> Array.toList
            |> List.choose (fun (p: PropertyInfo) ->
                if cols.Contains p.Name && isPlainValueType p.PropertyType then
                    defaultOf p.PropertyType |> Option.map (fun d -> p.Name, d)
                else
                    None)

    /// LINQ yields `default(T)` for the unmatched side of an outer join when T is a struct, so its
    /// non-nullable value members read as 0 / false / ... rather than null. Each such side gets a marker
    /// column before the join; after it, a member is `marker is null ? default : member`. The marker, not
    /// a null test on the member, decides: a matched row's own null still reaches strict materialization.
    let private foldUnmatchedValueSides
        (left: LogicalPlan)
        (right: LogicalPlan)
        (leftDefaults: (string * ScalarExpr) list)
        (rightDefaults: (string * ScalarExpr) list)
        (rightPhysical: string -> string)
        (buildJoin: LogicalPlan -> LogicalPlan -> LogicalPlan)
        : LogicalPlan =
        if leftDefaults.IsEmpty && rightDefaults.IsEmpty then
            buildJoin left right
        else
            let taken =
                (SchemaInference.inferPlanSchema left).ColumnNames @ (SchemaInference.inferPlanSchema right).ColumnNames
                |> Set.ofList
            let rec fresh (name: string) (n: int) =
                let candidate = if n = 0 then name else sprintf "%s%d" name n
                if taken.Contains candidate then fresh name (n + 1) else candidate
            let leftMarker = fresh "__outer_matched" 0
            let rightMarker = fresh "__inner_matched" 0
            let mark (plan: LogicalPlan) (defaults: _ list) marker =
                if defaults.IsEmpty then plan
                else LogicalPlan.WithColumns(plan, [ marker, ScalarExpr.Literal(LiteralValue.Bool true) ])
            let joined = buildJoin (mark left leftDefaults leftMarker) (mark right rightDefaults rightMarker)
            let folded marker (defaults: (string * ScalarExpr) list) physical =
                defaults
                |> List.map (fun (col, d) ->
                    let c = physical col
                    c, (c, ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, ScalarExpr.Column marker), d, ScalarExpr.Column c)))
            let replacements =
                folded leftMarker leftDefaults id @ folded rightMarker rightDefaults rightPhysical |> Map.ofList
            let markers = Set.ofList [ leftMarker; rightMarker ]
            let projections =
                (SchemaInference.inferPlanSchema joined).ColumnNames
                |> List.filter (markers.Contains >> not)
                |> List.map (fun c -> replacements |> Map.tryFind c |> Option.defaultValue (c, ScalarExpr.Column c))
            LogicalPlan.Project(joined, projections)

    /// Join (inner, left, right, full) on key selectors. `keyShape` is the shape of the rows the outer key selector reads,
    /// `rowShape` that of the rows the result selector does: they differ where a group join is flattened.
    let rec private joinOver (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (keyShape: RowShape) (rowShape: RowShape) (tail: LinqStage list) (methodInfo: MethodInfo) (innerExpr: Expression) (outerKey: LambdaExpression) (innerKey: LambdaExpression) (resSelOpt: LambdaExpression option) : CompiledLogicalQuery =
        match env.ResolveSequence innerExpr with
        | Some rightPlan ->
            let isRightJoin = methodInfo.Name = "RightJoin"
            let how =
                match methodInfo.Name with
                | "RightJoin"
                | "LeftJoin"
                | "GroupJoin" -> JoinKind.Left
                | "FullJoin" -> JoinKind.Full
                | "SemiJoin" -> JoinKind.Semi
                | "AntiJoin" -> JoinKind.Anti
                | _ -> JoinKind.Inner

            let leftCols = (SchemaInference.inferPlanSchema state.Plan).ColumnNames
            let rightCols = (SchemaInference.inferPlanSchema rightPlan).ColumnNames
            let leftColSet = Set.ofList leftCols

            let baseSuffix = if isRightJoin then LinqConstants.DefaultLeftSuffix else LinqConstants.DefaultRightSuffix
            let uniqueSuffix = uniqueJoinSuffix baseSuffix leftColSet rightCols

            let outerParam = outerKey.Parameters.[0]
            let innerParam = innerKey.Parameters.[0]
            let leftCtx = PipelineStageParser.createContextWithScopeAndCols keyShape outerParam.Type leftCols outerParam.Name
            let rightCtx = PipelineStageParser.createContextWithScopeAndCols RowShape.Empty innerParam.Type rightCols innerParam.Name

            match tryExtractKeyScalars leftCtx outerKey, tryExtractKeyScalars rightCtx innerKey with
            | Some leftKeys, Some rightKeys when leftKeys.Length = rightKeys.Length ->
                // A pair compared twice (`new { A = x.C, B = x.C }`) is one key: the engine takes no column twice.
                let leftKeys, rightKeys = List.zip leftKeys rightKeys |> List.distinct |> List.unzip
                // The side(s) an outer join may leave unmatched: their value-type entities fold to default(T).
                let outerNullable, innerNullable =
                    match methodInfo.Name with
                    | "LeftJoin" -> false, true
                    | "RightJoin" -> true, false
                    | "FullJoin" -> true, true
                    | _ -> false, false
                let outerDefaults =
                    if outerNullable && rowShape.IsEmpty then valueSideDefaults outerParam.Type leftCols else []
                let innerDefaults = if innerNullable then valueSideDefaults innerParam.Type rightCols else []
                let joinPlan =
                    if isRightJoin then
                        let rightColSet = Set.ofList rightCols
                        foldUnmatchedValueSides rightPlan state.Plan innerDefaults outerDefaults
                            (fun c -> if rightColSet.Contains c then c + uniqueSuffix else c)
                            (fun l r -> LogicalPlan.Join(l, r, rightKeys, leftKeys, how, Some uniqueSuffix, JoinKeyCoalescing.KeepBoth, false, true))
                    else
                        foldUnmatchedValueSides state.Plan rightPlan outerDefaults innerDefaults
                            (fun c -> if leftColSet.Contains c then c + uniqueSuffix else c)
                            (fun l r -> LogicalPlan.Join(l, r, leftKeys, rightKeys, how, Some uniqueSuffix, JoinKeyCoalescing.KeepBoth, false, true))

                let leftScope = outerKey.Parameters.[0].Name
                let rightScope =
                    match resSelOpt with
                    | Some resSel when resSel.Parameters.Count >= 2 -> resSel.Parameters.[1].Name
                    | _ -> innerKey.Parameters.[0].Name

                let updatedRowShape =
                    PipelineStageParser.updateJoinRowShape rowShape leftScope (List.toArray leftCols) rightScope (List.toArray rightCols) uniqueSuffix isRightJoin
                    |> aliasResultSelectorScopes (if rowShape.IsEmpty then Some leftScope else None) rightScope resSelOpt
                // Downstream stages see the result row; the concrete selector itself reads the joined sides.
                let rowRowShape = joinResultScopes rowShape updatedRowShape leftScope rightScope resSelOpt

                match resSelOpt with
                | TransparentOrNoResSelector ->
                    continueWith { state with Plan = joinPlan } rowRowShape tail
                | ConcreteResSelector resSel ->
                    let postJoinCols = (SchemaInference.inferPlanSchema joinPlan).ColumnNames
                    let pLeft = resSel.Parameters.[0]
                    let pRight = resSel.Parameters.[1]
                    let resCtx =
                        if not updatedRowShape.IsEmpty then
                            TranslationContext.ScopedEntity([ pLeft.Name; pRight.Name ], updatedRowShape, postJoinCols)
                        else
                            TranslationContext.BinaryJoin(pLeft.Name, pRight.Name, leftColSet, uniqueSuffix)
                    let splitSelector (plan: LogicalPlan) =
                        if keepsRowPaths resSel tail then
                            continueWith { state with Plan = plan } rowRowShape tail
                        else
                            let tupleSel, proj = splitResultSelector resSel
                            joinOver env continueWith state keyShape rowShape (LinqStage.Project proj :: tail) methodInfo innerExpr outerKey innerKey (Some tupleSel)

                    let irPlan =
                        tryWithSubqueries
                            resSel.Body
                            (fun () -> tryExtractJoinProjections resCtx joinPlan pLeft pRight leftCols rightCols uniqueSuffix isRightJoin resSel.Body)
                            (fun projs -> LogicalPlan.Project(joinPlan, projs))
                    match irPlan with
                    | Some plan -> continueWith { state with Plan = plan } RowShape.Empty tail
                    | None ->
                    match tryExtractJoinProjections resCtx joinPlan pLeft pRight leftCols rightCols uniqueSuffix isRightJoin resSel.Body with
                    | Some projs -> continueWith { state with Plan = LogicalPlan.Project(joinPlan, projs) } RowShape.Empty tail
                    | None -> splitSelector joinPlan
            | _ ->
                continueWith (fallback state) rowShape tail
        | None ->
            continueWith (fallback state) rowShape tail

    /// Join (inner, left, right, full) on key selectors.
    let join (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (methodInfo: MethodInfo) (innerExpr: Expression) (outerKey: LambdaExpression) (innerKey: LambdaExpression) (resSelOpt: LambdaExpression option) : CompiledLogicalQuery =
        joinOver env continueWith state rowShape rowShape tail methodInfo innerExpr outerKey innerKey resSelOpt

    /// The operators applied to a group join's group before DefaultIfEmpty, in
    /// `g.Where(p1)...Where(pn).Select(s).DefaultIfEmpty(d)`. All parts are optional except DefaultIfEmpty.
    type private GroupSequenceOps =
        {
            Filters: LambdaExpression list
            Selector: LambdaExpression option
            DefaultValue: Expression option
        }

    /// True when a lambda reads only its own parameters (and constants), so it can run on the inner side alone.
    let private isSelfContained (lam: LambdaExpression) =
        let declared = System.Collections.Generic.HashSet<ParameterExpression>(lam.Parameters)
        let used = System.Collections.Generic.HashSet<ParameterExpression>()
        { new ExpressionVisitor() with
            override _.VisitLambda<'T>(node: Expression<'T>) =
                // Parameters of nested lambdas are their own.
                for p in node.Parameters do declared.Add p |> ignore
                base.VisitLambda node
            override _.VisitParameter(p: ParameterExpression) =
                used.Add p |> ignore
                p :> Expression
        }.Visit(lam.Body) |> ignore
        used |> Seq.forall declared.Contains

    /// Decomposes `g.Where(..)*.Select(..)?.DefaultIfEmpty(d?)` over the group reference. Returns None for any other
    /// shape, or when a filter or selector reads the outer row (a correlated filter is not a pre-join filter).
    let private tryDecomposeGroupSequence (body: Expression) : GroupSequenceOps option =
        let rec walk (e: Expression) (filters: LambdaExpression list) (selector: LambdaExpression option) =
            match ExpressionPatterns.unwrap e with
            | MethodCall(m, null, [ src; StripQuotes(:? LambdaExpression as lam) ]) when
                m.Name = "Select" && lam.Parameters.Count = 1 && selector.IsNone && filters.IsEmpty && isSelfContained lam ->
                walk src filters (Some lam)
            | MethodCall(m, null, [ src; StripQuotes(:? LambdaExpression as lam) ]) when
                m.Name = "Where" && lam.Parameters.Count = 1 && isSelfContained lam ->
                walk src (lam :: filters) selector
            | MemberAccess _
            | :? ParameterExpression -> Some(filters, selector)
            | _ -> None

        match ExpressionPatterns.unwrap body with
        | MethodCall(m, null, src :: rest) when m.Name = "DefaultIfEmpty" && rest.Length <= 1 ->
            walk src [] None
            |> Option.map (fun (filters, selector) ->
                { Filters = filters; Selector = selector; DefaultValue = List.tryHead rest })
        | _ -> None

    /// Applies group filters to the inner sequence of a group join, so they run before the join.
    let private filterInner (innerExpr: Expression) (innerType: Type) (filters: LambdaExpression list) : Expression =
        let queryableType = typedefof<System.Linq.IQueryable<_>>.MakeGenericType innerType
        filters
        |> List.fold (fun (acc: Expression) pred ->
            if queryableType.IsAssignableFrom acc.Type then
                let where = (typeof<System.Linq.Queryable>.GetMethods() |> Array.find (fun mi -> mi.Name = "Where" && mi.GetParameters().[1].ParameterType.GetGenericArguments().[0].GetGenericArguments().Length = 2)).MakeGenericMethod innerType
                Expression.Call(where, acc, Expression.Quote pred) :> Expression
            else
                let where = (typeof<System.Linq.Enumerable>.GetMethods() |> Array.find (fun mi -> mi.Name = "Where" && mi.GetParameters().[1].ParameterType.GetGenericArguments().Length = 2)).MakeGenericMethod innerType
                Expression.Call(where, acc, pred) :> Expression) innerExpr

    /// Rewrites the flattening selector `(row, x) => body` into `(row, r) => body[x := r == null ? d : s(r)]`, where
    /// r is the (possibly null-extended) inner element: LINQ yields DefaultIfEmpty's value for a group with no match.
    let private tryInlineGroupSelector (resSel: LambdaExpression) (innerType: Type) (ops: GroupSequenceOps) : LambdaExpression option =
        let xParam = resSel.Parameters.[1]
        match ops.Selector, ops.DefaultValue with
        | None, None -> Some resSel
        | _ when innerType.IsValueType -> None
        | _ ->
            let rParam = Expression.Parameter(innerType, xParam.Name)
            let valueExpr =
                match ops.Selector with
                | Some sel ->
                    { new ExpressionVisitor() with
                        override _.VisitParameter(p: ParameterExpression) = if obj.ReferenceEquals(p, sel.Parameters.[0]) then rParam :> Expression else p :> Expression
                    }.Visit(sel.Body)
                | None -> rParam :> Expression
            let defaultExpr =
                match ops.DefaultValue with
                | Some d when d.Type = valueExpr.Type -> d
                | Some d -> Expression.Convert(d, valueExpr.Type) :> Expression
                | None ->
                    let t = valueExpr.Type
                    Expression.Constant((if t.IsValueType then Activator.CreateInstance t else null), t) :> Expression
            let elementExpr =
                Expression.Condition(Expression.Equal(rParam, Expression.Constant(null, innerType)), defaultExpr, valueExpr) :> Expression
            let newBody =
                { new ExpressionVisitor() with
                    override _.VisitParameter(p: ParameterExpression) = if obj.ReferenceEquals(p, xParam) then elementExpr else p :> Expression
                }.Visit(resSel.Body)
            Some(Expression.Lambda(newBody, [| resSel.Parameters.[0]; rParam |]))

    /// GroupJoin.
    let groupJoin (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (m: MethodInfo) (innerExpr: Expression) (outerKey: LambdaExpression) (innerKey: LambdaExpression) (resSelOpt: LambdaExpression option) : CompiledLogicalQuery =
        match tail with
        | LinqStage.Explode(collSelector, explodeResSelOpt) :: nextTail when (tryExtractDefaultIfEmpty collSelector.Body).IsSome ->
            let innerType = innerKey.Parameters.[0].Type
            // The group's Where filters run on the inner side before the join, and its Select (and the
            // DefaultIfEmpty value) is inlined into the flattening selector. Any other shape is not translated.
            let rewritten =
                match tryDecomposeGroupSequence collSelector.Body with
                | Some ops when ops.Filters.IsEmpty && ops.Selector.IsNone && ops.DefaultValue.IsNone ->
                    Some(innerExpr, explodeResSelOpt)
                | Some ops ->
                    match explodeResSelOpt with
                    | Some resSel ->
                        tryInlineGroupSelector resSel innerType ops
                        |> Option.map (fun newSel -> filterInner innerExpr innerType ops.Filters, Some newSel)
                    | None -> None
                | None -> None
            match rewritten with
            | None -> continueWith (fallback state) rowShape tail
            | Some(innerExpr, explodeResSelOpt) ->
                let effResSelOpt = explodeResSelOpt |> Option.orElse resSelOpt
                // The flattening selector reads the group join's row (outer, group), not the outer
                // entity: that row's members holding the outer side become its path scopes.
                let groupRowRowShape =
                    match explodeResSelOpt, resSelOpt with
                    | Some _, Some groupSel when groupSel.Parameters.Count >= 2 ->
                        let cols = (SchemaInference.inferPlanSchema state.Plan).ColumnNames
                        let sides = [ groupSel.Parameters.[0].Name, EntityPacking.rowSideOf rowShape cols ]
                        tryExtractMemberBindings groupSel.Body
                        |> Option.bind (EntityPacking.tryReshapeRow rowShape sides)
                        |> Option.defaultValue rowShape
                    | _ -> rowShape
                joinOver env continueWith state rowShape groupRowRowShape nextTail m innerExpr outerKey innerKey effResSelOpt
        | LinqStage.Project projLambda :: nextTail when resSelOpt.IsNone ->
            let outerType, innerType = outerKey.Parameters.[0].Type, innerKey.Parameters.[0].Type
            let desugaredResSel = PipelineStageParser.desugarGroupJoinProject projLambda outerType innerType
            continueWith state rowShape (LinqStage.GroupJoin(m, innerExpr, outerKey, innerKey, Some desugaredResSel) :: nextTail)
        | _ ->
            match resSelOpt with
            | Some resSel ->
                // The result selector becomes a projection of the outer rows whose group is a correlated subquery.
                let projection, group = groupJoinAsProjection innerExpr outerKey innerKey resSel
                // A row holding the group itself (`(a, g) => new { a, g }`, query syntax's `into g` followed by
                // `where` / `let`) cannot be a column: the projection is composed into the stages reading it,
                // up to the projection that consumes it.
                let holdsGroup =
                    match tryExtractMemberBindings projection.Body with
                    | Some bindings when (projection.Body :? NewExpression || projection.Body :? MemberInitExpression) ->
                        bindings |> List.exists (fun (_, e) -> obj.ReferenceEquals(e, group))
                    | _ -> false
                let rec defer (stages: LinqStage list) : LinqStage list =
                    let compose (l: LambdaExpression) = tryComposeWithProjection projection l
                    match stages with
                    | LinqStage.Project p :: rest ->
                        match compose p with
                        | Some p' -> LinqStage.Project p' :: rest
                        | None -> LinqStage.Project projection :: stages
                    | LinqStage.Filter f :: rest ->
                        match compose f with
                        | Some f' -> LinqStage.Filter f' :: defer rest
                        | None -> LinqStage.Project projection :: stages
                    | LinqStage.Sort(k, isDesc, nullsLast) :: rest ->
                        match compose k with
                        | Some k' -> LinqStage.Sort(k', isDesc, nullsLast) :: defer rest
                        | None -> LinqStage.Project projection :: stages
                    | (LinqStage.Take _ | LinqStage.Skip _ | LinqStage.TakeLast _ | LinqStage.SkipLast _ | LinqStage.Reverse as s) :: rest ->
                        s :: defer rest
                    | _ -> LinqStage.Project projection :: stages
                let stages = if holdsGroup then defer tail else LinqStage.Project projection :: tail
                continueWith state rowShape stages
            | None ->
                continueWith state rowShape (LinqStage.Join(m, innerExpr, outerKey, innerKey, None) :: tail)

    /// A cross join (SelectMany over an uncorrelated sequence).
    let crossJoin (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (innerExpr: Expression) (resSelOpt: LambdaExpression option) : CompiledLogicalQuery =
        match env.ResolveSequence innerExpr with
        | Some rightPlan ->
            let leftCols = (SchemaInference.inferPlanSchema state.Plan).ColumnNames
            let rightCols = (SchemaInference.inferPlanSchema rightPlan).ColumnNames
            let leftColSet = Set.ofList leftCols
            // Three or more single-value sequences joined in a row each bring a column of the same name (`LongCount`):
            // the suffix must make the right's names new on the left built so far (TPC-DS Q88).
            let uniqueSuffix = uniqueJoinSuffix LinqConstants.DefaultRightSuffix leftColSet rightCols
            let joinPlan = LogicalPlan.Join(state.Plan, rightPlan, [], [], JoinKind.Cross, Some uniqueSuffix, JoinKeyCoalescing.Default, false, true)

            let leftScope = "outer"
            let rightScope = "inner"
            let updatedRowShape =
                PipelineStageParser.updateJoinRowShape rowShape leftScope (List.toArray leftCols) rightScope (List.toArray rightCols) uniqueSuffix false
                |> aliasResultSelectorScopes (if rowShape.IsEmpty then Some leftScope else None) rightScope resSelOpt
            // Downstream stages see the result row; the concrete selector itself reads the joined sides.
            let rowRowShape = joinResultScopes rowShape updatedRowShape leftScope rightScope resSelOpt

            match resSelOpt with
            | TransparentOrNoResSelector ->
                continueWith { state with Plan = joinPlan } rowRowShape tail
            | ConcreteResSelector resSel ->
                let postJoinCols = (SchemaInference.inferPlanSchema joinPlan).ColumnNames
                let pLeft = resSel.Parameters.[0]
                let pRight = resSel.Parameters.[1]
                let resCtx =
                    if not updatedRowShape.IsEmpty then
                        TranslationContext.ScopedEntity([ pLeft.Name; pRight.Name ], updatedRowShape, postJoinCols)
                    else
                        TranslationContext.BinaryJoin(pLeft.Name, pRight.Name, leftColSet, uniqueSuffix)
                match tryExtractJoinProjections resCtx joinPlan pLeft pRight leftCols rightCols uniqueSuffix false resSel.Body with
                | Some projs -> continueWith { state with Plan = LogicalPlan.Project(joinPlan, projs) } RowShape.Empty tail
                | None when keepsRowPaths resSel tail -> continueWith { state with Plan = joinPlan } rowRowShape tail
                | None ->
                    let tupleSel, proj = splitResultSelector resSel
                    continueWith state rowShape (LinqStage.CrossJoin(innerExpr, Some tupleSel) :: LinqStage.Project proj :: tail)
        | None ->
            continueWith (fallback state) rowShape tail

    /// JoinAsOf.
    let rec joinAsOf (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (inner: Expression) (outerKey: LambdaExpression) (innerKey: LambdaExpression) (outerByOpt: LambdaExpression option) (innerByOpt: LambdaExpression option) (resSelOpt: LambdaExpression option) (tolerance: AsofTolerance option) (strategy: AsofStrategy) : CompiledLogicalQuery =
        match env.ResolveSequence inner with
        | Some rightPlan ->
            let leftCols = (SchemaInference.inferPlanSchema state.Plan).ColumnNames
            let rightCols = (SchemaInference.inferPlanSchema rightPlan).ColumnNames
            let leftColSet = Set.ofList leftCols
            let leftCtx = PipelineStageParser.createContextWithScopeAndCols rowShape outerKey.Parameters.[0].Type leftCols outerKey.Parameters.[0].Name
            let rightCtx = PipelineStageParser.createContextWithScopeAndCols RowShape.Empty innerKey.Parameters.[0].Type rightCols innerKey.Parameters.[0].Name
            match ExprTranslator.tryTranslateToScalar leftCtx outerKey.Body, ExprTranslator.tryTranslateToScalar rightCtx innerKey.Body with
            | Some leftOn, Some rightOn ->
                let leftBy =
                    match outerByOpt with
                    | Some ob -> tryExtractKeyScalars (PipelineStageParser.createContextWithScopeAndCols rowShape ob.Parameters.[0].Type leftCols ob.Parameters.[0].Name) ob
                    | None -> Some []
                let rightBy =
                    match innerByOpt with
                    | Some ib -> tryExtractKeyScalars (PipelineStageParser.createContextWithScopeAndCols RowShape.Empty ib.Parameters.[0].Type rightCols ib.Parameters.[0].Name) ib
                    | None -> Some []
                match leftBy, rightBy with
                // A key that does not translate: no join, rather than one that does not compare it.
                | None, _ | _, None -> continueWith (fallback state) rowShape tail
                | Some leftBy, Some rightBy ->
                let uniqueSuffix = LinqConstants.DefaultRightSuffix
                let spec: LogicalAsOfJoinSpec =
                    {
                        LeftOn = leftOn
                        RightOn = rightOn
                        LeftBy = leftBy
                        RightBy = rightBy
                        Strategy = strategy
                        Tolerance = tolerance
                        AllowEq = true
                        CheckSorted = true
                        Suffix = Some uniqueSuffix
                        Coalesce = JoinKeyCoalescing.KeepBoth
                    }
                let asOfPlan = LogicalPlan.JoinAsOf(state.Plan, rightPlan, spec)
                let leftScope = outerKey.Parameters.[0].Name
                let rightScope =
                    match resSelOpt with
                    | Some resSel when resSel.Parameters.Count >= 2 -> resSel.Parameters.[1].Name
                    | _ -> innerKey.Parameters.[0].Name

                let updatedRowShape =
                    PipelineStageParser.updateJoinRowShape rowShape leftScope (List.toArray leftCols) rightScope (List.toArray rightCols) uniqueSuffix false
                    |> aliasResultSelectorScopes (if rowShape.IsEmpty then Some leftScope else None) rightScope resSelOpt
                // Downstream stages see the result row; the concrete selector itself reads the joined sides.
                let rowRowShape = joinResultScopes rowShape updatedRowShape leftScope rightScope resSelOpt

                match resSelOpt with
                | TransparentOrNoResSelector ->
                    continueWith { state with Plan = asOfPlan } rowRowShape tail
                | ConcreteResSelector resSel ->
                    let postJoinCols = (SchemaInference.inferPlanSchema asOfPlan).ColumnNames
                    let pLeft = resSel.Parameters.[0]
                    let pRight = resSel.Parameters.[1]
                    let resCtx =
                        if not updatedRowShape.IsEmpty then
                            TranslationContext.ScopedEntity([ pLeft.Name; pRight.Name ], updatedRowShape, postJoinCols)
                        else
                            TranslationContext.BinaryJoin(pLeft.Name, pRight.Name, leftColSet, uniqueSuffix)
                    match tryExtractJoinProjections resCtx asOfPlan pLeft pRight leftCols rightCols uniqueSuffix false resSel.Body with
                    | Some projs -> continueWith { state with Plan = LogicalPlan.Project(asOfPlan, projs) } RowShape.Empty tail
                    | None when keepsRowPaths resSel tail -> continueWith { state with Plan = asOfPlan } rowRowShape tail
                    | None ->
                        let tupleSel, proj = splitResultSelector resSel
                        joinAsOf env continueWith state rowShape (LinqStage.Project proj :: tail) inner outerKey innerKey outerByOpt innerByOpt (Some tupleSel) tolerance strategy
            | _ ->
                continueWith (fallback state) rowShape tail
        | None ->
            continueWith (fallback state) rowShape tail
