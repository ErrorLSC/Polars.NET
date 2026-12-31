namespace Kaminari.Samidare.IR

open System
open System.Collections.Generic
open System.Reflection
open System.Linq.Expressions
open Kaminari.Samidare
open Kaminari.Samidare.IR.TransparentScopes
open Kaminari.Samidare.IR.ProjectionExtraction
open Kaminari.Samidare.IR.GroupJoinPlanning
open Kaminari.Samidare.IR.StageContext
open Kaminari.Sazanami.Marshalling

/// Join stages: equi joins, group joins, cross joins and as-of joins.
/// Each handler compiles one stage onto the query state and continues with the remaining stages.
module internal JoinStages =

    /// The first of `base`, `base2`, `base3`, ... that gives none of the right's columns a name the left has.
    let private uniqueJoinSuffix (baseSuffix: string) (leftColSet: Set<string>) (rightCols: string list) =
        let rec find (cnt: int) =
            let candidate = if cnt = 1 then baseSuffix else $"{baseSuffix}{cnt}"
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
    /// other rows. A stage that takes the row whole reads them all. A side of single values is no entity with members: a
    /// path to it names no column.
    let private keepsRowPaths (resSel: LambdaExpression) (tail: LinqStage list) =
        if
            resSel.Parameters |> Seq.exists (fun p -> ClrTypeHelper.IsSupportedSimpleType p.Type)
            || (tryExtractMemberBindings resSel.Body).IsSome && not (EntityPacking.isTransparentRowType resSel.ReturnType || isTupleOrAnonType resSel.ReturnType)
        then
            false
        else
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
                | LinqStage.Filter l | LinqStage.Project l | LinqStage.TakeWhile l | LinqStage.SkipWhile l | LinqStage.Sort(l, _, _, _)
                | LinqStage.GroupByKey l -> Some [ l ]
                | LinqStage.GroupByWithResult(k, r) -> Some [ k; r ]
                | LinqStage.GroupByWithElementAndResult(k, e, r) -> Some [ k; e; r ]
                | LinqStage.Join(_, _, outerKey, _, Some r) | LinqStage.GroupJoin(_, _, outerKey, _, Some r) -> Some [ outerKey; r ]
                | LinqStage.CrossJoin(_, Some r) -> Some [ r ]
                | LinqStage.Explode(c, Some r) | LinqStage.Unpivot(c, Some r) -> Some [ c; r ]
                | LinqStage.Lateral(sequence, _, None, Some r) -> Some [ sequence; r ]
                | LinqStage.Take _ | LinqStage.Skip _ | LinqStage.TakeLast _ | LinqStage.SkipLast _ | LinqStage.Reverse -> Some []
                | _ -> None
            let lambdas = tail |> List.map lambdasOf
            let makesOtherRows = tail |> List.exists (function LinqStage.Project _ | LinqStage.GroupByWithElementAndResult _ -> true | _ -> false)
            makesOtherRows
            && lambdas |> List.forall Option.isSome
            && (for l in lambdas |> List.collect Option.get do visitor.Visit l |> ignore
                not isRead))

    /// A result selector's body with each side of single values read as the one column it is.
    let private withValueColumns (resSel: LambdaExpression) (leftCols: string list) (rightCols: string list) : Expression =
        let columns = Dictionary<ParameterExpression, ParameterExpression>(HashIdentity.Reference)
        for side, sideColumns in [ resSel.Parameters.[0], leftCols; resSel.Parameters.[1], rightCols ] do
            match sideColumns with
            | [ column ] when ClrTypeHelper.IsSupportedSimpleType side.Type -> columns.[side] <- Expression.Parameter(side.Type, $"__key_col_{column}")
            | _ -> ()
        if columns.Count = 0 then
            resSel.Body
        else
            { new ExpressionVisitor() with
                override _.VisitParameter(p: ParameterExpression) =
                    match columns.TryGetValue p with
                    | true, column -> column
                    | _ -> p }.Visit resSel.Body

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
            let isTuple = typeof<System.Runtime.CompilerServices.ITuple>.IsAssignableFrom sideType
            // (A ValueTuple's members are fields.)
            let members = if isTuple then [ for f in sideType.GetFields() -> f.Name, f.FieldType ] else [ for p in ClrTypeHelper.GetModelProperties sideType -> p.Name, p.PropertyType ]
            members
            |> List.choose (fun (name, memberType) ->
                if cols.Contains name && isPlainValueType memberType then
                    defaultOf memberType |> Option.map (fun d -> name, d)
                else
                    None)

    /// The (column, value) pairs of the element a DefaultIfEmpty was given, translated over the outer row (`ctx`); empty
    /// for null, whose columns are null. None when a member does not translate or a column has no member.
    let private tryUnmatchedValue (ctx: TranslationContext) (elementType: Type) (columns: string list) (value: Expression) : (string * ScalarExpr) list option =
        let translate (column: string, e: Expression) =
            ExprTranslator.tryTranslateToScalar ctx e |> Option.map (fun scalar -> column, scalar)
        match PartialEvaluator.tryEvaluate value with
        | Some null -> Some []
        | evaluated ->
            let value = match evaluated with Some v -> Expression.Constant(v, elementType) :> Expression | None -> value
            let members =
                if ClrTypeHelper.IsSupportedSimpleType elementType then
                    match columns with
                    | [ column ] -> Some [ column, value ]
                    | _ -> None
                else
                    tryExtractMemberBindings (ExpressionPatterns.unwrap value)
            members
            |> Option.bind (fun members ->
                let values = columns |> List.map (fun column -> members |> List.tryFind (fst >> (=) column) |> Option.bind translate)
                if values |> List.forall Option.isSome then Some(values |> List.map Option.get) else None)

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
                let candidate = if n = 0 then name else $"{name}{n}"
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
                // A side the join may leave out whose entity no member tells (EntityPacking.isUntold) gets a presence marker,
                // unless its keys tell: a left or right join's missing side keyed on its own columns matches only with
                // non-null keys. A full join keeps unmatched rows of both sides, null keys and all: both are marked.
                let presenceOuter, presenceInner =
                    let isFull = methodInfo.Name = "FullJoin"
                    let keyedOnColumns (keys: ScalarExpr list) (cols: string list) =
                        keys |> List.forall (function ScalarExpr.Column c -> List.contains c cols | _ -> false)
                    let outerMayMiss, innerMayMiss =
                        match methodInfo.Name with
                        | "LeftJoin" | "GroupJoin" -> false, true
                        | "RightJoin" -> true, false
                        | "FullJoin" -> true, true
                        | _ -> false, false
                    outerMayMiss && rowShape.IsEmpty && EntityPacking.isUntold outerParam.Type && (isFull || not (keyedOnColumns leftKeys leftCols)),
                    innerMayMiss && EntityPacking.isUntold innerParam.Type && (isFull || not (keyedOnColumns rightKeys rightCols))
                let marked (plan: LogicalPlan) =
                    LogicalPlan.WithColumns(plan, [ ColumnResolver.presenceName (), ScalarExpr.Literal(LiteralValue.Bool true) ])
                let state = if presenceOuter then { state with Plan = marked state.Plan } else state
                let rightPlan = if presenceInner then marked rightPlan else rightPlan
                let leftCols = (SchemaInference.inferPlanSchema state.Plan).ColumnNames
                let rightCols = (SchemaInference.inferPlanSchema rightPlan).ColumnNames
                let leftColSet = Set.ofList leftCols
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

                    let selected =
                        let given (kept: string list) (c: string) = if List.contains c kept then c + uniqueSuffix else c
                        if isRightJoin then withValueColumns resSel (List.map (given rightCols) leftCols) rightCols
                        else withValueColumns resSel leftCols (List.map (given leftCols) rightCols)
                    let irPlan =
                        tryWithSubqueries
                            resSel.Body
                            (fun () -> tryExtractJoinProjections resCtx joinPlan pLeft pRight leftCols rightCols uniqueSuffix isRightJoin selected)
                            (fun projs -> LogicalPlan.Project(joinPlan, projs))
                    match irPlan with
                    | Some plan -> continueWith { state with Plan = plan } RowShape.Empty tail
                    | None ->
                    match tryExtractJoinProjections resCtx joinPlan pLeft pRight leftCols rightCols uniqueSuffix isRightJoin selected with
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

    /// The group of a GroupJoin's row, or it with its default (F#'s `leftOuterJoin .. into xs` holds `xs.DefaultIfEmpty()`).
    /// Not another sequence made of it (`xs.Select(v => v.Id).ToList()`), which a row holds as a list.
    let rec private isOfGroupIn (group: ParameterExpression) (e: Expression) =
        match ExpressionPatterns.unwrap e with
        | :? ParameterExpression as p -> obj.ReferenceEquals(p, group)
        | :? MethodCallExpression as call when isNull call.Object && call.Method.Name = "DefaultIfEmpty" && call.Arguments.Count = 1 -> isOfGroupIn group call.Arguments.[0]
        | _ -> false

    /// Whether a body reads a value of the group (`xs.Count()`), beside holding it (or a sequence of it) as a member.
    let private readsGroupIn (group: ParameterExpression) (body: Expression) =
        let held (e: Expression) = if isOfGroupIn group e then Expression.Constant(null, e.Type) :> Expression else e
        let unheld =
            { new ExpressionVisitor() with
                override this.VisitNew node = node.Update(node.Arguments |> Seq.map (held >> this.Visit)) :> Expression
                override this.VisitMemberAssignment node = node.Update(this.Visit(held node.Expression)) }.Visit body
        FSharpAst.referencesParameter group unheld

    /// The stages of a SelectMany over the group of a GroupJoin, the clauses `before` it (`let n = g.Count() where n > 1`) and
    /// the `tail` after it, as one over the outer rows: the group
    /// is the inner rows that match (`o => inner.Where(b => innerKey(b) == outerKey(o)).OrderBy(..).Take(1)`), and the key of
    /// a GroupJoin without a selector the outer row itself. None when the result holds the group.
    let private tryOverOuterRows (innerExpr: Expression) (outerKey: LambdaExpression) (innerKey: LambdaExpression) (resSelOpt: LambdaExpression option) (before: LinqStage list) (collection: LambdaExpression) (flattenSel: LambdaExpression option) (tail: LinqStage list) : LinqStage list option =
        let outerType, innerType = outerKey.Parameters.[0].Type, innerKey.Parameters.[0].Type
        let outer = Expression.Parameter(outerType, "outer")
        // The row of the GroupJoin, made of the outer row and the group.
        let group, joined =
            match resSelOpt with
            | Some resSel -> resSel.Parameters.[1], inlineRows [ outer; resSel.Parameters.[1] ] resSel
            | None ->
                let g = Expression.Parameter(typedefof<System.Linq.IGrouping<_, _>>.MakeGenericType(outerType, innerType), "group")
                g, g
        let isGroup (e: Expression) = obj.ReferenceEquals(ExpressionPatterns.unwrap e, group)
        let replace (parameter: ParameterExpression) (value: Expression) (body: Expression) =
            { new ExpressionVisitor() with override _.VisitParameter p = if obj.ReferenceEquals(p, parameter) then value else p }.Visit body
        let matches =
            let rows = Expression.Parameter(typedefof<IEnumerable<_>>.MakeGenericType innerType, "group")
            snd (groupJoinAsProjection innerExpr outerKey innerKey (Expression.Lambda(rows, outer, rows)))
        /// A body over the parts with the inner rows that match for the group.
        let ofOuter (body: Expression) =
            { new ExpressionVisitor() with
                override _.VisitMember node =
                    if node.Member.Name = "Key" && not (isNull node.Expression) && isGroup node.Expression then outer else base.VisitMember node
                override _.VisitParameter p = if isGroup p then matches else p }.Visit body
        let isOfGroup = isOfGroupIn group
        /// Whether a result holds the group itself, or a sequence of it, as a value of its own.
        let keepsGroup (body: Expression) =
            let mutable keeps = isOfGroup body
            { new ExpressionVisitor() with
                override _.VisitNew node =
                    if node.Arguments |> Seq.exists isOfGroup then keeps <- true
                    base.VisitNew node
                override _.VisitMemberAssignment node =
                    if isOfGroup node.Expression then keeps <- true
                    base.VisitMemberAssignment node }.Visit body |> ignore
            keeps
        let elementType = ClrTypeHelper.TryGetEnumerableElementType collection.ReturnType
        // The clauses before the SelectMany read the outer row alone, the group through it; a let only names a value of the row.
        let overOuter (row: Expression) (l: LambdaExpression) = Expression.Lambda(ofOuter (inlineRows [ row ] l), outer)
        let joined, before =
            before
            |> List.fold (fun (row, written) stage ->
                match stage with
                | LinqStage.Project l -> inlineRows [ row ] l, written
                | LinqStage.Filter l -> row, LinqStage.Filter(overOuter row l) :: written
                | LinqStage.Sort(l, isDesc, nullsLast, breaksTies) -> row, LinqStage.Sort(overOuter row l, isDesc, nullsLast, breaksTies) :: written
                | slice -> row, slice :: written) (joined, [])
        let before = List.rev before
        let sequence = ofOuter (inlineRows [ joined ] collection)
        let selectMany (result: LambdaExpression option) =
            let source = Expression.Parameter(typedefof<System.Linq.IQueryable<_>>.MakeGenericType outerType, "<>source") :> Expression
            let sequence =
                Expression.Quote(Expression.Lambda(typedefof<Func<_, _>>.MakeGenericType(outerType, typedefof<IEnumerable<_>>.MakeGenericType elementType), sequence, outer)) :> Expression
            let types, arguments =
                match result with
                | Some result -> [| outerType; elementType; result.ReturnType |], [| source; sequence; Expression.Quote result |]
                | None -> [| outerType; elementType |], [| source; sequence |]
            PipelineStageParser.flattenStages (Expression.Call(typeof<System.Linq.Queryable>, "SelectMany", types, arguments)) []
        match flattenSel with
        | None -> Some(before @ selectMany None @ tail)
        | Some selector ->
            let element = Expression.Parameter(elementType, selector.Parameters.[1].Name)
            let result = inlineRows [ joined; element ] selector
            if not (keepsGroup result) then
                Some(before @ selectMany (Some(Expression.Lambda(ofOuter result, outer, element))) @ tail)
            else
                // The rows are pairs of the outer row and the element, which the later clauses read.
                let both = HeldRow.make false [ outer; element ]
                let pair = Expression.Lambda(both, outer, element)
                let finish (body: Expression) =
                    if keepsGroup body then
                        None
                    else
                        let row = Expression.Parameter(both.Type, "pair")
                        Some(Expression.Lambda(ofOuter body |> replace outer (HeldRow.read row 0 outerType) |> replace element (HeldRow.read row 1 elementType), row))
                writeOverParts finish result tail |> Option.map (fun tail -> before @ selectMany (Some pair) @ tail)

    /// The rows of the groups of F#'s `leftOuterJoin .. into matches` (`for m in matches do`), whose groups have their default
    /// already, as those of C#'s `matches.DefaultIfEmpty()`, which gives them no second one. Other stages as they are.
    let private withDefaults (resSelOpt: LambdaExpression option) (tail: LinqStage list) : LinqStage list =
        match resSelOpt, tail with
        | Some result, LinqStage.Explode(collection, flattened) :: rest ->
            match ExpressionPatterns.unwrap collection.Body with
            | MemberAccess(:? ParameterExpression as row, m) as group when obj.ReferenceEquals(row, collection.Parameters.[0]) ->
                let hasDefault =
                    tryExtractMemberBindings result.Body
                    |> Option.bind (List.tryFind (fun (name, _) -> name = m.Name))
                    |> Option.exists (fun (_, value) ->
                        match ExpressionPatterns.unwrap value with
                        | MethodCall(operator, null, [ :? ParameterExpression as inner ]) -> operator.Name = "DefaultIfEmpty" && obj.ReferenceEquals(inner, result.Parameters.[1])
                        | _ -> false)
                match ClrTypeHelper.TryGetEnumerableElementType group.Type with
                | null -> tail
                | element when hasDefault ->
                    let defaulted = Expression.Call(typeof<System.Linq.Enumerable>, "DefaultIfEmpty", [| element |], group)
                    LinqStage.Explode(Expression.Lambda(defaulted, collection.Parameters), flattened) :: rest
                | _ -> tail
            | _ -> tail
        | _ -> tail

    /// GroupJoin.
    let groupJoin (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (m: MethodInfo) (innerExpr: Expression) (outerKey: LambdaExpression) (innerKey: LambdaExpression) (resSelOpt: LambdaExpression option) : CompiledLogicalQuery =
        let tail = withDefaults resSelOpt tail
        // `join .. into g let n = g.Count() from x in g`: clauses between the GroupJoin and the rows of its groups.
        let afterClauses =
            lazy (
                let isClause =
                    function
                    | LinqStage.Project l | LinqStage.Filter l -> l.Parameters.Count = 1
                    | LinqStage.Sort _ | LinqStage.Take _ | LinqStage.Skip _ | LinqStage.TakeLast _ | LinqStage.SkipLast _ | LinqStage.Reverse -> true
                    | _ -> false
                let clauses = List.takeWhile isClause tail
                match List.skip clauses.Length tail with
                | (LinqStage.Explode(collection, flattenSel) | LinqStage.Unpivot(collection, flattenSel)) :: next when not clauses.IsEmpty ->
                    tryOverOuterRows innerExpr outerKey innerKey resSelOpt clauses collection flattenSel next
                | _ -> None)
        // A result after `from x in xs.DefaultIfEmpty()` that reads the group itself (`xs.Count()`): a join gives each row its
        // match, not its group; the rows of the outer side with the matches of each read as a subquery do.
        // F# holds the group in every row after it: only a value read of it counts, there or in a stage after it.
        let readsGroup =
            match resSelOpt, tail with
            | Some resSel, LinqStage.Explode(_, Some flattenSel) :: after when resSel.Parameters.Count = 2 && flattenSel.Parameters.Count = 2 ->
                let group = resSel.Parameters.[1]
                let result = inlineRows [ inlineRows [ resSel.Parameters.[0]; group ] resSel; flattenSel.Parameters.[1] ] flattenSel
                let mutable reads = readsGroupIn group result
                let read (body: Expression) =
                    if readsGroupIn group body then reads <- true
                    Some(Expression.Lambda(Expression.Constant 0, Expression.Parameter(typeof<obj>, "__read")))
                writeOverParts read result after |> ignore
                reads
            | _ -> false
        match tail with
        | (LinqStage.Explode(collection, flattenSel) | LinqStage.Unpivot(collection, flattenSel)) :: nextTail when resSelOpt.IsNone || (tryExtractDefaultIfEmpty collection.Body).IsNone || readsGroup ->
            // Groups as the result are grouped on the client of the rows as they are written: a key or an element that reads the
            // group of the join (`group x by ks.Count()`) has no value there.
            let groupsReadTheGroup (stages: LinqStage list) =
                env.IsGrouping
                && (match List.tryLast stages with
                    | Some(LinqStage.GroupByKey key) -> SubqueryPatterns.containsSubquery key.Body
                    | Some(LinqStage.GroupByWithResult(key, element) | LinqStage.GroupByWithElementAndResult(key, element, _)) ->
                        SubqueryPatterns.containsSubquery key.Body || SubqueryPatterns.containsSubquery element.Body
                    | _ -> false)
            match tryOverOuterRows innerExpr outerKey innerKey resSelOpt [] collection flattenSel nextTail with
            | Some stages when groupsReadTheGroup stages ->
                CompilationScope.Current.FallbackReason <-
                    Some "Groups as the result whose key or elements read the group of a join (`group x by ks.Count()`) are not translated. Select what they read first: `select new { x, N = ks.Count() } into t group t by t.N`, or select from the groups (`into g select new { g.Key, .. }`)."
                continueWith (fallback state) rowShape tail
            | Some stages -> continueWith state rowShape stages
            | None -> continueWith (fallback state) rowShape tail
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
        | _ when afterClauses.Value.IsSome -> continueWith state rowShape afterClauses.Value.Value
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
                // Whether a value is the group, or a row built in place that holds it at any depth (a `let` wraps the row again).
                let rec holds (e: Expression) =
                    obj.ReferenceEquals(e, group)
                    || (match e with
                        | :? NewExpression | :? MemberInitExpression -> tryExtractMemberBindings e |> Option.exists (List.exists (snd >> holds))
                        | _ -> false)
                // `l` over the rows of `projection`, over the outer rows: a member of the row is the value it is built of.
                let composeInto (projection: LambdaExpression) (l: LambdaExpression) =
                    let others = l.Parameters |> Seq.skip 1 |> List.ofSeq
                    Expression.Lambda(inlineRows (projection.Body :: (others |> List.map (fun p -> p :> Expression))) l, projection.Parameters.[0] :: others)
                let rec defer (projection: LambdaExpression) (stages: LinqStage list) : LinqStage list =
                    // (A row in a row, that of another join before: its members are what they are built of too.)
                    let isNested = tryExtractMemberBindings projection.Body |> Option.exists (List.exists (fun (_, e) -> e :? NewExpression && not (obj.ReferenceEquals(e, group))))
                    let compose (l: LambdaExpression) = if isNested then Some(composeInto projection l) else tryComposeWithProjection projection l
                    match stages with
                    | LinqStage.Project p :: rest ->
                        match compose p with
                        | Some p' when not (holds p'.Body) -> LinqStage.Project p' :: rest
                        // A `let` (`let n = ks.Count()`) wraps the row holding the group again: the next stages read it.
                        | _ ->
                            let p' = composeInto projection p
                            if holds p'.Body then defer p' rest else LinqStage.Project p' :: rest
                    | LinqStage.Filter f :: rest ->
                        match compose f with
                        | Some f' -> LinqStage.Filter f' :: defer projection rest
                        | None ->
                            let f' = composeInto projection f
                            if holds f'.Body then LinqStage.Project projection :: stages else LinqStage.Filter f' :: defer projection rest
                    | LinqStage.Sort(k, isDesc, nullsLast, breaksTies) :: rest ->
                        match compose k with
                        | Some k' -> LinqStage.Sort(k', isDesc, nullsLast, breaksTies) :: defer projection rest
                        | None -> LinqStage.Project projection :: stages
                    | (LinqStage.Take _ | LinqStage.Skip _ | LinqStage.TakeLast _ | LinqStage.SkipLast _ | LinqStage.Reverse as s) :: rest ->
                        s :: defer projection rest
                    // Another join's group beside this one (`join .. into ds join .. into ss`): over the outer rows too, what it makes holding this one.
                    | LinqStage.GroupJoin(m, inner, key, innerKey, Some result) :: rest when m.IsGenericMethod && result.Parameters.Count = 2 && not (holds (composeInto projection key).Body) ->
                        let types = m.GetGenericArguments()
                        types.[0] <- projection.Parameters.[0].Type
                        LinqStage.GroupJoin(m.GetGenericMethodDefinition().MakeGenericMethod types, inner, composeInto projection key, innerKey, Some(composeInto projection result)) :: rest
                    // A grouping whose key and elements read values of the group (`group new { z.Id, N = ks.Count() } by z.Name`)
                    // groups the outer rows by them, as a projection would make them.
                    | (LinqStage.GroupByWithResult(k, e) as stage) :: rest when e.Parameters.Count = 1 ->
                        let k', e' = composeInto projection k, composeInto projection e
                        if holds k'.Body || holds e'.Body then LinqStage.Project projection :: stages
                        else LinqStage.GroupByWithResult(k', e') :: rest
                    | LinqStage.GroupByWithElementAndResult(k, e, r) :: rest ->
                        let k', e' = composeInto projection k, composeInto projection e
                        if holds k'.Body || holds e'.Body then LinqStage.Project projection :: stages
                        else LinqStage.GroupByWithElementAndResult(k', e', r) :: rest
                    | (LinqStage.GroupByKey _ | LinqStage.GroupByWithResult _) :: _ ->
                        CompilationScope.Current.FallbackReason <-
                            Some "Rows that hold the group of a join (`join .. into ks`) are not grouped whole. Group what is read of them: `group new { z.Id, N = ks.Count() } by z.Name`."
                        LinqStage.Project projection :: stages
                    | _ -> LinqStage.Project projection :: stages
                let stages = if holdsGroup then defer projection tail else LinqStage.Project projection :: tail
                continueWith state rowShape stages
            | None when env.IsGrouping && tail.IsEmpty ->
                // The groups are the result: pairs of an outer row and an inner one (or none), with the outer row's number,
                // which tells outer rows of equal values apart (RowMaterialization).
                let outer, inner = outerKey.Parameters.[0], innerKey.Parameters.[0]
                let tupleOf (items: Expression list) : Expression =
                    let types = items |> List.map _.Type |> Array.ofList
                    let definition = if types.Length = 2 then typedefof<ValueTuple<_, _>> else typedefof<ValueTuple<_, _, _>>
                    Expression.New(definition.MakeGenericType(types).GetConstructor types, items)
                let number = Expression.Parameter(typeof<int>, "number")
                let numbered = Expression.Lambda(tupleOf [ outer; number ], outer, number)
                let row = Expression.Parameter(numbered.ReturnType, "numbered")
                let item (name: string) = Expression.Field(row, name) :> Expression
                let outerKey =
                    let body =
                        { new ExpressionVisitor() with
                            override _.VisitParameter p = if obj.ReferenceEquals(p, outer) then item "Item1" else p :> Expression }.Visit outerKey.Body
                    Expression.Lambda(body, row)
                let pair = Expression.Lambda(tupleOf [ item "Item1"; inner; item "Item2" ], row, inner)
                continueWith state rowShape [ LinqStage.Positional("Select", numbered); LinqStage.Join(m, innerExpr, outerKey, innerKey, Some pair) ]
            | None ->
                continueWith state rowShape (LinqStage.Join(m, innerExpr, outerKey, innerKey, None) :: tail)

    /// A SelectMany once the rows of its sequence are planned: `joinWith` joins them to the outer rows, their columns that
    /// share a name with one of those under the suffix; `stage` is the operator again, with another result selector.
    let private pairsWith (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (rightPlan: LogicalPlan) (joinWith: string -> LogicalPlan option) (stage: LambdaExpression option -> LinqStage) (resSelOpt: LambdaExpression option) : CompiledLogicalQuery =
        let leftCols = (SchemaInference.inferPlanSchema state.Plan).ColumnNames
        let rightCols = (SchemaInference.inferPlanSchema rightPlan).ColumnNames
        let leftColSet = Set.ofList leftCols
        // Three or more single-value sequences joined in a row each bring a column of the same name (`LongCount`):
        // the suffix must make the right's names new on the left built so far (TPC-DS Q88).
        let uniqueSuffix = uniqueJoinSuffix LinqConstants.DefaultRightSuffix leftColSet rightCols
        let physical (c: string) = if leftColSet.Contains c then c + uniqueSuffix else c
        match joinWith uniqueSuffix with
        | None -> continueWith (fallback state) rowShape tail
        | Some joinPlan ->
            let leftScope = "outer"
            let rightScope = "inner"
            let updatedRowShape =
                // A SelectMany before this one named its sequence alike.
                PipelineStageParser.updateJoinRowShape (rowShape.Without(RowScope.Named rightScope)) leftScope (List.toArray leftCols) rightScope (List.toArray rightCols) uniqueSuffix false
                |> aliasResultSelectorScopes (if rowShape.IsEmpty then Some leftScope else None) rightScope resSelOpt
            // Downstream stages see the result row; the concrete selector itself reads the joined sides.
            let rowRowShape = joinResultScopes rowShape updatedRowShape leftScope rightScope resSelOpt

            match resSelOpt with
            // Without a selector the result is the sequence's element.
            | None ->
                let element = rightCols |> List.map (fun c -> c, ScalarExpr.Column(physical c))
                continueWith { state with Plan = LogicalPlan.Project(joinPlan, element) } RowShape.Empty tail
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
                match tryExtractJoinProjections resCtx joinPlan pLeft pRight leftCols rightCols uniqueSuffix false (withValueColumns resSel leftCols (List.map physical rightCols)) with
                | Some projs -> continueWith { state with Plan = LogicalPlan.Project(joinPlan, projs) } RowShape.Empty tail
                | None when keepsRowPaths resSel tail -> continueWith { state with Plan = joinPlan } rowRowShape tail
                | None ->
                    let tupleSel, proj = splitResultSelector resSel
                    continueWith state rowShape (stage (Some tupleSel) :: LinqStage.Project proj :: tail)

    /// A cross join (SelectMany over an uncorrelated sequence).
    let crossJoin (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (innerExpr: Expression) (resSelOpt: LambdaExpression option) : CompiledLogicalQuery =
        match env.ResolveSequence innerExpr with
        | Some rightPlan ->
            let joinWith suffix =
                Some(LogicalPlan.Join(state.Plan, rightPlan, [], [], JoinKind.Cross, Some suffix, JoinKeyCoalescing.Default, false, true))
            pairsWith continueWith state rowShape tail rightPlan joinWith (fun resSel -> LinqStage.CrossJoin(innerExpr, resSel)) resSelOpt
        | None ->
            continueWith (fallback state) rowShape tail

    /// Zip: the rows of both at each position, as far as the shorter goes.
    let zip (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (secondExpr: Expression) (resSelOpt: LambdaExpression option) : CompiledLogicalQuery =
        match env.ResolveSequence secondExpr with
        | Some rightPlan ->
            let leftCols = (SchemaInference.inferPlanSchema state.Plan).ColumnNames
            let rightCols = (SchemaInference.inferPlanSchema rightPlan).ColumnNames
            let joinWith (suffix: string) =
                let scope = CompilationScope.Current
                let numbered (side: string) (plan: LogicalPlan) =
                    let position = scope.FreshName side
                    position, LogicalPlan.WithRowIndex(plan, position, None)
                let physical = rightCols |> List.map (fun c -> if List.contains c leftCols then c + suffix else c)
                let renamed = if physical = rightCols then rightPlan else LogicalPlan.Rename(rightPlan, rightCols, physical)
                let leftPosition, left = numbered "first" state.Plan
                let rightPosition, right = numbered "second" renamed
                // The engine fills the shorter side with nulls: its rows have no position there.
                let isThere (position: string) = ScalarExpr.Unary(UnaryOp.IsNotNull, ScalarExpr.Column position)
                let pairs = LogicalPlan.Filter(LogicalPlan.HorizontalConcat [ left; right ], ScalarExpr.Binary(BinaryOp.And, isThere leftPosition, isThere rightPosition))
                Some(LogicalPlan.Project(pairs, leftCols @ physical |> List.map (fun c -> c, ScalarExpr.Column c)))
            pairsWith continueWith state rowShape tail rightPlan joinWith (fun resSel -> LinqStage.Zip(secondExpr, resSel)) resSelOpt
        | None ->
            continueWith (fallback state) rowShape tail

    /// A SelectMany over a query of its own that reads the outer row.
    let lateral (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (sequence: LambdaExpression) (keepsUnmatched: bool) (unmatched: Expression option) (resSelOpt: LambdaExpression option) : CompiledLogicalQuery =
        let scope = CompilationScope.Current
        let refuse (reason: string) =
            scope.FallbackReason <- Some $"The sequence of a SelectMany reads the outer row, and cannot run for all outer rows at once: {reason}"
        let row = sequence.Parameters.[0]
        let leftCols = (SchemaInference.inferPlanSchema state.Plan).ColumnNames
        let ctx = PipelineStageParser.createContextWithScopeAndCols rowShape row.Type leftCols row.Name
        match SubqueryTranslator.tryRows ExprTranslator.tryTranslateToScalar ctx sequence.Body with
        | Some(scopeId, rightPlan) ->
            let elementType = ClrTypeHelper.TryGetEnumerableElementType sequence.Body.Type
            // A row it keeps without one has no element: one no member tells gets a presence marker (as joinOver).
            let rightPlan =
                if keepsUnmatched && unmatched.IsNone && EntityPacking.isUntold elementType then
                    LogicalPlan.WithColumns(rightPlan, [ ColumnResolver.presenceName (), ScalarExpr.Literal(LiteralValue.Bool true) ])
                else rightPlan
            let rightColumns = (SchemaInference.inferPlanSchema rightPlan).ColumnNames
            match (match unmatched with
                   | Some value -> tryUnmatchedValue ctx elementType rightColumns value
                   | None when keepsUnmatched -> Some(valueSideDefaults elementType rightColumns)
                   | None -> Some []) with
            | None ->
                refuse $"the value of DefaultIfEmpty does not give every member of the element: {unmatched.Value}"
                continueWith (fallback state) rowShape tail
            | Some defaults ->
            let joinWith (suffix: string) =
                let options: Passes.Decorrelation.Options = { Fresh = scope.FreshName; SupportsAssertions = scope.Backend.SupportsAssertions; CanonicalSlot = Passes.Decorrelation.slotsAlike (fun () -> match scope.Sources with Some sources -> sources () | None -> [||]) }
                let leftColSet = Set.ofList leftCols
                let mutable refused = false
                let joined =
                    foldUnmatchedValueSides state.Plan rightPlan [] defaults
                        (fun c -> if leftColSet.Contains c then c + suffix else c)
                        (fun left right ->
                            let node = LogicalPlan.Lateral(left, scopeId, right, keepsUnmatched, Some suffix)
                            match Passes.Decorrelation.tryNode options node with
                            | Ok plan -> plan
                            | Error reason ->
                                refuse reason
                                refused <- true
                                node)
                if refused then None else Some joined
            pairsWith continueWith state rowShape tail rightPlan joinWith (fun resSel -> LinqStage.Lateral(sequence, keepsUnmatched, unmatched, resSel)) resSelOpt
        | None ->
            refuse (scope.FallbackReason |> Option.defaultValue "an operator in it has no plan")
            continueWith (fallback state) rowShape tail

    /// An as-of join: each outer row with the one inner row nearest to it.
    let rec joinAsOf (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (stage: AsOfStage) : CompiledLogicalQuery =
        let outerKey, innerKey, resSelOpt = stage.OuterOn, stage.InnerOn, stage.Result
        // A row that a test of its side alone leaves out meets none: it is no longer there, or an outer one that is kept has no key.
        let filtered (shape: RowShape) (tests: LambdaExpression list) (plan: LogicalPlan option) =
            (plan, tests) ||> List.fold (fun plan test -> plan |> Option.bind (fun plan -> RowStages.tryFilter { state with Plan = plan } shape test))
        let testsOfKey, testsOfRows = if stage.KeepsUnmatched then stage.OuterTests, [] else [], stage.OuterTests
        match filtered RowShape.Empty stage.InnerTests (env.ResolveSequence stage.Inner), filtered rowShape testsOfRows (Some state.Plan) with
        | Some rightPlan, Some leftPlan ->
            let state = { state with Plan = leftPlan }
            let leftCols = (SchemaInference.inferPlanSchema state.Plan).ColumnNames
            let rightCols = (SchemaInference.inferPlanSchema rightPlan).ColumnNames
            let leftColSet = Set.ofList leftCols
            let leftCtx = PipelineStageParser.createContextWithScopeAndCols rowShape outerKey.Parameters.[0].Type leftCols outerKey.Parameters.[0].Name
            let keyWhere (ctx: TranslationContext) =
                (ExprTranslator.tryTranslateToScalar ctx outerKey.Body, List.rev testsOfKey)
                ||> List.fold (fun key test ->
                    match key, ExprTranslator.tryTranslateToScalar ctx test.Body with
                    | Some key, Some holds -> Some(ScalarExpr.Conditional(holds, key, ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Null)))
                    | _ -> None)
            let rightCtx = PipelineStageParser.createContextWithScopeAndCols RowShape.Empty innerKey.Parameters.[0].Type rightCols innerKey.Parameters.[0].Name
            match keyWhere leftCtx, ExprTranslator.tryTranslateToScalar rightCtx innerKey.Body with
            | Some leftOn, Some rightOn ->
                let keys (shape: RowShape) (columns: string list) (selectors: LambdaExpression list) =
                    let keys = selectors |> List.map (fun key -> tryExtractKeyScalars (PipelineStageParser.createContextWithScopeAndCols shape key.Parameters.[0].Type columns key.Parameters.[0].Name) key)
                    if keys |> List.forall Option.isSome then Some(keys |> List.collect Option.get) else None
                let leftBy, rightBy = keys rowShape leftCols stage.OuterBy, keys RowShape.Empty rightCols stage.InnerBy
                match leftBy, rightBy with
                // A key that does not translate: no join, rather than one that does not compare it.
                | None, _ | _, None -> continueWith (fallback state) rowShape tail
                | Some leftBy, Some rightBy when leftBy.Length <> rightBy.Length -> continueWith (fallback state) rowShape tail
                | Some leftBy, Some rightBy ->
                // A pair compared twice is one key.
                let leftBy, rightBy = List.zip leftBy rightBy |> List.distinct |> List.unzip
                // As in joinOver: an inner entity that no member tells is there gets a marker, unless its on key, never null in a match, does; one of a value type is its default where there is none.
                let innerType = innerKey.Parameters.[0].Type
                let isTold = match rightOn with ScalarExpr.Column c -> List.contains c rightCols | _ -> false
                let rightPlan =
                    if stage.KeepsUnmatched && EntityPacking.isUntold innerType && not isTold then
                        LogicalPlan.WithColumns(rightPlan, [ ColumnResolver.presenceName (), ScalarExpr.Literal(LiteralValue.Bool true) ])
                    else rightPlan
                let rightCols = (SchemaInference.inferPlanSchema rightPlan).ColumnNames
                let innerDefaults = if stage.KeepsUnmatched then valueSideDefaults innerType rightCols else []
                let uniqueSuffix = uniqueJoinSuffix LinqConstants.DefaultRightSuffix leftColSet rightCols
                let spec: LogicalAsOfJoinSpec =
                    {
                        How = (if stage.KeepsUnmatched then AsofKind.Left else AsofKind.Inner)
                        LeftOn = leftOn
                        RightOn = rightOn
                        LeftBy = leftBy
                        RightBy = rightBy
                        Strategy = stage.Strategy
                        Tolerance = stage.Tolerance
                        AllowEq = stage.AllowEq
                        InputsInOrder = false
                        MaintainOrder = true
                        Suffix = Some uniqueSuffix
                    }
                let asOfPlan =
                    foldUnmatchedValueSides state.Plan rightPlan [] innerDefaults
                        (fun c -> if leftColSet.Contains c then c + uniqueSuffix else c)
                        (fun l r -> LogicalPlan.JoinAsOf(l, r, spec))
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
                        joinAsOf env continueWith { state with Plan = leftPlan } rowShape (LinqStage.Project proj :: tail) { stage with Result = Some tupleSel; OuterTests = testsOfKey }
            | _ ->
                continueWith (fallback state) rowShape tail
        | _ ->
            continueWith (fallback state) rowShape tail
