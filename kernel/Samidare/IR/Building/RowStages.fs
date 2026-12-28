namespace Kaminari.Samidare.IR

open System
open System.Linq.Expressions
open Kaminari.Samidare
open Kaminari.Samidare.IR.TransparentScopes
open Kaminari.Samidare.IR.ProjectionExtraction
open Kaminari.Samidare.IR.StageContext
open Kaminari.Sazanami.Data.Building
open Kaminari.Sazanami.Marshalling

/// Row-level stages: filters, projections, ordering and distinct-by.
/// Each handler compiles one stage onto the query state and continues with the remaining stages.
module internal RowStages =

    /// The plan of the rows a predicate keeps, or None when it does not translate.
    let tryFilter (state: CompiledLogicalQuery) (rowShape: RowShape) (lam: LambdaExpression) : LogicalPlan option =
        let p = lam.Parameters.[0]
        let translate () =
            ExprTranslator.tryTranslateToScalar (StageContext.makeCtx rowShape p.Type p.Name state.Plan) lam.Body
        let keep predicate = LogicalPlan.Filter(state.Plan, predicate)
        tryWithSubqueries lam.Body translate keep
        |> Option.orElseWith (fun () -> translate () |> Option.map keep)

    /// Filter: a native predicate, a decorrelated subquery predicate, or a client predicate.
    let filter (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (lam: LambdaExpression) : CompiledLogicalQuery =
        match tryFilter state rowShape lam with
        | Some plan -> continueWith { state with Plan = plan } rowShape tail
        | None when isUnmaterializableClientRow lam.Parameters.[0].Type -> continueWith (fallback state) rowShape tail
        | None -> continueWith (clientFilter rowShape lam state) rowShape tail

    /// The plan of the rows TakeWhile or SkipWhile keeps, a cumulative predicate over the rows in order, or None when the
    /// predicate does not translate.
    let private tryTakeSkipWhile (state: CompiledLogicalQuery) (rowShape: RowShape) (isSkip: bool) (lam: LambdaExpression) : LogicalPlan option =
        let p = lam.Parameters.[0]
        ExprTranslator.tryTranslateToScalar (StageContext.makeCtx rowShape p.Type p.Name state.Plan) lam.Body
        |> Option.map (fun holds ->
            let mask =
                if isSkip then
                    ScalarExpr.Function(ScalarFunction.CumMax, [ ScalarExpr.Unary(UnaryOp.Not, holds) ], LogicalTypes.Boolean)
                else
                    ScalarExpr.Function(ScalarFunction.CumMin, [ holds ], LogicalTypes.Boolean)
            LogicalPlan.Filter(state.Plan, mask))

    /// TakeWhile / SkipWhile.
    let takeSkipWhile (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (sStage: LinqStage) (lam: LambdaExpression) : CompiledLogicalQuery =
        let isSkip = match sStage with LinqStage.SkipWhile _ -> true | _ -> false
        match tryTakeSkipWhile state rowShape isSkip lam with
        | Some plan -> continueWith { state with Plan = plan } rowShape tail
        | None -> continueWith (clientFilter rowShape lam state) rowShape tail

    /// The plan and the row shape of a projection: the rows as they are, a native projection, or an entity reshaping.
    /// `ownColumns` are the columns of the rows; the plan may hold others that the body names. None when the projection
    /// does not translate.
    let tryProject (state: CompiledLogicalQuery) (rowShape: RowShape) (ownColumns: string list) (lam: LambdaExpression) : (LogicalPlan * RowShape) option =
        let makeCtx = StageContext.makeCtx rowShape
        match ExpressionPatterns.unwrap lam.Body with
        | :? ParameterExpression as p when p.Name = lam.Parameters.[0].Name -> Some(state.Plan, rowShape)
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
                    let sides = [ p.Name, EntityPacking.rowSideOf rowShape ownColumns ]
                    // A member naming several values at once (`let key = new { x.A, B = x.B + 1 }`) is an entity of the row as
                    // well: its members are the columns they read, or computed columns under names of their own.
                    // So is an object that is there in every row (`let m = k ?? new Y(0, "-")`): its members are `(value).Member`.
                    let composites, bindings = bindings |> List.partition (fun (_, e) -> EntityPacking.isCompositeValue e || EntityPacking.isObjectAlwaysThere e)
                    // An object that may be null (`let m = y == null ? null : new Y(y.A)`) is one value, a struct column
                    // under its name: null where it is not there, apart from an object of nulls.
                    let isHeldChoice (e: Expression) = EntityPacking.isChoice e
                    // A group a row carries on after its rows are taken one by one (F#'s `for n in ns do` keeps `ns` beside them):
                    // no value of the row, as a reshaping leaves it out.
                    let isCarriedGroup (e: Expression) =
                        e.Type.IsGenericType
                        && e.Type.GetGenericTypeDefinition() = typedefof<System.Collections.Generic.IEnumerable<_>>
                        && (match ExpressionPatterns.unwrap e with :? MemberExpression -> true | _ -> false)
                    let bindings = bindings |> List.filter (snd >> isCarriedGroup >> not)
                    let membersOf (e: Expression) =
                        match ExpressionPatterns.unwrap e with
                        | :? NewExpression as built ->
                            tryExtractMemberBindings built |> Option.defaultValue []
                        | choice -> [ for p in ClrTypeHelper.GetModelProperties choice.Type -> p.Name, Expression.MakeMemberAccess(choice, p) :> Expression ]
                    let compositeMembers =
                        composites
                        |> List.collect (fun (name, e) ->
                            membersOf e
                            |> List.map (fun (memberName, value) ->
                                match ColumnResolver.tryResolveColumnNameWithContext ctx value with
                                | Some column when List.contains column rowCols -> name, memberName, column, None
                                | _ -> name, memberName, CompilationScope.Current.FreshName memberName, Some value))
                    let addComposites (shape: RowShape) =
                        compositeMembers
                        |> List.groupBy (fun (name, _, _, _) -> name)
                        |> List.fold (fun (shape: RowShape) (name, members) ->
                            shape.AddComposite([ name ], members |> List.map (fun (_, memberName, column, _) -> memberName, column))) shape
                    // A computed value takes a column of its own where its name is one of the row's: replacing that would
                    // change the entity it belongs to.
                    let ownBindings =
                        bindings
                        |> List.filter (fun (_, e) -> not (EntityPacking.holdsEntities e) || isHeldChoice e)
                        |> List.map (fun (name, e) -> name, (if List.contains name rowCols then CompilationScope.Current.FreshName name else name), e)
                    let computedBindings =
                        (ownBindings |> List.map (fun (_, column, e) -> column, e)) @ (compositeMembers |> List.choose (fun (_, _, column, value) -> value |> Option.map (fun v -> column, v)))
                    if ownBindings.Length = bindings.Length then
                        None
                    else
                        match EntityPacking.tryReshapeRow named sides (bindings |> List.filter (snd >> isHeldChoice >> not)) with
                        | Some reshaped ->
                            let translate () =
                                let translated =
                                    computedBindings
                                    |> List.choose (fun (name, expr) ->
                                        (if isHeldChoice expr then EntityPacking.tryTranslateMember ctx state.Plan expr else ExprTranslator.tryTranslateToScalar ctx expr)
                                        |> Option.map (fun s -> name, s))
                                if translated.Length = computedBindings.Length then Some translated else None
                            let shape =
                                // Each value is a column under its member's name.
                                ownBindings
                                |> List.fold (fun (shape: RowShape) (name, column, _) -> shape.Add(RowScope.Path [], name, column)) (addComposites reshaped)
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

            transparentRowOpt
            |> Option.orElseWith (fun () ->
                let translate () = extractProjections ctx state.Plan lam.Body
                let select (projections: (string * ScalarExpr) list) =
                    let rows = LogicalPlan.Project(state.Plan, projections)
                    let body = ExpressionPatterns.unwrap lam.Body
                    match projections with
                    // An object a callback gives is one value, a struct: the rows are its members.
                    | [ column, ScalarExpr.Udf _ ] when (tryExtractMemberBindings body).IsNone && not (typeof<Apache.Arrow.IArrowArray>.IsAssignableFrom body.Type) ->
                        match RowLayout.Members body.Type with
                        | null -> rows
                        | members ->
                            let field (name: string) =
                                ScalarExpr.Function(ScalarFunction.StructFieldByName, [ ScalarExpr.Column column; ScalarExpr.Literal(LiteralValue.String name) ], LogicalType.Unknown)
                            LogicalPlan.Project(rows, [ for m in members -> m.Name, field m.Name ])
                    | _ -> rows
                tryWithSubqueries lam.Body translate select
                |> Option.orElseWith (fun () -> translate () |> Option.map select)
                |> Option.map (fun plan -> plan, RowShape.Empty))

    /// A selector whose body is the whole element of a subquery: read natively as the one member of a row, and taken from
    /// that row on the client, as it may be null. None for another selector, or one that does not translate.
    let private tryElementFromRow (state: CompiledLogicalQuery) (rowShape: RowShape) (ownColumns: string list) (lam: LambdaExpression) : CompiledLogicalQuery option =
        if not (isSubqueryElement lam.Body) then
            None
        else
            let rowType = typedefof<ValueTuple<_>>.MakeGenericType lam.Body.Type
            let wrapped = Expression.Lambda(Expression.New(rowType.GetConstructor [| lam.Body.Type |], lam.Body), lam.Parameters)
            tryProject state rowShape ownColumns wrapped
            |> Option.map (fun (plan, shape) ->
                let row = Expression.Parameter(rowType, "row")
                clientMap shape (Expression.Lambda(Expression.Field(row, "Item1"), row)) { state with Plan = plan })

    /// A selector with the sequences its rows hold listed: a member of type `IEnumerable<T>` (the matches of a GroupJoin, a query of
    /// each row's), or the row itself, is what LINQ to Objects makes as it is read, and an engine's row holds a list of. None where
    /// it holds none. (An `IQueryable<T>` is no list; a constructor's parameter says which of them a member is.)
    let tryListSequences (lam: LambdaExpression) : LambdaExpression option =
        let isSequence (t: Type) = t.IsGenericType && t.GetGenericTypeDefinition() = typedefof<System.Collections.Generic.IEnumerable<_>>
        let mutable listed = false
        let isList (value: Expression) = let t = (ExpressionPatterns.unwrap value).Type in t.IsArray || t.IsClass
        let rec listedAs (t: Type) (value: Expression) : Expression =
            if isSequence t && not (isList value) then
                listed <- true
                Expression.Call(typeof<System.Linq.Enumerable>, "ToArray", t.GetGenericArguments(), value)
            else
                match value with
                | :? NewExpression as made when made.Arguments.Count > 0 && not (isNull made.Constructor) && not (isValueConstruction made) ->
                    let arguments = Seq.map2 (fun (p: Reflection.ParameterInfo) argument -> listedAs p.ParameterType argument) (made.Constructor.GetParameters()) made.Arguments
                    made.Update arguments
                | :? MemberInitExpression as made ->
                    let bindings =
                        made.Bindings
                        |> Seq.map (function
                            | :? MemberAssignment as assigned ->
                                let t = match assigned.Member with :? Reflection.PropertyInfo as p -> p.PropertyType | m -> (m :?> Reflection.FieldInfo).FieldType
                                assigned.Update(listedAs t assigned.Expression) :> MemberBinding
                            | other -> other)
                    made.Update(made.NewExpression, bindings)
                | _ -> value
        let body = listedAs lam.ReturnType lam.Body
        if listed then Some(Expression.Lambda(body, lam.Parameters)) else None

    /// Whether the elements of a query are those that `stages`, its last ones, are given: steps that choose or order rows.
    let keepElements (stages: LinqStage list) : bool =
        stages
        |> List.forall (function
            | LinqStage.Filter _ | LinqStage.Sort _ | LinqStage.Take _ | LinqStage.Skip _ | LinqStage.TakeLast _ | LinqStage.SkipLast _ | LinqStage.Reverse -> true
            | _ -> false)

    /// Select: a native projection, an entity reshaping, or a client projection.
    let project (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (lam: LambdaExpression) : CompiledLogicalQuery =
        match tryProject state rowShape (SchemaInference.inferPlanSchema state.Plan).ColumnNames lam with
        | Some(plan, shape) -> continueWith { state with Plan = plan } shape tail
        | None ->
            let columns = (SchemaInference.inferPlanSchema state.Plan).ColumnNames
            let scope = CompilationScope.Current
            let reason = scope.FallbackReason
            // (Not before a step that makes other elements: it may take the sequence for the rows it is, as a left join does.)
            match (if keepElements tail then tryListSequences lam |> Option.bind (tryProject state rowShape columns) else None) with
            | Some(plan, shape) ->
                scope.FallbackReason <- None
                continueWith { state with Plan = plan } shape tail
            | None ->
                scope.FallbackReason <- reason
                let held = tryElementFromRow state rowShape columns lam
                continueWith (held |> Option.defaultWith (fun () -> clientMap rowShape lam state)) RowShape.Empty tail

    /// Select, Where, TakeWhile or SkipWhile by a lambda over the row and its position: the position is a column of the
    /// rows while the lambda runs. A lambda that does not translate so, or holds a subquery, runs as the plain operator over
    /// the pairs of a row and its position.
    let positional (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (operator: string) (lam: LambdaExpression) : CompiledLogicalQuery =
        let columns = (SchemaInference.inferPlanSchema state.Plan).ColumnNames
        let position = CompilationScope.Current.FreshName "position"
        let numbered =
            LogicalPlan.WithColumns(
                LogicalPlan.WithRowIndex(state.Plan, position, Some 0u),
                [ position, ScalarExpr.Cast(ScalarExpr.Column position, LogicalTypes.Int32, false) ])
        let row, index = lam.Parameters.[0], lam.Parameters.[1]
        let columnOf (name: string) (t: Type) = Expression.Parameter(t, $"__key_col_{name}") :> Expression
        let overPosition (lambda: LambdaExpression) =
            let body =
                { new ExpressionVisitor() with
                    override _.VisitParameter(p: ParameterExpression) =
                        if obj.ReferenceEquals(p, index) then
                            columnOf position p.Type
                        elif obj.ReferenceEquals(p, row) && ClrTypeHelper.IsSupportedSimpleType p.Type then
                            // A sequence of single values: beside the position its one column needs its name.
                            match columns with
                            | [ column ] -> columnOf column p.Type
                            | _ -> p
                        else
                            p }.Visit lambda.Body
            Expression.Lambda(body, row)
        let overRow = overPosition lam
        let numberedState = { state with Plan = numbered }
        let withoutPosition (plan: LogicalPlan) = LogicalPlan.Project(plan, columns |> List.map (fun c -> c, ScalarExpr.Column c))
        let direct =
            match operator with
            // The position read inside a subquery is a value of the row around it.
            | _ when SubqueryPatterns.containsSubquery lam.Body -> None
            | "Select" ->
                match ExpressionPatterns.unwrap lam.Body with
                | :? ParameterExpression as p when obj.ReferenceEquals(p, row) -> Some(state.Plan, rowShape)
                | _ -> tryProject numberedState rowShape columns overRow
            | "Where" -> tryFilter numberedState rowShape overRow |> Option.map (fun plan -> withoutPosition plan, rowShape)
            | _ ->
                tryTakeSkipWhile numberedState rowShape (operator = "SkipWhile") overRow
                |> Option.map (fun plan -> withoutPosition plan, rowShape)
        match direct with
        | Some(plan, shape) -> continueWith { state with Plan = plan } shape tail
        | None ->
            let beside, ofPair = splitResultSelector lam
            let pair = overPosition beside
            match tryProject numberedState rowShape columns pair with
            | Some(plan, shape) ->
                let toRow () =
                    let p = ofPair.Parameters.[0]
                    LinqStage.Project(Expression.Lambda(Expression.Field(p, "Item1"), p))
                let steps =
                    match operator with
                    | "Select" -> [ LinqStage.Project ofPair ]
                    | "Where" -> [ LinqStage.Filter ofPair; toRow () ]
                    | "TakeWhile" -> [ LinqStage.TakeWhile ofPair; toRow () ]
                    | _ -> [ LinqStage.SkipWhile ofPair; toRow () ]
                continueWith { state with Plan = plan } shape (steps @ tail)
            | None -> continueWith (fallback state) rowShape tail

    /// The rows in a random order, another one each time the plan runs.
    let shuffle (plan: LogicalPlan) : LogicalPlan =
        let columns = (SchemaInference.inferPlanSchema plan).ColumnNames
        let number = CompilationScope.Current.FreshName "number"
        let place = ScalarExpr.Function(ScalarFunction.ShuffleRows, [ ScalarExpr.Column number ], LogicalType.Unknown)
        let shuffled = LogicalPlan.Sort(LogicalPlan.WithRowIndex(plan, number, Some 0u), [ { Expr = place; Descending = false; NullsLast = false } ])
        LogicalPlan.Project(shuffled, columns |> List.map (fun c -> c, ScalarExpr.Column c))

    /// Of the plan's last `last` rows, those before position `until` of them all.
    let takeLastUntil (plan: LogicalPlan) (last: uint32) (until: int) : LogicalPlan =
        let columns = (SchemaInference.inferPlanSchema plan).ColumnNames
        let number = CompilationScope.Current.FreshName "number"
        let lastRows = LogicalPlan.Limit(LogicalPlan.WithRowIndex(plan, number, Some 0u), -int64 last, last)
        let before =
            ScalarExpr.Binary(BinaryOp.Lt, ScalarExpr.Cast(ScalarExpr.Column number, LogicalTypes.Int64, false), ScalarExpr.Literal(LiteralValue.Int64(int64 until)))
        LogicalPlan.Project(LogicalPlan.Filter(lastRows, before), columns |> List.map (fun c -> c, ScalarExpr.Column c))

    /// Take, Skip, TakeLast or SkipLast of a count read from the row of a query around this one: a condition on the rows'
    /// numbers, from the end for the last two. A count below 1 is 0, as in LINQ.
    let countFromRow (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (operator: string) (count: Expression) : CompiledLogicalQuery =
        match ExprTranslator.tryTranslateToScalar (StageContext.makeCtx RowShape.Empty typeof<obj> "__rows" state.Plan) count with
        | Some count ->
            let columns = (SchemaInference.inferPlanSchema state.Plan).ColumnNames
            let number = CompilationScope.Current.FreshName "number"
            let asLong (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.Int64, false)
            let fromEnd = operator.EndsWith "Last"
            let turned (plan: LogicalPlan) = if fromEnd then LogicalPlan.Reverse plan else plan
            let comparison = if operator.StartsWith "Take" then BinaryOp.Lt else BinaryOp.GtEq
            let chosen =
                LogicalPlan.Filter(
                    LogicalPlan.WithRowIndex(turned state.Plan, number, Some 0u),
                    ScalarExpr.Binary(comparison, asLong (ScalarExpr.Column number), asLong count))
            let plan = turned (LogicalPlan.Project(chosen, columns |> List.map (fun c -> c, ScalarExpr.Column c)))
            continueWith { state with Plan = plan } rowShape tail
        | None ->
            CompilationScope.Current.FallbackReason <- Some $"The count of {operator} is not translated: {count}"
            continueWith (fallback state) rowShape tail

    /// The orders a key selector sorts by, or None when it does not translate.
    let sortOrders (ctx: TranslationContext) (key: LambdaExpression) (isDesc: bool) (nullsLast: bool) : SortOrder list option =
        ExprTranslator.tryTranslateToScalar ctx key.Body
        |> Option.map (fun s ->
            // An enum key sorts by its underlying values (a column of its names does not).
            let s =
                match ScalarExprOps.tryEnumMapping key.Body.Type with
                | Some mapping -> ScalarExpr.EnumConvert(EnumConversion.Ordered, s, mapping)
                | None -> s
            // A floating key sorts NaN as .NET does (see NaNSemantics.sortOrders).
            NaNSemantics.sortOrders key.Body.Type { SortOrder.Expr = s; Descending = isDesc; NullsLast = nullsLast })

    /// OrderBy over a key selector, or ThenBy (`breaksTies`), whose key joins those of the sort before it. Sorts are stable:
    /// an OrderBy over sorted rows keeps their order where its key ties.
    let sort (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (lam: LambdaExpression) (isDesc: bool) (nullsLast: bool) (breaksTies: bool) : CompiledLogicalQuery =
        let p = lam.Parameters.[0]
        match sortOrders (StageContext.makeCtx rowShape p.Type p.Name state.Plan) lam isDesc nullsLast with
        | Some newOrders ->
            let newPlan =
                match state.Plan with
                | LogicalPlan.Sort(input, prevOrders) when breaksTies -> LogicalPlan.Sort(input, prevOrders @ newOrders)
                | _ -> LogicalPlan.Sort(state.Plan, newOrders)
            continueWith { state with Plan = newPlan } rowShape tail
        | None ->
            // A key that reads another query (`orderby orders.Count(o => o.Id == c.Id)`) is a column while the rows are sorted,
            // with those of the ThenBys after it.
            let thenBys = tail |> List.takeWhile (function LinqStage.Sort(_, _, _, true) -> true | _ -> false)
            let run = LinqStage.Sort(lam, isDesc, nullsLast, breaksTies) :: thenBys
            let keyed = run |> List.choose (function LinqStage.Sort(l, isDesc, nullsLast, _) -> Some(l, isDesc, nullsLast) | _ -> None)
            let columns = (SchemaInference.inferPlanSchema state.Plan).ColumnNames
            let named = columns |> List.map (fun c -> c, ScalarExpr.Column c)
            let keys () =
                let translated = keyed |> List.map (fun (l, isDesc, nullsLast) -> sortOrders (StageContext.makeCtx rowShape l.Parameters.[0].Type l.Parameters.[0].Name state.Plan) l isDesc nullsLast)
                if translated |> List.forall Option.isSome then Some(translated |> List.collect Option.get |> List.map (fun o -> CompilationScope.Current.FreshName "sort", o)) else None
            // A ThenBy goes on with the orders of the sort before it.
            let rows, before =
                match state.Plan with
                | LogicalPlan.Sort(input, orders) when breaksTies -> input, orders
                | plan -> plan, []
            let mutable orders = before
            let withKeys =
                let bodies = keyed |> List.map (fun (l, _, _) -> l.Body)
                tryWithSubqueries (bodies |> List.tryFind SubqueryPatterns.containsSubquery |> Option.defaultValue lam.Body) keys (fun keys ->
                    orders <- before @ (keys |> List.map (fun (name, o) -> { o with Expr = ScalarExpr.Column name }))
                    LogicalPlan.Project(rows, named @ (keys |> List.map (fun (name, o) -> name, o.Expr))))
            match withKeys with
            | Some plan ->
                continueWith { state with Plan = LogicalPlan.Project(LogicalPlan.Sort(plan, orders), named) } rowShape (List.skip thenBys.Length tail)
            | None -> continueWith (fallback state) rowShape tail

    /// Order() / OrderDescending(): sorts by the first column.
    let sortDefault (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (isDesc: bool) (nullsLast: bool) : CompiledLogicalQuery =
        let cols = (SchemaInference.inferPlanSchema state.Plan).ColumnNames
        let targetCol = if cols.Length > 0 then cols.[0] else ""
        let newOrder = { SortOrder.Expr = ScalarExpr.Column targetCol; Descending = isDesc; NullsLast = nullsLast }
        continueWith { state with Plan = LogicalPlan.Sort(state.Plan, [ newOrder ]) } rowShape tail

    /// Distinct: the first of the rows that read the same. A row whose entities are still the flat columns of a join
    /// (`select new { k }`) holds the other columns of the join too, which tell apart rows LINQ takes as equal: it goes by
    /// the columns its members read.
    let distinct (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) : CompiledLogicalQuery =
        let subset = if rowShape.HasPathScopes then Some(rowShape.PathEntries |> List.map snd |> List.distinct) else None
        continueWith { state with Plan = LogicalPlan.Distinct(state.Plan, subset, DistinctKeep.First, true) } rowShape tail

    /// The first row of each key (DistinctBy, and UnionBy over the rows of both).
    let distinctRows (rowShape: RowShape) (plan: LogicalPlan) (key: LambdaExpression) : LogicalPlan option =
        let row = key.Parameters.[0]
        ProjectionExtraction.tryKeyColumns (StageContext.makeCtx rowShape row.Type row.Name plan) plan key
        |> Option.map (fun (keyed, keys) ->
            let distinct = LogicalPlan.Distinct(keyed, Some(List.distinct keys), DistinctKeep.First, true)
            if obj.ReferenceEquals(keyed, plan) then distinct
            else LogicalPlan.Project(distinct, (SchemaInference.inferPlanSchema plan).ColumnNames |> List.map (fun c -> c, ScalarExpr.Column c)))

    /// DistinctBy.
    let distinctBy (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (lam: LambdaExpression) : CompiledLogicalQuery =
        match distinctRows rowShape state.Plan lam with
        | Some plan -> continueWith { state with Plan = plan } rowShape tail
        | None ->
            continueWith (fallback state) rowShape tail
