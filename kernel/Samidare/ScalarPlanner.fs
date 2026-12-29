namespace Kaminari.Samidare

open System
open System.Collections
open System.Collections.Generic
open System.Linq
open System.Linq.Expressions
open System.Reflection
open Kaminari.Samidare.IR
open Kaminari.Sazanami.Marshalling

/// Managed operation applied by the backend to the rows of a collected plan.
[<RequireQualifiedAccess>]
type RowsOp =
    /// Row count, optionally filtered by a managed predicate. Yields int64.
    | Count of sourceType: Type * predicate: Delegate
    /// "AnyPredicate" / "AllPredicate" over a managed predicate. Yields bool.
    | BoolPredicate of methodName: string * sourceType: Type * predicate: Delegate
    /// Any(), optionally with a managed predicate. Yields bool.
    | Any of sourceType: Type * predicate: Delegate
    /// First / Last / Single (OrDefault) row fetch. Yields the raw entity.
    | RowFetch of kindName: string * isOrDefault: bool * targetType: Type * predicate: Delegate * defaultValue: obj
    /// Managed numeric fold for Sum / Min / Max / Average. Yields NoRows on an empty input.
    /// Row at a fixed position of an already sliced plan. Yields NoRows on an empty input.
    | ElementAt of targetType: Type * index: int64
    /// Managed Contains(item, comparer). Yields bool.
    | Contains of elemType: Type * item: obj * comparer: obj
    /// First row of an already sorted and sliced plan. Yields NoRows on an empty input.
    | FirstRow of elemType: Type
    /// Managed MinBy / MaxBy. Yields the raw winner entity.
    | ExtremumBy of methodName: string * sourceType: Type * keyType: Type * keySelector: Delegate * comparer: obj
    /// Managed SequenceEqual against another plan. Yields bool.
    | SequenceEqualPlan of other: LogicalPlan * elemType: Type * comparer: obj
    /// Managed SequenceEqual against an in-memory sequence. Yields bool.
    | SequenceEqualSeq of other: IEnumerable * elemType: Type * comparer: obj

/// Declarative description of how a backend executes a scalar / single-row LINQ terminal.
[<RequireQualifiedAccess>]
type ScalarTerminal =
    /// Collects a single-cell row-count plan and reads it as int64.
    | RowCount of plan: LogicalPlan
    /// Collects a single-cell plan and reads the boxed value.
    | ScalarValue of plan: LogicalPlan
    /// Collects the plan (already limited to at most one row) and reports whether any row exists.
    | HasRows of plan: LogicalPlan
    /// Collects both plans and compares them for full frame equality (height first).
    | FramesEqual of left: LogicalPlan * right: LogicalPlan
    /// Collects the plan and applies a managed operation to its rows.
    | Rows of plan: LogicalPlan * op: RowsOp
    /// The value of another terminal, planned and run in its place by the same provider: of the result's type, or with
    /// `negated` a bool whose opposite is the result.
    | Replanned of terminal: Expression * negated: bool
    /// Enumerates the query `source` and makes the value of its elements in .NET. With `few`, the query gives at most a
    /// few elements (First over rows made in memory: the engine chose them already); else it is client evaluation of all.
    | OverElements of source: Expression * few: bool * compute: Func<IEnumerable, obj>
    /// Result known at planning time.
    | Constant of value: obj

/// Raw outcome of running a ScalarTerminal, before managed post-processing.
[<RequireQualifiedAccess>]
type ScalarOutcome =
    | Value of obj
    | NoRows

/// A planned scalar terminal: what the backend executes and how its raw outcome becomes the LINQ result.
type ScalarQuery<'T> =
    {
        Terminal: ScalarTerminal
        Finish: ScalarOutcome -> 'T
    }

/// A planned scalar terminal together with the sources its plans scan, indexed by slot.
type PlannedScalar<'T> =
    {
        Query: ScalarQuery<'T>
        Sources: SourceBinding array
        /// Whether a row the terminal reads may stand for a missing element (CompiledLogicalQuery.RowsMayBeMissing).
        RowsMayBeMissing: bool
        /// The slots of the sources whose said order the plans lean on (CompiledLogicalQuery.InOrder).
        InOrder: int array
    }

/// Resolved predicate: native pushdown as a symbolic ScalarExpr, or a composed managed predicate.
type internal ResolvedPredicate =
    | Pushdown of ScalarExpr
    | Client of effectiveType: Type * pred: Delegate

/// Compiled source sequence of a scalar terminal.
type internal ScalarSource =
    {
        Plan: LogicalPlan
        /// True when the source has client predicates or requires full client fallback. Such sources are
        /// evaluated with LINQ-to-Objects over the enumerated rows and never reach the native terminal paths.
        RequiresClientEvaluation: bool
        ClientProjection: (Type * Func<obj, obj>) option
        /// True when the plan's rows are a transparent identifier whose entities are still flat columns
        /// (CompiledLogicalQuery.RowShape): its rows are read through the enumerated source, which packs them.
        HasRowScopes: bool
        /// CompiledLogicalQuery.RowsMayBeMissing.
        RowsMayBeMissing: bool
    }

/// Pure planner for LINQ scalar & single-row terminal operations
/// (Count, LongCount, Any, All, First*, Last*, Single*, Min, Max, Sum, Average, ElementAt*, Contains,
/// SequenceEqual, MinBy, MaxBy, Aggregate). Produces a backend-agnostic ScalarQuery; no native resources are touched.
module internal ScalarPlanner =

    /// Checks whether a LINQ method is a scalar or single-element terminal reduction.
    let isScalarReductionMethod (m: MethodInfo) : bool =
        match m.Name with
        | "Count"
        | "LongCount"
        | "Sum"
        | "Average"
        | "Min"
        | "Max"
        | "First"
        | "FirstOrDefault"
        | "Single"
        | "SingleOrDefault"
        | "Last"
        | "LastOrDefault"
        | "Any"
        | "All"
        | "Contains"
        | "ElementAt"
        | "ElementAtOrDefault"
        | "SequenceEqual"
        | "MinBy"
        | "MaxBy"
        | "Aggregate" -> true
        | _ -> false

    let private planColumns (plan: LogicalPlan) : string list =
        (SchemaInference.inferPlanSchema plan).ColumnNames

    /// Wraps a plan so that collecting it yields at most one row.
    let private firstRowOf (plan: LogicalPlan) : LogicalPlan = LogicalPlan.Limit(plan, 0L, 1u)

    /// Wraps a plan so that collecting it tells whether it has rows: in which order is nothing to sort for.
    let private anyRowOf (plan: LogicalPlan) : LogicalPlan = firstRowOf (Passes.GroupOrderRelaxation.applyToRowsAlone plan)

    /// Resolves the predicate into either native ScalarExpr pushdown or a composed client Func<obj, bool>.
    let private tryResolvePredicate
        (src: ScalarSource)
        (elemType: Type)
        (predLambdaOpt: LambdaExpression option)
        : ResolvedPredicate voption =
        match predLambdaOpt with
        | None -> ValueNone
        | Some predLambda ->
            let nativeFilterOpt =
                if src.ClientProjection.IsNone then
                    let ctx = SubqueryPatterns.createContextForType elemType src.Plan predLambda.Parameters.[0].Name
                    tryTranslateToScalar ctx predLambda.Body
                else
                    None

            match nativeFilterOpt with
            | Some filterExpr -> ValueSome(Pushdown filterExpr)
            | None ->
                let compiledPred = predLambda.Compile()
                let predArgType = predLambda.Parameters.[0].Type

                match src.ClientProjection with
                | Some(sourceType, projFunc) ->
                    let combinedPred =
                        LinqReflectionCache.CreateComposedPredicate(sourceType, projFunc, compiledPred, predArgType)
                    ValueSome(Client(sourceType, combinedPred))
                | None -> ValueSome(Client(predArgType, compiledPred))

    /// Maps standard reduction method names to symbolic aggregate expressions.
    let private resolveScalarAggExpr (methodName: string) (colExpr: ScalarExpr) : ScalarExpr =
        match methodName with
        | "Sum" -> ScalarExpr.Aggregation(AggKind.Sum, Some colExpr, false)
        | "Average" -> ScalarExpr.Aggregation(AggKind.Mean, Some colExpr, false)
        | _ -> ScalarExpr.Aggregation(AggKind.Len, None, false)

    /// Builds a symbolic equality filter matching an item (scalar primitive or composite entity/record)
    /// against the columns of the target plan. None where a member has no column or no literal: the rows are compared then,
    /// as for an item of nulls alone among rows that may be missing (`mayMiss`), which have no values either.
    let private buildItemEqualityFilter (elemType: Type) (itemVal: obj) (targetPlan: LogicalPlan) (mayMiss: bool) : ScalarExpr option =
        if isNull itemVal then
            // Among values, the null of their one column.
            match planColumns targetPlan with
            | [ only ] when ClrTypeHelper.IsScalarType elemType -> Some(ScalarExpr.Unary(UnaryOp.IsNull, ScalarExpr.Column only))
            | _ -> None
        else
            let itemType = itemVal.GetType()

            if ClrTypeHelper.IsScalarType itemType then
                let targetCol =
                    match planColumns targetPlan with
                    | first :: _ -> first
                    | [] -> ""
                Some(ScalarExpr.Binary(BinaryOp.Eq, ScalarExpr.Column targetCol, ScalarExprOps.toLiteral itemVal itemType))
            else
                let columns = planColumns targetPlan
                let values =
                    itemType.GetProperties(BindingFlags.Public ||| BindingFlags.Instance)
                    |> Array.map (fun p -> p, p.GetValue itemVal)
                let conditions =
                    values
                    |> Array.map (fun (p, v) ->
                        if not (List.contains p.Name columns) then None
                        elif isNull v then Some(ScalarExpr.Unary(UnaryOp.IsNull, ScalarExpr.Column p.Name))
                        else
                            ScalarExprOps.tryToLiteral v p.PropertyType
                            |> Option.map (fun literal -> ScalarExpr.Binary(BinaryOp.Eq, ScalarExpr.Column p.Name, literal)))

                if conditions.Length = 0 || conditions |> Array.exists Option.isNone || mayMiss && values |> Array.forall (snd >> isNull) then
                    None
                else
                    Some(conditions |> Array.map Option.get |> Array.reduce (fun acc c -> ScalarExpr.Binary(BinaryOp.And, acc, c)))

    /// Extracts the effective source element type considering client projections.
    let private getEffectiveSourceType (clientProjOpt: (Type * Func<obj, obj>) option) (elemType: Type) : Type =
        clientProjOpt |> Option.map fst |> Option.defaultValue elemType

    /// Extracts the optional comparer instance from arguments if supplied.
    let private tryExtractComparer (rest: Expression list) : obj =
        match rest with
        | [ comparerExpr ] -> PartialEvaluator.tryEvaluate comparerExpr |> Option.toObj
        | _ -> null

    /// A result as its type. A null is one of any class: the cast of F# refuses it for a record.
    let private asResult<'T> (value: obj) : 'T = if isNull value && not typeof<'T>.IsValueType then Unchecked.defaultof<'T> else value :?> 'T

    /// The result of a fetched row: through the client projection, where there is one, with the default for no row.
    let private projectClientResult<'T>
        (clientProjOpt: (Type * Func<obj, obj>) option)
        (defaultVal: obj)
        (rawEntity: obj)
        : 'T =
        match clientProjOpt with
        | Some _ when isNull rawEntity -> asResult<'T> defaultVal
        | Some(_, projFunc) -> asResult<'T> (projFunc.Invoke rawEntity)
        // The row as it was read: a null is the element's, the default for want of one was given to the fetch.
        | None -> asResult<'T> rawEntity

    /// Composes a client-side projection Func<obj, obj> with a downstream typed LambdaExpression selector,
    /// producing a single compiled Delegate of type Func<TSource, TReturn>.
    let private composeClientSelector
        (sourceType: Type)
        (elemType: Type)
        (projFunc: Func<obj, obj>)
        (selector: LambdaExpression)
        : Delegate =
        let compiledSel = selector.Compile()
        let p = Expression.Parameter(sourceType, "src")
        let castObj = Expression.Convert(p, typeof<obj>)
        let projCall = Expression.Invoke(Expression.Constant(projFunc), castObj)
        let castElem = Expression.Convert(projCall, elemType)
        let selCall = Expression.Invoke(Expression.Constant(compiledSel), castElem)
        let lambdaType = typedefof<Func<_, _>>.MakeGenericType(sourceType, selector.ReturnType)
        Expression.Lambda(lambdaType, selCall, p).Compile()

    let private valueOf (outcome: ScalarOutcome) : obj =
        match outcome with
        | ScalarOutcome.Value v -> v
        | ScalarOutcome.NoRows -> null

    let private castFinish<'T> : ScalarOutcome -> 'T = fun outcome -> asResult<'T> (valueOf outcome)

    /// Plans First / Last / Single (and their OrDefault variants) over a compiled source.
    let private planRowFetch<'TResult>
        (kind: RowFetchKind)
        (isOrDefault: bool)
        (userDefValOpt: obj option)
        (src: ScalarSource)
        (elemType: Type)
        (predLambdaOpt: LambdaExpression option)
        : ScalarQuery<'TResult> =

        let resolvedPred = tryResolvePredicate src elemType predLambdaOpt
        let userDefVal = defaultArg userDefValOpt (ClrTypeHelper.GetDefaultValue elemType)

        let offset, len, kindName =
            match kind with
            | RowFetchKind.First -> 0L, 1u, "First"
            | RowFetchKind.Last -> -1L, 1u, "Last"
            | RowFetchKind.Single -> 0L, 2u, "Single"

        let fetch targetType pred defVal = RowsOp.RowFetch(kindName, isOrDefault, targetType, pred, defVal)

        match resolvedPred with
        | ValueSome(Pushdown filterExpr) ->
            {
                Terminal = ScalarTerminal.Rows(LogicalPlan.Limit(LogicalPlan.Filter(src.Plan, filterExpr), offset, len), fetch elemType null userDefVal)
                Finish = castFinish<'TResult>
            }

        | ValueSome(Client(srcType, combinedPred)) ->
            enforceClientPredicatePolicy (kindName, predLambdaOpt)
            let defVal = if src.ClientProjection.IsSome then ClrTypeHelper.GetDefaultValue srcType else userDefVal
            {
                Terminal = ScalarTerminal.Rows(src.Plan, fetch srcType combinedPred defVal)
                Finish = fun outcome -> projectClientResult<'TResult> src.ClientProjection userDefVal (valueOf outcome)
            }

        | ValueNone ->
            let targetType = getEffectiveSourceType src.ClientProjection elemType
            let plan = LogicalPlan.Limit(src.Plan, offset, len)
            let defVal = if src.ClientProjection.IsSome then ClrTypeHelper.GetDefaultValue targetType else userDefVal
            {
                Terminal = ScalarTerminal.Rows(plan, fetch targetType null defVal)
                Finish = fun outcome -> projectClientResult<'TResult> src.ClientProjection userDefVal (valueOf outcome)
            }

    let private planWith<'TResult>
        (backend: IQueryBackend)
        (sources: SourceRegistry)
        (provider: IQueryProvider)
        (sourceCache: Dictionary<Expression, ScalarSource>)
        (expression: Expression)
        : ScalarQuery<'TResult> =
        let targetType = typeof<'TResult>

        // What the terminal makes of the rows is the same in any order (those it reads in .NET are asked for anew, in theirs).
        let rowsAlone =
            match expression with
            | :? MethodCallExpression as call ->
                (match call.Method.Name with
                 | "Count" | "LongCount" | "Any" | "All" | "Contains" | "Sum" | "Average" | "Min" | "Max" -> true
                 | _ -> false)
            | _ -> false

        let resolveSource (src: Expression) : ScalarSource =
            match sourceCache.TryGetValue src with
            | true, cached -> cached
            | _ ->
                let resolved =
                    match provider.CreateQuery src with
                    | :? IInternalPlanSource as ps ->
                        let compiled, requiresClientEvaluation, clientProjOpt = ps.GetLogicalPlanInfo rowsAlone
                        {
                            Plan = sources.Adopt(compiled.Plan, compiled.Sources, compiled.InOrder)
                            RequiresClientEvaluation = requiresClientEvaluation
                            ClientProjection = clientProjOpt
                            HasRowScopes = not compiled.RowShape.IsEmpty
                            RowsMayBeMissing = compiled.RowsMayBeMissing
                        }
                    | _ -> failwith $"Unable to extract a logical plan from query source: {src}"
                sourceCache.[src] <- resolved
                resolved

        /// Whether the terminal's source has client predicates or full client fallback, its elements are groups (its plan's
        /// rows are not), or it reads rows whose entities are still flat join scopes (only a plain count or existence
        /// check does not). Aggregate already evaluates over the enumerated source and is excluded.
        let requiresClientEvaluation (m: MethodInfo) (source: Expression) : bool =
            let elemType = getSequenceElementType source.Type
            let src = resolveSource source
            let isRowCountOnly =
                (m.Name = "Count" || m.Name = "LongCount" || m.Name = "Any") && m.GetParameters().Length = 1

            m.Name <> "Aggregate"
            && (isGroupingType elemType || src.RequiresClientEvaluation || m.GetParameters().Length > 1 && ConstructedRows.areElementsOf source || src.HasRowScopes && not isRowCountOnly)

        /// Evaluates the terminal with LINQ-to-Objects over the rows produced by enumerating the source query, which gives
        /// a few of them at most where `few` says so. Enumeration applies client predicates / full fallback (and the
        /// pipeline policy) exactly like ToList().
        let evaluateOverRows (few: bool) (m: MethodInfo) (source: Expression) (rest: Expression list) : ScalarQuery<'TResult> =
            let compute (elements: IEnumerable) : obj =
                let elemType = getSequenceElementType source.Type
                let rows = Expression.Constant(elements, typedefof<IEnumerable<_>>.MakeGenericType elemType)
                let localRows = Expression.Call(LinqReflectionCache.GetEnumerableMethod("ToList", 1, [| elemType |]), rows)
                let localQuery = Expression.Call(LinqReflectionCache.GetQueryableMethod("AsQueryable", 1, [| elemType |]), localRows)
                let terminalCall = Expression.Call(m, (localQuery :> Expression) :: rest) :> Expression
                let terminalCall = if isGroupingType elemType || readsMadeElements source then TextOrder.makeOrdinal terminalCall else terminalCall
                Expression.Lambda<Func<obj>>(Expression.Convert(terminalCall, typeof<obj>)).Compile().Invoke()

            { Terminal = ScalarTerminal.OverElements(source, few, Func<_, _> compute); Finish = castFinish<'TResult> }

        let evaluateOverClientRows = evaluateOverRows false
        let evaluateOverFewRows = evaluateOverRows true

        /// The terminal `Where(pred).terminal()` in place of `terminal(pred)`: the source with the predicate as a step of
        /// its own, through the passes every step goes through (a predicate on the finished plan would stay above it).
        /// None where the engine does not compute the predicate.
        let tryFiltered (source: Expression) (pred: LambdaExpression) : ScalarSource option =
            if typeof<IQueryable>.IsAssignableFrom source.Type then
                let filtered = resolveSource (Expression.Call(typeof<Queryable>, "Where", [| getSequenceElementType source.Type |], source, Expression.Quote pred))
                if filtered.RequiresClientEvaluation || filtered.ClientProjection.IsSome then None else Some filtered
            else
                None

        /// A terminal over a source whose rows are still flat join scopes, rewritten so that the native plan does
        /// the narrowing, or None to enumerate the whole source:
        /// - a predicate becomes a Where and a counted or existence terminal is planned again over it (a plain
        ///   Count / Any over such a source is native);
        /// - First / Single / Last / ElementAt read only the rows they need (Take / TakeLast / Skip), then run over
        ///   those rows;
        /// - an aggregate with a scalar selector is planned again over Select(selector), a plain native aggregate.
        /// A terminal that takes one group of a source of groups, or one chunk, reads that one alone.
        let tryNarrowScopedTerminal (m: MethodInfo) (source: Expression) (rest: Expression list) : ScalarQuery<'TResult> option =
            let src = resolveSource source
            if isGroupingType (getSequenceElementType source.Type) || (tryChunk source).IsSome then
                // Only the groups (or chunks) needed are chosen, and their rows fetched.
                let group = getSequenceElementType source.Type
                let chosen (name: string) (count: int) (groups: Expression) : Expression = Expression.Call(typeof<Queryable>, name, [| group |], groups, Expression.Constant count)
                match m.Name, rest with
                | ("First" | "FirstOrDefault"), [] -> Some(evaluateOverFewRows m (chosen "Take" 1 source) [])
                | ("Single" | "SingleOrDefault"), [] -> Some(evaluateOverFewRows m (chosen "Take" 2 source) [])
                | ("Last" | "LastOrDefault"), [] -> Some(evaluateOverFewRows m (chosen "TakeLast" 1 source) [])
                | ("ElementAt" | "ElementAtOrDefault"), [ index ] when index.Type = typeof<int> ->
                    match PartialEvaluator.tryEvaluate index with
                    | Some(:? int as i) when i >= 0 -> Some(evaluateOverFewRows m (source |> chosen "Skip" i |> chosen "Take" 1) [ Expression.Constant 0 ])
                    | _ -> None
                // By a predicate: of the groups it holds for.
                | ("First" | "FirstOrDefault" | "Single" | "SingleOrDefault" | "Last" | "LastOrDefault"), [ CleanLambda predicate ] when isGroupingType group ->
                    let kept = Expression.Call(typeof<Queryable>, "Where", [| group |], source, Expression.Quote predicate)
                    Some { Terminal = ScalarTerminal.Replanned(Expression.Call(typeof<Queryable>, m.Name, [| group |], kept), false); Finish = castFinish<'TResult> }
                // The group of the least or greatest key is the first of them sorted by it, those of a null key last.
                | ("MinBy" | "MaxBy"), [ CleanLambda key ] when isGroupingType group && ClrTypeHelper.IsScalarType key.ReturnType ->
                    let sorted (name: string) (key: LambdaExpression) (groups: Expression) : Expression =
                        Expression.Call(typeof<Queryable>, name, [| group; key.ReturnType |], groups, Expression.Quote key)
                    let ordered =
                        if m.Name = "MaxBy" then sorted "OrderByDescending" key source
                        elif not (NullSemantics.isNullableClrType key.ReturnType) then sorted "OrderBy" key source
                        else
                            let isNull = Expression.Lambda(Expression.Equal(key.Body, Expression.Constant(null, key.ReturnType)), key.Parameters)
                            source |> sorted "OrderBy" isNull |> sorted "ThenBy" key
                    Some { Terminal = ScalarTerminal.Replanned(Expression.Call(typeof<Queryable>, "FirstOrDefault", [| group |], ordered), false); Finish = castFinish<'TResult> }
                | _ -> None
            elif not src.HasRowScopes || src.RequiresClientEvaluation then
                None
            else
                let elemType = getSequenceElementType source.Type
                let call (name: string) (typeArgs: Type array) (args: Expression list) : Expression =
                    Expression.Call(typeof<Queryable>, name, typeArgs, Array.ofList args)
                let where (pred: Expression) = call "Where" [| elemType |] [ source; pred ]
                let negated (pred: Expression) =
                    match ExpressionPatterns.unwrap pred with
                    | :? LambdaExpression as lam -> Some(Expression.Quote(Expression.Lambda(Expression.Not lam.Body, lam.Parameters)) :> Expression)
                    | _ -> None
                let replan (rewritten: Expression) = Some { Terminal = ScalarTerminal.Replanned(rewritten, false); Finish = castFinish<'TResult> }
                let overRows (narrowed: Expression) (args: Expression list) = Some(evaluateOverFewRows m narrowed args)
                let takeOf (n: int) (seq: Expression) = call "Take" [| elemType |] [ seq; Expression.Constant n ]

                match m.Name, rest with
                | ("Count" | "LongCount" | "Any"), [ pred ] -> replan (call m.Name [| elemType |] [ where pred ])
                | "All", [ pred ] ->
                    // All(p) is !Any(!p); the provider executes the Any.
                    negated pred
                    |> Option.map (fun notPred ->
                        let anyFailing = call "Any" [| elemType |] [ where notPred ]
                        { Terminal = ScalarTerminal.Replanned(anyFailing, true); Finish = castFinish<'TResult> })
                | ("First" | "FirstOrDefault"), [] -> overRows (takeOf 1 source) rest
                | ("First" | "FirstOrDefault"), pred :: _ -> overRows (takeOf 1 (where pred)) rest
                | ("Single" | "SingleOrDefault"), [] -> overRows (takeOf 2 source) rest
                | ("Single" | "SingleOrDefault"), pred :: _ -> overRows (takeOf 2 (where pred)) rest
                | ("Last" | "LastOrDefault"), [] -> overRows (call "TakeLast" [| elemType |] [ source; Expression.Constant 1 ]) rest
                | ("Last" | "LastOrDefault"), pred :: _ -> overRows (call "TakeLast" [| elemType |] [ where pred; Expression.Constant 1 ]) rest
                | ("ElementAt" | "ElementAtOrDefault"), [ index ] when index.Type = typeof<int> ->
                    match PartialEvaluator.tryEvaluate index with
                    | Some(:? int as i) when i >= 0 ->
                        overRows (takeOf 1 (call "Skip" [| elemType |] [ source; Expression.Constant i ])) [ Expression.Constant 0 ]
                    | _ -> None
                | ("Min" | "Max" | "Sum" | "Average"), [ selector ] ->
                    match ExpressionPatterns.unwrap selector with
                    | :? LambdaExpression as lam when ClrTypeHelper.IsScalarType lam.ReturnType ->
                        let projected = call "Select" [| elemType; lam.ReturnType |] [ source; selector ]
                        let typeArgs = if m.Name = "Min" || m.Name = "Max" then [| lam.ReturnType |] else [||]
                        replan (call m.Name typeArgs [ projected ])
                    | _ -> None
                | _ -> None

        let extractOptionalLambda (args: Expression list) : LambdaExpression option =
            match args with
            | [ CleanLambda l ] -> Some l
            | _ -> None

        let evaluatedExpr = PartialEvaluator.eval expression
        let evaluatedExpr = SubqueryPatterns.tryReduceGroups evaluatedExpr |> Option.defaultValue evaluatedExpr

        match evaluatedExpr with
        // All over groups is !Any(!p) over them.
        | MethodCall(m, null, source :: [ CleanLambda p ]) when m.Name = "All" && isGroupingType (getSequenceElementType source.Type) ->
            let failing = Expression.Quote(Expression.Lambda(Expression.Not p.Body, p.Parameters))
            let any = Expression.Call(typeof<Queryable>, "Any", [| getSequenceElementType source.Type |], source, failing)
            { Terminal = ScalarTerminal.Replanned(any, true); Finish = castFinish<'TResult> }

        // The least or greatest tuple is the first of the tuples sorted by their members, the order of Comparer<T>.Default.
        // Missing tuples (null, a Nullable's none) are skipped (none when the selector builds the tuple), and of none the
        // result is missing; of value tuples none throws, as First does.
        | MethodCall(m, null, source :: selector) when
            (m.Name = "Min" || m.Name = "Max") && m.DeclaringType = typeof<Queryable>
            && (let t = ClrTypeHelper.GetUnderlyingOrSelf targetType in t.Namespace = "System" && typeof<System.Runtime.CompilerServices.ITuple>.IsAssignableFrom t)
            && (match selector with [] -> true | [ CleanLambda _ ] -> true | _ -> false)
            ->
            let call (name: string) (typeArgs: Type array) (args: Expression list) = Expression.Call(typeof<Queryable>, name, typeArgs, Array.ofList args) :> Expression
            let tuples =
                match selector with
                | [ s ] -> call "Select" [| getSequenceElementType source.Type; targetType |] [ source; s ]
                | _ -> source
            let lambda (keyType: Type) (body: ParameterExpression -> Expression) =
                let t = Expression.Parameter(targetType, "t")
                Expression.Quote(Expression.Lambda(Expression.GetFuncType(targetType, keyType), body t, [ t ])) :> Expression
            let tuple = ClrTypeHelper.GetUnderlyingOrSelf targetType
            let mayMiss = not targetType.IsValueType || tuple <> targetType
            let built = match selector with [ CleanLambda l ] -> RowExpressions.buildsTuple l.Body | _ -> false
            let present =
                if not mayMiss || built then tuples
                else call "Where" [| targetType |] [ tuples; lambda typeof<bool> (fun t -> Expression.NotEqual(t, Expression.Constant(null, targetType))) ]
            let key = lambda tuple (fun t -> if tuple <> targetType then Expression.Property(t, "Value") else t)
            let sorted = call (if m.Name = "Min" then "OrderBy" else "OrderByDescending") [| targetType; tuple |] [ present; key ]
            let first = call (if mayMiss then "FirstOrDefault" else "First") [| targetType |] [ sorted ]
            { Terminal = ScalarTerminal.Replanned(first, false); Finish = castFinish<'TResult> }

        // The number of chunks follows from the number of rows.
        | MethodCall(m, null, [ source ]) when
            (m.Name = "Count" || m.Name = "LongCount" || m.Name = "Any")
            && (match tryChunk source with Some(rows, _) -> not (requiresClientEvaluation m rows) | None -> false)
            ->
            let rows, size = (tryChunk source).Value
            if size <= 0 then raise (ArgumentOutOfRangeException("size", "Chunk size must be positive."))
            let plan = (resolveSource rows).Plan
            if m.Name = "Any" then
                { Terminal = ScalarTerminal.HasRows(anyRowOf plan); Finish = castFinish<'TResult> }
            else
                {
                    Terminal = ScalarTerminal.RowCount(LogicalPlan.Project(plan, [ ("len", ScalarExpr.Aggregation(AggKind.Len, None, false)) ]))
                    Finish = fun outcome -> Convert.ChangeType((valueOf outcome :?> int64 + int64 size - 1L) / int64 size, targetType) :?> 'TResult
                }

        // =========================================================================
        // 0. Sources requiring client evaluation: LINQ-to-Objects over the enumerated rows
        // =========================================================================
        | MethodCall(m, null, source :: rest) when isScalarReductionMethod m && requiresClientEvaluation m source ->
            tryNarrowScopedTerminal m source rest |> Option.defaultWith (fun () -> evaluateOverClientRows m source rest)

        // =========================================================================
        // 1. Count() / LongCount()
        // =========================================================================
        | MethodCall(m, null, source :: rest) when m.Name = "Count" || m.Name = "LongCount" ->
            let src = resolveSource source
            let elemType = getSequenceElementType source.Type
            let predOpt = extractOptionalLambda rest

            let toResult (count: int64) : 'TResult = Convert.ChangeType(count, targetType) :?> 'TResult

            let nativeCount (rows: LogicalPlan) : ScalarQuery<'TResult> =
                let lenPlan =
                    LogicalPlan.Project(rows, [ ("len", ScalarExpr.Aggregation(AggKind.Len, None, false)) ])
                {
                    Terminal = ScalarTerminal.RowCount lenPlan
                    Finish = fun outcome -> valueOf outcome :?> int64 |> toResult
                }

            let clientCount (srcType: Type) (pred: Delegate) : ScalarQuery<'TResult> =
                {
                    Terminal = ScalarTerminal.Rows(src.Plan, RowsOp.Count(srcType, pred))
                    Finish = fun outcome -> valueOf outcome :?> int64 |> toResult
                }

            match predOpt |> Option.bind (tryFiltered source) with
            | Some filtered -> nativeCount filtered.Plan
            | None ->
                match tryResolvePredicate src elemType predOpt with
                | ValueSome(Pushdown filterExpr) -> nativeCount (LogicalPlan.Filter(src.Plan, filterExpr))
                | ValueSome(Client(srcType, combinedPred)) ->
                    enforceClientPredicatePolicy ("Count", predOpt)
                    clientCount srcType combinedPred
                | ValueNone -> nativeCount src.Plan

        // =========================================================================
        // 2. Any / All
        // =========================================================================
        | MethodCall(m, null, source :: rest) when m.Name = "Any" || m.Name = "All" ->
            let isAll = m.Name = "All"
            let src = resolveSource source
            let elemType = getSequenceElementType source.Type
            let predOpt = extractOptionalLambda rest
            let boolFinish (negate: bool) (outcome: ScalarOutcome) : 'TResult =
                let b = valueOf outcome :?> bool
                box (if negate then not b else b) :?> 'TResult

            // All(p) is !Any(!p).
            let sought (pred: LambdaExpression) = if isAll then Expression.Lambda(Expression.Not pred.Body, pred.Parameters) else pred
            match predOpt |> Option.bind (sought >> tryFiltered source) with
            | Some filtered -> { Terminal = ScalarTerminal.HasRows(anyRowOf filtered.Plan); Finish = boolFinish isAll }
            | None ->
            match tryResolvePredicate src elemType predOpt with
            | ValueSome(Pushdown filterExpr) ->
                let effectiveFilter = if isAll then ScalarExpr.Unary(UnaryOp.Not, filterExpr) else filterExpr
                {
                    Terminal = ScalarTerminal.HasRows(anyRowOf (LogicalPlan.Filter(src.Plan, effectiveFilter)))
                    Finish = boolFinish isAll
                }

            | ValueSome(Client(srcType, combinedPred)) ->
                enforceClientPredicatePolicy (m.Name, predOpt)
                let methodName = if isAll then "AllPredicate" else "AnyPredicate"
                {
                    Terminal = ScalarTerminal.Rows(src.Plan, RowsOp.BoolPredicate(methodName, srcType, combinedPred))
                    Finish = boolFinish false
                }

            | ValueNone ->
                if isAll then
                    { Terminal = ScalarTerminal.Constant(box true); Finish = boolFinish false }
                else
                    { Terminal = ScalarTerminal.HasRows(anyRowOf src.Plan); Finish = boolFinish false }

        // =========================================================================
        // 3. First / FirstOrDefault / Last / LastOrDefault / Single / SingleOrDefault
        // =========================================================================
        | MethodCall(m, null, source :: rest) when
            m.Name.StartsWith "First"
            || m.Name.StartsWith "Last"
            || m.Name.StartsWith "Single"
            ->

            let kind =
                if m.Name.StartsWith "First" then RowFetchKind.First
                elif m.Name.StartsWith "Last" then RowFetchKind.Last
                else RowFetchKind.Single

            let isOrDefault = m.Name.EndsWith "OrDefault"
            let elemType = getSequenceElementType source.Type

            let predLambdaOpt, defValOpt =
                match rest with
                | [ CleanLambda p ] -> Some p, None
                | [ CleanLambda p; defExpr ] -> Some p, PartialEvaluator.tryEvaluate defExpr
                | [ defExpr ] when not (typeof<LambdaExpression>.IsAssignableFrom defExpr.Type) -> None, PartialEvaluator.tryEvaluate defExpr
                | _ -> None, None

            // A predicate the engine computes is the source's Where: `First(p)` plans as `Where(p).First()`, through the
            // passes every step goes through. Put on the source's finished plan, the filter gave the engine's optimizer a
            // shape it panics on (a filter over a sort over the same sort's Except or Intersect: "entered unreachable
            // code"), which the Where form never had.
            let src = resolveSource source
            let pushedDown =
                match predLambdaOpt with
                | Some pred when typeof<IQueryable>.IsAssignableFrom source.Type ->
                    match tryResolvePredicate src elemType predLambdaOpt with
                    | ValueSome(Pushdown _) ->
                        let filtered = resolveSource (Expression.Call(typeof<Queryable>, "Where", [| elemType |], source, Expression.Quote pred))
                        if filtered.RequiresClientEvaluation && not src.RequiresClientEvaluation then None else Some filtered
                    | _ -> None
                | _ -> None
            match pushedDown with
            | Some filtered -> planRowFetch<'TResult> kind isOrDefault defValOpt filtered elemType None
            | None -> planRowFetch<'TResult> kind isOrDefault defValOpt src elemType predLambdaOpt

        // =========================================================================
        // 4. Max, Min, Sum, Average with or without selector
        // =========================================================================
        | MethodCall(m, null, source :: rest) when
            m.Name = "Max" || m.Name = "Min" || m.Name = "Sum" || m.Name = "Average"
            ->

            let src = resolveSource source
            let elemType = getSequenceElementType source.Type
            let selectorOpt = extractOptionalLambda rest

            let translatedColExprOpt =
                if src.ClientProjection.IsNone then
                    match selectorOpt with
                    | Some selector ->
                        let ctx = SubqueryPatterns.createContextForType elemType src.Plan selector.Parameters.[0].Name
                        tryTranslateToScalar ctx selector.Body
                    | None ->
                        tryGetScalarColumnNameFromCols elemType (planColumns src.Plan)
                        |> Option.map ScalarExpr.Column
                else
                    None

            match translatedColExprOpt with
            | Some colExpr ->
                let aggregate =
                    match m.Name with
                    | "Min" | "Max" ->
                        ScalarExprOps.extremumOf targetType (if m.Name = "Min" then AggKind.Min else AggKind.Max) (ScalarExprOps.reductionOperand m colExpr)
                    | _ -> resolveScalarAggExpr m.Name (ScalarExprOps.reductionOperand m colExpr)
                let aggPlan = LogicalPlan.Project(src.Plan, [ (m.Name, aggregate) ])
                {
                    Terminal = ScalarTerminal.ScalarValue aggPlan
                    Finish = fun outcome -> boxScalarResult<'TResult> (valueOf outcome, m.Name)
                }

            // LINQ's own over the rows: it knows nulls, NaN, overflow and no rows for each type.
            | None when targetType = typeof<string> ->
                // By the bytes of the text, as the engine orders it; only the overload without a selector takes a comparer.
                let values =
                    match selectorOpt with
                    | Some selector -> Expression.Call(typeof<Queryable>, "Select", [| elemType; typeof<string> |], source, Expression.Quote selector) :> Expression
                    | None -> source
                let ordinal = Expression.Constant(StringComparer.Ordinal, typeof<IComparer<string>>) :> Expression
                let extremum = Expression.Call(typeof<Queryable>, m.Name, [| typeof<string> |], values, ordinal)
                evaluateOverClientRows extremum.Method values [ ordinal ]
            | None -> evaluateOverClientRows m source rest

        // =========================================================================
        // 5. ElementAt / ElementAtOrDefault
        // =========================================================================
        | MethodCall(m, null, [ source; indexExpr ]) when m.Name = "ElementAt" || m.Name = "ElementAtOrDefault" ->
            let isOrDefault = m.Name = "ElementAtOrDefault"
            let src = resolveSource source
            let elemType = getSequenceElementType source.Type

            let isFromEnd, rawIndexVal =
                match PartialEvaluator.tryEvaluate indexExpr with
                | Some(:? Index as idx) -> idx.IsFromEnd, int64 idx.Value
                | Some idxVal -> false, Convert.ToInt64 idxVal
                | None -> failwith $"Failed to evaluate index for {m.Name}."

            let outOfRange () : 'TResult =
                if isOrDefault then
                    Unchecked.defaultof<'TResult>
                else
                    raise (ArgumentOutOfRangeException("index", "Index was out of range."))

            let isInvalidIndex = if isFromEnd then rawIndexVal <= 0L else rawIndexVal < 0L

            if isInvalidIndex then
                { Terminal = ScalarTerminal.Constant null; Finish = fun _ -> outOfRange () }
            else
                let targetSourceType = getEffectiveSourceType src.ClientProjection elemType
                let project rawEntity = projectClientResult<'TResult> src.ClientProjection (Unchecked.defaultof<'TResult>) rawEntity

                let sliceOffset = if isFromEnd then -rawIndexVal else rawIndexVal
                {
                    Terminal = ScalarTerminal.Rows(LogicalPlan.Limit(src.Plan, sliceOffset, 1u), RowsOp.ElementAt(targetSourceType, 0L))
                    Finish =
                        fun outcome ->
                            match outcome with
                            | ScalarOutcome.NoRows -> outOfRange ()
                            | ScalarOutcome.Value rawEntity -> project rawEntity
                }

        // =========================================================================
        // 6. Contains(item) / Contains(item, comparer)
        // =========================================================================
        | MethodCall(m, null, source :: itemExpr :: rest) when m.Name = "Contains" ->
            let elemType = getSequenceElementType source.Type

            let itemVal =
                match PartialEvaluator.tryEvaluate itemExpr with
                | Some v -> v
                | None -> failwith "Failed to evaluate item parameter for Contains."

            let comparerObj = tryExtractComparer rest
            // A class that keeps object's Equals (a plain class, an array, a list) compares by reference: the query's elements
            // are new objects, none of them the item, where comparing their values would find one.
            let equalsOf = elemType.GetMethod("Equals", [| typeof<obj> |])
            if isNull comparerObj && not elemType.IsValueType && elemType <> typeof<string> && not (isNull equalsOf) && equalsOf.DeclaringType = typeof<obj> then
                raise (
                    backend.CreatePushdownFailure(
                        "Contains",
                        expression.ToString(),
                        $"Contains compares elements of {elemType.Name} by reference, as {elemType.Name} does not override Equals: the query's elements are new objects, so none of them is the item. Compare members (`.Any(x => x.Id == item.Id)`), make {elemType.Name} a record, or pass an IEqualityComparer."
                    )
                )
            let src = resolveSource source

            let filterExprOpt =
                if src.ClientProjection.IsNone && isNull comparerObj then
                    buildItemEqualityFilter elemType itemVal src.Plan src.RowsMayBeMissing
                else
                    None

            match filterExprOpt with
            | Some combinedFilter ->
                {
                    Terminal = ScalarTerminal.HasRows(anyRowOf (LogicalPlan.Filter(src.Plan, combinedFilter)))
                    Finish = castFinish<'TResult>
                }

            | None ->
                match src.ClientProjection with
                | Some(sourceType, projFunc) ->
                    let compFunc =
                        if isNull comparerObj then
                            fun a b ->
                                if isNull a then isNull b
                                elif isNull b then false
                                else Object.Equals(a, b)
                        else
                            match comparerObj with
                            | :? IEqualityComparer as eq -> (fun a b -> eq.Equals(a, b))
                            | _ ->
                                let compMethod = comparerObj.GetType().GetMethod("Equals", [| typeof<obj>; typeof<obj> |])
                                if not (isNull compMethod) then
                                    (fun a b -> compMethod.Invoke(comparerObj, [| a; b |]) :?> bool)
                                else
                                    (fun a b -> Object.Equals(a, b))

                    let compiledPred = Func<obj, bool>(fun projectedObj -> compFunc projectedObj itemVal)
                    let combinedPred = LinqReflectionCache.CreateComposedPredicate(sourceType, projFunc, compiledPred, typeof<obj>)
                    { Terminal = ScalarTerminal.Rows(src.Plan, RowsOp.Any(sourceType, combinedPred)); Finish = castFinish<'TResult> }

                | None ->
                    { Terminal = ScalarTerminal.Rows(src.Plan, RowsOp.Contains(elemType, itemVal, comparerObj)); Finish = castFinish<'TResult> }

        // =========================================================================
        // 7. SequenceEqual(second) / SequenceEqual(second, comparer)
        // =========================================================================
        | MethodCall(m, null, source :: secondExpr :: rest) when m.Name = "SequenceEqual" ->
            let elemType = getSequenceElementType source.Type
            let compObj = tryExtractComparer rest
            let src = resolveSource source

            let secondRows () : IEnumerable =
                match PartialEvaluator.tryEvaluate secondExpr with
                | Some(:? IEnumerable as seq) -> seq
                | _ -> provider.CreateQuery(secondExpr) :> IEnumerable

            match SourceResolver.resolveSequencePlan backend sources secondExpr with
            // The elements are made here, from rows the plan has.
            | _ when src.ClientProjection.IsSome ->
                evaluateOverClientRows m source ((Expression.Constant(secondRows (), typedefof<IEnumerable<_>>.MakeGenericType elemType) :> Expression) :: rest)

            // Objects compare by their columns where both sides have the same ones; a table may have more than its rows' type.
            | Some secondPlan when
                isNull compObj
                && (ClrTypeHelper.IsSupportedSimpleType elemType || Set.ofList (planColumns src.Plan) = Set.ofList (planColumns secondPlan))
                ->
                { Terminal = ScalarTerminal.FramesEqual(src.Plan, secondPlan); Finish = castFinish<'TResult> }

            | Some secondPlan ->
                { Terminal = ScalarTerminal.Rows(src.Plan, RowsOp.SequenceEqualPlan(secondPlan, elemType, compObj)); Finish = castFinish<'TResult> }

            | None ->
                { Terminal = ScalarTerminal.Rows(src.Plan, RowsOp.SequenceEqualSeq(secondRows (), elemType, compObj)); Finish = castFinish<'TResult> }

        // =========================================================================
        // 8. MinBy / MaxBy (with or without comparer)
        // =========================================================================
        | MethodCall(m, null, source :: CleanLambda keyLambda :: rest) when m.Name = "MinBy" || m.Name = "MaxBy" ->
            let isMax = m.Name = "MaxBy"
            let src = resolveSource source
            let elemType = getSequenceElementType source.Type
            let keyType = keyLambda.ReturnType
            let compObj = tryExtractComparer rest

            let nativeSortKeyOpt =
                if src.ClientProjection.IsNone && isNull compObj then
                    let ctx = SubqueryPatterns.createContextForType elemType src.Plan keyLambda.Parameters.[0].Name
                    tryTranslateToScalar ctx keyLambda.Body
                else
                    None

            match nativeSortKeyOpt with
            | Some keyExpr ->
                // MinBy / MaxBy skip null keys (sorted last); a NaN key is the least (NaNSemantics.sortOrders), a ValueNone before it.
                let sortedPlan =
                    LogicalPlan.Sort(src.Plan, NaNSemantics.sortOrders keyType { Expr = keyExpr; Descending = isMax; NullsLast = isMax || not (ScalarExprOps.missingIsLeast keyType) })
                {
                    Terminal = ScalarTerminal.Rows(firstRowOf sortedPlan, RowsOp.FirstRow elemType)
                    Finish =
                        fun outcome ->
                            match outcome with
                            | ScalarOutcome.NoRows ->
                                if ClrTypeHelper.AcceptsNull elemType then
                                    asResult<'TResult> (LinqReflectionCache.GetEmptyOptionalValue elemType)
                                else
                                    raise (InvalidOperationException "Sequence contains no elements")
                            | ScalarOutcome.Value winner -> asResult<'TResult> winner
                }

            | None ->
                let targetSourceType, effectiveKeySel =
                    match src.ClientProjection with
                    | Some(sourceType, projFunc) -> sourceType, composeClientSelector sourceType elemType projFunc keyLambda
                    | None -> elemType, keyLambda.Compile()

                {
                    Terminal =
                        ScalarTerminal.Rows(src.Plan, RowsOp.ExtremumBy(m.Name, targetSourceType, keyType, effectiveKeySel, compObj))
                    Finish =
                        fun outcome ->
                            match valueOf outcome with
                            | null when not (ClrTypeHelper.AcceptsNull elemType) -> raise (InvalidOperationException "Sequence contains no elements")
                            | winner -> projectClientResult<'TResult> src.ClientProjection (Unchecked.defaultof<'TResult>) winner
                }

        // =========================================================================
        // 9. Aggregate (Fold/Reduce)
        // =========================================================================
        | MethodCall(m, null, source :: rest) when m.Name = "Aggregate" ->
            let elemType = getSequenceElementType source.Type

            let evalSeed (seedExpr: Expression) =
                match PartialEvaluator.tryEvaluate seedExpr with
                | Some s -> s
                | None -> failwith "Failed to evaluate seed parameter for Aggregate."

            let compute (rawRows: IEnumerable) : obj =
                match rest with
                | [ CleanLambda func ] ->
                    let invoker = LinqReflectionCache.GetAggregateInvoker elemType
                    invoker.Invoke(rawRows, func.Compile())

                | [ seedExpr; CleanLambda func ] ->
                    let invoker = LinqReflectionCache.GetAggregateWithSeedInvoker(elemType, targetType)
                    invoker.Invoke(rawRows, evalSeed seedExpr, func.Compile())

                | [ seedExpr; CleanLambda func; CleanLambda resSel ] ->
                    let invoker = LinqReflectionCache.GetAggregateWithResultSelectorInvoker(elemType, func.ReturnType, targetType)
                    invoker.Invoke(rawRows, evalSeed seedExpr, func.Compile(), resSel.Compile())

                | _ -> failwith $"Unsupported Aggregate overload: {expression}"

            { Terminal = ScalarTerminal.OverElements(source, false, Func<_, _> compute); Finish = castFinish<'TResult> }

        | _ -> failwith $"Scalar execution for expression is not supported: {expression}"

    /// Plans a scalar / single-row LINQ terminal expression into a backend-agnostic ScalarQuery.
    /// Opens a compilation scope for the duration of expression translation.
    let plan<'TResult> (backend: IQueryBackend) (provider: IQueryProvider) (expression: Expression) : PlannedScalar<'TResult> =
        use _scope = CompilationScope.Enter backend
        let sources = SourceRegistry()
        let read = Dictionary<Expression, ScalarSource>(HashIdentity.Reference)
        let query = planWith<'TResult> backend sources provider read expression
        let mayMiss =
            match query.Terminal, expression with
            // The rows of the other plan are read alike.
            | ScalarTerminal.Rows(_, RowsOp.SequenceEqualPlan _), (:? MethodCallExpression as call) -> MissingRows.mayBeIn call.Arguments.[1]
            | _ -> false
        { Query = query; Sources = sources.ToArray(); InOrder = sources.InOrder; RowsMayBeMissing = mayMiss || read.Values |> Seq.exists _.RowsMayBeMissing }
