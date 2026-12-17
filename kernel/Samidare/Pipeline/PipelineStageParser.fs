namespace Kaminari.Samidare

open System
open System.Collections.Generic
open System.Linq
open System.Linq.Expressions
open System.Reflection
open Kaminari.Samidare
open Kaminari.Samidare.IR
open Kaminari.Sazanami.Marshalling
open Kaminari.Samidare.Config

[<AutoOpen>]
module internal PipelineStageParser =

    // =========================================================================
    // 1. Type, Schema & Policy Helpers
    // =========================================================================

    /// Creates a TranslationContext with scope and column names.
    let createContextWithScopeAndCols (rowShape: RowShape) (elemType: Type) (cols: string list) (paramName: string) : TranslationContext =
        if ClrTypeHelper.IsScalarType elemType then
            SubqueryPatterns.createContextForTypeWithCols elemType cols paramName
        elif rowShape.IsEmpty then
            SubqueryPatterns.createContextForTypeWithCols elemType cols paramName
        else
            TranslationContext.ScopedEntity([ paramName ], rowShape, cols)

    let updateJoinRowShape
        (existingRowShape: RowShape)
        (leftScope: string)
        (leftCols: string array)
        (rightScope: string)
        (rightCols: string array)
        (suffix: string)
        (invertSides: bool)
        =
        if invertSides then
            let rightColSet = Set.ofArray rightCols
            // The right side keeps its columns' names, and the left's, those of the rows so far included, give way.
            let baseMap =
                rightCols
                |> Array.fold
                    (fun (m: RowShape) col -> m.Add(RowScope.Named rightScope, col, col))
                    (existingRowShape.MapColumns(fun col -> if rightColSet.Contains col then col + suffix else col))
            leftCols
            |> Array.fold (fun (m: RowShape) col ->
                let physicalCol = if rightColSet.Contains col then col + suffix else col
                m.Add(RowScope.Named leftScope, col, physicalCol)) baseMap
        else
            let leftColSet = Set.ofArray leftCols
            let baseMap =
                if existingRowShape.IsEmpty then
                    leftCols |> Array.fold (fun (m: RowShape) col -> m.Add(RowScope.Named leftScope, col, col)) existingRowShape
                else
                    existingRowShape
            rightCols
            |> Array.fold (fun (m: RowShape) col ->
                let physicalCol = if leftColSet.Contains col then col + suffix else col
                m.Add(RowScope.Named rightScope, col, physicalCol)) baseMap

    /// Extracts the underlying sequence element type from generic collections/arrays
    let getSequenceElementType (t: Type) : Type =
        if t.IsGenericType then t.GetGenericArguments().[0]
        elif t.IsArray then t.GetElementType()
        else t

    /// Resolves the single physical column name from column names if the sequence is scalar.
    let tryGetScalarColumnNameFromCols (elemType: Type) (colNames: string seq) : string option =
        if ClrTypeHelper.IsScalarType elemType then
            let cols = Seq.toList colNames
            if cols.Length = 1 then Some cols.[0] else None
        else
            None

    /// How a row of the type `t` equals another as its Equals has it, member by member: Ok its members (a record, an
    /// anonymous object, a tuple, each member a single value), or Error what keeps the engine from comparing it so.
    let rowEquality (t: Type) : Result<MemberInfo list, string> =
        let flags = BindingFlags.Public ||| BindingFlags.Instance
        let equals = t.GetMethod("Equals", [| typeof<obj> |])
        if isNull equals || equals.DeclaringType = typeof<obj> || equals.DeclaringType = typeof<ValueType> then
            Error $"{t.Name} equals another by reference (it overrides no Equals), which no row the engine reads does"
        else
            let properties = t.GetProperties flags |> Array.filter (fun p -> p.CanRead && p.GetIndexParameters().Length = 0) |> Array.map (fun p -> p :> MemberInfo)
            let members = if properties.Length > 0 then properties else t.GetFields flags |> Array.map (fun f -> f :> MemberInfo)
            let typeOf (m: MemberInfo) =
                match m with
                | :? PropertyInfo as p -> p.PropertyType
                | :? FieldInfo as f -> f.FieldType
                | _ -> typeof<obj>
            match members |> Array.tryFind (typeOf >> ClrTypeHelper.IsScalarType >> not) with
            | Some m -> Error $"{t.Name}'s Equals compares its member {m.Name} ({(typeOf m).Name}), which the engine cannot compare as .NET does"
            | None when members.Length = 0 -> Error $"{t.Name} has no members to compare"
            | None -> Ok(List.ofArray members)

    /// What keeps a known shape within an expression from the engine, and the way around it: Contains of a row the engine
    /// cannot compare as .NET does, a lambda over the characters of a text that reads another value of the row.
    let expressionAdvice (expr: Expression) : string option =
        let mutable advice = None
        let readsOtherValues (arguments: Expression list) =
            arguments |> List.exists (function CleanLambda l -> not (ExpressionPatterns.freeParameters l).IsEmpty | _ -> false)
        { new ExpressionVisitor() with
            override _.VisitMethodCall node =
                if advice.IsNone then
                    match node.Method, List.ofSeq node.Arguments with
                    | m, [ _; item ] when
                        m.Name = "Contains" && (m.DeclaringType = typeof<Enumerable> || m.DeclaringType = typeof<Queryable>)
                        && not (ClrTypeHelper.IsScalarType item.Type)
                        ->
                        match rowEquality item.Type with
                        | Error why -> advice <- Some $"Contains of a row compares it as its Equals does: {why}. Compare by its key instead: `.Any(e => e.Id == x.Id)`."
                        | Ok _ -> ()
                    | m, text :: rest when m.DeclaringType = typeof<Enumerable> && text.Type = typeof<string> && readsOtherValues rest ->
                        advice <-
                            Some(
                                $"A lambda over the characters of a text that reads another value of the row ({node}) is not translated: the engine runs it "
                                + "within the text alone. A test of one character is the text's own (`s.Any(c => c == x.C)` is `s.Contains(x.C)`); else insert "
                                + "'.AsEnumerable()' (F#: '.AsSeq()') before the step."
                            )
                    | _ -> ()
                base.VisitMethodCall node }.Visit expr
        |> ignore
        advice

    /// What keeps a known shape of a predicate from the engine (expressionAdvice).
    let predicateAdvice (predicate: LambdaExpression) : string option = expressionAdvice predicate.Body

    /// Enforces client evaluation policy on unpushed scalar/terminal predicates (e.g. First(pred), Any(pred))
    let enforceClientPredicatePolicy (stage: string, predLambdaOpt: LambdaExpression option) : unit =
        let policy = SamidareConfig.ClientEvaluationPolicy
        match policy with
        | ClientEvaluationPolicy.Allow -> ()
        | ClientEvaluationPolicy.Warn ->
            let text = match predLambdaOpt with Some p -> p.ToString() | None -> "Predicate"
            System.Diagnostics.Trace.TraceWarning
                $"[Kaminari Warning] Predicate in '%s{stage}' (%s{text}) could not be pushed down and is evaluated on client."
        | ClientEvaluationPolicy.Strict
        | _ ->
            let text = match predLambdaOpt with Some p -> p.ToString() | None -> "Predicate"
            let advice = predLambdaOpt |> Option.bind predicateAdvice |> Option.map (sprintf " %s") |> Option.defaultValue ""
            raise (CompilationScope.Current.Backend.CreatePushdownFailure(stage, text, $"Predicate in '%s{stage}' could not be pushed down to the execution engine.{advice}"))

    /// Enforces the ClientEvaluationPolicy against client predicates and full fallbacks
    let enforcePipelinePolicy
        (backend: IQueryBackend)
        (stage: string)
        (requiresClientFallback: bool)
        (fallbackReason: string option)
        (clientPredsWithAst: (Func<obj, bool> * LambdaExpression) list)
        (expressionText: Lazy<string>)
        : unit =
        let policy = SamidareConfig.ClientEvaluationPolicy
        match policy with
        | ClientEvaluationPolicy.Allow -> ()
        | ClientEvaluationPolicy.Warn ->
            if requiresClientFallback then
                System.Diagnostics.Trace.TraceWarning
                    $"[Kaminari Warning] Query pipeline at stage '%s{stage}' fell back to full client-side in-memory LINQ: %s{expressionText.Value}"
            elif not clientPredsWithAst.IsEmpty then
                let predTexts =
                    clientPredsWithAst
                    |> List.map (fun (_, l) -> l.ToString())
                    |> String.concat "; "
                System.Diagnostics.Trace.TraceWarning
                    $"[Kaminari Warning] Query predicate at stage '%s{stage}' fell back to client-side evaluation: %s{predTexts}"
        | ClientEvaluationPolicy.Strict
        | _ ->
            if requiresClientFallback then
                raise (
                    backend.CreatePushdownFailure(
                        stage,
                        expressionText.Value,
                        "Full in-memory LINQ fallback was triggered due to unsupported query operations or transparent identifiers."
                        + (fallbackReason |> Option.map (fun reason -> $" {reason}") |> Option.defaultValue "")
                    )
                )
            elif not clientPredsWithAst.IsEmpty then
                let firstPred = clientPredsWithAst |> List.head |> snd
                raise (
                    backend.CreatePushdownFailure(
                        stage,
                        firstPred.ToString(),
                        sprintf "Method, member, or operator in predicate '%s' cannot be pushed down to the execution engine.%s" (firstPred.ToString())
                            (predicateAdvice firstPred |> Option.map (sprintf " %s") |> Option.defaultValue "")
                    )
                )

    /// Post-processes raw scalar aggregate results (empty collections, F# Option/ValueOption types). An aggregate
    /// over no values is null (the IR contract); NaN is a value (Min / Max / Average over a NaN), never "empty".
    let boxScalarResult<'TResult> (rawScalar: obj, methodName: string) : 'TResult =
        let targetType = typeof<'TResult>

        // A value as `t`: an enum from its member name (an Enum or a column of names) or its underlying value.
        let changeType (raw: obj) (t: Type) : obj =
            match raw with
            | :? string as name when t.IsEnum ->
                match EnumCategories.TryGetMember(t, name) with
                | true, value -> value
                | _ -> Enum.Parse(t, name)
            | _ when t.IsEnum -> Enum.ToObject(t, raw)
            | :? (byte array) as bytes when t = typeof<Guid> -> box (Guid bytes)
            | _ -> Convert.ChangeType(raw, t)

        let isEmpty = isNull rawScalar

        if isEmpty then
            match methodName with
            | "Sum" ->
                if ClrTypeHelper.AcceptsNull targetType then
                    LinqReflectionCache.GetEmptyOptionalValue targetType :?> 'TResult
                else
                    Activator.CreateInstance targetType :?> 'TResult
            | "Average"
            | "Min"
            | "Max" ->
                if ClrTypeHelper.AcceptsNull targetType then
                    LinqReflectionCache.GetEmptyOptionalValue targetType :?> 'TResult
                else
                    invalidOp "Sequence contains no elements"
            | _ -> invalidOp "Sequence contains no elements"
        else
            let struct (_, kind) = ClrTypeHelper.GetOptionalInfo targetType

            match kind with
            | OptionalKind.FSharpOption ->
                let someMethod = targetType.GetMethod "Some"

                let converted =
                    changeType rawScalar (ClrTypeHelper.UnwrapCoreType targetType)

                someMethod.Invoke(null, [| converted |]) :?> 'TResult
            | OptionalKind.FSharpValueOption ->
                let vSomeMethod = targetType.GetMethod "NewValueSome"

                let converted =
                    changeType rawScalar (ClrTypeHelper.UnwrapCoreType targetType)

                vSomeMethod.Invoke(null, [| converted |]) :?> 'TResult
            | OptionalKind.Nullable ->
                changeType rawScalar (ClrTypeHelper.GetUnderlyingOrSelf targetType) :?> 'TResult
            | _ -> changeType rawScalar targetType :?> 'TResult

    let private invokeWithBoxedParam (lambda: LambdaExpression) : InvocationExpression * ParameterExpression =
        let paramType = lambda.Parameters.[0].Type
        let rawParam = Expression.Parameter(typeof<obj>, "rawItem")

        let castParam =
            if paramType = typeof<obj> then
                rawParam :> Expression
            else
                Expression.Convert(rawParam, paramType) :> Expression

        Expression.Invoke(lambda, castParam), rawParam

    /// Compiles any lambda predicate into a type-safe boxed delegate Func<obj, bool>
    /// to safely evaluate against raw materialized source entities without generic coupling.
    let compileClientPredicate (lambda: LambdaExpression) : Func<obj, bool> =
        let invoked, rawParam = invokeWithBoxedParam lambda
        Expression.Lambda<Func<obj, bool>>(invoked, rawParam).Compile()

    /// Compiles a lambda into a typed Func<obj, obj> without DynamicInvoke reflection overhead.
    let compileToBoxedFunc (lambda: LambdaExpression) : Func<obj, obj> =
        let invoked, rawParam = invokeWithBoxedParam lambda
        let boxedResult = Expression.Convert(invoked, typeof<obj>)
        Expression.Lambda<Func<obj, obj>>(boxedResult, rawParam).Compile()

    // =========================================================================
    // 2. AST & Member Binding Extractors
    // =========================================================================

    let rec private hasStaticMethodCall (methodName: string) (e: Expression) : bool =
        match e with
        | null -> false
        | MethodCall(m, null, _) when m.Name = methodName -> true
        | MethodCall(_, null, args) -> args |> List.exists (hasStaticMethodCall methodName)
        | _ -> false

    /// Whether an optional argument (a comparer) is not given.
    let private isNullValue (e: Expression) : bool =
        match ExpressionPatterns.unwrap e with
        | :? ConstantExpression as c -> isNull c.Value
        | _ -> false

    /// The sequence and the size of a Chunk, when `e` is one.
    let tryChunk (e: Expression) : (Expression * int) option =
        match e with
        | MethodCall(m, null, [ source; size ]) when m.Name = "Chunk" && m.DeclaringType = typeof<System.Linq.Queryable> ->
            PartialEvaluator.tryEvaluate size |> Option.map (fun size -> source, Convert.ToInt32 size)
        | _ -> None

    /// Whether the chain of operators of `e` has a step whose elements are made on the client, of rows (chunks, the
    /// accumulators of AggregateBy): that step, or one after it.
    let rec readsMadeElements (e: Expression) : bool =
        match e with
        | MethodCall(m, null, source :: _) when m.DeclaringType = typeof<System.Linq.Queryable> ->
            m.Name = "Chunk" || m.Name = "AggregateBy" || readsMadeElements source
        | _ -> false

    /// The query with the steps that take chunks by their position (Take, Skip) over the rows instead, as many for each chunk as
    /// it holds: only the rows of the chunks taken are read.
    let rec sliceUnderChunks (e: Expression) : Expression =
        match e with
        | :? MethodCallExpression as call when isNull call.Object && call.Arguments.Count > 0 && call.Method.DeclaringType = typeof<System.Linq.Queryable> ->
            let source = sliceUnderChunks call.Arguments.[0]
            let slice =
                match call.Method.Name, tryChunk source with
                | ("Take" | "Skip" as name), Some(rows, size) when size > 0 && call.Arguments.[1].Type = typeof<int> ->
                    match PartialEvaluator.tryEvaluate call.Arguments.[1] with
                    | Some(:? int as count) when int64 count * int64 size <= int64 Int32.MaxValue ->
                        let row = [| getSequenceElementType rows.Type |]
                        let rows = Expression.Call(typeof<System.Linq.Queryable>, name, row, rows, Expression.Constant(max 0 count * size))
                        Some(Expression.Call(typeof<System.Linq.Queryable>, "Chunk", row, rows, Expression.Constant size) :> Expression)
                    | _ -> None
                | _ -> None
            match slice with
            | Some sliced -> sliced
            | None when obj.ReferenceEquals(source, call.Arguments.[0]) -> e
            | None -> call.Update(null, Seq.append [ source ] (Seq.skip 1 call.Arguments)) :> Expression
        | _ -> e

    /// Recursively inspects the expression tree to locate DefaultIfEmpty invocations.
    let rec tryExtractDefaultIfEmpty (e: Expression) : (bool * obj option) option =
        match e with
        | null -> None
        | MethodCall(m, null, _ :: rest) when m.Name = "DefaultIfEmpty" && rest.Length <= 1 ->
            Some(true, rest |> List.tryHead |> Option.bind PartialEvaluator.tryEvaluate)
        | MethodCall(_, null, args) -> args |> List.tryPick tryExtractDefaultIfEmpty
        | _ -> None

    /// Recursively inspects the expression tree to locate GroupBy key and optional element selectors.
    let rec tryExtractGroupByInfo (e: Expression) : (LambdaExpression * LambdaExpression option) option =
        match e with
        | null -> None
        | MethodCall(m, null, [ _; CleanLambda k; CleanLambda elem ]) when m.Name = "GroupBy" ->
            Some(k, Some elem)
        | MethodCall(m, null, [ _; CleanLambda k ]) when m.Name = "GroupBy" -> Some(k, None)
        | MethodCall(_, null, args) -> args |> List.tryPick tryExtractGroupByInfo
        | _ -> None

    /// Recursively inspects the expression tree to detect if GroupJoin() was called.
    let hasGroupJoin (e: Expression) : bool = hasStaticMethodCall "GroupJoin" e

    /// Recursively inspects the expression tree to locate OrderBy/OrderByDescending sort selectors.
    let rec tryExtractSortSelector (e: Expression) : (LambdaExpression * bool) option =
        match e with
        | null -> None
        | MethodCall(m, null, [ _; CleanLambda l ]) when m.Name = "OrderBy" || m.Name = "OrderByDescending" ->
            Some(l, m.Name = "OrderByDescending")
        | MethodCall(_, null, args) -> args |> List.tryPick tryExtractSortSelector
        | _ -> None

    /// Recursively locates the root IQueryable / IInternalQueryExplainable ConstantExpression in a LINQ pipeline.
    let rec tryFindRootQueryable (e: Expression) : (Expression * Type) option =
        match e with
        | null -> None
        | :? ConstantExpression as ce when
            typeof<IQueryable>.IsAssignableFrom(ce.Type)
            || typeof<IInternalQueryExplainable>.IsAssignableFrom(ce.Type)
            ->
            Some(ce :> Expression, ce.Type)
        | :? MethodCallExpression as mc when mc.Arguments.Count > 0 -> tryFindRootQueryable mc.Arguments.[0]
        | _ -> None

    /// Pattern structure representing an Unpivot (Melt) operation extracted from SelectMany
    type internal UnpivotPattern =
        {
            ExplicitIndexCols: string list
            VarPropName: string
            ValPropName: string
            VariableName: string
            ValueName: string
            OnCols: string array
            LabelMappings: (string * string) list
        }

    /// Tries to recognize whether a SelectMany collection selector is unpivoting multiple columns
    let tryExtractUnpivotPattern
        (colLambda: LambdaExpression)
        (resLambdaOpt: LambdaExpression option)
        : UnpivotPattern option =
        if colLambda.Parameters.Count <> 1 then
            None
        else
            let outerParam = colLambda.Parameters.[0]
            let cleanBody = ExpressionPatterns.unwrap colLambda.Body

            match cleanBody with
            | :? NewArrayExpression as nae when
                (nae.NodeType = ExpressionType.NewArrayInit) && nae.Expressions.Count >= 1
                ->
                let elems = nae.Expressions |> Seq.toList
                let elemBindingsOpt =
                    elems
                    |> List.choose tryExtractMemberBindings

                if elemBindingsOpt.Length <> elems.Length || elems.IsEmpty then
                    None
                else
                    let firstNames = elemBindingsOpt.Head |> List.map fst
                    let allSameStructure =
                        elemBindingsOpt
                        |> List.forall (fun b -> List.map fst b = firstNames)

                    if not allSameStructure then
                        None
                    else
                        let memberColumns =
                            firstNames
                            |> List.map (fun name ->
                                let exprs =
                                    elemBindingsOpt
                                    |> List.map (fun b ->
                                        b
                                        |> List.find (fun (n, _) -> n = name)
                                        |> snd
                                        |> ExpressionPatterns.unwrap)
                                name, exprs)

                        let isInvariantOuterMember (exprs: Expression list) =
                            let names =
                                exprs
                                |> List.choose (function
                                    | MemberAccess(target, m) when
                                        match ExpressionPatterns.unwrap target with
                                        | :? ParameterExpression as p -> p.Name = outerParam.Name
                                        | _ -> false
                                        -> Some m.Name
                                    | _ -> None)
                            if names.Length = exprs.Length && (names |> Set.ofList |> Set.count = 1) then
                                Some names.Head
                            else
                                None

                        let isConstantMember (exprs: Expression list) =
                            let consts =
                                exprs
                                |> List.choose (function
                                    | :? ConstantExpression as ce when not (isNull ce.Value) ->
                                        Some(ce.Value.ToString())
                                    | other ->
                                        match PartialEvaluator.tryEvaluate other with
                                        | Some v when not (isNull v) -> Some(v.ToString())
                                        | _ -> None)
                            if consts.Length = exprs.Length then
                                Some consts
                            else
                                None

                        let isVaryingOuterMember (exprs: Expression list) =
                            let names =
                                exprs
                                |> List.choose (function
                                    | MemberAccess(target, m) when
                                        match ExpressionPatterns.unwrap target with
                                        | :? ParameterExpression as p -> p.Name = outerParam.Name
                                        | _ -> false
                                        -> Some m.Name
                                    | _ -> None)
                            if names.Length = exprs.Length then
                                Some names
                            else
                                None

                        let mutable explicitIndexCols = []
                        let mutable varMemberOpt = None
                        let mutable valMemberOpt = None

                        for (name, exprs) in memberColumns do
                            match isInvariantOuterMember exprs with
                            | Some colName ->
                                explicitIndexCols <- explicitIndexCols @ [ colName ]
                            | None ->
                                match isConstantMember exprs with
                                | Some consts ->
                                    varMemberOpt <- Some (name, consts)
                                | None ->
                                    match isVaryingOuterMember exprs with
                                    | Some colNames ->
                                        valMemberOpt <- Some (name, colNames)
                                    | None -> ()

                        match varMemberOpt, valMemberOpt with
                        | Some(varPropName, consts), Some(valPropName, colNames) ->
                            let inferredVarName, inferredValName =
                                match resLambdaOpt with
                                | Some resSel when resSel.Parameters.Count >= 2 ->
                                    let pInner = resSel.Parameters.[1]
                                    match tryExtractMemberBindings resSel.Body with
                                    | Some bindings ->
                                        let findAssignedName prop =
                                            bindings
                                            |> List.tryPick (fun (targetName, e) ->
                                                match ExpressionPatterns.unwrap e with
                                                | MemberAccess(target, m) when
                                                    (match ExpressionPatterns.unwrap target with :? ParameterExpression as p -> p.Name = pInner.Name | _ -> false)
                                                    && m.Name = prop -> Some targetName
                                                | _ -> None)
                                        let vName = findAssignedName varPropName |> Option.defaultValue varPropName
                                        let valName = findAssignedName valPropName |> Option.defaultValue valPropName
                                        vName, valName
                                    | None -> varPropName, valPropName
                                | _ -> varPropName, valPropName

                            let finalVarName =
                                if inferredVarName.StartsWith "Item" || inferredVarName = "Key" then "variable"
                                else inferredVarName

                            let finalValName =
                                if inferredValName.StartsWith "Item" || inferredValName = "Value" then "value"
                                else inferredValName

                            let onCols = colNames |> List.toArray
                            let labelMappings = List.zip colNames consts

                            Some {
                                ExplicitIndexCols = explicitIndexCols
                                VarPropName = varPropName
                                ValPropName = valPropName
                                VariableName = finalVarName
                                ValueName = finalValName
                                OnCols = onCols
                                LabelMappings = labelMappings
                            }
                        | _ -> None
            | _ -> None

    let isUnpivotPattern (colLambda: LambdaExpression) : bool =
        tryExtractUnpivotPattern colLambda None |> Option.isSome

    /// Desugars a .NET 11 GroupJoin downstream projection (g => body)
    /// into a classic 2-parameter result selector ((outer, innerGroup) => body)
    /// where g.Key maps to 'outer' and 'g' (as IEnumerable) maps to 'innerGroup'.
    let desugarGroupJoinProject
        (projLambda: LambdaExpression)
        (outerType: Type)
        (innerType: Type)
        : LambdaExpression =
        let gParam = projLambda.Parameters.[0]
        let pOuter = Expression.Parameter(outerType, "outer")
        let innerSeqType = typedefof<IEnumerable<_>>.MakeGenericType(innerType)
        let pInnerGroup = Expression.Parameter(innerSeqType, "innerGroup")

        let replacer =
            { new ExpressionVisitor() with
                override _.VisitMember(node: MemberExpression) =
                    match ExpressionPatterns.unwrap node.Expression with
                    | :? ParameterExpression as p when p.Name = gParam.Name && node.Member.Name = "Key" ->
                        pOuter :> Expression
                    | _ -> base.VisitMember(node)

                override _.VisitParameter(node: ParameterExpression) =
                    if node.Name = gParam.Name then
                        pInnerGroup :> Expression
                    else
                        base.VisitParameter node
            }

        let newBody = replacer.Visit projLambda.Body

        let delegateType =
            typedefof<Func<_, _, _>>.MakeGenericType(outerType, innerSeqType, projLambda.ReturnType)

        Expression.Lambda(delegateType, newBody, [| pOuter; pInnerGroup |])

    // =========================================================================
    // 3. LINQ Expression Stage Flattener
    // =========================================================================

    /// Evaluates an AsOf tolerance / strategy argument. Exceptions thrown by the caller's own code propagate:
    /// treating them as "no tolerance" or "Backward" would silently change the join.
    let private evaluateAsOfArgument (expr: Expression) : obj =
        match expr with
        | :? ConstantExpression as ce -> ce.Value
        | _ -> Expression.Lambda<Func<obj>>(Expression.Convert(expr, typeof<obj>)).Compile().Invoke()

    let internal extractTolerance (objVal: obj) : AsofTolerance option =
        match objVal with
        | null -> None
        | :? string as text -> Some(AsofTolerance.BackendText text)
        | :? TimeSpan as span -> Some(AsofTolerance.Duration span)
        | :? int64 as value -> Some(AsofTolerance.Integer value)
        | :? int as value -> Some(AsofTolerance.Integer(int64 value))
        | :? double as value -> Some(AsofTolerance.Float value)
        | :? IAsOfToleranceValue as tolerance ->
            if tolerance.Duration.HasValue then Some(AsofTolerance.Duration tolerance.Duration.Value)
            elif not (isNull tolerance.Text) then Some(AsofTolerance.BackendText tolerance.Text)
            elif tolerance.Integer.HasValue then Some(AsofTolerance.Integer tolerance.Integer.Value)
            elif tolerance.Float.HasValue then Some(AsofTolerance.Float tolerance.Float.Value)
            else None
        | _ ->
            raise (
                InvalidQueryArgumentException(
                    "tolerance",
                    sprintf "AsOf tolerance of type %s is not supported; use AsOfTolerance, TimeSpan, string, int, long or double." (objVal.GetType().Name)
                )
            )

    /// Reads an AsOf strategy argument (the public AsofStrategy enum or its byte value). An undefined value is
    /// rejected rather than silently replaced by Backward.
    let internal extractStrategy (objVal: obj) : AsofStrategy =
        let raw =
            match objVal with
            | null -> Some 0L
            | :? Enum
            | :? byte
            | :? sbyte
            | :? int16
            | :? uint16
            | :? int
            | :? int64 -> Some(Convert.ToInt64 objVal)
            | _ -> None

        match raw with
        | Some 0L -> AsofStrategy.Backward
        | Some 1L -> AsofStrategy.Forward
        | Some 2L -> AsofStrategy.Nearest
        | _ -> raise (InvalidQueryArgumentException("strategy", sprintf "%O is not a valid AsOf strategy." objVal))

    /// Canonical classification of null-checking predicate expressions for sort fusion
    [<RequireQualifiedAccess>]
    type internal NullCheckKind =
        | IsNull of target: Expression      // true when target is null
        | IsNotNull of target: Expression   // true when target is not null

    /// Extracts whether an expression is a null check (x == null, x != null, !x.HasValue, etc.)
    let internal tryExtractNullCheck (expr: Expression) : NullCheckKind option =
        let isNullConst (e: Expression) =
            match unwrap e with
            | :? ConstantExpression as c when isNull c.Value -> true
            | _ -> false

        let isOneOrTrue (e: Expression) =
            match unwrap e with
            | :? ConstantExpression as c when not (isNull c.Value) ->
                match c.Value with
                | :? bool as b -> b
                | :? int as i -> i = 1
                | :? int64 as i -> i = 1L
                | _ -> false
            | _ -> false

        let isZeroOrFalse (e: Expression) =
            match unwrap e with
            | :? ConstantExpression as c when not (isNull c.Value) ->
                match c.Value with
                | :? bool as b -> not b
                | :? int as i -> i = 0
                | :? int64 as i -> i = 0L
                | _ -> false
            | _ -> false

        let rec analyze (e: Expression) : NullCheckKind option =
            let u = unwrap e
            match u with
            | :? BinaryExpression as b when b.NodeType = ExpressionType.Equal ->
                if isNullConst b.Right then Some(NullCheckKind.IsNull(unwrap b.Left))
                elif isNullConst b.Left then Some(NullCheckKind.IsNull(unwrap b.Right))
                else None
            | :? BinaryExpression as b when b.NodeType = ExpressionType.NotEqual ->
                if isNullConst b.Right then Some(NullCheckKind.IsNotNull(unwrap b.Left))
                elif isNullConst b.Left then Some(NullCheckKind.IsNotNull(unwrap b.Right))
                else None
            | :? UnaryExpression as u when u.NodeType = ExpressionType.Not ->
                match analyze u.Operand with
                | Some(NullCheckKind.IsNull t) -> Some(NullCheckKind.IsNotNull t)
                | Some(NullCheckKind.IsNotNull t) -> Some(NullCheckKind.IsNull t)
                | None -> None
            | MemberAccess(target, m) when isNullableHasValue m ->
                Some(NullCheckKind.IsNotNull(unwrap target))
            | :? ConditionalExpression as cond ->
                if isOneOrTrue cond.IfTrue && isZeroOrFalse cond.IfFalse then
                    analyze cond.Test
                elif isZeroOrFalse cond.IfTrue && isOneOrTrue cond.IfFalse then
                    match analyze cond.Test with
                    | Some(NullCheckKind.IsNull t) -> Some(NullCheckKind.IsNotNull t)
                    | Some(NullCheckKind.IsNotNull t) -> Some(NullCheckKind.IsNull t)
                    | None -> None
                else
                    None
            | _ -> None

        analyze expr

    /// Attempts to fuse an adjacent pair of sort stages (e.g. OrderBy(x => x.Score == null).ThenBy(x => x.Score))
    /// into a single Sort stage with the appropriate NullsLast setting.
    let internal tryFuseNullSortPair
        (l1: LambdaExpression)
        (isDesc1: bool)
        (l2: LambdaExpression)
        (isDesc2: bool)
        : (LambdaExpression * bool * bool) option =
        match tryExtractNullCheck l1.Body with
        | Some checkKind ->
            let target1 =
                match checkKind with
                | NullCheckKind.IsNull t -> t
                | NullCheckKind.IsNotNull t -> t

            let target2 =
                let u2 = unwrap l2.Body
                match u2 with
                | MemberAccess(inner, m) when isNullableValue m -> unwrap inner
                | _ -> u2

            let lambda1 = Expression.Lambda(target1, l1.Parameters)
            let lambda2 = Expression.Lambda(target2, l2.Parameters)

            if ExpressionEqualityComparer.Instance.Equals(lambda1, lambda2) then
                let nullsLast =
                    match checkKind with
                    | NullCheckKind.IsNull _ ->
                        if not isDesc1 then true else false
                    | NullCheckKind.IsNotNull _ ->
                        if not isDesc1 then false else true

                Some(l2, isDesc2, nullsLast)
            else
                None
        | None -> None

    /// The members a tuple is compared by, in their order; none for another type.
    let private tupleMembers (t: Type) : string list =
        if not t.IsGenericType || not (typeof<System.Runtime.CompilerServices.ITuple>.IsAssignableFrom t) then []
        else [ for i in 1 .. t.GetGenericArguments().Length -> if i = 8 then "Rest" else $"Item{i}" ]

    /// The sorts by a key: one, or those by the members of a tuple, which orders by them one after the other.
    let private sortStages (key: LambdaExpression) (isDescending: bool) (breaksTies: bool) : LinqStage list =
        let rec parts (e: Expression) : Expression list =
            match tupleMembers e.Type with
            | [] -> [ e ]
            | members ->
                match ExpressionPatterns.unwrap e with
                | MethodCall(m, null, args) when m.Name = "Create" && args.Length = members.Length -> args |> List.collect parts
                | :? NewExpression as made when made.Arguments.Count = members.Length -> made.Arguments |> List.ofSeq |> List.collect parts
                | _ -> members |> List.collect (fun name -> parts (memberNamed e name))
        parts key.Body
        |> List.mapi (fun i part ->
            let key = if obj.ReferenceEquals(part, key.Body) then key else Expression.Lambda(part, key.Parameters)
            LinqStage.Sort(key, isDescending, isDescending, breaksTies || i > 0))

    /// Fuses adjacent sort stages that represent null-handling idioms (e.g. OrderBy(x => x.Score == null).ThenBy(x => x.Score))
    let rec fuseSortStages (stages: LinqStage list) : LinqStage list =
        match stages with
        | LinqStage.Sort(l1, isDesc1, nullsLast1, breaksTies1) :: (LinqStage.Sort(l2, isDesc2, _, true) as next) :: tail ->
            match tryFuseNullSortPair l1 isDesc1 l2 isDesc2 with
            | Some (fusedLambda, fusedDesc, fusedNullsLast) ->
                fuseSortStages (LinqStage.Sort(fusedLambda, fusedDesc, fusedNullsLast, breaksTies1) :: tail)
            | None ->
                // Keep each stage's null placement: a stage fused in the previous step carries its own.
                LinqStage.Sort(l1, isDesc1, nullsLast1, breaksTies1) :: fuseSortStages (next :: tail)
        | head :: tail -> head :: fuseSortStages tail
        | [] -> []

    /// Fuses adjacent sort pairs within GroupFoldContext
    let rec fuseSortPairs (pairs: (LambdaExpression * bool * bool) list) : (LambdaExpression * bool * bool) list =
        match pairs with
        | (l1, isDesc1, nullsLast1) :: (l2, isDesc2, nullsLast2) :: tail ->
            match tryFuseNullSortPair l1 isDesc1 l2 isDesc2 with
            | Some (fusedLambda, fusedDesc, fusedNullsLast) ->
                fuseSortPairs ((fusedLambda, fusedDesc, fusedNullsLast) :: tail)
            | None ->
                (l1, isDesc1, nullsLast1) :: fuseSortPairs ((l2, isDesc2, nullsLast2) :: tail)
        | head :: tail -> head :: fuseSortPairs tail
        | [] -> []

    /// A GroupBy of rows by a key, and what it selects of each row as the group's element.
    let (|GroupByCall|_|) (expr: Expression) =
        match ExpressionPatterns.unwrap expr with
        | MethodCall(m, _, [ source; CleanLambda k ]) when m.Name = "GroupBy" -> Some(source, k, None)
        | MethodCall(m, _, [ source; CleanLambda k; CleanLambda element ]) when m.Name = "GroupBy" && element.Parameters.Count = 1 -> Some(source, k, Some element)
        | _ -> None

    /// The result selector of grouping sets over the elements a GroupBy selects, written over its rows: their elements are
    /// `g.Select(element)`. None where it takes the group itself for more than its key and its elements.
    let private tryResultOverRows (element: LambdaExpression option) (result: LambdaExpression) : LambdaExpression option =
        match element with
        | None -> Some result
        | Some element ->
            let row = element.Parameters.[0].Type
            let group = Seq.last result.Parameters
            let isGroup (e: Expression) = obj.ReferenceEquals(ExpressionPatterns.unwrap e, group)
            let isGrouping = isGroupingType group.Type
            let overRows =
                let groupType =
                    if isGrouping then typedefof<IGrouping<_, _>>.MakeGenericType(group.Type.GetGenericArguments().[0], row)
                    else typedefof<IEnumerable<_>>.MakeGenericType row
                Expression.Parameter(groupType, group.Name)
            let elements = Expression.Call(typeof<Enumerable>, "Select", [| row; element.ReturnType |], overRows, element)
            let isWhole = ref false
            let body =
                { new ExpressionVisitor() with
                    override _.VisitMember node =
                        if isGrouping && node.Member.Name = "Key" && not (isNull node.Expression) && isGroup node.Expression then
                            Expression.Property(overRows, "Key")
                        else
                            base.VisitMember node
                    override this.VisitMethodCall node =
                        let parameters = node.Method.GetParameters()
                        let arguments =
                            node.Arguments
                            |> Seq.mapi (fun i argument ->
                                if isGroup argument && parameters.[i].ParameterType.IsAssignableFrom elements.Type then elements :> Expression
                                else this.Visit argument)
                        node.Update(this.Visit node.Object, List.ofSeq arguments)
                    override _.VisitParameter node =
                        if obj.ReferenceEquals(node, group) then isWhole.Value <- true
                        node
                }.Visit result.Body
            if isWhole.Value then None
            else Some(Expression.Lambda(body, [ for p in result.Parameters -> if obj.ReferenceEquals(p, group) then overRows else p ]))

    /// `(a, b) => (a, b)`, what a Zip without a selector gives.
    let private tupleOf (first: Type) (second: Type) : LambdaExpression =
        let a, b = Expression.Parameter(first, "__first"), Expression.Parameter(second, "__second")
        Expression.Lambda(Expression.New(typedefof<ValueTuple<_, _>>.MakeGenericType(first, second).GetConstructor [| first; second |], a, b), a, b)

    let private isGroupingSets (m: MethodInfo) =
        match m.Name with
        | "RollUp" | "Rollup" | "Cube" | "GroupingSets" -> true
        | _ -> false

    /// The Select that must immediately follow a RollUp / Cube / GroupingSets without a result selector: it is
    /// the operator's result selector. Any other continuation is rejected, never skipped or reordered (a marker
    /// operator has no client-side meaning, so a fallback would silently drop the subtotal levels).
    let private requireGroupingSetsSelect (operatorName: string) (stages: LinqStage list) =
        match stages with
        | LinqStage.Project r :: rest -> r, rest
        | _ ->
            raise (
                InvalidOperationException(
                    sprintf
                        "'%s()' must be followed immediately by '.Select(...)', which projects each group of every grouping level (keys, aggregates, Grouping() / GroupingId()). Filter, sort or page after that Select, or use the '%s(resultSelector)' overload, e.g. '.GroupBy(x => new { x.A, x.B }).%s((key, g) => new { key.A, key.B, Total = g.Sum(x => x.V) })'."
                        operatorName operatorName operatorName))

    /// The result selector a .NET 11 tuple join (`Join`/`LeftJoin`/`RightJoin`/`FullJoin` without a result
    /// selector, yielding `(TOuter Outer, TInner Inner)`) implies: `(o, i) => new ValueTuple<O, I>(o, i)`. Tuple
    /// element names do not exist in expression trees (`pair.Inner` is `pair.Item2`), so without it the sides
    /// had no Item1/Item2 scopes and members resolved unqualified, taking the left column on a name clash.
    /// `stageIndex` keeps the parameter names distinct across chained joins.
    let private tryTupleJoinSelector (m: MethodInfo) (outerKey: LambdaExpression) (innerKey: LambdaExpression) (stageIndex: int) : LambdaExpression option =
        let o = outerKey.Parameters.[0].Type
        let i = innerKey.Parameters.[0].Type
        let tupleType = typedefof<ValueTuple<_, _>>.MakeGenericType(o, i)
        let elementType =
            if m.ReturnType.IsGenericType && m.ReturnType.GetGenericArguments().Length = 1 then m.ReturnType.GetGenericArguments().[0]
            else null
        if elementType = tupleType then
            let pO = Expression.Parameter(o, sprintf "__tupleOuter%d" stageIndex)
            let pI = Expression.Parameter(i, sprintf "__tupleInner%d" stageIndex)
            Some(Expression.Lambda(Expression.New(tupleType.GetConstructor([| o; i |]), pO, pI), [| pO; pI |]))
        else
            None

    /// Recursively flattens a LINQ expression tree into a linear sequence of LinqStage values.
    /// The sequence a chain of query operators starts from.
    let rec sequenceRoot (e: Expression) : Expression =
        match ExpressionPatterns.unwrap e with
        | :? MethodCallExpression as mc when
            isNull mc.Object && mc.Arguments.Count > 0
            && typeof<System.Collections.IEnumerable>.IsAssignableFrom mc.Type
            && not (isNull (ClrTypeHelper.TryGetEnumerableElementType mc.Arguments.[0].Type))
            -> sequenceRoot mc.Arguments.[0]
        | root -> root

    /// The expression with the element a group gives for a condition, `g.First(x => ..)`, written as the first of those that meet
    /// it, `g.Where(x => ..).First()`: the lambda of an aggregate over a group is else what it reads of each element.
    let conditionsAsWhere (expr: Expression) : Expression =
        let isOverGroup (source: Expression) =
            match sequenceRoot source with
            | :? ParameterExpression as p -> isGroupingType p.Type || p.Type.IsGenericType && p.Type.GetGenericTypeDefinition() = typedefof<IEnumerable<_>>
            | _ -> false
        { new ExpressionVisitor() with
            override _.VisitMethodCall node =
                match base.VisitMethodCall node with
                | MethodCall(m, null, [ source; CleanLambda condition ]) when
                    (m.DeclaringType = typeof<Enumerable> || m.DeclaringType = typeof<Queryable>)
                    && (match m.Name with
                        | "First" | "FirstOrDefault" | "Last" | "LastOrDefault" | "Single" | "SingleOrDefault" -> true
                        | _ -> false)
                    && isOverGroup source
                    ->
                    let element = m.GetGenericArguments()
                    Expression.Call(m.DeclaringType, m.Name, element, Expression.Call(m.DeclaringType, "Where", element, source, condition))
                | visited -> visited
        }.Visit expr

    /// The query with each `ValueTuple.Create(a, b)` and `Tuple.Create(a, b)` written as the constructor it calls,
    /// `new ValueTuple<A, B>(a, b)`: the form the steps over rows and groups read as a row of its parts. Of eight parts the
    /// eighth is held in the tuple's `Rest`, a tuple of one (`t.Item8` is `t.Rest.Item1`), as the constructor takes it.
    let tupleCreationsAsNew (expr: Expression) : Expression =
        { new ExpressionVisitor() with
            override _.VisitMethodCall node =
                match base.VisitMethodCall node with
                | :? MethodCallExpression as call when
                    isNull call.Object && call.Method.Name = "Create" && call.Arguments.Count > 0
                    && (call.Method.DeclaringType = typeof<ValueTuple> || call.Method.DeclaringType = typeof<Tuple>)
                    ->
                    let parts =
                        if call.Arguments.Count < 8 then Some [ yield! call.Arguments ]
                        else
                            let rest = call.Type.GetGenericArguments().[7]
                            match rest.GetConstructor [| call.Arguments.[7].Type |] with
                            | null -> None
                            | restConstructor -> Some [ yield! Seq.take 7 call.Arguments; Expression.New(restConstructor, call.Arguments.[7]) ]
                    match parts with
                    | Some parts ->
                        match call.Type.GetConstructor [| for a in parts -> a.Type |] with
                        | null -> call :> Expression
                        | constructor' -> Expression.New(constructor', parts) :> Expression
                    | None -> call :> Expression
                | visited -> visited
        }.Visit expr

    /// The query with DistinctBy and GroupBy by a key that holds a subquery (`DistinctBy(x => lines.Count(l => l.Id == x.Id))`)
    /// written over rows that hold the key beside the row, `Select(x => (x, key)).DistinctBy(t => t.Item2).Select(t => t.Item1)`
    /// (GroupBy: by `t.Item2`, of the elements `t.Item1`): the subquery is then one of a projection, which is decorrelated.
    let subqueryKeysAsColumns (expr: Expression) : Expression =
        let lambdaOf (e: Expression) =
            match ExpressionPatterns.unwrap e with
            | :? LambdaExpression as l when l.Parameters.Count = 1 -> Some l
            | _ -> None
        // A query of a table (not an aggregate of the row's own group, `g.Count()`).
        let readsTable (body: Expression) =
            let found = ref false
            { new ExpressionVisitor() with
                override this.Visit(node: Expression) =
                    if not (isNull node) && typeof<IQueryable>.IsAssignableFrom node.Type then
                        found.Value <- true
                        node
                    else base.Visit node }.Visit body |> ignore
            found.Value
        { new ExpressionVisitor() with
            override _.VisitMethodCall node =
                match base.VisitMethodCall node with
                | :? MethodCallExpression as call when
                    call.Method.DeclaringType = typeof<Queryable> && (call.Method.Name = "DistinctBy" || call.Method.Name = "GroupBy")
                    ->
                    let args = List.ofSeq call.Arguments
                    let keyed =
                        match call.Method.Name, args with
                        | "DistinctBy", [ source; key ] -> lambdaOf key |> Option.map (fun key -> source, key, None)
                        | "GroupBy", [ source; key ] -> lambdaOf key |> Option.map (fun key -> source, key, None)
                        | "GroupBy", [ source; key; element ] ->
                            Option.map2 (fun key element -> source, key, Some element) (lambdaOf key) (lambdaOf element)
                        | _ -> None
                    match keyed with
                    | Some(source, key, element) when readsTable key.Body && not (isGroupingType (getSequenceElementType source.Type)) ->
                        let rowType = getSequenceElementType source.Type
                        let pairType = typedefof<ValueTuple<_, _>>.MakeGenericType(rowType, key.ReturnType)
                        let x = key.Parameters.[0]
                        let paired =
                            Expression.Call(
                                typeof<Queryable>, "Select", [| rowType; pairType |], source,
                                Expression.Quote(Expression.Lambda(Expression.New(pairType.GetConstructor [| rowType; key.ReturnType |], x, key.Body), x)))
                        let t = Expression.Parameter(pairType, "t")
                        let ofPair (body: Expression) = Expression.Quote(Expression.Lambda(body, t)) :> Expression
                        let row = Expression.Field(t, "Item1") :> Expression
                        let byKey = ofPair (Expression.Field(t, "Item2"))
                        let queryable (name: string) (typeArgs: Type array) (args: Expression list) =
                            Expression.Call(typeof<Queryable>, name, typeArgs, Array.ofList args) :> Expression
                        if call.Method.Name = "DistinctBy" then
                            let distinct = queryable "DistinctBy" [| pairType; key.ReturnType |] [ paired; byKey ]
                            queryable "Select" [| pairType; rowType |] [ distinct; ofPair row ]
                        else
                            let elementBody = match element with Some e -> inlineRows [ row ] e | None -> row
                            queryable "GroupBy" [| pairType; key.ReturnType; elementBody.Type |] [ paired; byKey; ofPair elementBody ]
                    | _ -> call :> Expression
                | visited -> visited
        }.Visit expr

    /// The query with `rows.SelectMany(h => h.Steps.SelectMany(a => more, (a, b) => r), (h, x) => result)`, a SelectMany within the
    /// sequence of another that a row holds (the elements of a group, a list of the row), written as the form of
    /// `from h in rows from a in h.Steps from b in more`: the SelectMany of the pairs (h, a), then that of `more`. The two give
    /// the same rows in the same order. Steps after the inner SelectMany that do not read `h` (the method form of a query within
    /// a group: `g.SelectMany(a => g, (a, b) => ..).Where(..).Select(..)`) follow the flattened one.
    let nestedSelectManyFlattened (expr: Expression) : Expression =
        let replaced (map: (ParameterExpression * Expression) list) (body: Expression) =
            { new ExpressionVisitor() with
                override _.VisitParameter p =
                    match map |> List.tryFind (fun (from, _) -> obj.ReferenceEquals(from, p)) with
                    | Some(_, value) -> value
                    | None -> p :> Expression }.Visit body
        let selectMany (source: Type) (collection: Type) (result: Type) =
            typeof<System.Linq.Queryable>.GetMethods()
            |> Array.find (fun m ->
                m.Name = "SelectMany" && m.GetGenericArguments().Length = 3
                && (let selector = m.GetParameters().[1].ParameterType.GetGenericArguments().[0] in selector.GetGenericArguments().Length = 2))
            |> fun m -> m.MakeGenericMethod(source, collection, result)
        let singleLambda (arguments: Expression list) =
            match arguments with
            | [] -> Some None
            | [ CleanLambda l ] when l.Parameters.Count = 2 -> Some(Some l)
            | _ -> None
        { new ExpressionVisitor() with
            override _.VisitMethodCall node =
                match base.VisitMethodCall node with
                | MethodCall(m, null, source :: CleanLambda outer :: outerResult) as visited when
                    m.DeclaringType = typeof<System.Linq.Queryable> && m.Name = "SelectMany" && outer.Parameters.Count = 1
                    ->
                    let row = outer.Parameters.[0]
                    // Where and Select after the inner SelectMany, innermost first.
                    let rec peel (e: Expression) (steps: (System.Reflection.MethodInfo * LambdaExpression) list) =
                        match ExpressionPatterns.unwrap e with
                        | MethodCall(step, null, [ steps'; CleanLambda l ]) when
                            step.DeclaringType = typeof<Enumerable> && (step.Name = "Where" || step.Name = "Select") && l.Parameters.Count = 1
                            ->
                            peel steps' ((step, l) :: steps)
                        | core -> core, steps
                    // The row itself (a group) or a member of it (a list column, `x.L`).
                    let rec isOfRow (e: Expression) =
                        match ExpressionPatterns.unwrap e with
                        | :? ParameterExpression as p -> obj.ReferenceEquals(p, row)
                        | :? MemberExpression as m when not (isNull m.Expression) -> isOfRow m.Expression
                        | _ -> false
                    let core, steps = peel outer.Body []
                    let steps, core = if steps.IsEmpty || outerResult.IsEmpty then steps, core else [], ExpressionPatterns.unwrap outer.Body
                    // Steps that read the row (`where a.Id < b.Id && g.Key > 1`) have it beside each element: (row, element).
                    let readsRow = steps |> List.exists (fun (_, l) -> FSharpAst.referencesParameter row l)
                    let beside (value: Expression) =
                        let carried = typedefof<ValueTuple<_, _>>.MakeGenericType(row.Type, value.Type)
                        Expression.New(carried.GetConstructor [| row.Type; value.Type |], row, value) :> Expression
                    let following (flattened: Expression) =
                        let queryable (name: string) (types: Type array) (source: Expression) (l: LambdaExpression) =
                            Expression.Call(typeof<System.Linq.Queryable>, name, types, source, Expression.Quote l) :> Expression
                        if not readsRow then
                            steps
                            |> List.fold (fun (acc: Expression) (step, l) ->
                                let element = ClrTypeHelper.TryGetEnumerableElementType acc.Type
                                queryable step.Name (if step.Name = "Select" then [| element; l.ReturnType |] else [| element |]) acc l) flattened
                        else
                            let over (carried: Type) (l: LambdaExpression) =
                                let t = Expression.Parameter(carried, "__beside")
                                t, replaced [ l.Parameters.[0], Expression.Field(t, "Item2") :> Expression; row, Expression.Field(t, "Item1") :> Expression ] l.Body
                            let stepped =
                                steps
                                |> List.fold (fun (acc: Expression) (step, l) ->
                                    let carried = ClrTypeHelper.TryGetEnumerableElementType acc.Type
                                    let t, body = over carried l
                                    if step.Name = "Where" then
                                        queryable "Where" [| carried |] acc (Expression.Lambda(body, t))
                                    else
                                        let next = beside body
                                        queryable "Select" [| carried; next.Type |] acc (Expression.Lambda(replaced [ row, Expression.Field(t, "Item1") :> Expression ] next, t))) flattened
                            let carried = ClrTypeHelper.TryGetEnumerableElementType stepped.Type
                            let t = Expression.Parameter(carried, "__beside")
                            queryable "Select" [| carried; carried.GetGenericArguments().[1] |] stepped (Expression.Lambda(Expression.Field(t, "Item2"), t))
                    match core, singleLambda outerResult with
                    | MethodCall(inner, null, items :: CleanLambda more :: innerResult), Some result when
                        inner.DeclaringType = typeof<Enumerable> && inner.Name = "SelectMany" && more.Parameters.Count = 1
                        && isOfRow (sequenceRoot items)
                        && (singleLambda innerResult).IsSome
                        ->
                        let itemType = ClrTypeHelper.TryGetEnumerableElementType items.Type
                        let moreType = ClrTypeHelper.TryGetEnumerableElementType more.Body.Type
                        let pairType = typedefof<ValueTuple<_, _>>.MakeGenericType(row.Type, itemType)
                        // The pairs of the row and each of its items.
                        let item = Expression.Parameter(itemType, more.Parameters.[0].Name)
                        let paired =
                            Expression.Call(
                                selectMany row.Type itemType pairType,
                                source,
                                Expression.Quote(Expression.Lambda(typedefof<Func<_, _>>.MakeGenericType(row.Type, typedefof<IEnumerable<_>>.MakeGenericType itemType), items, row)),
                                Expression.Quote(Expression.Lambda(Expression.New(pairType.GetConstructor [| row.Type; itemType |], row, item), row, item)))
                        // Then the sequence of each pair, and the result of each of its elements.
                        let pair = Expression.Parameter(pairType, "__pair")
                        let ofPair = [ row, Expression.Field(pair, "Item1") :> Expression; more.Parameters.[0], Expression.Field(pair, "Item2") :> Expression ]
                        let element = Expression.Parameter(moreType, "__element")
                        let innerValue =
                            match singleLambda innerResult |> Option.flatten with
                            | Some r -> replaced ((r.Parameters.[0], Expression.Field(pair, "Item2") :> Expression) :: (r.Parameters.[1], element :> Expression) :: ofPair) r.Body
                            | None -> element :> Expression
                        let value =
                            match result with
                            | Some r -> replaced [ r.Parameters.[0], Expression.Field(pair, "Item1") :> Expression; r.Parameters.[1], innerValue ] r.Body
                            | None -> innerValue
                        let value = if readsRow then replaced [ row, Expression.Field(pair, "Item1") :> Expression ] (beside value) else value
                        Expression.Call(
                            selectMany pairType moreType value.Type,
                            paired,
                            Expression.Quote(Expression.Lambda(typedefof<Func<_, _>>.MakeGenericType(pairType, typedefof<IEnumerable<_>>.MakeGenericType moreType), replaced ofPair more.Body, pair)),
                            Expression.Quote(Expression.Lambda(value, pair, element)))
                        |> following
                    | _ -> visited
                | visited -> visited
        }.Visit expr

    /// The query with a member read of a tuple or an anonymous object built in place (`new { K = z.Id }.K`, a
    /// `ValueTuple.Create(z.Id, 3).Item1` that tupleCreationsAsNew made a `new`) written as the value it is built of. A
    /// subquery's lambda over rows of tuples read such a member as its own row's member of that name: `t.Item1 == new
    /// ValueTuple<int, int>(z.Id, 3).Item1` was always true.
    let builtMembersRead (expr: Expression) : Expression =
        { new ExpressionVisitor() with
            override this.VisitMember node =
                let target = this.Visit node.Expression
                let isBuilt =
                    match target with
                    | :? NewExpression | :? MemberInitExpression -> ClrTypeHelper.IsTupleOrAnonymousType target.Type
                    | _ -> false
                let value =
                    if isBuilt then tryExtractMemberBindings target |> Option.bind (List.tryFind (fun (name, _) -> name = node.Member.Name)) else None
                match value with
                | Some(_, value) when value.Type = node.Type -> value
                | _ -> node.Update target }.Visit expr

    /// The query with `Contains` of a row that a query reads (`g.Contains(x)`, `others.Contains(x)`) of a type equal by its
    /// values (a record, an anonymous object, a tuple) written as `Any` of an element whose members are those of the row, each
    /// as a key's (nulls and NaNs are equal, as the type's Equals has them), so that the engine finds it. Not of a type equal
    /// by reference, which no row of the engine is, nor of one with a member the engine cannot compare (an array); a row
    /// that is a constant the engine compares already, except in the elements of a group (`g.Contains(new R(..))`). Over
    /// the elements of a group a single value too (`g.Select(x => x.V).Contains(7)`), equal as a key (nulls, NaNs), which
    /// was a call of .NET's Contains for each group.
    let rowContainsAsAny (expr: Expression) : Expression =
        // Whether a sequence is a group's elements, after steps that keep them in .NET's sequence operators.
        let rec isOfGroup (source: Expression) =
            match source with
            | :? MethodCallExpression as call when call.Method.DeclaringType = typeof<Enumerable> && call.Arguments.Count > 0 -> isOfGroup call.Arguments.[0]
            | _ -> ScopeNavigation.isGroupingType source.Type
        let any (m: MethodInfo) (source: Expression) (elementType: Type) (condition: Expression) (element: ParameterExpression) =
            let predicate = Expression.Lambda(typedefof<Func<_, _>>.MakeGenericType(elementType, typeof<bool>), condition, [| element |])
            if m.DeclaringType = typeof<Queryable> then
                Expression.Call(LinqReflectionCache.GetQueryableMethod("Any", 2, [| elementType |]), source, Expression.Quote predicate) :> Expression
            else
                Expression.Call(LinqReflectionCache.GetEnumerableMethod("Any", 2, [| elementType |]), source, predicate) :> Expression
        { new ExpressionVisitor() with
            override this.VisitMethodCall node =
                let node = base.VisitMethodCall node :?> MethodCallExpression
                match node.Method, List.ofSeq node.Arguments with
                | m, [ source; item ] when
                    m.Name = "Contains" && m.DeclaringType = typeof<Enumerable> && ClrTypeHelper.IsScalarType item.Type
                    && item.Type = m.GetGenericArguments().[0] && isOfGroup source
                    ->
                    let element = Expression.Parameter(item.Type, "__element")
                    match ExpressionPatterns.sameKeyValue element item with
                    | Some condition -> any m source item.Type condition element
                    | None -> node :> Expression
                | m, [ source; item ] when
                    m.Name = "Contains" && (m.DeclaringType = typeof<Enumerable> || m.DeclaringType = typeof<Queryable>)
                    && not (ClrTypeHelper.IsScalarType item.Type)
                    && (not (ExpressionPatterns.freeParameters item).IsEmpty || (m.DeclaringType = typeof<Enumerable> && isOfGroup source))
                    && (match rowEquality item.Type with Ok _ -> true | Error _ -> false)
                    ->
                    let element = Expression.Parameter(item.Type, "__element")
                    // A member of a row built in place (`new { K = z.Id, N = "b" }`) is the value it is built of.
                    let ofItem (mem: MemberInfo) =
                        let it = Expression.Parameter(item.Type, "__item")
                        inlineRows [ item ] (Expression.Lambda(Expression.MakeMemberAccess(it, mem), it))
                    let equal =
                        (match rowEquality item.Type with Ok members -> members | Error _ -> [])
                        |> List.map (fun mem ->
                            let ofElement = Expression.MakeMemberAccess(element, mem) :> Expression
                            if ClrTypeHelper.IsScalarType ofElement.Type then ExpressionPatterns.sameKeyValue ofElement (ofItem mem) else None)
                    if equal.IsEmpty || equal |> List.exists Option.isNone then
                        node :> Expression
                    else
                        let condition = equal |> List.map Option.get |> List.reduce (fun a b -> Expression.AndAlso(a, b))
                        // No element is null: a null row is in none. A row built in place is not null.
                        let condition =
                            if item.Type.IsValueType || (tryExtractMemberBindings (ExpressionPatterns.unwrap item)).IsSome then condition
                            else Expression.AndAlso(Expression.NotEqual(item, Expression.Constant(null, item.Type)), condition) :> Expression
                        any m source item.Type condition element
                | _ -> node :> Expression }.Visit expr

    /// <summary>
    /// The query with a group held in the rows of a join after a GroupBy (`(g, z) => new { g, z }`), or beside the rows of
    /// another query (`from g in groups from z in rows`), read where its values cannot be made once a group: its elements
    /// taken out (`from x in p.g`, `SelectMany(p => p.g)`, also through operators, `from x in p.g.Where(..).Take(2)`) or an
    /// operator over them whose lambda reads another value (`p.g.Count(x => x.V > p.z.Id)`). There the group is the
    /// rows of the source of its key, `src.Where(x => k(x) == p.g.Key)` (nulls and NaNs of one group, as keys are), which the
    /// engine reads as the rows of another query. Only for a GroupBy of this group type alone in the query, over a source
    /// of its own and a key of single values; its values read otherwise (`p.g.Count()`) stay as they are.
    /// </summary>
    let carriedGroupsAsRows (expr: Expression) : Expression =
        let groupings = Dictionary<Type, ResizeArray<Expression * LambdaExpression * LambdaExpression option>>()
        let others = HashSet<Type>()
        // Whether a query gives the same rows each time it is read.
        let isRepeatable (source: Expression) =
            let mutable isOne = true
            { new ExpressionVisitor() with
                override _.VisitMethodCall node =
                    if node.Method.Name = "Shuffle" then isOne <- false
                    base.VisitMethodCall node }.Visit source |> ignore
            isOne
        // The groupings whose groups a join puts in its rows; the group types of any other are left alone (pairs within a
        // group, and a selection that keeps it, `let n = g.Count()`, read theirs where they are made).
        let carried = HashSet<Expression>(HashIdentity.Reference)
        // The parameters of results that read a group whole beside another row.
        let besideRows = HashSet<ParameterExpression>(HashIdentity.Reference)
        { new ExpressionVisitor() with
            override _.VisitMethodCall node =
                if node.Method.DeclaringType = typeof<Queryable> then
                    match node.Method.Name, List.ofSeq node.Arguments with
                    | ("Join" | "GroupJoin"), outer :: inner :: rest ->
                        carried.Add(ExpressionPatterns.unwrap outer) |> ignore
                        carried.Add(ExpressionPatterns.unwrap inner) |> ignore
                        // A result that reads a group as its parameter (`(z, g) => g.Count(x => x.V > z.Id)`).
                        match List.tryLast rest with
                        | Some(CleanLambda result) when rest.Length = 3 -> for parameter in result.Parameters do besideRows.Add parameter |> ignore
                        | _ -> ()
                    // Rows of another query beside each group (`from g in groups from x in rows`), as a join puts them; the result
                    // reads the group as its parameter.
                    | "SelectMany", outer :: CleanLambda collection :: CleanLambda result :: _ when not (FSharpAst.referencesParameter collection.Parameters.[0] collection.Body) ->
                        carried.Add(ExpressionPatterns.unwrap outer) |> ignore
                        besideRows.Add result.Parameters.[0] |> ignore
                    | _ -> ()
                if node.Method.DeclaringType = typeof<Queryable> && node.Method.Name = "GroupBy" then
                    let group = ClrTypeHelper.TryGetEnumerableElementType node.Type
                    let found =
                        match List.ofSeq node.Arguments with
                        | [ source; CleanLambda key ] -> Some(source, key, None)
                        | [ source; CleanLambda key; CleanLambda element ] when element.Parameters.Count = 1 -> Some(source, key, Some element)
                        | _ -> None
                    match found with
                    | Some grouping when not (isNull group) && carried.Contains node ->
                        match groupings.TryGetValue group with
                        | true, known -> known.Add grouping
                        | _ -> groupings.[group] <- ResizeArray [ grouping ]
                    | _ -> if not (isNull group) then others.Add group |> ignore
                base.VisitMethodCall node }.Visit expr |> ignore
        // A group type of another grouping too is not known to be this one's.
        for t in others do groupings.Remove t |> ignore
        if groupings.Count = 0 then
            expr
        else
        /// The rows of the group `group` (an expression of the group, held in a row) from the source of its key.
        let elementsOf (group: Expression) : Expression option =
            match groupings.TryGetValue group.Type with
            | true, known when known.Count = 1 && (let (source, _, _) = known.[0] in (ExpressionPatterns.freeParameters source).IsEmpty && isRepeatable source) ->
                let source, key, element = known.[0]
                let row = Expression.Parameter(key.Parameters.[0].Type, "__member")
                let keyOf = inlineRows [ row ] key
                let groupKey = Expression.Property(group, "Key") :> Expression
                let conditions =
                    if ClrTypeHelper.IsScalarType key.ReturnType then
                        [ ExpressionPatterns.sameKeyValue keyOf groupKey ]
                    else
                        // A key built of single values (an anonymous object, a tuple, a record): member by member, each a member of
                        // the key's type.
                        let isMemberOfKey (name: string) =
                            let flags = BindingFlags.Public ||| BindingFlags.Instance
                            not (isNull (key.ReturnType.GetProperty(name, flags))) || not (isNull (key.ReturnType.GetField(name, flags)))
                        match tryExtractMemberBindings (ExpressionPatterns.unwrap keyOf) with
                        | Some(_ :: _ as members) when members |> List.forall (fun (name, value) -> ClrTypeHelper.IsScalarType value.Type && isMemberOfKey name) ->
                            [ for name, value in members -> ExpressionPatterns.sameKeyValue value (ExpressionPatterns.memberNamed groupKey name) ]
                        | _ -> [ None ]
                if conditions |> List.forall Option.isSome then
                    let condition = conditions |> List.map Option.get |> List.reduce (fun a b -> Expression.AndAlso(a, b))
                    let rows = Expression.Call(typeof<Queryable>, "Where", [| row.Type |], source, Expression.Quote(Expression.Lambda(condition, row))) :> Expression
                    match element with
                    | Some element -> Some(Expression.Call(typeof<Queryable>, "Select", [| row.Type; element.ReturnType |], rows, Expression.Quote element) :> Expression)
                    | None -> Some rows
                else
                    None
            | _ -> None
        /// A group held in a row: a member of one.
        let isHeld (e: Expression) =
            let e = ExpressionPatterns.unwrap e
            groupings.ContainsKey e.Type && (e :? MemberExpression || (match e with :? ParameterExpression as p -> besideRows.Contains p | _ -> false))
        // The rows written for a group held in a row, where an operator over them reads another value: a SelectMany over more
        // operators after it reads them as the group.
        let written = HashSet<Expression>(HashIdentity.Reference)
        /// The group held in a row that a sequence is, or the operators of LINQ to Objects over its elements are over.
        let rec heldUnder (e: Expression) : Expression option =
            match ExpressionPatterns.unwrap e with
            | _ when written.Contains e -> Some e
            | e when isHeld e -> Some e
            | :? MethodCallExpression as call when isNull call.Object && call.Method.DeclaringType = typeof<Enumerable> && call.Arguments.Count > 0 ->
                heldUnder call.Arguments.[0]
            | _ -> None
        { new ExpressionVisitor() with
            override this.VisitMethodCall node =
                let node = base.VisitMethodCall node :?> MethodCallExpression
                match List.ofSeq node.Arguments with
                // An operator over the elements whose lambda reads another value.
                | group :: rest when
                    isNull node.Object && node.Method.DeclaringType = typeof<Enumerable> && isHeld group
                    && rest |> List.exists (function CleanLambda l -> not (ExpressionPatterns.freeParameters l).IsEmpty | _ -> false)
                    ->
                    match elementsOf (ExpressionPatterns.unwrap group) with
                    | Some rows ->
                        let element = ClrTypeHelper.TryGetEnumerableElementType group.Type
                        let rows = Expression.Convert(rows, typedefof<IEnumerable<_>>.MakeGenericType element) :> Expression
                        written.Add rows |> ignore
                        node.Update(null, rows :: rest) :> Expression
                    | None -> node :> Expression
                // The elements taken out of it, or out of operators over them (`from x in p.g.Where(x => x.V > 2)`).
                | source :: CleanLambda collection :: rest when
                    isNull node.Object && node.Method.DeclaringType = typeof<Queryable> && node.Method.Name = "SelectMany" && collection.Parameters.Count = 1
                    && (heldUnder collection.Body).IsSome
                    ->
                    let held = (heldUnder collection.Body).Value
                    // The operators over the rows, which are a query: of Queryable, so that the engine plans them.
                    let rec over (rows: Expression) (e: Expression) : Expression option =
                        match ExpressionPatterns.unwrap e with
                        | unwrapped when obj.ReferenceEquals(e, held) || obj.ReferenceEquals(unwrapped, held) -> Some rows
                        | :? MethodCallExpression as call ->
                            over rows call.Arguments.[0]
                            |> Option.bind (fun source ->
                                let types = call.Method.GetGenericArguments()
                                FSharpAst.toQueryableMethod call.Method types
                                |> Option.map (fun m ->
                                    let parameters = m.GetParameters()
                                    let args =
                                        call.Arguments
                                        |> Seq.mapi (fun i arg ->
                                            if i = 0 then source
                                            else
                                                match ExpressionPatterns.unwrap arg with
                                                | :? LambdaExpression as l ->
                                                    Expression.Quote(Expression.Lambda(parameters.[i].ParameterType.GetGenericArguments().[0], l.Body, l.Parameters)) :> Expression
                                                | _ -> arg)
                                    Expression.Call(m, args) :> Expression))
                        | _ -> None
                    let rows = if written.Contains held then Some (held :?> UnaryExpression).Operand else elementsOf held
                    match rows |> Option.bind (fun rows -> over rows collection.Body) with
                    | Some body -> node.Update(null, source :: (Expression.Quote(Expression.Lambda(collection.Type, body, collection.Parameters)) :> Expression) :: rest) :> Expression
                    | None -> node :> Expression
                | _ -> node :> Expression }.Visit expr

    /// The query with `src.GroupBy(k).Select(h => R)`, where a step within a group reads a value of the group for each of its
    /// elements (`h.OrderBy(x => h.Count(z => z.V > x.V))`), written as those values computed beside the elements first, and
    /// the groups made again of them: `src.GroupBy(k).SelectMany(h => h, (h, x) => (h.Key, x, F1(h, x), ..)).GroupBy(t =>
    /// t.Item1).Select(h2 => R')`, R' reading `t.Item2` for the element and `t.Item3..` for the values. The groups keep their
    /// order and their elements theirs. As written where R reads the group in another way than these forms translate.
    let correlatedGroupStepsAsPairs (expr: Expression) : Expression =
        let enumerable = typeof<Enumerable>
        let isOver (group: ParameterExpression) (e: Expression) =
            match sequenceRoot e with
            | :? ParameterExpression as p -> obj.ReferenceEquals(p, group)
            | _ -> false
        let references (p: ParameterExpression) (e: Expression) = FSharpAst.referencesParameter p e
        /// The values of the group for each element in the lambdas of the steps within the group, each with its lambda's parameter.
        let correlatedValues (group: ParameterExpression) (body: Expression) =
            let found = ResizeArray<Expression * ParameterExpression>()
            let rec visitLambda (l: LambdaExpression) =
                if l.Parameters.Count = 1 then
                    let element = l.Parameters.[0]
                    { new ExpressionVisitor() with
                        override this.VisitMethodCall node =
                            if isNull node.Object && node.Arguments.Count > 0 && isOver group node.Arguments.[0] && references element node then
                                found.Add((node :> Expression, element))
                                node :> Expression
                            else
                                base.VisitMethodCall node }.Visit l.Body |> ignore
            { new ExpressionVisitor() with
                override this.VisitMethodCall node =
                    if isNull node.Object && node.Method.DeclaringType = enumerable && node.Arguments.Count > 1 && isOver group node.Arguments.[0] then
                        for a in Seq.skip 1 node.Arguments do
                            match a with
                            | CleanLambda l -> visitLambda l
                            | _ -> ()
                    base.VisitMethodCall node }.Visit body |> ignore
            List.ofSeq found
        let steps = set [ "Where"; "OrderBy"; "OrderByDescending"; "ThenBy"; "ThenByDescending"; "Take"; "Skip"; "TakeLast"; "SkipLast"; "Reverse"; "TakeWhile"; "SkipWhile" ]
        let reductions = set [ "Select"; "Count"; "LongCount"; "Sum"; "Average"; "Min"; "Max"; "Any"; "All" ]
        let rewrite (source: Expression) (key: LambdaExpression) (selector: LambdaExpression) : Expression option =
            let group = selector.Parameters.[0]
            match correlatedValues group selector.Body with
            | [] -> None
            | values when values.Length > 5 -> None
            | values ->
                let keyType, elementType = key.ReturnType, key.Parameters.[0].Type
                let element = Expression.Parameter(elementType, "__element")
                let valueOf (e: Expression, p: ParameterExpression) =
                    { new ExpressionVisitor() with
                        override _.VisitParameter q = if obj.ReferenceEquals(q, p) then element :> Expression else q :> Expression }.Visit e
                let made = values |> List.map valueOf
                let types = [| yield keyType; yield elementType; for v in made -> v.Type |]
                let tupleType = Type.GetType($"System.ValueTuple`{types.Length}").MakeGenericType types
                let groupingOf (t: Type) = typedefof<IGrouping<_, _>>.MakeGenericType(keyType, t)
                // The pairs of each group and its elements, with the values.
                let groups = Expression.Call(typeof<Queryable>, "GroupBy", [| elementType; keyType |], source, Expression.Quote key)
                let groupParameter = Expression.Parameter(groupingOf elementType, group.Name)
                let ofGroup (e: Expression) =
                    { new ExpressionVisitor() with
                        override _.VisitParameter q = if obj.ReferenceEquals(q, group) then groupParameter :> Expression else q :> Expression }.Visit e
                let pairs =
                    Expression.Call(
                        typeof<Queryable>, "SelectMany", [| groupingOf elementType; elementType; tupleType |], groups,
                        Expression.Quote(Expression.Lambda(typedefof<Func<_, _>>.MakeGenericType(groupingOf elementType, typedefof<IEnumerable<_>>.MakeGenericType elementType), groupParameter, groupParameter)),
                        Expression.Quote(
                            Expression.Lambda(
                                Expression.New(tupleType.GetConstructor types, [| yield Expression.Property(groupParameter, "Key") :> Expression; yield element :> Expression; for v in made -> ofGroup v |]),
                                groupParameter, element)))
                let pair = Expression.Parameter(tupleType, "__pair")
                // A key of several values (a tuple, an anonymous object) is made again of the element, as the key was written:
                // the engine takes such a key apart, not one held whole in a column.
                let regroupKey =
                    if ClrTypeHelper.IsScalarType keyType then Expression.Field(pair, "Item1") :> Expression
                    else inlineRows [ Expression.Field(pair, "Item2") ] key
                let regrouped = Expression.Call(typeof<Queryable>, "GroupBy", [| tupleType; keyType |], pairs, Expression.Quote(Expression.Lambda(regroupKey, pair)))
                let again = Expression.Parameter(groupingOf tupleType, group.Name)
                // Named apart from the lambdas over a tuple: what reads a value of the whole group reads no element.
                let elementsOf (tuples: Expression) =
                    let t = Expression.Parameter(tupleType, "__member")
                    Expression.Call(enumerable, "Select", [| tupleType; elementType |], tuples, Expression.Lambda(Expression.Field(t, "Item2"), t)) :> Expression
                let field (t: Expression) (i: int) = Expression.Field(t, $"Item{i}") :> Expression
                /// The body over the groups made again: `tuple` the element's tuple where a lambda over one is rewritten.
                let rec over (tuple: (ParameterExpression * Expression) option) (body: Expression) : Expression =
                    { new ExpressionVisitor() with
                        override this.Visit node =
                            match node, tuple with
                            | null, _ -> null
                            | _, Some(p, t) when (values |> List.tryFindIndex (fun (v, q) -> obj.ReferenceEquals(v, node) && obj.ReferenceEquals(q, p))).IsSome ->
                                let i = values |> List.findIndex (fun (v, q) -> obj.ReferenceEquals(v, node) && obj.ReferenceEquals(q, p))
                                field t (i + 3)
                            | _ -> base.Visit node
                        override this.VisitParameter q =
                            match tuple with
                            | Some(p, t) when obj.ReferenceEquals(q, p) -> field t 2
                            | _ when obj.ReferenceEquals(q, group) -> elementsOf again
                            | _ -> q :> Expression
                        override this.VisitMember node =
                            if node.Member.Name = "Key" && obj.ReferenceEquals(ExpressionPatterns.unwrap node.Expression, group) then Expression.Property(again, "Key") :> Expression
                            else base.VisitMember node
                        override this.VisitMethodCall node =
                            if isNull node.Object && node.Method.DeclaringType = enumerable && node.Method.IsGenericMethod && node.Arguments.Count > 0 && isOver group node.Arguments.[0] then
                                match chain node with
                                | Some(e, _) -> e
                                | None -> failwith "a step over the group that is not written out"
                            else
                                base.VisitMethodCall node }.Visit body
                /// A chain of steps over the group: over the tuples while they are its elements (true), then over the elements.
                and chain (call: MethodCallExpression) : (Expression * bool) option =
                    let source =
                        match ExpressionPatterns.unwrap call.Arguments.[0] with
                        | :? ParameterExpression as p when obj.ReferenceEquals(p, group) -> Some(again :> Expression, true)
                        | :? MethodCallExpression as inner when isNull inner.Object && inner.Method.DeclaringType = enumerable && inner.Method.IsGenericMethod && inner.Arguments.Count > 0 -> chain inner
                        | _ -> None
                    source
                    |> Option.map (fun (source, isTuples) ->
                        let rest = List.ofSeq (Seq.skip 1 call.Arguments)
                        let definition = call.Method.GetGenericMethodDefinition()
                        let arguments = call.Method.GetGenericArguments()
                        let overTuples () =
                            let lambdas =
                                rest
                                |> List.map (fun a ->
                                    match a with
                                    | CleanLambda l when l.Parameters.Count = 1 && l.Parameters.[0].Type = elementType ->
                                        let t = Expression.Parameter(tupleType, "__t")
                                        Expression.Lambda(over (Some(l.Parameters.[0], t :> Expression)) l.Body, t) :> Expression
                                    | other -> over None other)
                            let generic = Array.copy arguments
                            generic.[0] <- tupleType
                            Expression.Call(definition.MakeGenericMethod generic, source :: lambdas) :> Expression
                        match isTuples with
                        | true when steps.Contains call.Method.Name -> overTuples (), true
                        | true when reductions.Contains call.Method.Name && rest |> List.exists (function CleanLambda _ -> true | _ -> false) -> overTuples (), false
                        | true -> Expression.Call(call.Method, elementsOf source :: List.map (over None) rest) :> Expression, false
                        | false -> Expression.Call(call.Method, source :: List.map (over None) rest) :> Expression, false)
                try
                    let body = over None selector.Body
                    if FSharpAst.referencesParameter group body then None
                    else
                        Some(
                            Expression.Call(typeof<Queryable>, "Select", [| groupingOf tupleType; body.Type |], regrouped, Expression.Quote(Expression.Lambda(body, again)))
                            :> Expression)
                with _ -> None
        { new ExpressionVisitor() with
            override _.VisitMethodCall node =
                match base.VisitMethodCall node with
                | MethodCall(m, null, [ MethodCall(g, null, [ source; CleanLambda key ]); CleanLambda selector ]) as visited when
                    m.DeclaringType = typeof<System.Linq.Queryable> && m.Name = "Select" && selector.Parameters.Count = 1
                    && g.DeclaringType = typeof<System.Linq.Queryable> && g.Name = "GroupBy"
                    ->
                    rewrite source key selector |> Option.defaultValue visited
                | visited -> visited
        }.Visit expr

    /// The sequence of a SelectMany when it is a query of its own whose operators read the outer row (its root does not:
    /// that is a list in the row, or a group), without a trailing DefaultIfEmpty, whether there was one, and its value.
    let tryLateral (collection: LambdaExpression) : (LambdaExpression * bool * Expression option) option =
        let row = collection.Parameters.[0]
        let sequence, keepsUnmatched, unmatched =
            match ExpressionPatterns.unwrap collection.Body with
            | MethodCall(m, null, sequence :: value) when m.Name = "DefaultIfEmpty" && value.Length <= 1 -> sequence, true, List.tryHead value
            | body -> body, false, None
        if collection.Parameters.Count = 1 && FSharpAst.referencesParameter row sequence && not (FSharpAst.referencesParameter row (sequenceRoot sequence)) then
            Some(Expression.Lambda(sequence, row), keepsUnmatched, unmatched)
        else
            None

    /// The SelectMany in a chain of operators that goes from groups to a query of its own, its root not the group.
    let rec private groupsSelectMany (e: Expression) : MethodCallExpression option =
        match e with
        | :? MethodCallExpression as mc when isNull mc.Object && mc.Method.DeclaringType = typeof<System.Linq.Queryable> && mc.Arguments.Count > 0 ->
            let isOne =
                match List.ofSeq mc.Arguments with
                | _ :: CleanLambda collection :: _ when mc.Method.Name = "SelectMany" && collection.Parameters.Count = 1 ->
                    let group = collection.Parameters.[0]
                    group.Type.IsGenericType && group.Type.GetGenericTypeDefinition() = typedefof<System.Linq.IGrouping<_, _>>
                    && not (FSharpAst.referencesParameter group (sequenceRoot collection.Body))
                | _ -> false
            if isOne then Some mc else groupsSelectMany mc.Arguments.[0]
        | _ -> None

    /// A query with a SelectMany from groups to a query of its own (`from g in groups from o in orders.Where(o => o.Id == g.Key)`)
    /// over a row for each group: the parts of its key and the aggregates of its elements that the SelectMany and the steps
    /// after it read, `groups.Select(g => (g.Key, g.Count())).SelectMany(row => .., (row, o) => ..)`. A row holding the
    /// group (`new { g, o }`, which query syntax makes for a later clause) holds that row in its place: its type is
    /// generic in its members. None when the group is read in another way (its elements, the whole group in the result),
    /// or more than 7 parts of it.
    let private (|GroupsAsRows|_|) (root: Expression) : Expression option =
        match groupsSelectMany root with
        | None -> None
        | Some selectMany ->
            let source = selectMany.Arguments.[0]
            let groupType = (ClrTypeHelper.TryGetEnumerableElementType source.Type)
            let group = Expression.Parameter(groupType, "group")
            let rec mentions (t: Type) = t = groupType || (t.IsGenericType && t.GetGenericArguments() |> Array.exists mentions)
            // Every value of the type is the group the rows hold: a step that makes other groups of the type is refused.
            let rec isGroup (e: Expression) =
                match e with
                | :? ParameterExpression -> e.Type = groupType
                | MemberAccess(target, _) -> e.Type = groupType && not (isNull target)
                | _ -> false
            // A key of several values read whole (`new { g.Key, o.Total }`) is the object of its members.
            let isWholeKey (e: Expression) =
                match e with
                | MemberAccess(target, m) -> m.Name = "Key" && not (isNull target) && isGroup target && e.Type.Name.Contains "AnonymousType"
                | _ -> false
            let root =
                { new ExpressionVisitor() with
                    override _.Visit node = if obj.ReferenceEquals(node, source) then node else base.Visit node
                    override _.VisitMember node =
                        if isWholeKey node then
                            let members = node.Type.GetConstructors().[0].GetParameters() |> Array.map (fun p -> node.Type.GetProperty p.Name)
                            let values = members |> Array.map (fun m -> Expression.Property(node, m) :> Expression)
                            Expression.New(node.Type.GetConstructors().[0], values, members |> Array.map (fun m -> m :> MemberInfo))
                        elif not (isNull node.Expression) && isWholeKey node.Expression then
                            node
                        else
                            base.VisitMember node }.Visit root
            /// The group a part is read from.
            let tryPart (e: Expression) : Expression option =
                let rec keyOf (e: Expression) =
                    match e with
                    | MemberAccess(target, m) when not (isNull target) -> if m.Name = "Key" && isGroup target then Some target else keyOf target
                    | _ -> None
                if isNull e || not (ClrTypeHelper.IsScalarType e.Type) then
                    None
                else
                    match e with
                    | :? MethodCallExpression as call when isNull call.Object && call.Arguments.Count > 0 ->
                        Some(sequenceRoot call.Arguments.[0]) |> Option.filter isGroup
                    | _ -> keyOf e
            /// The part read from `group`, whatever the path to the group was.
            let ofGroup (part: Expression) =
                { new ExpressionVisitor() with
                    override _.Visit node = if not (isNull node) && isGroup node then group else base.Visit node }.Visit part
            let parts = ResizeArray<Expression>()
            let indexOf (part: Expression) =
                let part = ofGroup part
                parts.FindIndex(fun known -> known.Type = part.Type && known.ToString() = part.ToString())

            let mutable readsOtherwise = mentions root.Type
            let collector =
                { new ExpressionVisitor() with
                    override _.Visit node =
                        match tryPart node with
                        | Some _ ->
                            if ExpressionPatterns.freeParameters (ofGroup node) <> Set.singleton group.Name then readsOtherwise <- true
                            elif indexOf node < 0 then parts.Add(ofGroup node)
                            node
                        | None when isNull node || obj.ReferenceEquals(node, source) -> node
                        | None ->
                            if mentions node.Type then
                                match node with
                                | :? ParameterExpression | :? NewExpression | :? LambdaExpression -> ()
                                | MemberAccess(target, _) when not (isNull target) && mentions target.Type -> ()
                                | Unary(ExpressionType.Quote, _) -> ()
                                // Not the first to make groups of the type.
                                | :? MethodCallExpression as call when call.Arguments |> Seq.exists (fun a -> mentions a.Type) -> ()
                                | _ -> readsOtherwise <- true
                            // The group as a value of its own: only a row may hold it.
                            match node with
                            | :? NewExpression
                            | :? MemberExpression
                            | :? LambdaExpression
                            | :? ParameterExpression -> ()
                            | Unary(_, operand) when isGroup operand -> readsOtherwise <- true
                            | :? BinaryExpression as b when isGroup b.Left || isGroup b.Right -> readsOtherwise <- true
                            | :? MethodCallExpression as call when not (isNull call.Object) && mentions call.Object.Type || call.Arguments |> Seq.exists isGroup ->
                                readsOtherwise <- true
                            | _ -> ()
                            base.Visit node
                    override _.VisitNew node =
                        if not (mentions node.Type) && node.Arguments |> Seq.exists (fun a -> mentions a.Type) then readsOtherwise <- true
                        base.VisitNew node
                    override _.VisitMember node =
                        // A member of the group that is no scalar (a key of several values, whole).
                        if not (isNull node.Expression) && isGroup node.Expression then readsOtherwise <- true
                        base.VisitMember node }
            collector.Visit root |> ignore

            if readsOtherwise || parts.Count = 0 || parts.Count > 7 then
                None
            else
                let types = [| for part in parts -> part.Type |]
                let rowType = Type.GetType($"System.ValueTuple`{parts.Count}").MakeGenericType types
                let rec mapped (t: Type) =
                    if t = groupType then rowType
                    elif mentions t then t.GetGenericTypeDefinition().MakeGenericType(t.GetGenericArguments() |> Array.map mapped)
                    else t
                let rows =
                    Expression.Call(typeof<System.Linq.Queryable>, "Select", [| groupType; rowType |], source,
                        Expression.Quote(Expression.Lambda(Expression.New(rowType.GetConstructor types, parts), group)))
                let parameters = Dictionary<ParameterExpression, ParameterExpression>(HashIdentity.Reference)
                let rewriter =
                    { new ExpressionVisitor() with
                        override this.Visit node =
                            if obj.ReferenceEquals(node, source) then
                                rows
                            else
                                match tryPart node with
                                | Some groupRead -> Expression.Field(this.Visit groupRead, $"Item{indexOf node + 1}")
                                | None -> base.Visit node
                        override _.VisitParameter node =
                            if not (mentions node.Type) then
                                node
                            else
                                match parameters.TryGetValue node with
                                | true, known -> known
                                | _ ->
                                    let parameter = Expression.Parameter(mapped node.Type, node.Name)
                                    parameters.[node] <- parameter
                                    parameter
                        override this.VisitMember node =
                            if isNull node.Expression || not (mentions node.Expression.Type) then base.VisitMember node
                            else memberNamed (this.Visit node.Expression) node.Member.Name
                        override this.VisitNew node =
                            if not (mentions node.Type) then
                                base.VisitNew node
                            else
                                let t = mapped node.Type
                                let arguments = node.Arguments |> Seq.map this.Visit |> Array.ofSeq
                                let constructor' = t.GetConstructor(arguments |> Array.map _.Type)
                                if isNull node.Members then
                                    Expression.New(constructor', arguments)
                                else
                                    Expression.New(constructor', arguments, node.Members |> Seq.map (fun m -> t.GetMember(m.Name).[0]))
                        override this.VisitLambda<'T>(node: Expression<'T>) =
                            let parameters = node.Parameters |> Seq.map (fun p -> this.Visit p :?> ParameterExpression) |> Array.ofSeq
                            Expression.Lambda(mapped node.Type, this.Visit node.Body, parameters)
                        override this.VisitUnary node =
                            if node.NodeType = ExpressionType.Quote then Expression.Quote(this.Visit node.Operand) else base.VisitUnary node
                        override this.VisitMethodCall node =
                            let generics = if node.Method.IsGenericMethod then node.Method.GetGenericArguments() else [||]
                            if generics |> Array.exists mentions then
                                Expression.Call(node.Method.GetGenericMethodDefinition().MakeGenericMethod(generics |> Array.map mapped), node.Arguments |> Seq.map this.Visit)
                            else
                                base.VisitMethodCall node }
                Some(rewriter.Visit root)

    /// An entity as the object of its members, or None for one of a type that cannot be written from them.
    let spelledEntity (entity: Expression) : Expression option =
        let t = entity.Type
        let properties = ClrTypeHelper.GetModelProperties t
        let read (p: PropertyInfo) = Expression.Property(entity, p) :> Expression
        let constructor' =
            t.GetConstructors()
            |> Array.tryPick (fun c ->
                let arguments = Array.map2 (fun (a: ParameterInfo) (m: PropertyInfo option) -> m |> Option.filter (fun m -> m.PropertyType = a.ParameterType)) (c.GetParameters()) (membersOfParameters c)
                if properties.Length > 0 && arguments.Length = properties.Length && arguments |> Array.forall Option.isSome then Some(c, arguments |> Array.map Option.get)
                else None)
        match constructor' with
        | Some(c, arguments) -> Some(Expression.New(c, arguments |> Array.map read))
        | None when properties.Length > 0 && not (isNull (t.GetConstructor Type.EmptyTypes)) && properties |> Array.forall (fun p -> not (isNull (p.GetSetMethod()))) ->
            Some(Expression.MemberInit(Expression.New t, properties |> Array.map (fun p -> Expression.Bind(p, read p) :> MemberBinding)))
        | None -> None

    /// A key that is an entity (`group x by customer`) as the object of its members it is grouped by; any other key as it is,
    /// as is one of a type that cannot be written from its members.
    let spelledKey (key: LambdaExpression) : LambdaExpression =
        match ExpressionPatterns.unwrap key.Body with
        | :? ParameterExpression | :? MemberExpression as entity when
            ClrTypeHelper.IsStructType entity.Type
            && not (isTupleOrAnonType entity.Type)
            ->
            spelledEntity entity |> Option.map (fun body -> Expression.Lambda(body, key.Parameters)) |> Option.defaultValue key
        | _ -> key

    /// `body`, which reads a group of the elements a GroupBy makes of its rows, over `rows`, the group of the rows themselves:
    /// `g.Max()` as `rows.Select(element).Max()`. None when it reads the group for more than its key and sequences of its elements.
    let readingRows (element: LambdaExpression) (group: ParameterExpression) (rows: ParameterExpression) (body: Expression) : Expression option =
        // A row of its own: the body reads the row it is over by the selector's parameter.
        let row = Expression.Parameter(element.Parameters.[0].Type, "__ofGroup")
        let element = Expression.Lambda(inlineRows [ row ] element, row)
        let elements = Expression.Call(typeof<System.Linq.Enumerable>, "Select", [| row.Type; element.ReturnType |], rows, element)
        let mutable isWhole = false
        let isGroup (e: Expression) = obj.ReferenceEquals(ExpressionPatterns.unwrap e, group)
        let written =
            { new ExpressionVisitor() with
                override _.VisitMember node =
                    if node.Member.Name = "Key" && isGroup node.Expression then Expression.Property(rows, "Key") else base.VisitMember node
                override this.VisitMethodCall node =
                    let parameters = node.Method.GetParameters()
                    let arguments =
                        node.Arguments |> Seq.mapi (fun i argument ->
                            if isGroup argument && parameters.[i].ParameterType.IsAssignableFrom elements.Type then elements :> Expression
                            else this.Visit argument) |> Array.ofSeq
                    if isWhole then node else node.Update(this.Visit node.Object, arguments)
                override _.VisitParameter p =
                    if obj.ReferenceEquals(p, group) then isWhole <- true
                    p }.Visit body
        if isWhole then None else Some written

    /// `body`, of a lambda inside a SelectMany over `group`, with the group's key written as `key` (where given), and every
    /// value it reads of the group as a whole as a column, added to `values` unless it is one of them.
    let readingGroup (values: ResizeArray<string * LambdaExpression>) (group: ParameterExpression) (key: Expression option) (body: Expression) : Expression =
        let isKey (e: Expression) =
            match ExpressionPatterns.unwrap e with
            | MemberAccess(target, m) -> m.Name = "Key" && obj.ReferenceEquals(target, group)
            | _ -> false
        // Whether a value is of the group alone, beside its key.
        let isOfGroup (e: Expression) =
            let mutable readsGroup, readsOther, depth = false, false, 0
            let bound = System.Collections.Generic.HashSet<ParameterExpression>()
            { new ExpressionVisitor() with
                override _.VisitMember node =
                    if isKey node then
                        if depth = 0 then readsOther <- true
                        node :> Expression
                    else
                        base.VisitMember node
                override _.VisitLambda(node: Expression<'D>) =
                    for p in node.Parameters do bound.Add p |> ignore
                    depth <- depth + 1
                    let visited = base.VisitLambda node
                    depth <- depth - 1
                    visited
                override _.VisitParameter p =
                    if obj.ReferenceEquals(p, group) then readsGroup <- true
                    elif not (bound.Contains p) then readsOther <- true
                    p }.Visit e |> ignore
            readsGroup && not readsOther
        // A character compares by its code, which no column holds: the character is the value.
        let isCode (e: Expression) =
            match e with
            | :? UnaryExpression as u when u.NodeType = ExpressionType.Convert -> ClrTypeHelper.UnwrapCoreType u.Operand.Type = typeof<char>
            | _ -> false
        // Within a lambda over the group's elements that also reads the row, nothing is a column: the elements are the rows
        // of a query then (GroupSource).
        let mutable depth = 0
        { new ExpressionVisitor() with
            override _.VisitMethodCall node =
                let isOverElements = isNull node.Object && node.Arguments.Count > 0 && obj.ReferenceEquals(sequenceRoot node.Arguments.[0], group)
                if isOverElements then depth <- depth + 1
                let visited = base.VisitMethodCall node
                if isOverElements then depth <- depth - 1
                visited
            override _.Visit node =
                match node, key with
                | null, _ -> null
                | _, Some key when isKey node && node.Type = key.Type -> key
                | MemberAccess(target, m), Some key when not (isNull target) && isKey target ->
                    match tryExtractMemberBindings key |> Option.bind (List.tryFind (fun (name, _) -> name = m.Name)) with
                    | Some(_, value) -> value
                    | None -> Expression.MakeMemberAccess(key, m)
                | _ when depth = 0 && ClrTypeHelper.IsScalarType node.Type && not (isCode node) && isOfGroup node ->
                    let value = Expression.Lambda(node, group)
                    let name =
                        match values |> Seq.tryFind (fun (_, known) -> known.ReturnType = node.Type && ExpressionEqualityComparer.Instance.Equals(known, value)) with
                        | Some(name, _) -> name
                        | None ->
                            let name = $"__of_group_{values.Count}"
                            values.Add(name, value)
                            name
                    Expression.Parameter(node.Type, "__key_col_" + name)
                | _ -> base.Visit node }.Visit body

    let rec flattenStages (e: Expression) (acc: LinqStage list) : LinqStage list =
        match e with
        | null -> fuseSortStages acc
        // Asked of the whole query, as the steps after the SelectMany change with it.
        | GroupsAsRows rows when acc.IsEmpty -> flattenStages rows []
        | MethodCall(m, null, [ source; StripQuotes(:? LambdaExpression as l) ]) when
            l.Parameters.Count = 2 && (m.Name = "Select" || m.Name = "Where" || m.Name = "TakeWhile" || m.Name = "SkipWhile")
            ->
            flattenStages source (LinqStage.Positional(m.Name, l) :: acc)
        | MethodCall(m, null, [ source; StripQuotes(:? LambdaExpression as l) ]) when m.Name = "Select" ->
            let isPassthrough (body: Expression) =
                let p = l.Parameters.[0]

                let rec check (expr: Expression) =
                    match ExpressionPatterns.unwrap expr with
                    | null -> false
                    | :? ParameterExpression as pe when pe.Name = p.Name -> true
                    | MemberAccess(:? ParameterExpression as pe, memInfo) when
                        pe.Name = p.Name && isFSharpAnonymousMember memInfo
                        ->
                        true
                    | :? NewExpression as ne when isTupleOrAnonType ne.Type ->
                        // The row rebuilt as it was: each item in its place, under its own name. An anonymous type
                        // names its members (`new { a = t.Item1 }` renames the item: not a passthrough).
                        ne.Arguments
                        |> Seq.mapi (fun idx arg ->
                            match ExpressionPatterns.unwrap arg with
                            | MemberAccess(:? ParameterExpression as pe, mem) when
                                pe.Name = p.Name
                                && (mem.Name = sprintf "Item%d" (idx + 1)
                                    || mem.Name = "Outer" && idx = 0
                                    || mem.Name = "Inner" && idx = 1)
                                && (isNull ne.Members || ne.Members.[idx].Name = mem.Name)
                                ->
                                true
                            | _ -> false)
                        |> Seq.forall id
                    | _ -> false

                check body

            if isPassthrough l.Body then
                flattenStages source acc
            else
                flattenStages source (LinqStage.Project l :: acc)

        // Single-lambda stages: Where, OrderBy/ThenBy, DistinctBy, GroupBy(key), TakeWhile, SkipWhile
        | MethodCall(m,
                     null,
                     [ source; StripQuotes(:? LambdaExpression as l) ]) when
            m.Name = "Where"
            || m.Name = "OrderBy"
            || m.Name = "ThenBy"
            || m.Name = "OrderByDescending"
            || m.Name = "ThenByDescending"
            || m.Name = "DistinctBy"
            || m.Name = "GroupBy"
            || m.Name = "TakeWhile"
            || m.Name = "SkipWhile"
            ->
            let stages =
                match m.Name with
                | "Where" -> [ LinqStage.Filter l ]
                | "OrderBy" | "OrderByDescending" -> sortStages l (m.Name = "OrderByDescending") false
                | "ThenBy" | "ThenByDescending" -> sortStages l (m.Name = "ThenByDescending") true
                | "DistinctBy" -> [ LinqStage.DistinctBy l ]
                | "GroupBy" -> [ LinqStage.GroupByKey l ]
                | "TakeWhile" -> [ LinqStage.TakeWhile l ]
                | _ -> [ LinqStage.SkipWhile l ]

            flattenStages source (stages @ acc)

        // Tuples are ordered by their members, one after the other.
        | MethodCall(m, null, [ source ]) when
            (m.Name = "Order" || m.Name = "OrderDescending") && not (tupleMembers (getSequenceElementType source.Type)).IsEmpty
            ->
            let element = Expression.Parameter(getSequenceElementType source.Type, "x")
            flattenStages source (sortStages (Expression.Lambda(element, element)) (m.Name = "OrderDescending") false @ acc)

        // Multidimensional Groupings (Scheme A & Scheme B)
        // Scheme A: RollUp / Cube / GroupingSets with result selector
        | MethodCall(m, _, GroupByCall(source, k, element) :: rest) when isGroupingSets m ->
            let sets, result, remaining =
                match rest with
                | [ CleanLambda r ] when m.Name <> "GroupingSets" -> None, r, acc
                | [ sets; CleanLambda r ] -> Some sets, r, acc
                // Scheme B: without result selector, followed immediately by Select (Project)
                | _ ->
                    let r, remaining = requireGroupingSetsSelect m.Name acc
                    List.tryHead rest, r, remaining
            match tryResultOverRows element result with
            | None -> LinqStage.Unsupported($"{m.Name} of a GroupBy with an element selector, whose result takes the whole group: {result}") :: remaining |> flattenStages source
            | Some overRows ->
                let stage =
                    match m.Name, sets with
                    | "Cube", _ -> LinqStage.GroupByCube(k, overRows)
                    | "GroupingSets", Some sets -> LinqStage.GroupByGroupingSets(k, sets, overRows)
                    | _ -> LinqStage.GroupByRollup(k, overRows)
                flattenStages source (stage :: remaining)

        // Index() is the selection of each row beside its position.
        | MethodCall(m, null, [ source ]) when m.Name = "Index" && m.IsGenericMethod ->
            let element = m.GetGenericArguments().[0]
            let row, position = Expression.Parameter(element, "__item"), Expression.Parameter(typeof<int>, "__index")
            let pair = typedefof<ValueTuple<_, _>>.MakeGenericType(typeof<int>, element)
            let body = Expression.New(pair.GetConstructor [| typeof<int>; element |], position, row)
            match acc with
            // A group has no column to be held beside its position: what is read of it has.
            | LinqStage.Project l :: rest when isGroupingType element && l.Parameters.Count = 1 ->
                flattenStages source (LinqStage.Positional("Select", Expression.Lambda(inlineRows [ body ] l, row, position)) :: rest)
            | _ -> flattenStages source (LinqStage.Positional("Select", Expression.Lambda(body, row, position)) :: acc)

        // Single-argument (source-only) stages
        | MethodCall(m, null, [ source ]) ->
            let stageOpt =
                match m.Name with
                | "Distinct" -> Some LinqStage.Distinct
                // An enum sorts by its underlying values, a Guid by its order key and NaN before the numbers, through the key
                // x => x, not the stored form.
                | "Order"
                | "OrderDescending" when
                    (ScalarExprOps.tryEnumMapping (m.GetGenericArguments().[0])).IsSome || ScalarExprOps.isGuid (m.GetGenericArguments().[0]) || NaNSemantics.isFloatingClrType (m.GetGenericArguments().[0])
                    ->
                    let element = Expression.Parameter(m.GetGenericArguments().[0], "x")
                    let isDescending = m.Name = "OrderDescending"
                    Some(LinqStage.Sort(Expression.Lambda(element, element), isDescending, isDescending, false))
                | "Order" | "OrderDescending" when not (tupleMembers (m.GetGenericArguments().[0])).IsEmpty -> None
                | "Order" -> Some(LinqStage.SortDefault(isDescending = false, nullsLast = false))
                | "OrderDescending" -> Some(LinqStage.SortDefault(isDescending = true, nullsLast = true))
                | "Reverse" -> Some LinqStage.Reverse
                | "Shuffle" -> Some LinqStage.Shuffle
                | "DefaultIfEmpty" -> Some(LinqStage.DefaultIfEmpty(getSequenceElementType source.Type, None))
                | "Cast" when m.IsGenericMethod -> Some(LinqStage.Cast(m.GetGenericArguments().[0]))
                | "OfType" when m.IsGenericMethod ->
                    Some(LinqStage.OfType(getSequenceElementType source.Type, m.GetGenericArguments().[0]))
                | _ -> None

            match stageOpt with
            | Some stage -> flattenStages source (stage :: acc)
            | None -> endStages e acc

        // Count-based slicing stages: Take, Skip, TakeLast, SkipLast
        | MethodCall(m, null, [ source; countExpr ]) when
            (m.Name = "Take" || m.Name = "Skip" || m.Name = "TakeLast" || m.Name = "SkipLast") && countExpr.Type = typeof<int>
            ->
            match PartialEvaluator.tryEvaluate countExpr with
            // A count read from the row of a query around this one.
            | None -> flattenStages source (LinqStage.CountFromRow(m.Name, countExpr) :: acc)
            | Some count ->
                // A count below 0 is 0, as in LINQ.
                let n = uint32 (max 0 (unbox<int> count))
                let stage =
                    match m.Name with
                    | "Take" -> LinqStage.Take n
                    | "Skip" -> LinqStage.Skip n
                    | "TakeLast" -> LinqStage.TakeLast n
                    | _ -> LinqStage.SkipLast n
                flattenStages source (stage :: acc)

        // Take(range): the rows from its start to before its end, either counted from the last row.
        | MethodCall(m, null, [ source; RangeValue range ]) when m.Name = "Take" ->
            let first, last = range.Start.Value, range.End.Value
            let stages =
                match range.Start.IsFromEnd, range.End.IsFromEnd with
                | false, false -> [ LinqStage.Skip(uint32 first); LinqStage.Take(uint32 (max 0 (last - first))) ]
                | false, true -> [ LinqStage.Skip(uint32 first); LinqStage.SkipLast(uint32 last) ]
                | true, true -> [ LinqStage.TakeLast(uint32 first); LinqStage.SkipLast(uint32 last) ]
                | true, false -> [ LinqStage.TakeLastUntil(uint32 first, last) ]
            let keepsAll (stage: LinqStage) = match stage with LinqStage.Skip 0u | LinqStage.SkipLast 0u -> true | _ -> false
            flattenStages source ((stages |> List.filter (keepsAll >> not)) @ acc)

        | MethodCall(m, null, [ source; CleanLambda k; CleanLambda e; CleanLambda r ]) when m.Name = "GroupBy" ->
            flattenStages source (LinqStage.GroupByWithElementAndResult(k, e, r) :: acc)

        | MethodCall(m,
                     null,
                     [ source; StripQuotes(:? LambdaExpression as k); StripQuotes(:? LambdaExpression as r) ]) when
            m.Name = "GroupBy"
            ->
            flattenStages source (LinqStage.GroupByWithResult(k, r) :: acc)

        // Join, LeftJoin, RightJoin, FullJoin, GroupJoin (with optional result selector)
        | MethodCall(m,
                     _,
                     outer :: inner :: StripQuotes(:? LambdaExpression as outerKey) :: StripQuotes(:? LambdaExpression as innerKey) :: rest) when
            m.Name = "Join"
            || m.Name = "LeftJoin"
            || m.Name = "RightJoin"
            || m.Name = "FullJoin"
            || m.Name = "GroupJoin"
            ->
            let resSelOpt =
                match rest with
                | StripQuotes(:? LambdaExpression as resSel) :: _ -> Some resSel
                | _ when m.Name <> "GroupJoin" -> tryTupleJoinSelector m outerKey innerKey acc.Length
                | _ -> None

            let stage =
                if m.Name = "GroupJoin" then
                    LinqStage.GroupJoin(m, inner, outerKey, innerKey, resSelOpt)
                else
                    LinqStage.Join(m, inner, outerKey, innerKey, resSelOpt)

            flattenStages outer (stage :: acc)

        // JoinAsOf (time-series asof join with optional By partition, tolerance, and strategy)
        | MethodCall(m,
                     _,
                     outer :: inner :: StripQuotes(:? LambdaExpression as outerKey) :: StripQuotes(:? LambdaExpression as innerKey) :: rest) when
            m.Name = "JoinAsOf"
            ->
            let outerByOpt, innerByOpt, resSelOpt, tolExprOpt, stratExprOpt =
                match rest with
                | StripQuotes(:? LambdaExpression as ob) :: StripQuotes(:? LambdaExpression as ib) :: StripQuotes(:? LambdaExpression as rs) :: tail ->
                    let tol = tail |> List.tryItem 0
                    let strat = tail |> List.tryItem 1
                    Some ob, Some ib, Some rs, tol, strat
                | StripQuotes(:? LambdaExpression as ob) :: StripQuotes(:? LambdaExpression as ib) :: tail ->
                    let tol = tail |> List.tryItem 0
                    let strat = tail |> List.tryItem 1
                    Some ob, Some ib, None, tol, strat
                | StripQuotes(:? LambdaExpression as rs) :: tail ->
                    let tol = tail |> List.tryItem 0
                    let strat = tail |> List.tryItem 1
                    None, None, Some rs, tol, strat
                | tail ->
                    let tol = tail |> List.tryItem 0
                    let strat = tail |> List.tryItem 1
                    None, None, None, tol, strat

            let tolerance =
                match tolExprOpt with
                | Some expr -> extractTolerance (evaluateAsOfArgument expr)
                | None -> None

            let strat =
                match stratExprOpt with
                | Some expr ->
                    let objVal = evaluateAsOfArgument expr
                    extractStrategy objVal
                | None -> AsofStrategy.Backward

            let stage =
                LinqStage.JoinAsOf(
                    m,
                    inner,
                    outerKey,
                    innerKey,
                    outerByOpt,
                    innerByOpt,
                    resSelOpt,
                    tolerance,
                    strat
                )

            flattenStages outer (stage :: acc)

        | MethodCall(m, null, [ first; second ]) when m.Name = "Intersect" || m.Name = "Except" ->
            flattenStages first (LinqStage.SetOp(m, second, None, None) :: acc)

        | MethodCall(m, null, [ first; second; StripQuotes(:? LambdaExpression as keySel) ]) when
            m.Name = "IntersectBy" || m.Name = "ExceptBy"
            ->
            flattenStages first (LinqStage.SetOp(m, second, Some keySel, None) :: acc)

        | MethodCall(m,
                     null,
                     [ first; second; StripQuotes(:? LambdaExpression as k1); StripQuotes(:? LambdaExpression as k2) ]) when
            m.Name = "IntersectBy" || m.Name = "ExceptBy"
            ->
            flattenStages first (LinqStage.SetOp(m, second, Some k1, Some k2) :: acc)

        | MethodCall(m, null, [ first; second ]) when m.Name = "Concat" ->
            flattenStages first (LinqStage.Concat second :: acc)

        | MethodCall(m, null, [ first; second ]) when m.Name = "Union" ->
            flattenStages first (LinqStage.Union(second, None) :: acc)

        | MethodCall(m, null, [ first; second; StripQuotes(:? LambdaExpression as keySel) ]) when m.Name = "UnionBy" ->
            flattenStages first (LinqStage.Union(second, Some keySel) :: acc)

        // A SelectMany over an independent sequence the outer row filters or projects: a cross join and filters; with
        // DefaultIfEmpty and key equalities, a left join.
        | :? MethodCallExpression as mc when (FSharpAst.tryUnnestCorrelatedSelectMany mc).IsSome ->
            flattenStages (FSharpAst.tryUnnestCorrelatedSelectMany mc).Value acc
        | :? MethodCallExpression as mc when (FSharpAst.tryCorrelatedLeftJoin mc).IsSome ->
            flattenStages (FSharpAst.tryCorrelatedLeftJoin mc).Value acc

        // Any other query of its own that reads the outer row (paging, ordering, grouping, ...).
        | MethodCall(m, null, source :: StripQuotes(:? LambdaExpression as collection) :: rest) when
            m.Name = "SelectMany" && (tryLateral collection).IsSome
            ->
            let sequence, keepsUnmatched, unmatched = (tryLateral collection).Value
            let resSelOpt =
                match rest with
                | [ StripQuotes(:? LambdaExpression as r) ] -> Some r
                | _ -> None
            flattenStages source (LinqStage.Lateral(sequence, keepsUnmatched, unmatched, resSelOpt) :: acc)

        | MethodCall(m, null, source :: StripQuotes(:? LambdaExpression as colSel) :: rest) when
            m.Name = "SelectMany"
            ->
            let resSelOpt =
                match rest with
                | [ StripQuotes(:? LambdaExpression as r) ] -> Some r
                | _ -> None

            // The outer row itself: a lambda inside may name its own parameter alike (`from o in q from x in r.Select(o => ..)`).
            let containsParam = FSharpAst.referencesParameter colSel.Parameters.[0] colSel.Body

            // Those of a GroupJoin are a join.
            let isOverGroups =
                containsParam
                && isGroupingType (getSequenceElementType source.Type)
                && (match source with MethodCall(gm, _, _) -> gm.Name <> "GroupJoin" | _ -> true)

            if not isOverGroups && containsParam && (groupsUnderLets source).IsSome then
                // `let m = g.Max(..)` before the rows of the groups: what it names is written where it is read.
                let groups, group, row = (groupsUnderLets source).Value
                let elementType = ClrTypeHelper.TryGetEnumerableElementType colSel.ReturnType
                let collection = Expression.Lambda(typedefof<Func<_, _>>.MakeGenericType(group.Type, typedefof<seq<_>>.MakeGenericType elementType), inlineRows [ row ] colSel, group)
                let types, result =
                    match resSelOpt with
                    | Some r ->
                        [| group.Type; elementType; r.ReturnType |],
                        [ Expression.Quote(Expression.Lambda(inlineRows [ row; r.Parameters.[1] ] r, group, r.Parameters.[1])) :> Expression ]
                    | None -> [| group.Type; elementType |], []
                flattenStages (Expression.Call(typeof<System.Linq.Queryable>, "SelectMany", types, Array.ofList (groups :: Expression.Quote collection :: result))) acc
            elif isOverGroups then
                match source with
                | MethodCall(gm, null, [ rows; StripQuotes(:? LambdaExpression as key) ]) when gm.Name = "GroupBy" ->
                    flattenStages rows (rowsOfGroups rows key None colSel resSelOpt :: acc)
                | MethodCall(gm, null, [ rows; StripQuotes(:? LambdaExpression as key); StripQuotes(:? LambdaExpression as element) ]) when gm.Name = "GroupBy" && element.Parameters.Count = 1 ->
                    flattenStages rows (rowsOfGroups rows key (Some element) colSel resSelOpt :: acc)
                // Groups chosen by steps of their own.
                | _ ->
                    match groupingUnderSteps source with
                    | Some(rows, key, element) -> flattenStages source (rowsOfGroups rows key element colSel resSelOpt :: acc)
                    | None -> flattenStages source (LinqStage.Unsupported(e.ToString()) :: acc)
            else
                if isUnpivotPattern colSel then
                    flattenStages source (LinqStage.Unpivot(colSel, resSelOpt) :: acc)
                elif containsParam then
                    flattenStages source (LinqStage.Explode(colSel, resSelOpt) :: acc)
                else
                    flattenStages source (LinqStage.CrossJoin(colSel.Body, resSelOpt) :: acc)

        | MethodCall(m, null, [ source; second ]) when m.Name = "Zip" ->
            let types = m.GetGenericArguments()
            flattenStages source (LinqStage.Zip(second, Some(tupleOf types.[0] types.[1])) :: acc)

        | MethodCall(m, null, [ source; second; StripQuotes(:? LambdaExpression as resSel) ]) when m.Name = "Zip" ->
            flattenStages source (LinqStage.Zip(second, Some resSel) :: acc)

        | MethodCall(m, null, [ first; second; third ]) when m.Name = "Zip" ->
            // The pairs of the first two with the third.
            let types = m.GetGenericArguments()
            let pairs = tupleOf types.[0] types.[1]
            let pair, last = Expression.Parameter(pairs.ReturnType, "__pair"), Expression.Parameter(types.[2], "__third")
            let triple = typedefof<ValueTuple<_, _, _>>.MakeGenericType types
            let body = Expression.New(triple.GetConstructor types, Expression.Field(pair, "Item1"), Expression.Field(pair, "Item2"), last)
            flattenStages first (LinqStage.Zip(second, Some pairs) :: LinqStage.Zip(third, Some(Expression.Lambda(body, pair, last))) :: acc)

        | MethodCall(m, null, [ source; sizeExpr ]) when m.Name = "Chunk" ->
            match PartialEvaluator.tryEvaluate sizeExpr with
            | Some s ->
                let size = Convert.ToInt32 s

                if size <= 0 then
                    raise (ArgumentOutOfRangeException("size", "Chunk size must be positive."))

                flattenStages source (LinqStage.Chunk size :: acc)
            | None -> failwithf "Could not evaluate Chunk size argument: %A" sizeExpr

        | MethodCall(m, null, [ source; elemExpr ]) when m.Name = "Append" || m.Name = "Prepend" ->
            let stage = if m.Name = "Append" then LinqStage.Append elemExpr else LinqStage.Prepend elemExpr
            flattenStages source (stage :: acc)

        | MethodCall(m, null, [ source; defaultExpr ]) when m.Name = "DefaultIfEmpty" ->
            flattenStages source (LinqStage.DefaultIfEmpty(getSequenceElementType source.Type, Some defaultExpr) :: acc)

        | MethodCall(m, null, source :: CleanLambda keyLambda :: rest) when m.Name = "CountBy" && rest |> List.forall isNullValue ->
            // A grouping, and the count of each group beside its key.
            let element, key = keyLambda.Parameters.[0].Type, keyLambda.ReturnType
            let operators = if typeof<System.Linq.IQueryable>.IsAssignableFrom source.Type then typeof<System.Linq.Queryable> else typeof<System.Linq.Enumerable>
            let groups = Expression.Call(operators, "GroupBy", [| element; key |], source, keyLambda)
            let g = Expression.Parameter(typedefof<System.Linq.IGrouping<_, _>>.MakeGenericType(key, element), "__g")
            let pair = typedefof<System.Collections.Generic.KeyValuePair<_, _>>.MakeGenericType(key, typeof<int>)
            // LINQ takes no null key (ArgumentNullException): a value that can be null (text, a nullable value) is checked.
            // An object made in the query is never null; a missing entity (an outer join's) is a null key, as its members are.
            let groupKey = Expression.Property(g, "Key") :> Expression
            let checkedKey =
                if key = typeof<string> || not (isNull (Nullable.GetUnderlyingType key)) then
                    Expression.Call(typeof<NonNullKey>.GetMethod("Of").MakeGenericMethod key, groupKey) :> Expression
                else groupKey
            let body =
                Expression.New(
                    pair.GetConstructor [| key; typeof<int> |],
                    checkedKey,
                    Expression.Call(typeof<System.Linq.Enumerable>, "Count", [| element |], g))
            flattenStages (Expression.Call(operators, "Select", [| g.Type; pair |], groups, Expression.Lambda(body, g))) acc

        | MethodCall(m, null, source :: CleanLambda k :: CleanLambda seedFactory :: CleanLambda f :: rest) when m.Name = "AggregateBy" ->
            flattenStages source (LinqStage.AggregateBy(k, null, Some seedFactory, f, List.tryHead rest) :: acc)

        | MethodCall(m, null, source :: CleanLambda k :: seedExpr :: CleanLambda f :: rest) when m.Name = "AggregateBy" ->
            flattenStages source (LinqStage.AggregateBy(k, seedExpr, None, f, List.tryHead rest) :: acc)

        | _ -> endStages e acc

    /// Steps over the groups of a GroupBy with a selection that keeps the group among them (`let m = g.Max(..) where m > 3`):
    /// the same steps over the groups themselves, a group, and the row the selections make of it.
    /// Whether rows of type `t` hold a group of type `group`, also within the rows of an earlier `let` they hold.
    and private holdsGroup (group: Type) (t: Type) : bool =
        isTupleOrAnonType t && t.GetProperties() |> Array.exists (fun p -> p.PropertyType = group || holdsGroup group p.PropertyType)

    and private groupsUnderLets (rows: Expression) : (Expression * ParameterExpression * Expression) option =
        match rows with
        | MethodCall(m, null, _) when m.DeclaringType = typeof<System.Linq.Queryable> && isGroupingType (getSequenceElementType rows.Type) ->
            groupingUnderSteps rows |> Option.map (fun _ ->
                let group = Expression.Parameter(getSequenceElementType rows.Type, "__group")
                rows, group, group)
        | MethodCall(m, null, [ source; CleanLambda l ]) when m.DeclaringType = typeof<System.Linq.Queryable> && l.Parameters.Count = 1 ->
            groupsUnderLets source
            |> Option.bind (fun (groups, group, row) ->
                let body = inlineRows [ row ] l
                match m.Name with
                // A `let` beside the group: rows that still hold it (`new { g, m = g.Max(..) }`), not values of it (`g.First()`).
                | "Select" when holdsGroup group.Type body.Type -> Some(groups, group, body)
                | "Where" | "OrderBy" | "OrderByDescending" | "ThenBy" | "ThenByDescending" | "TakeWhile" | "SkipWhile" | "DistinctBy" ->
                    let types = m.GetGenericArguments()
                    types.[0] <- group.Type
                    Some(Expression.Call(m.GetGenericMethodDefinition().MakeGenericMethod types, groups, Expression.Quote(Expression.Lambda(body, group))), group, row)
                | _ -> None)
        | MethodCall(m, null, source :: arguments) when
            m.DeclaringType = typeof<System.Linq.Queryable>
            && (match m.Name with "Take" | "Skip" | "TakeLast" | "SkipLast" | "Reverse" -> true | _ -> false) ->
            groupsUnderLets source
            |> Option.map (fun (groups, group, row) -> Expression.Call(m.GetGenericMethodDefinition().MakeGenericMethod group.Type, groups :: arguments), group, row)
        | _ -> None

    /// The rows, the key and the element selector of the GroupBy that steps over its groups start from.
    and private groupingUnderSteps (groups: Expression) : (Expression * LambdaExpression * LambdaExpression option) option =
        match groups with
        | MethodCall(m, null, [ rows; CleanLambda key ]) when m.Name = "GroupBy" -> Some(rows, key, None)
        | MethodCall(m, null, [ rows; CleanLambda key; CleanLambda element ]) when m.Name = "GroupBy" && element.Parameters.Count = 1 -> Some(rows, key, Some element)
        | MethodCall(m, null, source :: _) when
            isGroupingType (getSequenceElementType source.Type)
            && (match m.Name with
                | "Where" | "OrderBy" | "OrderByDescending" | "ThenBy" | "ThenByDescending" | "Take" | "Skip" | "TakeLast" | "SkipLast" | "TakeWhile" | "SkipWhile" | "DistinctBy" | "Reverse" -> true
                | _ -> false) -> groupingUnderSteps source
        | _ -> None

    /// A SelectMany over the elements of each group. Its lambdas read the key as the key of a row, and aggregates of the
    /// group (`g.Where(x => x.Price == g.Max(y => y.Price))`) as columns; so do the result and the clauses after it
    /// (GroupStages.partitionSlice).
    and private rowsOfGroups (source: Expression) (key: LambdaExpression) (element: LambdaExpression option) (collection: LambdaExpression) (result: LambdaExpression option) : LinqStage =
        let values = ResizeArray<string * LambdaExpression>()
        let row = key.Parameters.[0].Type
        let group =
            match element with
            | Some _ -> Expression.Parameter(typedefof<System.Linq.IGrouping<_, _>>.MakeGenericType(key.ReturnType, row), "__group")
            | None -> collection.Parameters.[0]
        // A lambda over an element as one over its row.
        let ofRow (l: LambdaExpression) =
            match element with
            | Some element when l.Parameters.Count = 1 && l.Parameters.[0].Type = element.ReturnType ->
                readingRows element collection.Parameters.[0] group (inlineRows [ element.Body ] l)
                |> Option.map (fun body -> Expression.Lambda(body, element.Parameters.[0]))
            | None when l.Parameters.Count = 1 && l.Parameters.[0].Type = row -> Some l
            | _ -> None
        let overRow (l: LambdaExpression) =
            ofRow l |> Option.map (fun l -> Expression.Lambda(readingGroup values group (Some(inlineRows [ l.Parameters.[0] ] key)) l.Body, l.Parameters))
        let stages =
            operatorsOverGroup collection
            |> List.map (fun stage ->
                let written =
                    match stage with
                    | LinqStage.Filter l -> overRow l |> Option.map LinqStage.Filter
                    | LinqStage.Project l -> overRow l |> Option.map LinqStage.Project
                    | LinqStage.Sort(l, isDesc, nullsLast, breaksTies) -> overRow l |> Option.map (fun l -> LinqStage.Sort(l, isDesc, nullsLast, breaksTies))
                    | other -> Some other
                written |> Option.defaultValue (LinqStage.Unsupported(string stage)))
        let isSelected = stages |> List.exists (function LinqStage.Project _ -> true | _ -> false)
        // The elements, where no other selection follows them.
        let stages = match element with Some element when not isSelected -> stages @ [ LinqStage.Project element ] | _ -> stages
        LinqStage.GroupPartitionSlice(key, stages, result, element, { Values = List.ofSeq values; Group = group; Source = source })

    /// The operators a SelectMany applies to its group, `g => g.OrderBy(..).Take(3)`; Unsupported for a sequence that is not
    /// the group's elements, or an operator other than these.
    and private operatorsOverGroup (collection: LambdaExpression) : LinqStage list =
        let rec walk (e: Expression) (acc: LinqStage list) =
            match ExpressionPatterns.unwrap e with
            | :? ParameterExpression as p when obj.ReferenceEquals(p, collection.Parameters.[0]) -> fuseSortStages acc
            | MethodCall(m, null, [ source ]) when m.Name = "AsEnumerable" || m.Name = "AsQueryable" || m.Name = "ToList" || m.Name = "ToArray" -> walk source acc
            | MethodCall(m, null, [ source; argument ]) when
                (m.DeclaringType = typeof<System.Linq.Enumerable> || m.DeclaringType = typeof<System.Linq.Queryable>)
                && (match m.Name with
                    | "Where" | "Select" | "OrderBy" | "OrderByDescending" | "ThenBy" | "ThenByDescending" | "Take" | "Skip" | "TakeLast" | "SkipLast" -> true
                    | _ -> false) ->
                let alone = Expression.Call(m, Expression.Parameter(source.Type, "<>source"), argument)
                walk source (flattenStages alone [] @ acc)
            | other -> LinqStage.Unsupported(other.ToString()) :: acc
        walk collection.Body []

    /// Ends the stages at `e`. Only the query root may end them: a call producing a query that no case above
    /// matched (an overload with a comparer, an unknown operator, a user's IQueryable extension method) is an
    /// operator, and the whole query falls back rather than skip it and the stages beneath it.
    /// `AsQueryable` over a collection is a root.
    and private endStages (e: Expression) (acc: LinqStage list) : LinqStage list =
        match e with
        | MethodCall(m, _, _) when
            m.Name <> "AsQueryable"
            && (m.DeclaringType = typeof<System.Linq.Queryable> || typeof<System.Linq.IQueryable>.IsAssignableFrom e.Type)
            ->
            LinqStage.Unsupported(e.ToString()) :: acc
        | _ -> fuseSortStages acc
