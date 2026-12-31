namespace Kaminari.Samidare

open System.Linq
open System.Linq.Expressions
open System.Collections.Generic
open Kaminari.Samidare.IR
open Kaminari.Sazanami.Marshalling

/// LINQ's folds of the caller's (Aggregate, AggregateBy) as folds of lists, for a backend that leads a state through one (ScalarFunction.ListFold).
module internal Folds =

    let private isAggregate (call: MethodCallExpression) = call.Method.Name = "Aggregate" && call.Method.DeclaringType = typeof<Enumerable>

    /// Whether a sequence is read as it is gone through, and no list: a group, or what steps leave of one or of a list.
    let private isLazy (t: System.Type) =
        t.IsGenericType
        && (let t = t.GetGenericTypeDefinition()
            t = typedefof<IEnumerable<_>> || t = typedefof<IOrderedEnumerable<_>> || t = typedefof<IGrouping<_, _>>)

    /// The rows of a group a step reads some members of as lists of these alone, and the step over them. None: it reads a row whole, or too many members.
    let private membersOf (rows: Expression) (step: LambdaExpression) : (Expression * LambdaExpression) option =
        let item = step.Parameters.[1]
        let reads = ResizeArray<Expression>()
        let mutable isWhole = false
        let rec isOfItem (e: Expression) =
            match e with
            | :? MemberExpression as m when not (isNull m.Expression) -> isOfItem m.Expression
            | _ -> obj.ReferenceEquals(e, item)
        let placeOf (e: Expression) =
            match reads.FindIndex(fun known -> known.Type = e.Type && known.ToString() = e.ToString()) with
            | -1 ->
                reads.Add e
                reads.Count - 1
            | known -> known
        let write (read: Expression -> int -> Expression) =
            { new ExpressionVisitor() with
                override _.VisitMember node =
                    if ClrTypeHelper.IsScalarType node.Type && isOfItem node then read node (placeOf node) else base.VisitMember node
                override _.VisitParameter p =
                    if obj.ReferenceEquals(p, item) then isWhole <- true
                    p }.Visit step.Body
        write (fun node _ -> node) |> ignore
        // (Without dynamic code the step over other rows has a type where both kinds of rows are objects: the code of one is the other's.)
        let isDynamic = System.Runtime.CompilerServices.RuntimeFeature.IsDynamicCodeSupported
        if isWhole || reads.Count > HeldRow.MaxItems || not isDynamic && item.Type.IsValueType then None
        else
            if reads.Count = 0 then reads.Add(Expression.Constant true)
            let isAlone = isDynamic && reads.Count = 1
            let row = if isAlone then reads.[0] else HeldRow.make false (List.ofSeq reads)
            let given = Expression.Parameter(row.Type, "__item")
            let body = write (fun node place -> if isAlone then given :> Expression else HeldRow.read given place node.Type)
            Some(Expression.Call(typeof<Enumerable>, "Select", [| item.Type; row.Type |], rows, Expression.Lambda(row, item)), Expression.Lambda(body, step.Parameters.[0], given))

    let private lambdaOf (e: Expression) =
        match e with
        | :? LambdaExpression as l -> Some l
        | :? UnaryExpression as u when u.NodeType = ExpressionType.Quote -> Some(u.Operand :?> LambdaExpression)
        | _ -> None

    /// `rows.AggregateBy(key, seed, f)` as the fold of each group of the rows, beside its key.
    let private byKey (source: Expression) (key: LambdaExpression) (seed: Expression) (step: LambdaExpression) (pair: System.Type) : Expression =
        let row, keyType, state = key.Parameters.[0].Type, key.ReturnType, step.ReturnType
        let g = Expression.Parameter(typedefof<IGrouping<_, _>>.MakeGenericType(keyType, row), "__g")
        let groupKey = Expression.Property(g, "Key") :> Expression
        // LINQ takes no null key.
        let checkedKey =
            if keyType = typeof<string> || not (isNull (System.Nullable.GetUnderlyingType keyType)) then
                Expression.Call(typeof<NonNullKey>.GetMethod("Of").MakeGenericMethod keyType, groupKey) :> Expression
            else groupKey
        let first = match lambdaOf seed with Some l -> RowExpressions.inlineRows [ groupKey ] l | None -> seed
        let folded = Expression.Call(typeof<Enumerable>, "Aggregate", [| row; state |], g, first, step)
        let body = Expression.New(pair.GetConstructor [| keyType; state |], checkedKey, folded)
        Expression.Call(typeof<Queryable>, "Select", [| g.Type; pair |], Expression.Call(typeof<Queryable>, "GroupBy", [| row; keyType |], source, key), Expression.Lambda(body, g))

    /// `rows.Aggregate(..)`, the end of a query, as a query of one row, the fold of the one group all rows are; none where there are no rows.
    let ofAllRows (call: MethodCallExpression) : Expression =
        let types = call.Method.GetGenericArguments()
        let g = Expression.Parameter(typedefof<IGrouping<_, _>>.MakeGenericType(typeof<string>, types.[0]), "__g")
        let given = [| for a in Seq.skip 1 call.Arguments -> match lambdaOf a with Some l -> l :> Expression | None -> a |]
        let folded = Expression.Call(typeof<Enumerable>, "Aggregate", types, Array.append [| g :> Expression |] given)
        let key = Expression.Lambda(Expression.Constant "", Expression.Parameter(types.[0], "__row")) // (a text: groups by an object have code, whatever the rows are)
        Expression.Call(typeof<Queryable>, "Select", [| g.Type; call.Type |], Expression.Call(typeof<Queryable>, "GroupBy", [| types.[0]; typeof<string> |], call.Arguments.[0], key), Expression.Lambda(folded, g))

    /// What `rows.Aggregate(..)` gives where there are no rows: what it begins with, and what is made of that. None: it begins with the first row.
    let ofNoRows (call: MethodCallExpression) : obj option =
        match List.ofSeq call.Arguments with
        | [ _; seed; _ ] -> Some(PartialEvaluator.evaluateSubtree seed)
        | [ _; seed; _; result ] ->
            match lambdaOf result with
            | Some made -> Some(PartialEvaluator.evaluateSubtree (RowExpressions.inlineRows [ seed ] made))
            | None -> Some(PartialEvaluator.evaluateSubtree (Expression.Invoke(result, seed)))
        | _ -> None

    /// The query with each AggregateBy as a grouping, and each sequence of a group's rows that is folded as a list of what the fold reads of them.
    let rewrite (expr: Expression) : Expression =
        { new ExpressionVisitor() with
            override _.VisitMethodCall call =
                match base.VisitMethodCall call with
                | :? MethodCallExpression as call when isAggregate call ->
                    let source = ExpressionPatterns.unwrap call.Arguments.[0]
                    if not (isLazy source.Type) || (ExpressionPatterns.freeParameters source).IsEmpty then call
                    else
                        let at = if call.Arguments.Count = 2 then 1 else 2
                        let item = call.Method.GetGenericArguments().[0]
                        let rows, step =
                            match lambdaOf call.Arguments.[at] with
                            // (Without a first state the items are states, whole.)
                            | Some step when at = 2 && not (ClrTypeHelper.IsScalarType item) -> membersOf source step |> Option.defaultValue (source, step) |> fun (rows, step) -> rows, step :> Expression
                            | _ -> source, call.Arguments.[at]
                        let row = ClrTypeHelper.TryGetEnumerableElementType rows.Type
                        let list = Expression.Call(typeof<Enumerable>, "ToArray", [| row |], rows) :> Expression
                        let types = call.Method.GetGenericArguments()
                        types.[0] <- row
                        Expression.Call(typeof<Enumerable>, "Aggregate", types, call.Arguments |> Seq.mapi (fun i given -> if i = 0 then list elif i = at then step else given) |> Array.ofSeq)
                | :? MethodCallExpression as call when call.Method.Name = "AggregateBy" && call.Method.DeclaringType = typeof<Queryable> ->
                    match List.ofSeq call.Arguments with
                    | [ source; key; seed; step; comparer ] when (match PartialEvaluator.tryEvaluate comparer with Some null -> true | _ -> false) ->
                        match lambdaOf key, lambdaOf step with
                        // (Written anew: the fold in it is one of a group.)
                        | Some key, Some step -> base.Visit(byKey source key seed step (call.Method.ReturnType.GetGenericArguments().[0]))
                        | _ -> call
                    | _ -> call
                | other -> other }.Visit expr
