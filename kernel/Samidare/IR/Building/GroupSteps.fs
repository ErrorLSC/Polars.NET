namespace Kaminari.Samidare.IR

open System
open System.Linq
open System.Linq.Expressions
open Kaminari.Samidare
open Kaminari.Samidare.ExpressionPatterns
open Kaminari.Sazanami.Marshalling

/// Queries whose elements are groups, or hold them. The engine has no column for a group, so the plan ends with the rows of
/// the groups and the materialization groups them. Steps that choose groups (`groups.OrderByDescending(g => g.Count())
/// .Take(3)`) run in the engine where they translate (GroupRows), and the plan gives the rows of the groups chosen; the
/// other steps after the grouping run over the groups with LINQ-to-Objects. The rows of these groups are fetched for the
/// result in any case, so the client evaluation policy lets these steps run, except a Where whose condition does not translate (the policy is there to
/// refuse it) and a query of another table for each group.
module internal GroupSteps =

    let private isQueryable (call: MethodCallExpression) = call.Method.DeclaringType = typeof<Queryable> && call.Arguments.Count > 0

    let private makesGroups (call: MethodCallExpression) =
        (call.Method.Name = "GroupBy" || call.Method.Name = "GroupJoin") && isGroupingType (ClrTypeHelper.TryGetEnumerableElementType call.Type)

    /// Whether a type holds groups: a group, or a row or an object with a member that is one.
    let rec private holdsGroupingType (t: Type) =
        isGroupingType t
        || (t.IsArray && holdsGroupingType (t.GetElementType()))
        || (t.IsGenericType && t.GetGenericArguments() |> Array.exists holdsGroupingType)
        || (not t.IsGenericType && not (ClrTypeHelper.IsScalarType t) && t.GetProperties() |> Array.exists (fun p -> isGroupingType p.PropertyType))

    /// Whether a row holds a sequence that is read as it is enumerated (`ks` of `join k in keys on .. into ks`), which no
    /// column of the rows does.
    let rec private holdsSequence (row: Type) =
        isTupleOrAnonType row
        && row.GetGenericArguments() |> Array.exists (fun t -> t.IsGenericType && (t.GetGenericTypeDefinition() = typedefof<seq<_>> || isGroupingType t) || holdsSequence t)

    /// A GroupBy over rows that hold such a sequence, over rows of what its key and its elements read of them instead: the
    /// rows of a result that holds groups are grouped on the client. As it is where they read the sequence, or whole rows.
    let private overReadParts (call: MethodCallExpression) : Expression =
        match List.ofSeq call.Arguments with
        | [ source; CleanLambda key; CleanLambda element ] when call.Method.Name = "GroupBy" && element.Parameters.Count = 1 && holdsSequence key.Parameters.[0].Type ->
            let row = Expression.Parameter(key.Parameters.[0].Type, "__row")
            let parts = ResizeArray<Expression>()
            let mutable isRead = true
            /// The value of the row that `e`, a member of it at some depth, is or is read of.
            let rec partOf (e: Expression) : Expression option =
                match e with
                | :? ParameterExpression as p when obj.ReferenceEquals(p, row) -> Some e
                | MemberAccess(target, _) when not (isNull target) ->
                    partOf target |> Option.map (fun part -> if obj.ReferenceEquals(part, target) && isTupleOrAnonType part.Type then e else part)
                | _ -> None
            let over (replace: Expression -> Expression) (l: LambdaExpression) =
                { new ExpressionVisitor() with
                    override _.Visit node =
                        match (if isNull node then None else partOf node) with
                        | Some part when obj.ReferenceEquals(part, node) -> replace node
                        | _ -> base.Visit node }.Visit(inlineRows [ row ] l)
            let placeOf (part: Expression) = parts.FindIndex(fun known -> ExpressionEqualityComparer.Instance.Equals(known, part))
            let collect (part: Expression) =
                if holdsSequence part.Type || (part.Type.IsGenericType && part.Type.GetGenericTypeDefinition() = typedefof<seq<_>>) then isRead <- false
                elif placeOf part < 0 then parts.Add part
                part
            for l in [ key; element ] do over collect l |> ignore
            if isRead && parts.Count > 0 && parts.Count <= 7 then
                let types = parts |> Seq.map _.Type |> Array.ofSeq
                let made = Type.GetType($"System.ValueTuple`{types.Length}").MakeGenericType types
                let rows = Expression.Call(typeof<Queryable>, "Select", [| row.Type; made |], source, Expression.Quote(Expression.Lambda(Expression.New(made.GetConstructor types, parts), row)))
                let p = Expression.Parameter(made, "__parts")
                let ofParts (l: LambdaExpression) = Expression.Quote(Expression.Lambda(over (fun part -> Expression.Field(p, $"Item{placeOf part + 1}")) l, p)) :> Expression
                Expression.Call(typeof<Queryable>, "GroupBy", [| made; key.ReturnType; element.ReturnType |], rows, ofParts key, ofParts element)
            else
                call
        | _ -> call

    /// The groupings on the way to the source of a query.
    let rec private overReadPartsWithin (e: Expression) : Expression =
        match e with
        | :? MethodCallExpression as call when isQueryable call ->
            if call.Method.Name = "GroupBy" then
                overReadParts call
            else
                match overReadPartsWithin call.Arguments.[0] with
                | source when obj.ReferenceEquals(source, call.Arguments.[0]) -> e
                | source -> call.Update(null, Seq.append [ source ] (Seq.skip 1 call.Arguments))
        | _ -> e

    /// A query with steps over groups, its selections that keep the group (`let n = g.Count()`, `.Select(g => new { g, N =
    /// g.Count() })`) moved behind the steps after them, each step written over the group itself: the steps can then run in
    /// the engine, and the selection over the groups they leave. Any other query as it is. Also whether the rows of the result
    /// hold groups, or sequences of their elements that are evaluated as they are read.
    let selectLast (query: Expression) : Expression * bool =
        let rec hasGroups (e: Expression) =
            match e with
            | :? MethodCallExpression as call when isQueryable call -> call.Method.Name = "GroupBy" || call.Method.Name = "GroupJoin" || hasGroups call.Arguments.[0]
            | _ -> false
        if not (hasGroups query) then
            query, false
        else
            let mutable moved = false
            let mutable sliced = false
            let select (groups: Expression) (group: ParameterExpression) (element: Expression) =
                if obj.ReferenceEquals(element, group) then groups
                else Expression.Call(typeof<Queryable>, "Select", [| group.Type; element.Type |], groups, Expression.Quote(Expression.Lambda(element, group))) :> Expression
            let grouped (groups: Expression) =
                let group = Expression.Parameter(ClrTypeHelper.TryGetEnumerableElementType groups.Type, "__group")
                groups, Some(groups, group, group :> Expression)
            /// The query, and where its rows are made of one group each: the groups, a group, and the row made of it.
            let rec rebuild (e: Expression) : Expression * (Expression * ParameterExpression * Expression) option =
                match e with
                | :? MethodCallExpression as call when isQueryable call ->
                    let source, openGroups = rebuild call.Arguments.[0]
                    let withSource (source: Expression) =
                        if obj.ReferenceEquals(source, call.Arguments.[0]) then call :> Expression
                        else call.Update(null, Seq.append [ source ] (Seq.skip 1 call.Arguments))
                    match openGroups, List.ofSeq (Seq.skip 1 call.Arguments) with
                    | _ when makesGroups call -> grouped (withSource source)
                    // A result selector that keeps the rows of the group (`(k, g) => new { k, g }`).
                    | _, (CleanLambda key as keyArgument) :: rest when
                        call.Method.Name = "GroupBy"
                        && (match List.tryLast rest with Some(CleanLambda result) -> result.Parameters.Count = 2 | _ -> false) ->
                        let elementArguments, resultArgument = List.take (rest.Length - 1) rest, List.last rest
                        match elementArguments, resultArgument with
                        | ([] | [ CleanLambda _ ]), CleanLambda result ->
                            let rowType = key.Parameters.[0].Type
                            let types = [| rowType; key.ReturnType; match elementArguments with [ CleanLambda element ] -> element.ReturnType | _ -> () |]
                            let groups = Expression.Call(typeof<Queryable>, "GroupBy", types, Array.ofList (source :: keyArgument :: elementArguments))
                            let _, openGroups = grouped groups
                            let _, group, _ = openGroups.Value
                            let row = inlineRows [ Expression.Property(group, "Key"); group ] result
                            if GroupRows.holdsGroup group row then
                                moved <- true
                                sliced <- true
                                select groups group row, Some(groups :> Expression, group, row)
                            else
                                withSource source, None
                        | _ -> withSource source, None
                    | Some(groups, group, row), arguments ->
                        let isRow = not (obj.ReferenceEquals(row, group))
                        /// The operator over the groups.
                        let over (arguments: Expression list) =
                            if isRow then moved <- true
                            let types = call.Method.GetGenericArguments()
                            types.[0] <- group.Type
                            let groups = Expression.Call(call.Method.GetGenericMethodDefinition().MakeGenericMethod types, groups :: arguments) :> Expression
                            select groups group row, Some(groups, group, row)
                        match call.Method.Name, arguments with
                        | "Select", [ CleanLambda l ] when l.Parameters.Count = 1 ->
                            let made = inlineRows [ row ] l
                            if GroupRows.holdsGroup group made then select groups group made, Some(groups, group, made)
                            else select groups group made, None
                        | ("Where" | "TakeWhile" | "SkipWhile" | "OrderBy" | "OrderByDescending" | "ThenBy" | "ThenByDescending" | "DistinctBy" as name), [ CleanLambda l ] ->
                            if name <> "Where" && not (name.StartsWith "OrderBy") && not (name.StartsWith "ThenBy") then sliced <- true
                            if l.Parameters.Count = 2 then sliced <- true
                            over [ Expression.Quote(Expression.Lambda(inlineRows (row :: [ for p in Seq.skip 1 l.Parameters -> p ]) l, Seq.append [ group ] (Seq.skip 1 l.Parameters))) ]
                        | ("Take" | "Skip" | "TakeLast" | "SkipLast" | "Reverse"), _ ->
                            sliced <- true
                            over arguments
                        | _ -> withSource source, None
                    | None, _ -> withSource source, None
                | _ -> e, None
            let rewritten, openGroups = rebuild query
            let holdsGroups = openGroups.IsSome || holdsGroupingType (ClrTypeHelper.TryGetEnumerableElementType query.Type |> Option.ofObj |> Option.defaultValue query.Type)
            // Conditions and orders over a `let` are folded into the grouping as they are (GroupStages.slurp).
            let written = if moved && (sliced || holdsGroups) then rewritten else query
            (if holdsGroups then overReadPartsWithin written else written), holdsGroups

    /// A query whose elements hold rows of a group no ToList lists (`groups.Select(g => new { g.Key, Ids = g.Select(x => x.Id) })`,
    /// `GroupBy(key, (k, rows) => new { k, rows })`), with these listed: its elements then hold no group. None where they
    /// hold no such sequence.
    let rec tryListRows (query: Expression) : Expression option =
        match query with
        | :? MethodCallExpression as call when isQueryable call ->
            let arguments = List.ofSeq call.Arguments
            let ofLast (selector: LambdaExpression) =
                RowStages.tryListSequences selector
                |> Option.map (fun listed ->
                    let made = Expression.Lambda(selector.Type, listed.Body, listed.Parameters)
                    Expression.Call(call.Method, List.updateAt (arguments.Length - 1) (Expression.Quote made :> Expression) arguments) :> Expression)
            match call.Method.Name, List.tail arguments with
            | "Select", [ CleanLambda selector ] when selector.Parameters.Count = 1 && holdsGroupingType selector.Parameters.[0].Type -> ofLast selector
            | "GroupBy", CleanLambda _ :: rest when not rest.IsEmpty ->
                match List.last rest with
                | CleanLambda selector when selector.Parameters.Count = 2 -> ofLast selector
                | _ -> None
            | ("Where" | "OrderBy" | "OrderByDescending" | "ThenBy" | "ThenByDescending" | "Take" | "Skip" | "TakeLast" | "SkipLast" | "Reverse"), rest ->
                tryListRows arguments.Head |> Option.map (fun source -> Expression.Call(call.Method, source :: rest) :> Expression)
            | _ -> None
        | _ -> None

    /// The stages up to the last one that makes groups, with it, and the steps over its groups. None when no stage makes
    /// the groups.
    let split (stages: LinqStage list) : (LinqStage list * LinqStage list) option =
        // A SelectMany over groups chosen by steps of their own comes after these steps.
        let isOverSteps (i: int) =
            match List.take i stages |> List.rev |> List.skipWhile GroupRows.isStep with
            | (LinqStage.GroupByKey _ | LinqStage.GroupByWithResult _) :: _ -> true
            | _ -> false
        let makesGroups =
            function
            | LinqStage.GroupByKey _
            | LinqStage.GroupPartitionSlice _
            | LinqStage.GroupJoin(_, _, _, _, None) -> true
            | LinqStage.GroupByWithResult(_, element) -> element.Parameters.Count < 2
            | _ -> false
        let last = stages |> List.indexed |> List.tryFindBack (fun (i, stage) -> makesGroups stage && not ((match stage with LinqStage.GroupPartitionSlice _ -> true | _ -> false) && isOverSteps i))
        match last with
        | None -> None
        | Some(i, stage) ->
            match stage with
            // `groups.SelectMany(g => ..)`: a step over the groups of the GroupBy it was parsed with.
            | LinqStage.GroupPartitionSlice(key, _, _, _, _) -> Some(List.take i stages @ [ LinqStage.GroupByKey key ], List.skip i stages)
            | _ -> Some(List.splitAt (i + 1) stages)

    /// Why a step cannot run over the groups on the client, or None when all can. `translates` tells whether stages
    /// compile to a native plan; `grouped` are the stages that make the groups.
    let tryRefuse (translates: LinqStage list -> bool) (grouped: LinqStage list) (steps: LinqStage list) : string option =
        // `lets` are the projections so far (`let n = g.Count()`); None once a step of another kind made other elements.
        let rec walk (lets: LinqStage list option) (steps: LinqStage list) =
            let condition (predicate: LambdaExpression) (rest: LinqStage list) =
                match lets with
                | Some lets when translates (grouped @ lets @ [ LinqStage.Project predicate ]) -> walk (Some lets) rest
                | Some _ -> Some $"The condition {predicate} over a group is not translated."
                | None -> Some $"The condition {predicate} is over a row that holds a group. Filter the groups before they are joined."
            match steps with
            | [] -> None
            | LinqStage.Filter predicate :: rest -> condition predicate rest
            | LinqStage.Positional("Where", predicate) :: rest ->
                // Any position does: whether the rest translates is the question.
                let position = predicate.Parameters.[1]
                let body =
                    { new ExpressionVisitor() with
                        override _.VisitParameter node =
                            if obj.ReferenceEquals(node, position) then Expression.Constant 0 :> Expression else node :> Expression }.Visit predicate.Body
                condition (Expression.Lambda(body, predicate.Parameters.[0])) rest
            | (LinqStage.Project _ as projection) :: rest -> walk (lets |> Option.map (fun lets -> lets @ [ projection ])) rest
            | (LinqStage.Sort _ | LinqStage.SortDefault _ | LinqStage.TakeWhile _ | LinqStage.SkipWhile _ | LinqStage.Take _ | LinqStage.Skip _
              | LinqStage.TakeLast _ | LinqStage.SkipLast _ | LinqStage.TakeLastUntil _ | LinqStage.CountFromRow _ | LinqStage.Distinct
              | LinqStage.DistinctBy _ | LinqStage.Reverse | LinqStage.Concat _ | LinqStage.Append _ | LinqStage.Prepend _ | LinqStage.Union _
              | LinqStage.SetOp _ | LinqStage.Shuffle | LinqStage.DefaultIfEmpty _ | LinqStage.Positional(("TakeWhile" | "SkipWhile"), _)) :: rest ->
                walk lets rest
            | _ :: rest -> walk None rest
        walk (Some []) steps

    /// Whether `e` reads a table: a query, or a value a query gives.
    let private isQuery (e: Expression) =
        match e with
        | null -> false
        | :? MethodCallExpression as call -> call.Method.DeclaringType = typeof<Queryable> || typeof<IQueryable>.IsAssignableFrom e.Type
        | _ -> typeof<IQueryable>.IsAssignableFrom e.Type

    /// A query inside a lambda of the steps over the groups that reads the group (`groups.Where(g => orders.Any(o => o.Id ==
    /// g.Key))`): on the client it would run once for each group. The same over the elements of Chunk and AggregateBy.
    let tryFindQueryPerGroup (query: Expression) : Expression option =
        let mutable found = None
        let visitor =
            { new ExpressionVisitor() with
                override _.Visit node =
                    if found.IsSome then
                        node
                    elif isQuery node && not (ExpressionPatterns.freeParameters node).IsEmpty then
                        found <- Some node
                        node
                    else
                        base.Visit node }
        let rec walk (e: Expression) =
            match e with
            | :? MethodCallExpression as call when isNull call.Object && call.Arguments.Count > 0 && typeof<IQueryable>.IsAssignableFrom call.Type ->
                if not (makesGroups call || call.Method.Name = "Chunk" || call.Method.Name = "AggregateBy") then
                    for argument in Seq.skip 1 call.Arguments do visitor.Visit argument |> ignore
                    if found.IsNone then walk call.Arguments.[0]
            | _ -> ()
        walk query
        found
