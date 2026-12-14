namespace Kaminari.Samidare.IR

open System
open System.Linq
open System.Linq.Expressions
open Kaminari.Samidare
open Kaminari.Sazanami.Marshalling

/// Queries whose elements are groups. The engine has no column for a group, so the plan ends at the stage that makes the
/// groups, the materialization groups its rows, and the steps after it (`groups.OrderBy(g => g.Key).Take(3)`) run over
/// those groups with LINQ-to-Objects. Every row of every group is fetched for the result in any case, so the client
/// evaluation policy lets these steps run, except a Where whose condition does not translate (the policy is there to
/// refuse it) and a query of another table for each group.
module internal GroupSteps =

    /// The stages up to the last one that makes groups, with it, and the steps over its groups. None when no stage makes
    /// the groups.
    let split (stages: LinqStage list) : (LinqStage list * LinqStage list) option =
        let makesGroups =
            function
            | LinqStage.GroupByKey _
            | LinqStage.GroupPartitionSlice _
            | LinqStage.GroupJoin(_, _, _, _, None) -> true
            | LinqStage.GroupByWithResult(_, element) -> element.Parameters.Count < 2
            | _ -> false
        match List.tryFindIndexBack makesGroups stages with
        | None -> None
        | Some i ->
            match stages.[i] with
            // `groups.SelectMany(g => ..)`: a step over the groups of the GroupBy it was parsed with.
            | LinqStage.GroupPartitionSlice(key, _, _) -> Some(List.take i stages @ [ LinqStage.GroupByKey key ], List.skip i stages)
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
    /// g.Key))`): on the client it would run once for each group.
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
                let makesGroups = (call.Method.Name = "GroupBy" || call.Method.Name = "GroupJoin") && isGroupingType (ClrTypeHelper.TryGetEnumerableElementType call.Type)
                if not makesGroups then
                    for argument in Seq.skip 1 call.Arguments do visitor.Visit argument |> ignore
                    if found.IsNone then walk call.Arguments.[0]
            | _ -> ()
        walk query
        found
