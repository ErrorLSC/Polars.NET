namespace Kaminari.Samidare.IR

open System
open System.Collections.Generic
open System.Linq
open System.Linq.Expressions
open System.Reflection
open Kaminari.Samidare
open Kaminari.Sazanami.Marshalling

/// Keys that hold objects (`group x by new { customer, x.Date.Year }`): grouped by the single values they are made of, with
/// the key written as the object of these where the steps after the grouping read it.
module internal EntityKeys =

    [<Literal>]
    let private MaxParts = 16

    /// The values a key is made of, as the members of one object, and the key as made of such an object. None for a key that
    /// holds no object, or one that cannot be written from its members.
    let private tryFlatten (key: LambdaExpression) : (LambdaExpression * (Expression -> Expression)) option =
        let isValue (e: Expression) = ClrTypeHelper.IsScalarType e.Type
        match tryExtractMemberBindings (ExpressionPatterns.unwrap key.Body) with
        | Some(_ :: _ as members) when members |> List.exists (snd >> isValue >> not) ->
            let parts = List<Expression>()
            /// Adds the values `e` is made of, and tells how it is made of them again.
            let rec take (e: Expression) : (Expression -> Expression) option =
                if isValue e then
                    let place = parts.Count + 1
                    parts.Add e
                    Some(fun made -> Expression.Property(made, $"Part{place}"))
                else
                    match ExpressionPatterns.unwrap e with
                    | :? NewExpression as built when built.Arguments.Count > 0 ->
                        let arguments = built.Arguments |> Seq.map take |> List.ofSeq
                        if arguments |> List.forall Option.isSome then
                            Some(fun made -> built.Update(arguments |> List.map (fun argument -> argument.Value made)))
                        else
                            None
                    | :? MemberInitExpression as built when built.NewExpression.Arguments.Count = 0 && built.Bindings |> Seq.forall (fun b -> b :? MemberAssignment) ->
                        let values = built.Bindings |> Seq.map (fun b -> b.Member, take (b :?> MemberAssignment).Expression) |> List.ofSeq
                        if values |> List.forall (snd >> Option.isSome) then
                            Some(fun made -> Expression.MemberInit(built.NewExpression, values |> List.map (fun (m, value) -> Expression.Bind(m, value.Value made) :> MemberBinding)))
                        else
                            None
                    | :? MethodCallExpression as call when buildsTuple call ->
                        let arguments = call.Arguments |> Seq.map take |> List.ofSeq
                        if arguments |> List.forall Option.isSome then
                            Some(fun made -> call.Update(null, arguments |> List.map (fun argument -> argument.Value made)))
                        else
                            None
                    | :? ParameterExpression | :? MemberExpression when EntityPacking.isAnonymousType e.Type ->
                        let members = e.Type.GetConstructors().[0].GetParameters() |> Array.map (fun p -> e.Type.GetProperty p.Name)
                        take (Expression.New(e.Type.GetConstructors().[0], members |> Array.map (fun m -> Expression.Property(e, m) :> Expression), members |> Array.map (fun m -> m :> MemberInfo)))
                    | :? ParameterExpression | :? MemberExpression when isNull (ClrTypeHelper.TryGetEnumerableElementType e.Type) && not (isTupleOrAnonType e.Type) ->
                        PipelineStageParser.spelledEntity e |> Option.bind take
                    | _ -> None
            match take key.Body with
            | Some rebuild when parts.Count <= MaxParts ->
                let types = [| for i in 0 .. MaxParts - 1 -> if i < parts.Count then parts.[i].Type else typeof<bool> |]
                let row = typedefof<GroupRow<_, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _>>.MakeGenericType types
                let bindings = parts |> Seq.mapi (fun i part -> Expression.Bind(row.GetProperty($"Part{i + 1}", BindingFlags.Instance ||| BindingFlags.Public ||| BindingFlags.NonPublic), part) :> MemberBinding)
                Some(Expression.Lambda(Expression.MemberInit(Expression.New row, bindings), key.Parameters), rebuild)
            | _ -> None
        | _ -> None

    /// A key by the single values it is made of, for the partition of a window.
    let flat (key: LambdaExpression) : LambdaExpression = tryFlatten key |> Option.map fst |> Option.defaultValue key

    /// `body` with members read from objects built in place, after `replace` was asked for each expression.
    let private rewrite (replace: Expression -> Expression option) (body: Expression) : Expression =
        { new ExpressionVisitor() with
            override _.Visit node =
                if isNull node then null else
                match replace node with
                | Some replaced -> replaced
                | None -> base.Visit node
            override this.VisitMember node =
                let target = this.Visit node.Expression
                let isBuilt = match target with :? NewExpression | :? MemberInitExpression -> true | _ -> not (isNull target) && buildsTuple target
                match (if isBuilt then tryExtractMemberBindings target |> Option.bind (List.tryFind (fun (name, _) -> name = node.Member.Name)) else None) with
                | Some(_, value) -> value
                | None -> node.Update target }.Visit body

    /// The stages with the groupings by such keys written over their values, where what comes after the groups no longer holds
    /// them.
    let writeOut (stages: LinqStage list) : LinqStage list =
        let overKey (rebuild: Expression -> Expression) (keyType: Type) (l: LambdaExpression) =
            let key = Expression.Parameter(keyType, l.Parameters.[0].Name)
            let body = l.Body |> rewrite (fun e -> if obj.ReferenceEquals(e, l.Parameters.[0]) then Some(rebuild key) else None)
            Expression.Lambda(body, key, l.Parameters.[1])
        /// The steps over the groups and what reads them, up to the selection that drops them. None where the rows still hold a group.
        let overGroups (rebuild: Expression -> Expression) (keyType: Type) (element: Type) (key: LambdaExpression) (stages: LinqStage list) =
            let given = Expression.Parameter(typedefof<IGrouping<_, _>>.MakeGenericType(key.ReturnType, element), "__given")
            let group = Expression.Parameter(typedefof<IGrouping<_, _>>.MakeGenericType(keyType, element), "__group")
            let finish (body: Expression) =
                if GroupRows.holdsGroup given body then
                    None
                else
                    let body =
                        body
                        |> rewrite (fun e ->
                            match e with
                            | MemberAccess(target, m) when m.Name = "Key" && obj.ReferenceEquals(target, given) -> Some(rebuild (Expression.Property(group, "Key")))
                            | _ when obj.ReferenceEquals(e, given) -> Some group
                            | _ -> None)
                    Some(Expression.Lambda(body, group))
            // A method that takes a group of its own type has no such form.
            try StageContext.writeOverParts finish given stages with :? ArgumentException -> None
        let rec walk (stages: LinqStage list) =
            match stages with
            | [] -> []
            | stage :: rest ->
                let written =
                    let grouped (key: LambdaExpression) (element: Type) (stage: LambdaExpression -> LinqStage) =
                        tryFlatten key
                        |> Option.bind (fun (flat, rebuild) -> overGroups rebuild flat.ReturnType element key rest |> Option.map (fun rest -> stage flat :: walk rest))
                    match stage with
                    | LinqStage.GroupByKey key -> grouped key key.Parameters.[0].Type LinqStage.GroupByKey
                    | LinqStage.GroupByWithResult(key, element) when element.Parameters.Count = 1 ->
                        grouped key element.ReturnType (fun key -> LinqStage.GroupByWithResult(key, element))
                    | LinqStage.GroupByWithResult(key, result) ->
                        tryFlatten key |> Option.map (fun (flat, rebuild) -> LinqStage.GroupByWithResult(flat, overKey rebuild flat.ReturnType result) :: walk rest)
                    | LinqStage.GroupByWithElementAndResult(key, element, result) ->
                        tryFlatten key |> Option.map (fun (flat, rebuild) -> LinqStage.GroupByWithElementAndResult(flat, element, overKey rebuild flat.ReturnType result) :: walk rest)
                    | _ -> None
                written |> Option.defaultWith (fun () -> stage :: walk rest)
        walk stages
