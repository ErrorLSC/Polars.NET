namespace Kaminari.Samidare

open System
open System.Collections
open System.Linq
open System.Linq.Expressions
open Microsoft.FSharp.Reflection
open Kaminari.Sazanami.Marshalling
open Kaminari.Samidare.IR

/// The element of a zip's or a cross join's operand that may be a missing entity (`lines.Select(r => r.Line)`, where a
/// row has none) is held whole: a sequence of one-element tuples, its entity one struct column whose null is the missing
/// element. Read as the entity's columns, a missing one and one whose members are all null would be the same row, and the
/// operand's plan, compiled apart, cannot tell the steps after it which it was.
module internal HeldElements =

    /// A class or record whose members are columns: neither a value of its own, a collection, a tuple nor an F# union.
    let private isEntity (t: Type) =
        not (isNull t)
        && not t.IsValueType
        && not (ClrTypeHelper.IsScalarType t)
        && not (typeof<IEnumerable>.IsAssignableFrom t)
        && not (isTupleOrAnonType t)
        && not (FSharpType.IsUnion(t, true))

    let private holderOf (t: Type) = typedefof<ValueTuple<_>>.MakeGenericType [| t |]

    /// Whether `e` is a parameter that holds an element whole (a one-element tuple, as this pass makes them): a selector
    /// reading its item builds a row of its own, it does not keep the sides as they are.
    let isHolderType (t: Type) = t.IsGenericType && t.GetGenericTypeDefinition() = typedefof<ValueTuple<_>>

    let isHolder (e: Expression) =
        match e with
        | :? ParameterExpression as p -> isHolderType p.Type
        | _ -> false

    /// `ValueTuple.Create(value)`.
    let private held (value: Expression) : Expression =
        let holder = holderOf value.Type
        Expression.New(holder.GetConstructor [| value.Type |], value)

    let private heldResult (selector: LambdaExpression) : LambdaExpression = Expression.Lambda(held selector.Body, selector.Parameters)

    let private unquote (e: Expression) =
        match e with
        | :? UnaryExpression as u when u.NodeType = ExpressionType.Quote -> u.Operand :?> LambdaExpression |> Some
        | :? LambdaExpression as l -> Some l
        | _ -> None

    let private requote (original: Expression) (lambda: LambdaExpression) : Expression =
        if original.NodeType = ExpressionType.Quote then Expression.Quote lambda else lambda

    /// The operand's elements held: its last selector (a Select's, a join's, a SelectMany's or a zip's result) makes the
    /// holder, so the entity is packed where its rows say whether it is there; another operand gets a Select of its own.
    let private holdSequence (sequence: Expression) (element: Type) : Expression =
        let holder = holderOf element
        let rebuilt =
            match sequence with
            | :? MethodCallExpression as call when
                isNull call.Object
                && call.Method.IsGenericMethod
                && (call.Method.DeclaringType = typeof<Queryable> || call.Method.DeclaringType = typeof<Enumerable>)
                && call.Arguments.Count >= 2
                && (match call.Method.Name with "Select" | "Join" | "LeftJoin" | "RightJoin" | "FullJoin" | "SelectMany" | "Zip" -> true | _ -> false)
                ->
                let last = call.Arguments.[call.Arguments.Count - 1]
                let types = call.Method.GetGenericArguments()
                match unquote last with
                | Some selector when selector.ReturnType = element && types.[types.Length - 1] = element ->
                    let types = Array.append types.[.. types.Length - 2] [| holder |]
                    let definition = call.Method.GetGenericMethodDefinition().MakeGenericMethod types
                    let arguments = Seq.append (Seq.take (call.Arguments.Count - 1) call.Arguments) [ requote last (heldResult selector) ]
                    Some(Expression.Call(definition, arguments) :> Expression)
                | _ -> None
            | _ -> None
        rebuilt
        |> Option.defaultWith (fun () ->
            let item = Expression.Parameter(element, "element")
            let select =
                if typeof<IQueryable>.IsAssignableFrom sequence.Type then
                    let m = typeof<Queryable>.GetMethods() |> Array.find (fun m -> m.Name = "Select" && (m.GetParameters().[1].ParameterType.GetGenericArguments().[0].GetGenericArguments().Length = 2))
                    Expression.Call(m.MakeGenericMethod [| element; holder |], sequence, Expression.Quote(Expression.Lambda(held item, item)))
                else
                    let m = typeof<Enumerable>.GetMethods() |> Array.find (fun m -> m.Name = "Select" && m.GetParameters().[1].ParameterType.GetGenericArguments().Length = 2)
                    Expression.Call(m.MakeGenericMethod [| element; holder |], sequence, Expression.Lambda(held item, item))
            select :> Expression)

    /// `selector` reading `Item1` of a holder where it read a parameter that is now held.
    let private reading (selector: LambdaExpression) (heldParameters: bool list) : LambdaExpression =
        let replaced =
            List.zip (List.ofSeq selector.Parameters) heldParameters
            |> List.map (fun (p, isHeld) ->
                if isHeld then
                    let holder = Expression.Parameter(holderOf p.Type, p.Name)
                    p, holder, Some(Expression.Field(holder, "Item1") :> Expression)
                else p, p, None)
        let substitutions = replaced |> List.choose (fun (p, _, item) -> item |> Option.map (fun item -> p, item))
        let body =
            { new ExpressionVisitor() with
                override _.VisitParameter p =
                    match substitutions |> List.tryFind (fun (q, _) -> obj.ReferenceEquals(p, q)) with
                    | Some(_, item) -> item
                    | None -> p :> Expression }.Visit selector.Body
        Expression.Lambda(body, replaced |> List.map (fun (_, holder, _) -> holder))

    /// The selector that makes the elements after `stage`: a selection's, or the result of a join, a zip or a lateral.
    let private madeBy (stage: LinqStage) : LambdaExpression option =
        match stage with
        | LinqStage.Project l | LinqStage.Join(_, _, _, _, Some l) | LinqStage.CrossJoin(_, Some l) | LinqStage.Zip(_, Some l)
        | LinqStage.Lateral(_, _, _, Some l) -> Some l
        | _ -> None

    /// `stage` with its result held (madeBy is Some).
    let private holdingResult (stage: LinqStage) : LinqStage =
        match stage with
        | LinqStage.Project l -> LinqStage.Project(heldResult l)
        | LinqStage.Join(m, inner, outerKey, innerKey, Some l) -> LinqStage.Join(m, inner, outerKey, innerKey, Some(heldResult l))
        | LinqStage.CrossJoin(second, Some l) -> LinqStage.CrossJoin(second, Some(heldResult l))
        | LinqStage.Zip(second, Some l) -> LinqStage.Zip(second, Some(heldResult l))
        | LinqStage.Lateral(sequence, keeps, unmatched, Some l) -> LinqStage.Lateral(sequence, keeps, unmatched, Some(heldResult l))
        | _ -> stage

    /// The stages with the operands of zips and cross joins held where their element is an entity that may be missing: the
    /// second operand's sequence, and the first's selection where the stage before is the one that made it.
    let hold (stages: LinqStage list) : LinqStage list =
        let rec walk (before: LinqStage list) (stages: LinqStage list) =
            match stages with
            | [] -> List.rev before
            | stage :: rest ->
                let pair (second: Expression) (selector: LambdaExpression) (rebuild: Expression -> LambdaExpression -> LinqStage) =
                    let first, other = selector.Parameters.[0], selector.Parameters.[1]
                    let secondHeld = isEntity other.Type && MissingRows.mayBeIn second
                    let firstHeld =
                        match before with
                        | made :: _ ->
                            match madeBy made with
                            | Some selector ->
                                isEntity first.Type && selector.ReturnType = first.Type
                                && MissingRows.mayBeRows false ClientResidual.None (List.rev before)
                            | None -> false
                        | [] -> false
                    if not secondHeld && not firstHeld then
                        walk (stage :: before) rest
                    else
                        let before =
                            match before with
                            | made :: earlier when firstHeld -> holdingResult made :: earlier
                            | _ -> before
                        let second = if secondHeld then holdSequence second other.Type else second
                        walk (rebuild second (reading selector [ firstHeld; secondHeld ]) :: before) rest
                match stage with
                | LinqStage.Zip(second, Some selector) when selector.Parameters.Count = 2 ->
                    pair second selector (fun s l -> LinqStage.Zip(s, Some l))
                | LinqStage.CrossJoin(second, Some selector) when selector.Parameters.Count = 2 ->
                    pair second selector (fun s l -> LinqStage.CrossJoin(s, Some l))
                | _ -> walk (stage :: before) rest
        walk [] stages
