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

    let private acceptsNull (t: Type) = not t.IsValueType || not (isNull (Nullable.GetUnderlyingType t))

    /// The values a key is made of, as the members of one object, and the key as made of such an object. An entity that may
    /// be missing is null where its values are: where one that is never null in an entity is, or all of them. None for a key of
    /// one value, or one that cannot be written from its members.
    let private tryFlatten (mayBeMissing: Expression -> bool) (key: LambdaExpression) : (LambdaExpression * (Expression -> Expression)) option =
        let isValue (e: Expression) = ClrTypeHelper.IsScalarType e.Type
        let parts = List<Expression>()
        // The places of the values that are null only where the entity around them is missing.
        let neverNull = HashSet<int>()
        let place (made: Expression) (i: int) = Expression.Property(made, $"Part{i + 1}") :> Expression
        /// Adds the values `e` is made of, and tells how it is made of them again.
        let rec take (isOptional: bool) (e: Expression) : (Expression -> Expression) option =
            if isValue e then
                let i = parts.Count
                if not (acceptsNull e.Type) then neverNull.Add i |> ignore
                if isOptional && not (acceptsNull e.Type) then
                    parts.Add(Expression.Convert(e, typedefof<Nullable<_>>.MakeGenericType e.Type))
                    Some(fun made -> Expression.Convert(place made i, e.Type))
                else
                    parts.Add e
                    Some(fun made -> place made i)
            else
                let all (values: Expression seq) (make: Expression list -> Expression) (isOptional: bool) =
                    let values = values |> Seq.map (take isOptional) |> List.ofSeq
                    if values |> List.forall Option.isSome then Some(fun made -> make (values |> List.map (fun value -> value.Value made))) else None
                match ExpressionPatterns.unwrap e with
                | :? NewExpression as built when built.Arguments.Count > 0 ->
                    all built.Arguments (fun arguments -> built.Update arguments) isOptional
                | :? MemberInitExpression as built when built.NewExpression.Arguments.Count = 0 && built.Bindings |> Seq.forall (fun b -> b :? MemberAssignment) ->
                    let make values = Expression.MemberInit(built.NewExpression, Seq.map2 (fun (b: MemberBinding) value -> Expression.Bind(b.Member, value) :> MemberBinding) built.Bindings values) :> Expression
                    all (built.Bindings |> Seq.map (fun b -> (b :?> MemberAssignment).Expression)) make isOptional
                | :? MethodCallExpression as call when buildsTuple call -> all call.Arguments (fun arguments -> call.Update(null, arguments)) isOptional
                | :? ParameterExpression | :? MemberExpression as row when EntityPacking.isAnonymousType row.Type ->
                    let constructor' = row.Type.GetConstructors().[0]
                    let members = constructor'.GetParameters() |> Array.map (fun p -> row.Type.GetProperty p.Name)
                    all (members |> Seq.map (fun m -> Expression.Property(row, m))) (fun values -> Expression.New(constructor', values, members |> Seq.map (fun m -> m :> MemberInfo)))
                    |> optional isOptional row
                // An F# option of an object: the object's values, and None where they say it is missing.
                | :? ParameterExpression | :? MemberExpression as entity when entity.Type.IsGenericType && entity.Type.GetGenericTypeDefinition() = typedefof<option<_>> && not (isValue entity) ->
                    let some = entity.Type.GetMethod "Some"
                    let missingWhere (takeAll: bool -> (Expression -> Expression) option) = optionalOf true true entity takeAll
                    missingWhere (fun isOptional -> take isOptional (Expression.Property(entity, "Value")) |> Option.map (fun rebuild made -> Expression.Call(some, rebuild made) :> Expression))
                | :? ParameterExpression | :? MemberExpression as entity when isNull (ClrTypeHelper.TryGetEnumerableElementType entity.Type) && not (isTupleOrAnonType entity.Type) ->
                    (fun isOptional -> PipelineStageParser.spelledEntity entity |> Option.bind (take isOptional)) |> optional isOptional entity
                | _ -> None
        /// An object of several values, null where the entity it stands for is missing.
        and optional (isOptional: bool) (entity: Expression) (takeAll: bool -> (Expression -> Expression) option) =
            optionalOf (mayBeMissing entity) isOptional entity takeAll
        and optionalOf (missing: bool) (isOptional: bool) (entity: Expression) (takeAll: bool -> (Expression -> Expression) option) =
            if acceptsNull entity.Type && missing then
                let first = parts.Count
                // One no member tells (all may be null) is told by a value of its own: whether it is there, a test the row
                // answers exactly (a struct's null, a join's presence marker).
                let presence =
                    let isOption = entity.Type.IsGenericType && entity.Type.GetGenericTypeDefinition() = typedefof<option<_>>
                    if EntityPacking.isUntold entity.Type && not isOption then
                        parts.Add(Expression.NotEqual(entity, Expression.Constant(null, entity.Type)))
                        Some first
                    else None
                takeAll true
                |> Option.map (fun rebuild ->
                    let own = [ first .. parts.Count - 1 ]
                    let tested = match own |> List.tryFind neverNull.Contains with Some i -> [ i ] | None -> own
                    neverNull.ExceptWith own
                    fun made ->
                        let isNull (i: int) = Expression.Equal(place made i, Expression.Constant(null, (place made i).Type))
                        let missing =
                            match presence with
                            | Some i -> Expression.Not(place made i) :> Expression
                            | None -> tested |> List.map isNull |> List.reduce (fun a b -> Expression.AndAlso(a, b)) :> Expression
                        Expression.Condition(missing, Expression.Constant(null, entity.Type), rebuild made, entity.Type))
            else
                takeAll isOptional
        if isValue key.Body then
            None
        else
            match take false key.Body with
            | Some rebuild when parts.Count <= MaxParts ->
                let types = [| for i in 0 .. MaxParts - 1 -> if i < parts.Count then parts.[i].Type else typeof<bool> |]
                let row = typedefof<GroupRow<_, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _>>.MakeGenericType types
                let bindings = parts |> Seq.mapi (fun i part -> Expression.Bind(row.GetProperty($"Part{i + 1}", BindingFlags.Instance ||| BindingFlags.Public ||| BindingFlags.NonPublic), part) :> MemberBinding)
                Some(Expression.Lambda(Expression.MemberInit(Expression.New row, bindings), key.Parameters), rebuild)
            | _ -> None

    /// A key by the single values it is made of, for the partition of a window.
    let flat (key: LambdaExpression) : LambdaExpression =
        tryFlatten (fun _ -> false) key |> Option.map fst |> Option.defaultWith (fun () -> PipelineStageParser.spelledKey key)

    /// The same, each value one that may be null: those of an entity that is missing are, and equal those of another.
    let flatNullable (key: LambdaExpression) : LambdaExpression =
        tryFlatten (fun _ -> true) key |> Option.map fst |> Option.defaultWith (fun () -> PipelineStageParser.spelledKey key)

    let private (|Null|_|) (e: Expression) =
        match ExpressionPatterns.unwrap e with
        | :? ConstantExpression as c when isNull c.Value -> Some()
        | _ -> None

    let private isBuilt (e: Expression) = match e with :? NewExpression | :? MemberInitExpression -> true | null -> false | _ -> buildsTuple e

    /// An object built in place, or null where a condition holds.
    let private (|MissingOr|_|) (e: Expression) =
        match e with
        | :? ConditionalExpression as c when isBuilt c.IfFalse -> (match c.IfTrue with Null -> Some(c.Test, c.IfFalse) | _ -> None)
        | _ -> None

    /// `body` with members read from objects built in place, and tests of them for null, after `replace` was asked for each
    /// expression. A member of one that is missing is null.
    let private rewrite (replace: Expression -> Expression option) (body: Expression) : Expression =
        { new ExpressionVisitor() with
            override _.Visit node =
                if isNull node then null else
                match replace node with
                | Some replaced -> replaced
                | None -> base.Visit node
            override this.VisitMember node =
                let target = this.Visit node.Expression
                let built = match target with MissingOr(_, built) -> built | _ -> target
                match (if isBuilt built then tryExtractMemberBindings built |> Option.bind (List.tryFind (fun (name, _) -> name = node.Member.Name)) else None) with
                | Some(_, value) -> value
                | None -> node.Update target
            override this.VisitBinary node =
                let isNullTest (value: Expression) (other: Expression) =
                    match node.NodeType, other with
                    | (ExpressionType.Equal | ExpressionType.NotEqual), Null ->
                        let told (test: Expression) = if node.NodeType = ExpressionType.Equal then test else Expression.Not test
                        match ExpressionPatterns.unwrap (this.Visit value) with
                        | MissingOr(test, _) -> Some(told test)
                        | built when isBuilt built && acceptsNull value.Type -> Some(Expression.Constant((node.NodeType = ExpressionType.NotEqual)))
                        | _ -> None
                    | _ -> None
                match isNullTest node.Left node.Right |> Option.orElseWith (fun () -> isNullTest node.Right node.Left) with
                | Some test -> test
                | None when node.NodeType = ExpressionType.Coalesce ->
                    match this.Visit node.Left with
                    | MissingOr(test, built) -> Expression.Condition(test, this.Visit node.Right, built, node.Type)
                    | built when isBuilt built -> built
                    | _ -> base.VisitBinary node
                | None -> base.VisitBinary node
            override this.VisitConditional node =
                match this.Visit node.Test with
                | :? ConstantExpression as test when test.Type = typeof<bool> -> this.Visit(if (test.Value :?> bool) then node.IfTrue else node.IfFalse)
                | _ -> base.VisitConditional node }.Visit body

    /// `l` with members read from objects built in it, and tests of them for null.
    let reduced (l: LambdaExpression) : LambdaExpression = Expression.Lambda(rewrite (fun _ -> None) l.Body, l.Parameters)

    /// `body` of a lambda over a group with its key, `key`, written as the values `flat` makes it of: `valueOf` gives the
    /// place of each. None when it reads the key for more than these.
    let overValues (key: LambdaExpression) (group: ParameterExpression) (valueOf: int -> Type -> Expression) (body: Expression) : Expression option =
        let isKey (e: Expression) = match e with MemberAccess(target, m) -> m.Name = "Key" && obj.ReferenceEquals(target, group) | _ -> false
        let mutable readsKey = false
        { new ExpressionVisitor() with
            override _.Visit node =
                if isKey node then readsKey <- true
                base.Visit node }.Visit body |> ignore
        if not readsKey then
            Some body
        else
            // Its entities are null where their values are, the values being those of `flat` either way.
            tryFlatten (fun _ -> true) key
            |> Option.bind (fun (flat, rebuild) ->
                let values = Expression.Parameter(flat.ReturnType, "__key")
                let written =
                    body
                    |> rewrite (fun e -> if isKey e then Some(rebuild values) else None)
                    |> rewrite (function
                        | MemberAccess(target, m) as part when obj.ReferenceEquals(target, values) -> Some(valueOf (int (m.Name.Substring 4) - 1) part.Type)
                        | _ -> None)
                if FSharpAst.referencesParameter values written then None else Some written)

    /// Whether a stage asks if a key of type `key` is null.
    let private testsKey (key: Type) (stages: LinqStage list) =
        let mutable found = false
        let visitor =
            { new ExpressionVisitor() with
                override _.VisitBinary node =
                    let isKey (e: Expression) = match ExpressionPatterns.unwrap e with MemberAccess(_, m) as e -> m.Name = "Key" && e.Type = key | :? ParameterExpression as p -> p.Type = key | _ -> false
                    match node.Left, node.Right with
                    | value, Null | Null, value when isKey value -> found <- true
                    | _ -> ()
                    if node.NodeType = ExpressionType.Coalesce && isKey node.Left then found <- true
                    base.VisitBinary node }
        for stage in stages do
            match stage with
            | LinqStage.Filter l | LinqStage.Project l | LinqStage.Sort(l, _, _, _) | LinqStage.TakeWhile l | LinqStage.SkipWhile l
            | LinqStage.DistinctBy l | LinqStage.Positional(_, l) | LinqStage.GroupByWithResult(_, l) | LinqStage.GroupByWithElementAndResult(_, _, l)
            | LinqStage.Join(_, _, l, _, None) -> visitor.Visit l |> ignore
            | LinqStage.Join(_, _, key, _, Some result) ->
                visitor.Visit key |> ignore
                visitor.Visit result |> ignore
            | _ -> ()
        found

    /// Whether the steps after a grouping read its key better written over its values: a key that holds objects, is a row of
    /// a joined one, may be missing, or is asked whether it is.
    let private isNeeded (mayBeMissing: Expression -> bool) (key: LambdaExpression) (stages: LinqStage list) : bool =
        let body = ExpressionPatterns.unwrap key.Body
        // A row itself, or one of its members, that holds objects (`GroupBy(p => p)` of `new Side(x, k)`).
        let holdsObjects (t: Type) =
            isNull (ClrTypeHelper.TryGetEnumerableElementType t)
            && ClrTypeHelper.GetModelProperties t |> Array.exists (fun p -> not (ClrTypeHelper.IsScalarType p.PropertyType))
        not (ClrTypeHelper.IsScalarType body.Type)
        && ((match tryExtractMemberBindings body with
             | Some members -> members |> List.exists (fun (_, value) -> not (ClrTypeHelper.IsScalarType value.Type))
             | None ->
                 body :? MemberExpression && EntityPacking.isAnonymousType body.Type
                 || (body :? ParameterExpression || body :? MemberExpression) && holdsObjects body.Type
                 || mayBeMissing body)
            || testsKey key.ReturnType stages)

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
        /// The stages from here on; `before` are those already written, the last one first.
        let rec walk (before: LinqStage list) (stages: LinqStage list) =
            match stages with
            | [] -> []
            | stage :: rest ->
                let tryFlatten (key: LambdaExpression) =
                    let mayBeMissing = MissingRows.mayBeMissingAfter (List.rev before) key.Parameters.[0]
                    if isNeeded mayBeMissing key (stage :: rest) then tryFlatten mayBeMissing key else None
                let next stage rest = stage :: walk (stage :: before) rest
                let written =
                    let grouped (key: LambdaExpression) (element: Type) (stage: LambdaExpression -> LinqStage) =
                        tryFlatten key
                        |> Option.bind (fun (flat, rebuild) -> overGroups rebuild flat.ReturnType element key rest |> Option.map (fun rest -> next (stage flat) rest))
                    match stage with
                    | LinqStage.GroupByKey key -> grouped key key.Parameters.[0].Type LinqStage.GroupByKey
                    | LinqStage.GroupByWithResult(key, element) when element.Parameters.Count = 1 ->
                        grouped key element.ReturnType (fun key -> LinqStage.GroupByWithResult(key, element))
                    | LinqStage.GroupByWithResult(key, result) ->
                        tryFlatten key |> Option.map (fun (flat, rebuild) -> next (LinqStage.GroupByWithResult(flat, overKey rebuild flat.ReturnType result)) rest)
                    | LinqStage.GroupByWithElementAndResult(key, element, result) ->
                        tryFlatten key |> Option.map (fun (flat, rebuild) -> next (LinqStage.GroupByWithElementAndResult(flat, element, overKey rebuild flat.ReturnType result)) rest)
                    | _ -> None
                written
                |> Option.defaultWith (fun () ->
                    let stage =
                        match stage with
                        | LinqStage.GroupByKey key -> LinqStage.GroupByKey(PipelineStageParser.spelledKey key)
                        | LinqStage.GroupByWithResult(key, l) -> LinqStage.GroupByWithResult(PipelineStageParser.spelledKey key, l)
                        | LinqStage.GroupByWithElementAndResult(key, element, result) -> LinqStage.GroupByWithElementAndResult(PipelineStageParser.spelledKey key, element, result)
                        | other -> other
                    next stage rest)
        walk [] stages
