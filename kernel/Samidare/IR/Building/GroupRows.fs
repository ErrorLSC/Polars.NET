namespace Kaminari.Samidare.IR

open System
open System.Collections
open System.Collections.Generic
open System.Linq
open System.Linq.Expressions
open System.Reflection
open Kaminari.Samidare
open Kaminari.Samidare.IR.GroupByPlanning
open Kaminari.Samidare.IR.ProjectionExtraction
open Kaminari.Samidare.IR.StageContext
open Kaminari.Sazanami.Data.Building
open Kaminari.Sazanami.Marshalling

/// Steps over the groups of a GroupBy (`groups.OrderByDescending(g => g.Count()).Take(10)`) over one row for each group
/// instead, which holds what the steps read: parts of the key and aggregates. The steps run in their order, as over any
/// rows; then a selection makes the result of these rows, or the rows of the groups chosen are fetched.
module internal GroupRows =

    /// A sequence evaluated as it is read, which no column holds.
    let private isLazySequence (t: Type) =
        typeof<IQueryable>.IsAssignableFrom t
        || (t.IsGenericType
            && (let definition = t.GetGenericTypeDefinition()
                definition = typedefof<IEnumerable<_>> || definition = typedefof<IOrderedEnumerable<_>> || definition = typedefof<IGrouping<_, _>>))

    let private isSequence (t: Type) = t <> typeof<string> && typeof<IEnumerable>.IsAssignableFrom t

    /// A System.Tuple of up to 7 values, each a scalar.
    let private isScalarTuple (t: Type) =
        t.IsGenericType && not t.IsValueType && t.FullName.StartsWith "System.Tuple`" && t.GetGenericArguments().Length <= 7
        && t.GetGenericArguments() |> Array.forall ClrTypeHelper.IsScalarType

    /// What a call or a member is of: the object, or the first argument of a static method (of `string.Join(separator, values)`
    /// the values: the separator comes first there).
    let private targetOf (e: Expression) : Expression option =
        match e with
        | :? MethodCallExpression as call when not (isNull call.Object) -> Some call.Object
        | :? MethodCallExpression as call when call.Method.DeclaringType = typeof<string> && call.Method.Name = "Join" && call.Arguments.Count = 2 -> Some call.Arguments.[1]
        | :? MethodCallExpression as call when call.Arguments.Count > 0 -> Some call.Arguments.[0]
        | :? MemberExpression as m when not (isNull m.Expression) -> Some m.Expression
        | _ -> None

    let private isKeyOf (group: ParameterExpression) (e: Expression) =
        match e with
        | MemberAccess(target, m) -> m.Name = "Key" && obj.ReferenceEquals(target, group)
        | _ -> false

    /// Whether `e` is a sequence made of the group's elements.
    let rec private isOfGroup (group: ParameterExpression) (e: Expression) =
        match ExpressionPatterns.unwrap e with
        | :? ParameterExpression as p -> obj.ReferenceEquals(p, group)
        | e when isSequence e.Type && not (isKeyOf group e) -> targetOf e |> Option.exists (isOfGroup group)
        | _ -> false

    /// Whether a backend calls the caller's methods itself, and folds by a function of the caller's: they are over the values of the row a group is, lists among them.
    let private isOverRow (call: MethodCallExpression) =
        CompilationScope.TryCurrent |> Option.exists (fun scope -> not scope.Backend.CallsBack)
        && (OperatorAndUdfTranslator.isUsersMethod call.Method || call.Method.Name = "Aggregate" && call.Method.DeclaringType = typeof<Enumerable>)

    /// Whether `e` is one value read of the group's elements: an aggregate, a list of them, or a member of one of them
    /// (`g.First().Name`).
    let rec private isValueOfGroup (group: ParameterExpression) (e: Expression) =
        not (isLazySequence e.Type)
        && not (isKeyOf group e)
        // (What a method of the caller's gives is made of such values, for a backend that calls it on the row of them.)
        && (match e with
            | :? MethodCallExpression as call -> not (isOverRow call)
            | _ -> true)
        && (match targetOf e with
            | Some target when isOfGroup group target -> true
            | Some target -> e :? MemberExpression && not (ClrTypeHelper.IsScalarType target.Type) && isValueOfGroup group target
            | None -> false)

    /// Whether a body reads the group for more than values of it: holds it whole, or a sequence of its elements.
    let holdsGroup (group: ParameterExpression) (body: Expression) : bool =
        let mutable holds = false
        { new ExpressionVisitor() with
            override _.Visit node =
                if isNull node || isKeyOf group node || isValueOfGroup group node then node else base.Visit node
            override _.VisitParameter p =
                if obj.ReferenceEquals(p, group) then holds <- true
                p }.Visit body |> ignore
        holds

    /// The parts of the group's key, one for each expression the key is made of, or None for a key of another form.
    let private keyParts (key: LambdaExpression) (group: ParameterExpression) : Expression list option =
        let whole = Expression.Property(group, "Key") :> Expression
        if ClrTypeHelper.IsScalarType whole.Type then
            Some [ whole ]
        else
            match tryExtractMemberBindings (ExpressionPatterns.unwrap key.Body) with
            | Some(_ :: _ as members) when members |> List.forall (fun (name, value) -> ClrTypeHelper.IsScalarType value.Type && whole.Type.GetMember(name).Length = 1) ->
                Some(members |> List.map (fun (name, _) -> memberNamed whole name))
            | _ -> None

    /// Writes lambdas over a group as lambdas over its row, collecting the parts they read.
    type private Lifter(key: LambdaExpression, group: ParameterExpression) =
        let parts = ResizeArray<Expression>()
        let mutable row: ParameterExpression = null
        let mutable failure: string option = None

        member _.Parts = parts
        member _.Failure = failure

        /// Adds `e` to the parts, unless it is one of them, and returns its place.
        member _.PartOf(e: Expression) : int =
            match parts.FindIndex(fun known -> known.Type = e.Type && ExpressionEqualityComparer.Instance.Equals(known, e)) with
            | -1 ->
                parts.Add e
                parts.Count - 1
            | known -> known

        /// Reads the lambda's first parameter, a group; the others stay.
        member this.Collect(l: LambdaExpression) : unit = this.Write(l, false) |> ignore

        /// The lambda over the row, once every lambda is collected and the row's type known.
        member this.Lift(l: LambdaExpression) : LambdaExpression =
            if isNull row then
                row <- Expression.Parameter(GroupRow.typeOf (parts |> Seq.map _.Type), "__groupRow")
            Expression.Lambda(this.Write(l, true), Seq.append [ row ] (Seq.skip 1 l.Parameters))

        member _.RowType = row.Type

        member private this.Write(l: LambdaExpression, replace: bool) : Expression =
            let body =
                { new ExpressionVisitor() with
                    override _.VisitParameter p = if obj.ReferenceEquals(p, l.Parameters.[0]) then group else p }.Visit l.Body
            let part (e: Expression) =
                let place = this.PartOf e
                if replace then GroupRow.read row place e.Type else e
            // The other rows and values these lambdas range over (a join's other side, a position, a subquery's rows): an
            // aggregate that reads one is no value of the group alone. A row of a query around this one is the same for all.
            let others = HashSet<string>()
            for p in Seq.skip 1 l.Parameters do others.Add p.Name |> ignore
            { new ExpressionVisitor() with
                override _.VisitLambda<'D>(node: Expression<'D>) =
                    for p in node.Parameters do others.Add p.Name |> ignore
                    base.VisitLambda node }.Visit l.Body |> ignore
            { new ExpressionVisitor() with
                override this.Visit node =
                    if isNull node then
                        node
                    elif isValueOfGroup group node && not (ExpressionPatterns.freeParameters node |> Set.exists others.Contains) then
                        part node
                    elif isKeyOf group node then
                        if ClrTypeHelper.IsScalarType node.Type then
                            part node
                        else
                            // A key of several values, whole: the object of its parts.
                            match ExpressionPatterns.unwrap key.Body, keyParts key group with
                            | (:? NewExpression as made), Some values when made.Type = node.Type ->
                                let values = values |> List.map part
                                if isNull made.Members then Expression.New(made.Constructor, values) else Expression.New(made.Constructor, values, made.Members)
                            | (:? MethodCallExpression as made), Some values when buildsTuple made && made.Type = node.Type -> made.Update(null, values |> List.map part)
                            // A tuple the rows hold (`groupBy x.G`, G an int * string): one part, its column.
                            | _ when isScalarTuple node.Type -> part node
                            | _ ->
                                failure <- Some $"The key {key.Body} is read whole."
                                node
                    else
                        match node with
                        | MemberAccess(target, _) when isKeyOf group target && ClrTypeHelper.IsScalarType node.Type && not (ClrTypeHelper.IsScalarType target.Type) -> part node
                        | _ -> base.Visit node
                override _.VisitParameter p =
                    if obj.ReferenceEquals(p, group) then
                        failure <-
                            Some(
                                $"The group is read whole in {l.Body}: its rows, or the group itself as a value, where they cannot be read again from its "
                                + "source (a source that gives other rows each time, as Shuffle does, or reads another row, a key not made of single values, "
                                + "another grouping of the same element type). Select what you read of the group first (`new { g.Key, N = g.Count(), "
                                + "Top = g.Max(x => x.V) }`), or insert '.AsEnumerable()' (F#: '.AsSeq()') before the step."
                            )
                    p }.Visit body

    /// Whether a stage is a step that leaves groups (chooses or orders them).
    let isStep (stage: LinqStage) =
        match stage with
        | LinqStage.Filter _ | LinqStage.Sort _ | LinqStage.TakeWhile _ | LinqStage.SkipWhile _ | LinqStage.DistinctBy _
        | LinqStage.Positional(("Where" | "TakeWhile" | "SkipWhile"), _)
        | LinqStage.Take _ | LinqStage.Skip _ | LinqStage.TakeLast _ | LinqStage.SkipLast _ | LinqStage.TakeLastUntil _ | LinqStage.Reverse -> true
        | _ -> false

    /// Whether a value of a group is a whole element of it (`g.OrderBy(..).First()`): an object of several columns.
    let isElementOfGroup (e: Expression) =
        let rec isCalled (e: Expression) =
            match ExpressionPatterns.unwrap e with
            | :? MethodCallExpression -> true
            | MemberAccess(target, _) when not (isNull target) -> isCalled target
            // One of two elements.
            | :? ConditionalExpression as c -> isCalled c.IfTrue && isCalled c.IfFalse
            | _ -> false
        EntityPacking.holdsEntities e && not (isGroupingType e.Type) && (tryExtractMemberBindings (ExpressionPatterns.unwrap e)).IsNone && isCalled e

    /// The steps over the groups of a GroupBy, and the stages after them.
    let private splitSteps (stages: LinqStage list) : LinqStage list * LinqStage list = List.takeWhile isStep stages, List.skipWhile isStep stages

    /// Whether a value is an object of several, built where it stands.
    let private isBuilt (value: Expression) =
        not (ClrTypeHelper.IsScalarType value.Type) && ((tryExtractMemberBindings (ExpressionPatterns.unwrap value)).IsSome || EntityPacking.isChoice value)

    /// A row of these values for lambdas to read (`ItemN`), and the expression that makes it: a ValueTuple, or for more than 7
    /// a transparent identifier. None for more than 17.
    let private rowOf (held: Expression list) : (Type * Expression) option =
        let types = [| for e in held -> e.Type |]
        if types.Length > 17 then
            None
        elif types.Length <= 7 then
            let row = HeldRow.make false held
            Some(row.Type, row)
        else
            let rowType = typedefof<GroupTransparentIdentifier<_, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _>>.MakeGenericType(Array.append types (Array.create (17 - types.Length) typeof<bool>))
            let flags = BindingFlags.Instance ||| BindingFlags.Public ||| BindingFlags.NonPublic
            Some(rowType, Expression.MemberInit(Expression.New rowType, held |> List.mapi (fun i value -> Expression.Bind(rowType.GetProperty($"Item{i + 1}", flags), value) :> MemberBinding)) :> Expression)

    /// A row of these values that may be null (a group a left join leaves out): a System.Tuple, or for more than 7 a
    /// transparent identifier.
    let private rowOfObjects (held: Expression list) : (Type * Expression) option =
        let types = [| for e in held -> e.Type |]
        if types.Length >= 1 && types.Length <= 7 then
            let row = HeldRow.make true held
            Some(row.Type, row)
        else
            rowOf held

    /// `g == null` or `g != null` of the group (F#'s `isNull g` once rewritten): Some true for the first.
    let private (|NullTestOf|_|) (group: ParameterExpression) (e: Expression) =
        let isGroup (e: Expression) = obj.ReferenceEquals(ExpressionPatterns.unwrap e, group)
        let isNullConstant (e: Expression) = match ExpressionPatterns.unwrap e with :? ConstantExpression as c -> isNull c.Value | _ -> false
        match e with
        | :? BinaryExpression as b when (b.NodeType = ExpressionType.Equal || b.NodeType = ExpressionType.NotEqual)
                                       && (isGroup b.Left && isNullConstant b.Right || isGroup b.Right && isNullConstant b.Left) ->
            Some(b.NodeType = ExpressionType.Equal)
        | _ -> None

    /// Whether a body reads the values of a group a left join may leave out (null) only where a null test says it is there
    /// (`g == null ? 0 : g.Count()`): .NET fails on the others.
    let private readsOnlyWhereThere (group: ParameterExpression) (body: Expression) : bool =
        let mutable isGuarded = true
        // Whether the condition being true (`g != null && ..`), or false (`g == null || ..`), says the group is there.
        let rec thereIfTrue (e: Expression) =
            match e with
            | NullTestOf group isEqual -> not isEqual
            | :? BinaryExpression as b when b.NodeType = ExpressionType.AndAlso -> thereIfTrue b.Left || thereIfTrue b.Right
            | _ -> false
        let rec thereIfFalse (e: Expression) =
            match e with
            | NullTestOf group isEqual -> isEqual
            | :? BinaryExpression as b when b.NodeType = ExpressionType.OrElse -> thereIfFalse b.Left || thereIfFalse b.Right
            | _ -> false
        let rec guard (isThere: bool) (e: Expression) =
            match e with
            | null -> ()
            | :? ConditionalExpression as c ->
                guard isThere c.Test
                guard (isThere || thereIfTrue c.Test) c.IfTrue
                guard (isThere || thereIfFalse c.Test) c.IfFalse
            // The right side runs only where the left one is true (&&) or false (||).
            | :? BinaryExpression as b when b.NodeType = ExpressionType.AndAlso ->
                guard isThere b.Left
                guard (isThere || thereIfTrue b.Left) b.Right
            | :? BinaryExpression as b when b.NodeType = ExpressionType.OrElse ->
                guard isThere b.Left
                guard (isThere || thereIfFalse b.Left) b.Right
            | NullTestOf group _ -> ()
            | _ when not isThere && (isKeyOf group e || isValueOfGroup group e) -> isGuarded <- false
            | _ ->
                { new ExpressionVisitor() with
                    override _.Visit node =
                        if obj.ReferenceEquals(node, e) then base.Visit node
                        else
                            guard isThere node
                            node }.Visit e |> ignore
        guard false body
        isGuarded

    /// The values of a group (its key, aggregates) that bodies read, each in one place: `write` puts `place i` for the i-th
    /// value, collecting it unless frozen; None where a body still reads the group in another way.
    type private GroupValues(group: ParameterExpression) =
        let values = ResizeArray<Expression>()
        member val IsFrozen = false with get, set
        /// Whether `g == null` is a value too (a left join's group, which the row of its values tells).
        member val ReadsNullTests = false with get, set
        member _.Values = List.ofSeq values
        member this.Write (place: int -> Expression -> Expression) (other: ParameterExpression -> Expression) (body: Expression) : Expression option =
            let mutable isKnown = true
            let readsNullTests = this.ReadsNullTests
            let placeOf (e: Expression) =
                match values.FindIndex(fun known -> known.Type = e.Type && ExpressionEqualityComparer.Instance.Equals(known, e)) with
                | -1 when not this.IsFrozen ->
                    values.Add e
                    Some(values.Count - 1)
                | -1 -> None
                | known -> Some known
            let value (node: Expression) =
                match placeOf node with
                | Some i -> place i node
                | None ->
                    isKnown <- false
                    node
            // A key of several values (an anonymous object, a tuple) whole: the object of its members, each a value, so a
            // join reads its parts.
            let keyOfParts (key: Expression) =
                let t = key.Type
                match t.GetConstructors() with
                | [| made |] when ClrTypeHelper.IsTupleOrAnonymousType t && made.GetParameters().Length > 0 ->
                    let isAnonymous = not (t.Name.Contains "Tuple")
                    let names = made.GetParameters() |> Array.mapi (fun i p -> if isAnonymous then p.Name else $"Item{i + 1}")
                    let parts = [ for name in names -> memberNamed key name :> Expression ]
                    if parts |> List.forall (fun part -> ClrTypeHelper.IsScalarType part.Type) then Some(made, names, parts) else None
                | _ -> None
            let written =
                { new ExpressionVisitor() with
                    override this.Visit node =
                        match node with
                        | null -> node
                        | MemberAccess(target, _) when isKeyOf group target && ClrTypeHelper.IsScalarType node.Type -> value node
                        | _ when isKeyOf group node && not (ClrTypeHelper.IsScalarType node.Type) ->
                            match keyOfParts node with
                            | Some(made, names, parts) ->
                                let values = parts |> List.map value
                                if isNull (made.DeclaringType.GetProperty names.[0]) then Expression.New(made, values) :> Expression
                                else Expression.New(made, values, [ for name in names -> made.DeclaringType.GetProperty name :> MemberInfo ]) :> Expression
                            | None -> value node
                        | _ when isKeyOf group node || isValueOfGroup group node -> value node
                        | NullTestOf group _ when readsNullTests -> value node
                        | _ -> base.Visit node
                    override _.VisitParameter p = if obj.ReferenceEquals(p, group) then p else other p }.Visit body
            if isKnown && not (FSharpAst.referencesParameter group written) then Some written else None

    /// A result whose parameter `groupAt` is a group it holds whole (`(g, z) => new { g, z }` of a join, `g => new { g.Key,
    /// G = g }`), and the stages after it that read the group in its rows (`p.g.Count()`), up to the selection that drops it:
    /// the result made of the values of the group these stages read (its key, aggregates) beside its other parameters, which
    /// the stages then read as members. None where a stage reads the group whole (`select p.g`, `from x in p.g`); a value that
    /// reads another row (`p.g.Count(x => x.V > p.z.V)`) is no value of the group alone, which the lifting of the result
    /// refuses.
    /// A left join's group (`mayMiss`) carries its null tests as values too, and `unguarded` tells a stage that reads it
    /// where it may be null. None too where a stage reads a parameter of `unread` (the groups of a group join).
    let private carryResult
        (result: LambdaExpression)
        (groupAt: int)
        (rest: LinqStage list)
        (mayMiss: bool)
        (unguarded: bool ref)
        (unread: ParameterExpression list)
        : (LambdaExpression * LinqStage list) option =
        let group = result.Parameters.[groupAt]
        let others = result.Parameters |> Seq.indexed |> Seq.filter (fun (i, _) -> i <> groupAt) |> Seq.map snd |> List.ofSeq
        let values = GroupValues group
        values.ReadsNullTests <- mayMiss
        // A value of all the rows (`s.Average().Over(1)`, `Rank`, `Shift` of the public API) in a `let` that the stages after
        // it read where they stand: past the join and the conditions, which change the rows it is of. Refused.
        let readsAllRows (body: Expression) =
            let mutable reads = false
            { new ExpressionVisitor() with
                override _.VisitMethodCall node =
                    if not (isNull node.Method.DeclaringType) && node.Method.DeclaringType.Name = "LinqExtensions" then reads <- true
                    base.VisitMethodCall node }.Visit body |> ignore
            reads
        // First the values the stages read; then the stages over the row made of them.
        let collect (body: Expression) =
            if mayMiss && not (readsOnlyWhereThere group body) then unguarded.Value <- true
            if readsAllRows body || unread |> List.exists (fun p -> FSharpAst.referencesParameter p body) then None
            else
            values.Write (fun i e -> Expression.Parameter(e.Type, $"__carried{i}")) (fun p -> p :> Expression) body
            |> Option.map (fun body -> Expression.Lambda(body, Expression.Parameter(typeof<obj>, "__carriedRow")))
        writeOverParts collect result.Body rest
        |> Option.bind (fun _ ->
            values.IsFrozen <- true
            rowOf [ yield! others |> List.map (fun o -> o :> Expression); yield! values.Values ])
        |> Option.bind (fun (rowType, make) ->
            let made = Expression.Parameter(rowType, "__carried")
            let item (i: int) (t: Type) = HeldRow.read made i t
            let other (p: ParameterExpression) =
                match others |> List.tryFindIndex (fun o -> obj.ReferenceEquals(o, p)) with
                | Some i -> item i p.Type
                | None -> p
            let over (body: Expression) = values.Write (fun i e -> item (others.Length + i) e.Type) other body |> Option.map (fun body -> Expression.Lambda(body, made))
            writeOverParts over result.Body rest |> Option.map (fun rest -> Expression.Lambda(make, result.Parameters), rest))

    /// A reader of the groups whose result holds the group whole, and the stages after it, as carryResult writes them.
    let private tryCarry (reader: LinqStage) (rest: LinqStage list) : (LinqStage * LinqStage list) option =
        match reader with
        | LinqStage.Join(m, inner, outerKey, innerKey, Some result) when holdsGroup result.Parameters.[0] result.Body ->
            carryResult result 0 rest false (ref false) [] |> Option.map (fun (result, rest) -> LinqStage.Join(m, inner, outerKey, innerKey, Some result), rest)
        | LinqStage.Project l when l.Parameters.Count = 1 && holdsGroup l.Parameters.[0] l.Body ->
            carryResult l 0 rest false (ref false) [] |> Option.map (fun (l, rest) -> LinqStage.Project l, rest)
        | _ -> None

    /// The join of groups `inner` (left where `isLeft`) with the result `result` of the outer row and a group, and the stages
    /// after it: the inner side made of the values of each group, given to `emit` (the rows, their type, the key and result
    /// over them, the stages after it) to make the join.
    let private rewriteInnerGroups
        (isLeft: bool)
        (inner: Expression)
        (innerKey: LambdaExpression)
        (result: LambdaExpression)
        (rest: LinqStage list)
        (unread: ParameterExpression list)
        (emit: Expression -> Type -> LambdaExpression -> LambdaExpression -> LinqStage list -> LinqStage list)
        : Result<LinqStage list, string> option =
            let groupType = innerKey.Parameters.[0].Type
            // `g == null` of a left join reads whether the group is there, not the group.
            let withoutNullTests (own: ParameterExpression) (body: Expression) =
                { new ExpressionVisitor() with
                    override _.Visit node =
                        match node with
                        | NullTestOf own _ -> Expression.Constant true :> Expression
                        | _ -> base.Visit node }.Visit body
            // The stages after a result that holds the group (query syntax's clauses) read the values carried in its rows; a
            // left join's null tests too, each read where it says the group is there.
            let unguarded = ref false
            let isCarried = holdsGroup result.Parameters.[1] (withoutNullTests result.Parameters.[1] result.Body)
            let reads (body: Expression) = unread |> List.exists (fun p -> FSharpAst.referencesParameter p body)
            let carried =
                if isCarried then carryResult result 1 rest isLeft unguarded unread
                elif reads result.Body then None
                else Some(result, rest)
            let unguardedReason =
                $"A group a left join leaves out is null, and reading it there fails in .NET: test it where it is read, `g == null ? 0 : g.Count()` or "
                + $"`g != null && g.Count() > 1` (a `where g != null` before is not known to the clauses after it) ({result.Body})."
            if unguarded.Value then Some(Error unguardedReason) else
            carried
            |> Option.bind (fun (result, rest) ->
                let group = Expression.Parameter(groupType, "__group")
                let values = GroupValues group
                let asGroup (lambda: LambdaExpression) (at: int) =
                    let own = lambda.Parameters.[at]
                    { new ExpressionVisitor() with
                        override _.VisitParameter p = if obj.ReferenceEquals(p, own) then group else p }.Visit lambda.Body
                let keyBody, resultBody = asGroup innerKey 0, asGroup result 1
                // A group a left join leaves out is null: `g == null` tells it (the row of its values is null then), and its
                // values are read only where that test says it is there; .NET fails on the others. Carried values were checked
                // where the stages read them.
                let (|NullTest|_|) (e: Expression) = (|NullTestOf|_|) group e
                let tests (answer: bool -> Expression) (body: Expression) =
                    { new ExpressionVisitor() with
                        override this.Visit node = match node with NullTest isEqual -> answer isEqual | _ -> base.Visit node }.Visit body
                let isGuarded = not isLeft || isCarried || readsOnlyWhereThere group resultBody
                if not isGuarded then Some(Error unguardedReason) else
                let collect (body: Expression) =
                    values.Write (fun i e -> Expression.Parameter(e.Type, $"__inner{i}")) (fun p -> p :> Expression) (tests (fun _ -> Expression.Constant true) body)
                match collect keyBody, collect resultBody with
                // A value that reads the outer row too (`g.Count(x => x.V > z.Id)`) is no value of the group alone.
                | Some _, Some _ when isGuarded && values.Values |> List.forall (fun v -> ExpressionPatterns.freeParameters v |> Set.forall ((=) group.Name)) ->
                    values.IsFrozen <- true
                    (if isLeft then rowOfObjects values.Values else rowOf values.Values)
                    |> Option.bind (fun (rowType, make) ->
                        let row = Expression.Parameter(rowType, "__groups")
                        let item (i: int) (t: Type) = HeldRow.read row i t
                        let isMissing (isEqual: bool) =
                            let missing = Expression.Equal(row, Expression.Constant(null, rowType)) :> Expression
                            if isEqual then missing else Expression.Not missing :> Expression
                        // An inner join's group is there.
                        let answer = if isLeft then isMissing else fun isEqual -> Expression.Constant(not isEqual) :> Expression
                        let over (body: Expression) = values.Write (fun i e -> item i e.Type) (fun p -> p :> Expression) (tests answer body)
                        match over keyBody, over resultBody with
                        | Some key, Some body ->
                            let selector = Expression.Lambda(make, group)
                            let made =
                                if typeof<IQueryable>.IsAssignableFrom inner.Type then
                                    Expression.Call(typeof<Queryable>, "Select", [| groupType; rowType |], inner, Expression.Quote selector) :> Expression
                                else
                                    Expression.Call(typeof<Enumerable>, "Select", [| groupType; rowType |], inner, selector) :> Expression
                            Some(Ok(emit made rowType (Expression.Lambda(key, row)) (Expression.Lambda(body, result.Parameters.[0], row)) rest))
                        | _ -> None)
                | _ -> None)

    /// A join whose inner side is groups (`rows.Join(sales.GroupBy(s => s.Shop), r => r.Id, g => g.Key, (r, g) => new {
    /// r.Name, N = g.Count() })`): the inner side made of the values of each group its key and result read (and the stages
    /// after it, where the result holds the group whole), which they then read as members. A group then has its values, not
    /// its rows. In a left join a group left out is null (`g == null`, the row of its values null): Error where the result
    /// reads it unguarded by such a test, which fails in .NET. The group join form of a left join (`join g in groups on ..
    /// into gs from g in gs.DefaultIfEmpty()`, F#'s leftOuterJoin) alike: a group join of the rows of values, each outer row
    /// with its match or null.
    let tryInnerGroups (stage: LinqStage) (rest: LinqStage list) : Result<LinqStage list, string> option =
        let isOfGroups (inner: Expression) =
            isGroupingType (ClrTypeHelper.TryGetEnumerableElementType inner.Type |> Option.ofObj |> Option.defaultValue typeof<obj>)
        match stage, rest with
        | LinqStage.Join(m, inner, outerKey, innerKey, Some result), _ when (m.Name = "Join" || m.Name = "LeftJoin") && m.IsGenericMethod && isOfGroups inner ->
            rewriteInnerGroups (m.Name = "LeftJoin") inner innerKey result rest [] (fun made rowType innerKey result rest ->
                let types = m.GetGenericArguments()
                let m = m.GetGenericMethodDefinition().MakeGenericMethod [| types.[0]; rowType; types.[2]; result.ReturnType |]
                LinqStage.Join(m, made, outerKey, innerKey, Some result) :: rest)
        | LinqStage.GroupJoin(m, inner, outerKey, innerKey, Some pair), LinqStage.Explode(collection, Some flatten) :: after when
            m.IsGenericMethod && isOfGroups inner && pair.Parameters.Count = 2 && collection.Parameters.Count = 1 && flatten.Parameters.Count = 2
            ->
            let outer, groups = pair.Parameters.[0], pair.Parameters.[1]
            let made = inlineRows [ outer; groups ] pair
            // F# holds the groups with their default already (`gs.DefaultIfEmpty()`), which it takes again.
            let rec isTheGroups (e: Expression) =
                match ExpressionPatterns.unwrap e with
                | MethodCall(d, null, [ source ]) when d.Name = "DefaultIfEmpty" -> isTheGroups source
                | e -> obj.ReferenceEquals(e, groups)
            match ExpressionPatterns.unwrap (inlineRows [ made ] collection) with
            | MethodCall(d, null, [ source ]) when d.Name = "DefaultIfEmpty" && isTheGroups source ->
                let group = flatten.Parameters.[1]
                let body = inlineRows [ made; group ] flatten
                // A result or a stage after it that reads the groups whole (`gs.Count()`) is read as a subquery of the outer
                // rows (JoinStages); clauses only hold them in their rows (`new { <>h__TransparentIdentifier0, g }`).
                rewriteInnerGroups true inner innerKey (Expression.Lambda(body, outer, group)) after [ groups ] (fun made rowType innerKey result rest ->
                    let rowsType = typedefof<IEnumerable<_>>.MakeGenericType rowType
                    let pairType = typedefof<Tuple<_, _>>.MakeGenericType [| outer.Type; rowsType |]
                    let rows = Expression.Parameter(rowsType, "__rows")
                    let pair = Expression.Lambda(Expression.New(pairType.GetConstructor [| outer.Type; rowsType |], outer, rows), outer, rows)
                    let paired = Expression.Parameter(pairType, "__pair")
                    let collection = Expression.Lambda(Expression.Call(typeof<Enumerable>, "DefaultIfEmpty", [| rowType |], Expression.Property(paired, "Item2")), paired)
                    let row = result.Parameters.[1]
                    let flatten = Expression.Lambda(inlineRows [ Expression.Property(paired, "Item1"); row ] result, paired, row)
                    let types = m.GetGenericArguments()
                    let m = m.GetGenericMethodDefinition().MakeGenericMethod [| types.[0]; rowType; types.[2]; pairType |]
                    LinqStage.GroupJoin(m, made, outerKey, innerKey, Some pair) :: LinqStage.Explode(collection, Some flatten) :: rest)
            | _ -> None
        | _ -> None

    /// Whether the stages after a GroupBy are not what the fold of them into the grouping (GroupStages.slurp) knows:
    /// conditions and orders, then a selection.
    let isNeeded (stages: LinqStage list) : bool =
        let steps, rest = splitSteps stages
        let folds (stage: LinqStage) = match stage with LinqStage.Filter _ | LinqStage.Sort _ -> true | _ -> false
        match rest with
        | LinqStage.GroupPartitionSlice _ :: _ -> not steps.IsEmpty
        | LinqStage.Positional("Select", _) :: _ | LinqStage.Join(_, _, _, _, Some _) :: _ -> true
        // A key of several values, whole (`new { K = g.Key, .. }`), is an object to the stages after the selection, as is one
        // built in it (`new { g.Key, Of = new { N = g.Count() } }`).
        | LinqStage.Project l :: _ :: _ when
            tryExtractMemberBindings l.Body
            |> Option.defaultValue []
            |> List.exists (fun (_, value) -> not (ClrTypeHelper.IsScalarType value.Type) && (isKeyOf l.Parameters.[0] value || isBuilt value && not (holdsGroup l.Parameters.[0] l.Body))) -> true
        | LinqStage.Project l :: _ -> EntityPacking.isChoice l.Body && not (isElementOfGroup l.Body) || steps |> List.exists (folds >> not)
        | _ -> false

    /// Whether a selection holds the group for the stages after it (`new { g.Key, G = g }`, then `p.G.Count()`), which rows of
    /// the groups can read where the fold does not (a join after it). The fold is tried first: it knows query syntax's `let`.
    let carries (stages: LinqStage list) : bool =
        match splitSteps stages with
        | _, (LinqStage.Project _ as reader) :: after -> (tryCarry reader after).IsSome
        | _ -> false

    /// Whether the query ends with a selection that builds objects within its rows (`new { g.Key, Of = new { N = g.Count() } }`):
    /// what reads them next, a Sum for one, reads columns.
    let buildsObjects (stages: LinqStage list) : bool =
        match splitSteps stages with
        | _, [ LinqStage.Project l ] ->
            not (holdsGroup l.Parameters.[0] l.Body)
            && (EntityPacking.isChoice l.Body || tryExtractMemberBindings (ExpressionPatterns.unwrap l.Body) |> Option.defaultValue [] |> List.exists (snd >> isBuilt))
        | _ -> false

    /// What of a group a selection over it gives the methods and delegates of the caller's that is several values, `F(g.Select(x => x.Price).ToArray())`, with the methods' names.
    let private givenSeveral (l: LambdaExpression) : (string * Expression) list =
        let found = ResizeArray<string * Expression>()
        let given (name: string) (arguments: seq<Expression>) =
            for a in arguments do
                let a = ExpressionPatterns.unwrap a
                if isSequence a.Type && (isOfGroup l.Parameters.[0] a || isValueOfGroup l.Parameters.[0] a) then found.Add(name, a)
        { new ExpressionVisitor() with
            override _.VisitMethodCall call =
                if OperatorAndUdfTranslator.isUsersMethod call.Method || isOverRow call then given $"'{call.Method.Name}'" call.Arguments
                base.VisitMethodCall call
            override _.VisitInvocation call =
                given "A delegate" call.Arguments
                base.VisitInvocation call }.Visit l.Body |> ignore
        List.ofSeq found

    /// Why a method of the caller's is not called on what the first selection over the groups gives it: whole rows.
    let whyNotCalled (stages: LinqStage list) : string option =
        match splitSteps stages with
        | _, LinqStage.Project l :: _ ->
            givenSeveral l
            |> List.tryPick (fun (name, a) ->
                match ClrTypeHelper.TryGetEnumerableElementType a.Type with
                | null -> None
                | row when ClrTypeHelper.IsScalarType row || Kaminari.Sazanami.Data.Udf.UserFunctions.IsRecord row -> None
                | row -> Some $"{name} is given rows of a group, each a {ClrTypeHelper.NameOf row}, which the engine does not make: pass it the columns it reads, each by a Select (`g.Select(x => x.Price).ToArray()`)")
        | _ -> None

    /// Whether conditions or orders over the groups come before a selection, or one that gives a method of the caller's several values of a group.
    let isPossible (stages: LinqStage list) : bool =
        match splitSteps stages with
        | _ :: _, LinqStage.Project _ :: _ -> true
        | [], LinqStage.Project l :: _ -> CompilationScope.TryCurrent |> Option.exists (fun scope -> not scope.Backend.CallsBack) && not (givenSeveral l).IsEmpty
        | _ -> false

    let private mapLambda (f: LambdaExpression -> LambdaExpression) (stage: LinqStage) : LinqStage =
        match stage with
        | LinqStage.Filter l -> LinqStage.Filter(f l)
        | LinqStage.Sort(l, isDesc, nullsLast, breaksTies) -> LinqStage.Sort(f l, isDesc, nullsLast, breaksTies)
        | LinqStage.TakeWhile l -> LinqStage.TakeWhile(f l)
        | LinqStage.SkipWhile l -> LinqStage.SkipWhile(f l)
        | LinqStage.DistinctBy l -> LinqStage.DistinctBy(f l)
        | LinqStage.Positional(operator, l) -> LinqStage.Positional(operator, f l)
        | LinqStage.Project l -> LinqStage.Project(f l)
        | LinqStage.Join(m, inner, outerKey, innerKey, Some result) -> LinqStage.Join(m, inner, f outerKey, innerKey, Some(f result))
        | slice -> slice

    /// A row of the element alone, in a struct column.
    let rowOfElement (element: Expression) : Expression =
        HeldRow.make false [ element ]

    /// The stages after a selection of one element of each group, over a plan of such rows (rowOfElement): the members of the
    /// element become the columns of the rows. An element that is missing leaves a row of nulls, which is read as null.
    let overElements (continueWith: StageContinuation) (state: CompiledLogicalQuery) (body: Expression) (stages: LinqStage list) : CompiledLogicalQuery =
        let field (name: string) =
            ScalarExpr.Function(ScalarFunction.StructFieldByName, [ ScalarExpr.Column "Item1"; ScalarExpr.Literal(LiteralValue.String name) ], LogicalType.Unknown)
        let members = match RowLayout.Members body.Type with null -> [] | members -> [ for m in members -> m.Name, field m.Name ]
        // An entity none of whose members tells it keeps its presence: the struct's, null where it is missing.
        let members =
            if members.IsEmpty || not (EntityPacking.isUntold body.Type) then members
            else
                let presence = ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNotNull, ScalarExpr.Column "Item1"), ScalarExpr.Literal(LiteralValue.Bool true), ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Boolean))
                members @ [ ColumnResolver.presenceName (), presence ]
        if members.IsEmpty then
            CompilationScope.Current.FallbackReason <- Some $"The element {body} has no members."
            fallback state
        else
            continueWith { state with Plan = LogicalPlan.Project(state.Plan, members) } RowShape.Empty stages

    /// The stages over a row for each group, after the plan of these rows, with the parts given first. Error tells what
    /// does not translate.
    let private tryRows
        (continueWith: StageContinuation)
        (state: CompiledLogicalQuery)
        (rowShape: RowShape)
        (key: LambdaExpression)
        (element: LambdaExpression option)
        (first: ParameterExpression -> Expression list)
        (stages: LinqStage list)
        : Result<CompiledLogicalQuery, string> =
        let group = Expression.Parameter(typedefof<IGrouping<_, _>>.MakeGenericType(key.ReturnType, (element |> Option.map _.ReturnType |> Option.defaultValue key.Parameters.[0].Type)), "__group")
        let lifter = Lifter(key, group)
        for part in first group do lifter.PartOf part |> ignore
        let collect (l: LambdaExpression) =
            lifter.Collect l
            l
        for stage in stages do mapLambda collect stage |> ignore
        // A row has a column, whatever is read.
        if lifter.Parts.Count = 0 then
            keyParts key group |> Option.iter (List.head >> lifter.PartOf >> ignore)
        if lifter.Failure.IsSome then
            Error lifter.Failure.Value
        elif lifter.Parts.Count = 0 || lifter.Parts.Count > GroupRow.MaxParts then
            Error $"The steps over the groups read more than {GroupRow.MaxParts} values of a group. Select what is needed first: .Select(g => new {{ g.Key, Count = g.Count() }})."
        else
            let lifted = stages |> List.map (mapLambda lifter.Lift)
            // Without a lambda (`Take(3)` alone) no row type is made yet.
            let rowType = (lifter.Lift(Expression.Lambda(Expression.Constant 0, group)) |> ignore; lifter.RowType)
            let planOf (parts: (int * Expression) list) =
                let row = Expression.MemberInit(Expression.New rowType, parts |> List.map (fun (i, part) -> GroupRow.bind rowType i part))
                let fold: GroupFoldContext = { KeyLambda = key; ElemLambdaOpt = element; HavingPreds = []; SortStages = []; EarlierSorts = []; PreFilterLets = [] }
                buildUnifiedGroupByPlan false state.Plan fold row group.Name (ExpressionPatterns.unwrap >> isKeyOf group) rowShape
            let parts = lifter.Parts |> Seq.indexed |> List.ofSeq
            match planOf parts with
            | None ->
                let untranslated = parts |> List.tryFind (fun part -> (planOf [ part ]).IsNone) |> Option.map (fun (_, part) -> string part) |> Option.defaultValue "the grouping"
                Error $"A value the steps over the groups read is not translated: {untranslated}"
            | Some plan ->
                let reason = CompilationScope.Current.FallbackReason
                let result = continueWith { state with Plan = plan } RowShape.Empty lifted
                match result.Residual with
                | ClientResidual.None -> Ok result
                | ClientResidual.RowOps(op :: _) ->
                    CompilationScope.Current.FallbackReason <- reason
                    Error $"A step over the groups is not translated: {op.Lambda.Body}"
                | _ -> Error(CompilationScope.Current.FallbackReason |> Option.defaultValue "A step over the groups is not translated.")

    /// The rows of the groups the steps leave, group by group in the order of the steps, those of a group in their own
    /// order: the plan with its rows chosen and ordered, its columns and shape as they were.
    let tryChoose
        (continueWith: StageContinuation)
        (state: CompiledLogicalQuery)
        (rowShape: RowShape)
        (key: LambdaExpression)
        (element: LambdaExpression option)
        (steps: LinqStage list)
        : Result<CompiledLogicalQuery, string> =
        let keyParameter = key.Parameters.[0]
        let keys = tryExtractKeyScalars (StageContext.makeCtx rowShape keyParameter.Type keyParameter.Name state.Plan) key
        let partsOf (group: ParameterExpression) = keyParts key group |> Option.defaultValue []
        match keys with
        | Some keys ->
            tryRows continueWith state rowShape key element partsOf steps
            |> Result.bind (fun chosen ->
                // The parts of the key come first in a row.
                let parts = partsOf (Expression.Parameter(typedefof<IGrouping<_, _>>.MakeGenericType(key.ReturnType, keyParameter.Type), "g"))
                if parts.Length <> keys.Length then
                    Error $"The groups are made by a key that is not translated: {key.Body}"
                else
                    let scope = CompilationScope.Current
                    let columns = (SchemaInference.inferPlanSchema state.Plan).ColumnNames
                    let ofGroups = keys |> List.mapi (fun i _ -> scope.FreshName "group", ScalarExpr.Column $"Part{i + 1}")
                    let ofRows = keys |> List.map (fun key -> scope.FreshName "key", key)
                    let named (columns: (string * ScalarExpr) list) = columns |> List.map (fst >> ScalarExpr.Column)
                    let rows =
                        LogicalPlan.Join(
                            LogicalPlan.Project(chosen.Plan, ofGroups), LogicalPlan.WithColumns(state.Plan, ofRows), named ofGroups, named ofRows,
                            JoinKind.Inner, None, JoinKeyCoalescing.KeepBoth, true, true)
                    Ok { state with Plan = LogicalPlan.Project(rows, columns |> List.map (fun c -> c, ScalarExpr.Column c)) })
        | _ -> Error $"The groups are made by a key that is not translated: {key.Body}"

    /// Whether steps choose some of the groups. Steps that only order them leave every row to be fetched.
    let private chooses (steps: LinqStage list) = steps |> List.exists (function LinqStage.Sort _ | LinqStage.Reverse -> false | _ -> true)

    /// The rows of the groups that steps over the groups of the query's last stage choose, or None when the steps do not all
    /// run in the engine or choose none.
    let tryChosenGroups (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (grouping: LinqStage) (steps: LinqStage list) : CompiledLogicalQuery option =
        if chooses steps && List.forall isStep steps && state.Residual = ClientResidual.None then
            match CompositeKeys.writeOut rowShape grouping with
            | LinqStage.GroupByKey key -> tryChoose continueWith state rowShape key None steps |> Result.toOption
            | LinqStage.GroupByWithResult(key, element) when element.Parameters.Count = 1 ->
                tryChoose continueWith state rowShape key (Some element) steps |> Result.toOption
            | _ -> None
        else
            None

    /// The stages after a GroupBy that are steps over its groups, then what reads the groups: a selection, a join, or the
    /// rows of the groups chosen.
    let compile
        (continueWith: StageContinuation)
        (state: CompiledLogicalQuery)
        (rowShape: RowShape)
        (key: LambdaExpression)
        (element: LambdaExpression option)
        (stages: LinqStage list)
        : CompiledLogicalQuery =
        let steps, rest = splitSteps stages
        let refuse reason =
            CompilationScope.Current.FallbackReason <- Some reason
            fallback state
        match rest with
        | LinqStage.GroupPartitionSlice _ :: _ ->
            match tryChoose continueWith state rowShape key element steps with
            | Ok chosen -> continueWith chosen rowShape rest
            | Error reason -> refuse reason
        | LinqStage.Project l :: rest when isElementOfGroup l.Body ->
            match tryRows continueWith state rowShape key element (fun _ -> []) (steps @ [ LinqStage.Project(Expression.Lambda(rowOfElement l.Body, l.Parameters)) ]) with
            | Ok rows -> overElements continueWith rows l.Body rest
            | Error reason -> refuse reason
        | reader :: rest ->
            let reader, rest = tryCarry reader rest |> Option.defaultValue (reader, rest)
            match tryRows continueWith state rowShape key element (fun _ -> []) (steps @ [ reader ]) with
            | Ok result -> continueWith result result.RowShape rest
            | Error reason -> refuse reason
        | [] -> fallback state
