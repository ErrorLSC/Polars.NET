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

/// The row that stands for a group while steps over groups run in the engine: the values the steps read of it, each in a
/// column. Only lambdas are written over it; no row is ever made.
[<AllowNullLiteral>]
type internal GroupRow<'T1, 'T2, 'T3, 'T4, 'T5, 'T6, 'T7, 'T8, 'T9, 'T10, 'T11, 'T12, 'T13, 'T14, 'T15, 'T16>() =
    member val Part1 = Unchecked.defaultof<'T1> with get, set
    member val Part2 = Unchecked.defaultof<'T2> with get, set
    member val Part3 = Unchecked.defaultof<'T3> with get, set
    member val Part4 = Unchecked.defaultof<'T4> with get, set
    member val Part5 = Unchecked.defaultof<'T5> with get, set
    member val Part6 = Unchecked.defaultof<'T6> with get, set
    member val Part7 = Unchecked.defaultof<'T7> with get, set
    member val Part8 = Unchecked.defaultof<'T8> with get, set
    member val Part9 = Unchecked.defaultof<'T9> with get, set
    member val Part10 = Unchecked.defaultof<'T10> with get, set
    member val Part11 = Unchecked.defaultof<'T11> with get, set
    member val Part12 = Unchecked.defaultof<'T12> with get, set
    member val Part13 = Unchecked.defaultof<'T13> with get, set
    member val Part14 = Unchecked.defaultof<'T14> with get, set
    member val Part15 = Unchecked.defaultof<'T15> with get, set
    member val Part16 = Unchecked.defaultof<'T16> with get, set

/// Steps over the groups of a GroupBy (`groups.OrderByDescending(g => g.Count()).Take(10)`) over one row for each group
/// instead, which holds what the steps read: parts of the key and aggregates. The steps run in their order, as over any
/// rows; then a selection makes the result of these rows, or the rows of the groups chosen are fetched.
module internal GroupRows =

    [<Literal>]
    let private MaxParts = 16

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

    /// What a call or a member is of: the object, or the first argument of a static method.
    let private targetOf (e: Expression) : Expression option =
        match e with
        | :? MethodCallExpression as call when not (isNull call.Object) -> Some call.Object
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

    /// Whether `e` is one value read of the group's elements: an aggregate, a list of them, or a member of one of them
    /// (`g.First().Name`).
    let rec private isValueOfGroup (group: ParameterExpression) (e: Expression) =
        not (isLazySequence e.Type)
        && not (isKeyOf group e)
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
                let types = [| for i in 0 .. MaxParts - 1 -> if i < parts.Count then parts.[i].Type else typeof<bool> |]
                row <- Expression.Parameter(typedefof<GroupRow<_, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _>>.MakeGenericType types, "__groupRow")
            Expression.Lambda(this.Write(l, true), Seq.append [ row ] (Seq.skip 1 l.Parameters))

        member _.RowType = row.Type

        member private this.Write(l: LambdaExpression, replace: bool) : Expression =
            let body =
                { new ExpressionVisitor() with
                    override _.VisitParameter p = if obj.ReferenceEquals(p, l.Parameters.[0]) then group else p }.Visit l.Body
            let part (e: Expression) =
                let place = this.PartOf e
                if replace then Expression.Property(row, $"Part{place + 1}") :> Expression else e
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
                        failure <- Some $"The group is read whole in {l.Body}."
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

    /// A reader whose result holds the group whole (`(g, z) => new { g, z }` of a join, `g => new { g.Key, G = g }`), and the
    /// stages after it that read the group in its rows (`p.g.Count()`), up to the selection that drops it: the result made of
    /// the values of the group these stages read (its key, aggregates) beside the reader's other values, which the stages
    /// then read as members, made before the join, once a group. None where a stage reads the group whole (`select p.g`,
    /// `from x in p.g`); a value that reads another row (`p.g.Count(x => x.V > p.z.V)`) is no value of the group alone,
    /// which the lifting of the reader's result refuses.
    let private tryCarry (reader: LinqStage) (rest: LinqStage list) : (LinqStage * LinqStage list) option =
        let carry (result: LambdaExpression) (remake: LambdaExpression -> LinqStage) =
            let group = result.Parameters.[0]
            let others = List.ofSeq (Seq.skip 1 result.Parameters)
            let values = ResizeArray<Expression>()
            let mutable isFrozen = false
            let placeOf (e: Expression) =
                match values.FindIndex(fun known -> known.Type = e.Type && ExpressionEqualityComparer.Instance.Equals(known, e)) with
                | -1 when not isFrozen ->
                    values.Add e
                    Some(values.Count - 1)
                | -1 -> None
                | known -> Some known
            let isValue (e: Expression) = isKeyOf group e || isValueOfGroup group e
            // The body with each value of the group in its place and the other values of the result as `other` gives them;
            // None where it still reads the group.
            let write (place: int -> Expression -> Expression) (other: int -> Expression) (body: Expression) =
                let mutable isKnown = true
                let written =
                    { new ExpressionVisitor() with
                        override _.Visit node =
                            if isNull node || not (isValue node) then
                                base.Visit node
                            else
                                match placeOf node with
                                | Some i -> place i node
                                | None ->
                                    isKnown <- false
                                    node
                        override _.VisitParameter p =
                            match others |> List.tryFindIndex (fun o -> obj.ReferenceEquals(o, p)) with
                            | Some i -> other i
                            | None -> p }.Visit body
                if isKnown && not (FSharpAst.referencesParameter group written) then Some written else None
            // First the values the stages read; then the stages over the row made of them.
            let collect (body: Expression) =
                write (fun i e -> Expression.Parameter(e.Type, $"__carried{i}")) (fun i -> others.[i]) body
                |> Option.map (fun body -> Expression.Lambda(body, Expression.Parameter(typeof<obj>, "__carriedRow")))
            match writeOverParts collect result.Body rest with
            | None -> None
            | Some _ ->
                isFrozen <- true
                let held = [ yield! others |> List.map (fun o -> o :> Expression); yield! values ]
                let types = [| for e in held -> e.Type |]
                if types.Length > 17 then
                    None
                else
                    let isTuple = types.Length <= 7
                    let rowType =
                        if isTuple then Type.GetType($"System.ValueTuple`{types.Length}").MakeGenericType types
                        else typedefof<GroupTransparentIdentifier<_, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _>>.MakeGenericType(Array.append types (Array.create (17 - types.Length) typeof<bool>))
                    let made = Expression.Parameter(rowType, "__carried")
                    let item (i: int) = memberNamed made $"Item{i + 1}" :> Expression
                    let over (body: Expression) =
                        write (fun i _ -> item (others.Length + i)) item body |> Option.map (fun body -> Expression.Lambda(body, made))
                    let make: Expression =
                        if isTuple then
                            Expression.New(rowType.GetConstructor types, held)
                        else
                            let flags = BindingFlags.Instance ||| BindingFlags.Public ||| BindingFlags.NonPublic
                            Expression.MemberInit(Expression.New rowType, held |> List.mapi (fun i value -> Expression.Bind(rowType.GetProperty($"Item{i + 1}", flags), value) :> MemberBinding))
                    writeOverParts over result.Body rest
                    |> Option.map (fun rest -> remake (Expression.Lambda(make, result.Parameters)), rest)
        match reader with
        | LinqStage.Join(m, inner, outerKey, innerKey, Some result) when holdsGroup result.Parameters.[0] result.Body ->
            carry result (fun result -> LinqStage.Join(m, inner, outerKey, innerKey, Some result))
        | LinqStage.Project l when l.Parameters.Count = 1 && holdsGroup l.Parameters.[0] l.Body -> carry l LinqStage.Project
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

    /// Whether conditions or orders over the groups come before a selection.
    let isPossible (stages: LinqStage list) : bool =
        match splitSteps stages with
        | _ :: _, LinqStage.Project _ :: _ -> true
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
        Expression.New(typedefof<ValueTuple<_>>.MakeGenericType(element.Type).GetConstructor [| element.Type |], element)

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
        elif lifter.Parts.Count = 0 || lifter.Parts.Count > MaxParts then
            Error $"The steps over the groups read more than {MaxParts} values of a group. Select what is needed first: .Select(g => new {{ g.Key, Count = g.Count() }})."
        else
            let lifted = stages |> List.map (mapLambda lifter.Lift)
            // Without a lambda (`Take(3)` alone) no row type is made yet.
            let rowType = (lifter.Lift(Expression.Lambda(Expression.Constant 0, group)) |> ignore; lifter.RowType)
            let memberOf (i: int) = rowType.GetProperty($"Part{i + 1}", BindingFlags.Instance ||| BindingFlags.Public ||| BindingFlags.NonPublic)
            let planOf (parts: (int * Expression) list) =
                let row = Expression.MemberInit(Expression.New rowType, parts |> List.map (fun (i, part) -> Expression.Bind(memberOf i, part) :> MemberBinding))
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
