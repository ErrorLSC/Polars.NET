namespace Kaminari.Samidare.IR

open System
open System.Linq.Expressions
open Kaminari.Samidare


/// Continues compiling the remaining stages from a query state.
type internal StageContinuation = CompiledLogicalQuery -> RowShape -> LinqStage list -> CompiledLogicalQuery

/// What every stage handler of one compilation shares.
type internal StageEnv =
    {
        /// The sources the plan reads; a stage that reads another sequence registers it here.
        Sources: SourceRegistry
        /// Resolves a sequence expression (a join's inner side, a set operation's second operand, ...) to a plan.
        ResolveSequence: Expression -> LogicalPlan option
        /// Whether the query's elements are groups (IGrouping): its last stage is the one that makes them, and the plan's
        /// rows are the rows to group, which the materialization does.
        IsGrouping: bool
    }

/// Shared steps of the stage handlers: giving up to LINQ-to-Objects, appending client row operations, and
/// building translation contexts over a plan.
module internal StageContext =

    /// Hands the rest of the pipeline to LINQ-to-Objects.
    let fallback (state: CompiledLogicalQuery) : CompiledLogicalQuery =
        { state with Residual = ClientResidual.LinqToObjects }

    /// Appends a client row operation. The first one ends the native plan, whose rows are then
    /// materialized as the operation's input type, so the entities of the join scopes still in effect
    /// are packed into struct columns first.
    let appendClientOp (rowShape: RowShape) (op: ClientRowOp) (state: CompiledLogicalQuery) : CompiledLogicalQuery =
        match state.Residual with
        | ClientResidual.None ->
            match EntityPacking.packRow rowShape state.Plan op.Lambda.Parameters.[0].Type with
            | RowPacking.NotNeeded -> { state with Residual = ClientResidual.RowOps [ op ] }
            | RowPacking.Packed plan -> { state with Plan = plan; Residual = ClientResidual.RowOps [ op ] }
            | RowPacking.Unresolvable members ->
                if CompilationScope.Current.FallbackReason.IsNone then
                    CompilationScope.Current.FallbackReason <-
                        Some
                            $"""A step run in .NET ({op.Lambda}) reads members of its rows ({String.concat ", " members}) that the engine does not hold as columns (a value made by a .NET callback, such as a list built in the query): read them in the selection after it, or insert '.AsEnumerable()' / '.AsSeq()' before the step."""
                fallback state
        | ClientResidual.RowOps ops -> { state with Residual = ClientResidual.RowOps(ops @ [ op ]) }
        | ClientResidual.LinqToObjects -> state

    /// Whether a lambda reads the row of a query around this one, which a step on the client does not have.
    let private readsRowAround (lam: LambdaExpression) = not (ExpressionPatterns.freeParameters lam).IsEmpty

    let private refuseRowAround (lam: LambdaExpression) (state: CompiledLogicalQuery) =
        CompilationScope.Current.FallbackReason <- Some $"A step that reads the row of a query around it is not translated: {lam.Body}"
        fallback state

    let clientFilter (rowShape: RowShape) (lam: LambdaExpression) (state: CompiledLogicalQuery) : CompiledLogicalQuery =
        if readsRowAround lam then refuseRowAround lam state
        else appendClientOp rowShape (ClientRowOp.Filter(PipelineStageParser.compileClientPredicate lam, lam)) state

    let clientMap (rowShape: RowShape) (lam: LambdaExpression) (state: CompiledLogicalQuery) : CompiledLogicalQuery =
        if readsRowAround lam then refuseRowAround lam state
        else appendClientOp rowShape (ClientRowOp.Map(PipelineStageParser.compileToBoxedFunc lam, lam)) state

    /// Splits a join result selector `(o, i) => body` that cannot be projected natively into a transparent
    /// `(o, i) => (o, i)` join followed by `t => body[o := t.Item1, i := t.Item2]`. The projection stage then
    /// runs it natively where it can and as a client map otherwise, instead of the selector being dropped. A lambda over a
    /// row and its position splits alike.
    let splitResultSelector (resSel: LambdaExpression) : LambdaExpression * LambdaExpression =
        let o, i = resSel.Parameters.[0], resSel.Parameters.[1]
        let tupleType = typedefof<ValueTuple<_, _>>.MakeGenericType(o.Type, i.Type)
        let tupleSel = Expression.Lambda(Expression.New(tupleType.GetConstructor([| o.Type; i.Type |]), o, i), [| o; i |])
        let row = Expression.Parameter(tupleType, "__joinRow")
        let item1 = Expression.Field(row, "Item1") :> Expression
        let item2 = Expression.Field(row, "Item2") :> Expression
        let body =
            { new ExpressionVisitor() with
                override _.VisitParameter(p: ParameterExpression) =
                    if obj.ReferenceEquals(p, o) then item1
                    elif obj.ReferenceEquals(p, i) then item2
                    else p :> Expression
            }.Visit(resSel.Body)
        tupleSel, Expression.Lambda(body, [| row |])

    /// The stages over rows that hold a whole group (`new { g, x }`, which query syntax keeps for its later clauses) written
    /// over what `row` is made of: each lambda with the row's parts in its place, up to the selection that drops the group.
    /// `finish` makes a lambda of such a body, or None when the body still needs the group; so does the result when no
    /// selection drops it.
    let writeOverParts (finish: Expression -> LambdaExpression option) (row: Expression) (stages: LinqStage list) : LinqStage list option =
        let rec write (finish: Expression -> LambdaExpression option) (row: Expression) (stages: LinqStage list) =
            let over (l: LambdaExpression) = finish (inlineRows [ row ] l)
            /// A lambda over the row and another value, which stays.
            let beside (l: LambdaExpression) =
                finish (inlineRows [ row; l.Parameters.[1] ] l) |> Option.map (fun written -> Expression.Lambda(written.Body, written.Parameters.[0], l.Parameters.[1]))
            let andRest rest stage = write finish row rest |> Option.map (fun rest -> stage :: rest)
            /// A stage that puts each row beside one of another sequence. Where its result still holds the group, the rows
            /// are pairs, which the stages after it read.
            let paired (result: LambdaExpression) (rest: LinqStage list) (stage: LambdaExpression -> LinqStage) =
                match beside result with
                | Some result -> Some(stage result :: rest)
                | None ->
                    finish (Expression.Constant 0)
                    |> Option.bind (fun ofRow ->
                        let made, other = ofRow.Parameters.[0], result.Parameters.[1]
                        let pairType = typedefof<ValueTuple<_, _>>.MakeGenericType(made.Type, other.Type)
                        let pair = Expression.Parameter(pairType, "__pair")
                        let finishPair (body: Expression) =
                            finish body
                            |> Option.map (fun l ->
                                let body =
                                    { new ExpressionVisitor() with
                                        override _.VisitParameter p =
                                            if obj.ReferenceEquals(p, l.Parameters.[0]) then Expression.Field(pair, "Item1")
                                            elif obj.ReferenceEquals(p, other) then Expression.Field(pair, "Item2")
                                            else p }.Visit l.Body
                                Expression.Lambda(body, pair))
                        write finishPair (inlineRows [ row; other ] result) rest
                        |> Option.map (fun rest -> stage (Expression.Lambda(Expression.New(pairType.GetConstructor [| made.Type; other.Type |], made, other), made, other)) :: rest))
            match stages with
            | LinqStage.Project l :: rest when l.Parameters.Count = 1 ->
                match over l with
                | Some l -> Some(LinqStage.Project l :: rest)
                | None -> write finish (inlineRows [ row ] l) rest
            | LinqStage.Filter l :: rest when l.Parameters.Count = 1 -> over l |> Option.bind (LinqStage.Filter >> andRest rest)
            | LinqStage.TakeWhile l :: rest -> over l |> Option.bind (LinqStage.TakeWhile >> andRest rest)
            | LinqStage.SkipWhile l :: rest -> over l |> Option.bind (LinqStage.SkipWhile >> andRest rest)
            | LinqStage.DistinctBy l :: rest -> over l |> Option.bind (LinqStage.DistinctBy >> andRest rest)
            | LinqStage.Sort(l, isDesc, nullsLast, breaksTies) :: rest -> over l |> Option.bind (fun l -> andRest rest (LinqStage.Sort(l, isDesc, nullsLast, breaksTies)))
            | LinqStage.Positional("Select", l) :: rest -> beside l |> Option.map (fun l -> LinqStage.Positional("Select", l) :: rest)
            | LinqStage.Positional(operator, l) :: rest -> beside l |> Option.bind (fun l -> andRest rest (LinqStage.Positional(operator, l)))
            | (LinqStage.Take _ | LinqStage.Skip _ | LinqStage.TakeLast _ | LinqStage.SkipLast _ | LinqStage.Reverse as slice) :: rest -> andRest rest slice
            // A grouping whose elements are chosen: `group x by x.Name`.
            | LinqStage.GroupByWithResult(key, element) :: rest when element.Parameters.Count = 1 ->
                Option.map2 (fun key element -> LinqStage.GroupByWithResult(key, element) :: rest) (over key) (over element)
            | LinqStage.GroupByWithElementAndResult(key, element, result) :: rest ->
                Option.map2 (fun key element -> LinqStage.GroupByWithElementAndResult(key, element, result) :: rest) (over key) (over element)
            | LinqStage.Join(m, inner, outerKey, innerKey, Some result) :: rest ->
                over outerKey |> Option.bind (fun outerKey -> paired result rest (fun result -> LinqStage.Join(m, inner, outerKey, innerKey, Some result)))
            | LinqStage.GroupJoin(m, inner, outerKey, innerKey, Some result) :: rest ->
                over outerKey |> Option.bind (fun outerKey -> paired result rest (fun result -> LinqStage.GroupJoin(m, inner, outerKey, innerKey, Some result)))
            | LinqStage.CrossJoin(inner, Some result) :: rest -> paired result rest (fun result -> LinqStage.CrossJoin(inner, Some result))
            | LinqStage.Lateral(sequence, keepsUnmatched, None, Some result) :: rest ->
                over sequence |> Option.bind (fun sequence -> paired result rest (fun result -> LinqStage.Lateral(sequence, keepsUnmatched, None, Some result)))
            // The rows of another query alone: the row, and the group it holds, are gone after it.
            | LinqStage.Lateral(sequence, keepsUnmatched, unmatched, None) :: rest ->
                over sequence |> Option.map (fun sequence -> LinqStage.Lateral(sequence, keepsUnmatched, unmatched, None) :: rest)
            | LinqStage.Explode(collection, result) :: rest ->
                let elements = inlineRows [ row ] collection
                // The elements of the group the row holds (`from b in t.g`).
                let elements = if isGroupingType elements.Type then Expression.Call(typeof<System.Linq.Enumerable>, "AsEnumerable", [| elements.Type.GetGenericArguments().[1] |], elements) :> Expression else elements
                finish elements
                |> Option.bind (fun collection ->
                    let stage (result: LambdaExpression option) =
                        match PipelineStageParser.tryLateral collection with
                        | Some(sequence, keepsUnmatched, unmatched) -> LinqStage.Lateral(sequence, keepsUnmatched, unmatched, result)
                        | None -> LinqStage.Explode(collection, result)
                    match result with
                    | Some result -> paired result rest (Some >> stage)
                    | None -> Some(stage None :: rest))
            | LinqStage.Unpivot(items, result) :: rest ->
                over items
                |> Option.bind (fun items ->
                    match result with
                    | Some result -> paired result rest (fun result -> LinqStage.Unpivot(items, Some result))
                    | None -> Some(LinqStage.Unpivot(items, None) :: rest))
            | _ -> None
        write finish row stages

    /// A translation context for a lambda parameter of type `t` over the rows of `plan`.
    let makeCtx (rowShape: RowShape) (t: Type) (pName: string) (plan: LogicalPlan) =
        let cols = (SchemaInference.inferPlanSchema plan).ColumnNames
        PipelineStageParser.createContextWithScopeAndCols rowShape t cols pName

    /// For a lambda body holding a subquery: translates with subqueries allowed, builds the node that holds them,
    /// and replaces them with the Decorrelation pass. None when the body holds no subquery, or a part does not
    /// translate or decorrelate: the caller then takes its other path (a client step).
    let tryWithSubqueries (body: Expression) (translate: unit -> 'T option) (build: 'T -> LogicalPlan) : LogicalPlan option =
        if not (SubqueryPatterns.containsSubquery body) then
            None
        else
            let scope = CompilationScope.Current
            let saved = scope.AllowSubqueries
            let evaluatedBefore = scope.EvaluatedAtCompile
            scope.AllowSubqueries <- true
            let translated =
                try
                    translate ()
                finally
                    scope.AllowSubqueries <- saved
            translated
            |> Option.bind (fun t ->
                let node = build t
                if LogicalPlanOps.containsSubqueries node then
                    let options: Passes.Decorrelation.Options =
                        { Fresh = scope.FreshName; SupportsAssertions = scope.Backend.SupportsAssertions; CanonicalSlot = Passes.Decorrelation.slotsAlike (fun () -> match scope.Sources with Some sources -> sources () | None -> [||]) }
                    match Passes.Decorrelation.tryNode options node with
                    | Ok plan -> Some plan
                    | Error _ -> None
                // A subquery evaluated while compiling (design Qc) left a literal: the node is final.
                elif scope.EvaluatedAtCompile && not evaluatedBefore then
                    Some node
                // A body that only looked like it held a subquery (a sequence method of another kind): the usual path.
                else
                    None)
