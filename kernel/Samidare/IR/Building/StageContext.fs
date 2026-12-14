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
            | RowPacking.Unresolvable -> fallback state
        | ClientResidual.RowOps ops -> { state with Residual = ClientResidual.RowOps(ops @ [ op ]) }
        | ClientResidual.LinqToObjects -> state

    let clientFilter (rowShape: RowShape) (lam: LambdaExpression) (state: CompiledLogicalQuery) : CompiledLogicalQuery =
        appendClientOp rowShape (ClientRowOp.Filter(PipelineStageParser.compileClientPredicate lam, lam)) state

    let clientMap (rowShape: RowShape) (lam: LambdaExpression) (state: CompiledLogicalQuery) : CompiledLogicalQuery =
        appendClientOp rowShape (ClientRowOp.Map(PipelineStageParser.compileToBoxedFunc lam, lam)) state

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

    /// The body of `l` with its parameters replaced by values: a member read from a row built in place (`new { g, x }.x`, at
    /// any depth, as each `let` of query syntax wraps the row again) is that member's value.
    let inlineRows (values: Expression list) (l: LambdaExpression) : Expression =
        let values = Seq.zip l.Parameters values |> List.ofSeq
        { new ExpressionVisitor() with
            override this.VisitParameter p =
                values |> List.tryPick (fun (parameter, value) -> if obj.ReferenceEquals(parameter, p) then Some value else None) |> Option.defaultValue p
            override this.VisitMember node =
                let target = this.Visit node.Expression
                let member' =
                    match target with
                    | :? NewExpression | :? MemberInitExpression ->
                        PipelineStageParser.tryExtractMemberBindings target |> Option.bind (List.tryFind (fun (name, _) -> name = node.Member.Name))
                    | _ -> None
                match member' with
                | Some(_, value) -> value
                | None -> node.Update target }.Visit l.Body

    /// The stages over rows that hold a whole group (`new { g, x }`, which query syntax keeps for its later clauses) written
    /// over what `row` is made of: each lambda with the row's parts in its place, up to the selection that drops the group.
    /// `finish` makes a lambda of such a body, or None when the body still needs the group; so does the result when no
    /// selection drops it.
    let writeOverParts (finish: Expression -> LambdaExpression option) (row: Expression) (stages: LinqStage list) : LinqStage list option =
        let rec write (row: Expression) (stages: LinqStage list) =
            let over (l: LambdaExpression) = inlineRows [ row ] l
            let andRest rest stage = write row rest |> Option.map (fun rest -> stage :: rest)
            match stages with
            | LinqStage.Project l :: rest when l.Parameters.Count = 1 ->
                let body = over l
                match finish body with
                | Some l -> Some(LinqStage.Project l :: rest)
                | None -> write body rest
            | LinqStage.Filter l :: rest when l.Parameters.Count = 1 -> finish (over l) |> Option.bind (fun l -> andRest rest (LinqStage.Filter l))
            | LinqStage.Sort(l, isDesc, nullsLast, breaksTies) :: rest -> finish (over l) |> Option.bind (fun l -> andRest rest (LinqStage.Sort(l, isDesc, nullsLast, breaksTies)))
            | (LinqStage.Take _ | LinqStage.Skip _ | LinqStage.TakeLast _ | LinqStage.SkipLast _ | LinqStage.Reverse as slice) :: rest -> andRest rest slice
            | _ -> None
        write row stages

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
                        { Fresh = scope.FreshName; SupportsAssertions = scope.Backend.SupportsAssertions }
                    match Passes.Decorrelation.tryNode options node with
                    | Ok plan -> Some plan
                    | Error _ -> None
                // A subquery evaluated while compiling (design Qc) left a literal: the node is final.
                elif scope.EvaluatedAtCompile && not evaluatedBefore then
                    Some node
                // A body that only looked like it held a subquery (a sequence method of another kind): the usual path.
                else
                    None)
