namespace Kaminari.Samidare.IR.Passes

open System
open Kaminari.Samidare.IR

/// Replaces subqueries (`ScalarExpr.Subquery`, SEMANTICS.md "Subqueries") by joins. It runs on a frontend's plan
/// before the optimizer, which never sees a subquery.
///
/// A subquery's plan is first stripped of its correlation: the conjuncts of its filters that read the subquery's
/// OuterColumns are pulled up to its root, through filters and row-local projections, and sorted into equi keys
/// (`inner = outer` with `Eq` or `EqMissing`), conditions on the outer row alone, and theta conditions (both rows).
/// Where they cannot be pulled (a projection or a subquery inside reads the outer row), the outer row goes in instead
/// (the dependent join of Neumann and Kemper's "Unnesting Arbitrary Queries"): the distinct values of the outer columns
/// the subquery reads are joined to its rows, so that each row holds the outer values it is for, and the correlation is
/// equality with them, a null with a null. Where one of them is a list or a map, the outer rows are numbered instead, and
/// each stands for itself: the correlation is the number, and no list is hashed (the numbered rows are read twice, and
/// shared, as those of theta conditions: CommonSubplanSharing).
///
/// Subqueries nest to any depth, and the outermost goes first: once its rows no longer read its outer row, a subquery
/// inside them reads the rows that hold it and no others, and is replaced in turn. A condition of the outer row thus
/// never ends up below a join that an inner subquery became.
/// Then:
/// - A filter conjunct that is `[Not] Exists` or `[Not] In` (positive, or with `nullsEqual`) with equi keys and
///   nothing else becomes a semi or anti join.
/// - Every other subquery is attached to the outer rows as a column by a left join, which keeps every outer row
///   once and in order. Its aggregates are grouped by the equi keys (with theta conditions, by the outer row's
///   index after joining the rows), unmatched rows get each aggregate's value over no rows, and the subquery's own
///   expression over them (scaling, a count check, ...) is evaluated above the join, where the enclosing expression
///   reads it unchanged. A condition on the outer row alone selects between that value and its value over no rows.
///   Exists is a count above zero; In is an Exists with its target as one more key. SQL's In (without `nullsEqual`)
///   as a value is that match, then whether the subquery has rows and whether it gives a null (true, false or null).
/// - Subqueries of one node over the same rows and correlation share one grouping and one join.
/// - Subqueries in aggregates' arguments or grouping keys are evaluated per input row, below the grouping.
/// A lateral join (`LogicalPlan.Lateral`) is stripped the same way and becomes an inner or a left join of its rows on
/// the equi keys; theta conditions filter the pairs of an inner one.
/// An operator over several rows above the correlation (a limit, a distinct, a grouping, a window) runs for each value of
/// the inner sides of its equalities apart, or for each combination of outer values (`perPartition`).
/// Anything else (correlation under a full or as-of join, grouping sets, an unpivot) is reported as unsupported, never
/// guessed: the frontend then evaluates that part otherwise.
module internal Decorrelation =

    type Options =
        {
            /// A fresh column name with the given hint, unique within the compilation and the same on every
            /// compilation of the same query.
            Fresh: string -> string
            /// Whether the backend can raise (AssertCount): a scalar subquery that is not an aggregate needs it to
            /// fail on several rows.
            SupportsAssertions: bool
            /// The first slot reading the same table as a slot: two scans of these read the same rows.
            CanonicalSlot: int -> int
        }

    /// The first of the sources (as they are when asked) that reads the same table as each slot.
    let slotsAlike (sources: unit -> SourceBinding array) : int -> int =
        fun slot ->
            let all = sources ()
            let identity (binding: SourceBinding) =
                match binding with
                | SourceBinding.Table table -> box table
                | SourceBinding.InMemory(rows, _) -> box rows
            if slot < 0 || slot >= all.Length then slot
            else all |> Array.findIndex (fun b -> obj.ReferenceEquals(identity b, identity all.[slot]))

    exception private Unsupported of string

    let private unsupported (message: string) = raise (Unsupported message)

    // =========================================================================
    // Expression helpers
    // =========================================================================

    let private mapChildren = ScalarExprOps.mapChildren

    let rec private conjuncts (expr: ScalarExpr) : ScalarExpr list =
        match expr with
        | ScalarExpr.Binary(BinaryOp.And, l, r) -> conjuncts l @ conjuncts r
        | other -> [ other ]

    let private conjoin (exprs: ScalarExpr list) : ScalarExpr option =
        match exprs with
        | [] -> None
        | first :: rest -> Some(rest |> List.fold (fun acc e -> ScalarExpr.Binary(BinaryOp.And, acc, e)) first)

    /// Whether the expression reads an OuterColumn of `scope`, also inside the plans of the subqueries it embeds.
    let rec private reads (scope: int) (expr: ScalarExpr) : bool =
        match expr with
        | ScalarExpr.OuterColumn(s, _, _) -> s = scope
        | ScalarExpr.Subquery(_, plan, _) when not (LogicalPlanOps.outerColumns scope plan).IsEmpty -> true
        | _ -> ScalarExprOps.children expr |> List.exists (reads scope)

    /// Whether the expression reads any OuterColumn (or embeds a subquery, which this pass has not replaced).
    let rec private readsAnyOuter (expr: ScalarExpr) : bool =
        match expr with
        | ScalarExpr.OuterColumn _
        | ScalarExpr.Subquery _ -> true
        | _ -> ScalarExprOps.children expr |> List.exists readsAnyOuter

    /// The OuterColumns of `scope` as columns of the holding row.
    let rec private outerAsColumns (scope: int) (expr: ScalarExpr) : ScalarExpr =
        match expr with
        | ScalarExpr.OuterColumn(s, name, _) when s = scope -> ScalarExpr.Column name
        | _ -> mapChildren (outerAsColumns scope) expr

    let rec private collectAggregations (expr: ScalarExpr) : ScalarExpr list =
        match expr with
        | ScalarExpr.Aggregation _ -> [ expr ]
        | ScalarExprOps.OverItems list -> collectAggregations list
        | _ -> ScalarExprOps.children expr |> List.collect collectAggregations

    let rec private replaceAggregations (replace: ScalarExpr -> ScalarExpr) (expr: ScalarExpr) : ScalarExpr =
        match expr with
        | ScalarExpr.Aggregation _ -> replace expr
        | ScalarExprOps.OverItems list -> mapChildren (fun part -> if obj.ReferenceEquals(part, list) then replaceAggregations replace part else part) expr
        | _ -> mapChildren (replaceAggregations replace) expr

    let rec private replaceSubqueries (replace: int -> ScalarExpr option) (expr: ScalarExpr) : ScalarExpr =
        match expr with
        | ScalarExpr.Subquery(scope, _, _) ->
            match replace scope with
            | Some replacement -> replacement
            | None -> expr
        | _ -> mapChildren (replaceSubqueries replace) expr

    let private zeroOf (t: LogicalType) : ScalarExpr =
        match t with
        | LogicalType.Arrow arrow ->
            match arrow with
            | :? Apache.Arrow.Types.Int8Type -> ScalarExpr.Literal(LiteralValue.Int8 0y)
            | :? Apache.Arrow.Types.Int16Type -> ScalarExpr.Literal(LiteralValue.Int16 0s)
            | :? Apache.Arrow.Types.Int32Type -> ScalarExpr.Literal(LiteralValue.Int32 0)
            | :? Apache.Arrow.Types.Int64Type -> ScalarExpr.Literal(LiteralValue.Int64 0L)
            | :? Apache.Arrow.Types.UInt8Type -> ScalarExpr.Literal(LiteralValue.UInt8 0uy)
            | :? Apache.Arrow.Types.UInt16Type -> ScalarExpr.Literal(LiteralValue.UInt16 0us)
            | :? Apache.Arrow.Types.UInt32Type -> ScalarExpr.Literal(LiteralValue.UInt32 0u)
            | :? Apache.Arrow.Types.UInt64Type -> ScalarExpr.Literal(LiteralValue.UInt64 0UL)
            | :? Apache.Arrow.Types.HalfFloatType -> ScalarExpr.Literal(LiteralValue.Float16 Half.Zero)
            | :? Apache.Arrow.Types.FloatType -> ScalarExpr.Literal(LiteralValue.Float32 0.0f)
            | :? Apache.Arrow.Types.DoubleType -> ScalarExpr.Literal(LiteralValue.Float64 0.0)
            | :? Apache.Arrow.Types.Decimal128Type
            | :? Apache.Arrow.Types.Decimal256Type -> ScalarExpr.Literal(LiteralValue.Decimal 0m)
            | _ -> ScalarExpr.Literal(LiteralValue.Int32 0)
        | _ -> ScalarExpr.Literal(LiteralValue.Int32 0)

    /// An aggregate's value over no rows, where it is not null (SEMANTICS.md, "Aggregates skip nulls").
    let private emptyValue (aggregation: ScalarExpr) (aggregateType: LogicalType) : ScalarExpr option =
        match aggregation with
        | ScalarExpr.Aggregation((AggKind.Len | AggKind.Count), _, _) -> Some(ScalarExpr.Literal(LiteralValue.UInt32 0u))
        | ScalarExpr.Aggregation(AggKind.Sum, _, _) -> Some(zeroOf aggregateType)
        | ScalarExpr.Aggregation(AggKind.List, _, _) ->
            let element =
                match aggregateType with
                | LogicalType.ListOf element -> element
                | other -> other
            Some(ScalarExpr.Literal(LiteralValue.EmptyList element))
        | _ -> None

    // =========================================================================
    // Pulling the correlation up
    // =========================================================================

    /// Whether the expression's value for a row depends on the other rows of its node. A subquery's does not (its
    /// target's may): it is evaluated for that row alone.
    let private readsOtherRows (expr: ScalarExpr) : bool =
        let rec targets (e: ScalarExpr) =
            match e with
            | ScalarExpr.Subquery(_, _, SubqueryKind.In(target, _)) -> target :: targets target
            | _ -> ScalarExprOps.children e |> List.collect targets
        let plain (e: ScalarExpr) = replaceSubqueries (fun _ -> Some(ScalarExpr.Literal(LiteralValue.Bool true))) e
        (expr :: targets expr) |> List.exists (plain >> ScalarExprOps.dependsOnOtherRows)

    /// Whether evaluating the plan may fail the query.
    let private planRaises (plan: LogicalPlan) : bool =
        plan
        |> LogicalPlanOps.sharedOnce (fun planRaises plan ->
            LogicalPlanOps.expressionsOf plan |> List.exists (fun e -> ScalarExprOps.raises e || ScalarExprOps.subqueries e |> List.exists (fun (_, p, _) -> planRaises p))
            || LogicalPlanOps.perRowPlans plan |> List.exists (snd >> planRaises)
            || LogicalPlanOps.getInputs plan |> List.exists planRaises)

    /// Whether a subquery of the expression may fail the query: it must then see only the rows the correlation keeps.
    let private subqueryRaises (expr: ScalarExpr) : bool =
        ScalarExprOps.subqueries expr |> List.exists (fun (_, p, _) -> planRaises p)

    /// The subqueries of the expressions as columns of the plan's rows, and the expressions reading those columns.
    let private hoist (opts: Options) (plan: LogicalPlan) (exprs: ScalarExpr list) : LogicalPlan * ScalarExpr list =
        match exprs |> List.collect ScalarExprOps.subqueries |> List.distinct with
        | [] -> plan, exprs
        | _ ->
            let columns = ResizeArray<string * ScalarExpr>()
            let rec toColumns (e: ScalarExpr) =
                match e with
                | ScalarExpr.Subquery _ ->
                    match columns |> Seq.tryFind (fun (_, held) -> held = e) with
                    | Some(name, _) -> ScalarExpr.Column name
                    | None ->
                        let name = opts.Fresh "sub"
                        columns.Add((name, e))
                        ScalarExpr.Column name
                | _ -> mapChildren toColumns e
            let exprs = exprs |> List.map toColumns
            LogicalPlan.WithColumns(plan, List.ofSeq columns), exprs

    /// A projection that gives one row whatever it reads, over no rows too: aggregates, and constants beside them.
    let private isAggregating (projections: (string * ScalarExpr) list) =
        projections |> List.exists (snd >> ScalarExprOps.aggregatesRows)
        && projections |> List.forall (fun (_, e) -> ScalarExprOps.aggregatesRows e || (ScalarExprOps.collectColumns e).IsEmpty && not (ScalarExprOps.containsSubquery e))

    // =========================================================================
    // One operator, for many outer rows at once
    // =========================================================================

    /// An expression over rows that hold the rows of many evaluations, told apart by `keys`: what reads other rows reads
    /// those of its own evaluation. None for what has no window form.
    let rec private overPartition (keys: ScalarExpr list) (expr: ScalarExpr) : ScalarExpr option =
        if not (readsOtherRows expr) then
            Some expr
        else
            let literal = ScalarExpr.Literal(LiteralValue.Bool true)
            match expr with
            | ScalarExpr.Window(inner, partitionBy, orderBy, frame) -> Some(ScalarExpr.Window(inner, keys @ partitionBy, orderBy, frame))
            // Reads other rows itself, not through an operand.
            | _ when readsOtherRows (mapChildren (fun _ -> literal) expr) ->
                match expr with
                | _ when ScalarExprOps.containsWindow expr || ScalarExprOps.containsSubquery expr -> None
                | ScalarExpr.Aggregation _
                | ScalarExpr.Function((ScalarFunction.Shift
                                      | ScalarFunction.Diff _
                                      | ScalarFunction.Rank _
                                      | ScalarFunction.PctChange
                                      | ScalarFunction.CumSum
                                      | ScalarFunction.CumMin
                                      | ScalarFunction.CumMax
                                      | ScalarFunction.CumProd
                                      | ScalarFunction.CumCount
                                      | ScalarFunction.ForwardFill),
                                      _,
                                      _) -> Some(ScalarExpr.Window(expr, keys, [], WindowFrame.Partition))
                | _ -> None
            | _ ->
                let mutable whole = true
                let mapped =
                    mapChildren
                        (fun e ->
                            match overPartition keys e with
                            | Some e -> e
                            | None ->
                                whole <- false
                                e)
                        expr
                if whole then Some mapped else None

    /// `node` over `rows` in place of its input: the input's rows (`columns`) for many evaluations at once, told apart by
    /// `keys`, each evaluation's in the input's order. The result holds the node's columns and `keys`, again with each
    /// evaluation's rows in order. None for an operator without such a form.
    let private perPartition (opts: Options) (keys: string list) (columns: string list) (rows: LogicalPlan) (node: LogicalPlan) : LogicalPlan option =
        let partition = keys |> List.map ScalarExpr.Column
        let kept = keys |> List.map (fun k -> k, ScalarExpr.Column k)
        let int64 (v: int64) = ScalarExpr.Literal(LiteralValue.Int64 v)
        let binary op a b = ScalarExpr.Binary(op, a, b)
        let asLong e = ScalarExpr.Cast(e, LogicalTypes.Int64, false)
        let over (e: ScalarExpr) = if keys.IsEmpty then e else ScalarExpr.Window(e, partition, [], WindowFrame.Partition)
        /// The rows with their numbers from 1 in their evaluation's order, in a fresh column.
        let numbered () =
            let one, number = opts.Fresh "one", opts.Fresh "row"
            let counted = ScalarExpr.Function(ScalarFunction.CumCount, [ ScalarExpr.Column one; ScalarExpr.Literal(LiteralValue.Bool false) ], LogicalTypes.UInt32)
            LogicalPlan.WithColumns(LogicalPlan.WithColumns(rows, [ one, ScalarExpr.Literal(LiteralValue.Bool true) ]), [ number, asLong (over counted) ]),
            ScalarExpr.Column number
        /// The numbered rows with the count of their evaluation's, in a fresh column.
        let counted () =
            let rows, number = numbered ()
            let total = opts.Fresh "rows"
            LogicalPlan.WithColumns(rows, [ total, asLong (over (ScalarExpr.Aggregation(AggKind.Len, None, false))) ]), number, ScalarExpr.Column total
        let only (wanted: string list) (plan: LogicalPlan) =
            LogicalPlan.Project(plan, wanted |> List.map (fun c -> c, ScalarExpr.Column c))
        let mapAll (exprs: (string * ScalarExpr) list) =
            let mapped = exprs |> List.map (fun (n, e) -> overPartition partition e |> Option.map (fun e -> n, e))
            if mapped |> List.forall Option.isSome then Some(mapped |> List.map Option.get) else None
        match node with
        | LogicalPlan.Filter(_, predicate) -> overPartition partition predicate |> Option.map (fun p -> LogicalPlan.Filter(rows, p))
        | LogicalPlan.Project(_, projections) when not (isAggregating projections) ->
            mapAll projections |> Option.map (fun ps -> LogicalPlan.Project(rows, ps @ kept))
        | LogicalPlan.WithColumns(_, added) -> mapAll added |> Option.map (fun cs -> LogicalPlan.WithColumns(rows, cs))
        | LogicalPlan.Sort(_, orderings) when not (orderings |> List.exists (fun o -> readsOtherRows o.Expr)) -> Some(LogicalPlan.Sort(rows, orderings))
        | LogicalPlan.Reverse _ -> Some(LogicalPlan.Reverse rows)
        // From the end: the last `-offset` rows, the first `count` of them.
        | LogicalPlan.Limit(_, offset, count) when offset < 0L ->
            let rows, number, total = counted ()
            let after = binary BinaryOp.Gt number (binary BinaryOp.Add total (int64 offset))
            let until = binary BinaryOp.LtEq number (binary BinaryOp.Add total (int64 (offset + Operators.int64 count)))
            Some(only (columns @ keys) (LogicalPlan.Filter(rows, binary BinaryOp.And after until)))
        | LogicalPlan.Limit(_, offset, count) ->
            let rows, number = numbered ()
            let bounds =
                [ if offset > 0L then binary BinaryOp.Gt number (int64 offset)
                  if count < UInt32.MaxValue then binary BinaryOp.LtEq number (int64 (offset + Operators.int64 count)) ]
            let filtered =
                match conjoin bounds with
                | Some b -> LogicalPlan.Filter(rows, b)
                | None -> rows
            Some(only (columns @ keys) filtered)
        | LogicalPlan.SkipLast(_, count) ->
            let rows, number, total = counted ()
            Some(only (columns @ keys) (LogicalPlan.Filter(rows, binary BinaryOp.LtEq number (binary BinaryOp.Subtract total (int64 (Operators.int64 count))))))
        | LogicalPlan.WithRowIndex(_, name, offset) ->
            let rows, number = numbered ()
            let index = binary BinaryOp.Add number (int64 (Operators.int64 (defaultArg offset 0u) - 1L))
            Some(LogicalPlan.Project(rows, (name, ScalarExpr.Cast(index, LogicalTypes.UInt32, false)) :: ((columns @ keys) |> List.map (fun c -> c, ScalarExpr.Column c))))
        | LogicalPlan.Distinct(_, None, keep, ordered) -> Some(LogicalPlan.Distinct(only (columns @ keys) rows, None, keep, ordered))
        | LogicalPlan.Distinct(_, Some subset, keep, ordered) -> Some(LogicalPlan.Distinct(rows, Some(subset @ keys), keep, ordered))
        | LogicalPlan.GroupBy(_, groupKeys, aggregates, having, ordered) -> Some(LogicalPlan.GroupBy(rows, partition @ groupKeys, aggregates, having, ordered))
        | _ -> None

    /// The plan without the conjuncts that read `scope`, and those conjuncts (over the returned plan's columns, holding
    /// no subquery). Filters commute with them; a row-local projection keeps the columns they read under fresh names, and
    /// a join those of its sides whose rows it keeps as they are. An operator over several rows (a limit, a grouping, a
    /// window, ...) commutes with equalities `inner = outer` when it runs for each value of the inner sides apart.
    /// None when something else reads `scope`.
    let rec private pull (opts: Options) (scope: int) (plan: LogicalPlan) : (LogicalPlan * ScalarExpr list) option =
        if (LogicalPlanOps.outerColumns scope plan).IsEmpty then
            Some(plan, [])
        else
            let keepColumns (pulled: ScalarExpr list) =
                let needed = pulled |> List.map ScalarExprOps.collectColumns |> Set.unionMany |> Set.toList
                let renames = needed |> List.map (fun c -> c, opts.Fresh "corr")
                renames |> List.map (fun (c, fresh) -> fresh, ScalarExpr.Column c),
                pulled |> List.map (ScalarExprOps.renameColumns (Map renames))
            // Above the pulled conjuncts' old place an expression also sees the rows they drop.
            let seesOneRow (exprs: ScalarExpr list) =
                not (exprs |> List.exists (fun e -> reads scope e || readsOtherRows e || subqueryRaises e))
            match plan with
            | LogicalPlan.Filter(input, predicate) ->
                let correlated, own = conjuncts predicate |> List.partition (reads scope)
                let nestedReads =
                    correlated |> List.collect ScalarExprOps.subqueries |> List.exists (fun (s, p, k) -> reads scope (ScalarExpr.Subquery(s, p, k)))
                let inputReads = not (LogicalPlanOps.outerColumns scope input).IsEmpty
                if nestedReads
                   || correlated |> List.exists subqueryRaises
                   || own |> List.exists subqueryRaises
                   || inputReads && correlated |> List.exists readsOtherRows then
                    None
                elif inputReads && own |> List.exists readsOtherRows then
                    pullApart opts scope input (LogicalPlan.Filter(input, (conjoin own).Value))
                    |> Option.map (fun (filtered, pulled) ->
                        let rows, correlated = hoist opts filtered correlated
                        rows, pulled @ correlated)
                else
                    pull opts scope input
                    |> Option.map (fun (input, pulled) ->
                        let filtered =
                            match conjoin own with
                            | Some p -> LogicalPlan.Filter(input, p)
                            | None -> input
                        let rows, correlated = hoist opts filtered correlated
                        rows, pulled @ correlated)
            | LogicalPlan.Project(input, projections) when seesOneRow (List.map snd projections) ->
                pull opts scope input
                |> Option.map (fun (input, pulled) ->
                    let kept, pulled = keepColumns pulled
                    LogicalPlan.Project(input, projections @ kept), pulled)
            | LogicalPlan.WithColumns(input, columns) when seesOneRow (List.map snd columns) ->
                pull opts scope input
                |> Option.map (fun (input, pulled) ->
                    let kept, pulled = keepColumns pulled
                    LogicalPlan.WithColumns(input, columns @ kept), pulled)
            // A common subplan that reads the outer row is computed per outer row: not shared.
            | LogicalPlan.Shared(_, input) -> pull opts scope input
            | _ when LogicalPlanOps.expressionsOf plan |> List.exists (fun e -> reads scope e || subqueryRaises e) -> None
            | LogicalPlan.Sort(input, orderings) when not (orderings |> List.exists (fun o -> readsOtherRows o.Expr)) ->
                pull opts scope input |> Option.map (fun (input, pulled) -> LogicalPlan.Sort(input, orderings), pulled)
            | LogicalPlan.Reverse input -> pull opts scope input |> Option.map (fun (input, pulled) -> LogicalPlan.Reverse input, pulled)
            | LogicalPlan.Explode(input, _, _, _)
            | LogicalPlan.Rename(input, _, _) ->
                pullKept opts scope input |> Option.map (fun (input, pulled) -> LogicalPlanOps.mapInputs (fun _ -> input) plan, pulled)
            | LogicalPlan.Join(left, right, leftOn, rightOn, how, suffix, coalesce, nullsEqual, ordered) ->
                let rightReads = not (LogicalPlanOps.outerColumns scope right).IsEmpty
                let rejoin l r = LogicalPlan.Join(l, r, leftOn, rightOn, how, suffix, coalesce, nullsEqual, ordered)
                match how with
                | JoinKind.Inner
                | JoinKind.Cross ->
                    match pullKept opts scope left, pullKept opts scope right with
                    | Some(l, fromLeft), Some(r, fromRight) -> Some(rejoin l r, fromLeft @ fromRight)
                    | _ -> None
                | JoinKind.Left when not rightReads -> pullKept opts scope left |> Option.map (fun (l, pulled) -> rejoin l right, pulled)
                | JoinKind.Semi
                | JoinKind.Anti when not rightReads -> pull opts scope left |> Option.map (fun (l, pulled) -> rejoin l right, pulled)
                | _ -> None
            | LogicalPlan.JoinAsOf(left, right, spec) when (LogicalPlanOps.outerColumns scope right).IsEmpty ->
                match spec.How with
                | AsofKind.Inner
                | AsofKind.Left -> pullKept opts scope left |> Option.map (fun (l, pulled) -> LogicalPlan.JoinAsOf(l, right, spec), pulled)
                | AsofKind.Semi
                | AsofKind.Anti -> pull opts scope left |> Option.map (fun (l, pulled) -> LogicalPlan.JoinAsOf(l, right, spec), pulled)
                | _ -> None
            // Its right side may fail the query: it must then see only the rows the correlation keeps.
            | LogicalPlan.Lateral(left, inner, right, keepsUnmatched, suffix) ->
                if (LogicalPlanOps.outerColumns scope right).IsEmpty && not (planRaises right) then
                    pullKept opts scope left |> Option.map (fun (l, pulled) -> LogicalPlan.Lateral(l, inner, right, keepsUnmatched, suffix), pulled)
                else
                    None
            | LogicalPlan.Project(_, projections) when isAggregating projections -> None
            | _ ->
                match LogicalPlanOps.getInputs plan with
                | [ input ] -> pullApart opts scope input plan
                | _ -> None

    /// `pull`, with the columns the conjuncts read copied under fresh names, for an operator that may change them.
    and private pullKept (opts: Options) (scope: int) (plan: LogicalPlan) : (LogicalPlan * ScalarExpr list) option =
        pull opts scope plan
        |> Option.map (fun (rows, pulled) ->
            match pulled |> List.map ScalarExprOps.collectColumns |> Set.unionMany |> Set.toList with
            | [] -> rows, pulled
            | read ->
                let copies = read |> List.map (fun c -> c, opts.Fresh "corr")
                LogicalPlan.WithColumns(rows, copies |> List.map (fun (c, copy) -> copy, ScalarExpr.Column c)),
                pulled |> List.map (ScalarExprOps.renameColumns (Map copies)))

    /// `pull` through `node`, an operator over several rows of `input`: every conjunct pulled out of the input is an
    /// equality of an inner and an outer side, or reads the outer row alone, and the node runs for each value of the
    /// inner sides apart.
    and private pullApart (opts: Options) (scope: int) (input: LogicalPlan) (node: LogicalPlan) : (LogicalPlan * ScalarExpr list) option =
        let columnsOf (plan: LogicalPlan) = (SchemaInference.inferPlanSchema plan).ColumnNames
        pull opts scope input
        |> Option.bind (fun (rows, pulled) ->
            let inner (e: ScalarExpr) = not (ScalarExprOps.collectColumns e).IsEmpty
            let apart =
                pulled
                |> List.map (fun p ->
                    match p with
                    | ScalarExpr.Binary((BinaryOp.Eq | BinaryOp.EqMissing) as op, a, b) when inner a && not (reads scope a) && not (inner b) ->
                        Some(Some(opts.Fresh "apart", a), fun key -> ScalarExpr.Binary(op, key, b))
                    | ScalarExpr.Binary((BinaryOp.Eq | BinaryOp.EqMissing) as op, a, b) when inner b && not (reads scope b) && not (inner a) ->
                        Some(Some(opts.Fresh "apart", b), fun key -> ScalarExpr.Binary(op, key, a))
                    | _ when not (inner p) -> Some(None, fun _ -> p)
                    | _ -> None)
            if apart |> List.exists Option.isNone then
                None
            else
                let apart = apart |> List.map Option.get
                let keys = apart |> List.choose fst
                let keyed = if keys.IsEmpty then rows else LogicalPlan.WithColumns(rows, keys)
                perPartition opts (List.map fst keys) (columnsOf input) keyed node
                |> Option.map (fun plan ->
                    plan, apart |> List.map (fun (key, conjunct) -> conjunct (match key with Some(name, _) -> ScalarExpr.Column name | None -> ScalarExpr.Column ""))))

    // =========================================================================
    // Joining the outer values in
    // =========================================================================

    let private columnsOf (plan: LogicalPlan) = (SchemaInference.inferPlanSchema plan).ColumnNames

    let private keepOnly (plan: LogicalPlan) (columns: string list) =
        LogicalPlan.Project(plan, columns |> List.map (fun c -> c, ScalarExpr.Column c))

    /// One nullsEqual flag for a join on several keys: when the keys disagree, nulls match and the keys whose nulls
    /// must not match lose their null rows (on the inner side, which also keeps a null outer key from matching).
    let private joinNulls (keys: (ScalarExpr * ScalarExpr * bool) list) : bool * ScalarExpr list =
        match keys |> List.map (fun (_, _, n) -> n) |> List.distinct with
        | [ single ] -> single, []
        | [] -> false, []
        | _ ->
            true,
            keys
            |> List.choose (fun (innerKey, _, nullsEqual) ->
                if nullsEqual then None else Some(ScalarExpr.Unary(UnaryOp.IsNotNull, innerKey)))

    /// The rows a filter keeps of the pairs of an outer relation (`outerColumns`) and the inner rows: an inner join on
    /// the predicate's equalities between the two, else a cross join, then the rest of the predicate.
    let private joinPairs (opts: Options) (outer: LogicalPlan) (outerColumns: Set<string>) (rows: LogicalPlan) (predicate: ScalarExpr) : LogicalPlan =
        let side (e: ScalarExpr) =
            let columns = ScalarExprOps.collectColumns e
            if columns.IsEmpty || ScalarExprOps.containsSubquery e then None
            elif Set.isSubset columns outerColumns then Some true
            elif (Set.intersect columns outerColumns).IsEmpty then Some false
            else None
        let sorted =
            conjuncts predicate
            |> List.map (fun p ->
                match p with
                | ScalarExpr.Binary((BinaryOp.Eq | BinaryOp.EqMissing) as op, a, b) ->
                    match side a, side b with
                    | Some false, Some true -> Choice1Of2(a, b, (op = BinaryOp.EqMissing))
                    | Some true, Some false -> Choice1Of2(b, a, (op = BinaryOp.EqMissing))
                    | _ -> Choice2Of2 p
                | _ -> Choice2Of2 p)
        let keys = sorted |> List.choose (function Choice1Of2 k -> Some k | Choice2Of2 _ -> None)
        let rest = sorted |> List.choose (function Choice2Of2 p -> Some p | Choice1Of2 _ -> None)
        let pairs =
            if keys.IsEmpty then
                LogicalPlan.Join(outer, rows, [], [], JoinKind.Cross, None, JoinKeyCoalescing.KeepBoth, false, true)
            else
                let nullsEqual, guards = joinNulls keys
                let guarded =
                    match conjoin guards with
                    | Some guard -> LogicalPlan.Filter(rows, guard)
                    | None -> rows
                let names = keys |> List.map (fun _ -> opts.Fresh "key")
                let keyed = LogicalPlan.WithColumns(guarded, List.zip names (keys |> List.map (fun (inner, _, _) -> inner)))
                let joined =
                    LogicalPlan.Join(
                        outer,
                        keyed,
                        keys |> List.map (fun (_, o, _) -> o),
                        names |> List.map ScalarExpr.Column,
                        JoinKind.Inner,
                        None,
                        JoinKeyCoalescing.Default,
                        nullsEqual,
                        true)
                keepOnly joined (columnsOf outer @ columnsOf rows)
        match conjoin rest with
        | Some p -> LogicalPlan.Filter(pairs, p)
        | None -> pairs

    let rec private holdsList (t: LogicalType) =
        match t with
        | LogicalType.ListOf _ -> true
        | LogicalType.StructOf fields -> fields |> List.exists (snd >> holdsList)
        | LogicalType.Arrow(:? Apache.Arrow.Types.StructType as fields) -> fields.Fields |> Seq.exists (fun f -> holdsList (LogicalType.Arrow f.DataType))
        | LogicalType.Arrow arrow -> arrow :? Apache.Arrow.Types.NestedType
        | LogicalType.Enum _
        | LogicalType.Unknown -> false

    /// Whether a subquery reads a list or a map of its outer row.
    let private readsLists (outer: LogicalPlan) (scope: int) (plan: LogicalPlan) =
        let read = LogicalPlanOps.outerColumns scope plan
        not read.IsEmpty && (SchemaInference.inferPlanSchema outer).Fields |> List.exists (fun f -> read.Contains f.Name && holdsList f.DataType)

    /// The outer rows, numbered where one of the subqueries is to be joined to lists of theirs (`joinOuterValues`): with
    /// the name of the number.
    let private numbered (opts: Options) (outer: LogicalPlan) (subqueries: (int * LogicalPlan) list) : LogicalPlan * string option =
        if subqueries |> List.exists (fun (scope, plan) -> readsLists outer scope plan && (pull opts scope plan).IsNone) then
            let number = opts.Fresh "row"
            LogicalPlan.WithRowIndex(outer, number, Some 0u), Some number
        else
            outer, None

    /// The plan's rows for every distinct combination of the outer columns of `scope` it reads, each row with the
    /// combination it is for in fresh columns, and the correlation left: those columns equal the outer row's. Where it
    /// reads lists, for every outer row, by its number (`numbered`).
    let private joinOuterValues (opts: Options) (outer: LogicalPlan, number: string option) (scope: int) (plan: LogicalPlan) : LogicalPlan * ScalarExpr list =
        let outerSchema = SchemaInference.inferPlanSchema outer
        let number = number |> Option.filter (fun _ -> readsLists outer scope plan)
        let values =
            LogicalPlanOps.outerColumns scope plan
            |> Set.toList
            |> List.map (fun c ->
                let t = outerSchema.TryFindField c |> Option.map _.DataType |> Option.defaultValue LogicalType.Unknown
                c, (opts.Fresh "outer", t))
        let correlated, values =
            match number with
            | Some number -> let row = [ number, (opts.Fresh "outer", LogicalTypes.UInt32) ] in row, values @ row
            | None -> values, values
        let names = values |> List.map (fun (_, (name, _)) -> name)
        let nameOf = Map values
        // In the outer rows' order: a subquery inside may number these rows in two places, which must agree.
        let combinations =
            let all = LogicalPlan.Project(outer, values |> List.map (fun (c, (name, _)) -> name, ScalarExpr.Column c))
            if number.IsSome then all else LogicalPlan.Distinct(all, None, DistinctKeep.First, true)
        // An expression over rows that hold the outer values: it reads them there, and a subquery in it finds them in
        // the row it is evaluated for.
        let rec onRow (e: ScalarExpr) =
            match e with
            | ScalarExpr.OuterColumn(s, c, _) when s = scope -> ScalarExpr.Column(fst nameOf.[c])
            | ScalarExpr.Subquery(inner, p, _) ->
                match mapChildren onRow e with
                | ScalarExpr.Subquery(_, _, kind) ->
                    ScalarExpr.Subquery(inner, LogicalPlanOps.mapOuterColumns scope (fun c _ -> ScalarExpr.OuterColumn(inner, fst nameOf.[c], snd nameOf.[c])) p, kind)
                | other -> other
            | _ -> mapChildren onRow e
        let kept = names |> List.map (fun n -> n, ScalarExpr.Column n)
        let readsOuterRow (p: LogicalPlan) = not (LogicalPlanOps.outerColumns scope p).IsEmpty
        let unnestable () =
            unsupported "the subquery reads its outer row beneath an operator that has no form for many outer rows at once"
        let seesOneRow (exprs: ScalarExpr list) = not (exprs |> List.exists readsOtherRows)
        let readsHere (exprs: ScalarExpr list) = exprs |> List.exists (reads scope)
        // Over a group's rows: one outer value for all of them.
        let rec onGroup (e: ScalarExpr) =
            match e with
            | ScalarExpr.Aggregation _ -> onRow e
            | ScalarExpr.OuterColumn(s, _, _) when s = scope -> ScalarExpr.Aggregation(AggKind.First, Some(onRow e), false)
            | ScalarExpr.Subquery _ -> unnestable ()
            | _ -> mapChildren onGroup e
        let rec go (p: LogicalPlan) : LogicalPlan =
            match p with
            | _ when not (readsOuterRow p) ->
                LogicalPlan.Join(combinations, p, [], [], JoinKind.Cross, None, JoinKeyCoalescing.KeepBoth, false, true)
            | LogicalPlan.Filter(LogicalPlan.Filter(input, below), above) when seesOneRow [ above ] && readsOuterRow input |> not ->
                go (LogicalPlan.Filter(input, ScalarExpr.Binary(BinaryOp.And, below, above)))
            | LogicalPlan.Filter(input, predicate) when seesOneRow [ predicate ] && readsOuterRow input |> not ->
                joinPairs opts combinations (Set.ofList names) input (onRow predicate)
            | LogicalPlan.Filter(input, predicate) when seesOneRow [ predicate ] -> LogicalPlan.Filter(go input, onRow predicate)
            | LogicalPlan.Project(input, projections) when seesOneRow (List.map snd projections) ->
                LogicalPlan.Project(go input, (projections |> List.map (fun (n, e) -> n, onRow e)) @ kept)
            | LogicalPlan.WithColumns(input, columns) when seesOneRow (List.map snd columns) ->
                LogicalPlan.WithColumns(go input, columns |> List.map (fun (n, e) -> n, onRow e))
            | LogicalPlan.Shared(_, input) -> go input
            | LogicalPlan.Explode(input, _, _, _)
            | LogicalPlan.Rename(input, _, _) -> LogicalPlanOps.mapInputs (fun _ -> go input) p
            // One row for each combination, over no rows too: subqueries of the combinations.
            | LogicalPlan.Project(input, projections) when isAggregating projections ->
                let mutable next = (LogicalPlanOps.planScopes p |> Seq.fold max 0) + 1
                let values =
                    projections
                    |> List.map (fun (name, value) ->
                        if not (ScalarExprOps.aggregatesRows value) then
                            name, onRow value
                        else
                            let inner = next
                            next <- next + 1
                            let toCombination c _ = ScalarExpr.OuterColumn(inner, fst nameOf.[c], snd nameOf.[c])
                            name, ScalarExpr.Subquery(inner, LogicalPlanOps.mapOuterColumns scope toCombination (LogicalPlan.Project(input, [ name, value ])), SubqueryKind.Scalar))
                LogicalPlan.Project(combinations, values @ kept)
            | LogicalPlan.Union(left, right, isAll) ->
                let columns = columnsOf left
                let rightColumns = columnsOf right
                // A single column matches by position.
                let renamed =
                    if columns.Length = 1 && rightColumns.Length = 1 then [ columns.Head, ScalarExpr.Column rightColumns.Head ]
                    else columns |> List.map (fun c -> c, ScalarExpr.Column c)
                LogicalPlan.Union(keepOnly (go left) (columns @ names), LogicalPlan.Project(go right, renamed @ kept), isAll)
            | LogicalPlan.Join(left, right, leftOn, rightOn, how, suffix, coalesce, nullsEqual, ordered) ->
                let leftReads = readsOuterRow left || readsHere leftOn
                let rightReads = readsOuterRow right || readsHere rightOn
                let join l r lOn rOn how coalesce nulls = LogicalPlan.Join(l, r, List.map onRow lOn, rOn, how, suffix, coalesce, nulls, ordered)
                match how with
                | JoinKind.Full -> unnestable ()
                | JoinKind.Inner
                | JoinKind.Cross when not leftReads -> join left (go right) leftOn (List.map onRow rightOn) how coalesce nullsEqual
                | _ when not rightReads -> join (go left) right leftOn rightOn how coalesce nullsEqual
                | _ ->
                    // Both sides hold the combinations: they match on them as well, nulls with nulls.
                    let copies = names |> List.map (fun n -> n, opts.Fresh "outer")
                    let right' = LogicalPlan.Project(go right, (columnsOf right |> List.map (fun c -> c, ScalarExpr.Column c)) @ (copies |> List.map (fun (n, copy) -> copy, ScalarExpr.Column n)))
                    let rightOn = rightOn |> List.map (onRow >> ScalarExprOps.renameColumns (Map copies))
                    let right' =
                        match (if nullsEqual then None else conjoin (rightOn |> List.map (fun k -> ScalarExpr.Unary(UnaryOp.IsNotNull, k)))) with
                        | Some guard -> LogicalPlan.Filter(right', guard)
                        | None -> right'
                    let how, coalesce = match how with JoinKind.Cross -> JoinKind.Inner, JoinKeyCoalescing.KeepBoth | _ -> how, coalesce
                    let joined = join (go left) right' (leftOn @ List.map ScalarExpr.Column names) (rightOn @ (copies |> List.map (snd >> ScalarExpr.Column))) how coalesce true
                    keepOnly joined (columnsOf p @ names)
            // An as-of join finds the match of each left row apart: only that side is there for each combination.
            | LogicalPlan.JoinAsOf(left, right, spec) when not (spec.How = AsofKind.Right || spec.How = AsofKind.Full) && not (readsOuterRow right || readsHere (spec.RightOn :: spec.RightBy)) ->
                LogicalPlan.JoinAsOf(go left, right, { spec with LeftOn = onRow spec.LeftOn; LeftBy = List.map onRow spec.LeftBy })
            // The right side finds the outer values in the left row it is evaluated for.
            | LogicalPlan.Lateral(left, inner, right, keepsUnmatched, suffix) ->
                let toLeftRow c _ = ScalarExpr.OuterColumn(inner, fst nameOf.[c], snd nameOf.[c])
                LogicalPlan.Lateral(go left, inner, LogicalPlanOps.mapOuterColumns scope toLeftRow right, keepsUnmatched, suffix)
            | _ ->
                match LogicalPlanOps.getInputs p with
                | [ input ] ->
                    let node =
                        match p with
                        | LogicalPlan.GroupBy(input, keys, aggregates, having, ordered) ->
                            LogicalPlan.GroupBy(input, List.map onRow keys, aggregates |> List.map (fun (n, e) -> n, onGroup e), Option.map onGroup having, ordered)
                        | _ -> LogicalPlanOps.mapExpressions onRow p
                    match perPartition opts names (columnsOf input) (go input) node with
                    | Some plan -> plan
                    | None -> unnestable ()
                | _ -> unnestable ()
        go plan, correlated |> List.map (fun (c, (name, t)) -> ScalarExpr.Binary(BinaryOp.EqMissing, ScalarExpr.Column name, ScalarExpr.OuterColumn(scope, c, t)))

    /// What takes the correlation out of a subquery's rows: its scope and plan to the rows without it, and the
    /// correlation (over the rows' columns, holding no subquery).
    type private Uncorrelate = int -> LogicalPlan -> LogicalPlan * ScalarExpr list

    /// For the subqueries of one node over the rows of `outer`. Those with equal plans up to their scope (the parts of
    /// a SQL NOT IN, of a comparison with ALL) get the same rows, and so share a grouping and what is computed in them.
    /// (`outer` as `numbered` gives it.)
    let private uncorrelator (opts: Options) (outer: LogicalPlan * string option) : Uncorrelate =
        let known = System.Collections.Generic.Dictionary<LogicalPlan, LogicalPlan * ScalarExpr list>(HashIdentity.Structural)
        fun scope plan ->
            // No subquery has the number 0.
            let rec inScope (e: ScalarExpr) =
                match e with
                | ScalarExpr.OuterColumn(0, c, t) -> ScalarExpr.OuterColumn(scope, c, t)
                | _ -> mapChildren inScope e
            let shape = LogicalPlanOps.mapOuterColumns scope (fun c t -> ScalarExpr.OuterColumn(0, c, t)) plan
            let rows, correlation =
                match known.TryGetValue shape with
                | true, found -> found
                | _ ->
                    let found = pull opts 0 shape |> Option.defaultWith (fun () -> joinOuterValues opts outer 0 shape)
                    known.[shape] <- found
                    found
            rows, correlation |> List.map inScope

    // =========================================================================
    // Analysis of one subquery
    // =========================================================================

    /// One subquery reduced to aggregates over its uncorrelated rows.
    type private Analysis =
        {
            Scope: int
            /// The subquery's rows without the correlation (columns of the subquery's plan). Subqueries inside are not
            /// replaced yet; the expressions below hold none.
            Rows: LogicalPlan
            /// The correlated conjuncts pulled out of the rows (OuterColumns still in place), plus an In's
            /// membership key; subqueries with equal Rows and Correlation share a grouping.
            Correlation: ScalarExpr list
            /// The aggregates the value reads (over Rows' columns).
            Aggregates: ScalarExpr list
            /// The value over the aggregates (Aggregation nodes stand for the aggregates' columns).
            Value: ScalarExpr
        }

    /// A row-valued uncorrelated scalar subquery: attached as a one-row column after a row-count check.
    type private RowScalar = { Scope: int; Plan: LogicalPlan }

    [<RequireQualifiedAccess>]
    type private Reduced =
        | Aggregated of Analysis
        | RowScalar of RowScalar

    let rec private stripDistinct (plan: LogicalPlan) =
        match plan with
        | LogicalPlan.Distinct(input, None, _, _) -> stripDistinct input
        | other -> other

    let private singleColumn (plan: LogicalPlan) : string =
        match (SchemaInference.inferPlanSchema plan).ColumnNames with
        | [ name ] -> name
        | names -> unsupported $"a subquery whose value is read has {names.Length} columns"

    /// The subqueries in the arguments of the value's aggregates as columns of the rows, one per argument.
    let private hoistArguments (opts: Options) (rows: LogicalPlan) (value: ScalarExpr) : LogicalPlan * ScalarExpr =
        let arguments =
            collectAggregations value
            |> List.distinct
            |> List.choose (function ScalarExpr.Aggregation(_, Some argument, _) when ScalarExprOps.containsSubquery argument -> Some argument | _ -> None)
            |> List.distinct
            |> List.map (fun argument -> argument, opts.Fresh "__sqarg")
        if arguments.IsEmpty then
            rows, value
        else
            let columns = arguments |> dict
            LogicalPlan.WithColumns(rows, arguments |> List.map (fun (argument, name) -> name, argument)),
            value
            |> replaceAggregations (fun a ->
                match a with
                | ScalarExpr.Aggregation(kind, Some argument, distinct) when columns.ContainsKey argument ->
                    ScalarExpr.Aggregation(kind, Some(ScalarExpr.Column columns.[argument]), distinct)
                | _ -> a)

    /// The single row's value of a subquery that must give one row at most.
    let private onlyRow (column: string) : ScalarExpr =
        let tooMany = { Kind = QueryErrorKind.InvalidOperation; Message = "A scalar subquery yielded more than one row." }
        let check = { Min = 0L; Max = Some 1L; TooFew = tooMany; TooMany = tooMany }
        ScalarExpr.Function(
            ScalarFunction.AssertCount check,
            [ ScalarExpr.Aggregation(AggKind.Len, None, false); ScalarExpr.Aggregation(AggKind.First, Some(ScalarExpr.Column column), false); ScalarExprOps.unguarded ],
            LogicalType.Unknown
        )

    /// The rows without a limit to the first ones that the value cannot tell: it takes the first, and checks no more
    /// than that there are enough, or too many, of them.
    let rec private withoutLimit (value: ScalarExpr) (rows: LogicalPlan) : LogicalPlan =
        let rec blindBeyond (count: uint32) (e: ScalarExpr) =
            match e with
            | ScalarExpr.Function(ScalarFunction.AssertCount check, [ ScalarExpr.Aggregation(AggKind.Len, None, false); value; guard ], _) ->
                int64 count >= check.Min
                && (match check.Max with Some most -> int64 count > most | None -> true)
                && blindBeyond count value && blindBeyond count guard
            // (The first row's value of a window's function reads the others.)
            | ScalarExpr.Aggregation(AggKind.First, argument, _) -> not (argument |> Option.exists readsOtherRows)
            | ScalarExpr.Aggregation _ -> false
            | _ -> ScalarExprOps.children e |> List.forall (blindBeyond count)
        match rows with
        | LogicalPlan.Limit(input, 0L, count) when count > 0u && blindBeyond count value -> input
        | LogicalPlan.Project(input, projections) when not (projections |> List.exists (snd >> readsOtherRows)) ->
            LogicalPlan.Project(withoutLimit value input, projections)
        | _ -> rows

    /// Reduces the subquery with this scope.
    let private analyze (opts: Options) (uncorrelate: Uncorrelate) (scope: int) (plan: LogicalPlan) (kind: SubqueryKind) : Reduced =
        let count = ScalarExpr.Aggregation(AggKind.Len, None, false)
        let positiveCount = ScalarExpr.Binary(BinaryOp.Gt, count, ScalarExpr.Literal(LiteralValue.UInt32 0u))
        let correlated = not (LogicalPlanOps.outerColumns scope plan).IsEmpty
        /// A value over aggregates of the rows of `input`.
        let aggregated (input: LogicalPlan) (value: ScalarExpr) =
            let input = if correlated then withoutLimit value input else input
            // Arguments reading the outer row (`Sum(y => y.B * x.A)`), or other rows of the subquery (a window's function), become
            // columns of the rows, computed there: the aggregate itself comes to stand in a grouping of many outer rows' at once.
            let input, value =
                let arguments =
                    collectAggregations value
                    |> List.choose (function ScalarExpr.Aggregation(_, argument, _) -> argument | _ -> None)
                    |> List.filter (fun argument -> reads scope argument || readsOtherRows argument)
                    |> List.distinct
                if arguments.IsEmpty then
                    input, value
                else
                    let columns = arguments |> List.map (fun argument -> argument, opts.Fresh "arg")
                    LogicalPlan.WithColumns(input, columns |> List.map (fun (argument, name) -> name, argument)),
                    value
                    |> replaceAggregations (fun a ->
                        match a with
                        | ScalarExpr.Aggregation(kind, Some argument, distinct) ->
                            match columns |> List.tryFind (fun (c, _) -> c = argument) with
                            | Some(_, name) -> ScalarExpr.Aggregation(kind, Some(ScalarExpr.Column name), distinct)
                            | None -> a
                        | _ -> a)
            let rows, pulled = uncorrelate scope input
            let rows, value = hoistArguments opts rows value
            if ScalarExprOps.containsSubquery value then
                unsupported "a subquery over the result of aggregates"
            Reduced.Aggregated
                {
                    Scope = scope
                    Rows = rows
                    Correlation = pulled
                    Aggregates = collectAggregations value
                    Value = value
                }
        match kind with
        | SubqueryKind.Scalar ->
            match plan with
            | LogicalPlan.Project(input, [ (_, value) ]) when isAggregating [ ("", value) ] -> aggregated input value
            | _ when not correlated -> Reduced.RowScalar { Scope = scope; Plan = plan }
            | _ ->
                // The value of the one row, checked to be one for each outer row unless the plan gives no more.
                let first (column: string) = ScalarExpr.Aggregation(AggKind.First, Some(ScalarExpr.Column column), false)
                let rec atMostOne (p: LogicalPlan) =
                    match p with
                    | LogicalPlan.Limit(_, _, count) when count <= 1u -> true
                    | LogicalPlan.Filter(input, _)
                    | LogicalPlan.Sort(input, _)
                    | LogicalPlan.Project(input, _) -> atMostOne input
                    | _ -> false
                let column = singleColumn plan
                if atMostOne plan then
                    aggregated plan (first column)
                elif not opts.SupportsAssertions then
                    unsupported "a scalar subquery that is not an aggregate needs a backend that can raise"
                else
                    aggregated plan (onlyRow column)
        | SubqueryKind.Exists ->
            let rec rowsOf (p: LogicalPlan) =
                match p with
                | LogicalPlan.Distinct(input, _, _, _) -> rowsOf input
                | LogicalPlan.Project(input, projections) when not (isAggregating projections) -> rowsOf input
                // Whether a row is there does not depend on their order, nor on how many there are beyond the first.
                | LogicalPlan.Sort(input, _) when correlated -> rowsOf input
                | LogicalPlan.Limit(input, 0L, count) when correlated && count > 0u -> rowsOf input
                | LogicalPlan.GroupBy(input, _ :: _, _, None, _) when correlated -> rowsOf input
                | other -> other
            let rows, pulled = uncorrelate scope (rowsOf plan)
            Reduced.Aggregated
                {
                    Scope = scope
                    Rows = rows
                    Correlation = pulled
                    Aggregates = [ count ]
                    Value = positiveCount
                }
        | SubqueryKind.In(target, nullsEqual) ->
            let input, value =
                match stripDistinct plan with
                // A value that reads other rows is the plan's, before a correlation leaves some of them out.
                | LogicalPlan.Project(input, [ (_, value) ]) when not (readsOtherRows value) -> input, value
                | other -> other, ScalarExpr.Column(singleColumn other)
            // A value that reads the outer row, or a subquery's, is computed with the rows.
            let input, value =
                if reads scope value || ScalarExprOps.containsSubquery value then
                    let name = opts.Fresh "in"
                    LogicalPlan.WithColumns(input, [ (name, value) ]), ScalarExpr.Column name
                else
                    input, value
            let rows, pulled = uncorrelate scope input
            // The membership is one more equi key: the value against the target (an expression of the outer row).
            let membership =
                ScalarExpr.Binary((if nullsEqual then BinaryOp.EqMissing else BinaryOp.Eq), value, ScalarExprOps.substitute (fun c -> Some(ScalarExpr.OuterColumn(scope, c, LogicalType.Unknown))) target)
            Reduced.Aggregated
                {
                    Scope = scope
                    Rows = rows
                    Correlation = pulled @ [ membership ]
                    Aggregates = [ count ]
                    Value = positiveCount
                }

    // =========================================================================
    // Classifying the correlation
    // =========================================================================

    type private Correlation =
        {
            /// (inner expression over the rows, outer expression over the holding row, whether nulls match)
            Keys: (ScalarExpr * ScalarExpr * bool) list
            /// Conditions on the holding row alone.
            OuterOnly: ScalarExpr list
            /// Conditions on both rows: inner columns as they are, OuterColumns still in place.
            Theta: ScalarExpr list
        }

    let private classify (scope: int) (pulled: ScalarExpr list) : Correlation =
        let inner (e: ScalarExpr) = not (ScalarExprOps.collectColumns e).IsEmpty
        let outerSide (e: ScalarExpr) = reads scope e && not (inner e)
        let innerSide (e: ScalarExpr) = inner e && not (reads scope e)
        for p in pulled do
            if readsAnyOuter (outerAsColumns scope p) then
                unsupported "the subquery correlates with the row of another subquery"
        let keys, rest =
            pulled
            |> List.map (fun p ->
                match p with
                | ScalarExpr.Binary((BinaryOp.Eq | BinaryOp.EqMissing) as op, a, b) when innerSide a && outerSide b ->
                    Choice1Of2(a, outerAsColumns scope b, (op = BinaryOp.EqMissing))
                | ScalarExpr.Binary((BinaryOp.Eq | BinaryOp.EqMissing) as op, a, b) when outerSide a && innerSide b ->
                    Choice1Of2(b, outerAsColumns scope a, (op = BinaryOp.EqMissing))
                | other -> Choice2Of2 other)
            |> List.partition (function Choice1Of2 _ -> true | Choice2Of2 _ -> false)
        let rest = rest |> List.map (function Choice2Of2 e -> e | Choice1Of2 _ -> failwith "unreachable")
        let outerOnly, theta = rest |> List.partition (inner >> not)
        {
            Keys = keys |> List.map (function Choice1Of2 k -> k | Choice2Of2 _ -> failwith "unreachable")
            OuterOnly = outerOnly |> List.map (outerAsColumns scope)
            Theta = theta
        }

    // =========================================================================
    // Building the joins
    // =========================================================================

    let private constantKey (opts: Options) (outer: LogicalPlan) (oneRow: LogicalPlan) : LogicalPlan =
        let key = opts.Fresh "key"
        let one = ScalarExpr.Literal(LiteralValue.Int32 1)
        LogicalPlan.Join(
            LogicalPlan.WithColumns(outer, [ (key, one) ]),
            LogicalPlan.WithColumns(oneRow, [ (key, one) ]),
            [ ScalarExpr.Column key ],
            [ ScalarExpr.Column key ],
            JoinKind.Left,
            None,
            JoinKeyCoalescing.Default,
            false
        , true)

    // =========================================================================
    // Counts of the rows of the same group above or below a row, as ranks
    // =========================================================================

    /// The rows of a plan as those of the plan below the steps that keep its rows (a projection of columns, an order, a
    /// row index, added columns), and its columns that are one of that plan's unchanged, by that column's name. The plan
    /// below is a scan, or a filter of one: a plan of other rows each time it is read (a sample) is never two equal plans.
    let rec private rowsBelow (opts: Options) (plan: LogicalPlan) : (LogicalPlan * Map<string, string>) option =
        let rowsBelow = rowsBelow opts
        let without (names: string seq) (columns: Map<string, string>) = Seq.fold (fun (m: Map<string, string>) n -> m.Remove n) columns names
        let own = columnsOf plan |> List.map (fun c -> c, c) |> Map.ofList
        match plan with
        // A scan as that of the first slot reading its table.
        | LogicalPlan.Scan(LogicalPlanSource.Slot slot, schema) -> Some(LogicalPlan.Scan(LogicalPlanSource.Slot(opts.CanonicalSlot slot), schema), own)
        | LogicalPlan.Scan _ -> Some(plan, own)
        | LogicalPlan.Filter(input, predicate) when not (ScalarExprOps.containsSubquery predicate) ->
            match rowsBelow input with
            | Some((LogicalPlan.Scan _ as scan), _) -> Some(LogicalPlan.Filter(scan, predicate), own)
            | _ -> None
        | LogicalPlan.Project(input, projections) when projections |> List.forall (fun (_, e) -> match e with ScalarExpr.Column _ -> true | _ -> false) ->
            rowsBelow input
            |> Option.map (fun (below, columns) ->
                below, projections |> List.choose (fun (name, e) -> match e with ScalarExpr.Column c -> columns.TryFind c |> Option.map (fun b -> name, b) | _ -> None) |> Map.ofList)
        | LogicalPlan.WithColumns(input, added) -> rowsBelow input |> Option.map (fun (below, columns) -> below, without (List.map fst added) columns)
        | LogicalPlan.WithRowIndex(input, name, _) -> rowsBelow input |> Option.map (fun (below, columns) -> below, without [ name ] columns)
        | LogicalPlan.Sort(input, _) -> rowsBelow input
        | _ -> None

    /// Whether the engine ranks values of the type in their order: numbers, dates and times.
    let private isRanked (t: LogicalType) =
        match t with
        | LogicalType.Arrow arrow ->
            match arrow.TypeId with
            | Apache.Arrow.Types.ArrowTypeId.Int8 | Apache.Arrow.Types.ArrowTypeId.Int16 | Apache.Arrow.Types.ArrowTypeId.Int32 | Apache.Arrow.Types.ArrowTypeId.Int64
            | Apache.Arrow.Types.ArrowTypeId.UInt8 | Apache.Arrow.Types.ArrowTypeId.UInt16 | Apache.Arrow.Types.ArrowTypeId.UInt32 | Apache.Arrow.Types.ArrowTypeId.UInt64
            | Apache.Arrow.Types.ArrowTypeId.HalfFloat | Apache.Arrow.Types.ArrowTypeId.Float | Apache.Arrow.Types.ArrowTypeId.Double
            | Apache.Arrow.Types.ArrowTypeId.Date32 | Apache.Arrow.Types.ArrowTypeId.Date64 | Apache.Arrow.Types.ArrowTypeId.Timestamp
            | Apache.Arrow.Types.ArrowTypeId.Time32 | Apache.Arrow.Types.ArrowTypeId.Time64 | Apache.Arrow.Types.ArrowTypeId.Duration -> true
            | _ -> false
        | _ -> false

    /// `count(*)` of the rows of a subquery over the same rows as the outer plan, with each key (`inner.k = outer.k`) a
    /// column the same on both sides, and one theta condition `inner.c op outer.c` of a column the same on both sides
    /// (with .NET's guards against NaN, `c <= +inf`): for each outer row, how many of its group are above or below it.
    /// That is its rank among the values of its group (partitioned by the keys), not a join of the group with itself.
    /// Over the valid values S of the row's group (not null; not NaN where guarded) and the row's own value v in S:
    /// `>` |S| - rank_max(v), `>=` |S| - rank_min(v) + 1, `<` rank_min(v) - 1, `<=` rank_max(v); 0 where v is not valid,
    /// or a key is null and nulls do not match. None where the subquery is not of this form.
    let private tryRankCount (opts: Options) (scope: int) (outer: LogicalPlan) (rows: LogicalPlan) (correlation: Correlation) (aggregates: ScalarExpr list) : ScalarExpr option =
        let isInfinity (e: ScalarExpr) =
            match e with
            | ScalarExpr.Literal(LiteralValue.Float64 d) -> Double.IsPositiveInfinity d
            | ScalarExpr.Literal(LiteralValue.Float32 f) -> Single.IsPositiveInfinity f
            | _ -> false
        let innerColumn (e: ScalarExpr) = match e with ScalarExpr.Column c -> Some c | _ -> None
        let outerColumn (e: ScalarExpr) = match e with ScalarExpr.OuterColumn(s, c, _) when s = scope -> Some c | _ -> None
        match aggregates, rowsBelow opts rows, rowsBelow opts outer with
        | [ ScalarExpr.Aggregation(AggKind.Len, None, false) ], Some(innerRows, innerColumns), Some(outerRows, outerColumns) when innerRows = outerRows ->
            let same (inner: string) (outer: string) =
                match innerColumns.TryFind inner, outerColumns.TryFind outer with
                | Some a, Some b -> a = b
                | _ -> false
            let comparisons, guards =
                correlation.Theta |> List.partition (function ScalarExpr.Binary(BinaryOp.LtEq, _, bound) when isInfinity bound -> false | _ -> true)
            // Each side of the comparison as the inner side's: `outer.c < inner.c` is `inner.c > outer.c`.
            let compared =
                match comparisons with
                | [ ScalarExpr.Binary((BinaryOp.Gt | BinaryOp.GtEq | BinaryOp.Lt | BinaryOp.LtEq) as op, a, b) ] ->
                    let flipped = function BinaryOp.Gt -> BinaryOp.Lt | BinaryOp.GtEq -> BinaryOp.LtEq | BinaryOp.Lt -> BinaryOp.Gt | _ -> BinaryOp.GtEq
                    match innerColumn a, outerColumn b, innerColumn b, outerColumn a with
                    | Some i, Some o, _, _ when same i o -> Some(op, i, o, a, b)
                    | _, _, Some i, Some o when same i o -> Some(flipped op, i, o, b, a)
                    | _ -> None
                | _ -> None
            let keys =
                correlation.Keys
                |> List.map (fun (i, o, nullsEqual) ->
                    match innerColumn i, o with
                    | Some ki, ScalarExpr.Column ko when same ki ko -> Some(ko, nullsEqual)
                    | _ -> None)
            match compared with
            | Some(op, _, column, innerSide, outerSide) when keys |> List.forall Option.isSome && not keys.IsEmpty ->
                let guarded =
                    guards |> List.forall (function ScalarExpr.Binary(_, side, _) -> side = innerSide || side = outerSide | _ -> false)
                let valueType = (SchemaInference.inferPlanSchema outer).TryFindField column |> Option.map (fun f -> f.DataType)
                match valueType with
                | Some t when guarded && isRanked t ->
                    let keys = keys |> List.map Option.get
                    let partition = keys |> List.map (fst >> ScalarExpr.Column)
                    let value = ScalarExpr.Column column
                    // .NET compares no NaN: guarded, a NaN is no value; unguarded, the engine's order ranks it last.
                    let value =
                        if guards.IsEmpty then value
                        else ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNan, value), ScalarExpr.Literal(LiteralValue.Null t), value)
                    let asLong (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.Int64, false)
                    let rank (method: RankMethod) =
                        asLong (ScalarExpr.Window(ScalarExpr.Function(ScalarFunction.Rank(method, None), [ value; ScalarExpr.Literal(LiteralValue.Bool false) ], LogicalTypes.UInt32), partition, [], WindowFrame.Partition))
                    let valid = asLong (ScalarExpr.Window(ScalarExpr.Aggregation(AggKind.Count, Some value, false), partition, [], WindowFrame.Partition))
                    let one = ScalarExpr.Literal(LiteralValue.Int64 1L)
                    let counted =
                        match op with
                        | BinaryOp.Gt -> ScalarExpr.Binary(BinaryOp.Subtract, valid, rank RankMethod.Max)
                        | BinaryOp.GtEq -> ScalarExpr.Binary(BinaryOp.Add, ScalarExpr.Binary(BinaryOp.Subtract, valid, rank RankMethod.Min), one)
                        | BinaryOp.Lt -> ScalarExpr.Binary(BinaryOp.Subtract, rank RankMethod.Min, one)
                        | _ -> rank RankMethod.Max
                    let zero = ScalarExpr.Literal(LiteralValue.Int64 0L)
                    // No match for a row without a value, nor for a null key where nulls do not match.
                    let unmatched =
                        [ yield ScalarExpr.Unary(UnaryOp.IsNull, value)
                          for key, nullsEqual in keys do
                              if not nullsEqual then yield ScalarExpr.Unary(UnaryOp.IsNull, ScalarExpr.Column key) ]
                        |> List.reduce (fun a b -> ScalarExpr.Binary(BinaryOp.Or, a, b))
                    Some(ScalarExpr.Cast(ScalarExpr.Conditional(unmatched, zero, counted), LogicalTypes.UInt32, false))
                | _ -> None
            | _ -> None
        | _ -> None

    /// Attaches a group of subqueries with equal rows and correlation to the outer plan: the outer plan with one
    /// more column per distinct aggregate, and each subquery's replacement over those columns. `nested` replaces the
    /// subqueries of a plan (those inside the rows).
    let private attach (opts: Options) (nested: LogicalPlan -> LogicalPlan) (outer: LogicalPlan) (group: Analysis list) : LogicalPlan * (int * ScalarExpr) list =
        let head = { group.Head with Rows = nested group.Head.Rows }
        let scope = head.Scope
        let correlation = classify scope head.Correlation
        let outerColumns = columnsOf outer

        let aggregates = group |> List.collect (fun a -> a.Aggregates) |> List.distinct
        // Only theta conditions join the rows themselves to the outer rows: there the rows are reduced to the
        // columns the keys, conditions and aggregates read, and those named like an outer column get a fresh name.
        // Elsewhere the rows are grouped (keys and aggregates only) or reduced to one row, and keep their names.
        let renames =
            if correlation.Theta.IsEmpty then
                []
            else
                let readColumns =
                    Set.unionMany [
                        yield! correlation.Keys |> List.map (fun (i, _, _) -> ScalarExprOps.collectColumns i)
                        yield! correlation.Theta |> List.map ScalarExprOps.collectColumns
                        yield! aggregates |> List.map ScalarExprOps.collectColumns
                    ]
                    |> Set.toList
                // A projection of no column would lose the row count: keep one column at least.
                let readColumns = if readColumns.IsEmpty then [ List.head (columnsOf head.Rows) ] else readColumns
                let outerSet = Set.ofList outerColumns
                readColumns |> List.map (fun c -> c, (if outerSet.Contains c then opts.Fresh "in" else c))
        let rename = ScalarExprOps.renameColumns (renames |> List.filter (fun (c, f) -> c <> f) |> Map)
        let rows =
            if renames.IsEmpty then head.Rows
            else LogicalPlan.Project(head.Rows, renames |> List.map (fun (c, fresh) -> fresh, ScalarExpr.Column c))
        let keys = correlation.Keys |> List.map (fun (i, o, n) -> rename i, o, n)
        let theta = correlation.Theta |> List.map (rename >> outerAsColumns scope)
        let aggregateColumns = aggregates |> List.map (fun a -> a, opts.Fresh "agg")
        let namedAggregates = aggregateColumns |> List.map (fun (a, name) -> name, rename a)

        let nullsEqual, nullGuards = joinNulls keys
        let rows =
            match conjoin nullGuards with
            | Some guard -> LogicalPlan.Filter(rows, guard)
            | None -> rows
        let keyNames = keys |> List.map (fun _ -> opts.Fresh "key")
        let keyedRows = LogicalPlan.WithColumns(rows, List.zip keyNames (keys |> List.map (fun (i, _, _) -> i)))
        let outerKeys = keys |> List.map (fun (_, o, _) -> o)
        let overNoRows (aggregate: ScalarExpr) =
            let aggregateType =
                SchemaInference.inferScalarType (SchemaInference.inferPlanSchema head.Rows) aggregate
            emptyValue aggregate aggregateType |> Option.defaultValue (ScalarExpr.Literal(LiteralValue.Null aggregateType))
        // Beside its aggregates a value may read the outer row (`Sum(..) * x.A`): above the join it is there.
        let selectByOuterOnly (a: Analysis) (value: ScalarExpr) =
            let value = outerAsColumns scope (outerAsColumns a.Scope value)
            match conjoin correlation.OuterOnly with
            | Some condition -> ScalarExpr.Conditional(condition, value, outerAsColumns a.Scope (replaceAggregations overNoRows a.Value))
            | None -> value

        if keys.IsEmpty && theta.IsEmpty && group |> List.exists (fun a -> reads a.Scope a.Value) then
            let oneRow = LogicalPlan.Project(rows, namedAggregates)
            let named (aggregate: ScalarExpr) = aggregateColumns |> List.find (fun (a, _) -> a = aggregate) |> snd |> ScalarExpr.Column
            keepOnly (constantKey opts outer oneRow) (outerColumns @ (aggregateColumns |> List.map snd)),
            group |> List.map (fun a -> a.Scope, selectByOuterOnly a (replaceAggregations named a.Value))
        elif keys.IsEmpty && theta.IsEmpty then
            // Uncorrelated (or correlated through outer-only conditions alone): one row holds every value, computed
            // there whole (an aggregate over no rows already has its value over no rows).
            let values = group |> List.map (fun a -> a, opts.Fresh "value")
            let oneRow = LogicalPlan.Project(rows, values |> List.map (fun (a, name) -> name, rename a.Value))
            keepOnly (constantKey opts outer oneRow) (outerColumns @ (values |> List.map snd)),
            values |> List.map (fun (a, name) -> a.Scope, selectByOuterOnly a (ScalarExpr.Column name))
        else

        let ranked = if theta.IsEmpty then None else tryRankCount opts scope outer head.Rows correlation aggregates
        let joined =
            match keys, theta with
            | _, [] ->
                let grouped = LogicalPlan.GroupBy(keyedRows, keyNames |> List.map ScalarExpr.Column, namedAggregates, None, false)
                LogicalPlan.Join(outer, grouped, outerKeys, keyNames |> List.map ScalarExpr.Column, JoinKind.Left, None, JoinKeyCoalescing.Default, nullsEqual, true)
            | _ when ranked.IsSome ->
                // How many rows of the group are above or below each row: its rank in the group.
                LogicalPlan.WithColumns(outer, [ (snd aggregateColumns.Head, ranked.Value) ])
            | _ ->
                // Theta conditions: join the rows to each outer row, filter, and aggregate per outer row.
                let rid = opts.Fresh "rid"
                let indexed = LogicalPlan.WithRowIndex(outer, rid, Some 0u)
                let pairs =
                    if keys.IsEmpty then
                        LogicalPlan.Join(indexed, rows, [], [], JoinKind.Cross, None, JoinKeyCoalescing.KeepBoth, false, true)
                    else
                        LogicalPlan.Join(indexed, keyedRows, outerKeys, keyNames |> List.map ScalarExpr.Column, JoinKind.Inner, None, JoinKeyCoalescing.Default, nullsEqual, true)
                let matched = LogicalPlan.Filter(pairs, (conjoin theta).Value)
                let grouped = LogicalPlan.GroupBy(matched, [ ScalarExpr.Column rid ], namedAggregates, None, false)
                LogicalPlan.Join(indexed, grouped, [ ScalarExpr.Column rid ], [ ScalarExpr.Column rid ], JoinKind.Left, None, JoinKeyCoalescing.Default, false, true)

        let attachedSchema = SchemaInference.inferPlanSchema joined
        let filled (aggregate: ScalarExpr) =
            let name = aggregateColumns |> List.find (fun (a, _) -> a = aggregate) |> snd
            let column = ScalarExpr.Column name
            let aggregateType =
                attachedSchema.TryFindField name |> Option.map (fun f -> f.DataType) |> Option.defaultValue LogicalType.Unknown
            match emptyValue aggregate aggregateType with
            | Some empty -> ScalarExpr.Function(ScalarFunction.FillNull, [ column; empty ], LogicalType.Unknown)
            | None -> column
        let replacements = group |> List.map (fun a -> a.Scope, selectByOuterOnly a (replaceAggregations filled a.Value))
        keepOnly joined (outerColumns @ (aggregateColumns |> List.map snd)), replacements

    /// Attaches a row-valued uncorrelated scalar subquery: its single value, failing on more than one row.
    let private attachRowScalar (opts: Options) (nested: LogicalPlan -> LogicalPlan) (outer: LogicalPlan) (s: RowScalar) : LogicalPlan * (int * ScalarExpr) =
        if not opts.SupportsAssertions then
            unsupported "a scalar subquery that is not an aggregate needs a backend that can raise"
        let column = singleColumn s.Plan
        let name = opts.Fresh "scalar"
        let oneRow = LogicalPlan.Project(nested s.Plan, [ (name, onlyRow column) ])
        keepOnly (constantKey opts outer oneRow) (columnsOf outer @ [ name ]), (s.Scope, ScalarExpr.Column name)

    /// SQL's IN as a value (nullsEqual = false anywhere but a positive filter conjunct): true on a match; else false
    /// when the subquery has no row; else null when the target is null or the subquery gives a null; else false. The
    /// match is the IN itself (its membership an equi key); emptiness and nulls are an EXISTS and a count over the
    /// subquery's rows, each under a scope of its own, which one grouping computes. By the IN's scope: the expression
    /// that stands for it.
    let private expandSqlIn (opts: Options) (exprs: ScalarExpr list) : Map<int, ScalarExpr> =
        let mutable next = (exprs |> List.map LogicalPlanOps.scopesOf |> Set.unionMany |> Seq.fold max 0) + 1
        let fresh () =
            next <- next + 1
            next - 1
        exprs
        |> List.collect ScalarExprOps.subqueries
        |> List.distinct
        |> List.choose (fun (scope, plan, kind) ->
            match kind with
            | SubqueryKind.In(target, false) ->
                let input, value =
                    match stripDistinct plan with
                    | LogicalPlan.Project(input, [ (_, value) ]) when not (readsOtherRows value) -> input, value
                    | other -> other, ScalarExpr.Column(singleColumn other)
                // A value that reads the outer row is a column of the rows, which the three parts then share.
                let input, value, plan =
                    if reads scope value then
                        let name = opts.Fresh "in"
                        let valued = LogicalPlan.WithColumns(input, [ (name, value) ])
                        valued, ScalarExpr.Column name, LogicalPlan.Project(valued, [ (name, ScalarExpr.Column name) ])
                    else
                        input, value, plan
                let rows (s: int) = LogicalPlanOps.mapOuterColumns scope (fun name t -> ScalarExpr.OuterColumn(s, name, t)) input
                let nonEmpty =
                    let s = fresh ()
                    ScalarExpr.Subquery(s, rows s, SubqueryKind.Exists)
                let hasNull =
                    let s = fresh ()
                    let nulls = ScalarExpr.Binary(BinaryOp.Gt, ScalarExpr.Aggregation(AggKind.Len, None, false), ScalarExpr.Aggregation(AggKind.Count, Some value, false))
                    ScalarExpr.Subquery(s, LogicalPlan.Project(rows s, [ ("__nulls", nulls) ]), SubqueryKind.Scalar)
                let bool b = ScalarExpr.Literal(LiteralValue.Bool b)
                let unknown =
                    ScalarExpr.Conditional(
                        ScalarExpr.Binary(BinaryOp.Or, ScalarExpr.Unary(UnaryOp.IsNull, target), hasNull),
                        ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Boolean),
                        bool false)
                let value =
                    ScalarExpr.Conditional(
                        ScalarExpr.Subquery(scope, plan, kind),
                        bool true,
                        ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.Not, nonEmpty), bool false, unknown))
                Some(scope, value)
            | _ -> None)
        |> Map.ofList

    /// Attaches every subquery of the expressions: the outer plan with their columns, and their replacements.
    let private attachAll (opts: Options) (nested: LogicalPlan -> LogicalPlan) (outer: LogicalPlan) (exprs: ScalarExpr list) : LogicalPlan * Map<int, ScalarExpr> =
        let sqlIns = expandSqlIn opts exprs
        // Each SQL IN's expansion holds the IN (its match), whose replacement the expansion then takes in.
        let exprs = exprs |> List.map (replaceSubqueries sqlIns.TryFind)
        let subqueries = exprs |> List.collect ScalarExprOps.subqueries |> List.distinct
        if (subqueries |> List.distinctBy (fun (scope, _, _) -> scope)).Length <> subqueries.Length then
            failwith "[Samidare Bug] Two different subqueries of one node share a scope."
        let outer, number = numbered opts outer (subqueries |> List.map (fun (scope, plan, _) -> scope, plan))
        let uncorrelate = uncorrelator opts (outer, number)
        let reduced = subqueries |> List.map (fun (scope, plan, kind) -> analyze opts uncorrelate scope plan kind)
        let groups =
            reduced
            |> List.choose (function Reduced.Aggregated a -> Some a | Reduced.RowScalar _ -> None)
            |> List.groupBy (fun a ->
                // Equal rows and correlation up to the scope: OuterColumns compared by name.
                a.Rows, a.Correlation |> List.map (outerAsColumns a.Scope))
            |> List.map snd
        let plan, replacements =
            groups
            |> List.fold
                (fun (plan, acc) group ->
                    let plan', rs = attach opts nested plan group
                    plan', acc @ rs)
                (outer, [])
        let plan, replacements =
            reduced
            |> List.choose (function Reduced.RowScalar r -> Some r | Reduced.Aggregated _ -> None)
            |> List.fold
                (fun (plan, acc) r ->
                    let plan', replacement = attachRowScalar opts nested plan r
                    plan', acc @ [ replacement ])
                (plan, replacements)
        let replacements = Map replacements
        let expanded = sqlIns |> Map.map (fun _ expansion -> replaceSubqueries replacements.TryFind expansion)
        plan, Map.fold (fun acc scope e -> Map.add scope e acc) replacements expanded

    /// A filter conjunct `Exists(a) OR Exists(b) OR ...` whose branches correlate by the same outer keys alone (TPC-DS
    /// Q10, Q35): one semi join with the union of the branches' keys.
    let private tryDisjunctiveSemiJoin (opts: Options) (nested: LogicalPlan -> LogicalPlan) (outer: LogicalPlan) (conjunct: ScalarExpr) : LogicalPlan option =
        let rec disjuncts (e: ScalarExpr) =
            match e with
            | ScalarExpr.Binary(BinaryOp.Or, l, r) -> disjuncts l @ disjuncts r
            | other -> [ other ]
        match disjuncts conjunct with
        | [ _ ] -> None
        | branches ->
            let columns = columnsOf outer
            let outer, number =
                numbered opts outer (branches |> List.choose (function ScalarExpr.Subquery(scope, plan, _) -> Some(scope, plan) | _ -> None))
            let keyed =
                branches
                |> List.map (fun b ->
                    match b with
                    | ScalarExpr.Subquery(scope, plan, ((SubqueryKind.Exists | SubqueryKind.In(_, true)) as kind)) ->
                        match analyze opts (uncorrelator opts (outer, number)) scope plan kind with
                        | Reduced.Aggregated a ->
                            let c = classify scope a.Correlation
                            if c.Keys.IsEmpty || not c.Theta.IsEmpty || not c.OuterOnly.IsEmpty then None else Some(a.Rows, c.Keys)
                        | Reduced.RowScalar _ -> None
                    | _ -> None)
            if keyed |> List.exists Option.isNone then
                None
            else
                let keyed = keyed |> List.map Option.get
                let outerSide (keys: (ScalarExpr * ScalarExpr * bool) list) = keys |> List.map (fun (_, o, n) -> o, n)
                let first = outerSide (snd keyed.Head)
                if keyed |> List.exists (fun (_, keys) -> outerSide keys <> first) then
                    None
                else
                    let keyNames = first |> List.map (fun _ -> opts.Fresh "key")
                    let nullsEqual, _ = joinNulls (snd keyed.Head)
                    let union =
                        keyed
                        |> List.map (fun (rows, keys) ->
                            let _, guards = joinNulls keys
                            let rows =
                                match conjoin guards with
                                | Some guard -> LogicalPlan.Filter(rows, guard)
                                | None -> rows
                            LogicalPlan.Project(nested rows, List.zip keyNames (keys |> List.map (fun (i, _, _) -> i))))
                        |> List.reduce (fun a b -> LogicalPlan.Union(a, b, true))
                    let joined =
                        LogicalPlan.Join(
                            outer,
                            union,
                            first |> List.map fst,
                            keyNames |> List.map ScalarExpr.Column,
                            JoinKind.Semi,
                            None,
                            JoinKeyCoalescing.Default,
                            nullsEqual
                        , true)
                    Some(if number.IsSome then keepOnly joined columns else joined)

    /// A filter conjunct `[Not] Exists` / `[Not] In` whose correlation is equi keys alone, as a semi or anti join.
    let private trySemiJoin (opts: Options) (nested: LogicalPlan -> LogicalPlan) (outer: LogicalPlan) (conjunct: ScalarExpr) : LogicalPlan option =
        let negated, core =
            match conjunct with
            | ScalarExpr.Unary(UnaryOp.Not, inner) -> true, inner
            | other -> false, other
        match core with
        | ScalarExpr.Binary(BinaryOp.Or, _, _) when not negated -> tryDisjunctiveSemiJoin opts nested outer core
        | ScalarExpr.Subquery(scope, plan, ((SubqueryKind.Exists | SubqueryKind.In _) as kind)) ->
            match kind with
            // SQL's NOT IN is no anti join (a null leaves it open) but where there is none on either side.
            | SubqueryKind.In(target, false) when
                negated
                && (let facts = NeverNull()
                    not (facts.Of(outer, target) && facts.Of(plan, ScalarExpr.Column(singleColumn plan))))
                ->
                None
            | _ ->
                let columns = columnsOf outer
                let outer, number = numbered opts outer [ scope, plan ]
                match analyze opts (uncorrelator opts (outer, number)) scope plan kind with
                | Reduced.Aggregated a ->
                    let correlation = classify scope a.Correlation
                    // An uncorrelated Exists (no key, no theta) is attached instead; so is a negated one with a
                    // condition on the outer row alone (`!Any(y => p && q(x))` keeps the rows where q(x) is not true).
                    // (Beside theta conditions it is one more of them: of the pairs it leaves no row matches.)
                    if (correlation.Keys.IsEmpty && correlation.Theta.IsEmpty) || (negated && not correlation.OuterOnly.IsEmpty && correlation.Theta.IsEmpty) then
                        None
                    elif not correlation.Theta.IsEmpty then
                        // Theta conditions: the outer rows (indexed) that some row matches, by a semi or anti join on
                        // the index.
                        let outer =
                            match conjoin correlation.OuterOnly with
                            | Some condition when not negated -> LogicalPlan.Filter(outer, condition)
                            | _ -> outer
                        let readColumns =
                            Set.unionMany [
                                yield! correlation.Keys |> List.map (fun (i, _, _) -> ScalarExprOps.collectColumns i)
                                yield! correlation.Theta |> List.map ScalarExprOps.collectColumns
                            ]
                            |> Set.toList
                        let renames = readColumns |> List.map (fun c -> c, opts.Fresh "in")
                        let rename = ScalarExprOps.renameColumns (Map renames)
                        let rows = LogicalPlan.Project(nested a.Rows, renames |> List.map (fun (c, fresh) -> fresh, ScalarExpr.Column c))
                        let keys = correlation.Keys |> List.map (fun (i, o, n) -> rename i, o, n)
                        let nullsEqual, nullGuards = joinNulls keys
                        let rows =
                            match conjoin nullGuards with
                            | Some guard -> LogicalPlan.Filter(rows, guard)
                            | None -> rows
                        let rid = opts.Fresh "rid"
                        let indexed = LogicalPlan.WithRowIndex(outer, rid, Some 0u)
                        let pairs =
                            if keys.IsEmpty then
                                LogicalPlan.Join(indexed, rows, [], [], JoinKind.Cross, None, JoinKeyCoalescing.KeepBoth, false, true)
                            else
                                let keyNames = keys |> List.map (fun _ -> opts.Fresh "key")
                                let keyed = LogicalPlan.WithColumns(rows, List.zip keyNames (keys |> List.map (fun (i, _, _) -> i)))
                                LogicalPlan.Join(indexed, keyed, keys |> List.map (fun (_, o, _) -> o), keyNames |> List.map ScalarExpr.Column, JoinKind.Inner, None, JoinKeyCoalescing.Default, nullsEqual, true)
                        let theta = (if negated then correlation.OuterOnly else []) @ correlation.Theta |> List.map (rename >> outerAsColumns scope)
                        let matched =
                            LogicalPlan.Distinct(LogicalPlan.Project(LogicalPlan.Filter(pairs, (conjoin theta).Value), [ (rid, ScalarExpr.Column rid) ]), None, DistinctKeep.Any, false)
                        let joined =
                            LogicalPlan.Join(indexed, matched, [ ScalarExpr.Column rid ], [ ScalarExpr.Column rid ], (if negated then JoinKind.Anti else JoinKind.Semi), None, JoinKeyCoalescing.Default, false, true)
                        Some(keepOnly joined columns)
                    else
                        let outer =
                            match conjoin correlation.OuterOnly with
                            | Some condition -> LogicalPlan.Filter(outer, condition)
                            | None -> outer
                        let nullsEqual, nullGuards = joinNulls correlation.Keys
                        let rows =
                            match conjoin nullGuards with
                            | Some guard -> LogicalPlan.Filter(nested a.Rows, guard)
                            | None -> nested a.Rows
                        // The inner key expressions are the join's right keys: a semi or anti join keeps left columns only.
                        let joined =
                            LogicalPlan.Join(
                                outer,
                                rows,
                                correlation.Keys |> List.map (fun (_, o, _) -> o),
                                correlation.Keys |> List.map (fun (i, _, _) -> i),
                                (if negated then JoinKind.Anti else JoinKind.Semi),
                                None,
                                JoinKeyCoalescing.Default,
                                nullsEqual
                            , true)
                        Some(if number.IsSome then keepOnly joined columns else joined)
                | Reduced.RowScalar _ -> None
        | _ -> None

    // =========================================================================
    // Lateral joins
    // =========================================================================

    /// `Lateral(left, scope, right, ..)` as a join of the left rows with the right side's rows for all of them at once.
    /// `left` holds no subquery; `nested` replaces those of the right side, once its own correlation is gone.
    let private joinLateral (opts: Options) (nested: LogicalPlan -> LogicalPlan) (left: LogicalPlan) (scope: int) (right: LogicalPlan) (keepsUnmatched: bool) (suffix: string option) : LogicalPlan =
        let leftColumns = columnsOf left
        let joinedColumns = columnsOf (LogicalPlan.Lateral(left, scope, right, keepsUnmatched, suffix))
        // The right side's columns under their names in the result, which no left column has.
        let results = List.zip (columnsOf right) (List.skip leftColumns.Length joinedColumns)
        let left, number = numbered opts left [ scope, right ]
        let rows, correlation =
            let pulled =
                pull opts scope right
                |> Option.map (fun (rows, pulled) -> rows, classify scope pulled)
                // A condition beside the keys decides whether a left row has any row: not one to filter the joined rows by.
                |> Option.filter (fun (_, correlation) -> not keepsUnmatched || (correlation.Theta.IsEmpty && correlation.OuterOnly.IsEmpty))
            match pulled with
            | Some pulled -> pulled
            | None ->
                let rows, correlation = joinOuterValues opts (left, number) scope right
                rows, classify scope correlation
        let nullsEqual, nullGuards = joinNulls correlation.Keys
        let rows =
            match conjoin nullGuards with
            | Some guard -> LogicalPlan.Filter(nested rows, guard)
            | None -> nested rows
        let keys = correlation.Keys |> List.map (fun (inner, outer, _) -> opts.Fresh "key", inner, outer)
        let conditionColumns =
            correlation.Theta |> List.map ScalarExprOps.collectColumns |> Set.unionMany |> Set.toList |> List.map (fun c -> c, opts.Fresh "in")
        let rows =
            LogicalPlan.Project(rows, [
                yield! results |> List.map (fun (c, name) -> name, ScalarExpr.Column c)
                yield! keys |> List.map (fun (name, inner, _) -> name, inner)
                yield! conditionColumns |> List.map (fun (c, name) -> name, ScalarExpr.Column c) ])
        let left =
            match conjoin correlation.OuterOnly with
            | Some condition -> LogicalPlan.Filter(left, condition)
            | None -> left
        let pairs =
            if not keys.IsEmpty then
                let how = if keepsUnmatched then JoinKind.Left else JoinKind.Inner
                LogicalPlan.Join(left, rows, keys |> List.map (fun (_, _, outer) -> outer), keys |> List.map (fun (name, _, _) -> ScalarExpr.Column name), how, None, JoinKeyCoalescing.Default, nullsEqual, true)
            elif keepsUnmatched then
                constantKey opts left rows
            else
                LogicalPlan.Join(left, rows, [], [], JoinKind.Cross, None, JoinKeyCoalescing.KeepBoth, false, true)
        let matched =
            match correlation.Theta |> List.map (ScalarExprOps.renameColumns (Map conditionColumns) >> outerAsColumns scope) |> conjoin with
            | Some condition -> LogicalPlan.Filter(pairs, condition)
            | None -> pairs
        keepOnly matched joinedColumns

    // =========================================================================
    // Nodes and plans
    // =========================================================================

    /// Replaces every subquery of a plan that reads no enclosing row: each node's after its inputs', and those inside a
    /// subquery's plan once its own correlation is gone (see the module's summary).
    let rec private decorrelatePlan (opts: Options) (plan: LogicalPlan) : LogicalPlan =
        plan
        |> LogicalPlanOps.sharedOnce (fun decorrelatePlan plan ->
            let plan = LogicalPlanOps.mapInputs decorrelatePlan plan
            if not (LogicalPlanOps.perRowPlans plan).IsEmpty || LogicalPlanOps.expressionsOf plan |> List.exists ScalarExprOps.containsSubquery then
                decorrelateNode opts plan
            else
                plan)

    and private decorrelateNode (opts: Options) (node: LogicalPlan) : LogicalPlan =
        let nested = decorrelatePlan opts
        let check (input: LogicalPlan) =
            if LogicalPlanOps.containsSubqueries input then
                failwith "[Samidare Bug] Decorrelation of a node whose input still holds a subquery."
        /// The subqueries in aggregates' arguments (and grouping keys) are evaluated per input row: each argument
        /// holding one becomes a column of a WithColumns below, decorrelated there; `rebuild` takes that input and the
        /// expressions with the columns in place (SQL `sum((SELECT ...))`).
        let perRow (input: LogicalPlan) (keys: ScalarExpr list) (exprs: ScalarExpr list) (rebuild: LogicalPlan -> ScalarExpr list -> ScalarExpr list -> LogicalPlan) =
            check input
            let hoisted = ResizeArray<string * ScalarExpr>()
            let hoist (e: ScalarExpr) =
                if ScalarExprOps.containsSubquery e then
                    // (One column for equal expressions: a condition written under a value and under its keys stays one condition.)
                    match hoisted |> Seq.tryFind (fun (_, known) -> known = e) with
                    | Some(name, _) -> ScalarExpr.Column name
                    | None ->
                        let name = opts.Fresh "__sqarg"
                        hoisted.Add((name, e))
                        ScalarExpr.Column name
                else
                    e
            /// Under the steps over a group's rows (`Filter`, `SortBy`, `Slice`) each part is a value of a row: the value, a
            /// condition and a key become columns apart, never the step itself, which has no value for each row
            /// (SQL `array_agg(x ORDER BY y) FILTER (WHERE x IN (SELECT ...))`).
            let rec holdsStep (e: ScalarExpr) =
                match e with
                | ScalarExpr.Function((ScalarFunction.Filter | ScalarFunction.IsFirstDistinct | ScalarFunction.ReverseRows | ScalarFunction.Unique), _, _)
                | ScalarExpr.SortBy _
                | ScalarExpr.Slice _ -> true
                | ScalarExpr.Subquery _ -> false
                | _ -> ScalarExprOps.children e |> List.exists holdsStep
            let rec hoistRows (e: ScalarExpr) =
                match e with
                | ScalarExpr.Function((ScalarFunction.Filter | ScalarFunction.IsFirstDistinct | ScalarFunction.ReverseRows | ScalarFunction.Unique) as step, parts, t) ->
                    ScalarExpr.Function(step, parts |> List.map hoistRows, t)
                | ScalarExpr.SortBy(rows, keys) -> ScalarExpr.SortBy(hoistRows rows, keys |> List.map (fun key -> { key with Expr = hoistRows key.Expr }))
                | ScalarExpr.Slice(rows, offset, length) -> ScalarExpr.Slice(hoistRows rows, offset, length)
                // (A value computed from such steps: `Cast(Filter(v, p))`.)
                | ScalarExpr.Subquery _ -> hoist e
                | _ when holdsStep e -> mapChildren hoistRows e
                | _ -> hoist e
            let rec inAggregates (e: ScalarExpr) =
                match e with
                | ScalarExpr.Aggregation(kind, Some arg, distinct) -> ScalarExpr.Aggregation(kind, Some(hoistRows arg), distinct)
                | ScalarExpr.Function(ScalarFunction.Implode, rows :: flags, t) -> ScalarExpr.Function(ScalarFunction.Implode, hoistRows rows :: flags, t)
                | _ -> mapChildren inAggregates e
            let keys = keys |> List.map (function ScalarExpr.Alias(k, n) -> ScalarExpr.Alias(hoist k, n) | k -> hoist k)
            let exprs = exprs |> List.map inAggregates
            if exprs |> List.exists ScalarExprOps.containsSubquery then
                unsupported "a subquery over the result of aggregates"
            rebuild (decorrelateNode opts (LogicalPlan.WithColumns(input, List.ofSeq hoisted))) keys exprs
        match node with
        | LogicalPlan.Lateral(left, scope, right, keepsUnmatched, suffix) ->
            check left
            joinLateral opts nested left scope right keepsUnmatched suffix
        | LogicalPlan.GroupBy(input, keys, aggs, having, maintainOrder) ->
            perRow input keys ((aggs |> List.map snd) @ Option.toList having) (fun input keys exprs ->
                let aggs = List.map2 (fun (n, _) e -> n, e) aggs (List.truncate aggs.Length exprs)
                LogicalPlan.GroupBy(input, keys, aggs, (if having.IsSome then Some(List.last exprs) else None), maintainOrder))
        | LogicalPlan.Project(input, projections) when projections |> List.exists (snd >> ScalarExprOps.aggregatesRows) ->
            perRow input [] (List.map snd projections) (fun input _ exprs -> LogicalPlan.Project(input, List.map2 (fun (n, _) e -> n, e) projections exprs))
        | LogicalPlan.Filter(input, predicate) ->
            check input
            let plain, withSubqueries = conjuncts predicate |> List.partition (ScalarExprOps.containsSubquery >> not)
            let outer =
                match conjoin plain with
                | Some p -> LogicalPlan.Filter(input, p)
                | None -> input
            let outer, rest =
                withSubqueries
                |> List.fold
                    (fun (plan, rest) conjunct ->
                        match trySemiJoin opts nested plan conjunct with
                        | Some joined -> joined, rest
                        | None -> plan, rest @ [ conjunct ])
                    (outer, [])
            match rest with
            | [] -> outer
            | _ ->
                let attached, replacements = attachAll opts nested outer rest
                let predicate' = (conjoin rest).Value |> replaceSubqueries replacements.TryFind
                keepOnly (LogicalPlan.Filter(attached, predicate')) (columnsOf input)
        | LogicalPlan.Project(input, projections) ->
            check input
            let attached, replacements = attachAll opts nested input (List.map snd projections)
            LogicalPlan.Project(attached, projections |> List.map (fun (n, e) -> n, replaceSubqueries replacements.TryFind e))
        | LogicalPlan.WithColumns(input, columns) ->
            check input
            if columns |> List.exists (snd >> ScalarExprOps.aggregatesRows) then
                unsupported "a subquery in an aggregating projection"
            let inputColumns = columnsOf input
            let attached, replacements = attachAll opts nested input (List.map snd columns)
            let withColumns =
                LogicalPlan.WithColumns(attached, columns |> List.map (fun (n, e) -> n, replaceSubqueries replacements.TryFind e))
            let added = columns |> List.map fst |> List.filter (fun n -> not (List.contains n inputColumns)) |> List.distinct
            keepOnly withColumns (inputColumns @ added)
        | _ -> unsupported "a subquery outside a filter or a projection"

    let private guarded (replace: unit -> LogicalPlan) : Result<LogicalPlan, string> =
        try
            let plan = replace ()
            if LogicalPlanOps.containsSubqueries plan then Error "a subquery in a place no rule reads" else Ok plan
        with Unsupported message ->
            Error message

    /// Replaces the subqueries of one Filter, Project or WithColumns, or one lateral join, whose input holds none; Error names the shape
    /// that cannot be replaced. A node inside a subquery that still reads an enclosing row comes back as it is: the
    /// subqueries in it are replaced with the enclosing one, after it.
    let tryNode (opts: Options) (node: LogicalPlan) : Result<LogicalPlan, string> =
        if LogicalPlanOps.readsEnclosingRow node then Ok node else guarded (fun () -> decorrelateNode opts node)

    /// Replaces every subquery of a plan, the outermost first.
    let tryPlan (opts: Options) (plan: LogicalPlan) : Result<LogicalPlan, string> =
        if LogicalPlanOps.readsEnclosingRow plan then
            Error "the plan reads a row of the query around it"
        else
            guarded (fun () -> decorrelatePlan opts plan)
