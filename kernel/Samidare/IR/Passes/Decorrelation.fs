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
/// equality with them, a null with a null.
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
/// Anything else (correlation under a limit, sort, grouping, join or window; a row-valued correlated scalar) is
/// reported as unsupported, never guessed: the frontend then evaluates that part otherwise.
module internal Decorrelation =

    type Options =
        {
            /// A fresh column name with the given hint, unique within the compilation and the same on every
            /// compilation of the same query.
            Fresh: string -> string
            /// Whether the backend can raise (AssertCount): a scalar subquery that is not an aggregate needs it to
            /// fail on several rows.
            SupportsAssertions: bool
        }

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
        | _ -> ScalarExprOps.children expr |> List.collect collectAggregations

    let rec private replaceAggregations (replace: ScalarExpr -> ScalarExpr) (expr: ScalarExpr) : ScalarExpr =
        match expr with
        | ScalarExpr.Aggregation _ -> replace expr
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
        | ScalarExpr.Aggregation((AggKind.Sum | AggKind.CheckedSum), _, _) -> Some(zeroOf aggregateType)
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

    /// Whether a subquery of the expression may fail the query: it must then see only the rows the correlation keeps.
    let private subqueryRaises (expr: ScalarExpr) : bool =
        let rec ofPlan (p: LogicalPlan) =
            LogicalPlanOps.expressionsOf p |> List.exists ofExpr || LogicalPlanOps.getInputs p |> List.exists ofPlan
        and ofExpr (e: ScalarExpr) =
            ScalarExprOps.raises e || ScalarExprOps.subqueries e |> List.exists (fun (_, p, _) -> ofPlan p)
        ScalarExprOps.subqueries expr |> List.exists (fun (_, p, _) -> ofPlan p)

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

    /// The plan without the conjuncts that read `scope`, and those conjuncts (over the returned plan's columns, holding
    /// no subquery). Filters commute with them; a row-local projection keeps the columns they read under fresh names.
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
                   || inputReads && (own |> List.exists readsOtherRows || correlated |> List.exists readsOtherRows) then
                    None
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
            | _ -> None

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

    /// Whether values of the type can be a join key and compared for distinctness on every backend.
    let private isKeyType (t: LogicalType) =
        match t with
        | LogicalType.ListOf _
        | LogicalType.StructOf _ -> false
        | LogicalType.Arrow arrow ->
            match arrow with
            | :? Apache.Arrow.Types.NestedType -> false
            | _ -> true
        | LogicalType.Enum _
        | LogicalType.Unknown -> true

    /// The plan's rows for every distinct combination of the outer columns of `scope` it reads, each row with the
    /// combination it is for in fresh columns, and the correlation left: those columns equal the outer row's.
    let private joinOuterValues (opts: Options) (outer: LogicalPlan) (scope: int) (plan: LogicalPlan) : LogicalPlan * ScalarExpr list =
        let outerSchema = SchemaInference.inferPlanSchema outer
        let values =
            LogicalPlanOps.outerColumns scope plan
            |> Set.toList
            |> List.map (fun c ->
                let t = outerSchema.TryFindField c |> Option.map _.DataType |> Option.defaultValue LogicalType.Unknown
                if not (isKeyType t) then
                    unsupported (sprintf "a subquery inside the subquery reads the column %s of type %s, which is no join key" c t.Display)
                c, (opts.Fresh "outer", t))
        let names = values |> List.map (fun (_, (name, _)) -> name)
        let nameOf = Map values
        // In the outer rows' order: a subquery inside may number these rows in two places, which must agree.
        let combinations =
            LogicalPlan.Distinct(LogicalPlan.Project(outer, values |> List.map (fun (c, (name, _)) -> name, ScalarExpr.Column c)), None, DistinctKeep.First, true)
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
            unsupported "the subquery correlates with its outer row under an operator other than a filter or a row-local projection"
        let seesOneRow (exprs: ScalarExpr list) = not (exprs |> List.exists readsOtherRows)
        let rec go (p: LogicalPlan) : LogicalPlan =
            match p with
            | _ when not (readsOuterRow p) ->
                LogicalPlan.Join(combinations, p, [], [], JoinKind.Cross, None, JoinKeyCoalescing.KeepBoth, false, true)
            | LogicalPlan.Filter(LogicalPlan.Filter(input, below), above) when seesOneRow [ above ] && readsOuterRow input |> not ->
                go (LogicalPlan.Filter(input, ScalarExpr.Binary(BinaryOp.And, below, above)))
            | LogicalPlan.Filter(input, predicate) when readsOuterRow input |> not ->
                // The frame of an expression that reads other rows is the input's rows, which the join would repeat.
                if not (seesOneRow [ predicate ]) then unnestable ()
                joinPairs opts combinations (Set.ofList names) input (onRow predicate)
            | LogicalPlan.Filter(input, predicate) when seesOneRow [ predicate ] -> LogicalPlan.Filter(go input, onRow predicate)
            | LogicalPlan.Project(input, projections) when seesOneRow (List.map snd projections) ->
                LogicalPlan.Project(go input, (projections |> List.map (fun (n, e) -> n, onRow e)) @ kept)
            | LogicalPlan.WithColumns(input, columns) when seesOneRow (List.map snd columns) ->
                LogicalPlan.WithColumns(go input, columns |> List.map (fun (n, e) -> n, onRow e))
            | LogicalPlan.Shared(_, input) -> go input
            | _ -> unnestable ()
        go plan, values |> List.map (fun (c, (name, t)) -> ScalarExpr.Binary(BinaryOp.EqMissing, ScalarExpr.Column name, ScalarExpr.OuterColumn(scope, c, t)))

    /// What takes the correlation out of a subquery's rows: its scope and plan to the rows without it, and the
    /// correlation (over the rows' columns, holding no subquery).
    type private Uncorrelate = int -> LogicalPlan -> LogicalPlan * ScalarExpr list

    /// For the subqueries of one node over the rows of `outer`. Those with equal plans up to their scope (the parts of
    /// a SQL NOT IN, of a comparison with ALL) get the same joined rows, and so share a grouping.
    let private uncorrelator (opts: Options) (outer: LogicalPlan) : Uncorrelate =
        let joined = System.Collections.Generic.Dictionary<LogicalPlan, LogicalPlan * ScalarExpr list>(HashIdentity.Structural)
        fun scope plan ->
            match pull opts scope plan with
            | Some pulled -> pulled
            | None ->
                // No subquery has the number 0.
                let rec at (target: int) (from: int) (e: ScalarExpr) =
                    match e with
                    | ScalarExpr.OuterColumn(s, c, t) when s = from -> ScalarExpr.OuterColumn(target, c, t)
                    | _ -> mapChildren (at target from) e
                let shape = LogicalPlanOps.mapOuterColumns scope (fun c t -> ScalarExpr.OuterColumn(0, c, t)) plan
                let rows, correlation =
                    match joined.TryGetValue shape with
                    | true, found -> found
                    | _ ->
                        let found = joinOuterValues opts outer 0 shape
                        joined.[shape] <- found
                        found
                rows, correlation |> List.map (at scope 0)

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
        | names -> unsupported (sprintf "a subquery whose value is read has %d columns" names.Length)

    let private isAggregating (projections: (string * ScalarExpr) list) =
        not projections.IsEmpty && projections |> List.forall (snd >> ScalarExprOps.containsAggregation)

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

    /// Reduces the subquery with this scope.
    let private analyze (opts: Options) (uncorrelate: Uncorrelate) (scope: int) (plan: LogicalPlan) (kind: SubqueryKind) : Reduced =
        let count = ScalarExpr.Aggregation(AggKind.Len, None, false)
        let positiveCount = ScalarExpr.Binary(BinaryOp.Gt, count, ScalarExpr.Literal(LiteralValue.UInt32 0u))
        let correlated = not (LogicalPlanOps.outerColumns scope plan).IsEmpty
        match kind with
        | SubqueryKind.Scalar ->
            match plan with
            | LogicalPlan.Project(input, [ (_, value) ]) when isAggregating [ ("", value) ] ->
                // Arguments reading the outer row (`Sum(y => y.B * x.A)`) become columns of the rows, computed there.
                let input, value =
                    if not (reads scope value) then
                        input, value
                    else
                        let arguments = collectAggregations value |> List.choose (function ScalarExpr.Aggregation(_, argument, _) -> argument | _ -> None) |> List.filter (reads scope) |> List.distinct
                        let columns = arguments |> List.map (fun argument -> argument, opts.Fresh "arg")
                        let value =
                            value
                            |> replaceAggregations (fun a ->
                                match a with
                                | ScalarExpr.Aggregation(kind, Some argument, distinct) ->
                                    match columns |> List.tryFind (fun (c, _) -> c = argument) with
                                    | Some(_, name) -> ScalarExpr.Aggregation(kind, Some(ScalarExpr.Column name), distinct)
                                    | None -> a
                                | _ -> a)
                        if reads scope value then
                            unsupported "a scalar subquery whose value reads its outer row beside its aggregates"
                        LogicalPlan.WithColumns(input, columns |> List.map (fun (argument, name) -> name, argument)), value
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
            | _ when not correlated -> Reduced.RowScalar { Scope = scope; Plan = plan }
            | _ -> unsupported "a correlated scalar subquery that is not an aggregate"
        | SubqueryKind.Exists ->
            let rec rowsOf (p: LogicalPlan) =
                match p with
                | LogicalPlan.Distinct(input, _, _, _) -> rowsOf input
                | LogicalPlan.Project(input, projections) when not (isAggregating projections) -> rowsOf input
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
                | LogicalPlan.Project(input, [ (_, value) ]) when not (ScalarExprOps.containsAggregation value) -> input, value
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
        let selectByOuterOnly (a: Analysis) (value: ScalarExpr) =
            match conjoin correlation.OuterOnly with
            | Some condition -> ScalarExpr.Conditional(condition, value, replaceAggregations overNoRows a.Value)
            | None -> value

        if keys.IsEmpty && theta.IsEmpty then
            // Uncorrelated (or correlated through outer-only conditions alone): one row holds every value, computed
            // there whole (an aggregate over no rows already has its value over no rows).
            let values = group |> List.map (fun a -> a, opts.Fresh "value")
            let oneRow = LogicalPlan.Project(rows, values |> List.map (fun (a, name) -> name, rename a.Value))
            keepOnly (constantKey opts outer oneRow) (outerColumns @ (values |> List.map snd)),
            values |> List.map (fun (a, name) -> a.Scope, selectByOuterOnly a (ScalarExpr.Column name))
        else

        let joined =
            match keys, theta with
            | _, [] ->
                let grouped = LogicalPlan.GroupBy(keyedRows, keyNames |> List.map ScalarExpr.Column, namedAggregates, None, false)
                LogicalPlan.Join(outer, grouped, outerKeys, keyNames |> List.map ScalarExpr.Column, JoinKind.Left, None, JoinKeyCoalescing.Default, nullsEqual, true)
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
        let tooMany = { Kind = QueryErrorKind.InvalidOperation; Message = "A scalar subquery yielded more than one row." }
        let check = { Min = 0L; Max = Some 1L; TooFew = tooMany; TooMany = tooMany }
        let value =
            ScalarExpr.Function(
                ScalarFunction.AssertCount check,
                [ ScalarExpr.Aggregation(AggKind.Len, None, false); ScalarExpr.Aggregation(AggKind.First, Some(ScalarExpr.Column column), false) ],
                LogicalType.Unknown
            )
        let oneRow = LogicalPlan.Project(nested s.Plan, [ (name, value) ])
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
                    | LogicalPlan.Project(input, [ (_, value) ]) when not (ScalarExprOps.containsAggregation value) -> input, value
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
        let uncorrelate = uncorrelator opts outer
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
            let keyed =
                branches
                |> List.map (fun b ->
                    match b with
                    | ScalarExpr.Subquery(scope, plan, ((SubqueryKind.Exists | SubqueryKind.In(_, true)) as kind)) ->
                        match analyze opts (uncorrelator opts outer) scope plan kind with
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
                    Some(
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
                    )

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
            | SubqueryKind.In(_, false) when negated -> None
            | _ ->
                match analyze opts (uncorrelator opts outer) scope plan kind with
                | Reduced.Aggregated a ->
                    let correlation = classify scope a.Correlation
                    // An uncorrelated Exists (no key, no theta) is attached instead; so is a negated one with a
                    // condition on the outer row alone (`!Any(y => p && q(x))` keeps the rows where q(x) is not true).
                    if (correlation.Keys.IsEmpty && correlation.Theta.IsEmpty) || (negated && not correlation.OuterOnly.IsEmpty) then
                        None
                    elif not correlation.Theta.IsEmpty then
                        // Theta conditions: the outer rows (indexed) that some row matches, by a semi or anti join on
                        // the index.
                        let outer =
                            match conjoin correlation.OuterOnly with
                            | Some condition -> LogicalPlan.Filter(outer, condition)
                            | None -> outer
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
                        let theta = correlation.Theta |> List.map (rename >> outerAsColumns scope)
                        let matched =
                            LogicalPlan.Distinct(LogicalPlan.Project(LogicalPlan.Filter(pairs, (conjoin theta).Value), [ (rid, ScalarExpr.Column rid) ]), None, DistinctKeep.Any, false)
                        let joined =
                            LogicalPlan.Join(indexed, matched, [ ScalarExpr.Column rid ], [ ScalarExpr.Column rid ], (if negated then JoinKind.Anti else JoinKind.Semi), None, JoinKeyCoalescing.Default, false, true)
                        Some(keepOnly joined (columnsOf outer))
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
                        Some(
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
                        )
                | Reduced.RowScalar _ -> None
        | _ -> None

    // =========================================================================
    // Nodes and plans
    // =========================================================================

    /// Replaces every subquery of a plan that reads no enclosing row: each node's after its inputs', and those inside a
    /// subquery's plan once its own correlation is gone (see the module's summary).
    let rec private decorrelatePlan (opts: Options) (plan: LogicalPlan) : LogicalPlan =
        let plan = LogicalPlanOps.mapInputs (decorrelatePlan opts) plan
        if LogicalPlanOps.expressionsOf plan |> List.exists ScalarExprOps.containsSubquery then
            decorrelateNode opts plan
        else
            plan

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
                    let name = opts.Fresh "__sqarg"
                    hoisted.Add((name, e))
                    ScalarExpr.Column name
                else
                    e
            let rec inAggregates (e: ScalarExpr) =
                match e with
                | ScalarExpr.Aggregation(kind, Some arg, distinct) -> ScalarExpr.Aggregation(kind, Some(hoist arg), distinct)
                | _ -> mapChildren inAggregates e
            let keys = keys |> List.map (function ScalarExpr.Alias(k, n) -> ScalarExpr.Alias(hoist k, n) | k -> hoist k)
            let exprs = exprs |> List.map inAggregates
            if exprs |> List.exists ScalarExprOps.containsSubquery then
                unsupported "a subquery over the result of aggregates"
            rebuild (decorrelateNode opts (LogicalPlan.WithColumns(input, List.ofSeq hoisted))) keys exprs
        match node with
        | LogicalPlan.GroupBy(input, keys, aggs, having, maintainOrder) ->
            perRow input keys ((aggs |> List.map snd) @ Option.toList having) (fun input keys exprs ->
                let aggs = List.map2 (fun (n, _) e -> n, e) aggs (List.truncate aggs.Length exprs)
                LogicalPlan.GroupBy(input, keys, aggs, (if having.IsSome then Some(List.last exprs) else None), maintainOrder))
        | LogicalPlan.Project(input, projections) when projections |> List.exists (snd >> ScalarExprOps.containsAggregation) ->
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
            if columns |> List.exists (snd >> ScalarExprOps.containsAggregation) then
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

    /// Replaces the subqueries of one Filter, Project or WithColumns whose input holds none; Error names the shape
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
