namespace Kaminari.Samidare.IR.Passes

open System.Collections.Generic
open Apache.Arrow.Types
open Kaminari.Samidare
open Kaminari.Samidare.IR

/// Aggregates a fact table before joining the dimension that holds the grouping columns.
///
/// `SELECT d.a, SUM(f.v) FROM f JOIN d ON f.k = d.k GROUP BY d.a` carries every fact row, with the dimension's
/// columns attached, into a grouping on those columns. Grouping on the join key first leaves at most one row per key
/// to join and to group again:
/// `SELECT d.a, SUM(p.v) FROM (SELECT k, SUM(v) AS v FROM f GROUP BY k) p JOIN d ON p.k = d.k GROUP BY d.a`.
/// A Distinct over dimension columns is the same rewrite with no aggregates.
///
/// Tables whose columns share names (an `Id` in each) are read under the names the joins give them, the later one's with
/// the join's suffix: the dimension moved above the pre-aggregation is renamed to them, so the columns above read the same.
///
/// It applies to a star of inner equi-joins, in which one dimension supplies every grouping column and every join key
/// is a column of the fact table. That dimension moves above the other joins, which is safe because they only read
/// fact columns; a row's matches in it keep their order, so groups keep their order of first appearance.
///
/// Partial aggregates stay correct however many dimension rows a key matches, since each is then summed that many
/// times, as the original rows would be. Only aggregates that split exactly are rewritten:
/// - Sum and SumOrNull over integers and decimals. Floating sums round differently in another order. A SumOrNull of
///   partial SumOrNulls is null exactly when every row's value is.
/// - Min and Max (of either NaN order), Count and Len. A partial count is multiplied by the dimension rows its key matches,
///   so the total can pass 2^32 over far fewer rows: it is taken in Int64 and narrowed strictly, which fails as the
///   count itself would.
/// - The mean of integers read as doubles, from a partial sum and count.
/// - A sum guarded by a test on dimension columns (see `decompose`).
/// - A checked sum (.NET's Sum of int and long): partial sums in its wider type, the overflow check on the total.
/// - Nothing else that may fail the query (ScalarExprOps.raises): it would see fact rows the joins remove.
///
/// When two dimensions supply the grouping columns, the fact table can still be aggregated before the unfiltered one, on
/// its join key and the other dimension's column: `GROUP BY c.name, d.year` first groups on `(f.customer, d.year)`, which
/// merges many rows when a customer buys often in a year. Nothing tells how many rows that merges; see
/// `deferrableKeyDimension` for what keeps the extra grouping cheap when it merges few. The dimension may come first in
/// the query, `(c JOIN f) JOIN d`, and then stays on the left.
///
/// When more dimensions supply them, all whole tables, each is joined after the grouping on all their join keys: no more
/// groups come of it than their row counts multiplied, a bound that the fact table must outnumber as it must a single
/// dimension (TPC-DS Q99: 10 warehouses, 20 ship modes and 24 call centers for 2.9 million rows).
///
/// A ROLLUP or other grouping sets are rewritten the same way, each level reading the pre-aggregated rows.
///
/// There are no key statistics, so the rewrite needs the fact table to outnumber the dimension, whose size bounds the
/// join key's values. The other joins' estimates are not used: they rest on fixed selectivities, and when they do
/// remove rows the grouping is cheap either way.
module internal EagerAggregation =

    /// How many times more rows than the dimension the fact table must have.
    let private minReduction = 4.0

    exception NotDecomposable

    type private Step =
        | JoinStep of right: LogicalPlan * leftKey: string * rightKey: string * suffix: string option * coalescing: JoinKeyCoalescing
        | FilterStep of predicate: ScalarExpr

    /// Through projections of plain columns: the source of each output column, and the plan beneath them.
    let rec private peelProjects (mapping: Map<string, string>) (plan: LogicalPlan) : Map<string, string> * LogicalPlan =
        match plan with
        | LogicalPlan.Project(input, columns) ->
            let plain =
                columns
                |> List.map (fun (name, expr) ->
                    match expr with
                    | ScalarExpr.Column source -> Some(name, source)
                    | _ -> None)
            if plain |> List.forall Option.isSome then
                let lower = plain |> List.map Option.get |> Map.ofList
                let composed =
                    if mapping.IsEmpty then
                        lower
                    else
                        mapping |> Map.map (fun _ source -> lower.TryFind source |> Option.defaultValue source)
                peelProjects composed input
            else
                mapping, plan
        | _ -> mapping, plan

    let rec private flatten (plan: LogicalPlan) : LogicalPlan * Step list =
        match plan with
        | LogicalPlan.Join(left, right, [ ScalarExpr.Column leftKey ], [ ScalarExpr.Column rightKey ], JoinKind.Inner, suffix, coalescing, false, joinOrdered) ->
            let fact, steps = flatten left
            fact, steps @ [ JoinStep(right, leftKey, rightKey, suffix, coalescing) ]
        // A filter that may fail the query stays where it is: the rewrite moves joins below it.
        | LogicalPlan.Filter(input, predicate) when not (ScalarExprOps.dependsOnOtherRows predicate || ScalarExprOps.raises predicate) ->
            let fact, steps = flatten input
            fact, steps @ [ FilterStep predicate ]
        | other -> other, []

    let private columnsOfPlan (plan: LogicalPlan) = (SchemaInference.inferPlanSchema plan).ColumnNames

    /// The flattened star with each joined table's columns named as the join outputs them: a column whose name the rows
    /// before it have comes out with the join's suffix (`Id` as `Id_right`). The star's columns then have names of their own,
    /// which the rewrite needs to move the joins, and the columns above read the names they read before.
    let private flattenNamed (plan: LogicalPlan) : LogicalPlan * Step list =
        let fact, steps = flatten plan
        let mutable present = Set.ofList (columnsOfPlan fact)
        let named =
            steps
            |> List.map (fun step ->
                match step with
                | JoinStep(right, leftKey, rightKey, suffix, coalescing) ->
                    let outputName name =
                        if present.Contains name then name + defaultArg suffix LinqConstants.DefaultRightSuffix else name
                    let columns = columnsOfPlan right |> List.map (fun name -> outputName name, name)
                    let key = outputName rightKey
                    present <- Set.union present (columns |> List.map fst |> Set.ofList)
                    if columns |> List.forall (fun (output, name) -> output = name) then
                        step
                    else
                        let renamed = LogicalPlan.Project(right, columns |> List.map (fun (output, name) -> output, ScalarExpr.Column name))
                        JoinStep(renamed, leftKey, key, suffix, coalescing)
                | FilterStep _ -> step)
        fact, named

    let private rebuild (fact: LogicalPlan) (steps: Step list) : LogicalPlan =
        steps
        |> List.fold
            (fun input step ->
                match step with
                | JoinStep(right, leftKey, rightKey, suffix, coalescing) ->
                    LogicalPlan.Join(input, right, [ ScalarExpr.Column leftKey ], [ ScalarExpr.Column rightKey ], JoinKind.Inner, suffix, coalescing, false, true)
                | FilterStep predicate -> LogicalPlan.Filter(input, predicate))
            fact

    let private columnsOf (plan: LogicalPlan) = (SchemaInference.inferPlanSchema plan).ColumnNames

    /// A join of the star: right input, fact key, right key, suffix and key coalescing.
    type private StarJoin = LogicalPlan * string * string * string option * JoinKeyCoalescing

    /// A whole table: nothing beneath the plan removes rows.
    let rec private isWholeTable (plan: LogicalPlan) =
        match plan with
        | LogicalPlan.Scan _ -> true
        | LogicalPlan.Shared(_, input) -> isWholeTable input
        | LogicalPlan.Project(input, columns) ->
            columns
            |> List.forall (fun (_, expr) ->
                match expr with
                | ScalarExpr.Column _ -> true
                | _ -> false)
            && isWholeTable input
        | _ -> false

    /// Every row of a table: as isWholeTable, with columns computed from their own row.
    let rec private keepsEveryRow (plan: LogicalPlan) =
        match plan with
        | LogicalPlan.Scan _ -> true
        | LogicalPlan.Shared(_, input) -> keepsEveryRow input
        | LogicalPlan.Project(input, columns) ->
            columns |> List.forall (fun (_, expr) -> not (ScalarExprOps.dependsOnOtherRows expr || ScalarExprOps.raises expr)) && keepsEveryRow input
        | _ -> false

    let private isFixedWidth (plan: LogicalPlan) (column: string) =
        match SchemaInference.inferScalarType (SchemaInference.inferPlanSchema plan) (ScalarExpr.Column column) with
        | LogicalType.Arrow(:? FixedWidthType) -> true
        | _ -> false

    /// The one dimension that supplies every key column.
    let private soleKeyDimension (keyColumns: Set<string>) (joins: StarJoin list) : StarJoin list =
        joins |> List.filter (fun (right, _, _, _, _) -> Set.isSubset keyColumns (Set.ofList (columnsOf right)))

    /// The dimension to join after pre-aggregating when two dimensions supply the key columns: the only one that is a
    /// whole table, as a filtered one removes rows first. Empty when a key column belongs to the fact table. There are
    /// no statistics to tell how many rows the pre-aggregation merges, so it must be cheap: it groups on the join key
    /// and one fixed-width column, and the deferred dimension holds a key that is not fixed-width.
    let private deferrableKeyDimension (keyColumns: Set<string>) (joins: StarJoin list) : StarJoin list =
        let keysOf (right: LogicalPlan) = Set.intersect keyColumns (Set.ofList (columnsOf right))
        match joins |> List.filter (fun (right, _, _, _, _) -> not (Set.isEmpty (keysOf right))) with
        | [ (first, _, _, _, _) as a; (second, _, _, _, _) as b ] when Set.union (keysOf first) (keysOf second) = keyColumns ->
            let deferredOver (deferred: LogicalPlan) (carrier: LogicalPlan) =
                isWholeTable deferred
                && not (isWholeTable carrier)
                && keysOf deferred |> Set.exists (isFixedWidth deferred >> not)
                && (match Set.toList (keysOf carrier) with
                    | [ column ] -> isFixedWidth carrier column
                    | _ -> false)
            if deferredOver first second then [ a ]
            elif deferredOver second first then [ b ]
            else []
        | _ -> []

    /// The dimensions that supply the key columns together, every one of them a whole table. Empty when a key column belongs
    /// to the fact table.
    let private wholeKeyDimensions (keyColumns: Set<string>) (joins: StarJoin list) : StarJoin list =
        let holding = joins |> List.filter (fun (right, _, _, _, _) -> columnsOf right |> List.exists keyColumns.Contains)
        let held = holding |> List.collect (fun (right, _, _, _, _) -> columnsOf right) |> Set.ofList
        if Set.isSubset keyColumns held && holding |> List.forall (fun (right, _, _, _, _) -> keepsEveryRow right) then holding else []

    /// The plan without the dimensions `choose` picks among its joins: those joins, in their order, and the fact columns.
    let private isolateDimension (estimate: LogicalPlan -> float * float) (choose: StarJoin list -> StarJoin list) (flat: Lazy<LogicalPlan * Step list>) =
        let fact, steps = flat.Value
        let factColumns = columnsOf fact |> Set.ofList
        let joins =
            steps
            |> List.choose (function
                | JoinStep(right, leftKey, rightKey, suffix, coalescing) -> Some(right, leftKey, rightKey, suffix, coalescing)
                | FilterStep _ -> None)
        let everyColumn = columnsOf fact @ (joins |> List.collect (fun (right, _, _, _, _) -> columnsOf right))
        let isStar = joins |> List.forall (fun (_, leftKey, _, _, _) -> factColumns.Contains leftKey)
        if not isStar || (List.distinct everyColumn).Length <> everyColumn.Length then
            None
        else
            match choose joins with
            | [] -> None
            | deferred ->
                let isDeferred (plan: LogicalPlan) = deferred |> List.exists (fun (right, _, _, _, _) -> obj.ReferenceEquals(right, plan))
                let deferredColumns = deferred |> List.collect (fun (right, _, _, _, _) -> columnsOf right) |> Set.ofList
                let filtersReadDimension =
                    steps
                    |> List.exists (function
                        | FilterStep predicate -> not (Set.isEmpty (Set.intersect (ScalarExprOps.collectColumns predicate) deferredColumns))
                        | JoinStep _ -> false)
                // No more groups than the dimensions' rows multiplied.
                let mostGroups = deferred |> List.fold (fun groups (right, _, _, _, _) -> groups * fst (estimate right)) 1.0
                if filtersReadDimension || fst (estimate fact) < minReduction * mostGroups then
                    None
                else
                    let rest =
                        steps
                        |> List.filter (function
                            | JoinStep(right, _, _, _, _) -> not (isDeferred right)
                            | FilterStep _ -> true)
                        |> rebuild fact
                    Some(rest, deferred, factColumns)

    /// As isolateDimension, for a star written with a dimension first: `(c JOIN f) JOIN d`, the dimension `c` being the
    /// one that deferrableKeyDimension picks.
    let private isolateLeadingDimension (estimate: LogicalPlan -> float * float) (keyColumns: Set<string>) (flat: Lazy<LogicalPlan * Step list>) =
        match flat.Value with
        | dimension, JoinStep(fact, dimensionKey, factKey, suffix, coalescing) :: steps when
            isWholeTable dimension && steps |> List.forall (function JoinStep _ -> true | FilterStep _ -> false)
            ->
            let factColumns = columnsOf fact |> Set.ofList
            let others =
                steps
                |> List.choose (function
                    | JoinStep(right, leftKey, rightKey, joinSuffix, joinCoalescing) -> Some(right, leftKey, rightKey, joinSuffix, joinCoalescing)
                    | FilterStep _ -> None)
            let joins: StarJoin list = (dimension, factKey, dimensionKey, suffix, coalescing) :: others
            let isStar = others |> List.forall (fun (_, leftKey, _, _, _) -> factColumns.Contains leftKey)
            let everyColumn = columnsOf fact @ (joins |> List.collect (fun (right, _, _, _, _) -> columnsOf right))
            let dimensionChosen =
                match deferrableKeyDimension keyColumns joins with
                | [ (chosen, _, _, _, _) ] -> obj.ReferenceEquals(chosen, dimension)
                | _ -> false
            if isStar && dimensionChosen && (List.distinct everyColumn).Length = everyColumn.Length && fst (estimate fact) >= minReduction * fst (estimate dimension) then
                Some(rebuild fact steps, [ List.head joins ], factColumns)
            else
                None
        | _ -> None

    /// As isolateDimension, for the dimension that holds every key, when another dimension comes first in the query:
    /// `((d JOIN f) JOIN s)` with the keys in `s`. The first join stays beneath the aggregation.
    let private isolateBehindLeadingDimension (estimate: LogicalPlan -> float * float) (keyColumns: Set<string>) (flat: Lazy<LogicalPlan * Step list>) =
        let table, allSteps = flat.Value
        let isFilterStep step =
            match step with
            | FilterStep _ -> true
            | JoinStep _ -> false
        // The leading dimension's own filters are part of it.
        let leading = rebuild table (List.takeWhile isFilterStep allSteps)
        match List.skipWhile isFilterStep allSteps with
        | (JoinStep(fact, _, _, _, _) as first) :: steps when not (List.exists isFilterStep steps) ->
            let factColumns = columnsOf fact |> Set.ofList
            let joins: StarJoin list =
                steps
                |> List.choose (function
                    | JoinStep(right, leftKey, rightKey, suffix, coalescing) -> Some(right, leftKey, rightKey, suffix, coalescing)
                    | FilterStep _ -> None)
            let everyColumn = columnsOf leading @ columnsOf fact @ (joins |> List.collect (fun (right, _, _, _, _) -> columnsOf right))
            let isStar = joins |> List.forall (fun (_, leftKey, _, _, _) -> factColumns.Contains leftKey)
            match soleKeyDimension keyColumns joins with
            | [ (dimension, _, _, _, _) ] as deferred when
                isStar
                && (List.distinct everyColumn).Length = everyColumn.Length
                && fst (estimate fact) >= minReduction * fst (estimate dimension)
                ->
                let remaining =
                    steps
                    |> List.filter (function
                        | JoinStep(right, _, _, _, _) -> not (obj.ReferenceEquals(right, dimension))
                        | FilterStep _ -> true)
                Some(rebuild leading (first :: remaining), deferred, factColumns)
            | _ -> None
        | _ -> None

    /// Integers and decimals: their sums do not depend on the order of the additions.
    let isExactNumber (schema: LogicalSchema) (expr: ScalarExpr) =
        match SchemaInference.inferScalarType schema expr with
        | LogicalType.Arrow(:? Int8Type | :? Int16Type | :? Int32Type | :? Int64Type | :? UInt8Type | :? UInt16Type | :? UInt32Type | :? UInt64Type | :? Decimal128Type) ->
            true
        | _ -> false

    let private isInteger (schema: LogicalSchema) (expr: ScalarExpr) =
        match SchemaInference.inferScalarType schema expr with
        | LogicalType.Arrow(:? Int8Type | :? Int16Type | :? Int32Type | :? Int64Type | :? UInt8Type | :? UInt16Type | :? UInt32Type | :? UInt64Type) -> true
        | _ -> false

    /// Whether `wide` is a type a checked sum of `argument` adds in (EnumResolution's checked sums) without overflowing
    /// over fewer than 2^32 rows: Int64 for integers of 32 bits or fewer, DECIMAL(38, 0) for 64 bits.
    let private widensToSum (schema: LogicalSchema) (argument: ScalarExpr) (wide: LogicalType) =
        match SchemaInference.inferScalarType schema argument, wide with
        | LogicalType.Arrow(:? Int8Type | :? Int16Type | :? Int32Type | :? UInt8Type | :? UInt16Type | :? UInt32Type), LogicalType.Arrow(:? Int64Type) -> true
        | LogicalType.Arrow(:? Int8Type | :? Int16Type | :? Int32Type | :? Int64Type | :? UInt8Type | :? UInt16Type | :? UInt32Type | :? UInt64Type),
          LogicalType.Arrow(:? Decimal128Type as d) -> d.Precision = 38 && d.Scale = 0
        | _ -> false

    /// The expression over partial results, adding the partial aggregates it needs to `partials`.
    /// A sum guarded by a test on dimension columns is summed unguarded, and the test applied to the partial sums after
    /// the join: `SUM(CASE WHEN d.day = 'Sun' THEN f.v END)` needs the test once per partial sum rather than once per fact
    /// row. A tested column that is present beneath the aggregation is added to `testColumns`, to group on as well.
    /// `own` answers first, for whoever splits aggregates of its own kind.
    let decomposeWith (own: ScalarExpr -> ScalarExpr option) (input: LogicalPlan) (factColumns: Set<string>) (partials: ResizeArray<string * ScalarExpr>) (testColumns: HashSet<string>) (guarded: bool ref) (expr: ScalarExpr) : ScalarExpr =
        let schema = SchemaInference.inferPlanSchema input
        let partialOf (aggregate: ScalarExpr) =
            match partials |> Seq.tryFind (fun (_, existing) -> existing = aggregate) with
            | Some(name, _) -> name
            | None ->
                let name = $"__ea{partials.Count}"
                partials.Add(name, aggregate)
                name
        // An argument that may fail the query is not aggregated early: fact rows the joins remove would reach it.
        let readable (argument: ScalarExpr) =
            not (ScalarExprOps.dependsOnOtherRows argument || ScalarExprOps.raises argument)
            && ScalarExprOps.collectColumns argument |> Set.forall schema.Contains
        /// The total of the partial counts `aggregate` gives, which a sum in their own type would wrap.
        let totalCount (aggregate: ScalarExpr) =
            ScalarExpr.Aggregation(AggKind.Sum, Some(ScalarExpr.Cast(ScalarExpr.Column(partialOf aggregate), LogicalTypes.Int64, true)), false)
        let rec final (node: ScalarExpr) =
            match own node with
            | Some split -> split
            | None -> finalOf node
        and finalOf (node: ScalarExpr) =
            match node with
            | ScalarExpr.Literal _ -> node
            | ScalarExpr.Alias(inner, alias) -> ScalarExpr.Alias(final inner, alias)
            | ScalarExpr.Cast(inner, target, strict) -> ScalarExpr.Cast(final inner, target, strict)
            | ScalarExpr.Unary(op, inner) -> ScalarExpr.Unary(op, final inner)
            | ScalarExpr.Binary(op, left, right) -> ScalarExpr.Binary(op, final left, final right)
            | ScalarExpr.Conditional(test, ifTrue, ifFalse) -> ScalarExpr.Conditional(final test, final ifTrue, final ifFalse)
            | ScalarExpr.Coalesce items -> ScalarExpr.Coalesce(items |> List.map final)
            // A checked sum, as .NET sums int and long: a sum in a wider integer type narrowed back, raising on overflow.
            // The partial sums in the wider type cannot overflow, and the check runs on the group's total, as before.
            | ScalarExpr.Function(ScalarFunction.CheckedNarrow, [ ScalarExpr.Aggregation(AggKind.Sum, Some(ScalarExpr.Cast(argument, wide, _)), false) as total; ScalarExpr.Literal _ as guard ], target) when
                widensToSum schema argument wide
                ->
                ScalarExpr.Function(ScalarFunction.CheckedNarrow, [ final total; guard ], target)
            // A widening cast of the guarded value (SQL sums decimals in a wider type): cast inside the guard, the same
            // values, since the cast keeps every value and cannot fail.
            | ScalarExpr.Aggregation((AggKind.Sum | AggKind.SumOrNull as kind), Some(ScalarExpr.Cast(ScalarExpr.Conditional(test, value, ScalarExpr.Literal(LiteralValue.Null _)), target, strict)), false) when
                FilterShapes.castKeepsValuesOf (SchemaInference.inferScalarType schema value) target
                ->
                let guardedCast = ScalarExpr.Conditional(test, ScalarExpr.Cast(value, target, strict), ScalarExpr.Literal(LiteralValue.Null target))
                final (ScalarExpr.Aggregation(kind, Some guardedCast, false))
            | ScalarExpr.Aggregation((AggKind.Sum | AggKind.SumOrNull as kind), Some(ScalarExpr.Conditional(test, value, (ScalarExpr.Literal(LiteralValue.Null _) as none))), false) when
                readable value
                && isExactNumber schema value
                && not (ScalarExprOps.dependsOnOtherRows test)
                && not (ScalarExprOps.containsAggregation test)
                && Set.isEmpty (Set.intersect (ScalarExprOps.collectColumns test) factColumns)
                ->
                guarded.Value <- true
                for column in ScalarExprOps.collectColumns test do
                    if schema.Contains column then testColumns.Add column |> ignore
                let partial = partialOf (ScalarExpr.Aggregation(kind, Some value, false))
                ScalarExpr.Aggregation(kind, Some(ScalarExpr.Conditional(test, ScalarExpr.Column partial, none)), false)
            | ScalarExpr.Aggregation((AggKind.Sum | AggKind.SumOrNull as kind), Some argument, false) when readable argument && isExactNumber schema argument ->
                ScalarExpr.Aggregation(kind, Some(ScalarExpr.Column(partialOf node)), false)
            // The mean of integers as doubles: the total of the partial sums over the total count, null without values.
            | ScalarExpr.Aggregation(AggKind.Mean, Some(ScalarExpr.Cast(argument, (LogicalType.Arrow(:? DoubleType) as double), _) as asDouble), false) when
                readable argument && isInteger schema argument
                ->
                let total = ScalarExpr.Aggregation(AggKind.Sum, Some(ScalarExpr.Column(partialOf (ScalarExpr.Aggregation(AggKind.Sum, Some asDouble, false)))), false)
                let count = totalCount (ScalarExpr.Aggregation(AggKind.Count, Some argument, false))
                ScalarExpr.Conditional(
                    ScalarExpr.Binary(BinaryOp.Eq, count, ScalarExpr.Literal(LiteralValue.Int64 0L)),
                    ScalarExpr.Literal(LiteralValue.Null double),
                    ScalarExpr.Binary(BinaryOp.Divide, total, ScalarExpr.Cast(count, double, false))
                )
            | ScalarExpr.Aggregation((AggKind.Min | AggKind.Max | AggKind.MinNanLargest | AggKind.MaxNanLargest as kind), Some argument, false) when readable argument ->
                ScalarExpr.Aggregation(kind, Some(ScalarExpr.Column(partialOf node)), false)
            | ScalarExpr.Aggregation(AggKind.Len, None, false) -> ScalarExpr.Cast(totalCount node, LogicalTypes.UInt32, true)
            | ScalarExpr.Aggregation(AggKind.Count, Some argument, false) when readable argument -> ScalarExpr.Cast(totalCount node, LogicalTypes.UInt32, true)
            | _ -> raise NotDecomposable
        final expr

    let private decompose = decomposeWith (fun _ -> None)

    /// The pre-aggregated rows joined with the deferred dimensions, in their order.
    let private joinDeferred (pre: LogicalPlan) (deferred: StarJoin list) : LogicalPlan =
        rebuild pre (deferred |> List.map JoinStep)

    /// The fact table's keys of the deferred dimensions.
    let private factKeysOf (deferred: StarJoin list) = deferred |> List.map (fun (_, leftKey, _, _, _) -> leftKey) |> List.distinct

    let apply (sources: SourceBinding array) (plan: LogicalPlan) : LogicalPlan =
        let estimate = JoinReordering.estimate (JoinReordering.tableEstimates sources)
        let source (mapping: Map<string, string>) name = mapping.TryFind name |> Option.defaultValue name

        /// The join of the pre-aggregated rows with the dimension, the aggregates over them, and the keys by source
        /// column, for a grouping of `input` on `keys` (output name, expression read from `input`).
        let tryPreAggregate input (keys: (string * string) list option) aggs maintainOrder =
            let mapping, chain = peelProjects Map.empty input
            // The star flattened once for every way of isolating its dimension.
            let flat = lazy (flattenNamed chain)
            keys
            |> Option.bind (fun keys ->
                let namedKeys = keys |> List.map (fun (name, column) -> name, source mapping column)
                let keyColumns = namedKeys |> List.map snd |> Set.ofList
                let isolated =
                    if keyColumns.IsEmpty then
                        None
                    else
                        isolateDimension estimate (soleKeyDimension keyColumns) flat
                        |> Option.map (fun parts -> parts, false, false)
                        |> Option.orElseWith (fun () ->
                            isolateDimension estimate (deferrableKeyDimension keyColumns) flat |> Option.map (fun parts -> parts, false, false))
                        |> Option.orElseWith (fun () ->
                            isolateDimension estimate (wholeKeyDimensions keyColumns) flat |> Option.map (fun parts -> parts, false, false))
                        |> Option.orElseWith (fun () ->
                            isolateLeadingDimension estimate keyColumns flat |> Option.map (fun parts -> parts, true, false))
                        |> Option.orElseWith (fun () ->
                            isolateBehindLeadingDimension estimate keyColumns flat |> Option.map (fun parts -> parts, false, true))
                isolated
                |> Option.bind (fun ((rest, deferred, factColumns), dimensionFirst, needsGuardedSum) ->
                    let toSource = ScalarExprOps.substitute (fun name -> mapping.TryFind name |> Option.map ScalarExpr.Column)
                    let partials = ResizeArray()
                    let testColumns = HashSet<string>()
                    let guarded = ref false
                    try
                        let finalAggs = aggs |> List.map (fun (name, expr) -> name, decompose rest factColumns partials testColumns guarded (toSource expr))
                        if partials.Count = 0 || (needsGuardedSum && not guarded.Value) then
                            None
                        else
                            let carried = Set.difference keyColumns (deferred |> List.collect (fun (right, _, _, _, _) -> columnsOf right) |> Set.ofList) |> Set.union (Set.ofSeq testColumns) |> Set.toList
                            let preKeys = factKeysOf deferred @ carried |> List.distinct |> List.map ScalarExpr.Column
                            let pre = LogicalPlan.GroupBy(rest, preKeys, List.ofSeq partials, None, maintainOrder)
                            let joined =
                                match deferred with
                                | [ (dimension, leftKey, rightKey, suffix, coalescing) ] when dimensionFirst ->
                                    LogicalPlan.Join(dimension, pre, [ ScalarExpr.Column rightKey ], [ ScalarExpr.Column leftKey ], JoinKind.Inner, suffix, coalescing, false, true)
                                | _ -> joinDeferred pre deferred
                            Some(namedKeys, joined, finalAggs)
                    with NotDecomposable ->
                        None))

        let plainKeys (keys: (string * ScalarExpr) list) =
            let named =
                keys
                |> List.map (function
                    | name, ScalarExpr.Column column -> Some(name, column)
                    | _ -> None)
            if named |> List.forall Option.isSome then Some(List.map Option.get named) else None

        let tryGroupBy input keys aggs maintainOrder =
            let named =
                keys
                |> List.map (function
                    | ScalarExpr.Column name -> name, ScalarExpr.Column name
                    | ScalarExpr.Alias(ScalarExpr.Column name, alias) -> alias, ScalarExpr.Column name
                    | other -> "", other)
            tryPreAggregate input (plainKeys named) aggs maintainOrder
            |> Option.map (fun (namedKeys, joined, finalAggs) ->
                let finalKeys =
                    namedKeys
                    |> List.map (fun (name, column) ->
                        if name = column then ScalarExpr.Column column else ScalarExpr.Alias(ScalarExpr.Column column, name))
                LogicalPlan.GroupBy(joined, finalKeys, finalAggs, None, maintainOrder))

        let tryGroupingSets input (spec: LogicalGroupingSetsSpec) =
            tryPreAggregate input (plainKeys spec.KeyAliases) spec.Aggs spec.MaintainOrder
            |> Option.map (fun (namedKeys, joined, finalAggs) ->
                let keys = namedKeys |> List.map (fun (name, column) -> name, ScalarExpr.Column column)
                LogicalPlan.GroupingSets(joined, { spec with KeyAliases = keys; Aggs = finalAggs }))

        let tryDistinct input keep maintainOrder =
            let mapping, chain = peelProjects Map.empty input
            if mapping.IsEmpty then
                None
            else
                let keyColumns = mapping |> Map.toList |> List.map snd |> Set.ofList
                (if keyColumns.IsEmpty then None else isolateDimension estimate (soleKeyDimension keyColumns) (lazy (flattenNamed chain)))
                |> Option.map (fun (rest, deferred, _) ->
                    let pre = LogicalPlan.Distinct(LogicalPlan.Project(rest, factKeysOf deferred |> List.map (fun key -> key, ScalarExpr.Column key)), None, keep, maintainOrder)
                    let joined = joinDeferred pre deferred
                    let names = columnsOf input
                    let projected = LogicalPlan.Project(joined, names |> List.map (fun name -> name, ScalarExpr.Column(source mapping name)))
                    LogicalPlan.Distinct(projected, None, keep, maintainOrder))

        let rewrite (rewrite: LogicalPlan -> LogicalPlan) (node: LogicalPlan) : LogicalPlan =
            match LogicalPlanOps.mapInputs rewrite node with
            | LogicalPlan.GroupBy(input, keys, aggs, None, maintainOrder) as grouped ->
                tryGroupBy input keys aggs maintainOrder |> Option.defaultValue grouped
            // Not keep=None: rows that repeat are none of its result, and the early Distinct would drop their keys or keep one.
            | LogicalPlan.Distinct(input, None, (DistinctKeep.First | DistinctKeep.Last | DistinctKeep.Any as keep), maintainOrder) as distinct ->
                tryDistinct input keep maintainOrder |> Option.defaultValue distinct
            | LogicalPlan.GroupingSets(input, spec) as grouping when spec.LevelMerges.IsNone ->
                tryGroupingSets input spec |> Option.defaultValue grouping
            | other -> other

        LogicalPlanOps.sharedOnce rewrite plan
