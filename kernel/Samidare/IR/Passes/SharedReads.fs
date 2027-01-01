namespace Kaminari.Samidare.IR.Passes

open System.Collections.Generic
open Kaminari.Samidare.IR

/// Reads a table that a query names several times once, where that costs less: the rows any of its readers wants are kept in memory, and each takes its own.
///
/// Each reader of a table on its own decodes the columns it needs, of the rows its filters and the joins it is probed by leave it, for a scan is told
/// the keys of the table it is joined to. A read for all of them decodes every column that one of them needs, of every row that one of them wants, copies
/// the values, and goes through the copy for each. So a dimension of names that three branches join (TPC-DS Q38) is read once; a table of facts whose
/// first reader wants a day's rows and whose second looks two columns up (Q16) is not.
///
/// The costs are of a column's values, told apart by width alone, and rough: they are to tell a read of all from one that leaves out most. It runs behind the
/// passes that move filters and choose the joins, on tables that are decoded as they are read (ISourceDecoding), of known rows, in no order they say:
/// rows kept are not merged or grouped as they come.
module internal SharedReads =

    /// Decoding a value of 64 bits or fewer is the unit; a string's length, bytes and check, and a decimal of 128 bits, take more.
    let private decoding (isWide: bool) = if isWide then 2.0 else 1.0
    /// What a value costs that is left out behind a filter or a join's keys: its page is decompressed all the same.
    let private skipping = 0.3
    /// Copying a value into the rows kept, where a filter chooses them (else they are kept as they were decoded), and going through it there for one reader.
    let private copying = 0.5
    let private reading = 0.1
    /// Eight bytes held beyond those that come and go as blocks do: memory of their own, slow to get and to go through again.
    let private holding = 3.0
    let private heldFreely = 32.0 * 1024.0 * 1024.0
    /// One comparison of a filter.
    let private comparing = 0.5
    /// The most keys a source is told one by one.
    let private fewKeys = 4096.0
    /// The most memory the rows kept may take: a query is to hold no large table.
    let private mostBytes = 256.0 * 1024.0 * 1024.0

    /// A place that reads a table.
    type private Reader =
        {
            /// The table's columns it needs, those of its filters among them.
            Needed: Set<string>
            /// Its own filters over the table.
            Filters: ScalarExpr list
            /// The columns of the keys by which joins above leave the fewest of its rows, and the share that all of them leave.
            Keys: Set<string>
            Kept: float
        }

    /// What is asked of a node by those above it.
    type private Asked =
        {
            Columns: Set<string>
            Keys: Set<string>
            /// The share of the rows left by the join of `Keys`, and by all.
            Least: float
            Kept: float
        }

    /// How many comparisons a filter makes of a row.
    let rec private comparisons (filter: ScalarExpr) =
        match filter with
        | ScalarExpr.Binary((BinaryOp.And | BinaryOp.Or), a, b) -> comparisons a + comparisons b
        | ScalarExpr.Unary(UnaryOp.Not, inner) -> comparisons inner
        | _ -> 1

    let private columnsOf (plan: LogicalPlan) = (SchemaInference.inferPlanSchema plan).ColumnNames |> Set.ofList
    let private readBy (exprs: ScalarExpr seq) = exprs |> Seq.map ScalarExprOps.collectColumns |> Set.unionMany

    let private fromAll (columns: Set<string>) = { Columns = columns; Keys = Set.empty; Least = 1.0; Kept = 1.0 }

    /// What is asked of each input of a node; `rows`: how many a plan is estimated to have.
    let private ofInputs (rows: LogicalPlan -> float) (asked: Asked) (node: LogicalPlan) : (LogicalPlan * Asked) list =
        // The columns that some of a node's are made of.
        let madeOf (made: (string * ScalarExpr) list) (names: Set<string>) = made |> List.filter (fun (name, _) -> names.Contains name) |> List.map snd |> readBy
        match node with
        | LogicalPlan.Filter(input, predicate) -> [ input, { asked with Columns = asked.Columns + ScalarExprOps.collectColumns predicate } ]
        | LogicalPlan.Project(input, made) when made |> List.forall (snd >> ScalarExprOps.dependsOnOtherRows >> not) ->
            [ input, { asked with Columns = madeOf made asked.Columns; Keys = madeOf made asked.Keys } ]
        | LogicalPlan.Project(input, made) -> [ input, fromAll (madeOf made asked.Columns) ]
        | LogicalPlan.WithColumns(input, made) ->
            let names = made |> List.map fst |> Set.ofList
            let beneath (columns: Set<string>) = (columns - names) + madeOf made columns
            [ input, { asked with Columns = beneath asked.Columns; Keys = beneath asked.Keys } ]
        | LogicalPlan.Rename(input, existing, renamed) ->
            let back = List.zip renamed existing |> Map.ofList
            let beneath = Set.map (fun c -> back.TryFind c |> Option.defaultValue c)
            [ input, { asked with Columns = beneath asked.Columns; Keys = beneath asked.Keys } ]
        | LogicalPlan.GroupBy(input, keys, aggs, having, _) -> [ input, fromAll (readBy (keys @ List.map snd aggs @ Option.toList having)) ]
        | LogicalPlan.GroupingSets(input, spec) -> [ input, fromAll (readBy (List.map snd (spec.KeyAliases @ spec.Aggs))) ]
        | LogicalPlan.Sort(input, orderings) -> [ input, { asked with Columns = asked.Columns + readBy (orderings |> List.map _.Expr) } ]
        | LogicalPlan.Limit(input, _, _)
        | LogicalPlan.SkipLast(input, _)
        | LogicalPlan.Reverse input -> [ input, fromAll asked.Columns ]
        | LogicalPlan.WithRowIndex(input, name, _) -> [ input, fromAll (asked.Columns.Remove name) ]
        | LogicalPlan.Distinct(input, Some subset, _, _) -> [ input, fromAll (asked.Columns + Set.ofList subset) ]
        | LogicalPlan.Union(left, right, true) ->
            // (By name, but for single columns.)
            let names (plan: LogicalPlan) = (SchemaInference.inferPlanSchema plan).ColumnNames
            let beside =
                match names left, names right with
                | [ one ], [ other ] -> Set.map (fun c -> if c = one then other else c)
                | _ -> id
            [ left, asked; right, { asked with Columns = beside asked.Columns; Keys = beside asked.Keys } ]
        | LogicalPlan.Join(left, right, leftOn, rightOn, how, suffix, _, _, inOrder) ->
            let ofLeft = (SchemaInference.inferPlanSchema left).Contains
            let leftKeys = readBy leftOn
            // (A column of the right's whose name the left has too comes out with the suffix.)
            let rightColumns =
                (SchemaInference.inferPlanSchema right).ColumnNames
                |> List.filter (fun c -> asked.Columns.Contains(if ofLeft c then c + defaultArg suffix "" else c))
                |> Set.ofList
            let left' =
                let mine = { asked with Columns = Set.filter ofLeft asked.Columns + leftKeys; Keys = Set.filter ofLeft asked.Keys }
                match how with
                | JoinKind.Inner
                | JoinKind.Semi ->
                    // (The rows a join gives may be more than the left's: those of the left that meet one are not.)
                    let share = min 1.0 (rows node / max 1.0 (rows left))
                    { mine with
                        Keys = (if share < asked.Least then leftKeys else mine.Keys)
                        Least = min share asked.Least
                        Kept = share * asked.Kept }
                | JoinKind.Left
                | JoinKind.Anti -> mine
                | _ -> fromAll mine.Columns
            let right' =
                let all = fromAll (rightColumns + readBy rightOn)
                // (Of two sides in any order that with more rows is the one that is told the other's keys.)
                if how.IsInner && not inOrder && rows left < rows right then
                    let share = min 1.0 (rows node / max 1.0 (rows right))
                    if share < 1.0 then { all with Keys = readBy rightOn; Least = share; Kept = share } else all
                else all
            [ left, left'; right, right' ]
        | other -> LogicalPlanOps.getInputs other |> List.map (fun input -> input, fromAll (columnsOf input))

    let apply (sources: SourceBinding array) (plan: LogicalPlan) : LogicalPlan =
        let mayShare slot =
            slot >= 0
            && slot < sources.Length
            && (match sources.[slot] with
                | SourceBinding.Table(:? ISourceDecoding as table) -> (QueryStatistics.RowCount (table :?> ILogicalTableSource)).IsSome
                | _ -> false)
            && (KnownOrder.saidBy sources (LogicalPlanSource.Slot slot)).IsEmpty
        let scans = Dictionary<int, int>()
        plan
        |> LogicalPlanOps.sharedOnce (fun count node ->
            match node with
            | LogicalPlan.Scan(LogicalPlanSource.Slot slot, _) -> scans.[slot] <- (match scans.TryGetValue slot with | true, n -> n + 1 | _ -> 1)
            | _ -> LogicalPlanOps.getInputs node |> List.iter count)
        let repeated = scans |> Seq.filter (fun scan -> scan.Value > 1 && mayShare scan.Key) |> Seq.map _.Key |> Set.ofSeq
        if repeated.IsEmpty then
            plan
        else
            let estimates = JoinReordering.sourceEstimates sources
            let rows (plan: LogicalPlan) = fst (JoinReordering.estimate estimates plan)
            let readers = Dictionary<int, ResizeArray<Reader * float * LogicalSchema>>()
            let met = HashSet<int>()
            let mutable lastShared = 0
            let rec visit (asked: Asked) (filters: ScalarExpr list) (above: LogicalPlan) (node: LogicalPlan) =
                Depth.check ()
                match node with
                | LogicalPlan.Scan(LogicalPlanSource.Slot slot, schema) when repeated.Contains slot ->
                    let share = min 1.0 (rows above / max 1.0 (rows node))
                    let reader = { Needed = asked.Columns; Filters = filters; Keys = asked.Keys; Kept = asked.Kept }
                    match readers.TryGetValue slot with
                    | true, known -> known.Add((reader, share, schema))
                    | _ -> readers.[slot] <- ResizeArray [ reader, share, schema ]
                | LogicalPlan.Filter(input, predicate) ->
                    for beneath, asked in ofInputs rows asked node do
                        visit asked (FilterShapes.conjuncts predicate @ filters) (if filters.IsEmpty then node else above) beneath
                | LogicalPlan.Shared(id, body) ->
                    lastShared <- max lastShared id
                    if met.Add id then visit (fromAll (columnsOf body)) [] body body
                | _ ->
                    for beneath, asked in ofInputs rows asked node do
                        visit asked [] beneath beneath
            visit (fromAll (columnsOf plan)) [] plan plan

            // The filter of what is kept, where every reader has one: of conjuncts that a row alone decides, and that fail for none.
            let filterOfAll (readers: Reader seq) =
                let own = readers |> Seq.map (fun reader -> reader.Filters |> List.filter (fun e -> RepeatedSubplans.isRepeatable e && not (ScalarExprOps.dependsOnOtherRows e || ScalarExprOps.raises e))) |> Seq.distinct |> List.ofSeq
                if own |> List.exists List.isEmpty then None
                else
                    // (What `a AND b` lets through `a` does.)
                    own
                    |> List.filter (fun one -> own |> List.forall (fun other -> List.length other >= List.length one || other |> List.exists (fun e -> not (List.contains e one))))
                    |> List.map (List.reduce (fun a b -> ScalarExpr.Binary(BinaryOp.And, a, b)))
                    |> List.reduce (fun a b -> ScalarExpr.Binary(BinaryOp.Or, a, b))
                    |> Some

            let bodies = Dictionary<int, LogicalPlan>()
            for KeyValue(slot, readers) in readers do
                let _, _, schema = readers.[0]
                let isWide = schema.Fields |> List.map (fun f -> f.Name, (match f.DataType with LogicalType.Arrow(:? Apache.Arrow.Types.FixedWidthType as fixed') -> fixed'.BitWidth > 64 | _ -> true)) |> Map.ofList
                // Of the columns decoded for a share of the rows alone.
                let partly (share: float) cost = cost * (skipping + (1.0 - skipping) * share)
                let cost (columns: Set<string>) = columns |> Seq.sumBy (fun c -> decoding (isWide.TryFind c |> Option.defaultValue false))
                let scan = LogicalPlan.Scan(LogicalPlanSource.Slot slot, schema)
                // Testing filters of one reader: those of the columns that leave the fewest rows first, the others where a row is left.
                let testing (filters: ScalarExpr list) =
                    let byColumns =
                        filters
                        |> List.groupBy ScalarExprOps.collectColumns
                        |> List.map (fun (columns, tests) ->
                            columns, tests, rows (tests |> List.fold (fun plan test -> LogicalPlan.Filter(plan, test)) scan) / max 1.0 (rows scan))
                        |> List.sortBy (fun (_, _, share) -> share)
                    let compared tests = comparing * float (tests |> List.sumBy comparisons)
                    match byColumns with
                    | [] -> 0.0
                    | (columns, tests, share) :: others ->
                        let rest = readBy (others |> List.collect (fun (_, tests, _) -> tests)) - columns
                        cost columns + compared tests + partly share (cost rest) + share * compared (others |> List.collect (fun (_, tests, _) -> tests))
                let apart =
                    readers
                    |> Seq.sumBy (fun (reader, share, _) ->
                        let tested = readBy reader.Filters
                        let keys = reader.Keys - tested
                        let rest = partly (share * reader.Kept) (cost (reader.Needed - tested - keys))
                        // Of few keys the values of one column are told one by one: the others are of the rows those leave.
                        let looked =
                            if keys.IsEmpty then 0.0
                            elif reader.Kept * rows scan <= fewKeys then
                                let first = keys |> Seq.map (Set.singleton >> cost) |> Seq.min
                                first + partly reader.Kept (cost keys - first)
                            else cost keys
                        let filtersFirst = testing reader.Filters + (if reader.Filters.IsEmpty then looked else partly share (cost keys)) + rest
                        // (Few keys may be what leaves rows out, the filter then being of those left.)
                        if keys.IsEmpty then filtersFirst
                        else min filtersFirst (looked + partly reader.Kept (cost (tested - keys)) + reader.Kept * comparing * float (reader.Filters |> List.sumBy comparisons) + rest))
                let filter = filterOfAll (readers |> Seq.map (fun (reader, _, _) -> reader))
                let tested = filter |> Option.map ScalarExprOps.collectColumns |> Option.defaultValue Set.empty
                let needed = readers |> Seq.map (fun (reader, _, _) -> reader.Needed) |> Set.unionMany
                // (Readers with one filter want the same rows.)
                let share = if filter.IsNone then 1.0 else min 1.0 (readers |> Seq.map (fun (reader, share, _) -> reader.Filters, share) |> Seq.distinctBy fst |> Seq.sumBy snd)
                // (Any of several filters is tested on every row: that one of them does not hold leaves it to the others.)
                let testingAll =
                    match filter, readers |> Seq.map (fun (reader, _, _) -> reader.Filters) |> Seq.distinct |> List.ofSeq with
                    | None, _ -> 0.0
                    | Some _, [ one ] -> testing one
                    | Some all, _ -> cost tested + comparing * float (comparisons all)
                let width = needed |> Seq.sumBy (fun c -> if isWide.TryFind c = Some true then 16.0 else 8.0)
                let bytes = share * estimates.Rows slot * width
                let together =
                    testingAll
                    + partly share (cost (needed - tested))
                    + (if filter.IsSome then share * copying * float needed.Count else 0.0)
                    + share * (holding * width / 8.0) * (max 0.0 (bytes - heldFreely) / max 1.0 bytes)
                    + share * reading * (readers |> Seq.sumBy (fun (reader, _, _) -> float reader.Needed.Count))
                if together < apart && bytes <= mostBytes then
                    lastShared <- lastShared + 1
                    bodies.[slot] <- LogicalPlan.Shared(lastShared, (match filter with Some filter -> LogicalPlan.Filter(scan, filter) | None -> scan))
            if bodies.Count = 0 then
                plan
            else
                plan
                |> LogicalPlanOps.sharedOnce (fun rewrite node ->
                    match node with
                    | LogicalPlan.Scan(LogicalPlanSource.Slot slot, _) when bodies.ContainsKey slot -> bodies.[slot]
                    | _ -> LogicalPlanOps.mapInputs rewrite node)
