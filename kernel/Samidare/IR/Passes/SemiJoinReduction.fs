namespace Kaminari.Samidare.IR.Passes

open System.Collections.Generic
open Kaminari.Samidare.IR

/// Filters the tables beneath a join by the keys of a selective table the join reads last.
///
/// `(ss ⋈ sr ⋈ cs) ⋈ σ(item)` computes the expensive joins for every item before the filter on item removes most of
/// them. When the join key can be followed down to a table, a semi join with the selective table filters that table
/// first:
/// - Through an inner join to both sides, since its key equality makes the other side's key the same value.
/// - Through a grouping on the key: it keeps or drops whole groups.
/// - Through row-local filters and projections, and to the left of left, semi and anti joins.
///
/// The join stays, so the result only loses rows the join would remove. A semi join keeps its left order, so this does
/// not depend on the order of the rows being free, unlike join reordering. It runs after join reordering: a selective
/// table already joined first leaves nothing to reduce.
///
/// A reduction is made only when it pays for reading the selective table again and for probing the whole table: the
/// table keeps a small share of its rows, it has no more of them than the table it filters (the join order benchmark filters
/// 36 million roles by their note, and a movie's keywords are far fewer), and the reduction passes a grouping, an inner join or a left join. A column bounded from
/// both sides counts as keeping a small share, whatever the fixed selectivities say: they treat the bounds as independent,
/// when a range such as a month of dates is far narrower than either bound. A wide range makes the semi join a modest
/// waste, as the probing costs little next to the joins it precedes.
///
/// The reduction also runs the other way, when the left input is the small one: in `σ(f) ⋈ (s1 ⋈ s2)` an expensive right
/// input is computed for every key though only the left's keys can match. The same holds for a semi join, as SQL's
/// `IN (subquery)` is. The left input is then shared, to be computed once, and its keys filter the tables on the right.
/// It needs a join on the key itself in the right input, whose two sides are both filtered: sharing the left input costs
/// its filters their pushdown into the scans, which filtering one table does not repay. A shared plan on the right (a
/// common table expression) that holds such a join is copied for this consumer and the copy reduced; the other
/// consumers keep the shared plan. One that does not is filtered above the shared node.
///
/// A shared plan that every one of its consumers would copy, each for the keys of a table of its own (TPC-DS Q59's weekly sales
/// of one year and of the next), stays shared instead, reduced by the keys of all of these tables: the same rows are computed, and
/// the tables beneath are read once. It saves most where a reader cannot leave rows out unread, as in a text file.
///
/// Column statistics can show a table to be selective when the fixed selectivities do not. Its share is then scaled by how
/// much of its key range the other side uses, and the reduction must pass a large join: see `shareOfFacts` and
/// `minLargeJoinRows`. They also order the work: the reduction that keeps fewest rows runs first, and none passes a join
/// that keeps fewer rows than it does, which runs first anyway.
///
/// A correlated subquery or a lateral join leaves the small outer rows joined to the inner rows ranked, sorted or
/// grouped by the correlation's keys, over the whole inner table. Where the outer rows are far fewer, the inner rows
/// are filtered by their keys beneath that work. What the work computes for one key reads no row of another, so it loses
/// whole keys, and only those no outer row has: the join may be an inner, left or semi join, on any number of keys, and
/// match nulls.
module internal SemiJoinReduction =

    /// A copy of a shared plan that was made for one consumer: the plan's column and the table whose keys reduced it.
    type private Copy = { Key: string; Selective: LogicalPlan; SelectiveKey: string }

    /// The largest estimated share of its table's rows that a selective table may keep. A single equality is estimated
    /// at 10% and says little (TPC-DS Q36's `s_state = 'TN'` keeps every store), so it takes more evidence than that.
    let private maxSelectivity = 0.05

    /// A selective table known only from column statistics is one the fixed estimates do not rate as selective, often a
    /// wide dimension of which the facts use little (a date dimension of 200 years), so its share says less about the rows
    /// it removes. Its reduction must also pass a join with at least this many rows, where it can repay the probing.
    let private minLargeJoinRows = 100_000.0

    /// The largest share of the facts a shared plan reads that a selective table may keep for a consumer to compute
    /// its own reduced copy of the plan.
    let private maxCopyShare = 0.25

    /// How many times more rows a table must have than the key set that filters it, for filtering a join's right input by
    /// the keys of its left.
    let private minKeySetReduction = 100.0

    /// The largest share of the keys of a grouping that filtering its rows by a key set may leave for it to pay whatever the rows are. Over 50,000 to 800,000 keys and 1 to 5 million
    /// rows a quarter of the keys took 0.43 to 0.52 of the time, half of them 0.64 to 0.84, all of them 1.05 to 1.17: an estimate that is wrong costs little.
    let private maxKeyShare = 0.6

    /// How many times more rows than the key set there must be beneath a sort or a window for filtering them by the
    /// keys to pay. Both cost far more per row than a hash grouping, which needs `minKeySetReduction`.
    let private minRankedReduction = 20.0

    /// The column of the keys that reduce a shared plan for all its consumers.
    [<Literal>]
    let private sharedKey = "__shared_key"

    /// Whether the plan reads a table through row-local filters and plain renames, and if so whether it filters.
    let private tableRead (plan: LogicalPlan) =
        let isPlainColumn (expr: ScalarExpr) =
            match expr with
            | ScalarExpr.Column _ -> true
            | _ -> false
        let rec reads (node: LogicalPlan) =
            match node with
            | LogicalPlan.Scan _ -> Some false
            | LogicalPlan.Filter(input, predicate) when not (ScalarExprOps.dependsOnOtherRows predicate) ->
                reads input |> Option.map (fun _ -> true)
            | LogicalPlan.Rename(input, _, _) -> reads input
            | LogicalPlan.Project(input, columns) when columns |> List.forall (snd >> isPlainColumn) -> reads input
            | _ -> None
        reads plan

    let isFilteredTable (plan: LogicalPlan) = tableRead plan = Some true

    /// Whether the plan's filters give some column both a lower and an upper bound that are literals.
    let private hasTwoSidedRange (plan: LogicalPlan) =
        let isLiteral (expr: ScalarExpr) =
            match expr with
            | ScalarExpr.Literal _
            | ScalarExpr.Cast(ScalarExpr.Literal _, _, _) -> true
            | _ -> false
        let rec predicates (node: LogicalPlan) =
            match node with
            | LogicalPlan.Filter(input, predicate) -> FilterShapes.conjuncts predicate @ predicates input
            | _ -> []
        let bounds =
            predicates plan
            |> List.choose (function
                | ScalarExpr.Binary((BinaryOp.Gt | BinaryOp.GtEq), ScalarExpr.Column name, bound)
                | ScalarExpr.Binary((BinaryOp.Lt | BinaryOp.LtEq), bound, ScalarExpr.Column name) when isLiteral bound -> Some(name, true)
                | ScalarExpr.Binary((BinaryOp.Lt | BinaryOp.LtEq), ScalarExpr.Column name, bound)
                | ScalarExpr.Binary((BinaryOp.Gt | BinaryOp.GtEq), bound, ScalarExpr.Column name) when isLiteral bound -> Some(name, false)
                | _ -> None)
        bounds |> List.exists (fun (name, isLower) -> isLower && List.contains (name, false) bounds)

    let private columnsOf (plan: LogicalPlan) = Set.ofList (SchemaInference.inferPlanSchema plan).ColumnNames

    /// The source slot and source column behind a column of a plan, when it is read directly from a table.
    let rec private sourceOfColumn (column: string) (node: LogicalPlan) : (int * string) option =
        match node with
        | LogicalPlan.Scan(LogicalPlanSource.Slot slot, schema) when List.contains column schema.ColumnNames -> Some(slot, column)
        | LogicalPlan.Filter(input, _)
        | LogicalPlan.Shared(_, input) -> sourceOfColumn column input
        | LogicalPlan.Project(input, columns) ->
            match columns |> List.tryFind (fst >> (=) column) with
            | Some(_, ScalarExpr.Column source) -> sourceOfColumn source input
            | _ -> None
        | LogicalPlan.Join(left, right, _, _, (JoinKind.Inner | JoinKind.Left | JoinKind.Semi | JoinKind.Anti), _, _, _, joinOrdered) ->
            if (columnsOf left).Contains column then sourceOfColumn column left else sourceOfColumn column right
        | LogicalPlan.GroupBy(input, keys, _, _, _) ->
            keys
            |> List.tryPick (function
                | ScalarExpr.Column name when name = column -> Some name
                | ScalarExpr.Alias(ScalarExpr.Column name, alias) when alias = column -> Some name
                | _ -> None)
            |> Option.bind (fun source -> sourceOfColumn source input)
        | _ -> None

    /// Whether an expression reads other rows only through windows partitioned by every one of `keys`: its value for a
    /// row then stays when the rows of other keys are gone.
    let private readsWithinKeys (keys: string list) (expr: ScalarExpr) =
        let rec withoutOwnWindows (e: ScalarExpr) =
            match e with
            | ScalarExpr.Window(inner, partitionBy, orderBy, _) when
                keys |> List.forall (fun key -> partitionBy |> List.contains (ScalarExpr.Column key))
                && not (ScalarExprOps.containsWindow inner || ScalarExprOps.containsSubquery inner)
                && not (partitionBy |> List.exists ScalarExprOps.dependsOnOtherRows)
                && not (orderBy |> List.exists (fun o -> ScalarExprOps.dependsOnOtherRows o.Expr))
                ->
                ScalarExpr.Literal(LiteralValue.Bool true)
            | _ -> ScalarExprOps.mapChildren withoutOwnWindows e
        not (ScalarExprOps.dependsOnOtherRows (withoutOwnWindows expr))

    /// The columns beneath a list of output columns that `keys` copy, or None when one is computed. A column the list does
    /// not name is its input's when `keepsOthers`.
    let private copiedKeys (keepsOthers: bool) (columns: (string * ScalarExpr) list) (keys: string list) : string list option =
        let sources =
            keys
            |> List.map (fun key ->
                match columns |> List.tryFind (fst >> (=) key) with
                | Some(_, ScalarExpr.Column source) -> Some source
                | None when keepsOthers -> Some key
                | _ -> None)
        if sources |> List.forall Option.isSome then Some(sources |> List.map Option.get) else None

    /// `node` with the rows whose `keys` are not in a key set left out by `filter`, beneath every sort, window and
    /// grouping that treats each key apart. None when the rows there are too few to pay for it: `reduction` is how many
    /// times more than `keyRows` they must be for the work passed so far, without limit when none was. `groups`: a grouping was passed, and no join since, so the rows left out are
    /// all rows it need not group.
    let rec private reduceWithinKeys
        (rows: LogicalPlan -> float)
        (distinctKeys: string list -> LogicalPlan -> float)
        (keyRows: float)
        (measuredKeyRows: float)
        (filter: string list -> LogicalPlan -> LogicalPlan)
        (groups: bool)
        (reduction: float)
        (keys: string list)
        (node: LogicalPlan)
        : LogicalPlan option =
        let beneath = reduceWithinKeys rows distinctKeys keyRows measuredKeyRows filter groups
        let here () =
            let beneathRows = rows node
            // (These are the rows of a grouping: as many keys as their columns can make of so many.)
            let pays = groups && measuredKeyRows <= maxKeyShare * min beneathRows (distinctKeys keys node)
            if beneathRows >= reduction * keyRows || pays then Some(filter keys node) else None
        let passing (reduction: float) (expr: ScalarExpr) =
            if ScalarExprOps.containsWindow expr then min reduction minRankedReduction else reduction
        match node with
        | _ when (tableRead node).IsSome -> here ()
        | LogicalPlan.Sort(input, orderings) when not (orderings |> List.exists (fun o -> ScalarExprOps.dependsOnOtherRows o.Expr)) ->
            beneath (min reduction minRankedReduction) keys input |> Option.map (fun reduced -> LogicalPlan.Sort(reduced, orderings))
        | LogicalPlan.Reverse input -> beneath reduction keys input |> Option.map LogicalPlan.Reverse
        | LogicalPlan.Filter(input, predicate) when readsWithinKeys keys predicate ->
            beneath (passing reduction predicate) keys input |> Option.map (fun reduced -> LogicalPlan.Filter(reduced, predicate))
        | LogicalPlan.Project(input, columns)
        | LogicalPlan.WithColumns(input, columns) ->
            let keepsOthers = match node with LogicalPlan.WithColumns _ -> true | _ -> false
            match copiedKeys keepsOthers columns keys with
            | Some sources when columns |> List.forall (snd >> readsWithinKeys sources) ->
                let reduction = columns |> List.fold (fun reduction (_, expr) -> passing reduction expr) reduction
                beneath reduction sources input
                |> Option.map (fun reduced ->
                    if keepsOthers then LogicalPlan.WithColumns(reduced, columns) else LogicalPlan.Project(reduced, columns))
            | _ -> here ()
        | LogicalPlan.Rename(input, existing, renamed) ->
            let original key = List.zip renamed existing |> List.tryPick (fun (n, e) -> if n = key then Some e else None) |> Option.defaultValue key
            beneath reduction (keys |> List.map original) input |> Option.map (fun reduced -> LogicalPlan.Rename(reduced, existing, renamed))
        | LogicalPlan.GroupBy(input, groupKeys, aggregations, having, maintainOrder) ->
            let named =
                groupKeys
                |> List.choose (function
                    | ScalarExpr.Column name as column -> Some(name, column)
                    | ScalarExpr.Alias(column, alias) -> Some(alias, column)
                    | _ -> None)
            match copiedKeys false named keys with
            | Some sources ->
                reduceWithinKeys rows distinctKeys keyRows measuredKeyRows filter true (min reduction minKeySetReduction) sources input
                |> Option.map (fun reduced -> LogicalPlan.GroupBy(reduced, groupKeys, aggregations, having, maintainOrder))
            | None -> here ()
        | LogicalPlan.Distinct(input, subset, keep, maintainOrder) when
            subset |> Option.forall (fun columns -> keys |> List.forall (fun key -> List.contains key columns))
            ->
            beneath reduction keys input |> Option.map (fun reduced -> LogicalPlan.Distinct(reduced, subset, keep, maintainOrder))
        | LogicalPlan.Join(left, right, leftOn, rightOn, (JoinKind.Inner | JoinKind.Left as how), suffix, coalescing, nullsEqual, joinOrdered) ->
            let leftColumns, rightColumns = columnsOf left, columnsOf right
            let rebuild l r = LogicalPlan.Join(l, r, leftOn, rightOn, how, suffix, coalescing, nullsEqual, joinOrdered)
            if keys |> List.forall leftColumns.Contains then
                reduceWithinKeys rows distinctKeys keyRows measuredKeyRows filter false reduction keys left |> Option.map (fun reduced -> rebuild reduced right)
            elif how = JoinKind.Inner && keys |> List.forall (fun key -> rightColumns.Contains key && not (leftColumns.Contains key)) then
                reduceWithinKeys rows distinctKeys keyRows measuredKeyRows filter false reduction keys right |> Option.map (rebuild left)
            else
                here ()
        | _ -> here ()

    let apply (sources: SourceBinding array) (plan: LogicalPlan) : LogicalPlan =
        let estimate = JoinReordering.estimate (JoinReordering.tableEstimates sources)
        let measurements = JoinReordering.sourceEstimates sources
        let measured = JoinReordering.estimate measurements

        /// The share of the rows on the other side that a key set keeps. A dimension can be far wider than the keys its
        /// fact table uses (200 years of dates for 5 years of sales), so its own share is scaled by how much of its key
        /// range the fact table covers.
        let shareOfFacts (factKey: string) (facts: LogicalPlan) (dimensionKey: string) (dimension: LogicalPlan) (dimensionShare: float) =
            match sourceOfColumn factKey facts, sourceOfColumn dimensionKey dimension with
            | Some(factSlot, factColumn), Some(dimensionSlot, dimensionColumn) ->
                match measurements.KeyRange factSlot factColumn, measurements.KeyRange dimensionSlot dimensionColumn with
                | Some(factLow, factHigh), Some(low, high) when high > low ->
                    let covered = (min factHigh high - max factLow low) / (high - low)
                    if covered > 0.0 then min 1.0 (dimensionShare / covered) else dimensionShare
                | _ -> dimensionShare
            | _ -> dimensionShare

        let mutable nextSharedId =
            let maxId (maxId: LogicalPlan -> int) (node: LogicalPlan) =
                let below = LogicalPlanOps.getInputs node |> List.fold (fun best input -> max best (maxId input)) -1
                match node with
                | LogicalPlan.Shared(id, _) -> max id below
                | _ -> below
            LogicalPlanOps.sharedOnce maxId plan + 1

        /// The copies made of each shared plan, by its id.
        let copies = Dictionary<int, ResizeArray<Copy>>()
        /// The shared plans that are reduced for all their consumers, by the keys given, and copied for none.
        let mutable reducedForAll: Map<int, Copy> = Map.empty

        /// Whether statistics show `filter` to keep no more of the rows of `facts` than `selective` does. Without
        /// statistics the answer is no, which leaves the order and the number of reductions as they were found.
        let keepsNoMore (facts: LogicalPlan) (factKey: string) (filter: LogicalPlan) (filterKey: string) (key: string) (selective: LogicalPlan) (selectiveKey: string) =
            if measured filter <> estimate filter || measured selective <> estimate selective then
                let share plan factColumn planKey =
                    let keptRows, allRows = measured plan
                    shareOfFacts factColumn facts planKey plan (keptRows / allRows)
                share filter factKey filterKey <= share selective key selectiveKey
            else
                false

        /// Whether the semi join `existing` keeps fewer rows than `selective`, so that it should run first.
        let keepsMoreThan (selective: LogicalPlan) (selectiveKey: string) (key: string) (existing: LogicalPlan) =
            match existing with
            | LogicalPlan.Join(facts, filter, [ ScalarExpr.Column factKey ], [ ScalarExpr.Column filterKey ], JoinKind.Semi, _, _, _, joinOrdered) ->
                keepsNoMore facts factKey filter filterKey key selective selectiveKey
            | _ -> false

        /// The rows of the largest table a key set is read from (the keys of several tables together are a union of them).
        let rec largestTable (keys: LogicalPlan) =
            match keys with
            | LogicalPlan.Union(left, right, _) -> max (largestTable left) (largestTable right)
            | _ -> snd (estimate keys)

        /// `node` with its tables filtered by the keys in `selective.[selectiveKey]`, following column `key`, or None
        /// if the column reaches no table.
        let rec reduce (fromLeft: bool) (needsLargeJoin: bool) (selective: LogicalPlan) (selectiveKey: string) (worthIt: bool ref) (key: string) (node: LogicalPlan) : LogicalPlan option =
            let recurse = reduce fromLeft needsLargeJoin selective selectiveKey worthIt
            let filtered () =
                LogicalPlan.Join(
                    node,
                    selective,
                    [ ScalarExpr.Column key ],
                    [ ScalarExpr.Column selectiveKey ],
                    JoinKind.Semi,
                    None,
                    JoinKeyCoalescing.Default,
                    false,
                    true)
            match node with
            // (Not by a table of more rows than it has itself: reading that one is what costs, and its own join can be told the keys that are left here.)
            | LogicalPlan.Scan _
            | LogicalPlan.Filter(LogicalPlan.Scan _, _) -> if not fromLeft && snd (estimate node) < largestTable selective then None else Some(filtered ())

            // Filtering a copy of the shared plan's tables pays when it reaches a join on the key with both sides
            // filtered (see `apply`) and every table it filters is far larger than the key set: this consumer then
            // computes its own reduced copy, the others keep the shared plan. A key set near a dimension's size keeps
            // most of it, and the copy would compute the shared plan again. Otherwise the shared plan's rows are
            // filtered.
            // (Never one that is large written out: each level of plans that read the one before twice doubles the copy.)
            | LogicalPlan.Shared(_, input) when LogicalPlanOps.sizeWrittenOut input > LogicalPlanOps.MostWrittenOut -> if fromLeft then Some(filtered ()) else None
            | LogicalPlan.Shared(_, input) when fromLeft ->
                let copyWorthIt = ref false
                let keyRows = fst (estimate selective)
                let rec filtersLargeTablesOnly (plan: LogicalPlan) =
                    match plan with
                    | LogicalPlan.Join(table, filter, _, _, JoinKind.Semi, _, _, _, joinOrdered) when obj.ReferenceEquals(filter, selective) ->
                        snd (estimate table) >= minKeySetReduction * keyRows
                    | _ -> LogicalPlanOps.getInputs plan |> List.forall filtersLargeTablesOnly
                match reduce fromLeft needsLargeJoin selective selectiveKey copyWorthIt key input with
                | Some reduced when copyWorthIt.Value && filtersLargeTablesOnly reduced ->
                    worthIt.Value <- true
                    Some reduced
                | _ -> Some(filtered ())

            // A selective table's keys reach a shared plan (a common table expression joined to a filtered dimension,
            // TPC-DS Q59's weekly sales read for one year of weeks): this consumer computes its own copy, reduced,
            // when the reduction pays inside it and keeps at most `maxCopyShare` of the facts the plan reads, so that
            // the copies of two consumers cost no more than half the shared plan. A range of years that covers most
            // of the facts (four of five) would compute the plan again for little.
            | LogicalPlan.Shared(id, input) when
                not (reducedForAll.ContainsKey id)
                && (let keptRows, allRows = measured selective
                    shareOfFacts key input selectiveKey selective (keptRows / allRows) <= maxCopyShare)
                ->
                let copyWorthIt = ref false
                match reduce fromLeft needsLargeJoin selective selectiveKey copyWorthIt key input with
                | Some reduced when copyWorthIt.Value ->
                    worthIt.Value <- true
                    match copies.TryGetValue id with
                    | true, made -> made.Add { Key = key; Selective = selective; SelectiveKey = selectiveKey }
                    | _ -> copies.[id] <- ResizeArray [ { Key = key; Selective = selective; SelectiveKey = selectiveKey } ]
                    Some reduced
                | _ -> None

            | LogicalPlan.Distinct(input, None, keep, maintainOrder) ->
                recurse key input |> Option.map (fun reduced -> LogicalPlan.Distinct(reduced, None, keep, maintainOrder))

            | LogicalPlan.Filter(input, predicate) when not (ScalarExprOps.dependsOnOtherRows predicate) ->
                recurse key input |> Option.map (fun reduced -> LogicalPlan.Filter(reduced, predicate))

            | LogicalPlan.Rename(input, existing, renamed) ->
                let original =
                    List.zip renamed existing |> List.tryPick (fun (n, e) -> if n = key then Some e else None) |> Option.defaultValue key
                recurse original input |> Option.map (fun reduced -> LogicalPlan.Rename(reduced, existing, renamed))

            | LogicalPlan.Project(input, columns) when columns |> List.forall (snd >> ScalarExprOps.dependsOnOtherRows >> not) ->
                match columns |> List.tryFind (fst >> (=) key) with
                | Some(_, ScalarExpr.Column source) ->
                    recurse source input |> Option.map (fun reduced -> LogicalPlan.Project(reduced, columns))
                | _ -> None

            | LogicalPlan.WithColumns(input, columns) when
                columns |> List.forall (fun (name, expr) -> name <> key && not (ScalarExprOps.dependsOnOtherRows expr))
                ->
                recurse key input |> Option.map (fun reduced -> LogicalPlan.WithColumns(reduced, columns))

            | LogicalPlan.GroupBy(input, keys, aggregations, having, maintainOrder) ->
                keys
                |> List.tryPick (function
                    | ScalarExpr.Column name when name = key -> Some name
                    | ScalarExpr.Alias(ScalarExpr.Column name, alias) when alias = key -> Some name
                    | _ -> None)
                |> Option.bind (fun source -> recurse source input)
                |> Option.map (fun reduced ->
                    if not fromLeft then worthIt.Value <- true
                    LogicalPlan.GroupBy(reduced, keys, aggregations, having, maintainOrder))

            | LogicalPlan.Join(left, right, leftOn, rightOn, how, suffix, coalescing, nullsEqual, joinOrdered) ->
                let rebuild l r = LogicalPlan.Join(l, r, leftOn, rightOn, how, suffix, coalescing, nullsEqual, joinOrdered)
                let leftHas = (SchemaInference.inferPlanSchema left).Contains key
                match how with
                | JoinKind.Inner ->
                    let rightHas = not leftHas && (SchemaInference.inferPlanSchema right).Contains key
                    // The same value on the other side: only join keys that reject nulls say so for every kept row.
                    let partner (ownKeys: ScalarExpr list) (otherKeys: ScalarExpr list) =
                        if nullsEqual then
                            None
                        else
                            List.zip ownKeys otherKeys
                            |> List.tryPick (function
                                | ScalarExpr.Column own, ScalarExpr.Column other when own = key -> Some other
                                | _ -> None)
                    let leftKey = if leftHas then Some key elif rightHas then partner rightOn leftOn else None
                    let rightKey = if rightHas then Some key elif leftHas then partner leftOn rightOn else None
                    let reducedLeft = leftKey |> Option.bind (fun k -> recurse k left)
                    let reducedRight = rightKey |> Option.bind (fun k -> recurse k right)
                    if reducedLeft.IsNone && reducedRight.IsNone then
                        None
                    else
                        let bothSides = reducedLeft.IsSome && reducedRight.IsSome
                        // A join that keeps fewer rows than this reduction runs first anyway.
                        let passedJoinIsStronger =
                            match leftOn, rightOn with
                            | [ ScalarExpr.Column joinLeft ], [ ScalarExpr.Column joinRight ] when reducedLeft.IsSome && not bothSides && isFilteredTable right ->
                                keepsNoMore left joinLeft right joinRight key selective selectiveKey
                            | _ -> false
                        let otherSideIsLarge =
                            (reducedLeft.IsSome && snd (estimate right) >= minLargeJoinRows)
                            || (reducedRight.IsSome && snd (estimate left) >= minLargeJoinRows)
                        if bothSides || (not fromLeft && not passedJoinIsStronger && (not needsLargeJoin || otherSideIsLarge)) then
                            worthIt.Value <- true
                        Some(rebuild (defaultArg reducedLeft left) (defaultArg reducedRight right))
                | JoinKind.Left when leftHas ->
                    recurse key left
                    |> Option.map (fun reduced ->
                        if not fromLeft then worthIt.Value <- true
                        rebuild reduced right)
                | JoinKind.Semi when leftHas && keepsMoreThan selective selectiveKey key node ->
                    Some(filtered ())
                | JoinKind.Semi
                | JoinKind.Anti when leftHas -> recurse key left |> Option.map (fun reduced -> rebuild reduced right)
                | _ -> None

            | _ -> None

        /// Whether the row count of every table beneath is known, so that an estimate says how large the plan is.
        let rowsKnown = JoinReordering.knowsRows sources

        /// Whether a plan is a table to read again rather than to compute once: it costs little, its filters still
        /// reach the scan, and it gives the same rows twice (a user's function may not).
        let readsAgain (node: LogicalPlan) =
            let rec filtersAreKnown (node: LogicalPlan) =
                not (LogicalPlanOps.expressionsOf node |> List.exists ScalarExprOps.raises)
                && LogicalPlanOps.getInputs node |> List.forall filtersAreKnown
            (tableRead node).IsSome && filtersAreKnown node

        /// A join whose right input ranks, sorts or groups its rows by the join's keys, with the rows beneath that work
        /// filtered by the keys of the far smaller left input.
        let reduceCorrelated (join: LogicalPlan) : LogicalPlan =
            match join with
            | LogicalPlan.Join(left, right, leftOn, rightOn, (JoinKind.Inner | JoinKind.Left | JoinKind.Semi as how), suffix, coalescing, nullsEqual, joinOrdered) when
                not leftOn.IsEmpty
                && rightOn |> List.forall (function ScalarExpr.Column _ -> true | _ -> false)
                && not (leftOn |> List.exists (fun key -> ScalarExprOps.dependsOnOtherRows key || ScalarExprOps.raises key))
                && rowsKnown left
                ->
                let source, reservedId =
                    match left with
                    | LogicalPlan.Shared _ -> left, None
                    | _ when readsAgain left -> left, None
                    | _ -> LogicalPlan.Shared(nextSharedId, left), Some nextSharedId
                let names = leftOn |> List.mapi (fun i _ -> $"__semi_key{i}")
                let keySet = LogicalPlan.Project(source, List.zip names leftOn)
                let filter (keys: string list) (rows: LogicalPlan) =
                    LogicalPlan.Join(
                        rows,
                        keySet,
                        keys |> List.map ScalarExpr.Column,
                        names |> List.map ScalarExpr.Column,
                        JoinKind.Semi,
                        None,
                        JoinKeyCoalescing.Default,
                        nullsEqual,
                        true)
                let keys = rightOn |> List.choose (function ScalarExpr.Column name -> Some name | _ -> None)
                let knownRows (node: LogicalPlan) = if rowsKnown node then fst (estimate node) else 0.0
                let measuredKeyRows, leftTable = measured left
                /// How many the values of `keys` are together at most; 0 where that of one is not known, or where nothing left out rows of the table the key set is read from: it
                /// then has the keys there are, whatever the most there could be.
                let distinctKeys (keys: string list) (node: LogicalPlan) =
                    if measuredKeyRows > maxKeyShare * leftTable then 0.0
                    else
                    keys |> List.fold (fun count key -> count * (JoinReordering.distinctCount measurements node key |> Option.defaultValue 0.0)) 1.0
                match reduceWithinKeys knownRows distinctKeys (fst (estimate left)) measuredKeyRows filter false infinity keys right with
                | Some reduced ->
                    reservedId |> Option.iter (fun id -> nextSharedId <- id + 1)
                    LogicalPlan.Join(source, reduced, leftOn, rightOn, how, suffix, coalescing, nullsEqual, joinOrdered)
                | None -> join
            | _ -> join

        /// The reductions by a selective right input, and by a small left input through a join on the key.
        let reduceSelective (node: LogicalPlan) : LogicalPlan =
            match node with
            | LogicalPlan.Join(left, right, [ ScalarExpr.Column leftKey ], [ ScalarExpr.Column rightKey ], (JoinKind.Inner | JoinKind.Semi as how), suffix, coalescing, false, joinOrdered) as join when
                isFilteredTable right
                ->
                let rows, tableRows = estimate right
                let worthIt = ref false
                let selectiveByFixedEstimates = rows <= tableRows * maxSelectivity || hasTwoSidedRange right
                let selectiveByStatistics =
                    let keptRows, allRows = measured right
                    shareOfFacts leftKey left rightKey right (keptRows / allRows) <= maxSelectivity
                match
                    (if selectiveByFixedEstimates || selectiveByStatistics then
                         reduce false (not selectiveByFixedEstimates) right rightKey worthIt leftKey left
                     else
                         None)
                with
                | Some reduced when worthIt.Value ->
                    LogicalPlan.Join(reduced, right, [ ScalarExpr.Column leftKey ], [ ScalarExpr.Column rightKey ], how, suffix, coalescing, false, joinOrdered)
                | _ -> join
            | LogicalPlan.Join(left, right, [ ScalarExpr.Column leftKey ], ([ ScalarExpr.Column rightKey ] as rightOn), (JoinKind.Inner | JoinKind.Semi as how), suffix, coalescing, false, joinOrdered) as join when
                (tableRead right).IsNone && snd (estimate right) >= minKeySetReduction * fst (estimate left)
                ->
                let shared, reservedId =
                    match left with
                    | LogicalPlan.Shared _ -> left, None
                    | _ -> LogicalPlan.Shared(nextSharedId, left), Some nextSharedId
                let keys = LogicalPlan.Project(shared, [ (leftKey, ScalarExpr.Column leftKey) ])
                let worthIt = ref false
                match reduce true false keys leftKey worthIt rightKey right with
                | Some reduced when worthIt.Value ->
                    reservedId |> Option.iter (fun id -> nextSharedId <- id + 1)
                    LogicalPlan.Join(shared, reduced, [ ScalarExpr.Column leftKey ], rightOn, how, suffix, coalescing, false, joinOrdered)
                | _ -> join
            | other -> other

        let rewrite (rewrite: LogicalPlan -> LogicalPlan) (node: LogicalPlan) : LogicalPlan =
            let node = LogicalPlanOps.mapInputs rewrite node
            match node with
            | LogicalPlan.Shared(id, body) ->
                reducedForAll.TryFind id
                |> Option.bind (fun keys -> reduce false false keys.Selective keys.SelectiveKey (ref false) keys.Key body)
                |> Option.map (fun reduced -> LogicalPlan.Shared(id, reduced))
                |> Option.defaultValue node
            | _ ->
                let reduced = reduceSelective node
                if obj.ReferenceEquals(reduced, node) then reduceCorrelated node else reduced

        /// The keys of all the tables that `copies` were made for, or None where these do not follow one column, of one type.
        let keysOfAll (copies: Copy seq) : Copy option =
            let keyType (copy: Copy) = (SchemaInference.inferPlanSchema copy.Selective).TryFindField copy.SelectiveKey |> Option.map _.DataType
            let first = Seq.head copies
            if copies |> Seq.forall (fun copy -> copy.Key = first.Key && keyType copy = keyType first) then
                let keys = copies |> Seq.map (fun copy -> LogicalPlan.Project(copy.Selective, [ (sharedKey, ScalarExpr.Column copy.SelectiveKey) ]))
                Some { first with Selective = keys |> Seq.distinct |> Seq.reduce (fun a b -> LogicalPlan.Union(a, b, true)); SelectiveKey = sharedKey }
            else
                None

        let copied = LogicalPlanOps.sharedOnce rewrite plan
        // A shared plan that nobody reads any more was copied for every consumer, and each copy has the rows of its keys alone. So whatever reads the plan needs no rows
        // but those of some copy's keys, and the plan is rewritten once more, with these left in it and no copies made.
        // (One that a subquery left in an expression may read is not counted here, so then no plan is.)
        if copies.Values |> Seq.exists (fun made -> made.Count > 1) && not (LogicalPlanOps.containsSubqueries copied) then
            let stillRead = HashSet<int>()
            LogicalPlanOps.sharedOnce
                (fun visit node ->
                    match node with
                    | LogicalPlan.Shared(id, _) -> stillRead.Add id |> ignore
                    | _ -> ()
                    LogicalPlanOps.getInputs node |> List.iter visit)
                copied
            reducedForAll <-
                copies
                |> Seq.filter (fun made -> made.Value.Count > 1 && not (stillRead.Contains made.Key))
                |> Seq.choose (fun made -> keysOfAll made.Value |> Option.map (fun keys -> made.Key, keys))
                |> Map.ofSeq
        if reducedForAll.IsEmpty then copied else LogicalPlanOps.sharedOnce rewrite plan
