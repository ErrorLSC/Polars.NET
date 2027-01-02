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
/// The costs are of a column's values, told apart by width alone, and rough: they are to tell a read of all from one that leaves out most. What a row
/// costs however little of it is read, as in a file of text, which is gone through from end to end by each reader, its source says (ISourceDecoding).
///
/// A table of facts whose every reader is joined by one column with a filtered dimension (Q32: a date's rows of some items, and the average of that date's) is read once too: the
/// rows whose key one of these dimensions has are kept, and the joins stay as they are.
///
/// It runs behind the passes that move filters and choose the joins, on tables that are decoded as they are read (ISourceDecoding), of known rows, in no order they say:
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
    /// The most memory the rows kept may take of a table that is read again for little: a query is to hold no large one. One whose every read goes through all of it (RowCost) has no
    /// such limit: the rows kept are fewer bytes than its text, also where they have no room and are written to a file and read from there (TPC-DS Q09 over CSV files of SF10: 3.1 s read
    /// by each, 1.1 s kept, 1.9 s kept in 512 MB; over Parquet files 0.27, 0.23 and, in 1 GB, 0.62 s).
    let private mostBytes = 256.0 * 1024.0 * 1024.0

    /// The column of the keys that the rows kept have.
    [<Literal>]
    let private keyColumn = "__read_key"

    /// A join above that leaves out every row whose `Column` is not among the keys that `From`, a table and its filters, gives in `keyColumn`.
    type private KeySet = { Column: string; From: LogicalPlan }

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
            KeySets: KeySet list
        }

    /// What is asked of a node by those above it.
    type private Asked =
        {
            Columns: Set<string>
            Keys: Set<string>
            /// The share of the rows left by the join of `Keys`, and by all.
            Least: float
            Kept: float
            /// The keys that rows without one of are not asked for.
            KeySets: KeySet list
        }

    /// How many comparisons a filter makes of a row.
    let rec private comparisons (filter: ScalarExpr) =
        match filter with
        | ScalarExpr.Binary((BinaryOp.And | BinaryOp.Or), a, b) -> comparisons a + comparisons b
        | ScalarExpr.Unary(UnaryOp.Not, inner) -> comparisons inner
        | _ -> 1

    let private columnsOf (plan: LogicalPlan) = (SchemaInference.inferPlanSchema plan).ColumnNames |> Set.ofList
    let private readBy (exprs: ScalarExpr seq) = exprs |> Seq.map ScalarExprOps.collectColumns |> Set.unionMany

    let private fromAll (columns: Set<string>) = { Columns = columns; Keys = Set.empty; Least = 1.0; Kept = 1.0; KeySets = [] }

    /// The key sets of the columns that `source` finds beneath a node that gives each of its rows by that row alone.
    let private beneath (source: string -> string option) (sets: KeySet list) =
        sets |> List.choose (fun set -> source set.Column |> Option.map (fun column -> { set with Column = column }))

    let private copied (made: (string * ScalarExpr) list) (name: string) =
        made |> List.tryPick (fun (column, e) -> match e with ScalarExpr.Column source when column = name -> Some source | _ -> None)

    let private isRepeatable (e: ScalarExpr) = RepeatedSubplans.isRepeatable e && not (ScalarExprOps.dependsOnOtherRows e || ScalarExprOps.raises e)

    /// The keys a table with filters of its own gives in column `key`, read anew; None for any other plan, and a table whole. Without what names the columns have for
    /// the join, so that two readers' keys of the same rows are the same plan.
    let private keysOf (key: string) (plan: LogicalPlan) : LogicalPlan option =
        let rec isFiltered (plan: LogicalPlan) =
            match plan with
            | LogicalPlan.Scan _ -> Some false
            | LogicalPlan.Filter(input, predicate) when isRepeatable predicate -> isFiltered input |> Option.map (fun _ -> true)
            | LogicalPlan.Shared(_, input) -> isFiltered input
            | LogicalPlan.Project(input, made) when made |> List.forall (fun (_, e) -> e.IsColumn) -> isFiltered input
            | _ -> None
        let rec named (key: string) (plan: LogicalPlan) =
            match plan with
            | LogicalPlan.Project(input, made) -> copied made key |> Option.bind (fun source -> named source input)
            | _ -> Some(LogicalPlan.Project(plan, [ keyColumn, ScalarExpr.Column key ]))
        if isFiltered plan = Some true then named key plan else None

    /// What is asked of each input of a node; `rows`: how many a plan is estimated to have.
    let private ofInputs (rows: LogicalPlan -> float) (asked: Asked) (node: LogicalPlan) : (LogicalPlan * Asked) list =
        // The columns that some of a node's are made of.
        let madeOf (made: (string * ScalarExpr) list) (names: Set<string>) = made |> List.filter (fun (name, _) -> names.Contains name) |> List.map snd |> readBy
        match node with
        | LogicalPlan.Filter(input, predicate) ->
            [ input, { asked with
                        Columns = asked.Columns + ScalarExprOps.collectColumns predicate
                        KeySets = (if ScalarExprOps.dependsOnOtherRows predicate then [] else asked.KeySets) } ]
        | LogicalPlan.Project(input, made) when made |> List.forall (snd >> ScalarExprOps.dependsOnOtherRows >> not) ->
            [ input, { asked with Columns = madeOf made asked.Columns; Keys = madeOf made asked.Keys; KeySets = beneath (copied made) asked.KeySets } ]
        | LogicalPlan.Project(input, made) -> [ input, fromAll (madeOf made asked.Columns) ]
        | LogicalPlan.WithColumns(input, made) ->
            let names = made |> List.map fst |> Set.ofList
            let read (columns: Set<string>) = (columns - names) + madeOf made columns
            let sets = if made |> List.exists (snd >> ScalarExprOps.dependsOnOtherRows) then [] else asked.KeySets
            [ input, { asked with Columns = read asked.Columns; Keys = read asked.Keys; KeySets = beneath (fun c -> if names.Contains c then copied made c else Some c) sets } ]
        | LogicalPlan.Rename(input, existing, renamed) ->
            let back = List.zip renamed existing |> Map.ofList
            let original c = back.TryFind c |> Option.defaultValue c
            [ input, { asked with Columns = Set.map original asked.Columns; Keys = Set.map original asked.Keys; KeySets = beneath (original >> Some) asked.KeySets } ]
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
                | [ one ], [ other ] -> fun c -> if c = one then other else c
                | _ -> id
            [ left, asked; right, { asked with Columns = Set.map beside asked.Columns; Keys = Set.map beside asked.Keys; KeySets = beneath (beside >> Some) asked.KeySets } ]
        | LogicalPlan.Join(left, right, leftOn, rightOn, how, suffix, _, nullsEqual, inOrder) ->
            let ofLeft = (SchemaInference.inferPlanSchema left).Contains
            // The key set that the other side is for a side whose every row without a match is left out.
            let keySet (own: ScalarExpr list) (other: LogicalPlan) (others: ScalarExpr list) =
                match own, others with
                | [ ScalarExpr.Column column ], [ ScalarExpr.Column key ] when not nullsEqual -> keysOf key other |> Option.map (fun keys -> { Column = column; From = keys }) |> Option.toList
                | _ -> []
            let leftKeys = readBy leftOn
            // (A column of the right's whose name the left has too comes out with the suffix.)
            let rightColumns =
                (SchemaInference.inferPlanSchema right).ColumnNames
                |> List.filter (fun c -> asked.Columns.Contains(if ofLeft c then c + defaultArg suffix "" else c))
                |> Set.ofList
            let left' =
                let mine = { asked with Columns = Set.filter ofLeft asked.Columns + leftKeys; Keys = Set.filter ofLeft asked.Keys; KeySets = asked.KeySets |> List.filter (fun set -> ofLeft set.Column) }
                match how with
                | JoinKind.Inner
                | JoinKind.Semi ->
                    // (The rows a join gives may be more than the left's: those of the left that meet one are not.)
                    let share = min 1.0 (rows node / max 1.0 (rows left))
                    { mine with
                        Keys = (if share < asked.Least then leftKeys else mine.Keys)
                        Least = min share asked.Least
                        Kept = share * asked.Kept
                        KeySets = keySet leftOn right rightOn @ mine.KeySets }
                | JoinKind.Left
                | JoinKind.Anti -> mine
                | _ -> fromAll mine.Columns
            let right' =
                let all = { fromAll (rightColumns + readBy rightOn) with KeySets = (if how.IsInner then keySet rightOn left leftOn @ (asked.KeySets |> List.filter (fun set -> not (ofLeft set.Column) && rightColumns.Contains set.Column)) else []) }
                // (Of two sides in any order that with more rows is the one that is told the other's keys.)
                if how.IsInner && not inOrder && rows left < rows right then
                    let share = min 1.0 (rows node / max 1.0 (rows right))
                    if share < 1.0 then { all with Keys = readBy rightOn; Least = share; Kept = share } else all
                else all
            [ left, left'; right, right' ]
        | other -> LogicalPlanOps.getInputs other |> List.map (fun input -> input, fromAll (columnsOf input))

    /// `chooseByKeys`: whether rows are kept by the keys of joins. Without it a table for which that would cost the least is left as it is, for a run that may.
    let apply (chooseByKeys: bool) (sources: SourceBinding array) (plan: LogicalPlan) : LogicalPlan =
        let rowCost slot =
            match sources.[slot] with
            | SourceBinding.Table(:? ISourceDecoding as table) -> table.RowCost
            | _ -> 0.0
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
                    let reader = { Needed = asked.Columns; Filters = filters; Keys = asked.Keys; Kept = asked.Kept; KeySets = asked.KeySets }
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
                let own = readers |> Seq.map (fun reader -> reader.Filters |> List.filter isRepeatable) |> Seq.distinct |> List.ofSeq
                if own |> List.exists List.isEmpty then None
                else
                    // (What `a AND b` lets through `a` does.)
                    own
                    |> List.filter (fun one -> own |> List.forall (fun other -> List.length other >= List.length one || other |> List.exists (fun e -> not (List.contains e one))))
                    |> List.map (List.reduce (fun a b -> ScalarExpr.Binary(BinaryOp.And, a, b)))
                    |> List.reduce (fun a b -> ScalarExpr.Binary(BinaryOp.Or, a, b))
                    |> Some

            /// The rows kept of a table: its scan with the filter of all, and the keys one of which they have, in the column.
            let bodies = Dictionary<int, struct (int * LogicalPlan * (string * LogicalPlan) option)>()
            // A table whose rows are chosen by keys of another one is none that keys are taken from: each could wait for the other.
            let chosenByKeys = HashSet<int>()
            let givesKeys = HashSet<int>()
            let rec tableOf (plan: LogicalPlan) =
                match plan with
                | LogicalPlan.Scan(LogicalPlanSource.Slot slot, _) -> slot
                | other -> match LogicalPlanOps.getInputs other with [ input ] -> tableOf input | _ -> -1
            for KeyValue(slot, readers) in readers |> Seq.sortByDescending (fun table -> estimates.Rows table.Key) do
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
                let base' = match filter with Some filter -> LogicalPlan.Filter(scan, filter) | None -> scan
                /// The keys every reader's joins want, by the column that leaves the fewest rows, and the share of the rows that these are.
                let keysOfAll =
                    let sets = readers |> Seq.map (fun (reader, _, _) -> reader.KeySets |> List.filter (fun set -> let from = tableOf set.From in from <> slot && not (chosenByKeys.Contains from))) |> List.ofSeq
                    let shareOf (set: KeySet) =
                        let joined = LogicalPlan.Join(scan, set.From, [ ScalarExpr.Column set.Column ], [ ScalarExpr.Column keyColumn ], JoinKind.Inner, None, JoinKeyCoalescing.Default, false, false)
                        min 1.0 (rows joined / max 1.0 (rows scan))
                    if givesKeys.Contains slot then None
                    else
                        sets.Head
                        |> List.map _.Column
                        |> List.distinct
                        |> List.filter (fun column -> sets |> List.forall (List.exists (fun set -> set.Column = column)))
                        |> List.map (fun column ->
                            let chosen = sets |> List.map (List.filter (fun set -> set.Column = column) >> List.map (fun set -> set.From, shareOf set) >> List.minBy snd) |> List.distinctBy fst
                            column, chosen |> List.map fst, chosen |> List.sumBy snd)
                        // (Keys of several tables are put one below the other: they are of one type.)
                        |> List.filter (fun (_, from, share) -> share < 1.0 && (from |> List.distinctBy (fun keys -> (SchemaInference.inferPlanSchema keys).TryFindField keyColumn |> Option.map _.DataType)).Length = 1)
                        |> function [] -> None | some -> Some(some |> List.minBy (fun (_, _, share) -> share))
                /// What one read for all costs, of the rows a share of which is kept.
                let together (keyed: Set<string>) (kept: float) =
                    let bytes = bytes * kept
                    let rowsKept = share * kept
                    if bytes > mostBytes && rowCost slot = 0.0 then infinity
                    else
                        rowCost slot
                        + testingAll
                        + partly share (cost (keyed - tested))
                        + partly rowsKept (cost (needed - tested - keyed))
                        + (if filter.IsSome || not keyed.IsEmpty then rowsKept * copying * float needed.Count else 0.0)
                        + rowsKept * (holding * width / 8.0) * (max 0.0 (bytes - heldFreely) / max 1.0 bytes)
                        + rowsKept * reading * (readers |> Seq.sumBy (fun (reader, _, _) -> float reader.Needed.Count))
                let apart = apart + rowCost slot * float readers.Count
                let whole = together Set.empty 1.0
                let byKeys = match keysOfAll with Some(column, _, kept) -> together (Set.singleton column) kept | None -> infinity
                if min whole byKeys < apart && (chooseByKeys || whole <= byKeys) then
                    lastShared <- lastShared + 1
                    let keys =
                        match keysOfAll with
                        | Some(column, from, _) when byKeys < whole ->
                            chosenByKeys.Add slot |> ignore
                            from |> List.iter (fun keys -> givesKeys.Add(tableOf keys) |> ignore)
                            Some(column, from |> List.reduce (fun a b -> LogicalPlan.Union(a, b, true)))
                        | _ -> None
                    bodies.[slot] <- struct (lastShared, base', keys)
            if bodies.Count = 0 then
                plan
            else
                let read = Dictionary<int, LogicalPlan>()
                plan
                |> LogicalPlanOps.sharedOnce (fun rewrite node ->
                    match node with
                    | LogicalPlan.Scan(LogicalPlanSource.Slot slot, _) when bodies.ContainsKey slot ->
                        match read.TryGetValue slot with
                        | true, body -> body
                        | _ ->
                            let struct (id, rows, keys) = bodies.[slot]
                            let kept =
                                match keys with
                                | Some(column, from) -> LogicalPlan.Join(rows, rewrite from, [ ScalarExpr.Column column ], [ ScalarExpr.Column keyColumn ], JoinKind.Semi, None, JoinKeyCoalescing.Default, false, true)
                                | None -> rows
                            read.[slot] <- LogicalPlan.Shared(id, kept)
                            read.[slot]
                    | _ -> LogicalPlanOps.mapInputs rewrite node)

    /// The plan with joins read by each of their readers that were to be computed once and kept, where these only read a large table and join small ones and their rows
    /// take more than a query is to hold of what is read again for little: each reader's rows then go on as they come, and its scan is told the keys of its own joins. (TPC-DS Q23
    /// counts the sales of four years and adds them up by customer: 770 MB of them kept, over SF10.)
    let apart (sources: SourceBinding array) (plan: LogicalPlan) : LogicalPlan =
        let bodies = Dictionary<int, LogicalPlan>()
        plan
        |> LogicalPlanOps.sharedOnce (fun visit node ->
            match node with
            | LogicalPlan.Shared(id, body) -> bodies.[id] <- body
            | _ -> ()
            LogicalPlanOps.getInputs node |> List.iter visit)
        if bodies.Values |> Seq.forall (CommonSubplanSharing.isWorthSharing >> not) then
            plan
        else
            let estimates = JoinReordering.sourceEstimates sources
            let rows (plan: LogicalPlan) = fst (JoinReordering.estimate estimates plan)
            /// The columns that all readers of a shared subplan want of it.
            let wanted = Dictionary<int, Set<string>>()
            let rec ask (asked: Asked) (node: LogicalPlan) =
                Depth.check ()
                match node with
                | LogicalPlan.Shared(id, body) ->
                    let known = match wanted.TryGetValue id with | true, known -> known | _ -> Set.empty
                    let all = known + asked.Columns
                    // (Again where a later reader wants more: a set of columns only grows.)
                    if not (wanted.ContainsKey id) || all.Count > known.Count then
                        wanted.[id] <- all
                        ask (fromAll all) body
                | _ -> for beneath, asked in ofInputs rows asked node do ask asked beneath
            ask (fromAll (columnsOf plan)) plan

            let bytes (columns: Set<string>) (plan: LogicalPlan) =
                let width =
                    (SchemaInference.inferPlanSchema plan).Fields
                    |> List.sumBy (fun f ->
                        if not (columns.Contains f.Name) then 0.0
                        else match f.DataType with LogicalType.Arrow(:? Apache.Arrow.Types.FixedWidthType as fixed') when fixed'.BitWidth <= 64 -> 8.0 | _ -> 16.0)
                rows plan * width
            let isOfRowAlone (e: ScalarExpr) = RepeatedSubplans.isRepeatable e && not (ScalarExprOps.dependsOnOtherRows e || ScalarExprOps.aggregatesRows e || ScalarExprOps.containsCallback e)
            /// Whether a plan costs each reader little: it goes through the rows of a table, and looks them up in small ones.
            let rec isReadForLittle (asked: Asked) (node: LogicalPlan) =
                match node with
                | LogicalPlan.Scan(LogicalPlanSource.Slot slot, _) when slot >= 0 && slot < sources.Length ->
                    match sources.[slot] with
                    | SourceBinding.Table(:? ISourceDecoding as table) -> table.RowCost = 0.0
                    | _ -> false
                // (Small ones are held for all their readers, as they were.)
                | LogicalPlan.Shared _ -> bytes asked.Columns node <= heldFreely
                | LogicalPlan.Filter _
                | LogicalPlan.Project _ when LogicalPlanOps.expressionsOf node |> List.forall isOfRowAlone ->
                    ofInputs rows asked node |> List.forall (fun (input, asked) -> isReadForLittle asked input)
                | LogicalPlan.Join(_, _, _, _, (JoinKind.Inner | JoinKind.Left | JoinKind.Semi | JoinKind.Anti), _, _, _, _) when LogicalPlanOps.expressionsOf node |> List.forall isOfRowAlone ->
                    let sides = ofInputs rows asked node
                    sides |> List.forall (fun (side, asked) -> isReadForLittle asked side)
                    && (sides |> List.filter (fun (side, asked) -> bytes asked.Columns side > heldFreely)).Length <= 1
                | _ -> false
            let isReadByEach =
                bodies
                |> Seq.filter (fun (KeyValue(id, body)) ->
                    let columns = wanted.[id]
                    CommonSubplanSharing.isWorthSharing body
                    && JoinReordering.knowsRows sources body
                    && bytes columns body > mostBytes
                    && isReadForLittle (fromAll columns) body)
                |> Seq.map _.Key
                |> Set.ofSeq
            if isReadByEach.IsEmpty then
                plan
            else
                plan
                |> LogicalPlanOps.sharedOnce (fun rewrite node ->
                    match node with
                    | LogicalPlan.Shared(id, body) when isReadByEach.Contains id -> rewrite body
                    | _ -> LogicalPlanOps.mapInputs rewrite node)
