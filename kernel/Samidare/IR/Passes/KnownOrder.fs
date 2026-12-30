namespace Kaminari.Samidare.IR.Passes

open System.Collections.Generic
open Kaminari.Samidare.IR

/// What an order is derived from besides the plan.
type internal OrderFacts =
    {
        /// The order a scan's rows come in, over the source's column names; empty when none is known. Unlike a
        /// statistic, an order changes results: only one that is proven, or checked as the rows are read, is said.
        SourceOrder: LogicalPlanSource -> ColumnOrder list
        /// Whether a Sort keeps the input order of the rows its keys tie (false with SamidareConfig.AllowUnstableOrdering).
        StableSorts: bool
        /// A hypothesis, for counting only: a join that states no order keeps its left input's all the same.
        UnorderedJoinsKeepLeft: bool
        /// What whoever runs the plan says of a node that states no order: that, as it runs it, the node's rows come in the
        /// order one that maintains order would give (a Join or JoinAsOf merged of its inputs: the left's; a GroupBy of rows in the
        /// order of its keys, grouped as they come: that of its keys). Never true for the optimizer, which runs nothing.
        KeepsOrder: LogicalPlan -> bool
        /// What whoever runs the plan says of a Sort: that it leaves it out, its rows coming in its order as they are.
        /// The node then orders nothing itself: its rows' order is its input's, by whatever that one rests on (a
        /// source's say, which the Sort's own keys would hide). Never true for the optimizer, which takes such a Sort
        /// out of the plan.
        LeftOut: LogicalPlan -> bool
    }

/// The order a plan's rows are known to have: the counterpart, from the leaves up, of what GroupOrderRelaxation
/// follows from the root down (the order that is observed). A derived property, no node of the IR.
///
/// The order is a list of output columns: the rows are sorted by the first, rows equal on it by the second, and so
/// on, each compared as a Sort compares that column. A prefix of a known order is one; what is not known is left out,
/// so an empty list says nothing. A key that is an expression ends the list: only columns are followed.
/// - Scan: what the source says, up to the first column the scan does not read.
/// - Filter, Limit, SkipLast, Shared, Distinct that maintains order (the row it keeps is at its own place): the input's.
/// - Project, WithColumns, Rename: the input's, under the names its columns are carried by, up to the first that is
///   not carried. None when an expression of the node may move, drop or repeat rows.
/// - WithRowIndex: the input's, then the index.
/// - Sort: its keys, then (it is stable) the input's order among the rows they tie. A key the input is known to hold
///   no null in holds none after it.
/// - Join that maintains order, all kinds but Full: the left's (a left row's matches stand together). So one of the
///   kinds a merge does (Inner, Left, Semi, Anti) that is said to keep it (OrderFacts.KeepsOrder); a JoinAsOf of these kinds alike.
/// - GroupBy that maintains order, or is said to keep it: the leading keys of the input's order that are grouping keys (groups come in the
///   order their keys first appear).
/// - Everything else: none.
/// To be derived on a plan after GroupOrderRelaxation, which decides what maintains order.
/// `dropRedundantSorts` is the pass that uses it: a Sort of rows already in its order is taken out. What a source says
/// of its rows (ISourceOrdering) is believed only by whoever has the source check it: `dropRedundantSortsLeaning` gives
/// the sources leaned on with the plan.
module internal KnownOrder =

    let private none: ColumnOrder list = []

    /// Whether a known key is the order a Sort would give by `order` (a plain column, same direction, nulls in place).
    let private satisfies (order: SortOrder) (known: ColumnOrder) =
        match order.Expr with
        | ScalarExpr.Column name ->
            name = known.Column
            && order.Descending = known.Descending
            && (match known.NullsLast with
                | ValueNone -> true
                | ValueSome last -> last = order.NullsLast)
        | _ -> false

    /// The first occurrence of each column: among rows equal on a column, another key on it orders nothing.
    let private distinctColumns (orders: ColumnOrder list) =
        let seen = HashSet<string>()
        orders |> List.filter (fun o -> seen.Add o.Column)

    /// Frame functions that give each row a value at the row's own place.
    let private keepsRowsInPlace (fn: ScalarFunction) =
        match fn with
        | ScalarFunction.Shift
        | ScalarFunction.ShiftNonNull
        | ScalarFunction.Diff _
        | ScalarFunction.Rank _
        | ScalarFunction.RollingWindow _
        | ScalarFunction.PctChange
        | ScalarFunction.Interpolate _
        | ScalarFunction.InterpolateBy
        | ScalarFunction.CumSum
        | ScalarFunction.CumMin
        | ScalarFunction.CumMax
        | ScalarFunction.CumProd
        | ScalarFunction.CumCount
        | ScalarFunction.ForwardFill
        | ScalarFunction.IsFirstDistinct -> true
        | _ -> false

    /// Frame functions that give one value for all the rows they read: in a window, each row of the partition gets it.
    let private givesOneValue (fn: ScalarFunction) =
        match fn with
        | ScalarFunction.Implode
        | ScalarFunction.NUnique
        | ScalarFunction.MinBy
        | ScalarFunction.MaxBy
        | ScalarFunction.Quantile _
        | ScalarFunction.SeriesGet -> true
        | _ -> false

    /// Whether a projection's expression gives one value for each input row, at the row's place. An aggregate outside
    /// a window is taken not to (a node of aggregates gives one row); so are a user function, a sequence step (SortBy,
    /// Slice) and every function over rows that is not listed above.
    let rec private isInPlace (insideWindow: bool) (expr: ScalarExpr) : bool =
        match expr with
        | ScalarExpr.Aggregation _ -> insideWindow
        | ScalarExpr.Window(inner, partitionBy, orderBy, _) ->
            isInPlace true inner
            && partitionBy |> List.forall (isInPlace false)
            && orderBy |> List.forall (fun o -> isInPlace false o.Expr)
        | ScalarExpr.SortBy _
        | ScalarExpr.Slice _
        | ScalarExpr.Udf _
        | ScalarExpr.Subquery _
        | ScalarExpr.OuterColumn _ -> false
        | ScalarExpr.Function(fn, args, _) ->
            if not (ScalarExprOps.isFrameFunction fn) || keepsRowsInPlace fn then args |> List.forall (isInPlace insideWindow)
            // What such a function reads is a sequence of its own, as an aggregate's argument is.
            else insideWindow && givesOneValue fn
        | other -> ScalarExprOps.children other |> List.forall (isInPlace insideWindow)

    /// The input's order under the names a projecting node gives its columns: `carriedAs` names the output column
    /// holding an input column, if any. It ends at the first key that is not carried.
    let private carried (carriedAs: string -> string option) (input: ColumnOrder list) =
        let rec loop (orders: ColumnOrder list) =
            match orders with
            | [] -> []
            | first :: rest ->
                match carriedAs first.Column with
                | Some name -> { first with Column = name } :: loop rest
                | None -> []
        loop input

    /// Whether no output column is written twice: of two with one name, the IR does not say which the column is.
    let private namesOnce (columns: (string * ScalarExpr) list) =
        let names = HashSet<string>()
        columns |> List.forall (fun (name, _) -> names.Add name)

    /// The input column an expression copies, if it is one.
    let private copiedColumn (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.Column name
        | ScalarExpr.Alias(ScalarExpr.Column name, _) -> Some name
        | _ -> None

    /// The order `plan`'s rows are known to have.
    let rec ofPlan (facts: OrderFacts) (plan: LogicalPlan) : ColumnOrder list =
        let ofPlan = ofPlan facts
        match plan with
        | LogicalPlan.Scan(source, schema) ->
            let read = schema.Fields |> List.map (fun f -> f.Name) |> HashSet
            facts.SourceOrder source |> List.takeWhile (fun o -> read.Contains o.Column) |> distinctColumns

        | LogicalPlan.Filter(input, _)
        | LogicalPlan.Limit(input, _, _)
        | LogicalPlan.SkipLast(input, _)
        | LogicalPlan.Shared(_, input) -> ofPlan input

        | LogicalPlan.Distinct(input, _, _, true) -> ofPlan input

        | LogicalPlan.Project(input, projections) when namesOnce projections && projections |> List.forall (snd >> isInPlace false) ->
            let carriedAs column =
                projections |> List.tryPick (fun (name, expr) -> if copiedColumn expr = Some column then Some name else None)
            carried carriedAs (ofPlan input)

        | LogicalPlan.WithColumns(input, columns) when namesOnce columns && columns |> List.forall (snd >> isInPlace false) ->
            let written = columns |> List.map fst |> HashSet
            let carriedAs column =
                if not (written.Contains column) then Some column
                else columns |> List.tryPick (fun (name, expr) -> if copiedColumn expr = Some column then Some name else None)
            carried carriedAs (ofPlan input)

        | LogicalPlan.Rename(input, existing, renamed) ->
            let names = Dictionary<string, string>()
            for from, into in List.zip existing renamed do
                names.[from] <- into
            let taken = HashSet<string>(names.Values)
            // Two columns left with one name: which of them the name means is not said, and whoever reads it may take
            // the other one. The order ends at such a name.
            let twice = (SchemaInference.inferPlanSchema plan).ColumnNames |> Seq.countBy id |> Seq.filter (fun (_, count) -> count > 1) |> Seq.map fst |> HashSet
            let carriedAs column =
                match names.TryGetValue column with
                | true, name -> if twice.Contains name then None else Some name
                // A column whose name another one takes is no longer read by it.
                | _ -> if taken.Contains column then None else Some column
            carried carriedAs (ofPlan input)

        | LogicalPlan.WithRowIndex(input, name, _) ->
            let below = ofPlan input
            if below |> List.exists (fun o -> o.Column = name) then none
            else below @ [ { Column = name; Descending = false; NullsLast = ValueNone } ]

        | LogicalPlan.Sort(input, _) when facts.LeftOut plan -> ofPlan input

        | LogicalPlan.Sort(input, orderings) ->
            let below = ofPlan input
            // A column known to hold no null holds none after the sort: its order stands with either place of nulls.
            let nullFree = below |> List.filter (fun o -> o.NullsLast.IsNone) |> List.map (fun o -> o.Column) |> HashSet
            let keys =
                orderings
                |> List.map (fun o ->
                    match o.Expr with
                    | ScalarExpr.Column name ->
                        Some { Column = name; Descending = o.Descending; NullsLast = (if nullFree.Contains name then ValueNone else ValueSome o.NullsLast) }
                    | _ -> None)
            if keys |> List.forall Option.isSome then
                let keys = keys |> List.map Option.get
                distinctColumns (if facts.StableSorts then keys @ below else keys)
            else
                keys |> List.takeWhile Option.isSome |> List.map Option.get |> distinctColumns

        | LogicalPlan.Join(left, _, _, _, (JoinKind.Inner | JoinKind.Left | JoinKind.Semi | JoinKind.Anti | JoinKind.Cross as how), _, _, _, maintainOrder) when
            maintainOrder || (how <> JoinKind.Cross && (facts.UnorderedJoinsKeepLeft || facts.KeepsOrder plan))
            ->
            ofPlan left

        // (Right and Full: rows of the right alone come behind the left's.)
        | LogicalPlan.JoinAsOf(left, _, { How = (AsofKind.Inner | AsofKind.Left | AsofKind.Semi | AsofKind.Anti); MaintainOrder = maintainOrder }) when maintainOrder || facts.KeepsOrder plan ->
            ofPlan left

        | LogicalPlan.GroupBy(input, keys, aggs, _, maintainOrder) when maintainOrder || facts.KeepsOrder plan ->
            let aggregated = aggs |> List.map fst |> HashSet
            let carriedAs column =
                keys
                |> List.tryPick (fun key ->
                    match key with
                    | ScalarExpr.Column name when name = column -> Some name
                    | ScalarExpr.Alias(ScalarExpr.Column name, alias) when name = column -> Some alias
                    | _ -> None)
                |> Option.filter (fun name -> not (aggregated.Contains name))
            carried carriedAs (ofPlan input)

        | _ -> none

    /// How many of a Sort's leading orderings its input's known order already gives.
    let knownPrefix (known: ColumnOrder list) (orderings: SortOrder list) : int =
        let rec loop (count: int) (orderings: SortOrder list) (known: ColumnOrder list) =
            match orderings, known with
            | order :: orders, first :: rest when satisfies order first -> loop (count + 1) orders rest
            | _ -> count
        loop 0 orderings known

    /// How many leading keys of a known order are to be turned round for the rows to come in a Sort's: p where the Sort's
    /// first p orderings are the first p known columns the other way round (the direction, and the end the nulls are at) and
    /// the orderings behind them the known ones as they are; 0 where there is no such p. The rows read from the last to
    /// the first, each run of rows equal in those p columns then turned back, are what the (stable) Sort gives.
    let turnedPrefix (known: ColumnOrder list) (orderings: SortOrder list) : int =
        let turned (order: ColumnOrder) = { order with Descending = not order.Descending; NullsLast = order.NullsLast |> ValueOption.map not }
        let rec loop (count: int) (orderings: SortOrder list) (known: ColumnOrder list) =
            match orderings, known with
            | order :: orders, first :: rest when satisfies order (turned first) -> loop (count + 1) orders rest
            | _ when count > 0 && knownPrefix known orderings = orderings.Length -> count
            | _ -> 0
        loop 0 orderings known

    /// Whether the plan is a Sort of rows already in its order: it gives its input's rows as they come.
    let isRedundantSort (facts: OrderFacts) (plan: LogicalPlan) : bool =
        match plan with
        | LogicalPlan.Sort(input, orderings) -> knownPrefix (ofPlan facts input) orderings = orderings.Length
        | _ -> false

    /// Whether the plan itself shows its rows to come in this order (no source's say is asked): a Sort by it would give them as they are.
    let comesBy (stableSorts: bool) (orderings: SortOrder list) (plan: LogicalPlan) : bool =
        let alone = { SourceOrder = (fun _ -> none); StableSorts = stableSorts; UnorderedJoinsKeepLeft = false; KeepsOrder = (fun _ -> false); LeftOut = fun _ -> false }
        knownPrefix (ofPlan alone plan) orderings = orderings.Length

    let private holdsSort (holdsSort: LogicalPlan -> bool) (plan: LogicalPlan) : bool =
        match plan with
        | LogicalPlan.Sort _ -> true
        | other -> LogicalPlanOps.getInputs other |> List.exists holdsSort

    /// What the sources of a query say of their rows' order (ISourceOrdering), by the slot a Scan reads.
    let saidBy (sources: SourceBinding array) (source: LogicalPlanSource) : ColumnOrder list =
        match source with
        | LogicalPlanSource.Slot slot when slot >= 0 && slot < sources.Length ->
            match sources.[slot] with
            | SourceBinding.Table(:? ISourceOrdering as ordering) -> ordering.RowOrder
            | _ -> none
        | _ -> none

    /// The slot of the Scan a plan's known order comes from, where a source's does: the one at the end of the inputs
    /// `ofPlan` takes an order from.
    let rec orderSource (plan: LogicalPlan) : int voption =
        match plan with
        | LogicalPlan.Scan(LogicalPlanSource.Slot slot, _) -> ValueSome slot
        | LogicalPlan.Filter(input, _)
        | LogicalPlan.Limit(input, _, _)
        | LogicalPlan.SkipLast(input, _)
        | LogicalPlan.Shared(_, input)
        | LogicalPlan.Distinct(input, _, _, _)
        | LogicalPlan.Project(input, _)
        | LogicalPlan.WithColumns(input, _)
        | LogicalPlan.Rename(input, _, _)
        | LogicalPlan.WithRowIndex(input, _, _)
        | LogicalPlan.Sort(input, _)
        | LogicalPlan.GroupBy(input, _, _, _, _) -> orderSource input
        | LogicalPlan.Join(left, _, _, _, _, _, _, _, _)
        | LogicalPlan.JoinAsOf(left, _, _) -> orderSource left
        | _ -> ValueNone

    /// The plan without the Sorts whose rows come in their order already: such a Sort, being stable, gives its
    /// input's rows as they are (and one that is not stable may). Only a Sort all of whose keys are known is taken out;
    /// one of rows in order by its leading keys still sorts. With `stableSorts` false (the query allows unstable
    /// sorts) a Sort's own keys are all that is known of its rows.
    ///
    /// With it, the slots of the sources whose said order (`sourceOrder`) a Sort taken out leaned on, ascending: the
    /// plan gives the rows of the one it was only where those sources are read in that order, so whoever runs it has
    /// them check it. A Sort the plan alone shows to be redundant leans on none.
    let dropRedundantSortsLeaning (stableSorts: bool) (sourceOrder: LogicalPlanSource -> ColumnOrder list) (plan: LogicalPlan) : LogicalPlan * int list =
        if not (LogicalPlanOps.sharedOnce holdsSort plan) then plan, []
        else
            let alone = { SourceOrder = (fun _ -> none); StableSorts = stableSorts; UnorderedJoinsKeepLeft = false; KeepsOrder = (fun _ -> false); LeftOut = fun _ -> false }
            let said = { alone with SourceOrder = sourceOrder }
            let leaned = SortedSet<int>()
            // From the leaves up: the order beneath a Sort is derived on inputs that hold no redundant Sort any more; one
            // taken out leaves the order it stood in. Equal subplans (a Shared one's occurrences) stay equal.
            let without =
                plan
                |> LogicalPlanOps.rewrite (fun node ->
                    match node with
                    | LogicalPlan.Sort(input, _) when isRedundantSort alone node -> Some input
                    | LogicalPlan.Sort(input, _) when isRedundantSort said node ->
                        // Without the source to tell of, the Sort stays.
                        match orderSource input with
                        | ValueSome slot ->
                            leaned.Add slot |> ignore
                            Some input
                        | ValueNone -> None
                    | _ -> None)
            without, List.ofSeq leaned

    /// `dropRedundantSortsLeaning` by what the plan alone tells: no source's order is leaned on.
    let dropRedundantSorts (stableSorts: bool) (plan: LogicalPlan) : LogicalPlan =
        fst (dropRedundantSortsLeaning stableSorts (fun _ -> none) plan)

    /// What `count` counts, in the order of its result.
    let counters: string[] =
        [|
            "plans"
            "scans"; "scans in a known order"
            "sorts"; "sorts of rows in order"; "sorts with leading keys in order"
            "limits over a sort"; "limits over a sort of rows in order"; "limits over a sort with leading keys in order"
            "joins on columns"; "joins with both inputs in key order"; "joins with both inputs in key orders that differ"; "joins with the left in key order alone"; "joins with the right in key order alone"
            "groupings on columns"; "groupings of rows in key order"; "groupings with a leading key in order"
            "distincts on columns"; "distincts of rows in key order"
            "windows"; "windows with partitions in order"; "windows with partitions and rows in order"
        |]

    /// Whether the leading keys of an order are exactly these columns, in any order of them.
    let private leadsWith (columns: Set<string>) (known: ColumnOrder list) =
        not columns.IsEmpty
        && known.Length >= columns.Count
        && known |> List.take columns.Count |> List.forall (fun o -> columns.Contains o.Column)

    /// The leading columns of a known order that a grouping by `keys` (columns of the rows) reads the rows by; empty
    /// when the rows are not known to come group after group. They are when the order's leading columns are exactly
    /// the keys, in any order of them, each once: rows equal in every key then stand together, whichever way each key
    /// is sorted and wherever its nulls are.
    let groupingOrder (keys: string list) (known: ColumnOrder list) : ColumnOrder list =
        let columns = Set.ofList keys
        if not (leadsWith columns known) then []
        else
            let leading = List.truncate columns.Count known
            if (leading |> List.distinctBy (fun o -> o.Column)).Length = columns.Count then leading else []

    /// The columns a list of keys copies, when every key is one (a column, or a column under an alias).
    let columnsOf (exprs: ScalarExpr list) : string list option =
        let names = exprs |> List.map copiedColumn
        if names |> List.forall Option.isSome then Some(names |> List.map Option.get) else None

    /// The column a join key reads, where the key is in the order of that column's values, null where it is null: the
    /// column itself, or it under an alias, or cast to an integer type that holds every value of its own (an integer
    /// column beside a wider one, as a SQL comparison writes it). `schema` is the key's input's. None for any other key.
    let rec keyColumn (schema: LogicalSchema) (key: ScalarExpr) : string option =
        match key with
        | ScalarExpr.Column name -> Some name
        | ScalarExpr.Alias(inner, _) -> keyColumn schema inner
        | ScalarExpr.Cast(inner, LogicalType.Arrow(:? Apache.Arrow.Types.IntegerType as target), _) ->
            match SchemaInference.inferScalarType schema inner with
            | LogicalType.Arrow(:? Apache.Arrow.Types.IntegerType as source) when FilterShapes.castKeepsValues source target -> keyColumn schema inner
            | _ -> None
        | _ -> None

    /// `keyColumn` of every key, when each has one.
    let keyColumns (schema: LogicalSchema) (keys: ScalarExpr list) : string list option =
        let names = keys |> List.map (keyColumn schema)
        if names |> List.forall Option.isSome then Some(names |> List.map Option.get) else None

    /// Classes put together where they share a column.
    let private united (classes: Set<string> list) : Set<string> list =
        let add (merged: Set<string> list) (next: Set<string>) =
            let touching, apart = merged |> List.partition (fun c -> not (Set.intersect c next).IsEmpty)
            Set.unionMany (next :: touching) :: apart
        classes |> List.fold add []

    /// Classes under the names a node gives their columns (`carriedAs`: every output column that holds an input
    /// column); what is left of a class with fewer than two columns says nothing.
    let private carriedClasses (carriedAs: string -> string list) (classes: Set<string> list) : Set<string> list =
        classes |> List.map (fun c -> c |> Seq.collect carriedAs |> Set.ofSeq) |> List.filter (fun c -> c.Count > 1) |> united

    let private equalColumnsOf (equalColumns: LogicalPlan -> Set<string> list) (plan: LogicalPlan) : Set<string> list =
        match plan with
        | LogicalPlan.Filter(input, _)
        | LogicalPlan.Limit(input, _, _)
        | LogicalPlan.SkipLast(input, _)
        | LogicalPlan.Shared(_, input)
        | LogicalPlan.Sort(input, _)
        | LogicalPlan.Distinct(input, _, _, _) -> equalColumns input

        | LogicalPlan.Project(input, projections) when namesOnce projections && projections |> List.forall (snd >> isInPlace false) ->
            let carriedAs column = projections |> List.choose (fun (name, expr) -> if copiedColumn expr = Some column then Some name else None)
            carriedClasses carriedAs (equalColumns input)

        | LogicalPlan.WithColumns(input, columns) when namesOnce columns && columns |> List.forall (snd >> isInPlace false) ->
            let written = columns |> List.map fst |> HashSet
            let carriedAs column =
                (if written.Contains column then [] else [ column ])
                @ (columns |> List.choose (fun (name, expr) -> if copiedColumn expr = Some column then Some name else None))
            carriedClasses carriedAs (equalColumns input)

        | LogicalPlan.Rename(input, existing, renamed) ->
            let names = Dictionary<string, string>()
            for from, into in List.zip existing renamed do
                names.[from] <- into
            let taken = HashSet<string>(names.Values)
            let carriedAs column =
                match names.TryGetValue column with
                | true, name -> [ name ]
                | _ -> if taken.Contains column then [] else [ column ]
            // Two columns left with one name: which of them a name means is not said.
            let once = (SchemaInference.inferPlanSchema plan).ColumnNames |> Seq.countBy id |> Seq.forall (fun (_, count) -> count = 1)
            if once then carriedClasses carriedAs (equalColumns input) else []

        | LogicalPlan.Join(left, _, _, _, (JoinKind.Left | JoinKind.Semi | JoinKind.Anti), _, _, _, _)
        | LogicalPlan.JoinAsOf(left, _, { How = (AsofKind.Inner | AsofKind.Left | AsofKind.Semi | AsofKind.Anti) }) -> equalColumns left

        | LogicalPlan.Join(left, right, leftOn, rightOn, JoinKind.Inner, suffix, coalesce, nullsEqual, _) ->
            let leftSchema, rightSchema = SchemaInference.inferPlanSchema left, SchemaInference.inferPlanSchema right
            let leftNames = HashSet<string>(leftSchema.ColumnNames)
            let merged = SchemaInference.coalescedRightKeys JoinKind.Inner coalesce leftOn rightOn
            // The right side's columns under the names the join gives them (SchemaInference): none for a key that is one with the left's.
            let ofRight column =
                if merged.Contains column then []
                elif leftNames.Contains column then [ column + defaultArg suffix Kaminari.Samidare.LinqConstants.DefaultRightSuffix ]
                else [ column ]
            let pairs =
                if nullsEqual || leftOn.Length <> rightOn.Length then []
                else
                    List.zip leftOn rightOn
                    |> List.choose (fun (l, r) ->
                        match keyColumn leftSchema l, keyColumn rightSchema r |> Option.map ofRight with
                        | Some leftKey, Some [ rightKey ] -> Some(Set.ofList [ leftKey; rightKey ])
                        | _ -> None)
                    |> List.filter (fun pair -> pair.Count > 1)
            let names = (SchemaInference.inferPlanSchema plan).ColumnNames |> Seq.countBy id |> Seq.forall (fun (_, count) -> count = 1)
            if names then united (equalColumns left @ carriedClasses ofRight (equalColumns right) @ pairs) else []

        | _ -> []

    /// The output columns of `plan` known to hold equal values in every row, none of them null, as classes of two
    /// columns or more: the pairs of key columns (`keyColumn`: equal as numbers where their types differ) of the
    /// Inner joins beneath that match no null with a null, carried by the nodes that carry an order as it is and
    /// by Sort and any Distinct; a Left, Semi or Anti join carries its left input's, an Inner one both inputs'.
    /// Whatever else a node is, nothing is said. A row order by one column of a class is one by any other
    /// (`inTermsOf`): that is what it is for, whichever way the joins are run.
    let equalColumns (plan: LogicalPlan) : Set<string> list = LogicalPlanOps.sharedOnce equalColumnsOf plan

    /// A known order with its columns named as `keys` name them, where a column that is no key is known to equal one
    /// (`classes`: `equalColumns` of the plan the order is of): rows in the order of a column are in the order of every
    /// column equal to it, and one that equals a column before it orders nothing more.
    let inTermsOf (keys: string list) (classes: Set<string> list) (known: ColumnOrder list) : ColumnOrder list =
        if classes.IsEmpty then known
        else
            let wanted = HashSet<string>(keys)
            let named = HashSet<string>()
            known
            |> List.map (fun order ->
                let other =
                    if wanted.Contains order.Column then None
                    else
                        classes
                        |> List.tryFind (fun c -> c.Contains order.Column)
                        |> Option.bind (fun c -> keys |> List.tryFind (fun k -> c.Contains k && not (named.Contains k)))
                let name = defaultArg other order.Column
                named.Add name |> ignore
                { order with Column = name })
            |> distinctColumns

    /// The keys a merge of a join's inputs reads them by, in the order it reads them; empty when the inputs' orders do
    /// not pair. `leftKeys` and `rightKeys` are the join's key columns, pair by pair as written; `leftKnown` and
    /// `rightKnown` the orders its inputs are known to have.
    ///
    /// They pair when both inputs are in the same order of the same pairs of keys: with n pairs that differ (a pair
    /// written twice is one), the first n columns of each order are its side's key columns, no column is paired with
    /// two of the other side, and place by place the two orders name one pair, in the same direction, with nulls at
    /// the same end. A column that holds no null (ValueNone) is in order with either end: the key takes the end the
    /// other side says. The merge order is the known orders', not the one the keys are written in.
    let mergeKeys (leftKeys: string list) (rightKeys: string list) (leftKnown: ColumnOrder list) (rightKnown: ColumnOrder list) : MergeKey list =
        let pairs = List.zip leftKeys rightKeys |> List.distinct
        let paired =
            leadsWith (Set.ofList leftKeys) leftKnown
            && leadsWith (Set.ofList rightKeys) rightKnown
            && (Set.ofList leftKeys).Count = pairs.Length
            && (Set.ofList rightKeys).Count = pairs.Length
        if not paired then []
        else
            let places = List.zip (List.truncate pairs.Length leftKnown) (List.truncate pairs.Length rightKnown)
            let together =
                places
                |> List.forall (fun (l, r) ->
                    pairs |> List.contains (l.Column, r.Column)
                    && l.Descending = r.Descending
                    && (l.NullsLast.IsNone || r.NullsLast.IsNone || l.NullsLast = r.NullsLast))
                // Every pair at a place of its own: an order that names a column twice orders the rows by fewer pairs.
                && (places |> List.distinctBy (fun (l, _) -> l.Column)).Length = pairs.Length
            if not together then []
            else
                [ for l, r in places ->
                    { Left = l.Column; Right = r.Column; Descending = l.Descending; NullsLast = (if l.NullsLast.IsSome then l.NullsLast else r.NullsLast) } ]

    /// The order one side of a join is to come in to be merged with the other as that one comes: the other's leading columns
    /// (`known`), one for each pair of keys, each under the name of its partner on this side. Where a key's nulls are is
    /// what the other side says; one it holds no null of leaves them at the end they have here (`own`), turned round with
    /// the key. Empty where the keys do not lead both orders, or a column has two partners.
    let facing (keys: string list) (ownKeys: string list) (known: ColumnOrder list) (own: ColumnOrder list) : SortOrder list =
        let pairs = List.zip keys ownKeys |> List.distinct
        if not (leadsWith (Set.ofList keys) known && leadsWith (Set.ofList ownKeys) own) then []
        else
            let wanted =
                List.truncate pairs.Length known
                |> List.choose (fun order ->
                    match pairs |> List.filter (fun (key, _) -> key = order.Column) with
                    | [ _, partner ] ->
                        let ownNulls = own |> List.tryFind (fun o -> o.Column = partner) |> Option.map (fun o -> o.NullsLast |> ValueOption.map (fun last -> last = (o.Descending = order.Descending)))
                        let nullsLast = order.NullsLast |> ValueOption.orElse (defaultArg ownNulls ValueNone) |> ValueOption.defaultValue true
                        Some { Expr = ScalarExpr.Column partner; Descending = order.Descending; NullsLast = nullsLast }
                    | _ -> None)
            if wanted.Length = pairs.Length then wanted else []

    let rec private windowsOf (expr: ScalarExpr) : (ScalarExpr list * SortOrder list) list =
        let inner = ScalarExprOps.children expr |> List.collect windowsOf
        match expr with
        | ScalarExpr.Window(_, partitionBy, orderBy, _) -> (partitionBy, orderBy) :: inner
        | _ -> inner

    /// Where a known order would spare work in `plan`: for each of `counters`, how many of its nodes. On a plan the
    /// optimizer completed that is what is left: the Sorts of rows in order by what the plan itself tells are out of it
    /// (`dropRedundantSorts`), so those counted are in order by what the sources say. A Shared subplan
    /// is counted once. A count is of what the order allows, not of what an engine does with it.
    let count (facts: OrderFacts) (plan: LogicalPlan) : int[] =
        let counts = Array.zeroCreate<int> counters.Length
        let add (name: string) = let i = System.Array.IndexOf(counters, name) in counts.[i] <- counts.[i] + 1
        let order = ofPlan facts
        let shared = HashSet<int>()
        // The Sort a Limit takes the first rows of, through nodes that keep rows one for one.
        let rec sortBelow (plan: LogicalPlan) =
            match plan with
            | LogicalPlan.Sort _ -> Some plan
            | LogicalPlan.Project(input, columns)
            | LogicalPlan.WithColumns(input, columns) when columns |> List.forall (snd >> isInPlace false) -> sortBelow input
            | LogicalPlan.Rename(input, _, _) -> sortBelow input
            | _ -> None
        let rec visit (plan: LogicalPlan) =
            let fresh =
                match plan with
                | LogicalPlan.Shared(sharedId, _) -> shared.Add sharedId
                | _ -> true
            if fresh then
                match plan with
                | LogicalPlan.Scan _ ->
                    add "scans"
                    if not (order plan).IsEmpty then add "scans in a known order"
                | LogicalPlan.Sort(input, orderings) ->
                    add "sorts"
                    let known = knownPrefix (order input) orderings
                    if known = orderings.Length then add "sorts of rows in order"
                    elif known > 0 then add "sorts with leading keys in order"
                | LogicalPlan.Limit(input, offset, _) when offset >= 0L ->
                    match sortBelow input with
                    | Some(LogicalPlan.Sort(sorted, orderings)) ->
                        add "limits over a sort"
                        let known = knownPrefix (order sorted) orderings
                        if known = orderings.Length then add "limits over a sort of rows in order"
                        elif known > 0 then add "limits over a sort with leading keys in order"
                    | _ -> ()
                | LogicalPlan.Join(left, right, leftOn, rightOn, how, _, _, _, _) when how <> JoinKind.Cross && not leftOn.IsEmpty ->
                    match columnsOf leftOn, columnsOf rightOn with
                    | Some leftKeys, Some rightKeys ->
                        add "joins on columns"
                        let leftKnown, rightKnown = order left, order right
                        let leftLeads = leadsWith (Set.ofList leftKeys) leftKnown
                        let rightLeads = leadsWith (Set.ofList rightKeys) rightKnown
                        // Both sides in the same order of the same pairs of keys: what a merge reads. (A column paired
                        // with two of the other side is left out.)
                        let together = not (mergeKeys leftKeys rightKeys leftKnown rightKnown).IsEmpty
                        if together then add "joins with both inputs in key order"
                        elif leftLeads && rightLeads then add "joins with both inputs in key orders that differ"
                        elif leftLeads then add "joins with the left in key order alone"
                        elif rightLeads then add "joins with the right in key order alone"
                    | _ -> ()
                | LogicalPlan.GroupBy(input, keys, _, _, _) when not keys.IsEmpty ->
                    match columnsOf keys with
                    | Some names ->
                        add "groupings on columns"
                        let known = order input
                        if leadsWith (Set.ofList names) known then add "groupings of rows in key order"
                        elif (match known with first :: _ -> List.contains first.Column names | [] -> false) then add "groupings with a leading key in order"
                    | None -> ()
                | LogicalPlan.Distinct(input, subset, _, _) ->
                    // Without a subset, all the columns.
                    let columns = subset |> Option.defaultWith (fun () -> (SchemaInference.inferPlanSchema input).ColumnNames |> List.ofSeq)
                    add "distincts on columns"
                    if leadsWith (Set.ofList columns) (order input) then add "distincts of rows in key order"
                | _ -> ()

                match plan with
                | LogicalPlan.Filter(input, _)
                | LogicalPlan.Project(input, _)
                | LogicalPlan.WithColumns(input, _) ->
                    let known = order input
                    for partitionBy, orderBy in LogicalPlanOps.expressionsOf plan |> List.collect windowsOf |> List.distinct do
                        add "windows"
                        match columnsOf partitionBy with
                        | Some names ->
                            let partitions = Set.ofList names
                            // A window over all the rows as they come has nothing to sort.
                            if partitions.IsEmpty && orderBy.IsEmpty then ()
                            elif partitions.IsEmpty || leadsWith partitions known then
                                let within = known |> List.skip partitions.Count
                                // Keys on partition columns order nothing inside a partition.
                                let orderBy = orderBy |> List.filter (fun o -> match o.Expr with ScalarExpr.Column c -> not (partitions.Contains c) | _ -> true)
                                if knownPrefix within orderBy = orderBy.Length then add "windows with partitions and rows in order"
                                elif not partitions.IsEmpty then add "windows with partitions in order"
                        | None -> ()
                | _ -> ()

                for input in LogicalPlanOps.getInputs plan do
                    visit input
        add "plans"
        visit plan
        counts

    /// Facts for counting: every source in the order of the first of `declared` whose columns it all has (ascending,
    /// without nulls), as if it said so; with `declared` empty, the sources as they are, with what they say themselves.
    let factsAsIf (sources: SourceBinding array) (declared: string[][]) (unorderedJoinsKeepLeft: bool) : OrderFacts =
        let sourceOrder (source: LogicalPlanSource) =
            match source with
            | LogicalPlanSource.Slot slot when slot >= 0 && slot < sources.Length ->
                match sources.[slot] with
                | SourceBinding.Table _ when declared.Length = 0 -> saidBy sources source
                | SourceBinding.Table table ->
                    let names = table.Schema.Fields |> List.map (fun f -> f.Name) |> HashSet
                    declared
                    |> Array.tryFind (Array.forall names.Contains)
                    |> Option.map (fun columns -> [ for column in columns -> { Column = column; Descending = false; NullsLast = ValueNone } ])
                    |> Option.defaultValue []
                | SourceBinding.InMemory _ -> []
            | _ -> []
        {
            SourceOrder = sourceOrder
            StableSorts = not Kaminari.Samidare.Config.SamidareConfig.AllowUnstableOrdering
            UnorderedJoinsKeepLeft = unorderedJoinsKeepLeft
            KeepsOrder = fun _ -> false
            LeftOut = fun _ -> false
        }
