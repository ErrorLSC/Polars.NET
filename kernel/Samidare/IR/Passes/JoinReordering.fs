namespace Kaminari.Samidare.IR.Passes

open System
open System.Collections.Generic
open Apache.Arrow.Types
open Kaminari.Samidare
open Kaminari.Samidare.IR

/// Chooses the order of inner equi-joins whose output order nothing observes.
///
/// A query's joins run in the order they were written, which is usually the order of a SQL FROM clause: a fact table
/// can meet an unfiltered dimension long before the dimension that removes most of its rows. This pass:
/// 1. Flattens a tree of such joins, through row-local filters and plain column projections, into relations, equality
///    edges between them and residual predicates. Anything else (outer, semi and anti joins, groupings, shared
///    subplans, ...) is one opaque relation, whose own inside is reordered separately.
///    Columns joined to the same column are equal to each other too (`c = s` and `s = n` give `c = n`), so any two of them
///    can join their relations: such implied edges let customers meet their nations before the suppliers' are read.
/// 2. Builds a left-deep order greedily: from each starting relation it repeatedly adds the connected relation giving
///    the smallest estimated result, and keeps the order whose intermediate results sum lowest. Starting from the
///    single smallest join would pair two small dimensions and then have to meet the fact table with nothing to
///    reduce it. Estimates come from source row counts, column statistics when a source has them
///    (ISourceStatistics) and fixed filter selectivities, treating the side of an edge with fewer keys as its unique side.
///    A table has at most a key per row, and at most one per value of an integer key's range: joining two tables on
///    their nation gives every pair of rows that share one of 25 nations. Keys of several columns count as independent, up
///    to a key per row of the larger of the two tables (of the table joined, when no other one holds them all), unless they
///    are only some of the keys one of the two is joined to a third table by.
///    With no statistics every source counts the same, leaving the filters to decide.
/// 3. Places each residual predicate at the first join that has all its columns, and restores the original columns.
///
/// The order is only changed when it differs from the written one. A query that observes join order keeps it: IR
/// joins are ordered, so only joins reported by GroupOrderRelaxation are candidates.
module internal JoinReordering =

    /// The flattened query cannot be expressed as relations and edges.
    exception private NotFlattenable

    let private defaultSourceRows = 1_000_000.0

    /// The fraction of rows a predicate is assumed to keep.
    let rec private selectivity (predicate: ScalarExpr) : float =
        let isLiteral (e: ScalarExpr) =
            match e with
            | ScalarExpr.Literal _
            | ScalarExpr.Cast(ScalarExpr.Literal _, _, _) -> true
            | _ -> false
        match predicate with
        | ScalarExpr.Binary(BinaryOp.And, l, r) -> selectivity l * selectivity r
        | ScalarExpr.Binary(BinaryOp.Or, l, r) ->
            let a, b = selectivity l, selectivity r
            min 1.0 (a + b - a * b)
        | ScalarExpr.Binary((BinaryOp.Eq | BinaryOp.EqMissing), l, r) when isLiteral l || isLiteral r -> 0.1
        | ScalarExpr.Binary((BinaryOp.Lt | BinaryOp.LtEq | BinaryOp.Gt | BinaryOp.GtEq), l, r) when isLiteral l || isLiteral r -> 0.33
        | ScalarExpr.Binary((BinaryOp.Like | BinaryOp.Contains | BinaryOp.StartsWith | BinaryOp.EndsWith | BinaryOp.RegexMatch), _, _)
        | ScalarExpr.InList(_, _, false, _) -> 0.25
        | ScalarExpr.Unary(UnaryOp.IsNotNull, _) -> 0.9
        | ScalarExpr.Unary(UnaryOp.IsNull, _) -> 0.1
        | ScalarExpr.Unary(UnaryOp.Not, inner) -> 1.0 - selectivity inner
        | _ -> 0.5

    /// What the estimator reads about the plan's source slots.
    type SourceEstimates =
        {
            Rows: int -> float
            Column: int -> string -> ColumnStatistics option
            /// The (lowest, highest) values of a column, numbers and dates as doubles.
            KeyRange: int -> string -> (float * float) option
            /// The rows a subplan was seen to produce, when an engine has reported them.
            Observed: LogicalPlan -> float option
            /// What was estimated for a node, by reference: a shared subplan has any number of readers.
            Known: Dictionary<LogicalPlan, struct (float * float)>
            /// The joins whose keys are shared by chance, by reference (`findByChance`).
            ByChance: HashSet<LogicalPlan>
        }

    /// Nothing estimated yet.
    let noneKnown () = Dictionary<LogicalPlan, struct (float * float)>(HashIdentity.Reference)

    let private unixEpochDayNumber = DateOnly(1970, 1, 1).DayNumber

    /// A number or date as the double that statistics compare it by.
    let private literalNumber (value: LiteralValue) =
        match value with
        | LiteralValue.Int8 v -> Some(float v)
        | LiteralValue.Int16 v -> Some(float v)
        | LiteralValue.Int32 v -> Some(float v)
        | LiteralValue.Int64 v -> Some(float v)
        | LiteralValue.UInt8 v -> Some(float v)
        | LiteralValue.UInt16 v -> Some(float v)
        | LiteralValue.UInt32 v -> Some(float v)
        | LiteralValue.UInt64 v -> Some(float v)
        | LiteralValue.Float32 v -> Some(float v)
        | LiteralValue.Float64 v -> Some v
        | LiteralValue.Decimal v -> Some(float v)
        | LiteralValue.Date v -> Some(float (v.DayNumber - unixEpochDayNumber))
        | _ -> None

    let rec private literalOf (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.Literal(LiteralValue.Null _) -> None
        | ScalarExpr.Literal value -> Some value
        | ScalarExpr.Cast(inner, _, _) -> literalOf inner
        | _ -> None

    let rec private columnOf (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.Column name -> Some name
        | ScalarExpr.Cast(inner, _, _) -> columnOf inner
        | _ -> None

    let private sameValue (a: LiteralValue) (b: LiteralValue) =
        match literalNumber a, literalNumber b, a, b with
        | Some x, Some y, _, _ -> x = y
        | _, _, LiteralValue.String x, LiteralValue.String y -> x = y
        | _ -> false

    /// The share of rows equal to `value`, from the column's frequent values and its distinct count.
    let private equalityShare (statistics: ColumnStatistics) (value: LiteralValue) =
        match statistics.FrequentValues |> List.tryFind (fun (frequent, _) -> sameValue frequent value) with
        | Some(_, share) -> Some share
        | None ->
            statistics.DistinctCount
            |> Option.map (fun distinct ->
                let nonNull = 1.0 - defaultArg statistics.NullFraction 0.0
                let listed = statistics.FrequentValues |> List.sumBy snd
                max 0.0 (nonNull - listed) / max 1.0 (distinct - float statistics.FrequentValues.Length))

    [<RequireQualifiedAccess>]
    type private Bound =
        | Lower
        | Upper

    /// A comparison of a column with a literal number, as (column, side, value).
    let private tryBound (predicate: ScalarExpr) =
        let bound side column literal =
            match columnOf column, literalOf literal |> Option.bind literalNumber with
            // NaN is no place in a range.
            | Some name, Some value when not (Double.IsNaN value) -> Some(name, side, value)
            | _ -> None
        match predicate with
        | ScalarExpr.Binary((BinaryOp.Gt | BinaryOp.GtEq), left, right) ->
            bound Bound.Lower left right |> Option.orElseWith (fun () -> bound Bound.Upper right left)
        | ScalarExpr.Binary((BinaryOp.Lt | BinaryOp.LtEq), left, right) ->
            bound Bound.Upper left right |> Option.orElseWith (fun () -> bound Bound.Lower right left)
        | _ -> None

    /// The share of the histogram's values at or above the start of `value`'s position (`atStart`), or up to its end.
    let private histogramPosition (boundaries: float[]) (atStart: bool) (value: float) =
        let buckets = boundaries.Length - 1
        if value <= boundaries.[0] && atStart then
            0.0
        elif value >= boundaries.[buckets] && not atStart then
            1.0
        elif value < boundaries.[0] then
            0.0
        elif value > boundaries.[buckets] then
            1.0
        else
            let inBucket (i: int) = boundaries.[i] <= value && value <= boundaries.[i + 1]
            let index =
                if atStart then
                    Seq.find inBucket (seq { 0 .. buckets - 1 })
                else
                    Seq.find inBucket (seq { buckets - 1 .. -1 .. 0 })
            let width = boundaries.[index + 1] - boundaries.[index]
            let within = if width > 0.0 then (value - boundaries.[index]) / width elif atStart then 0.0 else 1.0
            (float index + within) / float buckets

    /// The fraction of rows kept by a conjunction of predicates, reading a column's statistics where it has them.
    let rec private conjunctionShare (column: string -> ColumnStatistics option) (predicates: ScalarExpr list) : float =
        let conjuncts = predicates |> List.collect FilterShapes.conjuncts
        let spans (name: string) =
            column name
            |> Option.bind (fun statistics ->
                match statistics.Min |> Option.bind literalNumber, statistics.Max |> Option.bind literalNumber with
                // A bound may be an infinity, which no share is a part of.
                | Some low, Some high when Double.IsFinite(high - low) -> Some(statistics, low, high)
                | _ -> None)
        let ranged = conjuncts |> List.choose tryBound |> List.filter (fun (name, _, _) -> (spans name).IsSome)
        let rangeShares =
            ranged
            |> List.groupBy (fun (name, _, _) -> name)
            |> List.map (fun (name, bounds) ->
                let statistics, low, high = (spans name).Value
                let lowest = bounds |> List.choose (fun (_, side, v) -> if side = Bound.Lower then Some v else None) |> List.fold max low
                let highest = bounds |> List.choose (fun (_, side, v) -> if side = Bound.Upper then Some v else None) |> List.fold min high
                let nonNull = 1.0 - defaultArg statistics.NullFraction 0.0
                match statistics.Histogram with
                | Some boundaries when boundaries.Length >= 2 ->
                    nonNull * max 0.0 (histogramPosition boundaries false highest - histogramPosition boundaries true lowest)
                | _ when high <= low ->
                    (if lowest <= highest then nonNull else 0.0)
                | _ -> nonNull * max 0.0 (min 1.0 ((highest - lowest) / (high - low))))
        let rangedColumns = ranged |> List.map (fun (name, _, _) -> name) |> Set.ofList
        let others =
            conjuncts
            |> List.filter (fun predicate ->
                match tryBound predicate with
                | Some(name, _, _) -> not (rangedColumns.Contains name)
                | None -> true)
        (rangeShares @ (others |> List.map (leafShare column))) |> List.fold (*) 1.0

    and private leafShare (column: string -> ColumnStatistics option) (predicate: ScalarExpr) : float =
        let equality target literal =
            match columnOf target, literalOf literal with
            | Some name, Some value -> column name |> Option.bind (fun statistics -> equalityShare statistics value)
            | _ -> None
        let known =
            match predicate with
            | ScalarExpr.Binary((BinaryOp.Eq | BinaryOp.EqMissing), left, right) ->
                equality left right |> Option.orElseWith (fun () -> equality right left)
            | ScalarExpr.Binary(BinaryOp.Or, left, right) ->
                let a, b = leafShare column left, leafShare column right
                Some(min 1.0 (a + b - a * b))
            | ScalarExpr.Binary(BinaryOp.And, _, _) -> Some(conjunctionShare column [ predicate ])
            | ScalarExpr.Unary(UnaryOp.Not, inner) -> Some(1.0 - leafShare column inner)
            | ScalarExpr.Unary(UnaryOp.IsNull, target) ->
                columnOf target |> Option.bind column |> Option.bind (fun statistics -> statistics.NullFraction)
            | ScalarExpr.Unary(UnaryOp.IsNotNull, target) ->
                columnOf target |> Option.bind column |> Option.bind (fun statistics -> statistics.NullFraction |> Option.map (fun nulls -> 1.0 - nulls))
            | ScalarExpr.InList(target, source, false, _) ->
                let values =
                    match source with
                    | InListSource.Literals literals -> literals
                    | InListSource.Collection(values, _) -> values |> Seq.cast<obj> |> Seq.choose LiteralValue.TryOfObject |> List.ofSeq
                columnOf target
                |> Option.bind column
                |> Option.bind (fun statistics ->
                    let shares = values |> List.map (equalityShare statistics)
                    if shares |> List.forall Option.isSome then Some(min 1.0 (shares |> List.sumBy Option.get)) else None)
            | _ -> None
        known |> Option.defaultWith (fun () -> selectivity predicate)

    /// The source slot a plan reads through filters and shared subplans.
    let rec private sourceSlot (plan: LogicalPlan) =
        match plan with
        | LogicalPlan.Scan(LogicalPlanSource.Slot index, _) -> Some index
        | LogicalPlan.Filter(input, _)
        | LogicalPlan.Shared(_, input) -> sourceSlot input
        | _ -> None

    /// The source slot and column a column of the plan is read from, through filters, shared subplans, renames and the
    /// joins that only keep or widen its rows.
    let rec private sourceColumn (plan: LogicalPlan) (column: string) : (int * string) option =
        match plan with
        | LogicalPlan.Scan(LogicalPlanSource.Slot index, _) -> Some(index, column)
        | LogicalPlan.Filter(input, _)
        | LogicalPlan.Shared(_, input) -> sourceColumn input column
        // The names of the left side's columns stay.
        | LogicalPlan.Join(left, _, _, _, (JoinKind.Left | JoinKind.Semi | JoinKind.Anti), _, _, _, _) when
            (SchemaInference.inferPlanSchema left).ColumnNames |> List.contains column
            ->
            sourceColumn left column
        | LogicalPlan.JoinAsOf(left, _, { How = (AsofKind.Inner | AsofKind.Left | AsofKind.Semi | AsofKind.Anti) }) when
            (SchemaInference.inferPlanSchema left).ColumnNames |> List.contains column
            ->
            sourceColumn left column
        | LogicalPlan.Rename(input, existing, renamed) ->
            match List.zip renamed existing |> List.tryFind (fun (name, _) -> name = column) with
            | Some(_, source) -> sourceColumn input source
            | None -> sourceColumn input column
        | LogicalPlan.Project(input, projections) ->
            match projections |> List.tryFind (fun (name, _) -> name = column) with
            | Some(_, ScalarExpr.Column source) -> sourceColumn input source
            | _ -> None
        | _ -> None

    /// A table whose whole-number keys are fewer than this share of the values between its least and greatest is a list
    /// of some keys: it does not hold most keys of a table it is joined to, as a dimension does.
    let private listedShare = 0.01

    /// The range of the values a join's key can have, by the table its column is read from, down any inner joins.
    let rec private keyRangeOf (sources: SourceEstimates) (plan: LogicalPlan) (key: ScalarExpr) : (float * float) option =
        match plan with
        | LogicalPlan.Join(left, right, _, _, JoinKind.Inner, _, _, _, _) -> keyRangeOf sources left key |> Option.orElseWith (fun () -> keyRangeOf sources right key)
        | _ -> columnOf key |> Option.bind (sourceColumn plan) |> Option.bind (fun (slot, column) -> sources.KeyRange slot column)

    /// The least and the greatest value a join key of a relation can have, read through what gives no others: the keys of a grouping, inner joins, a number added
    /// (`week = week_a_year_later - 52`, both of groups).
    let rec keyBounds (sources: SourceEstimates) (plan: LogicalPlan) (key: ScalarExpr) : (float * float) option =
        let has (plan: LogicalPlan) column = (SchemaInference.inferPlanSchema plan).ColumnNames |> List.contains column
        match key with
        | ScalarExpr.Cast(inner, _, _) -> keyBounds sources plan inner
        | ScalarExpr.Binary((BinaryOp.Add | BinaryOp.Subtract as op), inner, by) ->
            Option.map2
                (fun (low, high) by -> if op = BinaryOp.Add then low + by, high + by else low - by, high - by)
                (keyBounds sources plan inner)
                (literalOf by |> Option.bind literalNumber)
        | ScalarExpr.Column column ->
            match plan with
            | LogicalPlan.Filter(input, _)
            | LogicalPlan.Shared(_, input) -> keyBounds sources input key
            | LogicalPlan.Project(input, projections) ->
                projections |> List.tryFind (fun (name, _) -> name = column) |> Option.bind (fun (_, source) -> keyBounds sources input source)
            | LogicalPlan.GroupBy(input, keys, _, _, _) ->
                keys
                |> List.tryPick (function
                    | ScalarExpr.Alias(source, name) when name = column -> Some source
                    | ScalarExpr.Column name as source when name = column -> Some source
                    | _ -> None)
                |> Option.bind (keyBounds sources input)
            | LogicalPlan.Join(left, right, _, _, JoinKind.Inner, _, _, _, _) ->
                if has left column then keyBounds sources left key
                elif has right column then keyBounds sources right key
                else None
            | _ -> sourceColumn plan column |> Option.bind (fun (slot, column) -> sources.KeyRange slot column)
        | _ -> None

    /// Whether `ofAll` is a disjunction, one of whose parts `predicates` hold; or several, where they ask for one of several themselves (`year = 2000 OR year = 2001`).
    let private isOneOf (ofAll: ScalarExpr) (predicates: ScalarExpr list) =
        let parts = FilterShapes.disjuncts ofAll |> List.map FilterShapes.conjuncts
        let holdsOne (held: ScalarExpr list) = parts |> List.exists (List.forall (fun conjunct -> held |> List.contains conjunct))
        let held = predicates |> List.collect FilterShapes.conjuncts
        holdsOne held
        || held
           |> List.exists (fun conjunct ->
               match FilterShapes.disjuncts conjunct with
               | [ _ ] -> false
               | either -> either |> List.forall (fun one -> holdsOne (FilterShapes.conjuncts one @ held)))

    /// How many distinct values a column of the plan has at most, by what its source says of the column it is read from: as many as it counted, or as there are whole numbers or days
    /// between the least and the greatest.
    let distinctCount (sources: SourceEstimates) (plan: LogicalPlan) (column: string) : float option =
        let isWhole (value: LiteralValue) =
            match value with
            | LiteralValue.Int8 _ | LiteralValue.Int16 _ | LiteralValue.Int32 _ | LiteralValue.Int64 _
            | LiteralValue.UInt8 _ | LiteralValue.UInt16 _ | LiteralValue.UInt32 _ | LiteralValue.UInt64 _
            | LiteralValue.Date _ -> true
            | _ -> false
        sourceColumn plan column
        |> Option.bind (fun (slot, name) -> sources.Column slot name |> Option.map (fun statistics -> slot, statistics))
        |> Option.bind (fun (slot, statistics) ->
            match statistics.DistinctCount, statistics.Min, statistics.Max with
            | Some count, _, _ -> Some count
            | None, Some low, Some high when isWhole low && isWhole high ->
                match literalNumber low, literalNumber high with
                | Some least, Some greatest -> Some(min (sources.Rows slot) (greatest - least + 1.0))
                | _ -> None
            | _ -> None)

    /// How many values keys of several columns have together that two tables share by chance: as many as the columns' own make, were each independent of the others; of all but the one of
    /// most values the square root is taken, for they seldom are (who bought an item buys it again).
    let private keysByChance (values: float seq) =
        let most = Seq.max values
        max 1.0 (most * sqrt (Seq.fold (*) 1.0 values / most))

    /// The same of a column beneath inner joins: they add no value.
    let rec private joinedDistinctCount (sources: SourceEstimates) (plan: LogicalPlan) (column: string) : float option =
        match plan with
        | LogicalPlan.Join(left, right, _, _, JoinKind.Inner, _, _, _, _) ->
            let side = if (SchemaInference.inferPlanSchema left).ColumnNames |> List.contains column then left else right
            joinedDistinctCount sources side column
        | LogicalPlan.Filter(input, _) -> joinedDistinctCount sources input column
        | _ -> distinctCount sources plan column

    /// (estimated rows, rows of the table beneath before its filters).
    let rec estimate (sources: SourceEstimates) (plan: LogicalPlan) : float * float =
        match sources.Known.TryGetValue plan with
        | true, struct (rows, tableRows) -> rows, tableRows
        | _ ->
            let rows, tableRows = estimateFromInputs sources plan
            let rows =
                match sources.Observed plan with
                | Some observed -> max 1.0 observed
                | None -> rows
            sources.Known.[plan] <- struct (rows, tableRows)
            rows, tableRows

    and private estimateFromInputs (sources: SourceEstimates) (plan: LogicalPlan) : float * float =
        let recurse = estimate sources
        match plan with
        | LogicalPlan.Scan(LogicalPlanSource.Slot index, _) ->
            let rows = sources.Rows index
            rows, rows
        | LogicalPlan.Scan _ -> defaultSourceRows, defaultSourceRows
        | LogicalPlan.Empty _ -> 1.0, 1.0
        | LogicalPlan.Filter _ ->
            let rec gather (node: LogicalPlan) (predicates: ScalarExpr list) =
                match node with
                | LogicalPlan.Filter(input, predicate) -> gather input (predicate :: predicates)
                // Of rows shared by readers with a filter each, the ones that any of them wants: this one's are as many of the table's as its filters leave.
                | LogicalPlan.Shared(_, LogicalPlan.Filter(input, ofAll)) when isOneOf ofAll predicates -> gather input predicates
                | other -> other, predicates
            let input, predicates = gather plan []
            let rows, tableRows = recurse input
            let measuredColumn =
                match sourceSlot input with
                | Some slot when
                    predicates
                    |> List.exists (fun predicate -> ScalarExprOps.collectColumns predicate |> Seq.exists (fun column -> (sources.Column slot column).IsSome))
                    ->
                    Some(sources.Column slot)
                | _ -> None
            match measuredColumn with
            | Some column -> max 1.0 (rows * conjunctionShare column predicates), tableRows
            | None -> (predicates |> List.fold (fun kept predicate -> max 1.0 (kept * selectivity predicate)) rows), tableRows
        | LogicalPlan.Limit(input, _, count) ->
            let rows, tableRows = recurse input
            min rows (max 1.0 (float count)), tableRows
        | LogicalPlan.Distinct(input, _, _, _) ->
            let rows, tableRows = recurse input
            max 1.0 (rows * 0.5), tableRows
        // One row for certain, whatever is beneath: all rows in one group.
        | LogicalPlan.GroupBy(input, keys, _, _, _) when keys |> List.forall (function ScalarExpr.Literal _ -> true | _ -> false) -> 1.0, snd (recurse input)
        | LogicalPlan.Project(input, projections) when
            projections |> List.exists (fun (_, e) -> ScalarExprOps.containsAggregation e && not (ScalarExprOps.containsWindow e))
            ->
            1.0, snd (recurse input)
        | LogicalPlan.GroupBy(input, _, _, _, _)
        | LogicalPlan.GroupingSets(input, _) ->
            let rows, tableRows = recurse input
            max 1.0 (rows * 0.1), tableRows
        | LogicalPlan.Join(left, right, leftOn, rightOn, how, _, _, _, _) ->
            let leftRows, leftTable = recurse left
            let rightRows, rightTable = recurse right
            match how with
            // Half of them, or the share of the keys there can be on the right where the source says how many the left has.
            | JoinKind.Semi ->
                let keys = match leftOn with [ ScalarExpr.Column key ] -> distinctCount sources left key | _ -> None
                let share = match keys with Some count when count > 0.0 -> min 0.5 (rightRows / count) | _ -> 0.5
                max 1.0 (leftRows * share), leftTable
            | JoinKind.Anti -> max 1.0 (leftRows * 0.5), leftTable
            | JoinKind.Left -> leftRows, leftTable
            | JoinKind.Cross -> leftRows * rightRows, leftTable
            | JoinKind.Inner ->
                // Of a key shared by chance (see `findByChance`): as many values as the search for an order takes it to have.
                let chance =
                    if leftOn.Length > 1 && sources.ByChance.Contains plan then
                        let values =
                            List.zip leftOn rightOn
                            |> List.map (fun (l, r) ->
                                let count side key = columnOf key |> Option.bind (joinedDistinctCount sources side)
                                Option.map2 min (count left l) (count right r))
                        if values |> List.forall Option.isSome then Some(keysByChance (values |> List.map Option.get)) else None
                    else
                        None
                // A dimension can span far more values than the fact table uses (200 years of dates for 5 years of sales): of the smaller
                // table only the rows count whose key the other one can have, where the sources tell both ranges.
                let share =
                    match leftOn, rightOn with
                    | [ leftKey ], [ rightKey ] ->
                        let ofLeft, ofRight = keyRangeOf sources left leftKey, keyRangeOf sources right rightKey
                        match (if leftTable < rightTable then ofLeft, ofRight else ofRight, ofLeft) with
                        | Some(low, high), Some(least, greatest) when high > low -> max 1e-6 (min 1.0 ((min high greatest - max low least) / (high - low)))
                        | _ -> 1.0
                    | _ -> 1.0
                let keys =
                    match chance with
                    | Some values -> values
                    | None -> max 1.0 (min leftTable rightTable * share)
                let smaller, larger = if leftTable < rightTable then leftRows, rightRows else rightRows, leftRows
                max 1.0 (larger * (if share < 1.0 then min smaller keys else smaller) / keys), max leftTable rightTable
            | _ -> max 1.0 (leftRows * rightRows / max 1.0 (min leftTable rightTable)), max leftTable rightTable
        // Each left row at most once; the right ones that are no match beside them.
        | LogicalPlan.JoinAsOf(left, right, spec) ->
            let leftRows, leftTable = recurse left
            match spec.How with
            | AsofKind.Right
            | AsofKind.Full ->
                let rightRows, rightTable = recurse right
                leftRows + rightRows, leftTable + rightTable
            | AsofKind.Semi
            | AsofKind.Anti -> max 1.0 (leftRows * 0.5), leftTable
            | _ -> leftRows, leftTable
        | LogicalPlan.Union(left, right, _) ->
            let leftRows, leftTable = recurse left
            let rightRows, rightTable = recurse right
            leftRows + rightRows, leftTable + rightTable
        | other ->
            match LogicalPlanOps.getInputs other with
            | [] -> defaultSourceRows, defaultSourceRows
            | input :: _ -> recurse input

    /// Whether a filter between the joins may move to another join: it reads only its row, and cannot fail the query
    /// (placed lower, it would see rows the joins above it remove).
    let private isRowLocal (expr: ScalarExpr) =
        not (
            ScalarExprOps.containsAggregation expr
            || ScalarExprOps.containsWindow expr
            || ScalarExprOps.containsSubquery expr
            || ScalarExprOps.dependsOnOtherRows expr
            || ScalarExprOps.raises expr
        )

    /// A column of a relation, as written in flattened expressions.
    let private columnToken (relation: int) (column: string) = $"{relation}:{column}"

    let private tokenRelation (token: string) = int (token.Substring(0, token.IndexOf ':'))
    let private tokenColumn (token: string) = token.Substring(token.IndexOf ':' + 1)

    let private relationsOf (expr: ScalarExpr) =
        ScalarExprOps.collectColumns expr |> Set.map tokenRelation

    type private Edge =
        {
            A: int
            B: int
            KeyA: ScalarExpr
            KeyB: ScalarExpr
        }

    /// Columns known equal, by class: joined to one another through any number of joins.
    type private EqualColumns() =
        let parents = Dictionary<string, string>()

        member this.ClassOf(column: string) : string =
            match parents.TryGetValue column with
            | true, parent when parent <> column ->
                let root = this.ClassOf parent
                parents.[column] <- root
                root
            | _ -> column

        /// Makes two columns equal; false when they were already.
        member this.Join(a: string, b: string) : bool =
            let classA, classB = this.ClassOf a, this.ClassOf b
            parents.[classA] <- classB
            classA <> classB

    /// The row count of a source slot, read from its statistics once.
    let sourceEstimates (sources: SourceBinding array) : SourceEstimates =
        let knownRows = Dictionary<int, float>()
        let knownColumns = Dictionary<struct (int * string), ColumnStatistics option>()
        let table slot =
            if slot < 0 || slot >= sources.Length then
                None
            else
                match sources.[slot] with
                | SourceBinding.Table table -> Some table
                | SourceBinding.InMemory _ -> None
        {
            Rows =
                fun slot ->
                    match knownRows.TryGetValue slot with
                    | true, rows -> rows
                    | _ ->
                        let rows =
                            match table slot with
                            | Some source -> QueryStatistics.RowCount source |> Option.map float |> Option.defaultValue defaultSourceRows
                            | None ->
                                if slot >= 0 && slot < sources.Length then
                                    match sources.[slot] with
                                    | SourceBinding.InMemory(rows, _) -> float rows.Length
                                    | SourceBinding.Table _ -> defaultSourceRows
                                else
                                    defaultSourceRows
                        knownRows.[slot] <- rows
                        rows
            Observed =
                fun plan ->
                    if QueryStatistics.HasFeedback then
                        CardinalityFeedback.tryKey sources plan
                        |> Option.bind QueryStatistics.Observed
                        |> Option.map (fun observed -> observed.Rows)
                    else
                        None
            KeyRange =
                fun slot column ->
                    table slot
                    |> Option.bind (fun source -> QueryStatistics.ColumnRange(source, column))
                    |> Option.bind (fun (low, high) ->
                        match literalNumber low, literalNumber high with
                        | Some lowest, Some highest -> Some(lowest, highest)
                        | _ -> None)
            Column =
                fun slot column ->
                    let key = struct (slot, column)
                    match knownColumns.TryGetValue key with
                    | true, statistics -> statistics
                    | _ ->
                        let statistics = table slot |> Option.bind (fun source -> QueryStatistics.Column(source, column))
                        knownColumns.[key] <- statistics
                        statistics
            Known = noneKnown ()
            ByChance = HashSet<LogicalPlan>(HashIdentity.Reference)
        }

    /// Finds the joins of a finished plan whose keys are only some of those that one of their sides is joined to another table by, in a join above them: `returns ⋈ catalog` by customer and
    /// item, beneath `.. ⋈ sales` by customer, item and ticket. Which rows those are is for chance to say, where the other join's name one row each. To be asked before any estimate.
    let findByChance (sources: SourceEstimates) (plan: LogicalPlan) : unit =
        let names (on: ScalarExpr list) = on |> List.choose columnOf |> Set.ofList
        let shared = HashSet<int>()
        let rec find (above: Set<string> list) (plan: LogicalPlan) =
            match plan with
            | LogicalPlan.Join(left, right, leftOn, rightOn, JoinKind.Inner, _, _, _, _) ->
                let own = [ names leftOn; names rightOn ]
                if leftOn.Length > 1 && own |> List.exists (fun keys -> keys.Count = leftOn.Length && above |> List.exists (Set.isProperSubset keys)) then
                    sources.ByChance.Add plan |> ignore
                let above = own @ above
                find above left
                find above right
            | LogicalPlan.Filter(input, _) -> find above input
            | LogicalPlan.Project(input, projections) when projections |> List.forall (function (name, ScalarExpr.Column column) -> name = column | _ -> false) -> find above input
            // (Once, however many read it: shared plans in shared plans would be walked twice as often a level.)
            | LogicalPlan.Shared(id, input) -> if shared.Add id then find [] input
            | other -> LogicalPlanOps.getInputs other |> List.iter (find [])
        find [] plan

    /// Whether every table beneath `plan` says how many rows it has: else a guess is among what they are estimated by.
    let knowsRows (sources: SourceBinding array) : LogicalPlan -> bool =
        LogicalPlanOps.sharedOnce (fun knowsRows plan ->
            match plan with
            | LogicalPlan.Scan(LogicalPlanSource.Slot slot, _) when slot >= 0 && slot < sources.Length ->
                match sources.[slot] with
                | SourceBinding.Table table -> (QueryStatistics.RowCount table).IsSome
                | SourceBinding.InMemory _ -> true
            | LogicalPlan.Scan _ -> false
            | plan -> LogicalPlanOps.getInputs plan |> List.forall knowsRows)

    /// The estimates of `sourceEstimates` without column statistics, so that the fixed selectivities decide.
    let tableEstimates (sources: SourceBinding array) : SourceEstimates =
        { sourceEstimates sources with Column = (fun _ _ -> None); KeyRange = (fun _ _ -> None); Observed = (fun _ -> None) }

    let apply (sources: SourceBinding array) (unorderedJoins: HashSet<LogicalPlan>) (plan: LogicalPlan) : LogicalPlan =
        let estimates = sourceEstimates sources

        let isFlattenableJoin (node: LogicalPlan) =
            match node with
            // GroupOrderRelaxation cleared the order of the joins nothing observes.
            // A key that may fail the query stays where it is, on the rows the joins beneath leave.
            | LogicalPlan.Join(_, _, leftOn, rightOn, JoinKind.Inner, _, _, false, joinOrdered) ->
                not joinOrdered && unorderedJoins.Contains node && not (List.exists ScalarExprOps.raises (leftOn @ rightOn))
            | _ -> false

        let isPlainColumn (expr: ScalarExpr) =
            match expr with
            | ScalarExpr.Column _ -> true
            | _ -> false

        /// Whether the node, under its filters and plain projections, is a flattenable join.
        let rec reachesJoin (node: LogicalPlan) =
            match node with
            | LogicalPlan.Filter(input, predicate) when isRowLocal predicate -> reachesJoin input
            | LogicalPlan.Project(input, projections) when projections |> List.forall (snd >> isPlainColumn) -> reachesJoin input
            | other -> isFlattenableJoin other

        let known = SharedOnce<LogicalPlan>()
        let rec go (node: LogicalPlan) : LogicalPlan =
            known.Of(node, fun node ->
                if isFlattenableJoin node then
                    match tryReorder node with
                    | Some reordered -> reordered
                    | None -> LogicalPlanOps.mapInputs go node
                else
                    LogicalPlanOps.mapInputs go node)

        /// The joins `tryReorder` looks at together, left as they are, over their relations.
        and asWritten (node: LogicalPlan) : LogicalPlan =
            match node with
            | LogicalPlan.Join _ when isFlattenableJoin node -> LogicalPlanOps.mapInputs asWritten node
            | LogicalPlan.Filter _
            | LogicalPlan.Project _ when reachesJoin node -> LogicalPlanOps.mapInputs asWritten node
            | relation -> go relation

        and tryReorder (root: LogicalPlan) : LogicalPlan option =
            let relations = ResizeArray<LogicalPlan>()
            let edges = ResizeArray<Edge>()
            let residuals = ResizeArray<ScalarExpr>()

            /// The columns the node outputs, as (name, token).
            let rec flatten (node: LogicalPlan) : (string * string) list =
                // (A scope's names are gone through once, not for each of its expressions.)
                let qualifier (scope: (string * string) list) : ScalarExpr -> ScalarExpr =
                    let names = Dictionary<string, string>()
                    for name, token in scope do
                        names.[name] <- token
                    ScalarExprOps.substitute (fun column ->
                        match names.TryGetValue column with
                        | true, token -> Some(ScalarExpr.Column token)
                        | _ -> raise NotFlattenable)

                match node with
                | LogicalPlan.Join(left, right, leftOn, rightOn, _, suffix, coalesce, _, joinOrdered) when isFlattenableJoin node ->
                    let leftScope = flatten left
                    let rightScope = flatten right
                    let ofLeft, ofRight = qualifier leftScope, qualifier rightScope
                    for leftKey, rightKey in List.zip leftOn rightOn do
                        let a, b = ofLeft leftKey, ofRight rightKey
                        match Set.toList (relationsOf a), Set.toList (relationsOf b) with
                        | [ ra ], [ rb ] -> edges.Add { A = ra; B = rb; KeyA = a; KeyB = b }
                        | _ -> raise NotFlattenable

                    let dropped = SchemaInference.coalescedRightKeys JoinKind.Inner coalesce leftOn rightOn

                    let leftNames = leftScope |> List.map fst |> Set.ofList
                    let rightSuffix = defaultArg suffix LinqConstants.DefaultRightSuffix
                    leftScope
                    @ (rightScope
                       |> List.filter (fun (name, _) -> not (dropped.Contains name))
                       |> List.map (fun (name, token) ->
                           (if leftNames.Contains name then name + rightSuffix else name), token))

                | LogicalPlan.Filter(input, predicate) when isRowLocal predicate && reachesJoin input ->
                    let scope = flatten input
                    residuals.Add(qualifier scope predicate)
                    scope

                | LogicalPlan.Project(input, projections) when
                    projections |> List.forall (snd >> isPlainColumn) && reachesJoin input
                    ->
                    let scope = flatten input |> Map.ofList
                    projections
                    |> List.map (fun (name, expr) ->
                        match expr with
                        | ScalarExpr.Column source when scope.ContainsKey source -> name, scope.[source]
                        | _ -> raise NotFlattenable)

                | leaf ->
                    let index = relations.Count
                    relations.Add leaf
                    (SchemaInference.inferPlanSchema leaf).ColumnNames
                    |> List.map (fun column -> column, columnToken index column)

            try
                let outputScope = flatten root
                let n = relations.Count
                if n < 3 then
                    None
                else
                    let schemas = relations |> Seq.map SchemaInference.inferPlanSchema |> Array.ofSeq
                    let typeOf (token: string) = SchemaInference.inferScalarType schemas.[tokenRelation token] (ScalarExpr.Column(tokenColumn token))

                    /// Whether a test of the two for equality is one of their values: columns of one known type.
                    let sameType (a: string) (b: string) =
                        match typeOf a with
                        | LogicalType.Unknown -> false
                        | known -> known = typeOf b

                    let equal = EqualColumns()
                    let columns = List<string>()
                    for e in edges do
                        match e.KeyA, e.KeyB with
                        | ScalarExpr.Column a, ScalarExpr.Column b when sameType a b ->
                            for column in [ a; b ] do
                                if not (columns.Contains column) then columns.Add column
                            equal.Join(a, b) |> ignore
                        | _ -> ()

                    /// The edges between columns the written ones make equal, for the pairs of relations they do not join.
                    let implied =
                        let written = edges |> Seq.map (fun e -> struct (e.KeyA, e.KeyB)) |> HashSet
                        [ for i in 0 .. columns.Count - 1 do
                              for k in i + 1 .. columns.Count - 1 do
                                  let a, b = columns.[i], columns.[k]
                                  let keyA, keyB = ScalarExpr.Column a, ScalarExpr.Column b
                                  if tokenRelation a <> tokenRelation b
                                     && equal.ClassOf a = equal.ClassOf b
                                     && not (written.Contains(struct (keyA, keyB)) || written.Contains(struct (keyB, keyA))) then
                                      yield { A = tokenRelation a; B = tokenRelation b; KeyA = keyA; KeyB = keyB } ]
                    // The written ones first: a join takes an implied edge only for what they leave out.
                    let writtenEdges = edges.Count
                    let edges = [| yield! edges; yield! implied |]

                    let measures = relations |> Seq.map (estimate estimates) |> Array.ofSeq
                    let rows i = fst measures.[i]
                    let tableRows i = snd measures.[i]

                    let knownRanges = Dictionary<struct (int * ScalarExpr), (float * float) option>()

                    /// A key as its relation has it.
                    let ofRelation (key: ScalarExpr) = ScalarExprOps.substitute (tokenColumn >> ScalarExpr.Column >> Some) key

                    /// The range of a join key, where its values are those of a table's column.
                    let keyRange (relation: int) (key: ScalarExpr) =
                        let cacheKey = struct (relation, key)
                        match knownRanges.TryGetValue cacheKey with
                        | true, range -> range
                        | _ ->
                            let range = keyBounds estimates relations.[relation] (ofRelation key)
                            knownRanges.[cacheKey] <- range
                            range

                    /// The rows of relation `x` whose key can match relation `y`: a dimension can span far more values
                    /// than the fact table uses (200 years of dates for 5 years of sales).
                    let matchingDomain (x: int) (keyX: ScalarExpr) (y: int) (keyY: ScalarExpr) =
                        match keyRange x keyX, keyRange y keyY with
                        | Some(lowX, highX), Some(lowY, highY) when highX > lowX ->
                            tableRows x * max 1e-6 (min 1.0 ((min highX highY - max lowX lowY) / (highX - lowX)))
                        | _ -> tableRows x

                    /// The most values a key of whole numbers or dates can have in relation `x`, those of its range, when both
                    /// sides' ranges are known: with one alone, only that side's rows would count as spread over it.
                    let keyValues (x: int) (key: ScalarExpr) (y: int) (keyY: ScalarExpr) =
                        match SchemaInference.inferScalarType schemas.[x] (ofRelation key) with
                        | _ when (keyRange y keyY).IsNone -> infinity
                        | LogicalType.Arrow(:? Int8Type | :? Int16Type | :? Int32Type | :? Int64Type | :? UInt8Type | :? UInt16Type | :? UInt32Type | :? UInt64Type | :? Date32Type) ->
                            keyRange x key |> Option.map (fun (low, high) -> high - low + 1.0) |> Option.defaultValue infinity
                        | _ -> infinity

                    let edgeDomain (e: Edge) =
                        let keysOfA = min (matchingDomain e.A e.KeyA e.B e.KeyB) (keyValues e.A e.KeyA e.B e.KeyB)
                        let keysOfB = min (matchingDomain e.B e.KeyB e.A e.KeyA) (keyValues e.B e.KeyB e.A e.KeyA)
                        let isList (x: int) (key: ScalarExpr) (y: int) (keyY: ScalarExpr) =
                            let values = keyValues x key y keyY
                            not (Double.IsInfinity values) && tableRows x < listedShare * values
                        let listA, listB = isList e.A e.KeyA e.B e.KeyB, isList e.B e.KeyB e.A e.KeyA
                        // Where both tables have few keys of a wide range, it is how the keys are made that is sparse.
                        let fewerIsList = if keysOfA <= keysOfB then listA && not listB else listB && not listA
                        max 1.0 (if fewerIsList then max keysOfA keysOfB else min keysOfA keysOfB)

                    /// The class of an edge's key, by number: equal columns are one key.
                    let keyClass =
                        let numbers = Dictionary<ScalarExpr, int>()
                        fun (e: Edge) ->
                            let key =
                                match e.KeyA with
                                | ScalarExpr.Column token when columns.Contains token -> ScalarExpr.Column(equal.ClassOf token)
                                | key -> key
                            match numbers.TryGetValue key with
                            | true, number -> number
                            | _ ->
                                numbers.[key] <- numbers.Count
                                numbers.Count - 1

                    /// For each relation its edges, as (the other relation, the rows of this one whose key can match, the
                    /// values the key can have, the key's class): what the search below reads over and over.
                    let ends =
                        let ends = Array.init n (fun _ -> ResizeArray<struct (int * float * float * int)>())
                        // The keys of a class are those of its smallest table, as far as anyone knows without ranges: two
                        // fact tables joined on their dimension's key have no more of them than it.
                        let smallest = Dictionary<int, float>()
                        for e in edges do
                            let key = keyClass e
                            let rows = min (tableRows e.A) (tableRows e.B)
                            smallest.[key] <-
                                match smallest.TryGetValue key with
                                | true, known -> min known rows
                                | _ -> rows
                        edges
                        |> Array.iteri (fun number e ->
                            let key = keyClass e
                            let domain =
                                if number >= writtenEdges && ((keyRange e.A e.KeyA).IsNone || (keyRange e.B e.KeyB).IsNone) then
                                    max 1.0 (min (edgeDomain e) smallest.[key])
                                else
                                    edgeDomain e
                            ends.[e.A].Add(struct (e.B, matchingDomain e.A e.KeyA e.B e.KeyB, domain, key))
                            ends.[e.B].Add(struct (e.A, matchingDomain e.B e.KeyB e.A e.KeyA, domain, key)))
                        ends

                    /// The same edges by the relation at their other end: (a relation joined to this one, and what `ends` has of it).
                    let reached =
                        let reached = Array.init n (fun _ -> ResizeArray<struct (int * float * float * int)>())
                        ends |> Array.iteri (fun i own -> for struct (other, rows, domain, key) in own do reached.[other].Add(struct (i, rows, domain, key)))
                        reached

                    /// The keys (by class) two relations are joined by.
                    let keysOfPair =
                        let keys = Array2D.init n n (fun _ _ -> HashSet<int>())
                        ends |> Array.iteri (fun i own -> for struct (other, _, _, key) in own do keys.[i, other].Add key |> ignore)
                        keys
                    let keysBetween = Array2D.init n n (fun i other -> keysOfPair.[i, other].Count)

                    /// Whether the keys two relations are joined by are only some of those one of them is joined to a third by. A return names its sale by customer, item and
                    /// ticket: that one is there. A sale by catalog of the same item to the same customer is there by chance.
                    let isPartOfMore =
                        let more (a: int) (b: int) = keysBetween.[a, b] > 1 && Seq.exists (fun c -> keysBetween.[a, c] > keysBetween.[a, b] && keysOfPair.[a, b].IsSubsetOf keysOfPair.[a, c]) [ 0 .. n - 1 ]
                        Array2D.init n n (fun a b -> more a b || more b a)

                    /// The greedy order from one starting relation with its cost, the sum of its intermediate
                    /// results and of the sides built; None when some relation cannot be reached.
                    let greedyFrom (start: int) =
                        let joined = HashSet<int>([ start ])
                        // What is known of each relation's edges to the joined ones, kept as they are joined: read anew for every relation at every step it would be the work of n^4.
                        // The rows of it whose key can match; of each key the fewest values (one key counts once, however many equal columns it meets); and of the joined ones that it
                        // has all of these keys with, the fewest rows such a pair has at most.
                        let matching = Array.create n infinity
                        let domains = Array.init n (fun _ -> Dictionary<int, float>())
                        let holders = Array.create n infinity
                        // How many keys it had with the joined ones when one that it has them all with was found to share them by chance alone.
                        let byChance = Array.zeroCreate<int> n
                        let meet (relation: int) =
                            for struct (other, rows, values, key) in reached.[relation] do
                                matching.[other] <- min matching.[other] rows
                                let known = domains.[other]
                                match known.TryGetValue key with
                                | true, least -> known.[key] <- min least values
                                | _ ->
                                    known.[key] <- values
                                    holders.[other] <- infinity // of one key fewer
                            for other in 0 .. n - 1 do
                                if keysBetween.[other, relation] > 0 && keysBetween.[other, relation] = domains.[other].Count then
                                    if isPartOfMore.[other, relation] then
                                        byChance.[other] <- domains.[other].Count
                                    else
                                        holders.[other] <- min holders.[other] (max (tableRows other) (tableRows relation))
                        meet start
                        /// The estimated rows of joining `current` rows with relation `i` through its edges to the joined ones, of which it has some.
                        let joinedRows (current: float) (i: int) =
                            let mutable most = 0.0
                            let mutable all = 1.0
                            for values in domains.[i].Values do
                                most <- max most values
                                all <- all * values
                            // Several have as many values together as the larger of two tables holds rows, at most, and as any
                            // one at least.
                            let mostKeys = if domains.[i].Count = 1 then infinity elif Double.IsInfinity holders.[i] then tableRows i else holders.[i]
                            let denominator =
                                if byChance.[i] = domains.[i].Count && Double.IsInfinity holders.[i] then keysByChance domains.[i].Values else max most (min mostKeys all)
                            // Only the rows whose key can match take part: an unfiltered wide dimension does not fan out.
                            max 1.0 (current * min (rows i) matching.[i] / max 1.0 denominator)
                        let order = ResizeArray [ start ]
                        let mutable current = rows start
                        let mutable cost = 0.0
                        let mutable connected = true
                        while connected && joined.Count < n do
                            // The one with the fewest rows then, of those the one with the fewest itself, of those the first.
                            let mutable next = -1
                            let mutable fewest = infinity
                            for i in 0 .. n - 1 do
                                if domains.[i].Count > 0 && not (joined.Contains i) then
                                    let result = joinedRows current i
                                    if next < 0 || result < fewest || result = fewest && rows i < rows next then
                                        next <- i
                                        fewest <- result
                            if next < 0 then
                                connected <- false
                            else
                                order.Add next
                                joined.Add next |> ignore
                                meet next
                                // (The side with fewer rows is built.)
                                cost <- cost + fewest + min current (rows next)
                                current <- fewest
                        if connected then Some(cost, start, List.ofSeq order) else None

                    let best = [ 0 .. n - 1 ] |> List.choose greedyFrom

                    // The larger relation of the first pair goes on the left.
                    let chosen =
                        match best with
                        | [] -> None
                        | _ ->
                            match List.min best with
                            | _, _, a :: b :: rest when rows b > rows a -> Some(b :: a :: rest)
                            | _, _, order -> Some order

                    match chosen with
                    | None -> None
                    // It is written in that order: so are the joins within it, which are not searched again one by one.
                    | Some order when order = [ 0 .. n - 1 ] -> Some(asWritten root)
                    | Some order ->
                        // A column name used by several relations gets a name of its own, per relation.
                        let usage =
                            relations
                            |> Seq.collect (fun r -> (SchemaInference.inferPlanSchema r).ColumnNames)
                            |> Seq.countBy id
                            |> Map.ofSeq
                        let columnName (relation: int) (column: string) =
                            if usage.[column] > 1 then $"__jr{relation}_{column}" else column
                        let finalName (token: string) = columnName (tokenRelation token) (tokenColumn token)
                        let finalize (expr: ScalarExpr) =
                            ScalarExprOps.substitute (fun token -> Some(ScalarExpr.Column(finalName token))) expr

                        let relationPlan (i: int) =
                            let body = go relations.[i]
                            let renames =
                                (SchemaInference.inferPlanSchema relations.[i]).ColumnNames
                                |> List.filter (fun column -> columnName i column <> column)
                            if renames.IsEmpty then
                                body
                            else
                                LogicalPlan.Rename(body, renames, renames |> List.map (columnName i))

                        let pending = List<ScalarExpr>(residuals)
                        let placed = HashSet<int>()
                        let applyResiduals (input: LogicalPlan) =
                            let ready = pending |> Seq.filter (fun p -> (relationsOf p) |> Set.forall placed.Contains) |> List.ofSeq
                            for p in ready do
                                pending.Remove p |> ignore
                            ready |> List.fold (fun acc p -> LogicalPlan.Filter(acc, finalize p)) input

                        // What the joins so far make equal: a key of a next join that says no more than they do is left out.
                        let established = EqualColumns()
                        placed.Add order.Head |> ignore
                        let mutable built = applyResiduals (relationPlan order.Head)
                        for next in order.Tail do
                            let addsEquality (e: Edge) =
                                match e.KeyA, e.KeyB with
                                | ScalarExpr.Column a, ScalarExpr.Column b when sameType a b -> established.Join(a, b)
                                | _ -> true
                            let leftKeys, rightKeys =
                                edges
                                |> List.ofArray
                                |> List.choose (fun e ->
                                    if e.A = next && placed.Contains e.B && addsEquality e then Some(finalize e.KeyB, finalize e.KeyA)
                                    elif e.B = next && placed.Contains e.A && addsEquality e then Some(finalize e.KeyA, finalize e.KeyB)
                                    else None)
                                |> List.unzip
                            built <-
                                LogicalPlan.Join(built, relationPlan next, leftKeys, rightKeys, JoinKind.Inner, None, JoinKeyCoalescing.KeepBoth, false, false)
                            placed.Add next |> ignore
                            built <- applyResiduals built

                        Some(LogicalPlan.Project(built, outputScope |> List.map (fun (name, token) -> name, ScalarExpr.Column(finalName token))))
            with NotFlattenable ->
                None

        go plan
