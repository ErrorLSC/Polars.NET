namespace Kaminari.Samidare.IR.Passes

open Apache.Arrow.Types
open Kaminari.Samidare.IR

/// Groupings and totals written with more keys, sums or passes over the values than they need.
///
/// - **Keys that others decide** (`reduceKeys`): `GROUP BY ip, ip - 1, ip - 2` and `GROUP BY 1, url` make the groups of `ip`
///   and of `url`: the other keys are worked out of a group's own, once a group. Not of a floating key, whose
///   equal values (0.0 and -0.0) need not give equal ones, nor where a key may fail the query.
/// - **Sums of a column and a number** (`shareSums`): `SUM(x), SUM(x + 1), SUM(x + 2)` are one sum and one count of `x`:
///   `SUM(x + c) = SUM(x) + c * COUNT(x)`. Only where `x + c` cannot leave its type for any value `x`'s column may hold (integers
///   wrap: SEMANTICS.md), sums are taken in Int64, and two sums or more share a column.
/// - **Distinct values counted by grouping** (`distinctsByGrouping`): `COUNT(DISTINCT u)` of all rows, or of groups by numbers, as the rows
///   of a grouping by the keys and `u`, whose groups any thread can make: `SELECT k, COUNT(*) FROM (SELECT k, u FROM t GROUP
///   BY k, u) GROUP BY k`. Counted by the aggregate itself the values of one group end in one table, by one thread. The other
///   aggregates are split over both groupings (`EagerAggregation.decompose`), or the plan stays.
/// - **Aggregates of the rows of one value each** (`spreadTests`, a PIVOT): `SUM(x) FILTER (WHERE m = 1), SUM(x) FILTER (WHERE m = 2), ...` test
///   every row as often as there are aggregates. By a grouping of the keys and `m` first each row finds its one group, and the tests are of those:
///   `SELECT k, ANY_VALUE(s) FILTER (WHERE m = 1), ... FROM (SELECT k, m, SUM(x) AS s FROM t GROUP BY k, m) GROUP BY k`.
module internal GroupingRewrites =

    let private col = ScalarExpr.Column

    let rec private stripAlias (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.Alias(inner, _) -> stripAlias inner
        | other -> other

    let private outputName (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.Column name
        | ScalarExpr.Alias(_, name) -> Some name
        | _ -> None

    let private named (name: string) (expr: ScalarExpr) = if expr = col name then expr else ScalarExpr.Alias(expr, name)

    // ---- keys -----------------------------------------------------------------------------------------------------------

    /// Made of columns and constants by operators alone: the same wherever and however often it is worked out.
    let rec private isPlain (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.Column _
        | ScalarExpr.Literal _ -> true
        | ScalarExpr.Cast _
        | ScalarExpr.Binary _
        | ScalarExpr.Unary _
        | ScalarExpr.Conditional _ -> ScalarExprOps.children expr |> List.forall isPlain
        | _ -> false

    /// Whether equal values of the type are the same value to every expression.
    let private isExact (fieldType: LogicalType) =
        match fieldType with
        | LogicalType.Arrow(:? BooleanType | :? IntegerType | :? Date32Type | :? TimestampType | :? StringType | :? StringViewType) -> true
        | _ -> false

    let private tryReduceKeys (input: LogicalPlan) (keys: ScalarExpr list) aggs (having: ScalarExpr option) maintainOrder =
        let names = keys |> List.map outputName
        if keys.Length < 2 || names |> List.exists Option.isNone then
            None
        else
            let schema = SchemaInference.inferPlanSchema input
            let keys = List.zip (names |> List.map Option.get) (keys |> List.map stripAlias)
            // The columns that are keys themselves, and the name each has behind the grouping.
            let own =
                keys
                |> List.choose (function
                    | name, ScalarExpr.Column column when isExact (SchemaInference.inferScalarType schema (col column)) -> Some(column, name)
                    | _ -> None)
                |> List.distinctBy fst
                |> Map.ofList
            let isDecided (name: string, key: ScalarExpr) =
                match key with
                | ScalarExpr.Literal _ -> true
                | ScalarExpr.Column column -> own.TryFind column |> Option.exists ((<>) name)
                | key -> isPlain key && not (ScalarExprOps.raises key) && ScalarExprOps.collectColumns key |> Set.forall own.ContainsKey
            let decided, kept = keys |> List.partition isDecided
            // (Without a key there is one group, of no rows too: a constant one stays where it is the only one.)
            if decided.IsEmpty || kept.IsEmpty then
                None
            else
                let grouped = LogicalPlan.GroupBy(input, kept |> List.map (fun (name, key) -> named name key), aggs, having, maintainOrder)
                let gone = decided |> List.map fst |> Set.ofList
                let ofGroup = ScalarExprOps.substitute (fun column -> own.TryFind column |> Option.map col)
                let columns = keys |> List.map (fun (name, key) -> name, (if gone.Contains name then ofGroup key else col name))
                Some(LogicalPlan.Project(grouped, columns @ (aggs |> List.map (fun (name, _) -> name, col name))))

    let reduceKeys (plan: LogicalPlan) : LogicalPlan =
        plan
        |> LogicalPlanOps.rewrite (function
            | LogicalPlan.GroupBy(input, keys, aggs, having, maintainOrder) -> tryReduceKeys input keys aggs having maintainOrder
            | _ -> None)

    // ---- sums ----------------------------------------------------------------------------------------------------------

    /// The least and the greatest value of an integer type.
    let private rangeOf (fieldType: LogicalType) : struct (System.Int128 * System.Int128) voption =
        let signed (bits: int) = ValueSome(struct (-(System.Int128.One <<< (bits - 1)), (System.Int128.One <<< (bits - 1)) - System.Int128.One))
        let unsigned (bits: int) = ValueSome(struct (System.Int128.Zero, (System.Int128.One <<< bits) - System.Int128.One))
        match fieldType with
        | LogicalType.Arrow(:? IntegerType as t) -> if t.IsSigned then signed t.BitWidth else unsigned t.BitWidth
        | _ -> ValueNone

    let private integerLiteral (value: LiteralValue) =
        match value with
        | LiteralValue.Int8 v -> Some(int64 v)
        | LiteralValue.Int16 v -> Some(int64 v)
        | LiteralValue.Int32 v -> Some(int64 v)
        | LiteralValue.Int64 v when abs v <= int64 System.Int32.MaxValue -> Some v
        | _ -> None

    let private isInt64 (fieldType: LogicalType) =
        match fieldType with
        | LogicalType.Arrow(:? Int64Type) -> true
        | _ -> false

    /// What a sum in Int64 adds up: a column and a number, where the two never leave the type they are added in.
    let private columnAndNumber (schema: LogicalSchema) (argument: ScalarExpr) : (string * int64) option =
        let typeOf = SchemaInference.inferScalarType schema
        let rec widened (expr: ScalarExpr) =
            match expr with
            | ScalarExpr.Cast(inner, target, _) when FilterShapes.castKeepsValuesOf (typeOf inner) target -> widened inner
            | other -> other
        if not (isInt64 (typeOf argument)) then
            None
        else
            let sum = widened argument
            let added (value: ScalarExpr) (number: int64) =
                match widened value with
                | ScalarExpr.Column name ->
                    match rangeOf (typeOf (col name)), rangeOf (typeOf sum) with
                    | ValueSome(struct (least, greatest)), ValueSome(struct (low, high)) when
                        least + System.Int128.op_Implicit number >= low && greatest + System.Int128.op_Implicit number <= high
                        ->
                        Some(name, number)
                    | _ -> None
                | _ -> None
            match sum with
            | ScalarExpr.Column _ -> added sum 0L
            | ScalarExpr.Binary(BinaryOp.Add, value, ScalarExpr.Literal number)
            | ScalarExpr.Binary(BinaryOp.Add, ScalarExpr.Literal number, value) -> integerLiteral number |> Option.bind (added value)
            | ScalarExpr.Binary(BinaryOp.Subtract, value, ScalarExpr.Literal number) -> integerLiteral number |> Option.bind (fun n -> added value -n)
            | _ -> None

    let private shareSumsOf (schema: LogicalSchema) (exprs: (string * ScalarExpr) list) =
        let summed = System.Collections.Generic.Dictionary<string, System.Collections.Generic.HashSet<int64>>()
        let rec look (expr: ScalarExpr) =
            match expr with
            | ScalarExpr.Aggregation((AggKind.Sum | AggKind.SumOrNull), Some argument, false) ->
                match columnAndNumber schema argument with
                | Some(column, number) ->
                    if not (summed.ContainsKey column) then summed.[column] <- System.Collections.Generic.HashSet()
                    summed.[column].Add number |> ignore
                | None -> ()
            | ScalarExpr.Window _ -> ()
            | other -> ScalarExprOps.children other |> List.iter look
        exprs |> List.iter (snd >> look)
        if summed.Values |> Seq.forall (fun numbers -> numbers.Count < 2) then
            None
        else
            let rec shared (expr: ScalarExpr) =
                match expr with
                | ScalarExpr.Aggregation((AggKind.Sum | AggKind.SumOrNull as kind), Some argument, false) ->
                    match columnAndNumber schema argument with
                    | Some(column, number) when summed.[column].Count > 1 ->
                        let wide value = ScalarExpr.Cast(value, LogicalTypes.Int64, true)
                        let sum = ScalarExpr.Aggregation(kind, Some(if isInt64 (SchemaInference.inferScalarType schema (col column)) then col column else wide (col column)), false)
                        if number = 0L then
                            sum
                        else
                            let count = wide (ScalarExpr.Aggregation(AggKind.Count, Some(col column), false))
                            ScalarExpr.Binary(BinaryOp.Add, sum, ScalarExpr.Binary(BinaryOp.Multiply, count, ScalarExpr.Literal(LiteralValue.Int64 number)))
                    | _ -> expr
                | ScalarExpr.Window _ -> expr
                | other -> ScalarExprOps.mapChildren shared other
            Some(exprs |> List.map (fun (name, expr) -> name, shared expr))

    let shareSums (plan: LogicalPlan) : LogicalPlan =
        plan
        |> LogicalPlanOps.rewrite (function
            | LogicalPlan.GroupBy(input, keys, aggs, having, maintainOrder) ->
                shareSumsOf (SchemaInference.inferPlanSchema input) aggs |> Option.map (fun aggs -> LogicalPlan.GroupBy(input, keys, aggs, having, maintainOrder))
            | LogicalPlan.Project(input, columns) when columns |> List.exists (snd >> ScalarExprOps.containsAggregation) ->
                shareSumsOf (SchemaInference.inferPlanSchema input) columns |> Option.map (fun columns -> LogicalPlan.Project(input, columns))
            | _ -> None)

    // ---- distinct values ------------------------------------------------------------------------------------------------

    /// The most groups by keys that are not of one width whose distinct values are counted by grouping: such keys are written once more for every
    /// value of a group, which costs more than sharing the groups' own values among the threads where the groups are many. (Of numbers it was the faster way for
    /// any number of groups, on one thread too.)
    let private mostGroups = 65536.0

    /// The one expression whose distinct values the aggregates count, where there is one alone.
    let private distinctArgument (exprs: ScalarExpr list) =
        let found = System.Collections.Generic.HashSet<ScalarExpr>()
        let rec look (expr: ScalarExpr) =
            match expr with
            | ScalarExpr.Aggregation(AggKind.Count, Some argument, true) -> found.Add argument |> ignore
            | other -> ScalarExprOps.children other |> List.iter look
        exprs |> List.iter look
        if found.Count <> 1 then None
        else
            let argument = Seq.head found
            if ScalarExprOps.dependsOnOtherRows argument || ScalarExprOps.raises argument || not (isPlain argument) then None else Some argument

    /// Both groupings: the keys by name over `keys` and the value, and the aggregates over what the first gives. (What groups are chosen by is made of
    /// aggregates of their rows too, so it is one of `aggs`.)
    let private split (input: LogicalPlan) (keys: (string * ScalarExpr) list) (aggs: (string * ScalarExpr) list) maintainOrder =
        distinctArgument (aggs |> List.map snd)
        |> Option.bind (fun argument ->
            let schema = SchemaInference.inferPlanSchema input
            let partials = ResizeArray()
            // (Null is one of the values, as it is one of the groups.)
            let counted (expr: ScalarExpr) =
                match expr with
                | ScalarExpr.Aggregation(AggKind.Count, Some _, true) ->
                    let rows = ScalarExpr.Aggregation(AggKind.Len, None, false)
                    let asked = SchemaInference.inferScalarType schema expr
                    Some(if SchemaInference.inferScalarType schema rows = asked then rows else ScalarExpr.Cast(rows, asked, true))
                | _ -> None
            try
                let finals =
                    aggs |> List.map (fun (name, expr) -> name, EagerAggregation.decomposeWith counted input (Set.ofList schema.ColumnNames) partials (System.Collections.Generic.HashSet()) (ref false) expr)
                let value = "__distinct"
                let names = (keys |> List.map fst) @ (partials |> Seq.map fst |> List.ofSeq)
                if names |> List.contains value then
                    None
                else
                    let pairs = LogicalPlan.GroupBy(input, (keys |> List.map (fun (name, key) -> named name key)) @ [ named value argument ], List.ofSeq partials, None, maintainOrder)
                    Some(pairs, finals)
            with EagerAggregation.NotDecomposable ->
                None)

    /// For a backend that groups by partitions (IBackendCapabilities.CountsDistinctByGrouping): COUNT(DISTINCT u) as the rows of a grouping.
    let distinctsByGrouping (sources: SourceBinding array) (plan: LogicalPlan) : LogicalPlan =
        let estimates = JoinReordering.sourceEstimates sources
        let areFew (input: LogicalPlan) (keys: ScalarExpr list) =
            let distincts = keys |> List.map (function ScalarExpr.Column name -> JoinReordering.distinctCount estimates input name | _ -> None)
            distincts |> List.forall Option.isSome && distincts |> List.fold (fun all d -> all * Option.get d) 1.0 <= mostGroups
        let areNumbers (input: LogicalPlan) (keys: ScalarExpr list) =
            let schema = SchemaInference.inferPlanSchema input
            keys |> List.forall (fun key -> match SchemaInference.inferScalarType schema key with LogicalType.Arrow(:? FixedWidthType) -> true | _ -> false)
        let pays (input: LogicalPlan) (keys: ScalarExpr list) = areNumbers input keys || areFew input keys
        plan
        |> LogicalPlanOps.rewrite (function
            | LogicalPlan.GroupBy(input, keys, aggs, having, maintainOrder) when
                (distinctArgument ((aggs |> List.map snd) @ Option.toList having)).IsSome && keys |> List.forall (outputName >> Option.isSome) && pays input (keys |> List.map stripAlias)
                ->
                let keys = keys |> List.map (fun key -> (outputName key).Value, stripAlias key)
                split input keys (aggs @ (having |> Option.map (fun chosen -> "", chosen) |> Option.toList)) maintainOrder
                |> Option.map (fun (pairs, finals) ->
                    let finals, chosen = List.splitAt aggs.Length finals
                    LogicalPlan.GroupBy(pairs, keys |> List.map (fst >> col), finals, chosen |> List.tryHead |> Option.map snd, maintainOrder))
            | LogicalPlan.Project(input, columns) when
                columns |> List.forall (snd >> ScalarExprOps.containsAggregation) && not (columns |> List.exists (snd >> ScalarExprOps.containsWindow))
                ->
                split input [] columns false |> Option.map (fun (pairs, finals) -> LogicalPlan.Project(pairs, finals))
            | _ -> None)

    // ---- aggregates of the rows of one value each ---------------------------------------------------------------------------

    /// The fewest values that pay for a grouping more: with 4 both ways took as long, over 5,000 groups and over 200,000.
    let private fewestTests = 4

    /// And those from which on it is taken to pay where nobody knows how many groups there are: fifty times faster over few groups, up to a few times
    /// slower over ones of some rows each.
    let private manyTests = 20

    /// The rows for each group of the first grouping at least: with fewer they are too many to be made and gone through again.
    let private rowsOfCell = 16.0

    /// `a = 1 AND b = 'x'`: what is compared, with the values.
    let rec private equalities (test: ScalarExpr) : (ScalarExpr * LiteralValue) list option =
        match test with
        | ScalarExpr.Binary(BinaryOp.And, left, right) -> Option.map2 (@) (equalities left) (equalities right)
        | ScalarExpr.Binary(BinaryOp.Eq, ScalarExpr.Literal _, ScalarExpr.Literal _)
        | ScalarExpr.Binary(BinaryOp.Eq, _, ScalarExpr.Literal(LiteralValue.Null _))
        | ScalarExpr.Binary(BinaryOp.Eq, ScalarExpr.Literal(LiteralValue.Null _), _) -> None
        | ScalarExpr.Binary(BinaryOp.Eq, on, ScalarExpr.Literal value)
        | ScalarExpr.Binary(BinaryOp.Eq, ScalarExpr.Literal value, on) -> Some [ on, value ]
        | _ -> None

    /// An aggregate of the rows of one value (of one of each of several expressions): the aggregate, its test, what it is of on those rows.
    let private (|OfOneValue|_|) (expr: ScalarExpr) =
        // (Those of no value are null where a group has no such row, but for a count and a sum, which are 0. Distinct values are counted with null as one
        // of them: the rows of other values are one more.)
        let isPassingOverNulls =
            function
            | AggKind.First | AggKind.Last | AggKind.List | AggKind.Len | AggKind.Regression _ -> false
            | _ -> true
        match expr with
        | ScalarExpr.Aggregation(kind, Some argument, false) when isPassingOverNulls kind ->
            match argument with
            | ScalarExpr.Conditional(test, value, ScalarExpr.Literal(LiteralValue.Null _)) -> Some(value, test)
            | ScalarExpr.Cast(ScalarExpr.Conditional(test, value, ScalarExpr.Literal(LiteralValue.Null _)), target, strict) -> Some(ScalarExpr.Cast(value, target, strict), test)
            | _ -> None
            |> Option.bind (fun (value, test) -> equalities test |> Option.map (fun tests -> struct (kind, value, test, tests)))
        | _ -> None

    /// The expressions the tests of the aggregates are of, each with its values, and how many tests there are; None where they are not all of the same.
    let private testsOf (exprs: ScalarExpr list) =
        let found = ResizeArray()
        let rec look (expr: ScalarExpr) =
            match expr with
            | OfOneValue(struct (_, value, test, tests)) -> found.Add(value, test, tests)
            | other -> ScalarExprOps.children other |> List.iter look
        exprs |> List.iter look
        if found.Count = 0 then None
        else
            let _, _, first = found.[0]
            let ons = first |> List.map fst |> List.distinct
            let isPlainValue (value: ScalarExpr) = isPlain value && not (ScalarExprOps.raises value || ScalarExprOps.dependsOnOtherRows value)
            if ons.Length <> first.Length || found |> Seq.exists (fun (value, _, tests) -> not (isPlainValue value) || tests.Length <> ons.Length || not (ons |> List.forall (fun on -> tests |> List.exists (fst >> (=) on)))) || not (ons |> List.forall isPlainValue) then
                None
            else
                let valuesOf on = found |> Seq.collect (fun (_, _, tests) -> tests |> Seq.filter (fst >> (=) on) |> Seq.map snd) |> Seq.distinct |> List.ofSeq
                Some(ons |> List.map (fun on -> on, valuesOf on), found |> Seq.map (fun (_, test, _) -> test) |> Seq.distinct |> Seq.length)

    /// `areFew`: whether an expression has not many more values than those listed, so that all of them may have groups.
    let private spread (areFew: ScalarExpr -> int -> bool) (input: LogicalPlan) (keys: (string * ScalarExpr) list) (aggs: (string * ScalarExpr) list) (ons: (ScalarExpr * LiteralValue list) list) maintainOrder =
        let schema = SchemaInference.inferPlanSchema input
        let typeOf = SchemaInference.inferScalarType schema
        if ons |> List.exists (fst >> typeOf >> function LogicalType.Arrow(:? Decimal128Type) -> false | t -> not (isExact t)) then
            None
        else
            let isListed = ons |> List.map (fun (on, values) -> ScalarExpr.InList(on, InListSource.Literals values, false, false)) |> List.reduce (fun a b -> ScalarExpr.Binary(BinaryOp.And, a, b))
            let whereListed (value: ScalarExpr) = ScalarExpr.Conditional(isListed, value, ScalarExpr.Literal(LiteralValue.Null(typeOf value)))
            // The rows of no value listed are one group more, whose aggregates nobody reads, of nulls; or groups of their own where that is not many.
            // (A total of decimals may have more digits than there are, which must not fail for a group nobody asked for.)
            let hasOwnGroups = ons |> List.forall (fun (on, values) -> areFew on values.Length)
            let onListed (value: ScalarExpr) = if hasOwnGroups then value else whereListed value
            let ofListed (kind: AggKind) (value: ScalarExpr) =
                match kind, typeOf value with
                | (AggKind.Sum | AggKind.SumOrNull), LogicalType.Arrow(:? Decimal128Type) -> whereListed value
                | _ -> onListed value
            let places = ons |> List.mapi (fun i (on, _) -> $"__on{i}", on)
            let partials = ResizeArray()
            let partialOf (aggregate: ScalarExpr) =
                match partials |> Seq.tryFind (fun (_, known) -> known = aggregate) with
                | Some(name, _) -> name
                | None ->
                    let name = $"__of{partials.Count}"
                    partials.Add(name, aggregate)
                    name
            let own (expr: ScalarExpr) =
                match expr with
                | OfOneValue(struct (kind, value, _, tests)) ->
                    let partial = col (partialOf (ScalarExpr.Aggregation(kind, Some(ofListed kind value), false)))
                    let asked = typeOf expr
                    let test =
                        tests
                        |> List.map (fun (on, value) -> ScalarExpr.Binary(BinaryOp.Eq, col (places |> List.find (snd >> (=) on) |> fst), ScalarExpr.Literal value))
                        |> List.reduce (fun a b -> ScalarExpr.Binary(BinaryOp.And, a, b))
                    let picked = ScalarExpr.Aggregation(AggKind.FirstNonNull, Some(ScalarExpr.Conditional(test, partial, ScalarExpr.Literal(LiteralValue.Null asked))), false)
                    match kind with
                    | AggKind.Count
                    | AggKind.Sum -> Some(ScalarExpr.Coalesce [ picked; ScalarExpr.Cast(ScalarExpr.Literal(LiteralValue.Int32 0), asked, true) ])
                    | _ -> Some picked
                | _ -> None
            try
                let others = ResizeArray()
                let finals = aggs |> List.map (fun (name, expr) -> name, EagerAggregation.decomposeWith own input (Set.ofList schema.ColumnNames) others (System.Collections.Generic.HashSet()) (ref false) expr)
                let first = List.ofSeq partials @ List.ofSeq others
                let names = (keys |> List.map fst) @ (places |> List.map fst) @ (first |> List.map fst)
                if names |> List.distinct |> List.length < names.Length then None
                else
                    let cells = LogicalPlan.GroupBy(input, (keys |> List.map (fun (name, key) -> named name key)) @ (places |> List.map (fun (name, on) -> named name (onListed on))), first, None, maintainOrder)
                    Some(cells, finals)
            with EagerAggregation.NotDecomposable ->
                None

    /// For a backend that groups by partitions, as `distinctsByGrouping`: aggregates of the rows of one value each by a grouping of the keys and that value.
    let spreadTests (sources: SourceBinding array) (plan: LogicalPlan) : LogicalPlan =
        let estimates = JoinReordering.sourceEstimates sources
        let distinctOf (input: LogicalPlan) (expr: ScalarExpr) =
            match expr with
            | ScalarExpr.Column name -> JoinReordering.distinctCount estimates input name
            | _ -> None
        let areFew (input: LogicalPlan) (on: ScalarExpr) (listed: int) = distinctOf input on |> Option.exists (fun count -> count <= 2.0 * float listed)
        let pays (input: LogicalPlan) (keys: ScalarExpr list) (tests: int) =
            tests >= fewestTests
            && (let distincts = keys |> List.map (distinctOf input)
                if distincts |> List.forall Option.isSome && JoinReordering.knowsRows sources input then
                    let cells = distincts |> List.fold (fun all d -> all * Option.get d) (float tests)
                    cells * rowsOfCell <= fst (JoinReordering.estimate estimates input)
                else tests >= manyTests)
        plan
        |> LogicalPlanOps.rewrite (function
            | LogicalPlan.GroupBy(input, keys, aggs, having, maintainOrder) when keys |> List.forall (outputName >> Option.isSome) ->
                let all = aggs @ (having |> Option.map (fun chosen -> "", chosen) |> Option.toList)
                match testsOf (all |> List.map snd) with
                | Some(ons, tests) when pays input (keys |> List.map stripAlias) tests ->
                    let keys = keys |> List.map (fun key -> (outputName key).Value, stripAlias key)
                    spread (areFew input) input keys all ons maintainOrder
                    |> Option.map (fun (cells, finals) ->
                        let finals, chosen = List.splitAt aggs.Length finals
                        LogicalPlan.GroupBy(cells, keys |> List.map (fst >> col), finals, chosen |> List.tryHead |> Option.map snd, maintainOrder))
                | _ -> None
            | LogicalPlan.Project(input, columns) when
                columns |> List.forall (snd >> ScalarExprOps.containsAggregation) && not (columns |> List.exists (snd >> ScalarExprOps.containsWindow))
                ->
                match testsOf (columns |> List.map snd) with
                | Some(ons, tests) when pays input [] tests -> spread (areFew input) input [] columns ons false |> Option.map (fun (cells, finals) -> LogicalPlan.Project(cells, finals))
                | _ -> None
            | _ -> None)
