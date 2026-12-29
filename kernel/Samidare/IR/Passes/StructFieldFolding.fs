namespace Kaminari.Samidare.IR.Passes

open Kaminari.Samidare.IR

/// Reads the members of an element packed into a row as the columns they were packed from.
///
/// A query that holds its joined elements in a record (`new Row(f, k, d)`) packs each element into a struct, and a step
/// after reads a member of it: `GROUP BY struct_field_by_name(K, "Name")` over `PROJECT K = as_struct(Id, Name, ..)`. The
/// grouping then reads a struct the projection builds for each row, and the passes that follow columns to their tables
/// (EagerAggregation, the join rules) see no column. This pass folds a member read of a packed element:
/// - `struct_field_by_name(as_struct(.., e AS f, ..), "f")` is `e`;
/// - of `CASE WHEN c THEN null ELSE s END` (an element that may be missing) it is `CASE WHEN c THEN null ELSE` the member of
///   `s` (MissingSideGuards then drops a guard the test makes redundant); of a null struct, a null of the member's type;
/// - `as_struct(..) IS NULL` is false, and `CASE WHEN c THEN null ELSE as_struct(..) END IS NULL` is `c` when `c` cannot be
///   null (a test of null columns).
/// A grouping or projection over a projection takes the projection's definitions in place of its columns when none of
/// them reads other rows, may fail or calls back, and when nothing then builds a struct (an element read whole keeps its
/// projection); a definition read more than once must be a column, a literal or a packed element, so that nothing is
/// computed twice. A projection that has other rows than its input (an aggregate among its definitions, read or not) stays.
module internal StructFieldFolding =

    let private fieldName (item: ScalarExpr) =
        match item with
        | ScalarExpr.Alias(_, name)
        | ScalarExpr.Column name -> Some name
        | _ -> None

    let private valueOf (item: ScalarExpr) =
        match item with
        | ScalarExpr.Alias(inner, _) -> inner
        | other -> other

    let rec private isNullLiteral (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.Literal(LiteralValue.Null _) -> true
        | ScalarExpr.Cast(inner, _, _) -> isNullLiteral inner
        | _ -> false

    /// A test whose value is never null: null tests and their combinations.
    let rec private neverNull (test: ScalarExpr) =
        match test with
        | ScalarExpr.Unary((UnaryOp.IsNull | UnaryOp.IsNotNull), _) -> true
        | ScalarExpr.Unary(UnaryOp.Not, inner) -> neverNull inner
        | ScalarExpr.Binary((BinaryOp.And | BinaryOp.Or), left, right) -> neverNull left && neverNull right
        | ScalarExpr.Literal(LiteralValue.Bool _) -> true
        | _ -> false

    let private isStruct (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.Function(ScalarFunction.AsStruct, _, _) -> true
        | _ -> false

    let rec private builds (expr: ScalarExpr) =
        isStruct expr || ScalarExprOps.children expr |> List.exists builds

    let rec private readsField (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.Function(ScalarFunction.StructFieldByName, _, _) -> true
        | other -> ScalarExprOps.children other |> List.exists readsField

    /// The expression, over rows of `schema`, with the member reads of packed elements folded.
    let fold (schema: LogicalSchema) (expr: ScalarExpr) : ScalarExpr =
        let rec go (expr: ScalarExpr) =
            match ScalarExprOps.mapChildren go expr with
            | ScalarExpr.Function(ScalarFunction.StructFieldByName, [ packed; ScalarExpr.Literal(LiteralValue.String name) ], _) as read ->
                member' read packed name
            | ScalarExpr.Unary(UnaryOp.IsNull, packed) as test -> isNull packed |> Option.defaultValue test
            | ScalarExpr.Unary(UnaryOp.IsNotNull, packed) as test ->
                match isNull packed with
                | Some(ScalarExpr.Literal(LiteralValue.Bool value)) -> ScalarExpr.Literal(LiteralValue.Bool(not value))
                | Some folded -> ScalarExpr.Unary(UnaryOp.Not, folded)
                | None -> test
            | other -> other
        and member' (read: ScalarExpr) (packed: ScalarExpr) (name: string) =
            match packed with
            | ScalarExpr.Function(ScalarFunction.AsStruct, items, _) ->
                match items |> List.filter (fun item -> fieldName item = Some name) with
                | [ item ] -> valueOf item
                | _ -> read
            | ScalarExpr.Conditional(test, ifNull, (ScalarExpr.Function(ScalarFunction.AsStruct, _, _) as inner)) when isNullLiteral ifNull ->
                match member' read inner name with
                | folded when obj.ReferenceEquals(folded, read) -> read
                | folded ->
                    let memberType =
                        match SchemaInference.inferScalarType schema read with
                        | LogicalType.Unknown -> SchemaInference.inferScalarType schema folded
                        | known -> known
                    ScalarExpr.Conditional(test, ScalarExpr.Literal(LiteralValue.Null memberType), folded)
            | ScalarExpr.Literal(LiteralValue.Null structType) ->
                let memberType =
                    match SchemaInference.inferScalarType schema read, structType with
                    | LogicalType.Unknown, LogicalType.Arrow(:? Apache.Arrow.Types.StructType as fields) ->
                        fields.Fields |> Seq.tryFind (fun f -> f.Name = name) |> Option.map (fun f -> LogicalType.Arrow f.DataType)
                    | LogicalType.Unknown, _ -> None
                    | known, _ -> Some known
                match memberType with
                | Some t -> ScalarExpr.Literal(LiteralValue.Null t)
                | None -> read
            | _ -> read
        // Whether a packed element is null: a struct built of its members is not, even when they are all null.
        and isNull (packed: ScalarExpr) =
            match packed with
            | ScalarExpr.Function(ScalarFunction.AsStruct, _, _) -> Some(ScalarExpr.Literal(LiteralValue.Bool false))
            | ScalarExpr.Conditional(condition, ifNull, ScalarExpr.Function(ScalarFunction.AsStruct, _, _)) when isNullLiteral ifNull && neverNull condition ->
                Some condition
            | _ -> None
        if readsField expr || builds expr then go expr else expr

    /// Whether a projection's definition may take the place of its column in the node above.
    let private inlinable (expr: ScalarExpr) =
        not (ScalarExprOps.dependsOnOtherRows expr || ScalarExprOps.raises expr || ScalarExprOps.containsSubquery expr)

    /// Whether a projection has other rows than its input for this definition, read or not: an aggregate gives one row (SQL's SELECT without
    /// FROM reads one that counts nothing). A window gives each row its value.
    let rec private setsRows (definition: ScalarExpr) =
        match definition with
        | ScalarExpr.Alias(inner, _)
        | ScalarExpr.Cast(inner, _, _) -> setsRows inner
        | ScalarExpr.Window _ -> false
        | _ -> ScalarExprOps.dependsOnOtherRows definition

    let rec private cheap (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.Column _
        | ScalarExpr.Literal _ -> true
        | ScalarExpr.Alias(inner, _)
        | ScalarExpr.Cast(inner, _, _) -> cheap inner
        | ScalarExpr.Function(ScalarFunction.AsStruct, _, _) -> true
        | ScalarExpr.Conditional(_, ifNull, ScalarExpr.Function(ScalarFunction.AsStruct, _, _)) -> isNullLiteral ifNull
        | _ -> false

    let rec private columnReads (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.Column name -> [ name ]
        | other -> ScalarExprOps.children other |> List.collect columnReads

    /// The expressions read over `input` in place of the projection's columns, folded; None when that is not wanted.
    let private inlined (input: LogicalPlan) (columns: (string * ScalarExpr) list) (expressions: ScalarExpr list) =
        let definitions = Map.ofList columns
        let reads = expressions |> List.collect columnReads |> List.countBy id |> Map.ofList
        let used = definitions |> Map.filter (fun name _ -> reads.ContainsKey name)
        let wanted =
            used |> Map.forall (fun name definition -> inlinable definition && (reads.[name] = 1 || cheap definition))
            && expressions |> List.exists readsField
            && not (columns |> List.exists (snd >> setsRows))
        if not wanted then
            None
        else
            let schema = SchemaInference.inferPlanSchema input
            let folded = expressions |> List.map (ScalarExprOps.substitute definitions.TryFind >> fold schema)
            if folded |> List.exists builds then None else Some folded

    let rec private trivial (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.Column _
        | ScalarExpr.Literal _ -> true
        | ScalarExpr.Alias(inner, _)
        | ScalarExpr.Cast(inner, _, _) -> trivial inner
        | _ -> false

    /// Two stacked projections as one, when no definition of the lower one is computed twice by the upper one.
    let private stacked (input: LogicalPlan) (inner: (string * ScalarExpr) list) (outer: (string * ScalarExpr) list) =
        let definitions = Map.ofList inner
        let reads = outer |> List.collect (snd >> columnReads) |> List.countBy id |> Map.ofList
        let mergeable =
            definitions
            |> Map.forall (fun name definition ->
                not (reads.ContainsKey name) || (inlinable definition && (reads.[name] = 1 || trivial definition)))
        if not mergeable || inner |> List.exists (snd >> setsRows) then
            None
        else
            let schema = SchemaInference.inferPlanSchema input
            Some(LogicalPlan.Project(input, outer |> List.map (fun (name, expr) -> name, expr |> ScalarExprOps.substitute definitions.TryFind |> fold schema)))

    let private columnsOf (plan: LogicalPlan) = (SchemaInference.inferPlanSchema plan).ColumnNames

    /// A join whose left input packs elements, with the packing projection above it: `(PROJECT F = as_struct(..) OF f) JOIN d
    /// ON F.k = d.k` is `PROJECT F = as_struct(..), d's columns OF (f JOIN d ON f.k = d.k)`. The join's key is then a column,
    /// and packing projections of joins in turn stack into one above them all. Each of the right input's columns keeps the
    /// name the join gave it (the join's suffix where the left input had the name); None when the names would clash.
    let private packedAbove (join: LogicalPlan) =
        match join with
        | LogicalPlan.Join(LogicalPlan.Project(input, columns), right, leftOn, rightOn, how, suffix, coalescing, nullsEqual, ordered) when
            (how = JoinKind.Inner || how = JoinKind.Left || how = JoinKind.Semi || how = JoinKind.Anti)
            && columns |> List.exists (snd >> builds)
            && columns |> List.forall (snd >> inlinable)
            ->
            let schema = SchemaInference.inferPlanSchema input
            let definitions = Map.ofList columns
            // A definition's name means nothing in a key, which takes none.
            let rec unaliased (expr: ScalarExpr) =
                match expr with
                | ScalarExpr.Alias(inner, _) -> unaliased inner
                | other -> ScalarExprOps.mapChildren unaliased other
            let keys = leftOn |> List.map (ScalarExprOps.substitute definitions.TryFind >> fold schema >> unaliased >> MissingSideGuards.ownGuards)
            // Only keys read from columns: the rules that follow joins match columns, and a computed key (a constant one,
            // a choice of values) is better left where it was written.
            let rec isColumn (key: ScalarExpr) =
                match key with
                | ScalarExpr.Column _ -> true
                | ScalarExpr.Cast(inner, _, _) -> isColumn inner
                | _ -> false
            // The right keys the join merges into the left's, by the keys as they were written: a computed one merges none, and
            // still none once it is a plain column.
            let dropped = SchemaInference.coalescedRightKeys how coalescing leftOn rightOn
            let coalescing = if dropped.IsEmpty then JoinKeyCoalescing.KeepBoth else coalescing
            let joined = LogicalPlan.Join(input, right, keys, rightOn, how, suffix, coalescing, nullsEqual, ordered)
            if not (List.forall isColumn keys) then
                None
            elif how = JoinKind.Semi || how = JoinKind.Anti then
                Some(LogicalPlan.Project(joined, columns))
            else
                let withSuffix (present: Set<string>) name =
                    if present.Contains name then name + defaultArg suffix Kaminari.Samidare.LinqConstants.DefaultRightSuffix else name
                let before = columns |> List.map fst |> Set.ofList
                let below = Set.ofList (columnsOf input)
                let rightColumns =
                    columnsOf right
                    |> List.filter (dropped.Contains >> not)
                    |> List.map (fun name -> withSuffix before name, withSuffix below name)
                let joinedColumns = columnsOf joined
                let outputs = (columns |> List.map fst) @ (rightColumns |> List.map fst)
                let distinct (names: string list) = (List.distinct names).Length = names.Length
                if distinct joinedColumns && distinct outputs && rightColumns |> List.forall (fun (_, now) -> List.contains now joinedColumns) then
                    Some(LogicalPlan.Project(joined, columns @ (rightColumns |> List.map (fun (old, now) -> old, ScalarExpr.Column now))))
                else
                    None
        | _ -> None

    /// A grouping key that was a bare column keeps the column's name.
    let private named (key: ScalarExpr) (folded: ScalarExpr) =
        match key, folded with
        | ScalarExpr.Column name, ScalarExpr.Column same when name = same -> folded
        | ScalarExpr.Column name, _ -> ScalarExpr.Alias(folded, name)
        | _ -> folded

    let private rewrite (rewrite: LogicalPlan -> LogicalPlan) (plan: LogicalPlan) : LogicalPlan =
        match LogicalPlanOps.mapInputs rewrite plan with
        | LogicalPlan.GroupBy(LogicalPlan.Project(input, columns), keys, aggs, None, maintainOrder) as grouped ->
            match inlined input columns (keys @ List.map snd aggs) with
            | Some folded ->
                let foldedKeys, foldedAggs = List.splitAt keys.Length folded
                LogicalPlan.GroupBy(input, List.map2 named keys foldedKeys, List.map2 (fun (name, _) expr -> name, expr) aggs foldedAggs, None, maintainOrder)
            | None -> grouped
        | LogicalPlan.Project(LogicalPlan.Project(input, inner), outer) as projected ->
            match inlined input inner (List.map snd outer) with
            | Some folded -> LogicalPlan.Project(input, List.map2 (fun (name, _) expr -> name, expr) outer folded)
            | None when inner |> List.exists (snd >> builds) -> stacked input inner outer |> Option.defaultValue projected
            | None -> projected
        | LogicalPlan.Join _ as join -> packedAbove join |> Option.defaultValue join
        // A read pushed down through a projection (a filter's predicate) is folded where it now is.
        | LogicalPlan.Filter(input, _)
        | LogicalPlan.Project(input, _)
        | LogicalPlan.Sort(input, _) as other when LogicalPlanOps.expressionsOf other |> List.exists readsField ->
            LogicalPlanOps.mapExpressions (fold (SchemaInference.inferPlanSchema input)) other
        | other -> other

    /// Whether any node packs an element or reads a member of one: most plans (SQL's) do neither, and pay one walk.
    let private packsOrReads (packsOrReads: LogicalPlan -> bool) (plan: LogicalPlan) =
        LogicalPlanOps.expressionsOf plan |> List.exists (fun expr -> builds expr || readsField expr)
        || LogicalPlanOps.getInputs plan |> List.exists packsOrReads

    let apply (plan: LogicalPlan) : LogicalPlan = if LogicalPlanOps.sharedOnce packsOrReads plan then LogicalPlanOps.sharedOnce rewrite plan else plan
