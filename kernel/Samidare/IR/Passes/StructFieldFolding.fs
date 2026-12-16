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
/// computed twice.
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

    let rec private cheap (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.Column _
        | ScalarExpr.Literal _ -> true
        | ScalarExpr.Alias(inner, _)
        | ScalarExpr.Cast(inner, _, _) -> cheap inner
        | ScalarExpr.Function(ScalarFunction.AsStruct, _, _) -> true
        | ScalarExpr.Conditional(_, ifNull, ScalarExpr.Function(ScalarFunction.AsStruct, _, _)) -> isNullLiteral ifNull
        | _ -> false

    /// The expressions read over `input` in place of the projection's columns, folded; None when that is not wanted.
    let private inlined (input: LogicalPlan) (columns: (string * ScalarExpr) list) (expressions: ScalarExpr list) =
        let definitions = Map.ofList columns
        let rec columnReads (expr: ScalarExpr) =
            match expr with
            | ScalarExpr.Column name -> [ name ]
            | other -> ScalarExprOps.children other |> List.collect columnReads
        let reads = expressions |> List.collect columnReads |> List.countBy id |> Map.ofList
        let used = definitions |> Map.filter (fun name _ -> reads.ContainsKey name)
        let wanted =
            used |> Map.forall (fun name definition -> inlinable definition && (reads.[name] = 1 || cheap definition))
            && expressions |> List.exists readsField
        if not wanted then
            None
        else
            let schema = SchemaInference.inferPlanSchema input
            let folded = expressions |> List.map (ScalarExprOps.substitute definitions.TryFind >> fold schema)
            if folded |> List.exists builds then None else Some folded

    /// A grouping key that was a bare column keeps the column's name.
    let private named (key: ScalarExpr) (folded: ScalarExpr) =
        match key, folded with
        | ScalarExpr.Column name, ScalarExpr.Column same when name = same -> folded
        | ScalarExpr.Column name, _ -> ScalarExpr.Alias(folded, name)
        | _ -> folded

    let rec private rewrite (plan: LogicalPlan) : LogicalPlan =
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
            | None -> projected
        // A read pushed down through a projection (a filter's predicate) is folded where it now is.
        | LogicalPlan.Filter(input, _)
        | LogicalPlan.Project(input, _)
        | LogicalPlan.Sort(input, _) as other when LogicalPlanOps.expressionsOf other |> List.exists readsField ->
            LogicalPlanOps.mapExpressions (fold (SchemaInference.inferPlanSchema input)) other
        | other -> other

    let apply (plan: LogicalPlan) : LogicalPlan = rewrite plan
