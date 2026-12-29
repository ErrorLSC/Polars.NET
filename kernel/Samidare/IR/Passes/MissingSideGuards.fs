namespace Kaminari.Samidare.IR.Passes

open Kaminari.Samidare
open Kaminari.Samidare.IR

/// Removes the null checks a query writes for the side of a left join that may be missing.
///
/// A member of a missing element reads as null, so LINQ guards it: `k == null ? null : k.Cat` over a left join is
/// `CASE WHEN k_id IS NULL THEN null ELSE cat END`, and an element packed whole is tested by all its columns,
/// `CASE WHEN (id IS NULL AND cat IS NULL ..) THEN null ELSE ..`. Where the guarded value is a column, it is the column itself:
/// - `CASE WHEN .. AND c IS NULL AND .. THEN null ELSE c END` is `c`: where the test holds, `c` is null anyway.
/// - Over `l LEFT JOIN r ON .. = r.k` with nulls not equal, a row whose `r.k` is null matched no row of `r` (a match has a
///   key equal to a value), so every column `r` adds is null: `CASE WHEN .. AND r.k IS NULL AND .. THEN null ELSE r.c END`
///   is `r.c`.
///
/// A plain column is what the other passes recognize: a join key OuterJoinSimplification can make inner, a grouping key
/// EagerAggregation can trace to a dimension. The facts of a left join follow its columns up through filters, plain
/// renames, sorts, slices and other joins (under their suffixed names).
module internal MissingSideGuards =

    /// Columns that are null together: where one of the witnesses is null, every column of the set is.
    type private Together = { Witnesses: Set<string>; Columns: Set<string> }

    let private columnsOf (plan: LogicalPlan) = (SchemaInference.inferPlanSchema plan).ColumnNames

    let rec private conjuncts (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.Binary(BinaryOp.And, left, right) -> conjuncts left @ conjuncts right
        | other -> [ other ]

    let rec private isNullLiteral (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.Literal(LiteralValue.Null _) -> true
        | ScalarExpr.Cast(inner, _, _) -> isNullLiteral inner
        | _ -> false

    /// The expression with every guard of a column that its test makes redundant removed.
    let private simplify (together: Together list) (expr: ScalarExpr) : ScalarExpr =
        let nullWhenNull (column: string) (tested: string) =
            tested = column || together |> List.exists (fun t -> t.Columns.Contains column && t.Witnesses.Contains tested)
        let rec go (expr: ScalarExpr) =
            match expr with
            | ScalarExpr.Conditional(test, ifNull, (ScalarExpr.Column column as value)) when
                isNullLiteral ifNull
                && conjuncts test
                   |> List.exists (function
                       | ScalarExpr.Unary(UnaryOp.IsNull, ScalarExpr.Column tested) -> nullWhenNull column tested
                       | _ -> false)
                ->
                value
            | other -> ScalarExprOps.mapChildren go other
        go expr

    /// The expression with every guard of a column by its own null test removed (no facts of joins needed).
    let ownGuards (expr: ScalarExpr) : ScalarExpr = simplify [] expr

    /// The facts of `together` under the names a projection gives its plain columns.
    let private renamed (columns: (string * ScalarExpr) list) (together: Together list) =
        let namesOf source =
            columns
            |> List.choose (function
                | name, ScalarExpr.Column read when read = source -> Some name
                | _ -> None)
        together
        |> List.choose (fun t ->
            let witnesses = t.Witnesses |> Seq.collect namesOf |> Set.ofSeq
            let columns = t.Columns |> Seq.collect namesOf |> Set.ofSeq
            if witnesses.IsEmpty || columns.IsEmpty then None else Some { Witnesses = witnesses; Columns = columns })

    let private walk (walk: LogicalPlan -> LogicalPlan * Together list) (plan: LogicalPlan) : LogicalPlan * Together list =
        match plan with
        | LogicalPlan.Filter(input, predicate) ->
            let input, together = walk input
            LogicalPlan.Filter(input, simplify together predicate), together
        | LogicalPlan.Project(input, columns) ->
            let input, together = walk input
            let columns = columns |> List.map (fun (name, expr) -> name, simplify together expr)
            LogicalPlan.Project(input, columns), renamed columns together
        | LogicalPlan.WithColumns(input, columns) ->
            let input, together = walk input
            let columns = columns |> List.map (fun (name, expr) -> name, simplify together expr)
            // A column replaced by another value no longer holds the facts read under its name.
            let replaced = columns |> List.map fst |> Set.ofList
            let kept =
                together
                |> List.choose (fun t ->
                    let witnesses = Set.difference t.Witnesses replaced
                    let columns = Set.difference t.Columns replaced
                    if witnesses.IsEmpty || columns.IsEmpty then None else Some { Witnesses = witnesses; Columns = columns })
            LogicalPlan.WithColumns(input, columns), kept
        | LogicalPlan.Sort(input, orderings) ->
            let input, together = walk input
            LogicalPlan.Sort(input, orderings |> List.map (fun o -> { o with Expr = simplify together o.Expr })), together
        | LogicalPlan.Limit _
        | LogicalPlan.Distinct _
        | LogicalPlan.Reverse _
        | LogicalPlan.SkipLast _ ->
            let mutable facts = []
            let rewritten =
                plan
                |> LogicalPlanOps.mapInputs (fun input ->
                    let input, together = walk input
                    facts <- together
                    input)
            rewritten, facts
        | LogicalPlan.GroupBy(input, keys, aggs, having, maintainOrder) ->
            let input, together = walk input
            LogicalPlan.GroupBy(input, keys |> List.map (simplify together), aggs |> List.map (fun (name, expr) -> name, simplify together expr), having, maintainOrder), []
        | LogicalPlan.Join(left, right, leftOn, rightOn, how, suffix, coalescing, nullsEqual, ordered) ->
            let left, leftFacts = walk left
            let right, rightFacts = walk right
            let leftOn = leftOn |> List.map (simplify leftFacts)
            let rightOn = rightOn |> List.map (simplify rightFacts)
            let joined = LogicalPlan.Join(left, right, leftOn, rightOn, how, suffix, coalescing, nullsEqual, ordered)
            match how with
            | JoinKind.Semi
            | JoinKind.Anti -> joined, leftFacts
            // An inner join adds no fact of its own: with none from the right input, the left's pass through.
            | JoinKind.Inner when rightFacts.IsEmpty -> joined, leftFacts
            | JoinKind.Inner
            | JoinKind.Left ->
                let leftColumns = Set.ofList (columnsOf left)
                let added = Set.difference (Set.ofList (columnsOf joined)) leftColumns
                // A right column whose name the left input also has comes out with the join's suffix.
                let outputName name =
                    if leftColumns.Contains name then name + defaultArg suffix LinqConstants.DefaultRightSuffix else name
                let carried =
                    rightFacts
                    |> List.choose (fun t ->
                        let witnesses = t.Witnesses |> Set.map outputName |> Set.intersect added
                        let columns = t.Columns |> Set.map outputName |> Set.intersect added
                        if witnesses.IsEmpty || columns.IsEmpty then None else Some { Witnesses = witnesses; Columns = columns })
                let missing =
                    let keys =
                        rightOn
                        |> List.choose (function
                            | ScalarExpr.Column key -> Some(outputName key)
                            | _ -> None)
                        |> Set.ofList
                        |> Set.intersect added
                    // Coalesced keys would read the left key's value on an unmatched row.
                    if how = JoinKind.Left && not nullsEqual && coalescing <> JoinKeyCoalescing.Coalesce && not keys.IsEmpty then [ { Witnesses = keys; Columns = added } ] else []
                joined, leftFacts @ carried @ missing
            | _ -> joined, []
        | other -> LogicalPlanOps.mapInputs (walk >> fst) other, []

    let rec private isGuard (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.Conditional(_, ifNull, ScalarExpr.Column _) when isNullLiteral ifNull -> true
        | other -> ScalarExprOps.children other |> List.exists isGuard

    /// Whether any node guards a column: most plans do not, and pay one walk.
    let private guards (guards: LogicalPlan -> bool) (plan: LogicalPlan) =
        LogicalPlanOps.expressionsOf plan |> List.exists isGuard || LogicalPlanOps.getInputs plan |> List.exists guards

    let apply (plan: LogicalPlan) : LogicalPlan = if LogicalPlanOps.sharedOnce guards plan then LogicalPlanOps.sharedOnce walk plan |> fst else plan
