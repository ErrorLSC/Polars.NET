namespace Kaminari.Samidare.IR.Passes

open Kaminari.Samidare.IR

/// Turns a left join into an inner join when an inner join above it rejects the rows it would add.
///
/// `(f LEFT JOIN r ON ...) JOIN d ON r.a = d.a` drops every row of `f` without a match in `r`: its `r.a` is null, and a
/// null key does not match. The left join then keeps only matched rows, in the same order, which an inner join also
/// does. Being an inner join, it can be reordered, so that `d` filters `r` before `f` is probed.
///
/// Inner joins and filters between the two (of each row alone, none that can fail) keep the left join's columns, and the
/// rows the outer inner join rejects:
/// `((f LEFT JOIN r ON ..) JOIN t ON f.b = t.b) JOIN d ON r.a = d.a` makes the left join inner too.
module internal OuterJoinSimplification =

    let private columnsOf (plan: LogicalPlan) = Set.ofList (SchemaInference.inferPlanSchema plan).ColumnNames

    /// The plan with the left join beneath it that adds `column` made inner, looking down the left inputs of inner joins
    /// and through filters, which keep the left join's columns under their names; None when no left join adds it.
    let rec private tightened (column: string) (plan: LogicalPlan) : LogicalPlan option =
        match plan with
        | LogicalPlan.Join(left, right, leftOn, rightOn, JoinKind.Left, suffix, coalesce, false, ordered) when
            not ((columnsOf left).Contains column) && (columnsOf plan).Contains column
            ->
            Some(LogicalPlan.Join(left, right, leftOn, rightOn, JoinKind.Inner, suffix, coalesce, false, ordered))
        | LogicalPlan.Join(left, right, leftOn, rightOn, JoinKind.Inner, suffix, coalesce, nullsEqual, ordered) when
            (columnsOf left).Contains column && not (List.exists ScalarExprOps.raises (leftOn @ rightOn))
            ->
            tightened column left
            |> Option.map (fun left -> LogicalPlan.Join(left, right, leftOn, rightOn, JoinKind.Inner, suffix, coalesce, nullsEqual, ordered))
        // The rows the left join no longer adds are rows a filter reads: only a predicate of each row alone, that cannot
        // fail, reads the others as before.
        | LogicalPlan.Filter(input, predicate) when not (ScalarExprOps.dependsOnOtherRows predicate || ScalarExprOps.raises predicate) ->
            tightened column input |> Option.map (fun input -> LogicalPlan.Filter(input, predicate))
        | _ -> None

    let private rewrite (rewrite: LogicalPlan -> LogicalPlan) (node: LogicalPlan) : LogicalPlan =
        match LogicalPlanOps.mapInputs rewrite node with
        | LogicalPlan.Join(left, right, leftOn, rightOn, JoinKind.Inner, suffix, coalesce, false, joinOrdered) as join ->
            // A null key matches nothing (nulls not equal): each key column that a left join beneath adds rejects its
            // unmatched rows.
            let tightenedLeft =
                leftOn
                |> List.fold
                    (fun input key ->
                        match key with
                        | ScalarExpr.Column name -> tightened name input |> Option.defaultValue input
                        | _ -> input)
                    left
            if obj.ReferenceEquals(tightenedLeft, left) then
                join
            else
                LogicalPlan.Join(tightenedLeft, right, leftOn, rightOn, JoinKind.Inner, suffix, coalesce, false, joinOrdered)
        | other -> other

    let private hasLeftJoin (hasLeftJoin: LogicalPlan -> bool) (plan: LogicalPlan) =
        match plan with
        | LogicalPlan.Join(_, _, _, _, JoinKind.Left, _, _, _, _) -> true
        | other -> LogicalPlanOps.getInputs other |> List.exists hasLeftJoin

    let apply (plan: LogicalPlan) : LogicalPlan = if LogicalPlanOps.sharedOnce hasLeftJoin plan then LogicalPlanOps.sharedOnce rewrite plan else plan
