namespace Kaminari.Samidare.IR.Passes

open System.Collections.Generic
open Kaminari.Samidare
open Kaminari.Samidare.IR

/// Takes out a Distinct of rows no two of which are equal: LINQ's Except and Intersect are written as the distinct rows of a join of distinct rows,
/// and a Distinct behind a GroupBy that selects its keys has nothing to do.
///
/// That no two rows are equal on some columns (nulls equal to nulls, as a Distinct has it) is followed from the leaves up:
/// - Distinct, and Union without its duplicates: on the columns they go by. GroupBy: on its keys. WithRowIndex: on the number.
/// - Filter, Limit, Sort, Shared, the left of a semi or anti join: what holds of the rows holds of some of them.
/// - Project, WithColumns, Rename: under the names the columns are carried by.
/// - Inner and left joins: what holds of the left's rows, where the right's are distinct on the join's keys: each left row is there once.
/// What a source's rows are is not known: a statistic of them is an estimate.
module internal RedundantDistincts =

    let private columnsOf (plan: LogicalPlan) = (SchemaInference.inferPlanSchema plan).ColumnNames

    let private keyName (key: ScalarExpr) =
        match key with
        | ScalarExpr.Column name
        | ScalarExpr.Alias(_, name) -> Some name
        | _ -> None

    /// Whether no two rows of `plan` are equal on all of `columns`; `known`: what was found of the shared subplans, which a chain of joins reaches by many ways.
    let rec private areDistinct (known: Dictionary<struct (int * Set<string>), bool>) (columns: Set<string>) (plan: LogicalPlan) : bool =
        Depth.check ()
        let areDistinctOn = areDistinct known
        // One row for each of the input: no expression chooses among them, or folds them.
        let isRowByRow (projections: (string * ScalarExpr) list) = projections |> List.forall (snd >> ScalarExprOps.dependsOnOtherRows >> not)
        match plan with
        | LogicalPlan.Distinct(input, subset, _, _) ->
            subset |> Option.defaultWith (fun () -> columnsOf input) |> List.forall columns.Contains || areDistinctOn columns input
        | LogicalPlan.Union(left, _, false) -> columnsOf left |> List.forall columns.Contains
        | LogicalPlan.GroupBy(_, keys, _, _, _) -> keys |> List.forall (fun key -> keyName key |> Option.exists columns.Contains)
        | LogicalPlan.WithRowIndex(input, name, _) -> columns.Contains name || areDistinctOn columns input
        | LogicalPlan.Filter(input, _)
        | LogicalPlan.Limit(input, _, _)
        | LogicalPlan.SkipLast(input, _)
        | LogicalPlan.Sort(input, _)
        | LogicalPlan.Reverse input
        | LogicalPlan.Join(input, _, _, _, (JoinKind.Semi | JoinKind.Anti), _, _, _, _) -> areDistinctOn columns input
        | LogicalPlan.Shared(id, input) ->
            let key = struct (id, columns)
            match known.TryGetValue key with
            | true, found -> found
            | _ ->
                let found = areDistinctOn columns input
                known.[key] <- found
                found
        | LogicalPlan.Project(input, projections) when isRowByRow projections ->
            let carried = projections |> List.choose (fun (name, e) -> match e with ScalarExpr.Column source when columns.Contains name -> Some source | _ -> None)
            areDistinctOn (Set.ofList carried) input
        | LogicalPlan.WithColumns(input, made) when isRowByRow made -> areDistinctOn (Set.difference columns (made |> List.map fst |> Set.ofList)) input
        | LogicalPlan.Rename(input, existing, renamed) ->
            let back = List.zip renamed existing |> Map.ofList
            areDistinctOn (columns |> Set.map (fun c -> back.TryFind c |> Option.defaultValue c)) input
        | LogicalPlan.Join(left, right, _, rightOn, (JoinKind.Inner | JoinKind.Left), _, _, _, _) when not rightOn.IsEmpty ->
            let keys = rightOn |> List.choose (function ScalarExpr.Column name -> Some name | _ -> None) |> Set.ofList
            areDistinctOn keys right && areDistinctOn (Set.intersect columns (columnsOf left |> Set.ofList)) left
        | _ -> false

    let apply (plan: LogicalPlan) : LogicalPlan =
        let known = Dictionary<struct (int * Set<string>), bool>()
        plan
        |> LogicalPlanOps.sharedOnce (fun rewrite node ->
            match LogicalPlanOps.mapInputs rewrite node with
            // (Whichever of equal rows is kept: there are none.)
            | LogicalPlan.Distinct(input, subset, _, _) when areDistinct known (subset |> Option.defaultWith (fun () -> columnsOf input) |> Set.ofList) input -> input
            | rewritten -> rewritten)
