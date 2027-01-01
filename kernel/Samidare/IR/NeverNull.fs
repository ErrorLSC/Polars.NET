namespace Kaminari.Samidare.IR

open System.Collections.Generic
open Apache.Arrow.Types
open Kaminari.Samidare

/// Which columns of a plan hold no null in any row, whatever the sources hold: proven of the plan, by what its sources say of their columns
/// (`LogicalField.Nullable` of a Scan, which must be true where a source is not sure) and by the semantics of each node (SEMANTICS.md). What no rule
/// here knows may be null: a rule left out costs a rewrite, a wrong one gives wrong rows. The `Nullable` of an inferred schema says less than it seems
/// to (the right side of a left join keeps its own) and is not read. One of these for each walk: what is found of a node is kept.
[<Sealed>]
type internal NeverNull() =
    let known = Dictionary<LogicalPlan, Set<string>>(HashIdentity.Reference)
    let shared = SharedOnce<Set<string>>()

    static let isNumber (t: LogicalType) =
        match t with
        | LogicalType.Arrow(:? NumberType as t) -> not (t :? BooleanType)
        | LogicalType.Arrow(:? Decimal32Type | :? Decimal64Type | :? Decimal128Type | :? Decimal256Type) -> true
        | _ -> false

    /// Whether a value of `source` has one of `target`, whatever it is.
    static let fits (source: LogicalType) (target: LogicalType) = target <> LogicalType.Unknown && (source = target || FilterShapes.castKeepsValuesOf source target)

    /// Whether a cast of a value to `target` always gives one, be it rounded: to a floating type every number has the nearest.
    static let hasValue (source: LogicalType) (target: LogicalType) =
        fits source target || isNumber source && (match target with LogicalType.Arrow(:? FloatType | :? DoubleType) -> true | _ -> false)

    /// Whether numbers of two types meet in one that holds both: not of an unsigned type and a signed one, which there may be none for.
    static let meet (a: LogicalType) (b: LogicalType) =
        let isInteger (t: LogicalType) = match t with LogicalType.Arrow(:? IntegerType) -> true | _ -> false
        isNumber a && isNumber b && (not (isInteger a && isInteger b) || fits a b || fits b a)

    /// The columns that are not null in a row for which a conjunct of a filter is true: a comparison with a null is null.
    static let rec wanted (conjunct: ScalarExpr) : Set<string> =
        let rec read (e: ScalarExpr) =
            match e with
            | ScalarExpr.Column name -> Set.singleton name
            | ScalarExpr.Cast(inner, _, _) -> read inner
            | _ -> Set.empty
        match conjunct with
        | ScalarExpr.Unary(UnaryOp.IsNotNull, value)
        | ScalarExpr.Unary(UnaryOp.Not, ScalarExpr.Unary(UnaryOp.IsNull, value))
        | ScalarExpr.InList(value, _, false, false) -> read value
        | ScalarExpr.Binary((BinaryOp.Eq | BinaryOp.NotEq | BinaryOp.Lt | BinaryOp.LtEq | BinaryOp.Gt | BinaryOp.GtEq), left, right) -> Set.union (read left) (read right)
        | ScalarExpr.Coalesce [ inner; ScalarExpr.Literal(LiteralValue.Bool false) ] -> FilterShapes.conjuncts inner |> List.map wanted |> Set.unionMany
        | _ -> Set.empty

    /// The columns of the plan's rows that are never null.
    member this.Columns(plan: LogicalPlan) : Set<string> =
        match known.TryGetValue plan with
        | true, columns -> columns
        | _ ->
            let columns = shared.Of(plan, this.Find)
            known.[plan] <- columns
            columns

    /// Whether an expression over the rows of `input` is never null in a row of them. An aggregate in it (of a projection's, or a window's rows) has them all as its group.
    member this.Of(input: LogicalPlan, expr: ScalarExpr) : bool =
        let row = this.Columns input
        this.Holds(input, row, row, true, expr)

    /// The same of an aggregate expression of a group's rows, which is one value for the group: `anyRow`, whether every group has a row.
    member this.OfGroup(input: LogicalPlan, anyRow: bool, expr: ScalarExpr) : bool = this.Holds(input, this.Columns input, Set.empty, anyRow, expr)

    /// `columns` are those never null where the expression stands, `row` those of the rows its aggregates read.
    member private this.Holds(input: LogicalPlan, row: Set<string>, columns: Set<string>, anyRow: bool, expr: ScalarExpr) : bool =
        // One memory of types for all of the expression: asked at each level of a chain, each would be worked out once for all above it.
        let types = SchemaInference.inferScalarTypeKnown (ref null) (SchemaInference.inferPlanSchema input)
        let rec holds (expr: ScalarExpr) =
            match expr with
            | ScalarExpr.Column name -> columns.Contains name
            | ScalarExpr.Literal(LiteralValue.Null _) -> false
            | ScalarExpr.Literal _ -> true
            | ScalarExpr.Alias(inner, _) -> holds inner
            | ScalarExpr.Unary((UnaryOp.IsNull | UnaryOp.IsNotNull), _) -> true
            | ScalarExpr.Unary(UnaryOp.Not, inner) -> holds inner
            | ScalarExpr.Unary(UnaryOp.Negate, inner) -> holds inner && isNumber (typeOf inner)
            | ScalarExpr.Binary((BinaryOp.EqMissing | BinaryOp.NotEqMissing), _, _) -> true
            | ScalarExpr.Binary((BinaryOp.Eq | BinaryOp.NotEq | BinaryOp.Lt | BinaryOp.LtEq | BinaryOp.Gt | BinaryOp.GtEq | BinaryOp.And | BinaryOp.Or), left, right) ->
                holds left && holds right
            // (Not a division: of integers by 0 it is null. Nor dates, which leave the calendar.)
            | ScalarExpr.Binary((BinaryOp.Add | BinaryOp.Subtract | BinaryOp.Multiply), left, right) -> holds left && holds right && meet (typeOf left) (typeOf right)
            // A strict cast fails where it has no value; another gives null there.
            | ScalarExpr.Cast(inner, target, strict) -> holds inner && (strict || hasValue (typeOf inner) target)
            | ScalarExpr.Conditional(_, ifTrue, ifFalse) -> holds ifTrue && holds ifFalse && sameType [ ifTrue; ifFalse ] expr
            | ScalarExpr.Coalesce values -> List.exists holds values && sameType values expr
            | ScalarExpr.Function(ScalarFunction.Extremum(_, (ExtremumRule.DotNet | ExtremumRule.DotNetMagnitude)), values, _) -> List.forall holds values && sameType values expr
            | ScalarExpr.Function(ScalarFunction.Extremum(_, ExtremumRule.Sql), values, _) -> List.exists holds values && sameType values expr
            | ScalarExpr.InList(_, _, _, true) -> true
            | ScalarExpr.Subquery(_, _, (SubqueryKind.Exists | SubqueryKind.In(_, true))) -> true
            | ScalarExpr.Function((ScalarFunction.CheckedNarrow | ScalarFunction.CheckedCast | ScalarFunction.CheckedRescale), [ value; guard ], _) -> guard = ScalarExprOps.unguarded && holds value
            | ScalarExpr.Function(ScalarFunction.CheckedDivide _, [ dividend; divisor; guard ], _) -> guard = ScalarExprOps.unguarded && holds dividend && holds divisor
            | ScalarExpr.Function(ScalarFunction.AsStruct, _, _) -> true
            // Of no values the count and LINQ's sum are 0.
            | ScalarExpr.Aggregation((AggKind.Count | AggKind.Len | AggKind.Sum), _, _) -> true
            | ScalarExpr.Aggregation((AggKind.SumOrNull | AggKind.Mean | AggKind.Min | AggKind.Max | AggKind.MinNanLargest | AggKind.MaxNanLargest), Some value, _) ->
                anyRow && this.Holds(input, row, row, true, value)
            | _ -> false
        // (Branches of several types are cast to one, which need not hold every value of each.)
        and sameType (branches: ScalarExpr list) (whole: ScalarExpr) =
            let target = typeOf whole
            branches |> List.forall (function ScalarExpr.Literal(LiteralValue.Null _) -> true | branch -> fits (typeOf branch) target)
        and typeOf (e: ScalarExpr) = types e
        holds expr

    member private this.Find(plan: LogicalPlan) : Set<string> =
        match plan with
        | LogicalPlan.Scan(_, schema) -> schema.Fields |> List.filter (fun f -> not f.Nullable) |> List.map _.Name |> Set.ofList
        | LogicalPlan.Filter(input, predicate) -> FilterShapes.conjuncts predicate |> List.fold (fun columns conjunct -> Set.union columns (wanted conjunct)) (this.Columns input)
        | LogicalPlan.Sort(input, _)
        | LogicalPlan.Limit(input, _, _)
        | LogicalPlan.Distinct(input, _, _, _)
        | LogicalPlan.Reverse input
        | LogicalPlan.SkipLast(input, _)
        | LogicalPlan.Shared(_, input) -> this.Columns input
        // (One row, also of an input without any, where all of them aggregate.)
        | LogicalPlan.Project(input, projections) when projections |> List.exists (snd >> ScalarExprOps.aggregatesRows) -> this.Among(projections, fun e -> this.OfGroup(input, false, e))
        | LogicalPlan.Project(input, projections) -> this.Among(projections, fun e -> this.Of(input, e))
        | LogicalPlan.WithColumns(input, added) -> Set.union (Set.difference (this.Columns input) (added |> List.map fst |> Set.ofList)) (this.Among(added, fun e -> this.Of(input, e)))
        | LogicalPlan.Join(left, right, leftOn, rightOn, how, suffix, coalesce, nullsEqual, _) ->
            // The keys of rows that have a match hold a value.
            let matched (on: ScalarExpr list) = if nullsEqual then Set.empty else on |> List.choose (function ScalarExpr.Column name -> Some name | _ -> None) |> Set.ofList
            match how with
            | JoinKind.Left
            | JoinKind.Anti -> this.Columns left
            | JoinKind.Semi -> Set.union (this.Columns left) (matched leftOn)
            | JoinKind.Full -> Set.empty
            | JoinKind.Inner
            | JoinKind.Cross ->
                let names = Set.ofList (SchemaInference.inferPlanSchema left).ColumnNames
                let merged = SchemaInference.coalescedRightKeys how coalesce leftOn rightOn
                let ofRight =
                    Set.difference (Set.union (this.Columns right) (matched rightOn)) merged
                    |> Set.map (fun name -> if names.Contains name then name + defaultArg suffix LinqConstants.DefaultRightSuffix else name)
                Set.unionMany [ this.Columns left; matched leftOn; ofRight ]
        | LogicalPlan.JoinAsOf(left, _, { How = AsofKind.Inner | AsofKind.Left | AsofKind.Semi | AsofKind.Anti }) -> this.Columns left
        | LogicalPlan.Lateral(left, _, _, _, _) -> this.Columns left
        | LogicalPlan.GroupBy(input, keys, aggs, _, _) ->
            let ofKeys = keys |> List.choose (function ScalarExpr.Column name as key -> Some(name, key) | ScalarExpr.Alias(key, name) -> Some(name, key) | _ -> None)
            Set.union (this.Among(ofKeys, fun e -> this.Of(input, e))) (this.Among(aggs, fun e -> this.OfGroup(input, not keys.IsEmpty, e)))
        // Matched by name where the sides have the same names, else by position.
        | LogicalPlan.Union(left, right, _) ->
            let schema, fields, others = SchemaInference.inferPlanSchema plan, SchemaInference.inferPlanSchema left, SchemaInference.inferPlanSchema right
            let ofLeft, ofRight = this.Columns left, this.Columns right
            if fields.FieldCount <> others.FieldCount then
                Set.empty
            else
                let byName = Set.ofList fields.ColumnNames = Set.ofList others.ColumnNames
                List.zip3 schema.Fields fields.Fields others.Fields
                |> List.filter (fun (field, ofOne, other) ->
                    let other = if byName then (others.TryFindField ofOne.Name).Value else other
                    ofLeft.Contains ofOne.Name && ofRight.Contains other.Name && fits ofOne.DataType field.DataType && fits other.DataType field.DataType)
                |> List.map (fun (field, _, _) -> field.Name)
                |> Set.ofList
        | LogicalPlan.WithRowIndex(input, name, _) -> (this.Columns input).Add name
        | LogicalPlan.Rename(input, existing, names) ->
            let renamed = List.zip existing names |> Map.ofList
            this.Columns input |> Set.map (fun name -> renamed |> Map.tryFind name |> Option.defaultValue name)
        | LogicalPlan.Explode(input, columns, _, _) -> Set.difference (this.Columns input) (Set.ofList columns)
        | _ -> Set.empty

    member private _.Among(columns: (string * ScalarExpr) list, holds: ScalarExpr -> bool) : Set<string> = columns |> List.filter (snd >> holds) |> List.map fst |> Set.ofList
