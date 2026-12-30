namespace Kaminari.Samidare.Sql

open Apache.Arrow.Types
open Kaminari.Samidare.IR
open Kaminari.Sazanami.Data.Building

/// The Guids of rows of a .NET type, whose bytes lie as .NET keeps them, as SQL's UUIDs, and such UUIDs as Guids: those of a column, and those inside
/// its lists, records and dictionaries.
module internal SqlUuids =

    let private listOf (item: LogicalType) = LogicalType.ListOf item

    /// `e`, of type `t` and laid out as `node` is, with each Guid turned, and its type then; None where none is to be turned.
    let rec private turned (toUuids: bool) (node: RowNode) (t: LogicalType) (e: ScalarExpr) : struct (ScalarExpr * LogicalType) voption =
        let isNull = ScalarExpr.Unary(UnaryOp.IsNull, e)
        let unlessNull (made: ScalarExpr) (t: LogicalType) = struct (ScalarExpr.Conditional(isNull, ScalarExpr.Literal(LiteralValue.Null t), made), t)
        // The items of a list, each turned as the column of no name.
        let items (node: RowNode) (item: LogicalType) (list: ScalarExpr) =
            match turned toUuids node item (ScalarExpr.Column "") with
            | ValueSome(struct (each, item)) -> ValueSome(struct (ScalarExpr.Function(ScalarFunction.ListEval, [ list; each ], listOf item), item))
            | ValueNone -> ValueNone
        match SqlTypes.classify t, node.Type with
        | SqlTypeClass.Uuid, _ when node.IsGuid && not toUuids -> ValueSome(struct (ScalarExprOps.guidOfUuid e, LogicalTypes.Binary))
        | SqlTypeClass.Other, _ when node.IsGuid && toUuids && t.Equals LogicalTypes.Binary -> ValueSome(struct (ScalarExprOps.uuidOfGuid e, LogicalTypes.Uuid))
        | SqlTypeClass.List item, _ when node.Children.Length = 1 && not node.IsMap ->
            match items node.Children.[0] item e with
            | ValueSome(struct (list, item)) -> ValueSome(struct (list, listOf item))
            | ValueNone -> ValueNone
        // (By their names: a query may give the fields in another order.)
        | SqlTypeClass.Struct fields, (:? StructType as laid) when laid.Fields.Count = node.Children.Length ->
            let read =
                fields
                |> List.map (fun (name, t) ->
                    let field = ScalarExpr.Function(ScalarFunction.StructFieldByName, [ e; ScalarExpr.Literal(LiteralValue.String name) ], t)
                    match laid.GetFieldIndex name with
                    | -1 -> name, field, t, false
                    | place ->
                        match turned toUuids node.Children.[place] t field with
                        | ValueSome(struct (field, t)) -> name, field, t, true
                        | ValueNone -> name, field, t, false)
            if read |> List.exists (fun (_, _, _, isTurned) -> isTurned) then
                let t = SqlTypes.structOf (read |> List.map (fun (name, _, t, _) -> name, t))
                ValueSome(unlessNull (ScalarExpr.Function(ScalarFunction.AsStruct, read |> List.map (fun (name, field, _, _) -> ScalarExpr.Alias(field, name)), t)) t)
            else
                ValueNone
        // A map is made again of its keys and its values.
        | SqlTypeClass.Map(key, value), _ when node.IsMap ->
            let part (part: ScalarFunction) (node: RowNode) (t: LogicalType) =
                let list = ScalarExpr.Function(part, [ e ], listOf t)
                match items node t list with
                | ValueSome(struct (list, t)) -> list, t, true
                | ValueNone -> list, t, false
            let entry = node.Children.[0]
            let keys, key, turnsKeys = part ScalarFunction.MapKeys entry.Children.[0] key
            let values, value, turnsValues = part ScalarFunction.MapValues entry.Children.[1] value
            match SqlTypes.mapOf key value with
            | Some map when turnsKeys || turnsValues ->
                let entries =
                    ScalarExpr.Function(ScalarFunction.ListZip false, [ ScalarExpr.Alias(keys, "key"); ScalarExpr.Alias(values, "value") ], listOf (SqlTypes.structOf [ "key", key; "value", value ]))
                ValueSome(unlessNull (ScalarExpr.Function(ScalarFunction.MapOfEntries, [ entries; ScalarExprOps.unguarded ], map)) map)
            | _ -> ValueNone
        | _ -> ValueNone

    /// A column of rows laid out as `node` is, its Guids as UUIDs, and its type then; None where it has none.
    let ofGuids (node: RowNode) (t: LogicalType) (column: ScalarExpr) : struct (ScalarExpr * LogicalType) voption = turned true node t column

    /// A column of a query as rows laid out as `node` is have it: its UUIDs that are Guids there as those, and its type then; None where it has none.
    let toGuids (node: RowNode) (t: LogicalType) (column: ScalarExpr) : struct (ScalarExpr * LogicalType) voption = turned false node t column
