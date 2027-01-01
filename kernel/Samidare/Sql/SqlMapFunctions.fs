namespace Kaminari.Samidare.Sql

open System
open Kaminari.Samidare.IR

/// Functions of maps and structs, and how many items a map or a list has.
module internal SqlMapFunctions =
    open SqlBinding
    open SqlConversions
    open SqlNested
    open SqlScalarCalls

    /// Their names.
    let names =
        set [ "map"; "struct_extract"; "element_at"; "cardinality"; "array_length"; "len"; "map_contains_key"; "map_contains"; "map_keys"; "map_values"; "map_entries"
              "map_from_entries" ]

    /// A map made of entries with these keys, of which none may come twice: it fails the query, as no value of two is to be lost.
    let private eachKeyOnce (what: string) (keys: SqlValue) (made: ScalarExpr) (mapType: LogicalType) : ScalarExpr =
        let error = { Kind = QueryErrorKind.InvalidOperation; Message = $"{what} is given a key twice: a map has each key once" }
        let isRepeated = ScalarExpr.Binary(BinaryOp.NotEq, itemCount keys.Expr, itemCount (fn ScalarFunction.ListUnique [ keys.Expr ] keys.Type))
        let count = ScalarExpr.Conditional(isRepeated, lit (LiteralValue.Int64 0L), lit (LiteralValue.Int64 1L))
        fn (ScalarFunction.AssertCount { Min = 1L; Max = None; TooFew = error; TooMany = error }) [ count; made; ScalarExprOps.unguarded ] mapType

    /// The value of a call of one of them.
    let bind (f: SqlScalarCall) : SqlValue =
        let binder = f.Binder
        let span = f.Span
        let name = f.Name
        let call = f.Call
        let args = f.Args
        let arity = f.Arity
        match name with
        | "map" when args.Length = 2 && args |> List.forall (fun a -> match SqlTypes.classify a.Type with SqlTypeClass.List _ | SqlTypeClass.Null -> true | _ -> false) ->
            // Of two lists: an entry of each key and the value at its place; NULL where either list is.
            match args |> List.map (ofAnySize >> fun a -> a, SqlTypes.classify a.Type) with
            | [ keys, SqlTypeClass.List keyType; values, SqlTypeClass.List valueType ] ->
                match SqlTypes.mapOf keyType valueType with
                | Some mapType ->
                    let error = { Kind = QueryErrorKind.InvalidOperation; Message = "map(keys, values) takes as many values as keys: an entry is made of each pair" }
                    let alike = ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.NotEq, itemCount keys.Expr, itemCount values.Expr), lit (LiteralValue.Int64 0L), lit (LiteralValue.Int64 1L))
                    let anyNull = ScalarExpr.Binary(BinaryOp.Or, ScalarExpr.Unary(UnaryOp.IsNull, keys.Expr), ScalarExpr.Unary(UnaryOp.IsNull, values.Expr))
                    let entries = zipped true [ "key", keys.Expr, keyType; "value", values.Expr, valueType ]
                    let made = ScalarExpr.Function(ScalarFunction.MapOfEntries, [ ScalarExpr.Conditional(anyNull, lit (LiteralValue.Null entries.Type), entries.Expr); ScalarExprOps.unguarded ], mapType)
                    let made = eachKeyOnce "map(keys, values)" keys made mapType
                    value (fn (ScalarFunction.AssertCount { Min = 1L; Max = None; TooFew = error; TooMany = error }) [ alike; made; ScalarExprOps.unguarded ] mapType) mapType
                | None -> fail binder span $"A map of {SqlTypes.display keyType} keys and {SqlTypes.display valueType} values is not supported" None
            | _ -> nullOf LogicalTypes.Null
        | "map" ->
            if args.IsEmpty || args.Length % 2 <> 0 then fail binder span "map() takes keys and values in pairs: map(k1, v1, k2, v2, ...)" None
            let spanned = List.zip (call.Arguments |> List.map (fun a -> a.Span)) args
            mapValue binder span (spanned |> List.chunkBySize 2 |> List.map (fun pair -> pair.[0], pair.[1]))
        | "struct_extract" ->
            arity [ 2 ]
            match SqlTypes.classify args.[0].Type with
            | SqlTypeClass.Struct _
            | SqlTypeClass.Null -> mapLookup binder span args.[0] call.Arguments.[1].Span args.[1]
            | _ -> fail binder call.Arguments.[0].Span $"struct_extract() takes a struct, not {SqlTypes.display args.[0].Type}" None
        | "element_at" ->
            arity [ 2 ]
            mapLookup binder span args.[0] call.Arguments.[1].Span args.[1]
        | "cardinality"
        | "array_length"
        | "len" when name <> "cardinality" || (args.Length = 1 && (match SqlTypes.classify args.[0].Type with SqlTypeClass.List _ -> true | _ -> false)) ->
            // The number of a list's items, null ones too.
            arity [ 1 ]
            match SqlTypes.classify args.[0].Type with
            | SqlTypeClass.List _ -> value (ScalarExpr.Cast(fn ScalarFunction.ListLen [ args.[0].Expr ] LogicalTypes.UInt32, LogicalTypes.Int64, false)) LogicalTypes.Int64
            | SqlTypeClass.Null -> nullOf LogicalTypes.Int64
            | _ -> fail binder call.Arguments.[0].Span $"{name}() takes a list, not {SqlTypes.display args.[0].Type}" None
        | "map_contains_key"
        | "map_contains"
        | "cardinality"
        | "map_keys"
        | "map_values" ->
            let name = if name = "map_contains" then "map_contains_key" else name // DuckDB's name
            arity (if name = "map_contains_key" then [ 2 ] else [ 1 ])
            match SqlTypes.classify args.[0].Type with
            | SqlTypeClass.Map(keyType, valueType) ->
                let m = args.[0].Expr
                match name with
                | "map_contains_key" ->
                    let key = mapKey binder call.Arguments.[1].Span keyType args.[1]
                    value (ScalarExpr.Function(ScalarFunction.MapContainsKey, [ m; key.Expr ], LogicalTypes.Boolean)) LogicalTypes.Boolean
                | "cardinality" ->
                    value (ScalarExpr.Cast(ScalarExpr.Function(ScalarFunction.MapLen, [ m ], LogicalTypes.UInt32), LogicalTypes.Int64, false)) LogicalTypes.Int64
                | "map_keys" -> value (ScalarExpr.Function(ScalarFunction.MapKeys, [ m ], LogicalType.ListOf keyType)) (LogicalType.ListOf keyType)
                | _ -> value (ScalarExpr.Function(ScalarFunction.MapValues, [ m ], LogicalType.ListOf valueType)) (LogicalType.ListOf valueType)
            | SqlTypeClass.Null -> nullOf (if name = "map_contains_key" then LogicalTypes.Boolean elif name = "cardinality" then LogicalTypes.Int64 else LogicalTypes.Null)
            | _ -> fail binder call.Arguments.[0].Span $"{name}() takes a map, not {SqlTypes.display args.[0].Type}" None
        | "map_entries" ->
            // The entries of a map as structs of `key` and `value`, in their order.
            arity [ 1 ]
            match SqlTypes.classify args.[0].Type with
            | SqlTypeClass.Map(keyType, valueType) ->
                let part f t = ScalarExpr.Function(f, [ args.[0].Expr ], LogicalType.ListOf t)
                zipped false [ "key", part ScalarFunction.MapKeys keyType, keyType; "value", part ScalarFunction.MapValues valueType, valueType ]
            | SqlTypeClass.Null -> nullOf LogicalTypes.Null
            | _ -> fail binder call.Arguments.[0].Span $"map_entries() takes a map, not {SqlTypes.display args.[0].Type}" None
        | "map_from_entries" ->
            // A map of structs of a key and its value, whatever the names of the two; NULL for a NULL list.
            arity [ 1 ]
            let refuse () = fail binder call.Arguments.[0].Span $"map_from_entries() takes a list of structs of two fields, a key and its value, not {SqlTypes.display args.[0].Type}" (Some "Write map_from_entries([{'key': 1, 'value': 'a'}]).")
            match SqlTypes.classify args.[0].Type with
            | SqlTypeClass.List item ->
                match SqlTypes.classify item with
                | SqlTypeClass.Struct [ _, keyType; _, valueType ] when not (SqlTypes.isNull keyType || SqlTypes.isNull valueType) ->
                    match SqlTypes.mapOf keyType valueType with
                    | Some mapType ->
                        let keyName = match SqlTypes.classify item with SqlTypeClass.Struct((name, _) :: _) -> name | _ -> ""
                        let t = LogicalType.ListOf keyType
                        let keys = value (fn ScalarFunction.ListEval [ args.[0].Expr; fieldOf (ScalarExpr.Column "") (keyName, keyType) ] t) t
                        value (eachKeyOnce "map_from_entries()" keys (fn ScalarFunction.MapOfEntries [ args.[0].Expr; ScalarExprOps.unguarded ] mapType) mapType) mapType
                    | None -> refuse ()
                | _ -> refuse ()
            | SqlTypeClass.Null -> nullOf LogicalTypes.Null
            | _ -> refuse ()
        | _ -> f.NotHere()
