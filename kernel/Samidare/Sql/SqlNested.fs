namespace Kaminari.Samidare.Sql

open System
open Kaminari.Samidare.IR

/// Values inside others: fields of structs, values of maps.
module internal SqlNested =
    open SqlBinding
    open SqlConversions
    open SqlTexts

    /// `(x).a`, `s['a']`: a field of a struct; NULL of a NULL struct.
    let fieldRead (binder: SqlBinder) (span: SqlSpan) (whole: SqlValue) (field: SqlIdentifier) : SqlValue =
        match SqlTypes.classify whole.Type with
        | SqlTypeClass.Struct fields ->
            match SqlNames.fieldsNamed field whole.Type with
            | [ name, t ] -> value (fieldOf whole.Expr (name, t)) t
            | [] ->
                let names = fields |> List.map fst
                let hint = SqlNames.suggest field.Text names |> Option.map (fun n -> $"Did you mean {n}?") |> Option.defaultValue (String.Join(", ", names) |> fun all -> $"Fields: {all}.")
                fail binder span $"The struct has no field {field.Text}" (Some hint)
            | several ->
                let names = String.Join(" or ", several |> List.map (fun (n, _) -> "\"" + n + "\""))
                fail binder span $"The field {field.Text} is ambiguous: it could be {names}" (Some "Quote the name: a quoted name matches exactly.")
        | SqlTypeClass.Null -> nullOf LogicalTypes.Null
        | _ when SqlTypes.isJson whole.Type ->
            jsonRead binder $".{field.Text}" JsonReading.Json span whole (Some(span, value (lit (LiteralValue.String(Kaminari.Sazanami.Json.JsonPath.OfName field.Text))) LogicalTypes.String))
        | _ -> fail binder span $"A field is read of a struct, and a value of type {SqlTypes.display whole.Type} has no {field.Text}" None

    /// A key converted to a map's key type, or a refusal.
    let mapKey (binder: SqlBinder) (span: SqlSpan) (keyType: LogicalType) (key: SqlValue) : SqlValue =
        match SqlTypes.common keyType key.Type with
        // An integer the key type does not hold is no key of the map: NULL, not another key.
        | Some t when t.Display <> keyType.Display && SqlTypes.isInteger keyType && SqlTypes.isInteger key.Type && (widenLiteral key.Expr keyType).IsNone ->
            value (ScalarExpr.Function(ScalarFunction.NarrowOrNull, [ key.Expr ], keyType)) keyType
        | Some _ -> convert binder span key keyType
        | None -> fail binder span $"The map's keys are {SqlTypes.display keyType}, not {SqlTypes.display key.Type}" None

    /// The value of a key in a map (null where the map lacks it): `m[k]`, `element_at(m, k)`.
    let mapLookup (binder: SqlBinder) (span: SqlSpan) (m: SqlValue) (keySpan: SqlSpan) (key: SqlValue) : SqlValue =
        match SqlTypes.classify m.Type with
        | SqlTypeClass.Map(keyType, valueType) -> value (SqlMaps.get m.Expr (mapKey binder keySpan keyType key).Expr valueType) valueType
        // A list's item by its number, from 1, or below 0 from the last one: a number that names no item (0, one past either end) gives NULL.
        | SqlTypeClass.List itemType ->
            let place = whole binder keySpan "A list's subscript" key
            let fromEnd () = ScalarExpr.Binary(BinaryOp.Add, itemCount m.Expr, place)
            let index =
                match place with
                | ScalarExpr.Literal(LiteralValue.Int64 n) when n < 0L -> fromEnd ()
                | ScalarExpr.Literal _ -> less place 1L
                | _ -> ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Lt, place, lit (LiteralValue.Int64 0L)), fromEnd (), less place 1L)
            value (ScalarExpr.Function(ScalarFunction.ListGet, [ m.Expr; index ], itemType)) itemType
        | SqlTypeClass.Struct _ ->
            match key.Expr with
            | ScalarExpr.Literal(LiteralValue.String name) -> fieldRead binder span m { Text = name; Quoted = true; Span = keySpan }
            // By its place, from 1.
            | ScalarExpr.Literal(LiteralValue.Int32 n) ->
                match SqlTypes.classify m.Type with
                | SqlTypeClass.Struct fields when n >= 1 && n <= fields.Length -> value (fieldOf m.Expr fields.[n - 1]) (snd fields.[n - 1])
                | SqlTypeClass.Struct fields -> fail binder keySpan $"The struct has {fields.Length} field(s), and none at place {n}" (Some "Places count from 1.")
                | _ -> nullOf LogicalTypes.Null
            | _ -> fail binder keySpan "A struct's field is read by its name or its place, written as a literal: s['a'], s[1]" None
        | SqlTypeClass.Null -> nullOf LogicalTypes.Null
        | _ -> fail binder span $"A subscript reads a map's value, a list's item or a text's character, element_at() the first two; {SqlTypes.display m.Type} is none of them" None

    /// A map of the entries (`MAP {k: v}`, `map(k, v, ...)`): keys of one type and values of one type, no NULL key, no
    /// literal key twice.
    let mapValue (binder: SqlBinder) (span: SqlSpan) (entries: ((SqlSpan * SqlValue) * (SqlSpan * SqlValue)) list) : SqlValue =
        let keys, values = List.unzip entries
        keys |> List.iter (fun (keySpan, k) -> if SqlTypes.isNull k.Type then fail binder keySpan "A map key cannot be NULL" None)
        let keyValues, keyType = unifyAll binder (List.map fst keys) "combine map keys of" (List.map snd keys)
        let valueValues, valueType = unifyAll binder (List.map fst values) "combine map values of" (List.map snd values)
        match SqlMaps.repeatedLiteralKey (keyValues |> List.map (fun k -> k.Expr)) with
        | Some repeated -> fail binder span $"The map repeats the key {SqlMaps.keyText repeated}" (Some "Each key may appear once.")
        | None -> ()
        match SqlTypes.mapOf keyType valueType with
        | Some mapType -> value (SqlMaps.construct (List.zip (keyValues |> List.map (fun k -> k.Expr)) (valueValues |> List.map (fun v -> v.Expr))) mapType) mapType
        | None -> fail binder span $"A map of {SqlTypes.display keyType} keys and {SqlTypes.display valueType} values is not supported" None
