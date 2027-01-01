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
              "map_from_entries"; "map_concat"; "map_contains_entry"; "map_contains_value"; "map_extract"; "map_extract_value"; "struct_concat"; "struct_extract_at"; "struct_keys"
              "struct_update"; "struct_values"; "struct_contains"; "struct_has"; "struct_indexof"; "struct_position"; "remap_struct" ]

    /// A map made of entries with these keys, of which none may come twice: it fails the query, as no value of two is to be lost.
    let private eachKeyOnce (what: string) (keys: SqlValue) (made: ScalarExpr) (mapType: LogicalType) : ScalarExpr =
        let error = { Kind = QueryErrorKind.InvalidOperation; Message = $"{what} is given a key twice: a map has each key once" }
        let isRepeated = ScalarExpr.Binary(BinaryOp.NotEq, itemCount keys.Expr, itemCount (fn ScalarFunction.ListUnique [ keys.Expr ] keys.Type))
        let count = ScalarExpr.Conditional(isRepeated, lit (LiteralValue.Int64 0L), lit (LiteralValue.Int64 1L))
        fn (ScalarFunction.AssertCount { Min = 1L; Max = None; TooFew = error; TooMany = error }) [ count; made; ScalarExprOps.unguarded ] mapType

    /// What `body` makes of values it reads several times: each is written once, unless it is a column, a literal or a struct made here, whose fields are read without working it out.
    let private holding (values: SqlValue list) (body: SqlValue list -> SqlValue) : SqlValue =
        let isPlain (v: SqlValue) =
            match v.Expr with
            | ScalarExpr.Column _
            | ScalarExpr.Literal _
            | ScalarExpr.Function(ScalarFunction.AsStruct, _, _) -> true
            | _ -> false
        if values |> List.forall isPlain then body values
        else
            let fields = values |> List.mapi (fun i v -> $"v{i}", v)
            let held = structValue fields
            let made = body (fields |> List.map (fun (name, v) -> value (fieldOf (ScalarExpr.Column "") (name, v.Type)) v.Type))
            value (ScalarExpr.Cast(ScalarExprOps.once held.Expr made.Expr, made.Type, true)) made.Type

    /// A field of a struct: of one made here the value it is made of.
    let private fieldIn (whole: SqlValue) (i: int) (name: string, t: LogicalType) : SqlValue =
        match whole.Expr with
        | ScalarExpr.Function(ScalarFunction.AsStruct, items, _) -> value (match items.[i] with ScalarExpr.Alias(v, _) -> v | v -> v) t
        | _ -> value (fieldOf whole.Expr (name, t)) t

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
        | "map_concat" ->
            // The entries of all maps: of a key in several the last one's value, at the place of the first. A NULL map has none, and of NULL maps alone there is no map.
            if args.Length < 2 then fail binder span $"map_concat() takes two maps or more, not {args.Length}" None
            let maps = List.zip (call.Arguments |> List.map _.Span) args |> List.filter (fun (_, v) -> not (SqlTypes.isNull v.Type))
            for at, v in maps do
                match SqlTypes.classify v.Type with
                | SqlTypeClass.Map _ -> ()
                | _ -> fail binder at $"map_concat() takes maps, not {SqlTypes.display v.Type}" None
            match maps with
            | [] -> nullOf LogicalTypes.Null
            | [ _, one ] -> one
            | _ ->
                let maps, mapType = unifyAll binder (List.map fst maps) "put together" (List.map snd maps)
                match SqlTypes.classify mapType with
                | SqlTypeClass.Map(keyType, valueType) ->
                    let entries (m: SqlValue) =
                        let part f t = fn f [ m.Expr ] (LogicalType.ListOf t)
                        let zip = zipped false [ "key", part ScalarFunction.MapKeys keyType, keyType; "value", part ScalarFunction.MapValues valueType, valueType ]
                        value (ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, m.Expr), lit (LiteralValue.Null zip.Type), zip.Expr)) zip.Type
                    holding maps (fun maps ->
                        let all = maps |> List.map entries
                        let isNull = maps |> List.map (fun m -> ScalarExpr.Unary(UnaryOp.IsNull, m.Expr)) |> List.reduce (fun a b -> ScalarExpr.Binary(BinaryOp.And, a, b))
                        let t = all.Head.Type
                        let together = all |> List.map (fun v -> (orEmpty v).Expr) |> List.reduce (fun a b -> fn ScalarFunction.ListConcat [ a; b ] t)
                        value (fn ScalarFunction.MapOfEntries [ ScalarExpr.Conditional(isNull, lit (LiteralValue.Null t), together); ScalarExprOps.unguarded ] mapType) mapType)
                | _ -> f.NotHere()
        | "map_contains_entry"
        | "map_contains_value"
        | "map_extract"
        | "map_extract_value" ->
            arity [ (if name = "map_contains_entry" then 3 else 2) ]
            match SqlTypes.classify args.[0].Type with
            | SqlTypeClass.Null -> nullOf (if name.StartsWith "map_contains" then LogicalTypes.Boolean else LogicalTypes.Null)
            | SqlTypeClass.Map(keyType, valueType) ->
                let bin op a b = ScalarExpr.Binary(op, a, b)
                let no = lit (LiteralValue.Bool false)
                let ofMap (m: SqlValue) (made: SqlValue) = value (ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, m.Expr), lit (LiteralValue.Null made.Type), made.Expr)) made.Type
                /// Whether the map has the key: not a NULL.
                let has (m: SqlValue) (key: SqlValue) = ScalarExpr.Coalesce [ fn ScalarFunction.MapContainsKey [ m.Expr; key.Expr ] LogicalTypes.Boolean; no ]
                let valueArg (i: int) =
                    match SqlTypes.common valueType args.[i].Type with
                    | Some _ -> unify binder call.Arguments.[i].Span "compare" (value (ScalarExpr.Column "") valueType) args.[i]
                    | None -> fail binder call.Arguments.[i].Span $"The map's values are {SqlTypes.display valueType}, not {SqlTypes.display args.[i].Type}" None
                match name with
                | "map_contains_entry" ->
                    // (A NULL is the value of an entry whose value is NULL.)
                    let key = mapKey binder call.Arguments.[1].Span keyType args.[1]
                    let _, wanted, t = valueArg 2
                    holding [ args.[0]; key; wanted ] (function
                        | [ m; key; wanted ] ->
                            let found = convert binder span (value (SqlMaps.get m.Expr key.Expr valueType) valueType) t
                            ofMap m (value (bin BinaryOp.And (has m key) (bin BinaryOp.EqMissing found.Expr wanted.Expr)) LogicalTypes.Boolean)
                        | _ -> f.NotHere())
                | "map_contains_value" ->
                    let _, wanted, t = valueArg 1
                    let values = convert binder span (value (fn ScalarFunction.MapValues [ args.[0].Expr ] (LogicalType.ListOf valueType)) (LogicalType.ListOf valueType)) (LogicalType.ListOf t)
                    value (fn (ScalarFunction.ListContains false) [ values.Expr; wanted.Expr ] LogicalTypes.Boolean) LogicalTypes.Boolean
                | "map_extract_value" -> mapLookup binder span args.[0] call.Arguments.[1].Span args.[1]
                | _ ->
                    // A list of the one value, or without an item where the map lacks the key.
                    let key = mapKey binder call.Arguments.[1].Span keyType args.[1]
                    holding [ args.[0]; key ] (function
                        | [ m; key ] ->
                            let found = listValue [ SqlMaps.get m.Expr key.Expr valueType ] valueType
                            ofMap m (value (ScalarExpr.Conditional(has m key, found.Expr, lit (LiteralValue.EmptyList valueType))) found.Type)
                        | _ -> f.NotHere())
            | _ -> fail binder call.Arguments.[0].Span $"{name}() takes a map, not {SqlTypes.display args.[0].Type}" None
        | "struct_concat" ->
            // The fields of all of them, in their order; those of a NULL struct are NULL.
            if args.IsEmpty then fail binder span "struct_concat() takes structs: one at least" None
            let fieldsOf = args |> List.mapi (fun i v -> match SqlTypes.classify v.Type with SqlTypeClass.Struct fields -> fields | _ -> fail binder call.Arguments.[i].Span $"struct_concat() takes structs, not {SqlTypes.display v.Type}" None)
            fieldsOf
            |> List.mapi (fun i fields -> fields |> List.map (fun (field, _) -> i, field))
            |> List.concat
            |> List.groupBy (fun (_, field) -> field.ToUpperInvariant())
            |> List.tryFind (fun (_, alike) -> alike.Length > 1)
            |> Option.iter (fun (_, alike) ->
                let i, field = List.last alike
                fail binder call.Arguments.[i].Span $"Two of the structs have a field {field}" (Some "struct_update(s, name := value) gives a field another value."))
            holding args (fun args -> List.map2 (fun whole fields -> fields |> List.mapi (fun i (field, t) -> field, fieldIn whole i (field, t))) args fieldsOf |> List.concat |> structValue)
        | "struct_update" ->
            // A field of the name gets the value, and the name as it is written; the others come behind the struct's.
            match args, call.Arguments with
            | [ whole; { Expr = ScalarExpr.Function(ScalarFunction.AsStruct, _, _) } as given ], [ target; { Kind = SqlExprKind.StructLiteral names } ] ->
                match SqlTypes.classify whole.Type, SqlTypes.classify given.Type with
                | SqlTypeClass.Struct had, SqlTypeClass.Struct changes ->
                    let isNamed (field: string) (name: SqlIdentifier) = String.Equals(name.Text, field, StringComparison.OrdinalIgnoreCase)
                    holding [ whole; given ] (function
                        | [ whole; given ] ->
                            let changes = List.zip changes names |> List.mapi (fun i (change, (written, _)) -> written, (fst change, fieldIn given i change))
                            let kept = had |> List.mapi (fun i (field, t) -> changes |> List.tryFind (fst >> isNamed field) |> Option.map snd |> Option.defaultWith (fun () -> field, fieldIn whole i (field, t)))
                            let added = changes |> List.filter (fun (name, _) -> not (had |> List.exists (fun (field, _) -> isNamed field name))) |> List.map snd
                            structValue (kept @ added)
                        | _ -> f.NotHere())
                | _ -> fail binder target.Span $"struct_update() takes a struct, not {SqlTypes.display whole.Type}" None
            | _ -> fail binder span "struct_update() takes a struct and the fields to change" (Some "Write struct_update(s, name := value).")
        | "struct_extract_at" ->
            arity [ 2 ]
            match SqlTypes.classify args.[0].Type, args.[1].Expr with
            | SqlTypeClass.Null, _
            | SqlTypeClass.Struct _, ScalarExpr.Literal(LiteralValue.Null _) -> nullOf LogicalTypes.Null
            | SqlTypeClass.Struct _, ScalarExpr.Literal(LiteralValue.Int32 _) -> mapLookup binder span args.[0] call.Arguments.[1].Span args.[1]
            | SqlTypeClass.Struct _, _ -> fail binder call.Arguments.[1].Span "The place of a field is a whole number written as a literal, as the type of the value depends on it" None
            | _ -> fail binder call.Arguments.[0].Span $"struct_extract_at() takes a struct, not {SqlTypes.display args.[0].Type}" None
        | "struct_keys"
        | "struct_values" ->
            arity [ 1 ]
            let whole = args.[0]
            let unlessNull (made: SqlValue) = value (ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, whole.Expr), lit (LiteralValue.Null made.Type), made.Expr)) made.Type
            match SqlTypes.classify whole.Type with
            | SqlTypeClass.Null -> nullOf (if name = "struct_keys" then LogicalType.ListOf LogicalTypes.String else LogicalTypes.Null)
            | SqlTypeClass.Struct fields when name = "struct_keys" -> unlessNull (listValue (fields |> List.map (fst >> str)) LogicalTypes.String)
            | SqlTypeClass.Struct fields ->
                // DuckDB gives a struct without names. Values of one type are a list as well, which is read by the same numbers.
                match fields |> List.distinctBy (fun (_, t) -> t.Display) with
                | [ _, t ] ->
                    holding [ whole ] (fun held ->
                        let whole = held.Head
                        let made = listValue (fields |> List.mapi (fun i field -> (fieldIn whole i field).Expr)) t
                        value (ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, whole.Expr), lit (LiteralValue.Null made.Type), made.Expr)) made.Type)
                | _ ->
                    let types = fields |> List.map (fun (field, t) -> $"{field} {SqlTypes.display t}") |> String.concat ", "
                    fail binder span $"struct_values() gives a list where the values are of one type, and these are not: {types}" (Some "There are no structs without names: read the fields, s.a, or s[1] by their places.")
            | _ -> fail binder call.Arguments.[0].Span $"{name}() takes a struct, not {SqlTypes.display whole.Type}" None
        | "struct_contains"
        | "struct_has" -> fail binder span $"{name}() looks through a struct without names, and there are none" (Some "Write x IN (a, b, c), or list_contains([a, b, c], x).")
        | "struct_indexof"
        | "struct_position" -> fail binder span $"{name}() looks through a struct without names, and there are none" (Some "Write list_position([a, b, c], x).")
        | "remap_struct" -> fail binder span "remap_struct() is not supported" (Some "Write the struct out, {'v1': s.j, 'v2': NULL::INTEGER}, or CAST(s AS STRUCT(...)), which finds the fields by their names.")
        | _ -> f.NotHere()
