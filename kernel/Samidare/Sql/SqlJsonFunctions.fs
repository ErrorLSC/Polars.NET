namespace Kaminari.Samidare.Sql

open System
open Kaminari.Samidare.IR

/// Functions that read JSON texts, make and change them.
module internal SqlJsonFunctions =
    open SqlBinding
    open SqlConversions
    open SqlTexts
    open SqlScalarCalls

    /// Their names.
    let names =
        set [ "from_json"; "json_transform"; "json_valid"; "json_extract"; "json_extract_path"; "json_query"; "json_extract_string"; "json_extract_path_text"
              "json_value"; "json_exists"; "json_type"; "json_array_length"; "json_keys"
              "from_json_strict"; "json_transform_strict"; "to_json"; "json_quote"; "array_to_json"; "row_to_json"; "json_array"; "json_object"
              "json"; "json_pretty"; "json_normalize"; "json_strip_nulls"; "json_structure"; "json_contains"; "json_merge_patch"; "json_deep_merge"; "json_merge_patch_diff"
              "json_set"; "json_insert"; "json_replace"; "json_remove"; "json_each"; "json_tree" ]

    /// Those that give rows, and stand in FROM.
    let rowNames = set [ "json_each"; "json_tree" ]

    /// An argument that is JSON: a text that is, or a list, a struct or a map, written as it.
    let private jsonArg (f: SqlScalarCall) (i: int) : ScalarExpr =
        let v, span = f.Args.[i], f.Call.Arguments.[i].Span
        match SqlTypes.classify v.Type with
        | SqlTypeClass.String -> v.Expr
        | SqlTypeClass.Null -> lit (LiteralValue.Null LogicalTypes.String)
        | SqlTypeClass.List _
        | SqlTypeClass.Struct _
        | SqlTypeClass.Map _ -> (toJson f.Binder span v).Expr
        | _ -> fail f.Binder span $"Argument {i + 1} of {f.Name}() is JSON, not a value of type {SqlTypes.display v.Type}" (Some "to_json(x) makes JSON of any value.")

    /// A path to one value, None for NULL.
    let private onePath (f: SqlScalarCall) (i: int) : string option =
        let span = f.Call.Arguments.[i].Span
        let path = jsonPath f.Binder $"{f.Name}()" (span, f.Args.[i])
        if path |> Option.exists (fun p -> Kaminari.Sazanami.Json.JsonPath.Parse(p).IsMany) then
            fail f.Binder span $"{f.Name}() takes a path to one value, and one with * leads to many" None
        path

    /// `json_each(j, path)`, `json_tree(j, path)`: the rows they give, as a list of structs.
    let rows (f: SqlScalarCall) : SqlValue =
        f.Arity [ 1; 2 ]
        let text, number = LogicalTypes.String, LogicalTypes.UInt64
        let t = LogicalType.ListOf(SqlTypes.structOf [ "key", text; "value", SqlTypes.Json; "type", text; "atom", SqlTypes.Json; "id", number; "parent", number; "fullkey", text; "path", text ])
        match (if f.Args.Length = 2 then onePath f 1 else Some "$") with
        | Some path -> value (fn (ScalarFunction.JsonEntries(path, (f.Name = "json_tree"))) [ jsonArg f 0; ScalarExprOps.unguarded ] t) t
        | None -> nullOf t

    /// The value of a call of one of them.
    let bind (f: SqlScalarCall) : SqlValue =
        let binder = f.Binder
        let span = f.Span
        let name = f.Name
        let call = f.Call
        let args = f.Args
        let arity = f.Arity
        let textArg = f.TextArg
        let stringLiteral = f.StringLiteral
        match name with
        | "from_json"
        | "json_transform" ->
            arity [ 2 ]
            let t = jsonShape binder call.Arguments.[1].Span (stringLiteral 1)
            jsonAs JsonFit.Lenient binder span (textArg 0) "$" t
        | "from_json_strict"
        | "json_transform_strict" ->
            arity [ 2 ]
            jsonAs JsonFit.Strict binder span (textArg 0) "$" (jsonShape binder call.Arguments.[1].Span (stringLiteral 1))
        | "to_json"
        | "json_quote" ->
            arity [ 1 ]
            toJson binder call.Arguments.Head.Span args.Head
        | "array_to_json" ->
            arity [ 1 ]
            match SqlTypes.classify args.Head.Type with
            | SqlTypeClass.List _
            | SqlTypeClass.Null -> toJson binder call.Arguments.Head.Span args.Head
            | _ -> fail binder call.Arguments.Head.Span $"array_to_json() takes a list, not a value of type {SqlTypes.display args.Head.Type}" (Some "to_json(x) takes any value.")
        | "row_to_json" ->
            arity [ 1 ]
            match SqlTypes.classify args.Head.Type with
            | SqlTypeClass.Struct _
            | SqlTypeClass.Null -> toJson binder call.Arguments.Head.Span args.Head
            | _ -> fail binder call.Arguments.Head.Span $"row_to_json() takes a struct, not a value of type {SqlTypes.display args.Head.Type}" (Some "to_json(x) takes any value.")
        | "json_array" when args.IsEmpty -> value (lit (LiteralValue.String "[]")) SqlTypes.Json
        | "json_object" when args.IsEmpty -> value (lit (LiteralValue.String "{}")) SqlTypes.Json
        | "json_array" -> jsonOf binder JsonMaking.Array (args |> List.mapi (fun i v -> call.Arguments.[i].Span, v))
        | "json_object" ->
            if args.Length % 2 <> 0 then fail binder span "json_object() takes names and values in pairs: json_object('a', 1, 'b', 2)" None
            let named (i: int) (v: SqlValue) =
                let span = call.Arguments.[i].Span
                if i % 2 <> 0 then span, v
                else
                    match v.Expr, SqlTypes.classify v.Type with
                    | _, SqlTypeClass.Null -> fail binder span "A name in json_object() is NULL" None
                    | _, SqlTypeClass.String when SqlTypes.isJson v.Type -> fail binder span "A name in json_object() is a text, not JSON" (Some "Convert it with CAST(... AS VARCHAR).")
                    | ScalarExpr.Literal _, SqlTypeClass.String -> span, v
                    | _, SqlTypeClass.String -> span, { v with Expr = ScalarExpr.Function(ScalarFunction.RequirePresent "json_object() is given a NULL as a name{}", [ v.Expr; str ""; ScalarExprOps.unguarded ], v.Type) }
                    | _ -> fail binder span $"A name in json_object() is a text, not a value of type {SqlTypes.display v.Type}" (Some "Names and values are given in turn: json_object('a', 1). Convert a name with CAST(... AS VARCHAR).")
            jsonOf binder JsonMaking.Object (args |> List.mapi named)
        | "json"
        | "json_pretty"
        | "json_normalize"
        | "json_strip_nulls"
        | "json_structure" ->
            arity [ 1 ]
            let change, t =
                match name with
                | "json" -> JsonChange.Compact, SqlTypes.Json
                | "json_pretty" -> JsonChange.Pretty, LogicalTypes.String
                | "json_normalize" -> JsonChange.Sorted, LogicalTypes.String
                | "json_strip_nulls" -> JsonChange.WithoutNulls, SqlTypes.Json
                | _ -> JsonChange.Structure, SqlTypes.Json
            value (fn (ScalarFunction.JsonChanged change) [ jsonArg f 0; ScalarExprOps.unguarded ] t) t
        | "json_contains"
        | "json_merge_patch_diff" ->
            arity [ 2 ]
            let change, t = if name = "json_contains" then JsonChange.Contains, LogicalTypes.Boolean else JsonChange.Difference, SqlTypes.Json
            value (fn (ScalarFunction.JsonChanged change) [ jsonArg f 0; jsonArg f 1; ScalarExprOps.unguarded ] t) t
        | "json_merge_patch"
        | "json_deep_merge" ->
            if args.Length < 2 then fail binder span $"{name}() takes two JSON values or more, not {args.Length}" None
            let change = ScalarFunction.JsonChanged(if name = "json_merge_patch" then JsonChange.MergePatch else JsonChange.DeepMerge)
            let merged = args |> List.mapi (fun i _ -> jsonArg f i) |> List.reduce (fun old patch -> fn change [ old; patch; ScalarExprOps.unguarded ] SqlTypes.Json)
            value merged SqlTypes.Json
        | "json_set"
        | "json_insert"
        | "json_replace" ->
            arity [ 3 ]
            match onePath f 1 with
            | None -> nullOf SqlTypes.Json
            | Some path ->
                let change = JsonChange.Put(path, (name <> "json_replace"), (name <> "json_insert"))
                value (fn (ScalarFunction.JsonChanged change) [ jsonArg f 0; jsonArg f 2; ScalarExprOps.unguarded ] SqlTypes.Json) SqlTypes.Json
        | "json_remove" ->
            arity [ 2 ]
            match onePath f 1 with
            | None -> nullOf SqlTypes.Json
            | Some path -> value (fn (ScalarFunction.JsonChanged(JsonChange.Remove path)) [ jsonArg f 0; ScalarExprOps.unguarded ] SqlTypes.Json) SqlTypes.Json
        | "json_each"
        | "json_tree" -> fail binder span $"{name}() gives rows: it stands in FROM" (Some $"SELECT t.x, e.key, e.value FROM t, {name}(t.j) AS e.")
        | "json_valid" ->
            arity [ 1 ]
            value (fn ScalarFunction.JsonValid [ textArg 0 ] LogicalTypes.Boolean) LogicalTypes.Boolean
        | "json_extract"
        | "json_extract_path"
        | "json_query"
        | "json_extract_string"
        | "json_extract_path_text"
        | "json_value"
        | "json_exists"
        | "json_type"
        | "json_array_length"
        | "json_keys" ->
            let reading, takesWhole =
                match name with
                | "json_extract" | "json_extract_path" | "json_query" -> JsonReading.Json, false
                | "json_extract_string" | "json_extract_path_text" -> JsonReading.Text, false
                | "json_value" -> JsonReading.Scalar, false
                | "json_exists" -> JsonReading.Exists, false
                | "json_type" -> JsonReading.Type, true
                | "json_array_length" -> JsonReading.Length, true
                | _ -> JsonReading.Names, true
            arity (if takesWhole then [ 1; 2 ] else [ 2 ])
            // (As it is written: j -> 'a'.)
            let written =
                match call.Name.Head.Span.Length, name with
                | 2, "json_extract" -> "->"
                | 3, "json_extract_string" -> "->>"
                | _ -> $"{name}()"
            jsonRead binder written reading call.Arguments.[0].Span args.[0] (if args.Length = 2 then Some(call.Arguments.[1].Span, args.[1]) else None)
        | _ -> f.NotHere()
