namespace Kaminari.Samidare.Sql

open System
open Kaminari.Samidare.IR

/// Functions that read JSON texts.
module internal SqlJsonFunctions =
    open SqlBinding
    open SqlConversions
    open SqlTexts
    open SqlScalarCalls

    /// Their names.
    let names =
        set [ "from_json"; "json_transform"; "json_valid"; "json_extract"; "json_extract_path"; "json_query"; "json_extract_string"; "json_extract_path_text"
              "json_value"; "json_exists"; "json_type"; "json_array_length"; "json_keys" ]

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
            ofJson binder span (textArg 0) "$" t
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
