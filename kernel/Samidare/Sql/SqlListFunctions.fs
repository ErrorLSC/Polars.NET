namespace Kaminari.Samidare.Sql

open System
open Kaminari.Samidare.IR

/// Functions of lists.
module internal SqlListFunctions =
    open SqlBinding
    open SqlConversions
    open SqlOperators
    open SqlTexts
    open SqlScalarCalls

    /// Their names.
    let names =
        set [ "list_contains"; "array_contains"; "list_has"; "list_position"; "list_indexof"; "array_position"; "array_indexof"; "list_intersect"; "array_intersect"
              "list_has_any"; "array_has_any"; "list_has_all"; "array_has_all"; "flatten"; "list_slice"; "array_slice"; "list_mode"; "array_mode"; "list_reverse"
              "array_reverse"; "list_sort"; "array_sort"; "list_reverse_sort"; "array_reverse_sort"; "list_distinct"; "array_distinct"; "list_min"; "list_max"
              "list_sum"; "list_append"; "array_append"; "array_push_back"; "list_prepend"; "array_prepend"; "array_push_front"; "list_concat"; "array_concat"
              "list_cat"; "array_cat"; "array_to_string"; "list_avg" ]

    /// The value of a call of one of them.
    let bind (f: SqlScalarCall) : SqlValue =
        let binder = f.Binder
        let span = f.Span
        let name = f.Name
        let call = f.Call
        let args = f.Args
        let arity = f.Arity
        let stringLiteral = f.StringLiteral
        let listArg = f.ListArg
        match name with
        | "list_contains"
        | "array_contains"
        | "list_has"
        | "list_position"
        | "list_indexof"
        | "array_position"
        | "array_indexof" ->
            // Whether a list has an item equal to the value: NULL for a NULL list or value, but one without items has not even a NULL.
            // Or the number of the first one, from 1: NULL where there
            // is none; a NULL is found at a NULL item.
            arity [ 2 ]
            let itemType = listArg 0
            let item =
                match SqlTypes.common itemType args.[1].Type with
                | Some _ when SqlTypes.isInteger itemType && (widenLiteral args.[1].Expr itemType).IsSome -> convert binder call.Arguments.[1].Span args.[1] itemType
                | Some t when t = itemType -> convert binder call.Arguments.[1].Span args.[1] itemType
                | _ -> fail binder call.Arguments.[1].Span $"The list's items are {SqlTypes.display itemType}, not {SqlTypes.display args.[1].Type}" None
            if name.EndsWith "position" || name.EndsWith "indexof" then value (fn ScalarFunction.ListPosition [ args.[0].Expr; item.Expr ] LogicalTypes.Int64) LogicalTypes.Int64
            else
                let contains = fn (ScalarFunction.ListContains false) [ args.[0].Expr; item.Expr ] LogicalTypes.Boolean
                let mayBeNull = match item.Expr with ScalarExpr.Literal(LiteralValue.Null _) -> true | ScalarExpr.Literal _ -> false | _ -> true
                if not mayBeNull then value contains LogicalTypes.Boolean
                else
                    let count = ScalarExpr.Cast(fn ScalarFunction.ListLen [ args.[0].Expr ] LogicalTypes.UInt32, LogicalTypes.Int64, false)
                    let isEmpty = ScalarExpr.Binary(BinaryOp.Eq, count, lit (LiteralValue.Int64 0L))
                    value (ScalarExpr.Conditional(isEmpty, lit (LiteralValue.Bool false), contains)) LogicalTypes.Boolean
        | "list_intersect"
        | "array_intersect"
        | "list_has_any"
        | "array_has_any"
        | "list_has_all"
        | "array_has_all" ->
            // The items of the first list that the second has too, each once; whether there is one; whether the first has every item of the second.
            // A NULL is an item, equal to a NULL. NULL where either list is.
            arity [ 2 ]
            args |> List.iteri (fun i a -> if not (SqlTypes.isNull a.Type) then listArg i |> ignore)
            if args |> List.exists (fun a -> SqlTypes.isNull a.Type) then
                match args |> List.tryFind (fun a -> not (SqlTypes.isNull a.Type)) with
                | Some list when name.EndsWith "intersect" -> nullOf list.Type
                | _ when name.EndsWith "intersect" -> nullOf LogicalTypes.Null
                | _ -> nullOf LogicalTypes.Boolean
            else
                let lists, t = unifyAll binder (call.Arguments |> List.map (fun a -> a.Span)) "compare the items of" (args |> List.map ofAnySize)
                let a, b = lists.[0].Expr, lists.[1].Expr
                let count made = ScalarExpr.Cast(fn ScalarFunction.ListLen [ made ] LogicalTypes.UInt32, LogicalTypes.Int64, false)
                let none = lit (LiteralValue.Int64 0L)
                if name.EndsWith "intersect" then value (fn ScalarFunction.ListIntersection [ a; b ] t) t
                elif name.EndsWith "any" then value (ScalarExpr.Binary(BinaryOp.Gt, count (fn ScalarFunction.ListIntersection [ a; b ] t), none)) LogicalTypes.Boolean
                else value (ScalarExpr.Binary(BinaryOp.Eq, count (fn ScalarFunction.ListDifference [ b; a ] t), none)) LogicalTypes.Boolean
        | "flatten" ->
            // The items of a list's lists as one list, one level alone: a NULL list among them has none.
            arity [ 1 ]
            match SqlTypes.classify (listArg 0) with
            | SqlTypeClass.List item ->
                let t = LogicalType.ListOf item
                value (fn ScalarFunction.ListFlatten [ args.[0].Expr ] t) t
            | _ -> fail binder call.Arguments.[0].Span $"flatten() takes a list of lists, not {SqlTypes.display args.[0].Type}" None
        | "list_slice"
        | "array_slice" ->
            arity [ 3; 4 ]
            let low, high = Some(call.Arguments.[1].Span, args.[1]), Some(call.Arguments.[2].Span, args.[2])
            if args.Length = 3 then slice binder span args.[0] low high else steppedSlice binder span args.[0] low high (call.Arguments.[3].Span, args.[3])
        | "list_mode"
        | "array_mode" ->
            // The item that comes most often, as mode() of a group.
            arity [ 1 ]
            let itemType = listArg 0
            value (fn (ScalarFunction.ListMode false) [ args.[0].Expr ] itemType) itemType
        | "list_reverse"
        | "array_reverse" ->
            arity [ 1 ]
            listArg 0 |> ignore
            value (fn ScalarFunction.ListReverse [ args.[0].Expr ] args.[0].Type) args.[0].Type
        | "list_sort"
        | "array_sort"
        | "list_reverse_sort"
        | "array_reverse_sort" ->
            // Upwards a NULL item comes first, downwards last: it is the smallest.
            arity [ 1 ]
            expectOrdered binder call.Arguments.[0].Span $"{name}()" (listArg 0)
            value (fn ScalarFunction.ListSort [ args.[0].Expr; lit (LiteralValue.Bool(name.Contains "reverse")) ] args.[0].Type) args.[0].Type
        | "list_distinct"
        | "array_distinct" ->
            // Each item once, where it first stands; a NULL item is an item.
            arity [ 1 ]
            listArg 0 |> ignore
            value (fn ScalarFunction.ListUnique [ args.[0].Expr ] args.[0].Type) args.[0].Type
        | "list_min"
        | "list_max" ->
            // The least or the greatest item, nulls passed over; none: NULL.
            arity [ 1 ]
            let itemType = listArg 0
            match SqlTypes.classify itemType with
            // NaN is above every number, as to max(); the IR's greatest item passes it over.
            | SqlTypeClass.Floating bits when name = "list_max" ->
                let nan = if bits = 32 then LiteralValue.Float32 Single.NaN else LiteralValue.Float64 Double.NaN
                let holdsNaN = fn ScalarFunction.ListAny [ args.[0].Expr; ScalarExpr.Unary(UnaryOp.IsNan, ScalarExpr.Column "") ] LogicalTypes.Boolean
                value (ScalarExpr.Conditional(holdsNaN, lit nan, fn ScalarFunction.ListMax [ args.[0].Expr ] itemType)) itemType
            | SqlTypeClass.Map _
            | SqlTypeClass.List _
            | SqlTypeClass.Struct _
            | SqlTypeClass.Other -> fail binder call.Arguments.[0].Span $"{name}() cannot order values of type {SqlTypes.display itemType}" None
            | _ -> value (fn (if name = "list_min" then ScalarFunction.ListMin else ScalarFunction.ListMax) [ args.[0].Expr ] itemType) itemType
        | "list_sum" ->
            // The sum of the items that are not NULL, as sum() types it; none: NULL.
            arity [ 1 ]
            let itemType = listArg 0
            let wide =
                match SqlTypes.classify itemType with
                | SqlTypeClass.Integer(64, false) -> SqlTypes.decimal (SqlTypes.maxPrecision, 0)
                | SqlTypeClass.Integer _ -> LogicalTypes.Int64
                | SqlTypeClass.Decimal(_, s) -> SqlTypes.decimal (SqlTypes.maxPrecision, s)
                | SqlTypeClass.Floating _ -> LogicalTypes.Float64
                | _ -> fail binder call.Arguments.[0].Span $"list_sum() needs numbers, not {SqlTypes.display itemType}" None
            let sum =
                match SqlTypes.classify itemType with
                // INTEGERs are added as BIGINTs; decimals at 38 digits, which the IR's sum does.
                | SqlTypeClass.Integer(32, true) -> fn ScalarFunction.ListSum [ ScalarExpr.Cast(args.[0].Expr, LogicalType.ListOf wide, false) ] wide
                // Other numbers narrower than their sum, each widened first.
                | SqlTypeClass.Integer _
                | SqlTypeClass.Floating _ when itemType.Display <> wide.Display ->
                    fn ScalarFunction.ListSum [ fn ScalarFunction.ListEval [ args.[0].Expr; ScalarExpr.Cast(ScalarExpr.Column "", wide, false) ] (LogicalType.ListOf wide) ] wide
                | _ -> fn ScalarFunction.ListSum [ args.[0].Expr ] wide
            // (The IR's sum of no item is 0; its mean and its greatest item of none are null.)
            let none =
                match SqlTypes.classify itemType with
                | SqlTypeClass.Floating _ -> ScalarExpr.Unary(UnaryOp.IsNull, fn ScalarFunction.ListMean [ args.[0].Expr ] LogicalTypes.Float64)
                | _ -> ScalarExpr.Unary(UnaryOp.IsNull, fn ScalarFunction.ListMax [ args.[0].Expr ] itemType)
            value (ScalarExpr.Conditional(none, lit (LiteralValue.Null wide), sum)) wide
        | "list_append"
        | "array_append"
        | "array_push_back"
        | "list_prepend"
        | "array_prepend"
        | "array_push_front" ->
            // A list with one item more, behind or before its own, NULL too; one item alone where there is no list (NULL).
            arity [ 2 ]
            // (array_push_front takes the list first, as DuckDB has it.)
            let listAt = if name = "list_prepend" || name = "array_prepend" then 1 else 0
            let list, item = args.[listAt], args.[1 - listAt]
            let listSpan, itemSpan = call.Arguments.[listAt].Span, call.Arguments.[1 - listAt].Span
            let itemType =
                match SqlTypes.classify list.Type with
                | SqlTypeClass.List own ->
                    match SqlTypes.common own item.Type with
                    | Some t -> t
                    | None -> fail binder itemSpan $"A list of {SqlTypes.display own} has no item of type {SqlTypes.display item.Type}" (SqlTypes.nestedAdvice own item.Type)
                | SqlTypeClass.Null when not (SqlTypes.isNull item.Type) -> item.Type
                | SqlTypeClass.Null -> fail binder itemSpan "A list of NULLs has no item type" (Some "Give it one: CAST(NULL AS INTEGER).")
                | _ -> fail binder listSpan $"{name}() takes a list, not {SqlTypes.display list.Type}" None
            let t = LogicalType.ListOf itemType
            let one = listValue [ (convert binder itemSpan item itemType).Expr ] itemType
            if SqlTypes.isNull list.Type then one
            else
                let own = ScalarExpr.Coalesce [ (convert binder listSpan list t).Expr; lit (LiteralValue.EmptyList itemType) ]
                value (fn ScalarFunction.ListConcat (if name.EndsWith "prepend" || name.EndsWith "front" then [ one.Expr; own ] else [ own; one.Expr ]) t) t
        | "list_concat"
        | "array_concat"
        | "list_cat"
        | "array_cat" ->
            if args.Length < 2 then fail binder span $"{name}() takes two lists or more" None
            // (A NULL list has no items here; `||` is NULL where one is.)
            if args |> List.forall (fun a -> SqlTypes.isNull a.Type) then nullOf LogicalTypes.Null
            else
                List.zip (call.Arguments |> List.map _.Span) (args |> List.map orEmpty)
                |> List.filter (fun (_, v) -> not (SqlTypes.isNull v.Type))
                |> listsConcatenated binder span
        | "array_to_string" ->
            // The texts of a list with the separator between them: a NULL item is left out, with its separator (no item
            // that is not NULL: the empty text).
            arity [ 2 ]
            match SqlTypes.classify (listArg 0) with
            | SqlTypeClass.String -> text (fn (ScalarFunction.ListJoin true) [ args.[0].Expr; str (stringLiteral 1) ] LogicalTypes.String)
            | _ -> fail binder call.Arguments.[0].Span $"{name}() joins a list of texts, not {SqlTypes.display args.[0].Type}" None
        | "list_avg" ->
            arity [ 1 ]
            let itemType = listArg 0
            match SqlTypes.classify itemType with
            | SqlTypeClass.Integer _
            | SqlTypeClass.Floating _ -> double (fn ScalarFunction.ListMean [ args.[0].Expr ] LogicalTypes.Float64)
            | SqlTypeClass.Decimal(p, s) ->
                let valued = fn ScalarFunction.ListFilter [ args.[0].Expr; ScalarExpr.Unary(UnaryOp.IsNotNull, ScalarExpr.Column "") ] args.[0].Type
                decimalMean (p, s) (fn ScalarFunction.ListSum [ args.[0].Expr ] (SqlTypes.decimal (SqlTypes.maxPrecision, s))) (fn ScalarFunction.ListLen [ valued ] LogicalTypes.UInt32)
            | _ -> fail binder call.Arguments.[0].Span $"list_avg() needs numbers, not {SqlTypes.display itemType}" None
        | _ -> f.NotHere()
