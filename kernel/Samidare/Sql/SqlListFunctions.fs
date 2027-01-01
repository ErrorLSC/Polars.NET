namespace Kaminari.Samidare.Sql

open System
open Kaminari.Samidare.IR

/// A list whose items are made one value of, as an aggregate makes one of a group's: what `list_aggregate(list, 'name', more)` and `list_name(list)` were given.
type internal SqlItems =
    { Binder: SqlBinder
      Span: SqlSpan
      /// The function as it is called in a message.
      Shown: string
      ListSpan: SqlSpan
      List: ScalarExpr
      Item: LogicalType
      /// What is given beside the list and the name.
      More: (SqlSpan * SqlValue) list }

/// Functions of lists.
module internal SqlListFunctions =
    open SqlBinding
    open SqlConversions
    open SqlOperators
    open SqlTexts
    open SqlScalarCalls

    let private item = ScalarExpr.Column ""
    let private long (n: int64) = lit (LiteralValue.Int64 n)
    let private longs = LogicalType.ListOf LogicalTypes.Int64

    /// The items of a list that are not NULL.
    let private valued (list: ScalarExpr) (t: LogicalType) = fn ScalarFunction.ListFilter [ list; ScalarExpr.Unary(UnaryOp.IsNotNull, item) ] t

    /// How many items that are not NULL differ.
    let private distinctCount (list: ScalarExpr) (t: LogicalType) = itemCount (fn ScalarFunction.ListUnique [ valued list t ] t)

    /// A list of the texts of a list's items, as CAST(... AS VARCHAR) writes each.
    let private textsOf (binder: SqlBinder) (shown: string) (span: SqlSpan) (list: ScalarExpr) (itemType: LogicalType) : ScalarExpr =
        match SqlTypes.classify itemType with
        | SqlTypeClass.String -> list
        | _ when hasText (value item itemType) -> fn ScalarFunction.ListEval [ list; (castTo binder span span (value item itemType) LogicalTypes.String false).Expr ] (LogicalType.ListOf LogicalTypes.String)
        | _ -> fail binder span $"{shown} joins texts, and {SqlTypes.display itemType} has none" None

    let private listOf (l: SqlItems) = LogicalType.ListOf l.Item

    /// The items as DOUBLEs.
    let private doubles (l: SqlItems) : ScalarExpr =
        expectNumeric l.Binder l.ListSpan l.Shown (value item l.Item)
        match SqlTypes.classify l.Item with
        | SqlTypeClass.Floating 64 -> l.List
        | _ -> fn ScalarFunction.ListEval [ l.List; ScalarExpr.Cast(item, LogicalTypes.Float64, false) ] (LogicalType.ListOf LogicalTypes.Float64)

    let private ofDoubles (kind: AggKind) (l: SqlItems) = double (SqlAggregateParts.ofItems kind (doubles l) LogicalTypes.Float64)

    /// The fraction a quantile is given, a literal from 0 to 1.
    let private fraction (l: SqlItems) : float =
        match l.More with
        | [ at, given ] ->
            let fraction =
                match given.Expr with
                | ScalarExpr.Literal(LiteralValue.Float64 x) -> x
                | ScalarExpr.Literal(LiteralValue.Int32 n) -> float n
                | ScalarExpr.Literal(LiteralValue.Decimal d)
                | ScalarExpr.Cast(ScalarExpr.Literal(LiteralValue.Decimal d), _, _) -> float d
                | _ -> fail l.Binder at $"The fraction of {l.Shown} must be a number written as a literal" None
            if not (fraction >= 0.0 && fraction <= 1.0) then fail l.Binder at $"The fraction of {l.Shown} is between 0 and 1" None
            fraction
        | _ -> fail l.Binder l.Span $"{l.Shown} takes a fraction too" (Some "Write list_aggregate(list, 'quantile_cont', 0.5).")

    let private firstOf (list: ScalarExpr) (l: SqlItems) = value (fn ScalarFunction.ListGet [ list; long 0L ] l.Item) l.Item

    let private discrete (l: SqlItems) =
        expectNumeric l.Binder l.ListSpan l.Shown (value item l.Item)
        value (ScalarExpr.Cast(SqlAggregateParts.ofItems (AggKind.Quantile(fraction l, QuantileMethod.Equiprobable)) l.List l.Item, l.Item, false)) l.Item

    let private extreme (greatest: bool) (l: SqlItems) =
        match SqlTypes.classify l.Item with
        // NaN is above every number, as to max(); the IR's greatest item passes it over.
        | SqlTypeClass.Floating bits when greatest ->
            let nan = if bits = 32 then LiteralValue.Float32 Single.NaN else LiteralValue.Float64 Double.NaN
            let holdsNaN = fn ScalarFunction.ListAny [ l.List; ScalarExpr.Unary(UnaryOp.IsNan, item) ] LogicalTypes.Boolean
            value (ScalarExpr.Conditional(holdsNaN, lit nan, fn ScalarFunction.ListMax [ l.List ] l.Item)) l.Item
        | SqlTypeClass.Map _
        | SqlTypeClass.List _
        | SqlTypeClass.Struct _
        | SqlTypeClass.Other -> fail l.Binder l.ListSpan $"{l.Shown} cannot order values of type {SqlTypes.display l.Item}" None
        | _ -> value (fn (if greatest then ScalarFunction.ListMax else ScalarFunction.ListMin) [ l.List ] l.Item) l.Item

    let private sum (l: SqlItems) =
        let wide =
            match SqlTypes.classify l.Item with
            | SqlTypeClass.Integer(64, false) -> SqlTypes.decimal (SqlTypes.maxPrecision, 0)
            | SqlTypeClass.Integer _ -> LogicalTypes.Int64
            | SqlTypeClass.Decimal(_, s) -> SqlTypes.decimal (SqlTypes.maxPrecision, s)
            | SqlTypeClass.Floating _ -> LogicalTypes.Float64
            | _ -> fail l.Binder l.ListSpan $"{l.Shown} needs numbers, not {SqlTypes.display l.Item}" None
        let sum =
            match SqlTypes.classify l.Item with
            // INTEGERs are added as BIGINTs; decimals at 38 digits, which the IR's sum does.
            | SqlTypeClass.Integer(32, true) -> fn ScalarFunction.ListSum [ ScalarExpr.Cast(l.List, LogicalType.ListOf wide, false) ] wide
            // Other numbers narrower than their sum, each widened first.
            | SqlTypeClass.Integer _
            | SqlTypeClass.Floating _ when l.Item.Display <> wide.Display ->
                fn ScalarFunction.ListSum [ fn ScalarFunction.ListEval [ l.List; ScalarExpr.Cast(item, wide, false) ] (LogicalType.ListOf wide) ] wide
            | _ -> fn ScalarFunction.ListSum [ l.List ] wide
        // (The IR's sum of no item is 0; its mean and its greatest item of none are null.)
        let none =
            match SqlTypes.classify l.Item with
            | SqlTypeClass.Floating _ -> ScalarExpr.Unary(UnaryOp.IsNull, fn ScalarFunction.ListMean [ l.List ] LogicalTypes.Float64)
            | _ -> ScalarExpr.Unary(UnaryOp.IsNull, fn ScalarFunction.ListMax [ l.List ] l.Item)
        value (ScalarExpr.Conditional(none, lit (LiteralValue.Null wide), sum)) wide

    let private mean (l: SqlItems) =
        match SqlTypes.classify l.Item with
        | SqlTypeClass.Integer _
        | SqlTypeClass.Floating _ -> double (fn ScalarFunction.ListMean [ l.List ] LogicalTypes.Float64)
        | SqlTypeClass.Decimal(p, s) ->
            decimalMean (p, s) (fn ScalarFunction.ListSum [ l.List ] (SqlTypes.decimal (SqlTypes.maxPrecision, s))) (fn ScalarFunction.ListLen [ valued l.List (listOf l) ] LogicalTypes.UInt32)
        | _ -> fail l.Binder l.ListSpan $"{l.Shown} needs numbers, not {SqlTypes.display l.Item}" None

    /// The bits of the integers that are not NULL together, from the first on; none: NULL.
    let private bits (op: BinaryOp) (l: SqlItems) =
        if not (SqlTypes.isInteger l.Item) then notOfBits l.Binder l.ListSpan l.Shown (value item l.Item)
        else
            let next = ScalarExpr.Binary(op, ScalarExprOps.foldPart ScalarExprOps.FoldState l.Item, ScalarExprOps.foldPart ScalarExprOps.FoldItem l.Item)
            value (ScalarExprOps.listFold (valued l.List (listOf l)) None l.Item next) l.Item

    /// False is less than true: every item is where the least is, one is where the greatest is.
    let private truth (any: bool) (l: SqlItems) =
        expectBoolean l.Binder l.ListSpan $"An item of the list {l.Shown} takes" (value item l.Item) |> ignore
        value (fn (if any then ScalarFunction.ListMax else ScalarFunction.ListMin) [ l.List ] LogicalTypes.Boolean) LogicalTypes.Boolean

    /// The texts of the items that are not NULL, a comma between them or what is given; none: NULL.
    let private joined (l: SqlItems) =
        let separator =
            match l.More with
            | [] -> ","
            | (_, { Expr = ScalarExpr.Literal(LiteralValue.String separator) }) :: _ -> separator
            | (at, _) :: _ -> fail l.Binder at $"The separator of {l.Shown} must be text written as a literal" None
        let texts = valued (textsOf l.Binder l.Shown l.ListSpan l.List l.Item) (LogicalType.ListOf LogicalTypes.String)
        let none = ScalarExpr.Binary(BinaryOp.Eq, itemCount texts, long 0L)
        text (ScalarExpr.Conditional(none, lit (LiteralValue.Null LogicalTypes.String), fn (ScalarFunction.ListJoin true) [ texts; str separator ] LogicalTypes.String))

    let private itself (l: SqlItems) =
        let t = listOf l
        value (ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Eq, itemCount l.List, long 0L), lit (LiteralValue.Null t), l.List)) t

    /// What each aggregate makes of a list's items, by its name: how many arguments it may have beside the list, and a value of the type and by the rules of the aggregate of a
    /// group (`aggregate` in SqlExpressions.fs). One that is not here is refused by name.
    let private aggregates: Map<string, int list * (SqlItems -> SqlValue)> =
        let taking (counts: int list) (names: string list) (made: SqlItems -> SqlValue) = names |> List.map (fun name -> name, (counts, made))
        let alone = taking [ 0 ]
        Map.ofList
            [ yield! alone [ "count" ] (fun l -> value (itemCount (valued l.List (listOf l))) LogicalTypes.Int64)
              yield! alone [ "approx_count_distinct" ] (fun l -> value (distinctCount l.List (listOf l)) LogicalTypes.Int64)
              yield! alone [ "count_if"; "countif" ] (fun l ->
                  expectBoolean l.Binder l.ListSpan $"An item of the list {l.Shown} takes" (value item l.Item) |> ignore
                  value (itemCount (fn ScalarFunction.ListFilter [ l.List; item ] (listOf l))) LogicalTypes.Int64)
              yield! alone [ "sum" ] sum
              yield! alone [ "avg"; "mean" ] mean
              yield! alone [ "min" ] (extreme false)
              yield! alone [ "max" ] (extreme true)
              yield! alone [ "median" ] (ofDoubles AggKind.Median)
              yield! alone [ "stddev"; "stddev_samp" ] (ofDoubles (AggKind.Std 1uy))
              yield! alone [ "stddev_pop" ] (ofDoubles (AggKind.Std 0uy))
              yield! alone [ "variance"; "var_samp" ] (ofDoubles (AggKind.Var 1uy))
              yield! alone [ "var_pop" ] (ofDoubles (AggKind.Var 0uy))
              yield! alone [ "skewness" ] (ofDoubles (AggKind.Numbers NumberMeasure.Skewness))
              yield! alone [ "kurtosis" ] (ofDoubles (AggKind.Numbers NumberMeasure.Kurtosis))
              yield! alone [ "kurtosis_pop" ] (ofDoubles (AggKind.Numbers NumberMeasure.PopulationKurtosis))
              yield! alone [ "product" ] (ofDoubles (AggKind.Numbers NumberMeasure.Product))
              yield! alone [ "fsum"; "kahan_sum"; "sumkahan" ] (ofDoubles (AggKind.Numbers NumberMeasure.CarefulSum))
              yield! alone [ "favg" ] (ofDoubles (AggKind.Numbers NumberMeasure.CarefulMean))
              yield! alone [ "mad" ] (ofDoubles AggKind.MedianDeviation)
              yield! alone [ "sem" ] (fun l ->
                  let count = ScalarExpr.Cast(itemCount (valued l.List (listOf l)), LogicalTypes.Float64, false)
                  double (ScalarExpr.Binary(BinaryOp.Divide, (ofDoubles (AggKind.Std 0uy) l).Expr, fn ScalarFunction.Sqrt [ count ] LogicalTypes.Float64)))
              yield! alone [ "entropy" ] (fun l ->
                  let entropy = ScalarExpr.Coalesce [ SqlAggregateParts.ofItems (AggKind.Counts CountMeasure.Entropy) l.List LogicalTypes.Float64; lit (LiteralValue.Float64 0.0) ]
                  double (ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, l.List), lit (LiteralValue.Null LogicalTypes.Float64), entropy)))
              yield! alone [ "histogram" ] (fun l ->
                  match SqlTypes.mapOf l.Item LogicalTypes.UInt64 with
                  | Some t -> value (SqlAggregateParts.ofItems (AggKind.Counts CountMeasure.Histogram) l.List t) t
                  | None -> fail l.Binder l.ListSpan $"{l.Shown} of values of type {SqlTypes.display l.Item} is not supported" None)
              yield! taking [ 1 ] [ "quantile_cont" ] (fun l -> ofDoubles (AggKind.Quantile(fraction l, QuantileMethod.Linear)) l)
              yield! taking [ 1 ] [ "quantile_disc"; "quantile" ] discrete
              yield! alone [ "mode" ] (fun l -> value (fn (ScalarFunction.ListMode false) [ l.List ] l.Item) l.Item)
              yield! alone [ "first"; "arbitrary" ] (fun l -> firstOf l.List l)
              yield! alone [ "last" ] (fun l -> firstOf (fn ScalarFunction.ListTail [ l.List; long 1L ] (listOf l)) l)
              yield! alone [ "any_value" ] (fun l -> firstOf (valued l.List (listOf l)) l)
              yield! alone [ "bit_and" ] (bits BinaryOp.BitAnd)
              yield! alone [ "bit_or" ] (bits BinaryOp.BitOr)
              yield! alone [ "bit_xor" ] (bits BinaryOp.Xor)
              yield! alone [ "bool_and"; "every" ] (truth false)
              yield! alone [ "bool_or" ] (truth true)
              yield! alone [ "list"; "array_agg" ] itself
              yield! taking [ 0; 1 ] [ "string_agg"; "listagg"; "group_concat" ] joined ]

    /// The functions that are one of them, behind `list_` or `array_`.
    let private ofOneList =
        [ "min"; "max"; "sum"; "avg"; "mode"; "count"; "first"; "last"; "any_value"; "median"; "approx_count_distinct"; "bit_and"; "bit_or"; "bit_xor"; "bool_and"; "bool_or"
          "stddev_pop"; "stddev_samp"; "var_pop"; "var_samp"; "string_agg"; "skewness"; "kurtosis"; "kurtosis_pop"; "product"; "mad"; "sem"; "entropy"; "histogram" ]
        |> List.map (fun name -> "list_" + name)
        |> Set.ofList
        |> Set.add "array_mode"

    /// Their names.
    let names =
        ofOneList
        + set [ "list_contains"; "array_contains"; "list_has"; "list_position"; "list_indexof"; "array_position"; "array_indexof"; "list_intersect"; "array_intersect"
                "list_has_any"; "array_has_any"; "list_has_all"; "array_has_all"; "flatten"; "regexp_split_to_table"; "list_slice"; "array_slice"; "list_reverse"
                "array_reverse"; "list_sort"; "array_sort"; "list_reverse_sort"; "array_reverse_sort"; "list_distinct"; "array_distinct"
                "list_append"; "array_append"; "array_push_back"; "list_prepend"; "array_prepend"; "array_push_front"; "list_concat"; "array_concat"
                "list_cat"; "array_cat"; "array_to_string"; "array_to_string_comma_default"; "array_pop_back"; "array_pop_front"; "list_resize"; "array_resize"
                "list_select"; "array_select"; "list_where"; "array_where"; "list_grade_up"; "array_grade_up"; "grade_up"; "array_cross_product"; "generate_subscripts"
                "list_unique"; "array_unique"; "list_aggregate"; "list_aggr"; "array_aggregate"; "array_aggr"; "aggregate" ]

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
        /// NULL where the first argument, the list, is written as NULL.
        let unlessNull (t: LogicalType) (made: unit -> SqlValue) = if SqlTypes.isNull args.[0].Type then nullOf t else made ()
        let ofItems (counts: int list, made: SqlItems -> SqlValue) (shown: string) (more: (SqlSpan * SqlValue) list) =
            unlessNull LogicalTypes.Null (fun () ->
                let listSpan = call.Arguments.[0].Span
                if not (counts |> List.contains more.Length) then
                    let expected = String.Join(" or ", counts)
                    fail binder span $"{shown} takes {expected} argument(s) more, not {more.Length}" None
                made { Binder = binder; Span = span; Shown = shown; ListSpan = listSpan; List = args.[0].Expr; Item = listArg 0; More = more })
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
        | "array_to_string"
        | "array_to_string_comma_default" ->
            // The texts of a list's items with the separator between them: a NULL item is left out, with its separator (no item
            // that is not NULL: the empty text).
            arity (if name = "array_to_string" then [ 2 ] else [ 1; 2 ])
            let separator =
                match args with
                | [ _ ] -> ","
                | [ _; separator ] when name <> "array_to_string" && SqlTypes.isNull separator.Type -> ","
                | _ -> stringLiteral 1
            unlessNull LogicalTypes.String (fun () ->
                text (fn (ScalarFunction.ListJoin true) [ textsOf binder $"{name}()" call.Arguments.[0].Span args.[0].Expr (listArg 0); str separator ] LogicalTypes.String))
        | "array_pop_back"
        | "array_pop_front" ->
            // The list without its last or its first item; one without items as it is.
            arity [ 1 ]
            let t = args.[0].Type
            unlessNull LogicalTypes.Null (fun () ->
                listArg 0 |> ignore
                let from, count = if name.EndsWith "front" then long 1L, long Int64.MaxValue else long 0L, less (itemCount args.[0].Expr) 1L
                value (fn ScalarFunction.ListSlice [ args.[0].Expr; from; count ] t) t)
        | "list_resize"
        | "array_resize" ->
            // The first items of a list, so many: those it lacks are the value, or NULL. Of no number (NULL) it has none, as DuckDB's.
            arity [ 2; 3 ]
            unlessNull LogicalTypes.Null (fun () ->
                let sizeSpan = call.Arguments.[1].Span
                let size =
                    match whole binder sizeSpan $"The size {name}() gives a list" args.[1] with
                    | ScalarExpr.Literal(LiteralValue.Int64 n) when n < 0L -> fail binder sizeSpan $"A list has no {n} items: the size {name}() gives it is 0 or more" None
                    | ScalarExpr.Literal(LiteralValue.Int64 _) as n -> n
                    | ScalarExpr.Literal(LiteralValue.Null _) -> long 0L
                    | n ->
                        let n = ScalarExpr.Coalesce [ n; long 0L ]
                        let error = { Kind = QueryErrorKind.InvalidOperation; Message = $"{name}() is given a size below 0: a list has 0 items or more" }
                        fn (ScalarFunction.AssertCount { Min = 0L; Max = None; TooFew = error; TooMany = error }) [ n; n; ScalarExprOps.unguarded ] LogicalTypes.Int64
                let indices = fn ScalarFunction.ListIndices [ size ] longs
                let fill = args |> List.tryItem 2 |> Option.filter (fun v -> not (SqlTypes.isNull v.Type))
                let itemType, list, t = listArg 0, args.[0].Expr, args.[0].Type
                match fill with
                | None -> value (fn ScalarFunction.ListSelect [ list; fn ScalarFunction.ListEval [ indices; ScalarExpr.Binary(BinaryOp.Add, item, long 1L) ] longs ] t) t
                | Some v ->
                    // (The value stands in a list of its own, whose first item is taken as often as it is needed: in the body of a function of items it would be one of another list's.)
                    let fillSpan = call.Arguments.[2].Span
                    let values = listValue [ (castTo binder fillSpan fillSpan v itemType false).Expr ] itemType
                    let filler = fn ScalarFunction.ListSelect [ values.Expr; fn ScalarFunction.ListEval [ indices; ScalarExpr.Cast(long 1L, LogicalTypes.Int64, true) ] longs ] t
                    value (fn ScalarFunction.ListHead [ fn ScalarFunction.ListConcat [ list; filler ] t; size ] t) t)
        | "list_select"
        | "array_select" ->
            // The items of these numbers, from 1, in their order: NULL for a number that names none, and for a NULL.
            arity [ 2 ]
            if args |> List.exists (fun a -> SqlTypes.isNull a.Type) then nullOf args.[0].Type
            else
                listArg 0 |> ignore
                let numbers, span = args.[1], call.Arguments.[1].Span
                match listArg 1 with
                | t when SqlTypes.isInteger t ->
                    value (fn ScalarFunction.ListSelect [ args.[0].Expr; (castTo binder span span numbers longs false).Expr ] args.[0].Type) args.[0].Type
                | t -> fail binder span $"{name}() takes the numbers of items, which are whole, not {SqlTypes.display t}" None
        | "list_where"
        | "array_where" ->
            // The items at whose place the mask is true (not false, NULL, or past its end); a true one past the list's end gives a NULL.
            arity [ 2 ]
            if args |> List.exists (fun a -> SqlTypes.isNull a.Type) then nullOf args.[0].Type
            else
                listArg 0 |> ignore
                let span = call.Arguments.[1].Span
                match SqlTypes.classify (listArg 1) with
                | SqlTypeClass.Boolean ->
                    let placed = sideBySide [ ItemField, args.[1].Expr, LogicalTypes.Boolean ] (Some NumberField)
                    let kept = fn ScalarFunction.ListFilter [ placed.Expr; fieldOf item (ItemField, LogicalTypes.Boolean) ] placed.Type
                    let places = fn ScalarFunction.ListEval [ kept; fieldOf item (NumberField, LogicalTypes.Int64) ] longs
                    value (fn ScalarFunction.ListSelect [ args.[0].Expr; places ] args.[0].Type) args.[0].Type
                | _ -> fail binder span $"{name}() takes a list of BOOLEANs, true for each item to keep, not {SqlTypes.display args.[1].Type}" None
        | "list_grade_up"
        | "array_grade_up"
        | "grade_up" ->
            // The numbers of a list's items, from 1, in the order list_sort puts the items in; equal ones as they stand in the list.
            arity [ 1; 2; 3 ]
            /// Whether the first of two orders is said, or the second, in any case; None where neither is.
            let said (i: int) (first: string list) (second: string list) (shown: string) =
                if args.Length <= i || SqlTypes.isNull args.[i].Type then None
                else
                    match (stringLiteral i).ToUpperInvariant().Replace('_', ' ') with
                    | word when List.contains word first -> Some true
                    | word when List.contains word second -> Some false
                    | word -> fail binder call.Arguments.[i].Span $"{name}() knows no order '{word}'" (Some $"Write {shown}.")
            let descending = said 1 [ "DESC"; "DESCENDING" ] [ "ASC"; "ASCENDING" ] "'ASC' or 'DESC'"
            let nullsFirst = said 2 [ "NULLS FIRST" ] [ "NULLS LAST" ] "'NULLS FIRST' or 'NULLS LAST'"
            if args |> List.exists (fun a -> SqlTypes.isNull a.Type) then nullOf longs
            else
                let itemType = listArg 0
                expectOrdered binder call.Arguments.[0].Span $"{name}()" itemType
                let descending = defaultArg descending false
                let placed = sideBySide [ ItemField, args.[0].Expr, itemType ] (Some NumberField)
                let own, number = fieldOf item (ItemField, itemType), fieldOf item (NumberField, LogicalTypes.Int64)
                // (The greatest first, its equals by their numbers turned around: the least of them first. NULL is the smallest, unless it is said where it stands.)
                let turned (n: ScalarExpr) = if descending then ScalarExpr.Binary(BinaryOp.Subtract, long 0L, n) else n
                let keys =
                    match nullsFirst with
                    | Some first when first = descending -> [ "null", value (ScalarExpr.Unary(UnaryOp.IsNull, own)) LogicalTypes.Boolean ]
                    | _ -> []
                let keyed =
                    if keys.IsEmpty && not descending then placed
                    else
                        let key = structValue (keys @ [ ItemField, value own itemType; NumberField, value (turned number) LogicalTypes.Int64 ])
                        let t = LogicalType.ListOf key.Type
                        value (fn ScalarFunction.ListEval [ placed.Expr; key.Expr ] t) t
                let sorted = fn ScalarFunction.ListSort [ keyed.Expr; lit (LiteralValue.Bool descending) ] keyed.Type
                value (fn ScalarFunction.ListEval [ sorted; turned number ] longs) longs
        | "array_cross_product" ->
            // The vector at a right angle to two of 3 numbers: FLOATs of two of FLOATs, else DOUBLEs. A NULL number or another count of them fails the query.
            arity [ 2 ]
            let itemTypes = args |> List.mapi (fun i a -> if SqlTypes.isNull a.Type then LogicalTypes.Null else listArg i)
            itemTypes |> List.iteri (fun i t -> if not (SqlTypes.isNumeric t || SqlTypes.isNull t) then fail binder call.Arguments.[i].Span $"{name}() takes lists of 3 numbers, not {SqlTypes.display args.[i].Type}" None)
            let number = if itemTypes |> List.forall (fun t -> SqlTypes.classify t = SqlTypeClass.Floating 32) then LogicalTypes.Float32 else LogicalTypes.Float64
            let t = SqlTypes.listOfSize number 3
            if args |> List.exists (fun a -> SqlTypes.isNull a.Type) then nullOf t
            else
                let vector i (a: SqlValue) =
                    let span = call.Arguments.[i].Span
                    (ofAnySize (castTo binder span span a t false)).Expr
                let list = LogicalType.ListOf number
                let given = structValue (args |> List.mapi (fun i a -> (if i = 0 then "a" else "b"), value (vector i a) list))
                let a, b = fieldOf item ("a", list), fieldOf item ("b", list)
                let at (v: ScalarExpr) (i: int64) = fn ScalarFunction.ListGet [ v; long i ] number
                let times x y = ScalarExpr.Binary(BinaryOp.Multiply, x, y)
                let part i j = ScalarExpr.Binary(BinaryOp.Subtract, times (at a i) (at b j), times (at a j) (at b i))
                let isThere (v: ScalarExpr) = ScalarExpr.Unary(UnaryOp.IsNotNull, v)
                let hasNull (v: ScalarExpr) = fn ScalarFunction.ListAny [ v; ScalarExpr.Unary(UnaryOp.IsNull, item) ] LogicalTypes.Boolean
                let nulls = ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.Or, hasNull a, hasNull b), LogicalTypes.Int64, false)
                let error = { Kind = QueryErrorKind.InvalidOperation; Message = $"{name}() takes vectors of 3 numbers, and one of them is NULL" }
                // (A number of the product fails for all of it: the check is of a number, not of a list.)
                let first = fn (ScalarFunction.AssertCount { Min = 0L; Max = Some 0L; TooFew = error; TooMany = error }) [ nulls; part 1L 2L; ScalarExprOps.unguarded ] number
                let product = fn ScalarFunction.ListOf [ first; part 2L 0L; part 0L 1L ] list
                let body = ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.And, isThere a, isThere b), product, lit (LiteralValue.Null list))
                value (ScalarExpr.Cast(ScalarExprOps.once given.Expr body, t, true)) t
        | "generate_subscripts" ->
            // The numbers of a list's items, from 1, a row each: UNNEST in SELECT of a list of them.
            arity [ 2 ]
            let refuse (where: string) = fail binder span $"{name}() gives rows, and is not allowed {where}" (Some "Use it in the SELECT of a query in FROM, or write FROM UNNEST(list) WITH ORDINALITY.")
            match args.[1].Expr with
            | ScalarExpr.Literal(LiteralValue.Int32 1) -> ()
            | _ -> fail binder call.Arguments.[1].Span $"{name}() numbers the items of a list, its dimension 1, alone" (Some $"Write {name}(list, 1).")
            match binder.WindowsRefused, binder.Unnests with
            | None, SqlUnnests.Items _ when SqlCalls.rowCalls call.Arguments.[0] > 0 -> refuse "over UNNEST"
            | Some where, _
            | None, SqlUnnests.Refused where -> refuse where
            | None, SqlUnnests.Items rowsOf ->
                if SqlTypes.isNull args.[0].Type then rowsOf (value (lit (LiteralValue.Null longs)) longs)
                else
                    listArg 0 |> ignore
                    rowsOf (value (fn ScalarFunction.ListNumbers [ args.[0].Expr ] longs) longs)
        | "regexp_split_to_table" ->
            // The parts of a text between the matches of a pattern, a row each: UNNEST in SELECT of regexp_split_to_array.
            let refuse (where: string) = fail binder span $"{name}() gives rows, and is not allowed {where}" (Some "Use it in the SELECT of a query in FROM, or write FROM regexp_split_to_table(text, pattern).")
            match binder.WindowsRefused, binder.Unnests with
            | None, SqlUnnests.Items _ when call.Arguments |> List.exists (fun a -> SqlCalls.rowCalls a > 0) -> refuse "over UNNEST"
            | Some where, _
            | None, SqlUnnests.Refused where -> refuse where
            | None, SqlUnnests.Items rowsOf -> rowsOf (SqlTextFunctions.bind (SqlScalarCall(binder, span, "regexp_split_to_array", call, args)))
        | "list_unique"
        | "array_unique" ->
            // How many items there are that differ, NULL none of them.
            arity [ 1 ]
            unlessNull LogicalTypes.UInt64 (fun () ->
                listArg 0 |> ignore
                value (ScalarExpr.Cast(distinctCount args.[0].Expr args.[0].Type, LogicalTypes.UInt64, false)) LogicalTypes.UInt64)
        | "list_aggregate"
        | "list_aggr"
        | "array_aggregate"
        | "array_aggr"
        | "aggregate" ->
            if args.Length < 2 then fail binder span $"{name}() takes a list and the name of an aggregate" (Some $"Write {name}(list, 'sum').")
            let wanted = (stringLiteral 1).ToLowerInvariant()
            match aggregates.TryFind wanted with
            | Some made -> ofItems made $"{name}(..., '{wanted}')" (List.zip (call.Arguments |> List.map (fun a -> a.Span)) args |> List.skip 2)
            | None ->
                let known = aggregates |> Map.toList |> List.map fst
                let hint = SqlNames.suggest wanted known |> Option.map (fun n -> $"Did you mean '{n}'?") |> Option.defaultValue (String.Join(", ", known) |> fun all -> $"Those there are: {all}.")
                let reason = if SqlCalls.aggregateNames.Contains wanted then $"The aggregate {wanted}() is made of more than one value of a row, and none of a list's items" else $"{name}() knows no aggregate '{wanted}'"
                fail binder call.Arguments.[1].Span reason (Some hint)
        | _ when ofOneList.Contains name ->
            arity [ 1 ]
            ofItems aggregates.[name.Substring(name.IndexOf '_' + 1)] $"{name}()" []
        | _ -> f.NotHere()
