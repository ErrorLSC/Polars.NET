namespace Kaminari.Samidare.Sql

open System
open System.Collections.Frozen
open System.Collections.Generic
open Kaminari.Samidare.IR

/// What a function call is by its name (an aggregate, a window function), and what expressions hold.
module internal SqlCalls =
    open SqlBinding

    let aggregateNames =
        set [ "count"; "sum"; "avg"; "min"; "max"; "stddev"; "stddev_samp"; "stddev_pop"; "variance"; "var_samp"; "var_pop"
              "median"; "quantile_cont"; "quantile_disc"; "bool_and"; "bool_or"; "every"; "any_value"; "single"; "count_if"; "bit_and"; "bit_or"; "bit_xor"; "approx_count_distinct"; "array_agg"; "list"; "string_agg"; "listagg"; "group_concat"
              "arg_min"; "arg_max"; "min_by"; "max_by"; "mode"; "first"; "last"; "json_group_array"; "json_group_object"; "json_group_structure"
              "corr"; "covar_pop"; "covar_samp"; "regr_count"; "regr_slope"; "regr_intercept"; "regr_r2"; "regr_avgx"; "regr_avgy"; "regr_sxx"; "regr_syy"; "regr_sxy"
              "approx_quantile"; "approx_top_k"; "arg_max_null"; "arg_max_nulls_last"; "arg_min_null"; "arg_min_nulls_last"; "decimal_average"; "entropy"; "favg"; "fsum"
              "geomean"; "histogram"; "histogram_exact"; "kurtosis"; "kurtosis_pop"; "mad"; "product"; "reservoir_quantile"; "sem"; "skewness"; "wavg" ]

    /// Aggregates that are a list of the group's values, or made of one: FILTER, DISTINCT and ORDER BY inside the call say which rows it is of and in which order.
    let listNames = set [ "array_agg"; "list"; "string_agg"; "listagg"; "group_concat"; "json_group_array"; "json_group_object"; "json_group_structure" ]

    /// Aggregates whose value may be a NULL of a row's own: FILTER leaves rows out for them, and does not make their values NULL.
    let ofARowNames = set [ "first"; "last"; "arg_max_null"; "arg_min_null"; "arg_max_nulls_last"; "arg_min_nulls_last" ]

    let rankNames = set [ "rank"; "dense_rank"; "row_number" ]

    /// Window functions placing a row among its partition's rows.
    let distributionNames = set [ "ntile"; "percent_rank"; "cume_dist" ]

    /// Window functions reading other rows' values.
    let navigationNames = set [ "lag"; "lead"; "first_value"; "last_value"; "nth_value"; "fill" ]

    /// Functions of two lists of numbers, taken as vectors.
    let vectorNames =
        set [ "list_distance"; "list_cosine_similarity"; "list_cosine_distance"; "list_inner_product"; "list_dot_product"; "list_negative_inner_product"; "list_negative_dot_product"
              "array_distance"; "array_cosine_similarity"; "array_cosine_distance"; "array_inner_product"; "array_dot_product"; "array_negative_inner_product"; "array_negative_dot_product" ]

    /// Functions of a list and of what is worked out for each item of it (`x -> x + 1`).
    let itemNames = SqlLexer.itemFunctions

    /// Functions of two names: DuckDB's other one, and the one it has here.
    let otherNames =
        [ "arbitrary", "first"; "argmax", "arg_max"; "argmin", "arg_min"; "array_has", "list_contains"; "count_star", "count"; "countif", "count_if"
          "current_localtime", "localtime"; "current_localtimestamp", "localtimestamp"; "datetrunc", "date_trunc"; "get_current_time", "current_time"
          "get_current_timestamp", "now"; "geometric_mean", "geomean"; "get_type", "typeof"; "kahan_sum", "fsum"; "list_pack", "list_value"; "unpivot_list", "list_value"; "mean", "avg"; "quantile", "quantile_disc"; "rank_dense", "dense_rank"
          "sum_no_overflow", "sum"; "sumkahan", "fsum"; "uuidv4", "uuid"; "weekday", "dayofweek"; "weighted_avg", "wavg" ]
        |> dict
        |> _.ToFrozenDictionary()

    let functionName (call: SqlFunctionCall) =
        match call.Name with
        | [ name ] ->
            let name = name.Text.ToLowerInvariant()
            match otherNames.TryGetValue name with
            | true, known -> Some known
            | _ -> Some name
        | _ -> None

    /// UNNEST of a list, and how many levels of lists and then of structs it takes apart: one, or as many as `max_depth := n` says (`recursive := true`: all), which the parser
    /// puts behind the list as a number.
    let (|Unnest|_|) (call: SqlFunctionCall) =
        match functionName call, call.Arguments with
        | Some "unnest", [ list ] -> Some(list, 1)
        | Some "unnest", [ list; { Kind = SqlExprKind.Literal(SqlLiteral.Integer depth) } ] -> Some(list, int depth)
        | _ -> None

    /// Whether a function call is an aggregate over a group (not a window).
    let isAggregateCall (call: SqlFunctionCall) =
        call.Over.IsNone && (functionName call |> Option.exists aggregateNames.Contains)

    /// Whether an expression holds an aggregate over a group outside subqueries (a window's arguments count: in
    /// `avg(sum(x)) OVER ()` the query aggregates). `known` has the answer for those asked before: one that stands in the query several times over (a name of SELECT read by the items behind it,
    /// `a + a AS b, b + b AS c, ...`) is looked at once.
    let rec containsAggregateIn (known: Dictionary<SqlExpr, bool>) (e: SqlExpr) : bool =
        let contains = containsAggregateIn known
        match e.Kind with
        | SqlExprKind.Column _ | SqlExprKind.Literal _ -> false
        | _ ->
        match known.TryGetValue e with
        | true, answer -> answer
        | _ ->
            let answer =
                match e.Kind with
                | SqlExprKind.Function call when isAggregateCall call -> true
                // (One of the items a function is worked out for is refused there: it makes no groups of the query's rows.)
                | SqlExprKind.Lambda(items, body) -> containsAggregateBeside items body
                | SqlExprKind.Function call ->
                    call.Arguments |> List.exists contains
                    || call.OrderBy |> List.exists (fun o -> contains o.Expr)
                    || call.Filter |> Option.exists contains
                    || (call.Over
                        |> Option.exists (fun w -> w.PartitionBy |> List.exists contains || w.OrderBy |> List.exists (fun o -> contains o.Expr)))
                | _ -> children e |> List.exists contains
            known.[e] <- answer
            answer

    and containsAggregate (e: SqlExpr) : bool = containsAggregateIn (Dictionary<SqlExpr, bool>(HashIdentity.Reference)) e

    /// Whether an expression has an aggregate that reads none of `items`.
    and containsAggregateBeside (items: SqlIdentifier list) (e: SqlExpr) : bool =
        let rec reads (e: SqlExpr) =
            match e.Kind with
            | SqlExprKind.Column name -> items |> List.exists (fun i -> SqlNames.matches name.Head i.Text)
            | _ -> children e |> List.exists reads
        match e.Kind with
        | SqlExprKind.Function call when isAggregateCall call -> not (reads e)
        | SqlExprKind.Lambda(inner, body) -> containsAggregateBeside (inner @ items) body
        | _ -> children e |> List.exists (containsAggregateBeside items)

    /// An item of a list written out as the items it stands for: those of a list given beside the text, else itself.
    and itemsOf (item: SqlExpr) : SqlExpr list =
        match item.Kind with
        | SqlExprKind.ListParameter list -> list.Literals |> List.map (fun value -> { item with Kind = SqlExprKind.Literal value })
        | _ -> [ item ]

    /// The expressions directly under one (not inside subqueries).
    and children (e: SqlExpr) : SqlExpr list =
        Depth.check ()
        match e.Kind with
        | SqlExprKind.Literal _
        | SqlExprKind.ListParameter _
        | SqlExprKind.Column _
        | SqlExprKind.AllColumns
        | SqlExprKind.Exists _
        | SqlExprKind.ScalarSubquery _ -> []
        | SqlExprKind.Row items -> items
        | SqlExprKind.Unary(_, a)
        | SqlExprKind.IsNull(a, _)
        | SqlExprKind.Field(a, _)
        | SqlExprKind.Cast(a, _, _)
        | SqlExprKind.ToColumn(a, _, _)
        | SqlExprKind.Extract(_, a)
        | SqlExprKind.InSubquery(a, _, _)
        | SqlExprKind.Quantified(a, _, _, _) -> [ a ]
        | SqlExprKind.Binary(_, a, b)
        | SqlExprKind.Subscript(a, b)
        | SqlExprKind.IsDistinctFrom(a, b, _) -> [ a; b ]
        | SqlExprKind.MapLiteral entries -> entries |> List.collect (fun (k, v) -> [ k; v ])
        | SqlExprKind.ArrayLiteral items -> items
        | SqlExprKind.Series series -> series.Arguments
        | SqlExprKind.StructLiteral fields -> fields |> List.map snd
        | SqlExprKind.StructInsert(a, fields) -> a :: List.map snd fields
        | SqlExprKind.Lambda(_, body) -> [ body ]
        | SqlExprKind.Slice(a, low, high, step) -> a :: Option.toList low @ Option.toList high @ Option.toList step
        | SqlExprKind.Between(a, b, c, _) -> [ a; b; c ]
        | SqlExprKind.InList(a, items, _) -> a :: items
        | SqlExprKind.Like(a, b, escape, _)
        | SqlExprKind.ILike(a, b, escape, _) -> a :: b :: Option.toList escape
        | SqlExprKind.RLike(a, b, _) -> [ a; b ]
        | SqlExprKind.Case(operand, whens, otherwise) ->
            Option.toList operand @ (whens |> List.collect (fun (t, v) -> [ t; v ])) @ Option.toList otherwise
        | SqlExprKind.Function call ->
            call.Arguments
            @ (call.OrderBy |> List.map (fun o -> o.Expr))
            @ Option.toList call.Filter
            @ (call.Over |> Option.map (fun w -> w.PartitionBy @ (w.OrderBy |> List.map (fun o -> o.Expr))) |> Option.defaultValue [])

    /// Whether an expression holds a window function, a subquery or grouping() (none is a grouping key); `known` as in containsAggregateIn.
    let rec holdsWindowOrSubquery (known: Dictionary<SqlExpr, bool>) (e: SqlExpr) =
        match e.Kind with
        | SqlExprKind.Function { Over = Some _ }
        | SqlExprKind.Exists _
        | SqlExprKind.ScalarSubquery _
        | SqlExprKind.InSubquery _
        | SqlExprKind.Quantified _ -> true
        | SqlExprKind.Function call when functionName call = Some "grouping" -> true
        | SqlExprKind.Column _ | SqlExprKind.Literal _ -> false
        | _ ->
            match known.TryGetValue e with
            | true, answer -> answer
            | _ ->
                let answer = children e |> List.exists (holdsWindowOrSubquery known)
                known.[e] <- answer
                answer

    /// How many calls within an expression give rows in SELECT: UNNEST and its like.
    let rec rowCalls (e: SqlExpr) : int =
        let own =
            match e.Kind with
            | SqlExprKind.Function call when (match functionName call with Some("unnest" | "generate_subscripts" | "regexp_split_to_table") -> true | _ -> false) -> 1
            | _ -> 0
        own + (children e |> List.sumBy rowCalls)
