namespace Kaminari.Samidare.Sql

open System
open System.Collections.Generic
open System.Globalization
open System.Text
open System.Text.RegularExpressions
open Kaminari.Samidare.IR
open Kaminari.Sazanami.Text

/// The calls of functions that give another value each time, counted: each written is a function of its own.
module internal SqlRandom =
    let mutable places = 0L

/// A bound expression: the IR expression and its SQL type.
type internal SqlValue = { Expr: ScalarExpr; Type: LogicalType }

/// A subquery bound for an expression: the IR scope number its OuterColumns carry, its plan and its columns.
type internal SqlSubquery =
    { Scope: int
      Plan: LogicalPlan
      Columns: (string * LogicalType) list }

/// What expressions were bound to over the rows of a query, and what is known of them, by the object: over groups each expression is bound as one of a row first, to look for it among the keys, and
/// then what it is made of, each again; every part would be bound as often as it is deep.
type internal SqlBoundOnce() =
    let bound = Dictionary<SqlScope, Dictionary<SqlExpr, SqlValue>>(HashIdentity.Reference)

    /// Whether an expression holds an aggregate, and whether a window or a subquery: of those asked for.
    member val Aggregates = Dictionary<SqlExpr, bool>(HashIdentity.Reference)
    member val Others = Dictionary<SqlExpr, bool>(HashIdentity.Reference)

    member _.In(scope: SqlScope) =
        match bound.TryGetValue scope with
        | true, known -> known
        | _ ->
            let known = Dictionary<SqlExpr, SqlValue>(HashIdentity.Reference)
            bound.Add(scope, known)
            known

/// The groups an aggregating query's expressions are bound over.
type internal SqlGrouping =
    { /// Each grouping key bound over the input, and the value that holds it once grouped.
      Keys: (ScalarExpr * SqlValue) list
      /// Adds an aggregate over the input and gives the value that holds it once grouped.
      Aggregate: SqlValue -> SqlValue
      /// `grouping(key)` for the key at this index: the value the grouping sets give it, None without grouping sets.
      GroupingOf: int -> SqlValue option
      Once: SqlBoundOnce }

[<RequireQualifiedAccess>]
type internal SqlAggregates =
    /// Aggregates are refused here; the text names where (`in WHERE`).
    | Refused of where: string
    | Grouped of SqlGrouping

/// What `unnest(list)` is where an expression is bound.
[<RequireQualifiedAccess>]
type internal SqlUnnests =
    /// Refused here; the text names where. (Where window functions are refused UNNEST is too, by the same name.)
    | Refused of where: string
    /// The value that holds the item of a list, given the list: the query repeats its rows for the items.
    | Items of (SqlValue -> SqlValue)

/// What an expression is bound in.
type internal SqlBinder =
    { Text: string
      /// The time zone the clocks of the query show (ISqlCatalog.TimeZone).
      Zone: string
      /// Where the functions that are not SQL's own come from.
      Catalog: ISqlCatalog
      Scope: SqlScope
      /// The columns that are one value written out, by the names of the IR: the parameters of a function given literals.
      Known: Map<string, ScalarExpr>
      Aggregates: SqlAggregates
      /// Where window functions are refused, the text naming where; None where they are allowed (SELECT, ORDER BY).
      WindowsRefused: string option
      Unnests: SqlUnnests
      /// Binds a subquery inside this binder's scope.
      Subquery: SqlBinder -> SqlQuery -> SqlSubquery
      /// A scope number no subquery of the translation has (for one more subquery over a bound subquery's plan).
      NextScope: unit -> int
      /// Why the engine does not run a window, as what follows the function's name, and what to write instead.
      WindowRefusal: ScalarExpr -> (string * string option) option
      /// Where an expression of a query over groups is bound as one of a row: what was already. Else none.
      Once: SqlBoundOnce option }

/// What the items of range or generate_series are, made of its numbers.
[<RequireQualifiedAccess>]
type internal SqlSeriesItem =
    /// The number itself, of this type.
    | Number of LogicalType
    /// The date so many days from 1970-01-01.
    | Day
    /// The date so many months from this one, its day of the month kept, or the month's last (January 31, February 29, March 31: none is worked out of the one before it).
    | MonthsFrom of ScalarExpr

/// The numbers of range or generate_series as expressions over BIGINT: `First`, a `Step` apart, before `Stop` or up to it; and what each is a number of.
type internal SqlSeriesNumbers =
    { IncludesStop: bool; First: ScalarExpr; Stop: ScalarExpr; Step: ScalarExpr; Item: SqlSeriesItem }

    member this.ItemType =
        match this.Item with
        | SqlSeriesItem.Number t -> t
        | SqlSeriesItem.Day
        | SqlSeriesItem.MonthsFrom _ -> LogicalTypes.Date

    /// The type that holds the numbers: of dates they lie between two dates, or are the months between two.
    member this.NumberType =
        match this.Item with
        | SqlSeriesItem.Number t -> t
        | SqlSeriesItem.Day
        | SqlSeriesItem.MonthsFrom _ -> LogicalTypes.Int32

    /// The item of a number of NumberType.
    member this.Of(number: ScalarExpr) =
        match this.Item with
        | SqlSeriesItem.Number _ -> number
        | SqlSeriesItem.Day -> SqlFunctions.dateOfDays number
        | SqlSeriesItem.MonthsFrom start -> ScalarExpr.Function(ScalarFunction.DtOffsetMonths, [ start; number ], LogicalTypes.Date)

    /// How many there are.
    member this.Count =
        ScalarExpr.Function(ScalarFunction.SeriesCount this.IncludesStop, [ this.First; this.Stop; this.Step; ScalarExprOps.unguarded ], LogicalTypes.Int64)

    /// The number at an index, from 0.
    member this.At(index: ScalarExpr) =
        let isLiteral n (e: ScalarExpr) = (e = ScalarExpr.Literal(LiteralValue.Int64 n))
        let distance = if isLiteral 1L this.Step then index else ScalarExpr.Binary(BinaryOp.Multiply, index, this.Step)
        if isLiteral 0L this.First then distance else ScalarExpr.Binary(BinaryOp.Add, this.First, distance)

    /// The item at an index, from 0. A number its type does not hold fails.
    member this.ItemAt(index: ScalarExpr) =
        match this.Item with
        | SqlSeriesItem.Number t when t.Display = LogicalTypes.Int64.Display -> this.At index
        | SqlSeriesItem.Number t -> ScalarExprOps.checkedNarrow t ScalarExprOps.unguarded (this.At index)
        | _ -> this.Of(ScalarExpr.Cast(this.At index, this.NumberType, false))

/// Binds expressions (sql-frontend design, S2): names to columns, SQL's types and functions to the IR's.
module internal SqlExpressions =

    let fail (binder: SqlBinder) (span: SqlSpan) (reason: string) (suggestion: string option) : 'T =
        raise (SqlException(reason, binder.Text, span, suggestion))

    let private value expr t = { Expr = expr; Type = t }
    let private lit (v: LiteralValue) = ScalarExpr.Literal v
    let private nullOf (t: LogicalType) = value (lit (LiteralValue.Null t)) t
    let private boolLit b = value (lit (LiteralValue.Bool b)) LogicalTypes.Boolean

    let private aggregateNames =
        set [ "count"; "sum"; "avg"; "min"; "max"; "stddev"; "stddev_samp"; "stddev_pop"; "variance"; "var_samp"; "var_pop"
              "median"; "quantile_cont"; "quantile_disc"; "bool_and"; "bool_or"; "every"; "any_value"; "single"; "count_if"; "bit_and"; "bit_or"; "bit_xor"; "approx_count_distinct"; "array_agg"; "list"; "string_agg"; "listagg"; "group_concat"
              "arg_min"; "arg_max"; "min_by"; "max_by"; "mode"; "first"; "last"
              "corr"; "covar_pop"; "covar_samp"; "regr_count"; "regr_slope"; "regr_intercept"; "regr_r2"; "regr_avgx"; "regr_avgy"; "regr_sxx"; "regr_syy"; "regr_sxy" ]
    /// Aggregates that are a list of the group's values, or made of one: FILTER, DISTINCT and ORDER BY inside the call say which rows it is of and in which order.
    let private listNames = set [ "array_agg"; "list"; "string_agg"; "listagg"; "group_concat" ]
    let private rankNames = set [ "rank"; "dense_rank"; "row_number" ]
    /// Window functions placing a row among its partition's rows.
    let private distributionNames = set [ "ntile"; "percent_rank"; "cume_dist" ]
    /// Window functions reading other rows' values.
    let private navigationNames = set [ "lag"; "lead"; "first_value"; "last_value"; "nth_value" ]
    /// Functions of two lists of numbers, taken as vectors.
    let private vectorNames =
        set [ "list_distance"; "list_cosine_similarity"; "list_cosine_distance"; "list_inner_product"; "list_dot_product"; "list_negative_inner_product"; "list_negative_dot_product"
              "array_distance"; "array_cosine_similarity"; "array_cosine_distance"; "array_inner_product"; "array_dot_product"; "array_negative_inner_product"; "array_negative_dot_product" ]

    let private scalarNames =
        vectorNames
        + set
            [ "abs"; "round"; "upper"; "lower"; "substr"; "substring"; "left"; "right"; "concat"; "coalesce"; "nullif"; "length"; "char_length"; "isnan"; "grouping"
              "map"; "element_at"; "map_contains_key"; "map_contains"; "cardinality"; "map_keys"; "map_values"; "map_entries"; "map_from_entries"; "struct_extract"
              "character_length"; "octet_length"; "trim"; "ltrim"; "rtrim"; "replace"; "strpos"; "instr"; "lpad"; "rpad"; "reverse"; "starts_with"; "ends_with"
              "contains"; "concat_ws"; "split_part"; "substring_index"; "string_split"; "str_split"; "split"; "string_to_array"
              "regexp_matches"; "regexp_full_match"; "regexp_replace"; "regexp_extract"; "regexp_extract_all"; "regexp_split_to_array"; "str_split_regex"; "string_split_regex"; "regexp_escape"
              "ifnull"; "greatest"; "least"; "xor"; "bit_count"; "repeat"; "chr"; "ascii"; "unicode"; "ord"; "translate"; "strlen"; "normalize"; "is_normalized"; "nfc_normalize"
              "md5"; "sha1"; "sha256"; "hex"; "to_hex"; "unhex"; "from_hex"; "to_base64"; "base64"; "from_base64"; "encode"; "decode"; "levenshtein"; "editdist3"; "hash"; "typeof"; "iif"; "format"; "printf"; "random"
              "json_extract"; "json_extract_path"; "json_extract_string"; "json_extract_path_text"; "json_value"; "json_query"; "json_type"; "json_array_length"; "json_keys"; "json_exists"; "json_valid"; "from_json"; "json_transform"
              "floor"; "ceil"; "ceiling"; "trunc"; "sign"; "mod"; "sqrt"; "cbrt"; "exp"; "ln"; "log"; "log10"; "log2"; "power"; "pow"; "pi"; "degrees"; "radians"
              "sin"; "cos"; "tan"; "asin"; "acos"; "atan"; "atan2"; "sinh"; "cosh"; "tanh"
              "date_trunc"; "time_bucket"; "date_bin"; "date_part"; "datepart"; "date_diff"; "datediff"; "date_sub"; "datesub"; "last_day"
              "year"; "quarter"; "month"; "day"; "dayofmonth"; "dayofweek"; "dayofyear"; "hour"; "minute"; "second"; "isodow"
              "gen_random_uuid"; "uuid"; "timezone"; "now"; "current_timestamp"; "transaction_timestamp"; "today"; "current_date"; "localtimestamp"; "localtime"; "current_time"; "to_timestamp"
              "strftime"; "strptime"; "try_strptime"; "make_date"; "make_time"; "make_timestamp"
              "week"; "weekofyear"; "isoyear"; "yearweek"; "decade"; "century"; "millennium"; "millisecond"; "microsecond"; "epoch"; "epoch_ms"
              "if"; "dayname"; "monthname"; "lcase"; "ucase"; "prefix"; "suffix"; "bit_length"; "cot"; "isinf"; "isfinite"
              "array_length"; "len"; "list_contains"; "array_contains"; "list_has"; "list_slice"; "array_slice"; "list_reverse"; "array_reverse"
              "list_sort"; "array_sort"; "list_reverse_sort"; "array_reverse_sort"; "list_distinct"; "array_distinct"
              "list_min"; "list_max"; "list_sum"; "list_avg"; "array_to_string"; "list_concat"; "array_concat"; "list_cat"; "array_cat"; "list_append"; "array_append"; "array_push_back"; "list_prepend"; "array_prepend"; "array_push_front"
              "list_transform"; "array_transform"; "list_apply"; "array_apply"; "list_filter"; "array_filter"; "list_zip"; "array_zip"; "unnest"; "flatten"; "list_mode"; "array_mode"
              "list_position"; "list_indexof"; "array_position"; "array_indexof"; "list_intersect"; "array_intersect"; "list_has_any"; "array_has_any"; "list_has_all"; "array_has_all" ]

    /// Functions of a list and of what is worked out for each item of it (`x -> x + 1`).
    let private itemNames = SqlLexer.itemFunctions

    /// The names of SQL's own functions.
    let private ownNames = Set.unionMany [ aggregateNames; rankNames; navigationNames; distributionNames; scalarNames ]

    /// Whether a name, in any case, is one SQL has itself: of a function, or a word that stands for something else in front of a parenthesis.
    let isOwnName (name: string) =
        ownNames.Contains(name.ToLowerInvariant()) || itemNames.Contains(name.ToLowerInvariant()) || SqlParser.ownFunctions.Contains name || SqlParser.fileFunctions.Contains name || SqlLexer.isReserved name

    let private functionName (call: SqlFunctionCall) =
        match call.Name with
        | [ name ] -> Some(name.Text.ToLowerInvariant())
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
    and private containsAggregateBeside (items: SqlIdentifier list) (e: SqlExpr) : bool =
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
        | SqlExprKind.Slice(a, low, high) -> a :: Option.toList low @ Option.toList high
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
    let rec private holdsWindowOrSubquery (known: Dictionary<SqlExpr, bool>) (e: SqlExpr) =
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

    // ----------------------------------------------------------------------------------------------------------
    // Casts and literals
    // ----------------------------------------------------------------------------------------------------------

    /// A string literal read as a date or a timestamp, for an implicit cast (`d_date > '2000-01-01'`).
    /// A date or a timestamp literal read by the ISO 8601 forms, as a cast of text reads it (ScalarFunction.StrIsoTemporal):
    /// a date, or a date and a time after `T` or a space, seconds and their fraction optional; a date is the date of
    /// such text. A time of day is one alone. An instant has an offset, or is what the clocks of `zone` show. So is a UUID read, as a cast of text reads it. None when the text is neither.
    let private tryParseTemporal (zone: string) (text: string) (target: LogicalType) : LiteralValue option =
        // (By the reader of the engine's casts, so that a text written in the query and one of a row say the same.)
        let bytes = Encoding.UTF8.GetBytes(text.Trim())
        if SqlTypes.classify target = SqlTypeClass.Instant then
            match IsoTemporal.TryReadInstant(ReadOnlySpan bytes, TimeZoneOffsets.For zone) with
            | true, nanos ->
                let ticks: int64 = Int128.op_Explicit (nanos / Int128.op_Implicit TimeSpan.NanosecondsPerTick)
                let ticks = DateTime.UnixEpoch.Ticks + ticks
                if ticks < 0L || ticks > DateTime.MaxValue.Ticks then None else Some(LiteralValue.DateTimeOffset(DateTimeOffset(ticks, TimeSpan.Zero)))
            | _ -> None
        elif SqlTypes.classify target = SqlTypeClass.Uuid then
            match Kaminari.Sazanami.Blocks.TextBlocks.TryReadUuid(ReadOnlySpan bytes) with
            | true, uuid -> Some(LiteralValue.Uuid uuid)
            | _ -> None
        elif SqlTypes.classify target = SqlTypeClass.Time then
            match IsoTemporal.TryReadClock(ReadOnlySpan bytes) with
            | true, nanos -> Some(LiteralValue.TimeOnly(TimeOnly(nanos / TimeSpan.NanosecondsPerTick)))
            | _ -> None
        else
        match IsoTemporal.TryReadMoment(ReadOnlySpan bytes) with
        | true, nanos ->
            let ticks: int64 = Int128.op_Explicit (nanos / Int128.op_Implicit TimeSpan.NanosecondsPerTick)
            let d = DateTime.SpecifyKind(DateTime.UnixEpoch.AddTicks ticks, DateTimeKind.Unspecified)
            if SqlTypes.classify target = SqlTypeClass.Date then Some(LiteralValue.Date(DateOnly.FromDateTime d)) else Some(LiteralValue.DateTime d)
        | _ -> None

    let private parseTemporal (binder: SqlBinder) (span: SqlSpan) (text: string) (target: LogicalType) : LiteralValue =
        match tryParseTemporal binder.Zone text target, SqlTypes.classify target with
        | Some value, _ -> value
        | None, SqlTypeClass.Date -> fail binder span $"'{text}' is not a date" (Some "Write dates as 'YYYY-MM-DD' (a time after it is dropped); strptime(text, format) reads other forms.")
        | None, SqlTypeClass.Time -> fail binder span $"'{text}' is not a time of day" (Some "Write times as 'HH:MM' or 'HH:MM:SS.ffffff', from 00:00 to before 24:00.")
        | None, SqlTypeClass.Uuid -> fail binder span $"'{text}' is not a UUID" (Some "A UUID is 32 hexadecimal digits, as '47183823-2574-4bfd-b411-99ed177d3e43'.")
        | None, SqlTypeClass.Instant -> fail binder span $"'{text}' is not an instant" (Some "Write them as 'YYYY-MM-DD HH:MM:SS+HH:MM'; without an offset they are in the time zone of the query.")
        | None, _ when (tryParseTemporal binder.Zone text LogicalTypes.DatetimeUtc).IsSome ->
            fail binder span $"'{text}' has an offset, and a TIMESTAMP has no time zone" (Some $"Write TIMESTAMPTZ '{text}' for the instant.")
        | None, _ -> fail binder span $"'{text}' is not a timestamp" (Some "Write timestamps as 'YYYY-MM-DD HH:MM:SS'; strptime(text, format) reads other forms.")

    /// Text without its leading and trailing white space, as SQL reads a number or a date from it.
    let private trimmed (text: ScalarExpr) =
        ScalarExpr.Function(ScalarFunction.Strip, [ text; lit (LiteralValue.Null LogicalTypes.String) ], LogicalTypes.String)

    /// Whether every value of the integer type `from` is one of `target`.
    let private holds (target: int * bool) (from: int * bool) =
        match target, from with
        | (bits, true), (b, true) -> bits >= b
        | (bits, true), (b, false) -> bits > b
        | (bits, false), (b, false) -> bits >= b
        | _ -> false

    /// A numeric literal as a literal of a wider type (an integer literal compared with a BIGINT column is a BIGINT, so
    /// an IN list stays a list of literals), or None.
    let private widenLiteral (expr: ScalarExpr) (target: LogicalType) : ScalarExpr option =
        let integer =
            match expr with
            | ScalarExpr.Literal(LiteralValue.Int16 v) -> Some(int64 v)
            | ScalarExpr.Literal(LiteralValue.Int32 v) -> Some(int64 v)
            | ScalarExpr.Literal(LiteralValue.Int64 v) -> Some v
            | _ -> None
        let exact =
            match expr, integer with
            | _, Some v -> Some(decimal v)
            | ScalarExpr.Cast(ScalarExpr.Literal(LiteralValue.Decimal m), _, _), _ -> Some m
            | _ -> None
        match SqlTypes.classify target, integer, exact with
        | SqlTypeClass.Integer(8, true), Some v, _ when v >= int64 SByte.MinValue && v <= int64 SByte.MaxValue -> Some(lit (LiteralValue.Int8(sbyte v)))
        | SqlTypeClass.Integer(8, false), Some v, _ when v >= 0L && v <= int64 Byte.MaxValue -> Some(lit (LiteralValue.UInt8(byte v)))
        | SqlTypeClass.Integer(16, false), Some v, _ when v >= 0L && v <= int64 UInt16.MaxValue -> Some(lit (LiteralValue.UInt16(uint16 v)))
        | SqlTypeClass.Integer(32, false), Some v, _ when v >= 0L && v <= int64 UInt32.MaxValue -> Some(lit (LiteralValue.UInt32(uint32 v)))
        | SqlTypeClass.Integer(64, false), _, Some m when m >= 0m && m <= decimal UInt64.MaxValue && Decimal.Truncate m = m -> Some(lit (LiteralValue.UInt64(uint64 m)))
        | SqlTypeClass.Integer(16, true), Some v, _ when v >= int64 Int16.MinValue && v <= int64 Int16.MaxValue -> Some(lit (LiteralValue.Int16(int16 v)))
        | SqlTypeClass.Integer(32, true), Some v, _ when v >= int64 Int32.MinValue && v <= int64 Int32.MaxValue -> Some(lit (LiteralValue.Int32(int v)))
        | SqlTypeClass.Integer(64, true), Some v, _ -> Some(lit (LiteralValue.Int64 v))
        | SqlTypeClass.Decimal _, _, Some m -> Some(ScalarExpr.Cast(lit (LiteralValue.Decimal m), target, false))
        | SqlTypeClass.Floating 64, _, Some m -> Some(lit (LiteralValue.Float64(float m)))
        | SqlTypeClass.Floating 32, _, Some m -> Some(lit (LiteralValue.Float32(float32 m)))
        | _ -> None

    /// The mean of decimals of `p` digits and `s` places by their total and how many they are (0: NULL): a decimal (Spark: p + 4, s + 4). The
    /// IR's Mean of decimals is LINQ's.
    let private decimalMean (p: int, s: int) (total: ScalarExpr) (count: ScalarExpr) : SqlValue =
        let p', s' = SqlTypes.fitDecimal (p + 4) (s + 4)
        let result = SqlTypes.decimal (p', s')
        let wide = SqlTypes.decimal (SqlTypes.maxPrecision, s')
        // No values: the count is made null rather than 0 (the engine raises on a decimal division by zero).
        let none = ScalarExpr.Binary(BinaryOp.Eq, ScalarExpr.Cast(count, LogicalTypes.Int64, false), lit (LiteralValue.Int64 0L))
        let divisor = ScalarExpr.Conditional(none, lit (LiteralValue.Null wide), ScalarExpr.Cast(count, wide, false))
        value (ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.Divide, ScalarExpr.Cast(total, wide, false), divisor), result, false)) result

    /// Lists of one type as lists of another: their items by `item`, where they are of two types, and lists a type says no
    /// size of as ones of a fixed size by `sized`.
    let private listsAs (item: ScalarExpr -> ScalarExpr) (sized: ScalarExpr -> ScalarExpr) (from: LogicalType, fromItem: LogicalType) (target: LogicalType, targetItem: LogicalType) (e: ScalarExpr) =
        match e, SqlTypes.fixedSize target with
        | ScalarExpr.Literal(LiteralValue.EmptyList _), None -> lit (LiteralValue.EmptyList targetItem)
        | _, size ->
            let any = LogicalType.ListOf targetItem
            let same = fromItem.Display = targetItem.Display || SqlTypes.sameNested fromItem targetItem
            let items = if same then e else ScalarExpr.Function(ScalarFunction.ListEval, [ e; item (ScalarExpr.Column "") ], any)
            match (if same then SqlTypes.fixedSize from else None), size with
            | has, wanted when has = wanted -> items
            | Some _, None -> ScalarExpr.Cast(items, any, true)
            | _ -> sized items

    /// A field of a struct.
    let private fieldOf (whole: ScalarExpr) (name: string, t: LogicalType) : ScalarExpr =
        ScalarExpr.Function(ScalarFunction.StructFieldByName, [ whole; lit (LiteralValue.String name) ], t)

    /// A struct of these fields.
    let private structValue (fields: (string * SqlValue) list) : SqlValue =
        let t = SqlTypes.structOf (fields |> List.map (fun (name, v) -> name, v.Type))
        // (Each value as its type: a literal's own may not be settled in the engine.)
        let typed (v: SqlValue) = match v.Expr with ScalarExpr.Literal _ when not (SqlTypes.isNull v.Type) -> ScalarExpr.Cast(v.Expr, v.Type, true) | e -> e
        value (ScalarExpr.Function(ScalarFunction.AsStruct, fields |> List.map (fun (name, v) -> ScalarExpr.Alias(typed v, name)), t)) t

    /// The fields of an item with its number.
    [<Literal>]
    let internal ItemField = "item"

    [<Literal>]
    let internal NumberField = "number"

    /// Lists side by side, as one of structs with a field for each.
    let private zipped (shortest: bool) (fields: (string * ScalarExpr * LogicalType) list) : SqlValue =
        let t = LogicalType.ListOf(SqlTypes.structOf (fields |> List.map (fun (name, _, item) -> name, item)))
        value (ScalarExpr.Function(ScalarFunction.ListZip shortest, fields |> List.map (fun (name, list, _) -> ScalarExpr.Alias(list, name)), t)) t

    /// The type of the items UNNEST gives of a list.
    let internal unnestedItem (binder: SqlBinder) (span: SqlSpan) (list: SqlValue) : LogicalType =
        match SqlTypes.classify list.Type with
        | SqlTypeClass.List itemType -> itemType
        | other ->
            let hint =
                match other with
                | SqlTypeClass.Struct _ -> Some "The fields of a struct s are s.*."
                | SqlTypeClass.Map _ -> Some "The entries of a map m are map_entries(m)."
                | _ -> None
            fail binder span $"UNNEST takes a list, not a value of type {SqlTypes.display list.Type}" hint

    /// Lists as one of structs, the item of each list in its field and, with `number`, the items' number from 1 in that field: as long as the longest.
    let internal sideBySide (lists: (string * ScalarExpr * LogicalType) list) (number: string option) : SqlValue =
        match number with
        | None -> zipped false lists
        | Some number ->
            let longest = match lists with [ (_, list, _) ] -> list | _ -> (zipped false lists).Expr
            zipped false (lists @ [ number, ScalarExpr.Function(ScalarFunction.ListNumbers, [ longest ], LogicalType.ListOf LogicalTypes.Int64), LogicalTypes.Int64 ])

    /// Structs of one type as structs of another, each field of it made by `field` of the fields the struct has (its values by name): written out
    /// field by field, as no engine pairs fields so in a cast. A NULL struct stays NULL.
    let private structsAs (from: (string * LogicalType) list) (target: (string * LogicalType) list) (field: (string * SqlValue) list -> string * LogicalType -> ScalarExpr) (e: ScalarExpr) =
        let made (read: (string * SqlValue) list) = (structValue (target |> List.map (fun (name, t) -> name, value (field read (name, t)) t))).Expr
        match e with
        // (A struct made here: its values as they are, none worked out twice.)
        | ScalarExpr.Function(ScalarFunction.AsStruct, items, _) when items.Length = from.Length && items |> List.forall (function ScalarExpr.Alias _ -> true | _ -> false) ->
            made (List.map2 (fun item (name, t) -> name, value (match item with ScalarExpr.Alias(v, _) -> v | v -> v) t) items from)
        | _ ->
            let read = from |> List.map (fun (name, t) -> name, value (fieldOf e (name, t)) t)
            ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, e), lit (LiteralValue.Null(SqlTypes.structOf target)), made read)

    /// Structs as ones whose fields they meet in, in order: each by `field`.
    let private structsMeeting (field: LogicalType -> LogicalType -> ScalarExpr -> ScalarExpr) (from: (string * LogicalType) list) (target: (string * LogicalType) list) (e: ScalarExpr) =
        let place (name: string) = target |> List.findIndex (fun (n, _) -> n = name)
        structsAs from target (fun read (name, t) -> let _, v = read.[place name] in field v.Type t v.Expr) e

    /// Instants as what the clocks of `zone` show, without a time zone.
    let private inZone (zone: string) (e: ScalarExpr) : ScalarExpr =
        let made = ScalarExpr.Function(ScalarFunction.DtInZone zone, [ e ], LogicalTypes.Datetime)
        KnownTimes.tryFold made |> Option.defaultValue made

    /// Dates and timestamps without a time zone as the instants the clocks of `zone` show them at.
    let private fromZone (zone: string) (from: LogicalType) (e: ScalarExpr) : ScalarExpr =
        let time = if from = LogicalTypes.Datetime then e else ScalarExpr.Cast(e, LogicalTypes.Datetime, false)
        let made = ScalarExpr.Function(ScalarFunction.DtFromZone zone, [ KnownTimes.tryFold time |> Option.defaultValue time ], LogicalTypes.DatetimeUtc)
        KnownTimes.tryFold made |> Option.defaultValue made

    /// A value as type `target`, that of an instant, where it is a date or a timestamp without a time zone; else a cast.
    let private castInZone (zone: string) (from: LogicalType) (target: LogicalType) (e: ScalarExpr) : ScalarExpr =
        match SqlTypes.classify from, SqlTypes.classify target with
        | (SqlTypeClass.Date | SqlTypeClass.Timestamp), SqlTypeClass.Instant ->
            let instant = fromZone zone from e
            if target = LogicalTypes.DatetimeUtc then instant else ScalarExpr.Cast(instant, target, false)
        | _ -> ScalarExpr.Cast(e, target, false)

    /// An instant as a timestamp of the query's clocks; another value as it is.
    let private local (binder: SqlBinder) (v: SqlValue) : SqlValue =
        if SqlTypes.classify v.Type = SqlTypeClass.Instant then value (inZone binder.Zone v.Expr) LogicalTypes.Datetime else v

    /// An instant as a timestamp of UTC's clocks, whose count since 1970 is the instant's; another value as it is.
    let private utcClock (v: SqlValue) : SqlValue =
        if SqlTypes.classify v.Type = SqlTypeClass.Instant then value (inZone "UTC" v.Expr) LogicalTypes.Datetime else v

    /// A value of type `from` as the type `target` it meets another in, where a cast does it (numeric widening, of the
    /// items of lists too); times without a zone are read in `zone` where they meet instants.
    let rec widen (zone: string) (from: LogicalType) (target: LogicalType) (e: ScalarExpr) : ScalarExpr =
        if from.Display = target.Display || SqlTypes.sameNested from target then e
        else
            match SqlTypes.classify from, SqlTypes.classify target with
            | SqlTypeClass.List x, SqlTypeClass.List y -> listsAs (widen zone x y) (fun lists -> ScalarExpr.Cast(lists, target, true)) (from, x) (target, y) e
            | SqlTypeClass.Struct xs, SqlTypeClass.Struct ys -> structsMeeting (widen zone) xs ys e
            | _ -> castInZone zone from target e

    /// Lists of a fixed size as lists of any, which the functions of lists take and give; another value as it is.
    let internal ofAnySize (v: SqlValue) : SqlValue =
        match SqlTypes.fixedSize v.Type, SqlTypes.classify v.Type with
        | Some _, SqlTypeClass.List item -> value (ScalarExpr.Cast(v.Expr, LogicalType.ListOf item, true)) (LogicalType.ListOf item)
        | _ -> v

    /// Texts as instants: with an offset, or what the clocks of the query show. One that is none fails (`checks`), or is NULL.
    let private instantOfText (binder: SqlBinder) (checks: bool) (text: ScalarExpr) (target: LogicalType) : ScalarExpr =
        let inZone = LogicalType.Arrow(Apache.Arrow.Types.TimestampType(Apache.Arrow.Types.TimeUnit.Microsecond, binder.Zone))
        let read = if checks then ScalarExprOps.checkedCast inZone ScalarExprOps.unguarded (trimmed text) else ScalarExpr.Cast(trimmed text, inZone, false)
        if inZone = target then read else ScalarExpr.Cast(read, target, false)

    /// A value as type `target`, for an implicit conversion: a NULL literal typed, a numeric literal widened, a string
    /// literal read as a date, otherwise a cast (numeric widening, which cannot fail).
    let rec convert (binder: SqlBinder) (span: SqlSpan) (v: SqlValue) (target: LogicalType) : SqlValue =
        if v.Type.Display = target.Display || SqlTypes.sameNested v.Type target then v
        else
            match v.Expr, SqlTypes.classify target with
            | ScalarExpr.Literal(LiteralValue.Null _), _ -> nullOf target
            | literal, _ when (widenLiteral literal target).IsSome -> value (widenLiteral literal target).Value target
            | ScalarExpr.Literal(LiteralValue.String text), (SqlTypeClass.Date | SqlTypeClass.Time | SqlTypeClass.Timestamp | SqlTypeClass.Instant | SqlTypeClass.Uuid) ->
                let literal = lit (parseTemporal binder span text target)
                // (The literal of a timestamp counts microseconds.)
                value (match SqlTypes.classify target with
                       | SqlTypeClass.Timestamp when target <> LogicalTypes.Datetime -> ScalarExpr.Cast(literal, target, false)
                       | SqlTypeClass.Instant when target <> LogicalTypes.DatetimeUtc -> ScalarExpr.Cast(literal, target, false)
                       | _ -> literal) target
            | _, SqlTypeClass.Instant when SqlTypes.classify v.Type = SqlTypeClass.String -> value (instantOfText binder true v.Expr target) target
            | _, (SqlTypeClass.Date | SqlTypeClass.Time | SqlTypeClass.Timestamp | SqlTypeClass.Uuid) when SqlTypes.classify v.Type = SqlTypeClass.String ->
                value (ScalarExprOps.checkedCast target ScalarExprOps.unguarded (trimmed v.Expr)) target
            | _, SqlTypeClass.List y when (match SqlTypes.classify v.Type with SqlTypeClass.List _ -> true | _ -> false) ->
                let x = match SqlTypes.classify v.Type with SqlTypeClass.List x -> x | _ -> y
                value (listsAs (fun item -> (convert binder span (value item x) y).Expr) (fun lists -> ScalarExpr.Cast(lists, target, true)) (v.Type, x) (target, y) v.Expr) target
            | _, SqlTypeClass.Struct ys when (match SqlTypes.classify v.Type with SqlTypeClass.Struct _ -> true | _ -> false) ->
                let xs = match SqlTypes.classify v.Type with SqlTypeClass.Struct xs -> xs | _ -> ys
                value (structsMeeting (fun x y field -> (convert binder span (value field x) y).Expr) xs ys v.Expr) target
            | _ -> value (castInZone binder.Zone v.Type target v.Expr) target

    /// Values that meet, the whole numbers written out among them in the type of the unsigned integers beside them where it holds them (`u = 5`
    /// compares UINTEGERs, `CASE ... THEN u ELSE 0 END` is one).
    let private literalsBeside (values: SqlValue list) : SqlValue list =
        match values |> List.map (fun v -> v.Type) |> List.filter SqlTypes.isUnsigned with
        | [] -> values
        | unsigned ->
            let t = unsigned |> List.reduce (fun a b -> SqlTypes.commonNumeric a b |> Option.defaultValue a)
            values
            |> List.map (fun v ->
                match SqlTypes.classify v.Type with
                | SqlTypeClass.Integer _
                | SqlTypeClass.Decimal(_, 0) -> widenLiteral v.Expr t |> Option.map (fun e -> value e t) |> Option.defaultValue v
                | _ -> v)

    /// Two values in the type they meet in, or a failure naming both types.
    let private unify (binder: SqlBinder) (span: SqlSpan) (what: string) (a: SqlValue) (b: SqlValue) =
        let a, b = match literalsBeside [ a; b ] with [ x; y ] -> x, y | _ -> a, b
        // A known instant beside a column without a time zone, compared: the time UTC's clocks show then, and the column stays as it is, for readers to skip files by.
        let clocked (x: SqlValue) (beside: SqlValue) =
            match x.Expr, SqlTypes.classify beside.Type with
            | ScalarExpr.Literal(LiteralValue.DateTimeOffset _), (SqlTypeClass.Timestamp | SqlTypeClass.Date) when what = "compare" && binder.Zone = "UTC" -> utcClock x
            | _ -> x
        let a, b = clocked a b, clocked b a
        match SqlTypes.common a.Type b.Type with
        | Some t -> convert binder span a t, convert binder span b t, t
        | None -> fail binder span $"Cannot {what} {SqlTypes.display a.Type} and {SqlTypes.display b.Type}" (SqlTypes.nestedAdvice a.Type b.Type)

    /// Values in the one type they all meet in.
    let private unifyAll (binder: SqlBinder) (spans: SqlSpan list) (what: string) (values: SqlValue list) =
        let values = literalsBeside values
        let t =
            values
            |> List.map (fun v -> v.Type)
            |> List.reduce (fun a b ->
                match SqlTypes.common a b with
                | Some t -> t
                | None -> fail binder spans.Head $"Cannot {what} {SqlTypes.display a} and {SqlTypes.display b}" (SqlTypes.nestedAdvice a b))
        List.map2 (fun v span -> convert binder span v t) values spans, t

    /// The type and IR literal of a numeric literal as written.
    let private numberLiteral (binder: SqlBinder) (span: SqlSpan) (literal: SqlLiteral) : SqlValue =
        match literal with
        | SqlLiteral.Integer text ->
            match Int32.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture) with
            | true, v -> value (lit (LiteralValue.Int32 v)) LogicalTypes.Int32
            | _ ->
                match Int64.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture) with
                | true, v -> value (lit (LiteralValue.Int64 v)) LogicalTypes.Int64
                | _ ->
                    match Decimal.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture) with
                    | true, v ->
                        let t = SqlTypes.decimal (max 1 (text.TrimStart('0').Length), 0)
                        value (ScalarExpr.Cast(lit (LiteralValue.Decimal v), t, false)) t
                    | _ -> fail binder span $"The number {text} is too large" (Some "Write it as a floating value, with an exponent (1e30).")
        | SqlLiteral.Decimal text ->
            let point = text.IndexOf '.'
            let integral = text.Substring(0, point).TrimStart('0').Length
            let scale = text.Length - point - 1
            let precision = max 1 (integral + scale)
            match Decimal.TryParse(text, NumberStyles.AllowDecimalPoint, CultureInfo.InvariantCulture) with
            | true, v when precision <= SqlTypes.maxPrecision ->
                let t = SqlTypes.decimal (precision, scale)
                value (ScalarExpr.Cast(lit (LiteralValue.Decimal v), t, false)) t
            | _ -> fail binder span $"The number {text} has more digits than a decimal holds" (Some "Write it as a floating value, with an exponent.")
        | SqlLiteral.Float text -> value (lit (LiteralValue.Float64(Double.Parse(text, CultureInfo.InvariantCulture)))) LogicalTypes.Float64
        | _ -> invalidOp "not a number"

    // ----------------------------------------------------------------------------------------------------------
    // Expressions
    // ----------------------------------------------------------------------------------------------------------

    let private expectBoolean (binder: SqlBinder) (span: SqlSpan) (where: string) (v: SqlValue) =
        match SqlTypes.classify v.Type with
        | SqlTypeClass.Boolean -> v
        | SqlTypeClass.Null -> nullOf LogicalTypes.Boolean
        | _ -> fail binder span $"{where} must be a condition, not a value of type {SqlTypes.display v.Type}" None

    /// Structs are equal or not, and sorted; which is the lesser no comparison says (engines differ in where a NULL field stands).
    let private expectOrdered (binder: SqlBinder) (span: SqlSpan) (what: string) (t: LogicalType) =
        if SqlTypes.holdsStruct t then
            fail binder span $"{what} cannot order values of type {SqlTypes.display t}" (Some "Structs are compared by = and <>, and sorted by ORDER BY: compare their fields.")

    let private expectNumeric (binder: SqlBinder) (span: SqlSpan) (what: string) (v: SqlValue) =
        if not (SqlTypes.isNumeric v.Type || SqlTypes.isNull v.Type) then
            fail binder span $"{what} needs a number, not a value of type {SqlTypes.display v.Type}" None

    /// The fields EXTRACT and date_part() read.
    let private dateFields =
        "YEAR, ISOYEAR, QUARTER, MONTH, WEEK, YEARWEEK, DAY, DOY, DOW, ISODOW, HOUR, MINUTE, SECOND, MILLISECOND, MICROSECOND, EPOCH, DECADE, CENTURY, MILLENNIUM"

    /// The nanoseconds of a time of day since midnight, whatever its unit.
    let private nanosOfDay (time: ScalarExpr) : ScalarExpr =
        match time with
        | ScalarExpr.Literal(LiteralValue.TimeOnly t) -> lit (LiteralValue.Int64(t.Ticks * TimeSpan.NanosecondsPerTick))
        | _ -> ScalarExpr.Cast(ScalarExpr.Cast(time, LogicalTypes.Time, false), LogicalTypes.Int64, false)

    /// The microseconds of a time of day since midnight, those begun.
    let private microsOfDay (time: ScalarExpr) : ScalarExpr =
        match time with
        | ScalarExpr.Literal(LiteralValue.TimeOnly t) -> lit (LiteralValue.Int64(t.Ticks / TimeSpan.TicksPerMicrosecond))
        | _ -> ScalarExpr.Binary(BinaryOp.TruncatedDivide, nanosOfDay time, lit (LiteralValue.Int64 1_000L))

    [<Literal>]
    let private NanosPerDay = 86_400_000_000_000L

    /// The fields of a time of day.
    let private timeFields = "HOUR, MINUTE, SECOND, MILLISECOND, MICROSECOND, EPOCH"

    /// A field of a time of day, as `datePartOf` has them; EPOCH: the seconds since midnight.
    let private timePartOf (binder: SqlBinder) (span: SqlSpan) (what: string) (field: string) (time: ScalarExpr) : SqlValue =
        let nanos = nanosOfDay time
        let ofMinute (nanosEach: int64) =
            let within = ScalarExpr.Binary(BinaryOp.Modulo, nanos, lit (LiteralValue.Int64 60_000_000_000L))
            value (ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.TruncatedDivide, within, lit (LiteralValue.Int64 nanosEach)), LogicalTypes.Int32, false)) LogicalTypes.Int32
        match field with
        | "HOUR" -> value (SqlFunctions.datePart ScalarFunction.DtHour time) LogicalTypes.Int32
        | "MINUTE" -> value (SqlFunctions.datePart ScalarFunction.DtMinute time) LogicalTypes.Int32
        | "SECOND" -> value (SqlFunctions.datePart ScalarFunction.DtSecond time) LogicalTypes.Int32
        | "MILLISECOND" -> ofMinute 1_000_000L
        | "MICROSECOND" -> ofMinute 1_000L
        | "EPOCH" -> value (ScalarExpr.Binary(BinaryOp.Divide, ScalarExpr.Cast(nanos, LogicalTypes.Float64, false), lit (LiteralValue.Float64 1e9))) LogicalTypes.Float64
        | _ -> fail binder span $"{what} does not read {field} of a time of day" (Some $"Fields: {timeFields}.")

    /// A field of a date or a timestamp: `EXTRACT(field FROM v)`, `date_part('field', v)`, `year(v)`. An INTEGER, but
    /// EPOCH, a DOUBLE: the seconds since 1970-01-01 00:00:00, with their fraction.
    /// DOW counts from Sunday, 0; ISODOW from Monday, 1. WEEK is ISO 8601's: weeks start on Monday, and a year's first
    /// week is the one its first Thursday lies in, so a year's first days may be in week 52 or 53 of the year before and
    /// its last ones in week 1 of the next; ISOYEAR is the year that week belongs to, YEARWEEK both (202501).
    /// MILLISECOND and MICROSECOND count from the start of the minute, the seconds included (56789 at 13:45:56.789).
    let private datePartOf (binder: SqlBinder) (span: SqlSpan) (operandSpan: SqlSpan) (what: string) (field: string) (v: SqlValue) : SqlValue =
        // (An instant's days and hours are those the query's clocks show; the seconds since 1970 are the same anywhere.)
        let v = if field = "EPOCH" then utcClock v else local binder v
        let kind = SqlTypes.classify v.Type
        match kind with
        | SqlTypeClass.Interval when field = "EPOCH" ->
            value (ScalarExpr.Binary(BinaryOp.Divide, ScalarExpr.Cast(ScalarExpr.Cast(v.Expr, LogicalTypes.Int64, false), LogicalTypes.Float64, false), lit (LiteralValue.Float64 1_000_000.0))) LogicalTypes.Float64
        | SqlTypeClass.Time -> timePartOf binder span what field v.Expr
        | SqlTypeClass.Interval -> fail binder operandSpan $"{what} reads EPOCH, the seconds, of an interval, not {field}" (Some "Divide those: EXTRACT(EPOCH FROM b - a) / 3600.")
        | SqlTypeClass.Date
        | SqlTypeClass.Timestamp
        | SqlTypeClass.Null ->
            // (The engine counts a part in 8 or 16 bits, which `month * 100` leaves: each is made an INTEGER.)
            let part (f: ScalarFunction) = SqlFunctions.datePart f v.Expr
            // A date's time is midnight.
            let timePart (f: ScalarFunction) =
                if kind = SqlTypeClass.Date then SqlFunctions.datePart f (ScalarExpr.Cast(v.Expr, LogicalTypes.Datetime, false)) else part f
            let int32 (n: int) = lit (LiteralValue.Int32 n)
            let int64 (n: int64) = lit (LiteralValue.Int64 n)
            let bin (op: BinaryOp) (a: ScalarExpr) (b: ScalarExpr) = ScalarExpr.Binary(op, a, b)
            /// The microseconds since 1970-01-01 00:00:00.
            let micros = ScalarExpr.Cast(ScalarExpr.Cast(v.Expr, LogicalTypes.Datetime, false), LogicalTypes.Int64, false)
            /// The microseconds since the minute's start (also of the instants before 1970).
            let inMinute = bin BinaryOp.Subtract micros (bin BinaryOp.Multiply (bin BinaryOp.FloorDivide micros (int64 60_000_000L)) (int64 60_000_000L))
            let day = if kind = SqlTypeClass.Timestamp then ScalarExpr.Function(ScalarFunction.DtDate, [ v.Expr ], LogicalTypes.Date) else v.Expr
            /// The Thursday of the date's week (Monday to Sunday): the ISO week is counted in its year.
            let thursday = SqlFunctions.dateOfDays (bin BinaryOp.Add (bin BinaryOp.Subtract (SqlFunctions.daysOf day) (part ScalarFunction.DtWeekday)) (int32 4))
            let isoYear = SqlFunctions.datePart ScalarFunction.DtYear thursday
            let isoWeek = bin BinaryOp.Add (bin BinaryOp.TruncatedDivide (bin BinaryOp.Subtract (SqlFunctions.datePart ScalarFunction.DtOrdinalDay thursday) (int32 1)) (int32 7)) (int32 1)
            /// The years in spans of `n`: the first one the years 1 to n, the one before it (-1: there is no span 0) the
            /// years down to 1 - n.
            let spanOf (n: int) =
                let year = part ScalarFunction.DtYear
                ScalarExpr.Conditional(bin BinaryOp.Gt year (int32 0),
                    bin BinaryOp.TruncatedDivide (bin BinaryOp.Add year (int32 (n - 1))) (int32 n),
                    bin BinaryOp.Subtract (bin BinaryOp.TruncatedDivide year (int32 n)) (int32 1))
            match field with
            | "EPOCH" ->
                let seconds =
                    if kind = SqlTypeClass.Date then
                        bin BinaryOp.Multiply (ScalarExpr.Cast(SqlFunctions.daysOf v.Expr, LogicalTypes.Float64, false)) (lit (LiteralValue.Float64 86_400.0))
                    else bin BinaryOp.Divide (ScalarExpr.Cast(micros, LogicalTypes.Float64, false)) (lit (LiteralValue.Float64 1_000_000.0))
                if kind = SqlTypeClass.Null then nullOf LogicalTypes.Float64 else value seconds LogicalTypes.Float64
            | _ ->
                let e =
                    match field with
                    | "YEAR" -> part ScalarFunction.DtYear
                    | "MONTH" -> part ScalarFunction.DtMonth
                    | "DAY" -> part ScalarFunction.DtDay
                    | "HOUR" -> timePart ScalarFunction.DtHour
                    | "MINUTE" -> timePart ScalarFunction.DtMinute
                    | "SECOND" -> timePart ScalarFunction.DtSecond
                    | "MILLISECOND" -> ScalarExpr.Cast(bin BinaryOp.TruncatedDivide inMinute (int64 1_000L), LogicalTypes.Int32, false)
                    | "MICROSECOND" -> ScalarExpr.Cast(inMinute, LogicalTypes.Int32, false)
                    | "DOY"
                    | "DAYOFYEAR" -> part ScalarFunction.DtOrdinalDay
                    | "QUARTER" -> bin BinaryOp.TruncatedDivide (bin BinaryOp.Add (part ScalarFunction.DtMonth) (int32 2)) (int32 3)
                    | "DOW"
                    | "DAYOFWEEK" -> bin BinaryOp.Modulo (part ScalarFunction.DtWeekday) (int32 7)
                    | "ISODOW" -> part ScalarFunction.DtWeekday
                    | "WEEK"
                    | "WEEKOFYEAR" -> isoWeek
                    | "ISOYEAR" -> isoYear
                    // (Below year 1 the week is counted away from zero, as the year is.)
                    | "YEARWEEK" ->
                        let hundreds = bin BinaryOp.Multiply isoYear (int32 100)
                        ScalarExpr.Conditional(bin BinaryOp.Gt isoYear (int32 0), bin BinaryOp.Add hundreds isoWeek, bin BinaryOp.Subtract hundreds isoWeek)
                    | "DECADE" -> bin BinaryOp.TruncatedDivide (part ScalarFunction.DtYear) (int32 10)
                    | "CENTURY" -> spanOf 100
                    | "MILLENNIUM" -> spanOf 1000
                    | _ -> fail binder span $"{what} does not read {field}" (Some $"Fields: {dateFields}.")
                if kind = SqlTypeClass.Null then nullOf LogicalTypes.Int32 else value e LogicalTypes.Int32
        | _ -> fail binder operandSpan $"{what} needs a date, a time or a timestamp, not {SqlTypes.display v.Type}" None

    /// The time zone a text names.
    let private zoneNamed (binder: SqlBinder) (span: SqlSpan) (v: SqlValue) : string =
        match v.Expr with
        | ScalarExpr.Literal(LiteralValue.String zone) when not (isNull (TimeZoneOffsets.For zone)) -> zone
        | ScalarExpr.Literal(LiteralValue.String zone) -> fail binder span $"'{zone}' is no known time zone" (Some "Zones have names of the IANA database, as 'Asia/Tokyo', or are UTC or a fixed offset, as '+09:00'.")
        | _ -> fail binder span "A time zone is a text written in the query, or a parameter" None

    /// What the clock of the query says as it is run: an instant, or a day, a timestamp or a time of day of the query's time zone.
    let private clock (binder: SqlBinder) (name: string) : SqlValue =
        let now = value (ScalarExpr.Function(ScalarFunction.Now, [], LogicalTypes.DatetimeUtc)) LogicalTypes.DatetimeUtc
        let shown = local binder now
        match name with
        | "today"
        | "current_date" -> value (ScalarExpr.Function(ScalarFunction.DtDate, [ shown.Expr ], LogicalTypes.Date)) LogicalTypes.Date
        | "localtimestamp" -> shown
        | "localtime"
        | "current_time" -> value (ScalarExpr.Function(ScalarFunction.DtTime, [ shown.Expr ], LogicalTypes.Time)) LogicalTypes.Time
        | _ -> now

    /// Whether a name is one of the clock's that stand without parentheses.
    let internal isClock (name: SqlName) =
        match name with
        | [ { Quoted = false; Text = text } ] ->
            match text.ToLowerInvariant() with
            | "current_date" | "current_timestamp" | "current_time" | "localtimestamp" | "localtime" -> true
            | _ -> false
        | _ -> false

    /// The English name of the day of the week or of the month a part counts from 1 (Monday, January).
    let private nameOf (names: string list) (part: ScalarExpr) : ScalarExpr =
        List.foldBack
            (fun (number: int, name: string) (otherwise: ScalarExpr) ->
                ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Eq, part, lit (LiteralValue.Int32 number)), lit (LiteralValue.String name), otherwise))
            (names |> List.mapi (fun i name -> i + 1, name))
            (lit (LiteralValue.Null LogicalTypes.String))

    /// The ticks of a second in a timestamp type.
    let private ticksPerSecond (t: LogicalType) : int64 =
        match t with
        | LogicalType.Arrow(:? Apache.Arrow.Types.TimestampType as ts) -> Kaminari.Sazanami.Arrow.TypeSystem.ArrowTypes.UnitsPerSecond ts.Unit
        | _ -> 1_000_000L

    let private dateOf (v: SqlValue) : ScalarExpr =
        match SqlTypes.classify v.Type with
        | SqlTypeClass.Timestamp -> ScalarExpr.Function(ScalarFunction.DtDate, [ v.Expr ], LogicalTypes.Date)
        | SqlTypeClass.Null -> lit (LiteralValue.Null LogicalTypes.Date)
        | _ -> v.Expr

    /// `date_trunc('unit', v)`: the start of the unit v lies in. A date stays a date down to DAY and is a timestamp (its
    /// midnight) for the units of a day's time; a timestamp keeps its type.
    let private dateTrunc (binder: SqlBinder) (unitSpan: SqlSpan) (operandSpan: SqlSpan) (unit: string) (v: SqlValue) : SqlValue =
        let refuseUnit () = fail binder unitSpan $"'{unit}' is not a unit of date_trunc()" (Some "Units: YEAR, QUARTER, MONTH, WEEK, DAY, HOUR, MINUTE, SECOND, MILLISECOND, MICROSECOND.")
        let seconds =
            match unit with
            | "DAY" -> Some 86_400_000_000L
            | "HOUR" -> Some 3_600_000_000L
            | "MINUTE" -> Some 60_000_000L
            | "SECOND" -> Some 1_000_000L
            | "MILLISECOND" -> Some 1_000L
            | "MICROSECOND" -> Some 1L
            | _ -> None
        match SqlTypes.classify v.Type, SqlFunctions.truncateDate unit (dateOf (local binder v)), seconds with
        // The start of a day, a month ... is an instant of the clocks' own; a shorter unit's is as far behind the instant as the clocks have gone since: an hour they
        // show twice begins twice.
        | SqlTypeClass.Instant, None, None -> refuseUnit ()
        | SqlTypeClass.Instant, Some truncated, _ -> value (fromZone binder.Zone LogicalTypes.Date truncated) LogicalTypes.DatetimeUtc
        | SqlTypeClass.Instant, None, Some _ when unit = "DAY" -> value (fromZone binder.Zone LogicalTypes.Date (dateOf (local binder v))) LogicalTypes.DatetimeUtc
        | SqlTypeClass.Instant, None, Some micros ->
            let count (v: SqlValue) = ScalarExpr.Cast(v.Expr, LogicalTypes.Int64, false)
            let shown = count (local binder v)
            let since = ScalarExpr.Binary(BinaryOp.Subtract, shown, ScalarExpr.Binary(BinaryOp.Multiply, ScalarExpr.Binary(BinaryOp.FloorDivide, shown, lit (LiteralValue.Int64 micros)), lit (LiteralValue.Int64 micros)))
            if micros = 1L then v else value (ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.Subtract, count (utcClock v), since), LogicalTypes.DatetimeUtc, false)) LogicalTypes.DatetimeUtc
        | SqlTypeClass.Null, None, None -> refuseUnit ()
        | SqlTypeClass.Null, _, _ -> nullOf LogicalTypes.Date
        | SqlTypeClass.Date, Some truncated, _ -> value truncated LogicalTypes.Date
        | SqlTypeClass.Date, None, Some _ when unit = "DAY" -> v
        | SqlTypeClass.Date, None, Some _ -> value (ScalarExpr.Cast(v.Expr, LogicalTypes.Datetime, false)) LogicalTypes.Datetime
        | SqlTypeClass.Timestamp, Some truncated, _ -> value (ScalarExpr.Cast(truncated, v.Type, false)) v.Type
        | SqlTypeClass.Timestamp, None, Some micros ->
            // Whole units since 1970-01-01, counted down for the instants before it.
            let perSecond = ticksPerSecond v.Type
            let ticks = if perSecond >= 1_000_000L then micros * (perSecond / 1_000_000L) else micros / (1_000_000L / perSecond)
            if ticks <= 1L then v
            else
                let count = ScalarExpr.Binary(BinaryOp.FloorDivide, ScalarExpr.Cast(v.Expr, LogicalTypes.Int64, false), lit (LiteralValue.Int64 ticks))
                value (ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.Multiply, count, lit (LiteralValue.Int64 ticks)), v.Type, false)) v.Type
        | (SqlTypeClass.Date | SqlTypeClass.Timestamp), None, None -> refuseUnit ()
        | _ -> fail binder operandSpan $"date_trunc() takes a date or a timestamp, not {SqlTypes.display v.Type}" None

    /// `date_diff('unit', a, b)`: the unit's boundaries between a and b (b's count less a's), a BIGINT: the days between
    /// two dates, 1 YEAR from December 31 to January 1. WEEK is the whole weeks of seven days between the two days.
    /// `date_sub('unit', a, b)`: the units that have passed whole from a to b, below 0 where b is the earlier. A month is full on the day a has, or on the last of
    /// a month that has no such day.
    let private dateDiff (binder: SqlBinder) (name: string) (unitSpan: SqlSpan) (spans: SqlSpan list) (unit: string) (a: SqlValue) (b: SqlValue) : SqlValue =
        // Hours and shorter ones between two instants are those that passed, begun where the clocks begin one (at half past, UTC's, in India); days and longer ones are the clocks'.
        let asked = [ a; b ]
        let isPassed = name = "date_sub"
        let a, b =
            let isInstant (v: SqlValue) = SqlTypes.classify v.Type = SqlTypeClass.Instant
            match unit with
            | "HOUR" | "MINUTE" | "SECOND" when isInstant a || isInstant b ->
                let known (v: SqlValue) = match SqlTypes.classify v.Type with SqlTypeClass.Date | SqlTypeClass.Timestamp -> value (fromZone binder.Zone v.Type v.Expr) LogicalTypes.DatetimeUtc | _ -> v
                let passed (v: SqlValue) =
                    let count (v: SqlValue) = ScalarExpr.Cast(v.Expr, LogicalTypes.Int64, false)
                    let utc, shown = utcClock v, local binder v
                    if utc = shown || SqlTypes.isNull v.Type || unit = "SECOND" || isPassed then utc
                    else
                        let perUnit = lit (LiteralValue.Int64(if unit = "HOUR" then 3_600_000_000L else 60_000_000L))
                        let since = ScalarExpr.Binary(BinaryOp.Modulo, ScalarExpr.Binary(BinaryOp.Subtract, count shown, count utc), perUnit)
                        value (ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.Add, count utc, since), LogicalTypes.Datetime, false)) LogicalTypes.Datetime
                passed (known a), passed (known b)
            | _ -> local binder a, local binder b
        List.iter2
            (fun (v: SqlValue) (vSpan: SqlSpan) ->
                match SqlTypes.classify v.Type with
                | SqlTypeClass.Date
                | SqlTypeClass.Timestamp
                | SqlTypeClass.Instant
                | SqlTypeClass.Null -> ()
                | SqlTypeClass.Time when (match unit with "HOUR" | "MINUTE" | "SECOND" -> true | _ -> false) ->
                    let isTime (t: LogicalType) = (match SqlTypes.classify t with SqlTypeClass.Time | SqlTypeClass.Null -> true | _ -> false)
                    if not (isTime a.Type && isTime b.Type) then fail binder vSpan $"{name}() counts between two times of day, or between two dates or timestamps" None
                | SqlTypeClass.Time -> fail binder unitSpan $"{name}() counts no {unit} between times of day" (Some "Units: HOUR, MINUTE, SECOND.")
                | _ -> fail binder vSpan $"{name}() takes dates or timestamps, not {SqlTypes.display v.Type}" None)
            asked
            spans
        let int64 (n: int64) = lit (LiteralValue.Int64 n)
        let wide (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.Int64, false)
        let sub (count: SqlValue -> ScalarExpr) = ScalarExpr.Binary(BinaryOp.Subtract, count b, count a)
        let part (f: ScalarFunction) (v: SqlValue) = wide (SqlFunctions.datePart f (dateOf v))
        let days (v: SqlValue) = wide (SqlFunctions.daysOf (dateOf v))
        let every (micros: int64) (v: SqlValue) =
            let count = if SqlTypes.classify v.Type = SqlTypeClass.Time then microsOfDay v.Expr else wide (ScalarExpr.Cast(v.Expr, LogicalTypes.Datetime, false))
            ScalarExpr.Binary(BinaryOp.FloorDivide, count, int64 micros)
        let years (perYear: int64) (within: SqlValue -> ScalarExpr) (v: SqlValue) =
            ScalarExpr.Binary(BinaryOp.Add, ScalarExpr.Binary(BinaryOp.Multiply, part ScalarFunction.DtYear v, int64 perYear), within v)
        let month (v: SqlValue) = part ScalarFunction.DtMonth v
        /// Whole months from a to b: those the calendar counts, less one that is not full.
        let monthsPassed () =
            let bin (op: BinaryOp) (x: ScalarExpr) (y: ScalarExpr) = ScalarExpr.Binary(op, x, y)
            let least (x: ScalarExpr) (y: ScalarExpr) = ScalarExpr.Conditional(bin BinaryOp.LtEq x y, x, y)
            let day (v: SqlValue) = part ScalarFunction.DtDay v
            let count = years 12L month
            let isDate = SqlTypes.classify a.Type = SqlTypeClass.Date && SqlTypes.classify b.Type = SqlTypeClass.Date
            let perDay = int64 86_400_000_000L
            /// The place in its month, a day of `day`.
            let place (v: SqlValue) (day: ScalarExpr) =
                if isDate then day
                else
                    let micros = wide (ScalarExpr.Cast(v.Expr, LogicalTypes.Datetime, false))
                    bin BinaryOp.Add (bin BinaryOp.Multiply day perDay) (bin BinaryOp.Subtract micros (bin BinaryOp.Multiply (bin BinaryOp.FloorDivide micros perDay) perDay))
            let lastDay (v: SqlValue) =
                let start = (SqlFunctions.truncateDate "MONTH" (dateOf v)).Value
                let next = ScalarExpr.Function(ScalarFunction.DtOffsetMonths, [ start; lit (LiteralValue.Int32 1) ], LogicalTypes.Date)
                bin BinaryOp.Subtract (wide (SqlFunctions.daysOf next)) (wide (SqlFunctions.daysOf start))
            /// The months from the earlier to the later one.
            let between (first: SqlValue) (last: SqlValue) =
                let isFull = bin BinaryOp.GtEq (place last (day last)) (place first (least (day first) (lastDay last)))
                bin BinaryOp.Subtract (bin BinaryOp.Subtract (count last) (count first)) (ScalarExpr.Conditional(isFull, int64 0L, int64 1L))
            let instant (v: SqlValue) = if isDate then v.Expr else ScalarExpr.Cast(v.Expr, LogicalTypes.Datetime, false)
            ScalarExpr.Conditional(bin BinaryOp.LtEq (instant a) (instant b), between a b, bin BinaryOp.Subtract (int64 0L) (between b a))
        /// Whole units of a fixed length from a to b.
        let passed (micros: int64) =
            let count (v: SqlValue) = if SqlTypes.classify v.Type = SqlTypeClass.Time then microsOfDay v.Expr else wide (ScalarExpr.Cast(v.Expr, LogicalTypes.Datetime, false))
            ScalarExpr.Binary(BinaryOp.TruncatedDivide, sub count, int64 micros)
        let e =
            match unit with
            | "MONTH" when isPassed -> monthsPassed ()
            | "QUARTER" when isPassed -> ScalarExpr.Binary(BinaryOp.TruncatedDivide, monthsPassed (), int64 3L)
            | "YEAR" when isPassed -> ScalarExpr.Binary(BinaryOp.TruncatedDivide, monthsPassed (), int64 12L)
            | "WEEK" when isPassed -> passed 604_800_000_000L
            | "DAY" when isPassed -> passed 86_400_000_000L
            | "HOUR" when isPassed -> passed 3_600_000_000L
            | "MINUTE" when isPassed -> passed 60_000_000L
            | "SECOND" when isPassed -> passed 1_000_000L
            | "DAY" -> sub days
            // Whole weeks of seven days between the two days (a week has no boundary every calendar agrees on).
            | "WEEK" -> ScalarExpr.Binary(BinaryOp.TruncatedDivide, sub days, int64 7L)
            | "MONTH" -> sub (years 12L month)
            | "QUARTER" -> sub (years 4L (fun v -> ScalarExpr.Binary(BinaryOp.TruncatedDivide, ScalarExpr.Binary(BinaryOp.Subtract, month v, int64 1L), int64 3L)))
            | "YEAR" -> sub (part ScalarFunction.DtYear)
            | "HOUR" -> sub (every 3_600_000_000L)
            | "MINUTE" -> sub (every 60_000_000L)
            | "SECOND" -> sub (every 1_000_000L)
            | _ -> fail binder unitSpan $"'{unit}' is not a unit of {name}()" (Some "Units: YEAR, QUARTER, MONTH, WEEK, DAY, HOUR, MINUTE, SECOND.")
        value e LogicalTypes.Int64

    /// The position of the first `sub` in a text, counted in characters from 1; 0 where it has none.
    let private positionOf (s: ScalarExpr) (sub: ScalarExpr) : SqlValue =
        value (ScalarExpr.Function(ScalarFunction.StrPosition, [ s; sub ], LogicalTypes.Int64)) LogicalTypes.Int64

    /// The type an interval of months stands as until it is added to a date (it is never a value of its own).
    let private monthsType = LogicalTypes.Duration

    /// An interval of calendar months, and of a length of time behind them where it has one (`1 month 2 days`).
    let private calendarInterval (months: int) (time: TimeSpan) : SqlValue =
        let time = if time = TimeSpan.Zero then [] else [ lit (LiteralValue.TimeSpan time) ]
        value (ScalarExpr.Function(ScalarFunction.DtOffsetMonths, lit (LiteralValue.Int32 months) :: time, monthsType)) monthsType

    let private (|CalendarInterval|_|) (e: ScalarExpr) : (int * TimeSpan) option =
        match e with
        | ScalarExpr.Function(ScalarFunction.DtOffsetMonths, [ ScalarExpr.Literal(LiteralValue.Int32 months) ], _) -> Some(months, TimeSpan.Zero)
        | ScalarExpr.Function(ScalarFunction.DtOffsetMonths, [ ScalarExpr.Literal(LiteralValue.Int32 months); ScalarExpr.Literal(LiteralValue.TimeSpan time) ], t) when t = monthsType -> Some(months, time)
        | _ -> None

    /// The date (or NULL) that a date and intervals written out come to; None for another value, and for one outside the calendar.
    /// An interval as it is written.
    [<Struct>]
    type private WrittenInterval =
        { Months: int64
          /// The whole days.
          Days: int64
          /// What is left of less than a day, and the hours and what is shorter.
          Time: TimeSpan
          /// Whether months, quarters or years are named, be it 0 of them.
          IsOfMonths: bool }

    /// The number of units an interval is written with: `5 DAY`, `1 month 2 days 3 hours`.
    let private readInterval (binder: SqlBinder) (span: SqlSpan) (text: string) (unit: string) : WrittenInterval =
        let isPartOfNumber (c: char) = Char.IsAsciiDigit c || c = '.' || c = '-' || c = '+'
        let rec parts (from: int) (found: (string * string) list) =
            let next (from: int) (is: char -> bool) =
                let mutable at = from
                while at < text.Length && is text.[at] do at <- at + 1
                at
            let start = next from Char.IsWhiteSpace
            if start = text.Length then List.rev found
            else
                let behind = next start isPartOfNumber
                let word = next behind Char.IsWhiteSpace
                let stop = next word Char.IsLetter
                if behind = start || stop = word then fail binder span $"'{text}' is no interval" (Some "A number and a unit, once or more: INTERVAL '1 day 2 hours'.")
                parts stop ((text.Substring(start, behind - start), text.Substring(word, stop - word).ToUpperInvariant()) :: found)
        let given = if unit = "" then parts 0 [] else [ text.Trim(), unit ]
        let struct (months, days, time) =
            (struct (0L, 0L, 0m), given)
            ||> List.fold (fun (struct (months, days, time)) (number, unit) ->
                let written = $"{number} {unit.ToLowerInvariant()}"
                let n =
                    match Decimal.TryParse(number, NumberStyles.AllowLeadingSign ||| NumberStyles.AllowDecimalPoint, CultureInfo.InvariantCulture) with
                    | true, n -> n
                    | _ -> fail binder span $"'{number}' is not a number of {unit.ToLowerInvariant().TrimEnd 's'}s" None
                // (No date is as far from another as this: the calendar has under four million days.)
                let checkLength (micros: decimal) = if abs n > 864_000_000_000_000_000m / micros then fail binder span $"An interval of {written} is longer than the calendar" None
                let ofTime (micros: decimal) =
                    checkLength micros
                    struct (months, days, time + n * micros)
                let ofDays (each: decimal) =
                    checkLength (each * 86_400_000_000m)
                    let all = n * each
                    let whole = Decimal.Truncate all
                    struct (months, days + int64 whole, time + (all - whole) * 86_400_000_000m)
                let ofMonths (each: int64) =
                    if n <> Decimal.Truncate n then fail binder span $"'{number}' is not a whole number of {unit.ToLowerInvariant().TrimEnd 's'}s" None
                    if abs n > 10_000_000m then fail binder span $"An interval of {written} is longer than the calendar" None
                    struct (months + int64 n * each, days, time)
                match unit.TrimEnd 'S' with
                | "MICROSECOND" -> ofTime 1m
                | "MILLISECOND" -> ofTime 1_000m
                | "SECOND" -> ofTime 1_000_000m
                | "MINUTE" -> ofTime 60_000_000m
                | "HOUR" -> ofTime 3_600_000_000m
                | "DAY" -> ofDays 1m
                | "WEEK" -> ofDays 7m
                | "MONTH" -> ofMonths 1L
                | "QUARTER" -> ofMonths 3L
                | "YEAR" -> ofMonths 12L
                | _ -> fail binder span $"INTERVAL ... {unit} is not supported" (Some "Units: YEAR, QUARTER, MONTH, WEEK, DAY, HOUR, MINUTE, SECOND, MILLISECOND, MICROSECOND."))
        if abs months > 120_000_000L then fail binder span $"An interval of {text} is longer than the calendar" None
        { Months = months
          Days = days
          Time = TimeSpan.FromTicks(int64 (Decimal.Round time) * TimeSpan.TicksPerMicrosecond)
          IsOfMonths = given |> List.exists (fun (_, unit) -> unit.StartsWith "MONTH" || unit.StartsWith "QUARTER" || unit.StartsWith "YEAR") }

    /// An interval as a value: a length of time, its days of 24 hours, or a whole number of calendar months and perhaps a length of time behind them, added to a date
    /// or a timestamp only (see `arithmetic`).
    let private intervalOf (binder: SqlBinder) (span: SqlSpan) (text: string) (unit: string) : SqlValue =
        let written = readInterval binder span text unit
        let time = TimeSpan.FromTicks(written.Days * TimeSpan.TicksPerDay + written.Time.Ticks)
        if written.IsOfMonths then calendarInterval (int written.Months) time else value (lit (LiteralValue.TimeSpan time)) LogicalTypes.Duration

    /// The width of the buckets of `time_bucket`: a length of time in microseconds, or calendar months.
    [<Struct>]
    type private BucketWidth =
        | Micros of micros: int64
        | Months of months: int

    /// The time a date or a timestamp written out is; None for another expression.
    let private timeWritten (e: ScalarExpr) : DateTime option =
        match KnownTimes.tryFold e |> Option.defaultValue e with
        | ScalarExpr.Literal(LiteralValue.DateTime t)
        | ScalarExpr.Cast(ScalarExpr.Literal(LiteralValue.DateTime t), _, _) -> Some t
        | ScalarExpr.Literal(LiteralValue.Date d)
        | ScalarExpr.Cast(ScalarExpr.Literal(LiteralValue.Date d), _, _) -> Some(d.ToDateTime TimeOnly.MinValue)
        | _ -> None

    /// `time_bucket(width, at [, origin | offset | zone])`: the start of the bucket `at` lies in, of buckets of one width from an origin on, both ways. Days, weeks and shorter
    /// ones count from Monday 2000-01-03, months and longer ones from 2000-01-01, as DuckDB's do; an offset moves that origin. A date stays a date where everything is
    /// whole days. The buckets of an instant are those the clocks of the query's zone show, not UTC's (DuckDB's): a day begins at midnight there. In an hour the clocks show
    /// twice a bucket of up to an hour is there twice; a longer one is one, and as much longer.
    let private timeBucket (binder: SqlBinder) (name: string) (spans: SqlSpan list) (args: SqlValue list) : SqlValue =
        let at, atSpan = args.[1], spans.[1]
        let micros (t: TimeSpan) = t.Ticks / TimeSpan.TicksPerMicrosecond
        let perDay = 86_400_000_000L
        let i64 (n: int64) = lit (LiteralValue.Int64 n)
        let bin (op: BinaryOp) (a: ScalarExpr) (b: ScalarExpr) = ScalarExpr.Binary(op, a, b)
        let floorMod (a: int64) (b: int64) = ((a % b) + b) % b
        let interval (v: SqlValue) (span: SqlSpan) = match v.Expr with ScalarExpr.Literal(LiteralValue.String text) -> intervalOf binder span text "" | _ -> v
        let width =
            let given = interval args.[0] spans.[0]
            let positive (width: BucketWidth) (isPositive: bool) =
                if isPositive then Some width else fail binder spans.[0] $"The width of the buckets of {name}() is longer than nothing" None
            match given.Expr with
            | _ when SqlTypes.isNull given.Type -> None
            | CalendarInterval(_, time) when time <> TimeSpan.Zero -> fail binder spans.[0] $"Buckets of {name}() are of months or of days, not of both" (Some "A month has no one number of days. An offset may have both: time_bucket(INTERVAL '1 month', ts, INTERVAL '1 month 2 days').")
            | CalendarInterval(months, _) -> positive (Months months) (months > 0)
            | ScalarExpr.Literal(LiteralValue.TimeSpan time) -> positive (Micros(micros time)) (micros time > 0L)
            | _ -> fail binder spans.[0] $"The width of the buckets of {name}() is an interval written in the query, or a parameter" (Some "time_bucket(INTERVAL '15 minutes', ts).")
        let kind = SqlTypes.classify at.Type
        match kind with
        | SqlTypeClass.Date | SqlTypeClass.Timestamp | SqlTypeClass.Instant | SqlTypeClass.Null -> ()
        | _ -> fail binder atSpan $"{name}() takes a date or a timestamp, not {SqlTypes.display at.Type}" (if kind = SqlTypeClass.String then Some "Cast it: x::TIMESTAMP." else None)
        // What the buckets begin from: a time the clocks show (known, or worked out for each row), or the months and the length of time the usual origin is moved by.
        let zone, origin, movedBy, isNull =
            match List.tryItem 2 args with
            | None -> binder.Zone, None, (0, TimeSpan.Zero), false
            | Some third ->
                match SqlTypes.classify third.Type, third.Expr with
                | SqlTypeClass.Null, _ -> binder.Zone, None, (0, TimeSpan.Zero), true
                | _, CalendarInterval moved -> binder.Zone, None, moved, false
                | _, ScalarExpr.Literal(LiteralValue.TimeSpan time) -> binder.Zone, None, (0, time), false
                | (SqlTypeClass.Date | SqlTypeClass.Timestamp | SqlTypeClass.Instant), _ -> binder.Zone, Some(local binder third), (0, TimeSpan.Zero), false
                | SqlTypeClass.String, _ when kind = SqlTypeClass.Instant -> zoneNamed binder spans.[2] third, None, (0, TimeSpan.Zero), false
                | _ ->
                    fail binder spans.[2] $"The third argument of {name}() is the origin the buckets begin from, a date or a timestamp, or an offset, an interval written in the query"
                        (Some "time_bucket(INTERVAL '1 week', ts, TIMESTAMP '2024-01-07 00:00:00'), or time_bucket(INTERVAL '1 day', ts, INTERVAL '6 hours').")
        let binder = { binder with Zone = zone }
        let known = origin |> Option.bind (fun o -> timeWritten o.Expr)
        let staysDate (width: BucketWidth) =
            kind = SqlTypeClass.Date
            && (match width with Micros w -> w % perDay = 0L | Months _ -> true)
            && (match origin with Some o -> SqlTypes.classify o.Type = SqlTypeClass.Date | None -> (snd movedBy).Ticks % TimeSpan.TicksPerDay = 0L)
        /// The start of the bucket a time of type `t` lies in, and its type: that of the time where that holds it.
        let start (width: BucketWidth) (time: ScalarExpr) (t: LogicalType) : ScalarExpr * LogicalType =
            let isDate = SqlTypes.classify t = SqlTypeClass.Date
            match width with
            | Micros w ->
                if fst movedBy <> 0 then fail binder spans.[2] $"Buckets of days or shorter ones are not moved by months" (Some "Say the origin: time_bucket(INTERVAL '1 week', ts, DATE '2024-02-05').")
                // (Of an origin known, how far behind the start of a bucket of the days since 1970 one begins.)
                let from =
                    match origin, known with
                    | Some o, None -> Choice2Of2 o
                    | _ -> Choice1Of2(floorMod (micros ((defaultArg known (DateTime(2000, 1, 3) + snd movedBy)) - DateTime.UnixEpoch)) w)
                let bucket (count: ScalarExpr) (w: ScalarExpr) (from: ScalarExpr option) =
                    match from with
                    | None -> bin BinaryOp.Multiply (bin BinaryOp.FloorDivide count w) w
                    | Some from -> bin BinaryOp.Add (bin BinaryOp.Multiply (bin BinaryOp.FloorDivide (bin BinaryOp.Subtract count from) w) w) from
                match from, timeWritten time with
                // Known before a row is read: a filter by it is one by a literal. (Not where the bucket may begin before year 1.)
                | Choice1Of2 from, Some at when micros (at - DateTime.MinValue) >= w ->
                    let count = micros (at - DateTime.MinValue) - micros (DateTime.UnixEpoch - DateTime.MinValue)
                    let made = DateTime.UnixEpoch.AddTicks((count - floorMod (count - from) w) * TimeSpan.TicksPerMicrosecond)
                    if isDate then lit (LiteralValue.Date(DateOnly.FromDateTime made)), t else lit (LiteralValue.DateTime made), LogicalTypes.Datetime
                | _ when isDate ->
                    let days (e: ScalarExpr) = ScalarExpr.Cast(SqlFunctions.daysOf e, LogicalTypes.Int64, false)
                    let from = match from with Choice1Of2 0L -> None | Choice1Of2 from -> Some(i64 (from / perDay)) | Choice2Of2 o -> Some(days o.Expr)
                    if w = perDay then time, t
                    else SqlFunctions.dateOfDays (ScalarExpr.Cast(bucket (days time) (i64 (w / perDay)) from, LogicalTypes.Int32, false)), t
                | _ ->
                    // In the units the time is stored in; where those are too coarse for the buckets, in microseconds.
                    let perSecond = if SqlTypes.classify t = SqlTypeClass.Date then 0L else ticksPerSecond t
                    let coarser = if perSecond > 0L then 1_000_000L / perSecond else 1L
                    let holds = perSecond > 0L && (perSecond >= 1_000_000L || w % coarser = 0L && (match from with Choice1Of2 from -> from % coarser = 0L | _ -> false))
                    let t = if holds then t else LogicalTypes.Datetime
                    let units (n: int64) = if holds && perSecond > 1_000_000L then n * (perSecond / 1_000_000L) elif holds then n / coarser else n
                    let count (e: ScalarExpr) = ScalarExpr.Cast(ScalarExpr.Cast(e, t, false), LogicalTypes.Int64, false)
                    let from = match from with Choice1Of2 0L -> None | Choice1Of2 from -> Some(i64 (units from)) | Choice2Of2 o -> Some(count o.Expr)
                    ScalarExpr.Cast(bucket (count time) (i64 (units w)) from, t, false), t
            | Months w ->
                let monthOf (year: int) (month: int) = (year - 2000) * 12 + month - 1
                let from, by =
                    match origin, known with
                    | None, _ -> fst movedBy, snd movedBy
                    | Some _, Some o when o.Day = 1 && o.TimeOfDay = TimeSpan.Zero -> monthOf o.Year o.Month, TimeSpan.Zero
                    | Some _, Some _ -> fail binder spans.[2] $"Buckets of months begin from the first day of one" (Some "To begin them on another day give an offset: time_bucket(INTERVAL '1 month', ts, INTERVAL '14 days').")
                    | Some _, None -> fail binder spans.[2] $"The origin of buckets of months is a date written in the query, or a parameter" None
                let from = int (floorMod (int64 from) (int64 w))
                let moved (e: ScalarExpr) (t: LogicalType) (by: TimeSpan) =
                    if by = TimeSpan.Zero then e
                    else
                        let made = ScalarExpr.Function(ScalarFunction.DtOffsetBy, [ e; lit (LiteralValue.TimeSpan by) ], t)
                        KnownTimes.tryFold made |> Option.defaultValue made
                let date = let back = moved time t -by in if isDate then back else ScalarExpr.Function(ScalarFunction.DtDate, [ back ], LogicalTypes.Date)
                let first =
                    match timeWritten date, w, from with
                    | Some d, _, _ when d.Year > 1 + w / 12 ->
                        let month = monthOf d.Year d.Month
                        lit (LiteralValue.Date(DateOnly(2000, 1, 1).AddMonths(month - int (floorMod (int64 (month - from)) (int64 w)))))
                    | _, 1, _ -> (SqlFunctions.truncateDate "MONTH" date).Value
                    | _, 3, 0 -> (SqlFunctions.truncateDate "QUARTER" date).Value
                    | _, 12, 0 -> (SqlFunctions.truncateDate "YEAR" date).Value
                    | _ ->
                        let i32 (n: int) = lit (LiteralValue.Int32 n)
                        let year, month = SqlFunctions.datePart ScalarFunction.DtYear date, SqlFunctions.datePart ScalarFunction.DtMonth date
                        let since = bin BinaryOp.Add (bin BinaryOp.Multiply year (i32 12)) (bin BinaryOp.Subtract month (i32 (2000 * 12 + 1 + from)))
                        let months = bin BinaryOp.Add (bin BinaryOp.Multiply (bin BinaryOp.FloorDivide since (i32 w)) (i32 w)) (i32 from)
                        ScalarExpr.Function(ScalarFunction.DtOffsetMonths, [ lit (LiteralValue.Date(DateOnly(2000, 1, 1))); months ], LogicalTypes.Date)
                moved (if isDate then first else ScalarExpr.Cast(first, t, false)) t by, t
        match width with
        | None -> nullOf (if kind = SqlTypeClass.Null then LogicalTypes.Datetime else at.Type)
        | Some _ when isNull || kind = SqlTypeClass.Null -> nullOf (if kind = SqlTypeClass.Null then LogicalTypes.Datetime else at.Type)
        | Some width when kind = SqlTypeClass.Instant ->
            let shown = (local binder at).Expr
            let first = fst (start width shown LogicalTypes.Datetime)
            let count (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.Int64, false)
            // As far behind the instant as the clocks have gone since.
            let behind () =
                value (ScalarExpr.Cast(bin BinaryOp.Subtract (count (utcClock at).Expr) (bin BinaryOp.Subtract (count shown) (count first)), LogicalTypes.DatetimeUtc, false)) LogicalTypes.DatetimeUtc
            let shownAt = fromZone zone LogicalTypes.Datetime first
            match width with
            | _ when zone = "UTC" -> value shownAt LogicalTypes.DatetimeUtc
            | Micros w when w <= 3_600_000_000L -> behind ()
            | Micros w when w % perDay <> 0L || (snd movedBy).Ticks % TimeSpan.TicksPerDay <> 0L || origin.IsSome ->
                // (Begun in an hour shown twice, where the clocks show the start again only behind the instant.)
                value (ScalarExpr.Conditional(bin BinaryOp.Gt shownAt (ScalarExpr.Cast(at.Expr, LogicalTypes.DatetimeUtc, false)), (behind ()).Expr, shownAt)) LogicalTypes.DatetimeUtc
            | _ -> value shownAt LogicalTypes.DatetimeUtc
        | Some width ->
            let time, t = if kind = SqlTypeClass.Date && not (staysDate width) then ScalarExpr.Cast(at.Expr, LogicalTypes.Datetime, false), LogicalTypes.Datetime else at.Expr, at.Type
            let first, t = start width time t
            value first t

    /// The interval an expression writes out, `INTERVAL '1 day'`, and what it is multiplied by where it is (`n * INTERVAL '1 day'`); None for another expression, whose
    /// value is a length of time and no longer says what of it is days.
    let rec private writtenInterval (binder: SqlBinder) (e: SqlExpr) : (WrittenInterval * SqlExpr option) option =
        match e.Kind with
        | SqlExprKind.Literal(SqlLiteral.Interval(text, unit)) -> Some(readInterval binder e.Span text unit, None)
        | SqlExprKind.Unary(SqlUnaryOp.Negate, operand) ->
            writtenInterval binder operand |> Option.map (fun (i, times) -> { i with Months = -i.Months; Days = -i.Days; Time = -i.Time }, times)
        | SqlExprKind.Binary(SqlBinaryOp.Multiply, times, { Kind = SqlExprKind.Literal(SqlLiteral.Interval(text, unit)); Span = span })
        | SqlExprKind.Binary(SqlBinaryOp.Multiply, { Kind = SqlExprKind.Literal(SqlLiteral.Interval(text, unit)); Span = span }, times) -> Some(readInterval binder span text unit, Some times)
        | _ -> None

    let rec private constantDate (e: ScalarExpr) : LiteralValue option =
        let moved (from: ScalarExpr) (by: DateTime -> DateTime) =
            match constantDate from with
            | Some(LiteralValue.Date d) ->
                try Some(LiteralValue.Date(DateOnly.FromDateTime(by (d.ToDateTime TimeOnly.MinValue))))
                with :? ArgumentOutOfRangeException -> None
            | other -> other
        match e with
        | ScalarExpr.Literal(LiteralValue.Date _ as known) -> Some known
        | ScalarExpr.Literal(LiteralValue.Null _)
        | ScalarExpr.Cast(ScalarExpr.Literal(LiteralValue.Null _), _, _) -> Some(LiteralValue.Null LogicalTypes.Date)
        | ScalarExpr.Function(ScalarFunction.DtOffsetBy, [ from; ScalarExpr.Literal(LiteralValue.TimeSpan by) ], _) -> moved from _.Add(by)
        | ScalarExpr.Function(ScalarFunction.DtOffsetMonths, [ from; ScalarExpr.Literal(LiteralValue.Int32 by) ], _) -> moved from _.AddMonths(by)
        | _ -> None

    /// Several operands under one operator that may be put in parentheses anyhow: a tree as shallow as they allow.
    let rec private balanced (op: BinaryOp) (operands: ScalarExpr list) : ScalarExpr =
        match operands with
        | [ one ] -> one
        | _ ->
            let left, right = List.splitAt (operands.Length / 2) operands
            ScalarExpr.Binary(op, balanced op left, balanced op right)

    /// Texts one behind the other; NULL where one of them is (the IR's StringConcat reads null as the empty string).
    let private joinedTexts (texts: ScalarExpr list) : SqlValue =
        let mayBeNull = texts |> List.filter (function ScalarExpr.Literal(LiteralValue.String _) -> false | _ -> true) |> List.map (fun x -> ScalarExpr.Unary(UnaryOp.IsNull, x))
        let joined = texts |> balanced BinaryOp.StringConcat
        match mayBeNull with
        | [] -> value joined LogicalTypes.String
        | tests -> value (ScalarExpr.Conditional(balanced BinaryOp.Or tests, lit (LiteralValue.Null LogicalTypes.String), joined)) LogicalTypes.String

    /// The most nodes an expression may have. Some forms write an operand twice (nullif(x, y) is NULL where x is y, else x): of thirty within one another a text of
    /// a line is a billion nodes.
    [<Literal>]
    let private MostNodes = 250_000L

    let rec bind (binder: SqlBinder) (e: SqlExpr) : SqlValue =
        match binder.Once with
        | None -> bindSized binder e
        | Some once ->
            let known = once.In binder.Scope
            match known.TryGetValue e with
            | true, value -> value
            | _ ->
                let value = bindSized binder e
                known.[e] <- value
                value

    and private bindSized (binder: SqlBinder) (e: SqlExpr) : SqlValue =
        let bound = bindAsWritten binder e
        if ScalarExprOps.sizeOf bound.Expr > MostNodes then
            fail binder e.Span "This expression is too large: written out, its operands stand in it many times over" (Some "Name a part of it in a query in FROM, and use that column: SELECT ... FROM (SELECT ... AS part FROM t).")
        bound

    and private bindAsWritten (binder: SqlBinder) (e: SqlExpr) : SqlValue =
        Depth.check ()
        let reached = match e.Kind with SqlExprKind.Column name -> Some(name, SqlNames.reach binder.Scope name) | _ -> None
        match reached with
        | Some(name, SqlResolution.NotFound _) when isClock name -> bindColumn binder e.Span name
        | Some(name, SqlResolution.Found(column, subqueries, (_ :: _ as fields))) -> fieldsOfColumn binder e name column subqueries fields
        | _ ->
        match binder.Aggregates with
        | SqlAggregates.Grouped grouping when not (containsAggregateIn grouping.Once.Aggregates e) && not (holdsWindowOrSubquery grouping.Once.Others e) ->
            // Over groups: an expression equal to a grouping key is that key's column.
            // (An item of a list is no key, and the list is to be read of the groups: it is not unnested here.)
            let ungrouped = { binder with Once = Some grouping.Once; Aggregates = SqlAggregates.Refused ""; Unnests = SqlUnnests.Items(fun list -> value (ScalarExpr.Column "unnest()") (unnestedItem binder e.Span list)) }
            let asInput = bind ungrouped e
            match grouping.Keys |> List.tryFind (fun (key, _) -> key = asInput.Expr) with
            | Some(_, grouped) -> grouped
            | None ->
                match e.Kind with
                | SqlExprKind.Column name when not (isOuter binder name || isItem binder name) && (rowFields binder e).IsNone -> notGrouped binder e.Span name
                | _ -> bindNode binder e
        | _ -> bindNode binder e

    /// The column a name leads to, and the fields read of the struct it holds (`s.a.b`), one by one. Over groups each is a grouping key, or read of
    /// what is one (`GROUP BY s` has every field of s).
    and private fieldsOfColumn (binder: SqlBinder) (e: SqlExpr) (name: SqlName) (column: SqlColumn) (subqueries: int list) (fields: SqlIdentifier list) : SqlValue =
        let read = List.fold (fieldRead binder e.Span)
        let whole = columnValue binder column subqueries
        match binder.Aggregates with
        | SqlAggregates.Grouped grouping when subqueries.IsEmpty && not (isItem binder name) ->
            let keyOf (count: int) =
                let part = read whole (List.take count fields)
                grouping.Keys |> List.tryFind (fun (key, _) -> key = part.Expr) |> Option.map (fun (_, key) -> read key (List.skip count fields))
            match [ fields.Length .. -1 .. 0 ] |> List.tryPick keyOf with
            | Some key -> key
            | None -> notGrouped binder e.Span name
        | _ -> read whole fields

    and private notGrouped (binder: SqlBinder) (span: SqlSpan) (name: SqlName) : SqlValue =
        let shown = name |> List.map (fun p -> p.Text) |> String.concat "."
        fail binder span $"The column {shown} must appear in GROUP BY or be used in an aggregate function" None

    // The row is that of the last query reached, which holds the last of the subqueries gone through.
    and private columnValue (binder: SqlBinder) (column: SqlColumn) (subqueries: int list) : SqlValue =
        match subqueries, column.Field with
        | [], None -> value (binder.Known |> Map.tryFind column.Internal |> Option.defaultValue (ScalarExpr.Column column.Internal)) column.Type
        | [], Some field -> value (fieldOf (ScalarExpr.Column column.Internal) (field, column.Type)) column.Type
        // (A column that is a field is an item's: a subquery that reads one is refused.)
        | _ -> value (ScalarExpr.OuterColumn(List.last subqueries, column.Internal, column.Type)) column.Type

    /// Whether a column name reaches a column of a query around this one (constant over this query's groups).
    and private isOuter (binder: SqlBinder) (name: SqlName) =
        match SqlNames.reach binder.Scope name with
        | SqlResolution.Found(_, _ :: _, _) -> true
        | _ -> false

    /// Whether a column name is that of the item a function of a list's items is worked out for.
    and private isItem (binder: SqlBinder) (name: SqlName) =
        match SqlNames.reach binder.Scope name with
        | SqlResolution.Found({ Internal = ScalarExprOps.Element _ }, [], _) -> true
        | _ -> false

    /// A subquery bound where the query around gives groups (SELECT, HAVING and ORDER BY of a grouping query, outside
    /// an aggregate's arguments): the row it is evaluated for is a group's, so a column it reads of the query around is
    /// a grouping key, read as the key's column; any other column is neither grouped nor aggregated.
    and private subqueryOf (binder: SqlBinder) (query: SqlQuery) : SqlSubquery =
        let sub = binder.Subquery binder query
        match binder.Aggregates with
        | SqlAggregates.Grouped grouping ->
            let shown (name: string) =
                binder.Scope.Relations
                |> List.tryPick (fun r ->
                    r.Columns
                    |> List.tryFind (fun c -> c.Internal = name)
                    |> Option.map (fun c -> match r.Name with Some n -> $"{n.Text}.{c.Name}" | None -> c.Name))
                |> Option.defaultValue name
            let replace (name: string) (_: LogicalType) =
                match grouping.Keys |> List.tryFind (fun (key, _) -> key = ScalarExpr.Column name) with
                | Some(_, { Expr = ScalarExpr.Column keyColumn; Type = t }) -> ScalarExpr.OuterColumn(sub.Scope, keyColumn, t)
                | _ -> fail binder query.Span $"The subquery reads {shown name}, which must appear in GROUP BY or be used in an aggregate function" None
            { sub with Plan = LogicalPlanOps.mapOuterColumns sub.Scope replace sub.Plan }
        | SqlAggregates.Refused _ -> sub

    /// The columns of the row an expression is, the name of a table alone, `list(s)` of `FROM sales s`; None for another. (A column of the name comes first.)
    and private rowFields (binder: SqlBinder) (e: SqlExpr) : (SqlIdentifier * SqlExpr) list option =
        match e.Kind with
        | SqlExprKind.Column [ name ] when (SqlNames.resolve binder.Scope [ name ]).IsNotFound && not (isClock [ name ]) ->
            SqlNames.rowOf binder.Scope name
            |> Option.map (fun row ->
                [ for c in row.Columns do
                      let field = { Text = c.Name; Quoted = true; Span = e.Span }
                      field, { e with Kind = SqlExprKind.Column [ { row.Name.Value with Quoted = true; Span = e.Span }; field ] } ])
        | _ -> None

    and private bindNode (binder: SqlBinder) (e: SqlExpr) : SqlValue =
        match rowFields binder e with
        | Some fields -> bindNode binder { e with Kind = SqlExprKind.StructLiteral fields }
        | None ->
        let span = e.Span
        let row (e: SqlExpr) = match e.Kind with SqlExprKind.Row items -> Some items | _ -> None
        /// The items of two rows that are compared, side by side.
        let paired (left: SqlExpr) (right: SqlExpr) =
            match row left, row right with
            | Some a, Some b when a.Length = b.Length -> List.zip a b
            | Some a, Some b -> fail binder span $"A row of {a.Length} values is compared with one of {b.Length}" None
            | _, other ->
                let single = if other.IsNone then right else left
                fail binder single.Span "A row of values is compared with a row of as many" (Some "Write (a, b) = (1, 2), or (a, b) IN ((1, 2), (3, 4)).")
        let node (kind: SqlExprKind) = { Kind = kind; Span = span }
        let binary (op: SqlBinaryOp) (a: SqlExpr) (b: SqlExpr) = node (SqlExprKind.Binary(op, a, b))
        match e.Kind with
        // Rows of values, item by item as ISO SQL has it: equal where all are, less by the first that differs; NULL where a NULL leaves it open.
        | SqlExprKind.Binary((SqlBinaryOp.Eq | SqlBinaryOp.NotEq | SqlBinaryOp.Lt | SqlBinaryOp.LtEq | SqlBinaryOp.Gt | SqlBinaryOp.GtEq) as op, left, right) when (row left).IsSome || (row right).IsSome ->
            let pairs = paired left right
            let compared =
                match op with
                | SqlBinaryOp.Eq -> pairs |> List.map (fun (a, b) -> binary op a b) |> List.reduce (binary SqlBinaryOp.And)
                | SqlBinaryOp.NotEq -> pairs |> List.map (fun (a, b) -> binary op a b) |> List.reduce (binary SqlBinaryOp.Or)
                | _ ->
                    let strict = if op = SqlBinaryOp.Lt || op = SqlBinaryOp.LtEq then SqlBinaryOp.Lt else SqlBinaryOp.Gt
                    let rec from (pairs: (SqlExpr * SqlExpr) list) =
                        match pairs with
                        | [ (a, b) ] -> binary op a b
                        | (a, b) :: rest -> binary SqlBinaryOp.Or (binary strict a b) (binary SqlBinaryOp.And (binary SqlBinaryOp.Eq a b) (from rest))
                        | [] -> invalidOp "row"
                    from pairs
            bind binder compared
        | SqlExprKind.IsDistinctFrom(left, right, negated) when (row left).IsSome || (row right).IsSome ->
            paired left right
            |> List.map (fun (a, b) -> node (SqlExprKind.IsDistinctFrom(a, b, negated)))
            |> List.reduce (binary (if negated then SqlBinaryOp.And else SqlBinaryOp.Or))
            |> bind binder
        | SqlExprKind.Between(operand, low, high, negated) when (row operand).IsSome ->
            let between = binary SqlBinaryOp.And (binary SqlBinaryOp.GtEq operand low) (binary SqlBinaryOp.LtEq operand high)
            bind binder (if negated then node (SqlExprKind.Unary(SqlUnaryOp.Not, between)) else between)
        | SqlExprKind.InList(operand, items, negated) when items |> List.exists (fun i -> i.Kind.IsListParameter) ->
            match items |> List.collect itemsOf with
            // (Of no values none is it, whatever it is, a NULL too: as of a query without rows.)
            | [] ->
                match operand.Kind with
                | SqlExprKind.Row parts -> parts |> List.iter (bind binder >> ignore)
                | _ -> bind binder operand |> ignore
                boolLit negated
            | items -> bind binder (node (SqlExprKind.InList(operand, items, negated)))
        | SqlExprKind.InList(operand, items, negated) when (row operand).IsSome ->
            let found = items |> List.map (fun item -> { Kind = SqlExprKind.Binary(SqlBinaryOp.Eq, operand, item); Span = item.Span }) |> List.reduce (binary SqlBinaryOp.Or)
            bind binder (if negated then node (SqlExprKind.Unary(SqlUnaryOp.Not, found)) else found)
        | SqlExprKind.InSubquery({ Kind = SqlExprKind.Row items }, query, negated) -> rowInSubquery binder span items query negated
        | SqlExprKind.Row _ -> fail binder span "A row of values is compared with another or looked up by IN; it is no value of its own" (Some "For a struct of them write {'a': ..., 'b': ...}, for a list [..., ...].")
        | SqlExprKind.AllColumns -> fail binder span "ALL stands alone in ORDER BY" None
        | SqlExprKind.Literal literal ->
            match literal with
            | SqlLiteral.Integer _
            | SqlLiteral.Decimal _
            | SqlLiteral.Float _ -> numberLiteral binder span literal
            | SqlLiteral.String s -> value (lit (LiteralValue.String s)) LogicalTypes.String
            | SqlLiteral.Boolean b -> boolLit b
            | SqlLiteral.Null -> nullOf LogicalTypes.Null
            | SqlLiteral.Typed("DATE", text) -> value (lit (parseTemporal binder span text LogicalTypes.Date)) LogicalTypes.Date
            | SqlLiteral.Typed("TIMESTAMPTZ", text) -> value (lit (parseTemporal binder span text LogicalTypes.DatetimeUtc)) LogicalTypes.DatetimeUtc
            | SqlLiteral.Typed("UUID", text) -> value (lit (parseTemporal binder span text LogicalTypes.Uuid)) LogicalTypes.Uuid
            | SqlLiteral.Typed("TIME", text) -> value (lit (parseTemporal binder span text LogicalTypes.Time)) LogicalTypes.Time
            | SqlLiteral.Typed("TIMESTAMP", text) -> value (lit (parseTemporal binder span text LogicalTypes.Datetime)) LogicalTypes.Datetime
            | SqlLiteral.Typed(typeName, _) -> fail binder span $"{typeName} literals are not supported" None
            // Spark's own syntax (SparkExpression texts are bound by SparkExpressions).
            | SqlLiteral.Suffixed _ -> fail binder span "Typed number suffixes are Spark's, not SQL's" None
            | SqlLiteral.Interval(text, unit) -> intervalOf binder span text unit
            | SqlLiteral.Parameter(_, LiteralValue.Decimal m) ->
                // (As the same number written in the text.)
                let digits = Decimal.Truncate(abs m).ToString(CultureInfo.InvariantCulture).TrimStart('0').Length
                let t = SqlTypes.decimal (max 1 (digits + int m.Scale), int m.Scale)
                value (ScalarExpr.Cast(lit (LiteralValue.Decimal m), t, false)) t
            | SqlLiteral.Parameter(_, given) -> value (lit given) given.DataType
            // (The plan has no literal of bytes: those its digits say.)
            | SqlLiteral.Bytes(_, bytes) -> value (ScalarExpr.Function(ScalarFunction.HexDecode, [ lit (LiteralValue.String(Convert.ToHexString bytes)) ], LogicalTypes.Binary)) LogicalTypes.Binary

        | SqlExprKind.Column name -> bindColumn binder span name

        | SqlExprKind.Unary(SqlUnaryOp.Not, operand) ->
            let v = expectBoolean binder operand.Span "The operand of NOT" (bind binder operand)
            value (ScalarExpr.Unary(UnaryOp.Not, v.Expr)) LogicalTypes.Boolean
        | SqlExprKind.Unary(SqlUnaryOp.Negate, operand) ->
            let v = bind binder operand
            match v.Expr with
            | ScalarExpr.Literal(LiteralValue.TimeSpan by) -> value (lit (LiteralValue.TimeSpan(-by))) v.Type
            | CalendarInterval(months, time) -> calendarInterval -months (-time)
            | _ ->
            expectNumeric binder operand.Span "Negation" v
            match v.Expr with
            | ScalarExpr.Literal(LiteralValue.Int32 n) when n <> Int32.MinValue -> value (lit (LiteralValue.Int32 -n)) v.Type
            | ScalarExpr.Literal(LiteralValue.Int64 n) when n <> Int64.MinValue -> value (lit (LiteralValue.Int64 -n)) v.Type
            | ScalarExpr.Literal(LiteralValue.Float64 x) -> value (lit (LiteralValue.Float64 -x)) v.Type
            | ScalarExpr.Cast(ScalarExpr.Literal(LiteralValue.Decimal m), t, strict) -> value (ScalarExpr.Cast(lit (LiteralValue.Decimal -m), t, strict)) v.Type
            // (Of an unsigned integer it is a signed one.)
            | _ when SqlTypes.isUnsigned v.Type -> numeric binder SqlBinaryOp.Subtract "-" (value (lit (LiteralValue.Int32 0)) LogicalTypes.Int32) v span operand.Span
            | _ -> value (ScalarExpr.Unary(UnaryOp.Negate, v.Expr)) v.Type
        | SqlExprKind.Unary(SqlUnaryOp.Plus, operand) ->
            let v = bind binder operand
            expectNumeric binder operand.Span "Unary +" v
            v
        | SqlExprKind.Unary(SqlUnaryOp.BitNot, operand) ->
            // Every bit the other way: -x - 1 of a signed integer, the type's greatest value less x of an unsigned one.
            let v = bind binder operand
            match SqlTypes.classify v.Type with
            | SqlTypeClass.Null -> nullOf LogicalTypes.Null
            | SqlTypeClass.Integer(width, signed) ->
                let ones =
                    match width, signed with
                    | _, true -> ScalarExpr.Cast(lit (LiteralValue.Int32 -1), v.Type, false)
                    | 8, _ -> lit (LiteralValue.UInt8 Byte.MaxValue)
                    | 16, _ -> lit (LiteralValue.UInt16 UInt16.MaxValue)
                    | 32, _ -> lit (LiteralValue.UInt32 UInt32.MaxValue)
                    | _ -> lit (LiteralValue.UInt64 UInt64.MaxValue)
                value (ScalarExpr.Binary(BinaryOp.Xor, v.Expr, ones)) v.Type
            | _ -> notOfBits binder operand.Span "~" v

        | SqlExprKind.Binary((SqlBinaryOp.And | SqlBinaryOp.Or) as op, left, right) ->
            // A union case's ToString goes through reflection: name the operator directly.
            let what = if op = SqlBinaryOp.And then "An operand of AND" else "An operand of OR"
            let side (x: SqlExpr) = expectBoolean binder x.Span what (bind binder x)
            let l, r = side left, side right
            value (ScalarExpr.Binary((if op = SqlBinaryOp.And then BinaryOp.And else BinaryOp.Or), l.Expr, r.Expr)) LogicalTypes.Boolean

        | SqlExprKind.Binary((SqlBinaryOp.Eq | SqlBinaryOp.NotEq | SqlBinaryOp.Lt | SqlBinaryOp.LtEq | SqlBinaryOp.Gt | SqlBinaryOp.GtEq) as op, left, right) ->
            let l, r, common = unify binder span "compare" (bind binder left) (bind binder right)
            if op <> SqlBinaryOp.Eq && op <> SqlBinaryOp.NotEq then expectOrdered binder span "A comparison by <, <=, > or >=" common
            let irOp =
                match op with
                | SqlBinaryOp.Eq -> BinaryOp.Eq
                | SqlBinaryOp.NotEq -> BinaryOp.NotEq
                | SqlBinaryOp.Lt -> BinaryOp.Lt
                | SqlBinaryOp.LtEq -> BinaryOp.LtEq
                | SqlBinaryOp.Gt -> BinaryOp.Gt
                | _ -> BinaryOp.GtEq
            value (ScalarExpr.Binary(irOp, l.Expr, r.Expr)) LogicalTypes.Boolean

        | SqlExprKind.Binary(SqlBinaryOp.Concat, left, right) ->
            // (a || b || c is one concatenation of three: each is looked at for NULL once.)
            let rec operands (e: SqlExpr) (behind: SqlExpr list) =
                Depth.check ()
                match e.Kind with
                | SqlExprKind.Binary(SqlBinaryOp.Concat, a, b) -> operands a (operands b behind)
                | _ -> e :: behind
            let written = operands e []
            let values = if written.Length > 2 then written |> List.map (fun o -> match o.Kind with SqlExprKind.ArrayLiteral _ -> None | _ -> Some(bind binder o)) else []
            if not values.IsEmpty && values |> List.forall (function Some v -> hasText v | None -> false) then
                let texts = List.map2 (fun o (v: SqlValue option) -> (asText binder o v.Value).Expr) written values
                joinedTexts texts
            else
            let lv, rv = match bindTogether binder "concatenate" [ left; right ] with [ l; r ] -> l, r | _ -> invalidOp "||"
            match SqlTypes.classify lv.Type, SqlTypes.classify rv.Type with
            // Of lists: the items of the first and behind them those of the second; NULL when either is.
            | SqlTypeClass.List _, _
            | _, SqlTypeClass.List _ -> listsConcatenated binder span [ left.Span, lv; right.Span, rv ]
            | _ ->
                let l, r = asText binder left lv, asText binder right rv
                // SQL's || is null when an operand is (the IR's StringConcat reads null as the empty string).
                let anyNull = ScalarExpr.Binary(BinaryOp.Or, ScalarExpr.Unary(UnaryOp.IsNull, l.Expr), ScalarExpr.Unary(UnaryOp.IsNull, r.Expr))
                value (ScalarExpr.Conditional(anyNull, lit (LiteralValue.Null LogicalTypes.String), ScalarExpr.Binary(BinaryOp.StringConcat, l.Expr, r.Expr))) LogicalTypes.String

        | SqlExprKind.Binary((SqlBinaryOp.Distance | SqlBinaryOp.CosineDistance) as op, left, right) ->
            if op = SqlBinaryOp.Distance then ofVectors binder "<->" "distance" [ left; right ] else ofVectors binder "<=>" "cosine_distance" [ left; right ]

        | SqlExprKind.Binary(SqlBinaryOp.Power, left, right) ->
            let call = { Name = [ { Text = "pow"; Quoted = false; Span = span } ]; Distinct = false; Star = false; Arguments = [ left; right ]; OrderBy = []; IgnoreNulls = false; Filter = None; Over = None }
            scalarFunction binder span "pow" call
        | SqlExprKind.Binary((SqlBinaryOp.BitAnd | SqlBinaryOp.BitOr) as op, left, right) ->
            let shown, irOp = if op = SqlBinaryOp.BitAnd then "&", BinaryOp.BitAnd else "|", BinaryOp.BitOr
            ofBits binder span shown irOp (bind binder left) (bind binder right) left.Span right.Span
        | SqlExprKind.Binary((SqlBinaryOp.ShiftLeft | SqlBinaryOp.ShiftRight) as op, left, right) ->
            shifted binder (op = SqlBinaryOp.ShiftLeft) (bind binder left) (bind binder right) left.Span right.Span

        | SqlExprKind.Binary(op, left, right) ->
            // (UTC's clocks have no day of another length than 24 hours.)
            let written (e: SqlExpr) =
                if binder.Zone = "UTC" then None
                else writtenInterval binder e |> Option.filter (fun (i, times) -> i.Days <> 0L && (times.IsNone || not i.IsOfMonths))
            match op, written left, written right with
            | (SqlBinaryOp.Add | SqlBinaryOp.Subtract), _, Some(interval, times) ->
                let at = bind binder left
                if SqlTypes.classify at.Type = SqlTypeClass.Instant then movedByClocks binder at interval times (op = SqlBinaryOp.Subtract)
                else arithmetic binder span op at (bind binder right) left.Span right.Span
            | SqlBinaryOp.Add, Some(interval, times), _ ->
                let at = bind binder right
                if SqlTypes.classify at.Type = SqlTypeClass.Instant then movedByClocks binder at interval times false
                else arithmetic binder span op (bind binder left) at left.Span right.Span
            | _ -> arithmetic binder span op (bind binder left) (bind binder right) left.Span right.Span

        | SqlExprKind.IsNull(operand, negated) ->
            let v = bind binder operand
            value (ScalarExpr.Unary((if negated then UnaryOp.IsNotNull else UnaryOp.IsNull), v.Expr)) LogicalTypes.Boolean

        | SqlExprKind.IsDistinctFrom(left, right, negated) ->
            let l, r, _ = unify binder span "compare" (bind binder left) (bind binder right)
            match l.Expr, r.Expr with
            | tested, ScalarExpr.Literal(LiteralValue.Null _)
            | ScalarExpr.Literal(LiteralValue.Null _), tested -> value (ScalarExpr.Unary((if negated then UnaryOp.IsNull else UnaryOp.IsNotNull), tested)) LogicalTypes.Boolean
            | _ -> value (ScalarExpr.Binary((if negated then BinaryOp.EqMissing else BinaryOp.NotEqMissing), l.Expr, r.Expr)) LogicalTypes.Boolean

        | SqlExprKind.Between(operand, low, high, negated) ->
            let x = bind binder operand
            let values, common = unifyAll binder [ operand.Span; low.Span; high.Span ] "compare" [ x; bind binder low; bind binder high ]
            expectOrdered binder span "BETWEEN" common
            let x, lo, hi = values.[0], values.[1], values.[2]
            let between = ScalarExpr.Binary(BinaryOp.And, ScalarExpr.Binary(BinaryOp.GtEq, x.Expr, lo.Expr), ScalarExpr.Binary(BinaryOp.LtEq, x.Expr, hi.Expr))
            value (if negated then ScalarExpr.Unary(UnaryOp.Not, between) else between) LogicalTypes.Boolean

        | SqlExprKind.InList(operand, items, negated) ->
            let operandValue = bind binder operand
            let values, common = unifyAll binder (operand.Span :: (items |> List.map (fun i -> i.Span))) "compare" (operandValue :: (items |> List.map (bind binder)))
            // (Among decimals a number written out is that number whatever type it has: the values stay as they are, and theirs is none to be cast to.)
            let isDecimal t = match SqlTypes.classify t with SqlTypeClass.Decimal _ -> true | _ -> false
            let ofDecimals = isDecimal common
            let literals =
                values.Tail
                |> List.choose (fun v ->
                    match v.Expr with
                    | ScalarExpr.Literal l -> Some l
                    | ScalarExpr.Cast(ScalarExpr.Literal(LiteralValue.Decimal _ as l), _, _) when ofDecimals -> Some l
                    | _ -> None)
            let x, items = (if ofDecimals && isDecimal operandValue.Type && literals.Length = values.Tail.Length then operandValue else values.Head), values.Tail
            if literals.Length = items.Length then
                value (ScalarExpr.InList(x.Expr, InListSource.Literals literals, negated, false)) LogicalTypes.Boolean
            else
                let any = items |> List.map (fun v -> ScalarExpr.Binary(BinaryOp.Eq, x.Expr, v.Expr)) |> List.reduce (fun a b -> ScalarExpr.Binary(BinaryOp.Or, a, b))
                value (if negated then ScalarExpr.Unary(UnaryOp.Not, any) else any) LogicalTypes.Boolean

        | SqlExprKind.InSubquery(operand, query, negated) ->
            let x = bind binder operand
            let sub = subqueryOf binder query
            match sub.Columns with
            | [ (column, t) ] ->
                let common =
                    match SqlTypes.common x.Type t with
                    | Some c -> c
                    | None -> fail binder span $"Cannot compare {SqlTypes.display x.Type} with the subquery's {SqlTypes.display t}" (SqlTypes.nestedAdvice x.Type t)
                let x = convert binder operand.Span x common
                let plan =
                    if t.Display = common.Display then sub.Plan
                    else LogicalPlan.Project(sub.Plan, [ column, widen binder.Zone t common (ScalarExpr.Column column) ])
                let test = ScalarExpr.Subquery(sub.Scope, plan, SubqueryKind.In(x.Expr, false))
                value (if negated then ScalarExpr.Unary(UnaryOp.Not, test) else test) LogicalTypes.Boolean
            | columns -> fail binder query.Span $"The subquery of IN must give one column, not {columns.Length}" None

        | SqlExprKind.Quantified(operand, SqlBinaryOp.Eq, false, query) -> bindNode binder { e with Kind = SqlExprKind.InSubquery(operand, query, false) }
        | SqlExprKind.Quantified(operand, SqlBinaryOp.NotEq, true, query) -> bindNode binder { e with Kind = SqlExprKind.InSubquery(operand, query, true) }
        | SqlExprKind.Quantified(operand, op, all, query) -> quantified binder span operand op all query

        | SqlExprKind.Exists query ->
            let sub = subqueryOf binder query
            value (ScalarExpr.Subquery(sub.Scope, sub.Plan, SubqueryKind.Exists)) LogicalTypes.Boolean

        | SqlExprKind.ScalarSubquery query ->
            let sub = subqueryOf binder query
            match sub.Columns with
            | [ (_, t) ] -> value (ScalarExpr.Subquery(sub.Scope, sub.Plan, SubqueryKind.Scalar)) t
            | columns -> fail binder query.Span $"A subquery used as a value must give one column, not {columns.Length}" None

        | SqlExprKind.Like(operand, pattern, escape, negated) -> like binder span operand pattern escape negated false
        | SqlExprKind.ILike(operand, pattern, escape, negated) -> like binder span operand pattern escape negated true
        | SqlExprKind.RLike _ -> fail binder span "RLIKE is Spark's, not SQL's" None

        | SqlExprKind.Case(operand, whens, otherwise) ->
            let tests =
                match operand with
                | Some o ->
                    let subject = bind binder o
                    whens
                    |> List.map (fun (w, _) ->
                        let l, r, _ = unify binder w.Span "compare" subject (bind binder w)
                        value (ScalarExpr.Binary(BinaryOp.Eq, l.Expr, r.Expr)) LogicalTypes.Boolean)
                | None -> whens |> List.map (fun (w, _) -> expectBoolean binder w.Span "A WHEN condition" (bind binder w))
            let resultSpans = (whens |> List.map (fun (_, v) -> v.Span)) @ (otherwise |> Option.map (fun o -> [ o.Span ]) |> Option.defaultValue [ span ])
            let resultValues = bindTogether binder "combine CASE results of" ((whens |> List.map snd) @ Option.toList otherwise)
            let resultValues = if otherwise.IsNone then resultValues @ [ nullOf LogicalTypes.Null ] else resultValues
            let results, t = unifyAll binder resultSpans "combine CASE results of" resultValues
            let rec chain (tests: SqlValue list) (results: SqlValue list) =
                Depth.check ()
                match tests, results with
                | [], [ last ] -> last.Expr
                | test :: tests, result :: results -> ScalarExpr.Conditional(test.Expr, result.Expr, chain tests results)
                | _ -> invalidOp "CASE arms"
            value (chain tests results) t

        // A list written out, cast to a list type: each item cast to the item type (an empty one gets its type so).
        | SqlExprKind.Cast({ Kind = SqlExprKind.ArrayLiteral items }, ({ Name = "ARRAY"; Arguments = [ itemTypeName ] } as typeName), isTry) ->
            match SqlTypes.ofTypeName typeName with
            | Some listType ->
                let itemType = (LogicalTypes.tryItem listType).Value
                let cast (item: SqlExpr) = (bind binder { Kind = SqlExprKind.Cast(item, itemTypeName, isTry); Span = item.Span }).Expr
                match SqlTypes.fixedSize listType with
                | Some size when size <> items.Length && isTry -> nullOf listType
                | Some size when size <> items.Length ->
                    fail binder span $"A list of {items.Length} items is no {SqlTypes.display listType}, whose lists have {size}" (Some "TRY_CAST gives NULL there.")
                | Some _ -> value (ScalarExpr.Cast((listValue (items |> List.map cast) itemType).Expr, listType, true)) listType
                | None -> listValue (items |> List.map cast) itemType
            | None -> fail binder typeName.Span $"Unknown type {(SqlTypes.unknownName itemTypeName).Name}" (Some $"Types: {SqlTypes.names}, and lists of them (INTEGER[]).")

        // A struct written out, cast to a struct type: each field cast to that of its name.
        | SqlExprKind.Cast({ Kind = SqlExprKind.StructLiteral written }, ({ Name = "STRUCT"; Fields = _ :: _ } as typeName), isTry) when (SqlTypes.ofTypeName typeName).IsSome ->
            let names (a: SqlIdentifier) (b: SqlIdentifier) = String.Equals(a.Text, b.Text, StringComparison.OrdinalIgnoreCase)
            // (A field the type lacks is dropped, once it is found to be a value.)
            for name, v in written do
                if not (typeName.Fields |> List.exists (names name)) then bind binder v |> ignore
            if not (typeName.Fields |> List.exists (fun f -> written |> List.exists (fst >> names f))) then
                noFieldInCommon binder span (written |> List.map (fun (n, _) -> n.Text)) (typeName.Fields |> List.map (fun f -> f.Text))
            structValue (
                List.map2
                    (fun (f: SqlIdentifier) (fieldType: SqlTypeName) ->
                        match written |> List.tryFind (fst >> names f) with
                        | Some(_, v) -> f.Text, bind binder { Kind = SqlExprKind.Cast(v, fieldType, isTry); Span = v.Span }
                        | None -> f.Text, nullOf (SqlTypes.ofTypeName fieldType).Value)
                    typeName.Fields
                    typeName.Arguments)

        | SqlExprKind.Cast(operand, typeName, isTry) ->
            let target =
                match SqlTypes.ofTypeName typeName with
                | Some t -> t
                | None -> fail binder typeName.Span $"Unknown type {(SqlTypes.unknownName typeName).Name}" (Some $"Types: {SqlTypes.names}, and lists of them (INTEGER[], of 3 items each INTEGER[3]).")
            castTo binder span operand.Span (bind binder operand) target isTry

        | SqlExprKind.ToColumn(operand, target, column) ->
            let refuse span t = fail binder span $"A list is no {SqlTypes.display t}" None
            if isUntyped operand then typedAs refuse target operand
            else
                let v = bind binder operand
                try castTo binder operand.Span operand.Span v target false
                with :? SqlException as e -> fail binder e.Span $"{e.Reason}, the type of the column {column}" e.Suggestion

        | SqlExprKind.Extract(field, operand) ->
            let v = bind binder operand
            datePartOf binder span operand.Span "EXTRACT" field v

        | SqlExprKind.Function call -> bindCall binder span call
        | SqlExprKind.Subscript(target, key) ->
            let read = bind binder target
            match SqlTypes.classify read.Type with
            | SqlTypeClass.String -> character binder read key.Span (bind binder key)
            | _ -> mapLookup binder span read key.Span (bind binder key)
        | SqlExprKind.Field(target, field) -> fieldRead binder span (bind binder target) field
        | SqlExprKind.StructLiteral fields -> structValue (fields |> List.map (fun (name, v) -> name.Text, bind binder v))
        | SqlExprKind.StructInsert(target, fields) ->
            let whole = bind binder target
            match SqlTypes.classify whole.Type with
            | SqlTypeClass.Struct had ->
                for name, _ in fields do
                    if had |> List.exists (fun (n, _) -> String.Equals(n, name.Text, StringComparison.OrdinalIgnoreCase)) then
                        fail binder name.Span $"The struct has a field {name.Text} already" None
                // (Of a NULL struct too it is a struct: its fields are NULL.)
                structValue ((had |> List.map (fun (n, t) -> n, value (fieldOf whole.Expr (n, t)) t)) @ (fields |> List.map (fun (name, v) -> name.Text, bind binder v)))
            | _ -> fail binder target.Span $"struct_insert() takes a struct, not {SqlTypes.display whole.Type}" None
        | SqlExprKind.Slice(target, low, high) ->
            let bound (e: SqlExpr option) = e |> Option.map (fun e -> e.Span, bind binder e)
            slice binder span (bind binder target) (bound low) (bound high)
        | SqlExprKind.ListParameter list ->
            match itemsOf e with
            | items when items |> List.forall (fun i -> match i.Kind with SqlExprKind.Literal SqlLiteral.Null -> true | _ -> false) ->
                listValue (items |> List.map (fun _ -> lit (LiteralValue.Null list.ItemType))) list.ItemType
            | items -> bind binder (node (SqlExprKind.ArrayLiteral items))
        | SqlExprKind.ArrayLiteral [] -> fail binder span "An empty list has no item type" (Some "Give it one: CAST([] AS INTEGER[]).")
        | SqlExprKind.ArrayLiteral items ->
            let values, itemType = unifyAll binder (items |> List.map (fun i -> i.Span)) "combine list items of" (bindTogether binder "combine list items of" items)
            if SqlTypes.isNull itemType then fail binder span "A list of NULLs has no item type" (Some "Give it one: CAST([NULL] AS INTEGER[]).")
            listValue (values |> List.map (fun v -> v.Expr)) itemType
        | SqlExprKind.Series series ->
            // The numbers as a list: worked out of their indices.
            let numbers = seriesNumbers binder series (fun _ date -> date)
            let start = match numbers.Item with SqlSeriesItem.MonthsFrom start -> Some start | _ -> None
            if numbers.First :: numbers.Step :: Option.toList start |> List.exists ScalarExprOps.containsWindow then
                fail binder span $"A window function in {series.Name}() is not supported" (Some "Work it out in a query in FROM, and read its column.")
            let indices = ScalarExpr.Function(ScalarFunction.ListIndices, [ numbers.Count ], LogicalType.ListOf LogicalTypes.Int64)
            let within = ScalarExprOps.elementsFromWithin
            let number = { numbers with First = within numbers.First; Step = within numbers.Step; Item = (match start with Some start -> SqlSeriesItem.MonthsFrom(within start) | None -> numbers.Item) }
            let index = ScalarExpr.Column ""
            let listOf (item: ScalarExpr) (t: LogicalType) =
                let list = if item = index then indices else ScalarExpr.Function(ScalarFunction.ListEval, [ indices; item ], LogicalType.ListOf t)
                if LogicalPlanOps.subqueryReadsElement list then fail binder span "A subquery that reads the item is not supported: it is another one for each item of a list" (Some "Unnest the list, and join.")
                value list (LogicalType.ListOf t)
            match numbers.Item with
            | SqlSeriesItem.Number t -> castTo binder span span (listOf (number.At index) LogicalTypes.Int64) (LogicalType.ListOf t) false
            | _ -> listOf (number.ItemAt index) LogicalTypes.Date
        | SqlExprKind.Lambda _ ->
            fail binder span "A function of each item (x -> ...) is no value of its own" (Some "It is the second argument of list_transform(list, x -> ...) and list_filter(list, x -> ...).")
        | SqlExprKind.MapLiteral [] ->
            fail binder span "MAP {} has no key and value types" (Some "Give the map entries (MAP {'k': 1}), or read empty maps from a table.")
        | SqlExprKind.MapLiteral entries ->
            mapValue binder span (entries |> List.map (fun (k, v) -> (k.Span, bind binder k), (v.Span, bind binder v)))

    /// `(x).a`, `s['a']`: a field of a struct; NULL of a NULL struct.
    and private fieldRead (binder: SqlBinder) (span: SqlSpan) (whole: SqlValue) (field: SqlIdentifier) : SqlValue =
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
        | _ -> fail binder span $"A field is read of a struct, and a value of type {SqlTypes.display whole.Type} has no {field.Text}" None

    and private bindColumn (binder: SqlBinder) (span: SqlSpan) (name: SqlName) : SqlValue =
        let shown = name |> List.map (fun p -> p.Text) |> String.concat "."
        match SqlNames.reach binder.Scope name with
        | SqlResolution.Found(column, subqueries, _) -> columnValue binder column subqueries
        | SqlResolution.Ambiguous candidates ->
            let choices = String.Join(" or ", candidates)
            fail binder span $"The column name {shown} is ambiguous: it could be {choices}" (Some "Qualify it with its table's name or alias.")
        | SqlResolution.NoRelation qualifier ->
            let relations = binder.Scope.Relations |> List.choose (fun r -> r.Name |> Option.map (fun n -> n.Text))
            let hint = SqlNames.suggest qualifier relations |> Option.map (fun n -> $"Did you mean {n}?")
            fail binder span $"No table or alias named {qualifier} in this query" hint
        | SqlResolution.NoField(column, field) ->
            match SqlTypes.classify column.Type with
            | SqlTypeClass.Struct _ -> fieldRead binder span (columnValue binder column []) field
            | _ -> fail binder span $"{column.Name} is no table of this query and no struct, but a column of type {SqlTypes.display column.Type}: it has no {field.Text}" None
        // The clock, whose names stand without parentheses, where no column has one of them.
        | SqlResolution.NotFound _ when isClock name -> clock binder (name.Head.Text.ToLowerInvariant())
        | SqlResolution.NotFound inReach ->
            let last = (List.last name).Text
            let hint = SqlNames.suggest last inReach.Value |> Option.map (fun n -> $"Did you mean {n}?")
            fail binder span $"Unknown column {shown}" hint

    /// Whether a value is a text or has one: none of lists, structs, maps and bytes.
    and private hasText (v: SqlValue) =
        match SqlTypes.classify v.Type with
        | SqlTypeClass.List _ | SqlTypeClass.Struct _ | SqlTypeClass.Map _ | SqlTypeClass.Blob | SqlTypeClass.Other -> false
        | _ -> true

    /// A value as text, for || and concat: a number, a date or a time as CAST(... AS VARCHAR) writes it.
    and private asText (binder: SqlBinder) (e: SqlExpr) (v: SqlValue) =
        match SqlTypes.classify v.Type with
        | SqlTypeClass.String -> v
        | SqlTypeClass.Null -> nullOf LogicalTypes.String
        | _ when hasText v -> castTo binder e.Span e.Span v LogicalTypes.String false
        | SqlTypeClass.List _ -> fail binder e.Span $"|| and concat take text, and {SqlTypes.display v.Type} is a list" (Some "array_to_string(list, ', ') makes one text of its items.")
        | _ -> fail binder e.Span $"|| and concat take text, and there is none for a {SqlTypes.display v.Type}" (match SqlTypes.classify v.Type with SqlTypeClass.Struct _ -> Some "Name the fields: s.a || s.b." | SqlTypeClass.Blob -> Some "decode(x) gives the text bytes are in UTF-8, hex(x) one of any bytes." | _ -> None)

    /// An instant moved by an interval written out that has days: by its months, then by its days as the query's clocks show them (noon stays noon where the clocks change
    /// between), at last by its hours and what is shorter, which pass.
    and private movedByClocks (binder: SqlBinder) (at: SqlValue) (interval: WrittenInterval) (times: SqlExpr option) (isBack: bool) : SqlValue =
        let sign = if isBack then -1L else 1L
        let fold (e: ScalarExpr) = KnownTimes.tryFold e |> Option.defaultValue e
        let by (time: ScalarExpr) (t: LogicalType) (length: TimeSpan) = fold (ScalarExpr.Function(ScalarFunction.DtOffsetBy, [ time; lit (LiteralValue.TimeSpan length) ], t))
        let shown = (local binder at).Expr
        let instant (shown: ScalarExpr) = fromZone binder.Zone LogicalTypes.Datetime shown
        match times with
        | None ->
            let months = int (sign * interval.Months)
            let moved = if months = 0 then shown else fold (ScalarExpr.Function(ScalarFunction.DtOffsetMonths, [ shown; lit (LiteralValue.Int32 months) ], LogicalTypes.Datetime))
            let moved = instant (by moved LogicalTypes.Datetime (TimeSpan.FromTicks(sign * interval.Days * TimeSpan.TicksPerDay)))
            value (if interval.Time = TimeSpan.Zero then moved else by moved LogicalTypes.DatetimeUtc (TimeSpan.FromTicks(sign * interval.Time.Ticks))) LogicalTypes.DatetimeUtc
        | Some times ->
            let n = whole binder times.Span "What an interval is multiplied by" (bind binder times)
            // `n` times a length, on the count of microseconds of a time.
            let later (time: ScalarExpr) (t: LogicalType) (length: int64) =
                let micros = ScalarExpr.Binary(BinaryOp.Multiply, n, lit (LiteralValue.Int64(sign * length / TimeSpan.TicksPerMicrosecond)))
                ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.Add, ScalarExpr.Cast(time, LogicalTypes.Int64, false), micros), t, false)
            let moved = instant (later shown LogicalTypes.Datetime (interval.Days * TimeSpan.TicksPerDay))
            let moved = if interval.Time = TimeSpan.Zero then moved else later moved LogicalTypes.DatetimeUtc interval.Time.Ticks
            // (Moved by no day, one of two hours the clocks show alike stays itself.)
            let still = ScalarExpr.Binary(BinaryOp.Eq, n, lit (LiteralValue.Int64 0L))
            value (ScalarExpr.Conditional(still, ScalarExpr.Cast(at.Expr, LogicalTypes.DatetimeUtc, false), moved)) LogicalTypes.DatetimeUtc

    and private arithmetic (binder: SqlBinder) (span: SqlSpan) (op: SqlBinaryOp) (l: SqlValue) (r: SqlValue) (lSpan: SqlSpan) (rSpan: SqlSpan) : SqlValue =
        let opText =
            match op with
            | SqlBinaryOp.Add -> "+"
            | SqlBinaryOp.Subtract -> "-"
            | SqlBinaryOp.Multiply -> "*"
            | SqlBinaryOp.Divide -> "/"
            | SqlBinaryOp.IntegerDivide -> "//"
            | _ -> "%"
        let days (v: SqlValue) (vSpan: SqlSpan) =
            match v.Expr with
            | ScalarExpr.Literal(LiteralValue.Int32 n) -> lit (LiteralValue.TimeSpan(TimeSpan.FromDays(float n)))
            | ScalarExpr.Literal(LiteralValue.TimeSpan _) -> v.Expr
            | _ -> fail binder vSpan "Only a whole number written as a literal (or INTERVAL 'n' DAY) is added to a date" None
        let negate (offset: ScalarExpr) =
            match offset with
            | ScalarExpr.Literal(LiteralValue.TimeSpan t) -> lit (LiteralValue.TimeSpan(-t))
            | other -> other
        let months (interval: SqlValue) = match interval.Expr with CalendarInterval interval -> Some interval | _ -> None
        let byMonths (date: SqlValue) (n: int, _: TimeSpan) (negated: bool) =
            value (ScalarExpr.Function(ScalarFunction.DtOffsetMonths, [ date.Expr; lit (LiteralValue.Int32(if negated then -n else n)) ], date.Type)) date.Type
        let count (e: ScalarExpr) =
            match e with
            | ScalarExpr.Literal(LiteralValue.TimeSpan t) -> lit (LiteralValue.Int64(t.Ticks / TimeSpan.TicksPerMicrosecond))
            | _ -> ScalarExpr.Cast(e, LogicalTypes.Int64, false)
        let lengthOf (micros: ScalarExpr) = value (ScalarExpr.Cast(micros, LogicalTypes.Duration, false)) LogicalTypes.Duration
        /// The microseconds of a timestamp since 1970-01-01, of an instant since that midnight in UTC.
        let micros (v: SqlValue) = count (ScalarExpr.Cast((utcClock v).Expr, LogicalTypes.Datetime, false))
        /// A date or a timestamp without a time zone as an instant.
        let instantOf (v: SqlValue) = if SqlTypes.classify v.Type = SqlTypeClass.Instant then v else value (fromZone binder.Zone v.Type v.Expr) LogicalTypes.DatetimeUtc
        let isOffset (v: SqlValue) = SqlTypes.isInteger v.Type || SqlTypes.classify v.Type = SqlTypeClass.Interval
        /// A date or a timestamp moved by so many days, or by a length of time.
        let moved (at: SqlValue) (atSpan: SqlSpan) (by: SqlValue) (bySpan: SqlSpan) (isBack: bool) =
            let isDate = SqlTypes.classify at.Type = SqlTypeClass.Date
            let op = if isBack then BinaryOp.Subtract else BinaryOp.Add
            match by.Expr with
            | ScalarExpr.Literal(LiteralValue.TimeSpan t) when isDate && t.Ticks % TimeSpan.TicksPerDay <> 0L ->
                let midnight = ScalarExpr.Cast(at.Expr, LogicalTypes.Datetime, false)
                value (ScalarExpr.Function(ScalarFunction.DtOffsetBy, [ midnight; (if isBack then negate by.Expr else by.Expr) ], LogicalTypes.Datetime)) LogicalTypes.Datetime
            | ScalarExpr.Literal(LiteralValue.Int32 _ | LiteralValue.TimeSpan _) ->
                let offset = days by bySpan
                value (ScalarExpr.Function(ScalarFunction.DtOffsetBy, [ at.Expr; (if isBack then negate offset else offset) ], at.Type)) at.Type
            | _ when SqlTypes.classify by.Type = SqlTypeClass.Interval ->
                value (ScalarExpr.Cast(ScalarExpr.Binary(op, micros at, count by.Expr), LogicalTypes.Datetime, false)) LogicalTypes.Datetime
            | _ when isDate -> value (SqlFunctions.dateOfDays (ScalarExprOps.checkedNarrow LogicalTypes.Int32 ScalarExprOps.unguarded (ScalarExpr.Binary(op, count (SqlFunctions.daysOf at.Expr), whole binder bySpan "The days added to a date" by)))) LogicalTypes.Date
            | _ -> fail binder bySpan "A timestamp is moved by an interval, not by a number" (Some "Say of what: ts + n * INTERVAL '1 day'.")
        /// A time of day moved by a length of time, round at midnight (a length of whole days leaves it).
        let turned (time: SqlValue) (by: SqlValue) (isBack: bool) =
            if by.Expr = lit (LiteralValue.TimeSpan TimeSpan.Zero) then time else
            let ofDay = ScalarExpr.Binary(BinaryOp.Multiply, ScalarExpr.Binary(BinaryOp.Modulo, count by.Expr, lit (LiteralValue.Int64(NanosPerDay / 1_000L))), lit (LiteralValue.Int64 1_000L))
            let moved = ScalarExpr.Binary((if isBack then BinaryOp.Subtract else BinaryOp.Add), nanosOfDay time.Expr, ofDay)
            let day = lit (LiteralValue.Int64 NanosPerDay)
            value (ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.Modulo, ScalarExpr.Binary(BinaryOp.Add, moved, day), day), LogicalTypes.Time, false)) LogicalTypes.Time
        /// An instant so much later, or earlier.
        let later (at: SqlValue) (by: SqlValue) (isBack: bool) =
            match by.Expr with
            | ScalarExpr.Literal(LiteralValue.TimeSpan t) when t = TimeSpan.Zero -> at
            | ScalarExpr.Literal(LiteralValue.TimeSpan _) ->
                let instant = if at.Type = SqlTypes.inUtc at.Type then at else value (ScalarExpr.Cast(at.Expr, SqlTypes.inUtc at.Type, false)) (SqlTypes.inUtc at.Type)
                let made = ScalarExpr.Function(ScalarFunction.DtOffsetBy, [ instant.Expr; (if isBack then negate by.Expr else by.Expr) ], instant.Type)
                value (KnownTimes.tryFold made |> Option.defaultValue made) instant.Type
            | _ -> value (ScalarExpr.Cast(ScalarExpr.Binary((if isBack then BinaryOp.Subtract else BinaryOp.Add), micros at, count by.Expr), LogicalTypes.DatetimeUtc, false)) LogicalTypes.DatetimeUtc
        /// The length of time an interval of months has behind them, after which a date moved by the months is moved by it: `1 month 2 days`.
        let timeOf (interval: SqlValue) = value (lit (LiteralValue.TimeSpan(snd (months interval).Value))) LogicalTypes.Duration
        let behind (at: SqlValue) (time: SqlValue) (isBack: bool) =
            if time.Expr = lit (LiteralValue.TimeSpan TimeSpan.Zero) then at else moved at lSpan time rSpan isBack
        match SqlTypes.classify l.Type, SqlTypes.classify r.Type, op with
        // A time of day goes round: months leave it as whole days do. Two of them are a length of time apart; a date has one to be a timestamp.
        | SqlTypeClass.Time, _, (SqlBinaryOp.Add | SqlBinaryOp.Subtract) when (months r).IsSome -> turned l (timeOf r) (op = SqlBinaryOp.Subtract)
        | _, SqlTypeClass.Time, SqlBinaryOp.Add when (months l).IsSome -> turned r (timeOf l) false
        | SqlTypeClass.Time, SqlTypeClass.Interval, (SqlBinaryOp.Add | SqlBinaryOp.Subtract) -> turned l r (op = SqlBinaryOp.Subtract)
        | SqlTypeClass.Interval, SqlTypeClass.Time, SqlBinaryOp.Add -> turned r l false
        | SqlTypeClass.Time, SqlTypeClass.Time, SqlBinaryOp.Subtract -> lengthOf (ScalarExpr.Binary(BinaryOp.Subtract, microsOfDay l.Expr, microsOfDay r.Expr))
        | SqlTypeClass.Date, SqlTypeClass.Time, SqlBinaryOp.Add
        | SqlTypeClass.Time, SqlTypeClass.Date, SqlBinaryOp.Add ->
            let date, time = if SqlTypes.classify l.Type = SqlTypeClass.Date then l, r else r, l
            value (ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.Add, micros date, microsOfDay time.Expr), LogicalTypes.Datetime, false)) LogicalTypes.Datetime
        | SqlTypeClass.Time, SqlTypeClass.Null, (SqlBinaryOp.Add | SqlBinaryOp.Subtract) -> nullOf l.Type
        | SqlTypeClass.Null, SqlTypeClass.Time, (SqlBinaryOp.Add | SqlBinaryOp.Subtract) -> nullOf r.Type
        // Instants: moved by calendar months as the query's clocks show them, by a length of time as they are (days written out: see `movedByClocks`); the time between two.
        | SqlTypeClass.Instant, _, (SqlBinaryOp.Add | SqlBinaryOp.Subtract) when (months r).IsSome ->
            let isBack = op = SqlBinaryOp.Subtract
            let moved = byMonths (local binder l) (months r).Value isBack
            later (value (fromZone binder.Zone LogicalTypes.Datetime moved.Expr) LogicalTypes.DatetimeUtc) (timeOf r) isBack
        | _, SqlTypeClass.Instant, SqlBinaryOp.Add when (months l).IsSome ->
            later (value (fromZone binder.Zone LogicalTypes.Datetime (byMonths (local binder r) (months l).Value false).Expr) LogicalTypes.DatetimeUtc) (timeOf l) false
        | SqlTypeClass.Instant, SqlTypeClass.Interval, (SqlBinaryOp.Add | SqlBinaryOp.Subtract) -> later l r (op = SqlBinaryOp.Subtract)
        | SqlTypeClass.Interval, SqlTypeClass.Instant, SqlBinaryOp.Add -> later r l false
        | SqlTypeClass.Instant, (SqlTypeClass.Instant | SqlTypeClass.Timestamp | SqlTypeClass.Date), SqlBinaryOp.Subtract
        | (SqlTypeClass.Timestamp | SqlTypeClass.Date), SqlTypeClass.Instant, SqlBinaryOp.Subtract -> lengthOf (ScalarExpr.Binary(BinaryOp.Subtract, micros (instantOf l), micros (instantOf r)))
        | SqlTypeClass.Instant, SqlTypeClass.Null, (SqlBinaryOp.Add | SqlBinaryOp.Subtract) -> nullOf l.Type
        | SqlTypeClass.Null, SqlTypeClass.Instant, (SqlBinaryOp.Add | SqlBinaryOp.Subtract) -> nullOf r.Type
        // date ± INTERVAL 'n' MONTH (or YEAR): a date (ISO), the day clamped to the month's last.
        | (SqlTypeClass.Date | SqlTypeClass.Timestamp), _, (SqlBinaryOp.Add | SqlBinaryOp.Subtract) when (months r).IsSome ->
            behind (byMonths l (months r).Value (op = SqlBinaryOp.Subtract)) (timeOf r) (op = SqlBinaryOp.Subtract)
        | _, (SqlTypeClass.Date | SqlTypeClass.Timestamp), SqlBinaryOp.Add when (months l).IsSome -> behind (byMonths r (months l).Value false) (timeOf l) false
        | _, _, _ when (months l).IsSome || (months r).IsSome ->
            fail binder span "An interval of months or years is only added to or subtracted from a date or a timestamp" None
        | (SqlTypeClass.Date | SqlTypeClass.Timestamp | SqlTypeClass.Interval), SqlTypeClass.Null, (SqlBinaryOp.Add | SqlBinaryOp.Subtract) -> nullOf l.Type
        | SqlTypeClass.Null, (SqlTypeClass.Date | SqlTypeClass.Timestamp | SqlTypeClass.Interval), (SqlBinaryOp.Add | SqlBinaryOp.Subtract) -> nullOf r.Type
        // The days between two dates, a whole number; the time between two timestamps (a date is its midnight), a length of time.
        | SqlTypeClass.Date, SqlTypeClass.Date, SqlBinaryOp.Subtract ->
            let days (d: SqlValue) = count (SqlFunctions.daysOf d.Expr)
            value (ScalarExpr.Binary(BinaryOp.Subtract, days l, days r)) LogicalTypes.Int64
        | (SqlTypeClass.Date | SqlTypeClass.Timestamp), (SqlTypeClass.Date | SqlTypeClass.Timestamp), SqlBinaryOp.Subtract -> lengthOf (ScalarExpr.Binary(BinaryOp.Subtract, micros l, micros r))
        // date ± days (an extension: `d_date + 5`), and ± a length of time: of whole days written out a date still, else a timestamp.
        | (SqlTypeClass.Date | SqlTypeClass.Timestamp), _, (SqlBinaryOp.Add | SqlBinaryOp.Subtract) when isOffset r -> moved l lSpan r rSpan (op = SqlBinaryOp.Subtract)
        | _, (SqlTypeClass.Date | SqlTypeClass.Timestamp), SqlBinaryOp.Add when isOffset l -> moved r rSpan l lSpan false
        | SqlTypeClass.Interval, SqlTypeClass.Interval, (SqlBinaryOp.Add | SqlBinaryOp.Subtract) ->
            lengthOf (ScalarExpr.Binary((if op = SqlBinaryOp.Add then BinaryOp.Add else BinaryOp.Subtract), count l.Expr, count r.Expr))
        | SqlTypeClass.Interval, SqlTypeClass.Integer _, SqlBinaryOp.Multiply -> lengthOf (ScalarExpr.Binary(BinaryOp.Multiply, count l.Expr, whole binder rSpan "What an interval is multiplied by" r))
        | SqlTypeClass.Integer _, SqlTypeClass.Interval, SqlBinaryOp.Multiply -> lengthOf (ScalarExpr.Binary(BinaryOp.Multiply, whole binder lSpan "What an interval is multiplied by" l, count r.Expr))
        // Of integers '/' is whole already. Of others DuckDB's '//' is a plain division (7.5 // 2 is 3.75): refused, for who writes it means a whole number.
        | _ when op = SqlBinaryOp.IntegerDivide ->
            expectNumeric binder lSpan "'//'" l
            expectNumeric binder rSpan "'//'" r
            let isWhole (v: SqlValue) = SqlTypes.isInteger v.Type || SqlTypes.isNull v.Type
            for v, at in [ l, lSpan; r, rSpan ] do
                if not (isWhole v) then
                    fail binder at $"'//' divides integers, not a value of type {SqlTypes.display v.Type}" (Some "Write trunc(x / y) for the whole part of a quotient.")
            numeric binder SqlBinaryOp.Divide opText l r lSpan rSpan
        | _ -> numeric binder op opText l r lSpan rSpan

    and private notOfBits (binder: SqlBinder) (span: SqlSpan) (shown: string) (v: SqlValue) : SqlValue =
        let hint = if SqlTypes.classify v.Type = SqlTypeClass.Boolean then "Write AND, OR, NOT or <> for booleans." else "Convert it with CAST(... AS BIGINT)."
        fail binder span $"'{shown}' is of the bits of integers, not of a value of type {SqlTypes.display v.Type}" (Some hint)

    /// Two integers put together bit by bit, in the type that holds the values of both.
    and private ofBits (binder: SqlBinder) (span: SqlSpan) (shown: string) (op: BinaryOp) (l: SqlValue) (r: SqlValue) (lSpan: SqlSpan) (rSpan: SqlSpan) : SqlValue =
        for v, at in [ l, lSpan; r, rSpan ] do
            if not (SqlTypes.isInteger v.Type || SqlTypes.isNull v.Type) then notOfBits binder at shown v |> ignore
        // (A number written out beside an unsigned one is one of its type.)
        let l, r = match literalsBeside [ l; r ] with [ a; b ] -> a, b | _ -> l, r
        match SqlTypes.commonNumeric l.Type r.Type with
        | Some common when SqlTypes.isInteger common ->
            let a, b = convert binder lSpan l common, convert binder rSpan r common
            value (ScalarExpr.Binary(op, a.Expr, b.Expr)) common
        | Some _ -> fail binder span $"{SqlTypes.display l.Type} {shown} {SqlTypes.display r.Type}: no integer type holds the values of both" (Some "Cast one to the other's type.")
        | None -> nullOf (if SqlTypes.isNull l.Type then r.Type else l.Type)

    /// `x << n` and `x >> n`, of the type of x. A count that is not from 0 to the type's width less one fails the query, and so does what the type
    /// cannot hold: a bit moved past its width, or a negative number moved to the left. (To the right a negative one keeps its sign.)
    and private shifted (binder: SqlBinder) (left: bool) (x: SqlValue) (n: SqlValue) (xSpan: SqlSpan) (nSpan: SqlSpan) : SqlValue =
        let shown = if left then "<<" else ">>"
        for v, at in [ x, xSpan; n, nSpan ] do
            if not (SqlTypes.isInteger v.Type || SqlTypes.isNull v.Type) then notOfBits binder at shown v |> ignore
        match SqlTypes.classify x.Type with
        | SqlTypeClass.Integer(width, signed) ->
            let error (message: string) = { Kind = QueryErrorKind.Overflow; Message = message }
            let long (v: int64) = lit (LiteralValue.Int64 v)
            let asserted (min: int64) (max: int64) (few: string) (many: string) (counted: ScalarExpr) (kept: ScalarExpr) =
                let check = { Min = min; Max = Some max; TooFew = error few; TooMany = error many }
                ScalarExpr.Function(ScalarFunction.AssertCount check, [ counted; kept; ScalarExprOps.unguarded ], x.Type)
            let range = $"A shift of {SqlTypes.display x.Type} is by 0 to {width - 1} bits"
            let moved (by: ScalarExpr) (e: ScalarExpr) (toLeft: bool) = ScalarExpr.Function((if toLeft then ScalarFunction.BitLeftShift else ScalarFunction.BitRightShift), [ e; by ], x.Type)
            let zero = ScalarExpr.Cast(lit (LiteralValue.Int32 0), x.Type, false)
            let greatest =
                match width, signed with
                | 8, true -> lit (LiteralValue.Int8 SByte.MaxValue)
                | 16, true -> lit (LiteralValue.Int16 Int16.MaxValue)
                | 32, true -> lit (LiteralValue.Int32 Int32.MaxValue)
                | 64, true -> lit (LiteralValue.Int64 Int64.MaxValue)
                | 8, _ -> lit (LiteralValue.UInt8 Byte.MaxValue)
                | 16, _ -> lit (LiteralValue.UInt16 UInt16.MaxValue)
                | 32, _ -> lit (LiteralValue.UInt32 UInt32.MaxValue)
                | _ -> lit (LiteralValue.UInt64 UInt64.MaxValue)
            // Moved to the left where the bits above those that stay are none: x lies from 0 to the greatest value moved to the right.
            let toLeft (by: ScalarExpr) (isIn: ScalarExpr option) =
                let few, many = "A negative number is not shifted to the left", $"A number shifted to the left is beyond {SqlTypes.display x.Type}"
                let past = ScalarExpr.Binary(BinaryOp.Gt, x.Expr, moved by greatest false)
                let side = ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Lt, x.Expr, zero), long -1L, ScalarExpr.Conditional(past, long 1L, long 0L))
                let side = match isIn with Some isIn -> ScalarExpr.Conditional(isIn, side, long 0L) | None -> side
                asserted 0L 0L few many side (moved by x.Expr true)
            match n.Expr with
            | _ when SqlTypes.isNull n.Type -> nullOf x.Type
            | ScalarExpr.Literal(LiteralValue.Int32 by) ->
                if by < 0 || by >= width then fail binder nSpan $"{range}, not by {by}" None
                let count = lit (LiteralValue.Int32 by)
                value (if left then toLeft count None else moved count x.Expr false) x.Type
            | _ ->
                let wide = if SqlTypes.classify n.Type = SqlTypeClass.Integer(64, false) then ScalarExprOps.checkedNarrow LogicalTypes.Int64 ScalarExprOps.unguarded n.Expr else whole binder nSpan "The count of a shift" n
                let isIn = ScalarExpr.Binary(BinaryOp.And, ScalarExpr.Binary(BinaryOp.GtEq, wide, long 0L), ScalarExpr.Binary(BinaryOp.Lt, wide, long (int64 width)))
                let by = ScalarExpr.Cast(wide, LogicalTypes.Int32, false)
                let kept = if left then toLeft by (Some isIn) else moved by x.Expr false
                value (asserted 0L (int64 (width - 1)) range range wide kept) x.Type
        | _ -> nullOf LogicalTypes.Null

    and private numeric (binder: SqlBinder) (op: SqlBinaryOp) (opText: string) (l: SqlValue) (r: SqlValue) (lSpan: SqlSpan) (rSpan: SqlSpan) : SqlValue =
        expectNumeric binder lSpan $"'{opText}'" l
        expectNumeric binder rSpan $"'{opText}'" r
        let irOp =
            match op with
            | SqlBinaryOp.Add -> BinaryOp.Add
            | SqlBinaryOp.Subtract -> BinaryOp.Subtract
            | SqlBinaryOp.Multiply -> BinaryOp.Multiply
            | SqlBinaryOp.Divide -> BinaryOp.Divide
            | _ -> BinaryOp.Modulo
        // Division and remainder by zero are null: a zero divisor is made null (the engine raises for decimals, gives
        // infinity for floating values, and evaluates both branches of a conditional, so the quotient cannot be masked).
        let safeDivisor (divisor: SqlValue) (zero: LiteralValue) =
            if op = SqlBinaryOp.Divide || op = SqlBinaryOp.Modulo then
                { divisor with Expr = ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Eq, divisor.Expr, lit zero), lit (LiteralValue.Null divisor.Type), divisor.Expr) }
            else divisor
        let isLong (v: SqlValue) = (SqlTypes.classify v.Type = SqlTypeClass.Integer(64, false))
        let whole = SqlTypes.isInteger l.Type && SqlTypes.isInteger r.Type
        // A quotient and a remainder of unsigned integers are no larger than the first: they stay what they are.
        let l, r =
            match op, (if whole && (isLong l || isLong r) then literalsBeside [ l; r ] else []) with
            | (SqlBinaryOp.Divide | SqlBinaryOp.Modulo), [ a; b ] -> a, b
            | _ -> l, r
        let common =
            match SqlTypes.arithmeticType l.Type r.Type with
            | Some _ when (op = SqlBinaryOp.Divide || op = SqlBinaryOp.Modulo) && SqlTypes.isUnsigned l.Type && SqlTypes.isUnsigned r.Type -> (SqlTypes.commonNumeric l.Type r.Type).Value
            | Some _ when op = SqlBinaryOp.Divide && whole && (isLong l || isLong r) ->
                fail binder lSpan $"{SqlTypes.display l.Type} {opText} {SqlTypes.display r.Type}: no integer type holds the values of both" (Some "Cast both to BIGINT for a whole quotient, or to DOUBLE.")
            | Some t -> t
            | None -> if SqlTypes.isNull l.Type then r.Type else l.Type
        match SqlTypes.classify common with
        | SqlTypeClass.Null -> nullOf LogicalTypes.Null
        | SqlTypeClass.Integer _ ->
            let a, b = convert binder lSpan l common, convert binder rSpan r common
            // SQL integer division truncates toward zero; by zero it is null (the IR's integer division is too).
            let irOp = if op = SqlBinaryOp.Divide then BinaryOp.TruncatedDivide else irOp
            value (ScalarExpr.Binary(irOp, a.Expr, b.Expr)) common
        | SqlTypeClass.Floating _ ->
            let a, b = convert binder lSpan l common, convert binder rSpan r common
            let zero = if common.Display = LogicalTypes.Float32.Display then LiteralValue.Float32 0.0f else LiteralValue.Float64 0.0
            let b = safeDivisor b zero
            value (ScalarExpr.Binary(irOp, a.Expr, b.Expr)) common
        | _ ->
            // Decimals: the result type as Spark computes it (Q4), the result cast to it. The engine's decimal result
            // has the larger operand scale (rounded), so a product's operands are at the product's scale where that is
            // finer than their common one (2.25 * 2.25 is 5.0625, not 5.06); a dividend is widened to the quotient's
            // scale; other operands meet in their common decimal.
            let d1, d2 = (SqlTypes.asDecimal l.Type).Value, (SqlTypes.asDecimal r.Type).Value
            let p, s = SqlTypes.decimalResult op d1 d2
            let result = SqlTypes.decimal (p, s)
            let operandType =
                match op with
                | SqlBinaryOp.Divide ->
                    let integral = max (fst d1 - snd d1) (fst d2 - snd d2)
                    SqlTypes.decimal (SqlTypes.fitDecimal (integral + s) s)
                | SqlBinaryOp.Multiply ->
                    match SqlTypes.classify common with
                    | SqlTypeClass.Decimal(_, commonScale) -> SqlTypes.decimal (SqlTypes.maxPrecision, max commonScale s)
                    | _ -> common
                | _ -> common
            let a, b = convert binder lSpan l operandType, convert binder rSpan r operandType
            let b = safeDivisor b (LiteralValue.Decimal 0m)
            let computed = ScalarExpr.Binary(irOp, a.Expr, b.Expr)
            // Spark's result type holds every result (a quotient's integral digits grow by the divisor's scale), so the
            // cast cannot fail: strict, it says so, and a non-null value stays non-null.
            value (if operandType.Display = result.Display then computed else ScalarExpr.Cast(computed, result, true)) result

    /// The functions of regular expressions: `s` the text, the first argument. The pattern, its options and a replacement are literals.
    and private byPattern (binder: SqlBinder) (span: SqlSpan) (name: string) (call: SqlFunctionCall) (args: SqlValue list) (s: ScalarExpr) : SqlValue =
        let str (t: string) = lit (LiteralValue.String t)
        let fn (f: ScalarFunction) (args: ScalarExpr list) (t: LogicalType) = ScalarExpr.Function(f, args, t)
        let texts = LogicalType.ListOf LogicalTypes.String
        let most = if name = "regexp_replace" || name.StartsWith("regexp_extract", StringComparison.Ordinal) then 4 else 3
        let least = if name = "regexp_replace" then 3 else 2
        if args.Length < least || args.Length > most then fail binder span $"{name}() takes {least} to {most} arguments, not {args.Length}" None
        let literal (i: int) (what: string) =
            match args.[i].Expr with
            | ScalarExpr.Literal(LiteralValue.String t) -> t
            | _ -> fail binder call.Arguments.[i].Span $"{what} of {name}() must be a text written as a literal" None
        let returned =
            match name with
            | "regexp_matches"
            | "regexp_full_match" -> LogicalTypes.Boolean
            | "regexp_replace"
            | "regexp_extract" -> LogicalTypes.String
            | _ -> texts
        let isExtract = name.StartsWith("regexp_extract", StringComparison.Ordinal)
        if args |> List.exists (fun a -> SqlTypes.isNull a.Type) then nullOf returned
        else
            let options = if args.Length = most then literal (most - 1) "The options" else ""
            let optionsSpan = if args.Length = most then call.Arguments.[most - 1].Span else span
            let mutable read = { IgnoresCase = false; DotIsAny = false }
            let mutable isPlain = false
            let mutable everywhere = false
            for c in options do
                match c with
                | 'i' -> read <- { read with IgnoresCase = true }
                | 'c' -> read <- { read with IgnoresCase = false }
                | 's' -> read <- { read with DotIsAny = true }
                | 'm'
                | 'n'
                | 'p' -> read <- { read with DotIsAny = false }
                | 'l' -> isPlain <- true
                | 'g' when name = "regexp_replace" -> everywhere <- true
                | 'g' -> fail binder optionsSpan $"The option g is for regexp_replace(), not {name}()" (Some(if name = "regexp_extract" then "regexp_extract_all() gives every match." else "Leave it out."))
                | _ -> fail binder optionsSpan $"{name}() has no option {c}" (Some "i ignores case, c does not, s has . match a line feed too, l takes the pattern as plain text, and g replaces every match.")
            /// The group asked for: 0 the whole match; or the names several are given.
            let group, names =
                if not isExtract || args.Length < 3 then 0, []
                else
                    match args.[2].Expr, call.Arguments.[2].Kind with
                    | ScalarExpr.Literal(LiteralValue.Int32 n), _ when n >= 0 -> n, []
                    | _, SqlExprKind.ArrayLiteral items when name = "regexp_extract" ->
                        let named (item: SqlExpr) =
                            match item.Kind with
                            | SqlExprKind.Literal(SqlLiteral.String n) -> n
                            | _ -> fail binder item.Span "The groups' names must be texts written as literals" None
                        items.Length, List.map named items
                    | _ -> fail binder call.Arguments.[2].Span $"The group of {name}() must be a whole number (0 or more) written as a literal" None
            let written = literal 1 "The pattern"
            // (Every group that captures costs: only where one is read.)
            let captures = group > 0 || name = "regexp_replace" && (literal 2 "The replacement").Contains '\\'
            let pattern =
                if isPlain then { Net = SqlPatterns.plain read written; Groups = 0 }
                else
                    match SqlPatterns.translate read captures written with
                    | Ok p -> p
                    | Error what -> fail binder call.Arguments.[1].Span $"The pattern has {what}, which is not supported" (Some "Patterns are those of RE2, as in DuckDB: no lookaround and no backreferences.")
            if group > pattern.Groups then
                fail binder call.Arguments.[2].Span $"The pattern has {pattern.Groups} group(s), and {name}() is asked for {group}" (Some "A group is what stands between parentheses: '([a-z]+)@(.+)'.")
            let regex = str pattern.Net
            let isFalse = lit (LiteralValue.Bool false)
            let orEmpty (group: int) =
                let found = fn ScalarFunction.StrExtract [ s; regex; lit (LiteralValue.Int32 group) ] LogicalTypes.String
                ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, s), lit (LiteralValue.Null LogicalTypes.String), ScalarExpr.Coalesce [ found; str "" ])
            match name with
            | "regexp_matches"
            | "regexp_full_match" ->
                let net = if name = "regexp_full_match" then (SqlPatterns.whole pattern).Net else pattern.Net
                value (PatternShapes.test s net |> Option.defaultValue (fn ScalarFunction.StrContains [ s; str net; isFalse ] LogicalTypes.Boolean)) LogicalTypes.Boolean
            | "regexp_replace" ->
                let put =
                    match SqlPatterns.replacement pattern.Groups (literal 2 "The replacement") with
                    | Ok put -> put
                    | Error what -> fail binder call.Arguments.[2].Span what None
                let replaced =
                    match PatternShapes.plain pattern.Net with
                    | Some plain when everywhere && not (put.Contains '$') -> fn ScalarFunction.ReplaceAll [ s; str plain; str put; lit (LiteralValue.Bool true) ] LogicalTypes.String
                    | _ when everywhere -> fn ScalarFunction.ReplaceAll [ s; regex; str put; isFalse ] LogicalTypes.String
                    | _ -> fn ScalarFunction.Replace [ s; regex; str put; lit (LiteralValue.Int64 1L) ] LogicalTypes.String
                value replaced LogicalTypes.String
            | "regexp_extract" when not names.IsEmpty ->
                let made = structValue (names |> List.mapi (fun i n -> n, value (orEmpty (i + 1)) LogicalTypes.String))
                value (ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, s), lit (LiteralValue.Null made.Type), made.Expr)) made.Type
            | "regexp_extract" -> value (orEmpty group) LogicalTypes.String
            | "regexp_extract_all" -> value (fn ScalarFunction.StrExtractAll [ s; regex; lit (LiteralValue.Int32 group) ] texts) texts
            | _ ->
                // (Between matches of nothing there is no telling where a part ends; of the empty pattern alone it is each character.)
                if written <> "" && SqlPatterns.matchesNothing pattern then
                    fail binder call.Arguments.[1].Span $"The pattern of {name}() matches the empty text too, which separates nothing" (Some "Ask for one character at least: ',+' instead of ',*'.")
                match (if written = "" then Some "" else PatternShapes.plain pattern.Net) with
                | Some separator -> value (fn ScalarFunction.StrSplit [ s; str separator; lit (LiteralValue.Bool true) ] texts) texts
                | None -> value (fn ScalarFunction.StrSplit [ s; regex; isFalse ] texts) texts

    /// `round(x, -places)`: to tens, hundreds and so on, halves away from 0.
    and private roundedToTens (binder: SqlBinder) (span: SqlSpan) (x: SqlValue) (places: int) : SqlValue =
        let zero (t: LogicalType) =
            let none = ScalarExpr.Unary(UnaryOp.IsNull, x.Expr)
            value (ScalarExpr.Cast(ScalarExpr.Conditional(none, lit (LiteralValue.Null LogicalTypes.Int32), lit (LiteralValue.Int32 0)), t, false)) t
        /// By whole numbers of the type `wide`: what is over the last multiple of the step is taken off, and a step put on where it is half of one or more.
        let whole (wide: LogicalType) (number: decimal -> ScalarExpr) =
            let bin (op: BinaryOp) (a: ScalarExpr) (b: ScalarExpr) = ScalarExpr.Binary(op, a, b)
            let step = Seq.fold (fun n _ -> n * 10m) 1m (seq { 1 .. places })
            let v = ScalarExpr.Cast(x.Expr, wide, false)
            let over = bin BinaryOp.Modulo v (number step)
            let up = ScalarExpr.Conditional(bin BinaryOp.GtEq over (number (step / 2m)), number step, ScalarExpr.Conditional(bin BinaryOp.LtEq over (number (-step / 2m)), number -step, number 0m))
            bin BinaryOp.Add (bin BinaryOp.Subtract v over) up
        match SqlTypes.classify x.Type with
        | SqlTypeClass.Null -> nullOf x.Type
        // (Half of 10^20 is beyond every BIGINT, half of 10^11 beyond every INTEGER.)
        | SqlTypeClass.Integer(bits, _) when places > (if bits = 64 then 19 else 10) -> zero x.Type
        | SqlTypeClass.Integer(bits, _) ->
            let wide, number =
                if bits < 64 then LogicalTypes.Int64, (fun (n: decimal) -> lit (LiteralValue.Int64(int64 n)))
                else
                    let t = SqlTypes.decimal (SqlTypes.maxPrecision, 0)
                    t, (fun n -> ScalarExpr.Cast(lit (LiteralValue.Decimal n), t, false))
            value (ScalarExprOps.checkedNarrow x.Type ScalarExprOps.unguarded (whole wide number)) x.Type
        | SqlTypeClass.Decimal(p, s) ->
            let rounded = SqlTypes.decimal (min SqlTypes.maxPrecision (p - s + 1), 0)
            if places > p - s then zero rounded
            elif places + 1 + s > SqlTypes.maxPrecision || places > 28 then
                fail binder span $"round() of a {SqlTypes.display x.Type} to {places} places before the point needs more than {SqlTypes.maxPrecision} digits" (Some "Cast it to a DECIMAL of fewer digits, or to DOUBLE.")
            else
                let wide = SqlTypes.decimal (SqlTypes.maxPrecision, s)
                value (ScalarExpr.Cast(whole wide (fun n -> ScalarExpr.Cast(lit (LiteralValue.Decimal n), wide, false)), rounded, false)) rounded
        // (No double is as large as half of 10^309.)
        | _ when places > 308 -> zero x.Type
        | _ ->
            let step = lit (LiteralValue.Float64(Double.Parse($"1e{places}", CultureInfo.InvariantCulture)))
            let steps = ScalarExpr.Binary(BinaryOp.Divide, ScalarExpr.Cast(x.Expr, LogicalTypes.Float64, false), step)
            let rounded = ScalarExpr.Function(ScalarFunction.Round RoundMode.HalfAwayFromZero, [ steps; lit (LiteralValue.Int32 0) ], LogicalTypes.Float64)
            value (ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.Multiply, rounded, step), x.Type, false)) x.Type

    /// `x op ANY (query)` and `x op ALL (query)` (other than `= ANY`, which is IN, and `<> ALL`, NOT IN), by SQL's
    /// three-valued rules over the subquery's values: ANY is false over no rows, ALL true; else null for a null x;
    /// else decided by the values that are not null (ANY true when x compares true with one, ALL false when with one
    /// it does not: the extreme value decides, MIN and MAX of SQL); else null when a value is null; else ALL true and
    /// ANY false. The count, the count of values, MIN and MAX are scalar subqueries over the same rows, which the
    /// Decorrelation pass computes in one grouping.
    and private quantified (binder: SqlBinder) (span: SqlSpan) (operand: SqlExpr) (op: SqlBinaryOp) (all: bool) (query: SqlQuery) : SqlValue =
        let x = bind binder operand
        let sub = subqueryOf binder query
        let quantifier = if all then "ALL" else "ANY"
        let column, t =
            match sub.Columns with
            | [ single ] -> single
            | columns -> fail binder query.Span $"The subquery of {quantifier} must give one column, not {columns.Length}" None
        let common =
            match SqlTypes.common x.Type t with
            | Some c -> c
            | None -> fail binder span $"Cannot compare {SqlTypes.display x.Type} with the subquery's {SqlTypes.display t}" (SqlTypes.nestedAdvice x.Type t)
        expectOrdered binder span $"A comparison with {quantifier}" common
        let x = (convert binder operand.Span x common).Expr
        let rows =
            if t.Display = common.Display then sub.Plan
            else LogicalPlan.Project(sub.Plan, [ column, widen binder.Zone t common (ScalarExpr.Column column) ])
        let over (aggregate: ScalarExpr) =
            let scope = binder.NextScope()
            let plan = LogicalPlanOps.mapOuterColumns sub.Scope (fun name ty -> ScalarExpr.OuterColumn(scope, name, ty)) rows
            ScalarExpr.Subquery(scope, LogicalPlan.Project(plan, [ "q", aggregate ]), SubqueryKind.Scalar)
        let v = Some(ScalarExpr.Column column)
        let asLong (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.Int64, false)
        let count = asLong (over (ScalarExpr.Aggregation(AggKind.Len, None, false)))
        let values = asLong (over (ScalarExpr.Aggregation(AggKind.Count, v, false)))
        let low = over (ScalarExpr.Aggregation(AggKind.MinNanLargest, v, false))
        let high = over (ScalarExpr.Aggregation(AggKind.MaxNanLargest, v, false))
        let compare (bound: ScalarExpr) =
            let irOp =
                match op with
                | SqlBinaryOp.Lt -> BinaryOp.Lt
                | SqlBinaryOp.LtEq -> BinaryOp.LtEq
                | SqlBinaryOp.Gt -> BinaryOp.Gt
                | _ -> BinaryOp.GtEq
            ScalarExpr.Binary(irOp, x, bound)
        let differs = ScalarExpr.Binary(BinaryOp.Or, ScalarExpr.Binary(BinaryOp.NotEq, x, low), ScalarExpr.Binary(BinaryOp.NotEq, x, high))
        let not' e = ScalarExpr.Unary(UnaryOp.Not, e)
        // The test the values that are not null decide by, and the result it decides.
        let decisive =
            match op, all with
            | (SqlBinaryOp.Gt | SqlBinaryOp.GtEq), false -> compare low
            | (SqlBinaryOp.Lt | SqlBinaryOp.LtEq), false -> compare high
            | (SqlBinaryOp.Gt | SqlBinaryOp.GtEq), true -> not' (compare high)
            | (SqlBinaryOp.Lt | SqlBinaryOp.LtEq), true -> not' (compare low)
            | SqlBinaryOp.Eq, true
            | SqlBinaryOp.NotEq, false -> differs
            | _ -> fail binder span $"{quantifier} needs a comparison" None
        let bool b = lit (LiteralValue.Bool b)
        let unknown = lit (LiteralValue.Null LogicalTypes.Boolean)
        let test =
            ScalarExpr.Conditional(
                ScalarExpr.Binary(BinaryOp.Eq, count, lit (LiteralValue.Int64 0L)),
                bool all,
                ScalarExpr.Conditional(
                    ScalarExpr.Unary(UnaryOp.IsNull, x),
                    unknown,
                    ScalarExpr.Conditional(
                        decisive,
                        bool (not all),
                        ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Gt, count, values), unknown, bool all))))
        value test LogicalTypes.Boolean

    /// `(a, b) IN (query)`, by ISO SQL's rule: true where a row of the query equals it item by item; else NULL where one would but for a
    /// NULL on either side; else false. Each part is an EXISTS that reads the items as its outer row's (`rowInFound` reads the shape in a condition).
    and private rowInSubquery (binder: SqlBinder) (span: SqlSpan) (items: SqlExpr list) (query: SqlQuery) (negated: bool) : SqlValue =
        let values = items |> List.map (bind binder)
        let sub = subqueryOf binder query
        if sub.Columns.Length <> values.Length then
            fail binder query.Span $"The subquery of IN must give {values.Length} columns, as many as the row has values, not {sub.Columns.Length}" None
        if values |> List.exists (fun v -> ScalarExprOps.containsSubquery v.Expr) then
            fail binder span "A subquery among the values of a row before IN is not supported" (Some "Work it out in a query around, as a column.")
        let pairs =
            List.map3
                (fun (v: SqlValue) (item: SqlExpr) (column, t) ->
                    match SqlTypes.common v.Type t with
                    | Some common -> (convert binder item.Span v common).Expr, (column, (if t.Display = common.Display then ScalarExpr.Column column else widen binder.Zone t common (ScalarExpr.Column column)))
                    | None -> fail binder item.Span $"Cannot compare {SqlTypes.display v.Type} with the subquery's {SqlTypes.display t}" (SqlTypes.nestedAdvice v.Type t))
                values
                items
                sub.Columns
        let rows = LogicalPlan.Project(sub.Plan, pairs |> List.map snd)
        let isNull (e: ScalarExpr) = ScalarExpr.Unary(UnaryOp.IsNull, e)
        let all (op: BinaryOp) = List.reduce (fun a b -> ScalarExpr.Binary(op, a, b))
        /// Whether some row passes a test of the pairs, each the item as the outer row has it and the query's column.
        let exists (test: (ScalarExpr * ScalarExpr) list -> ScalarExpr) =
            let scope = binder.NextScope()
            let ofOuter = ScalarExprOps.substitute (fun c -> Some(ScalarExpr.OuterColumn(scope, c, LogicalType.Unknown)))
            let plan = LogicalPlanOps.mapOuterColumns sub.Scope (fun name t -> ScalarExpr.OuterColumn(scope, name, t)) rows
            ScalarExpr.Subquery(scope, LogicalPlan.Filter(plan, test (pairs |> List.map (fun (x, (column, _)) -> ofOuter x, ScalarExpr.Column column))), SubqueryKind.Exists)
        let equal (x: ScalarExpr, y: ScalarExpr) = ScalarExpr.Binary(BinaryOp.Eq, y, x)
        let found = exists (List.map equal >> all BinaryOp.And)
        /// A row that differs in no item, with a NULL among those `nulls` names.
        let open' (nulls: (ScalarExpr * ScalarExpr) list -> ScalarExpr list) =
            exists (fun pairs ->
                ScalarExpr.Binary(BinaryOp.And, nulls pairs |> List.map isNull |> all BinaryOp.Or, pairs |> List.map (fun p -> ScalarExpr.Coalesce [ equal p; lit (LiteralValue.Bool true) ]) |> all BinaryOp.And))
        let mayBeNull (e: ScalarExpr) = match e with ScalarExpr.Literal(LiteralValue.Null _) -> true | ScalarExpr.Literal _ -> false | _ -> true
        let undecided = open' (List.map snd)
        let undecided =
            if pairs |> List.exists (fst >> mayBeNull) then ScalarExpr.Binary(BinaryOp.Or, undecided, open' (List.map fst >> List.filter mayBeNull)) else undecided
        let test = ScalarExpr.Conditional(found, lit (LiteralValue.Bool true), ScalarExpr.Conditional(undecided, lit (LiteralValue.Null LogicalTypes.Boolean), lit (LiteralValue.Bool false)))
        value (if negated then ScalarExpr.Unary(UnaryOp.Not, test) else test) LogicalTypes.Boolean

    /// LIKE, and ILIKE (`ignoresCase`): that of the text and the pattern in lower case.
    and private like (binder: SqlBinder) (span: SqlSpan) (operand: SqlExpr) (pattern: SqlExpr) (escape: SqlExpr option) (negated: bool) (ignoresCase: bool) : SqlValue =
        let subject = asText binder operand (bind binder operand)
        let subject = if ignoresCase then { subject with Expr = ScalarExpr.Function(ScalarFunction.ToLower, [ subject.Expr ], LogicalTypes.String) } else subject
        // (Texts put together are one: '%' || @part || '%'.)
        let rec written (e: SqlExpr) =
            match e.Kind with
            | SqlExprKind.Literal(SqlLiteral.String p) -> Some p
            | SqlExprKind.Binary(SqlBinaryOp.Concat, a, b) -> Option.map2 (+) (written a) (written b)
            | _ -> None
        let patternText =
            match written pattern with
            | Some p -> p
            | None -> fail binder pattern.Span "A LIKE pattern must be a string literal" None
        let escapeChar =
            match escape with
            | None -> None
            | Some { Kind = SqlExprKind.Literal(SqlLiteral.String e) } when e.Length = 1 -> Some e.[0]
            | Some e -> fail binder e.Span "ESCAPE takes one character, written as a string literal" None
        // The pattern as pieces: Some text for literal text, None for % (any text), and '_' (any one character).
        let pieces = ResizeArray<Choice<string, unit, unit>>()
        let text = StringBuilder()
        let flush () =
            if text.Length > 0 then
                pieces.Add(Choice1Of3(if ignoresCase then text.ToString().ToLowerInvariant() else text.ToString()))
                text.Clear() |> ignore
        let mutable i = 0
        while i < patternText.Length do
            let c = patternText.[i]
            if escapeChar = Some c then
                if i + 1 >= patternText.Length then fail binder pattern.Span "A LIKE pattern cannot end with its escape character" None
                text.Append(patternText.[i + 1]) |> ignore
                i <- i + 2
            elif c = '%' then
                flush ()
                if pieces.Count = 0 || pieces.[pieces.Count - 1] <> Choice2Of3() then pieces.Add(Choice2Of3())
                i <- i + 1
            elif c = '_' then
                flush ()
                pieces.Add(Choice3Of3())
                i <- i + 1
            else
                text.Append c |> ignore
                i <- i + 1
        flush ()
        let str (s: string) = lit (LiteralValue.String s)
        let test =
            match List.ofSeq pieces with
            | [] -> ScalarExpr.Binary(BinaryOp.Eq, subject.Expr, str "")
            | [ Choice1Of3 t ] -> ScalarExpr.Binary(BinaryOp.Eq, subject.Expr, str t)
            | [ Choice1Of3 t; Choice2Of3() ] -> ScalarExpr.Binary(BinaryOp.StartsWith, subject.Expr, str t)
            | [ Choice2Of3(); Choice1Of3 t ] -> ScalarExpr.Binary(BinaryOp.EndsWith, subject.Expr, str t)
            // The IR's Like is a literal substring test.
            | [ Choice2Of3(); Choice1Of3 t; Choice2Of3() ] -> ScalarExpr.Binary(BinaryOp.Like, subject.Expr, str t)
            | [ Choice2Of3() ] -> ScalarExpr.Unary(UnaryOp.IsNotNull, subject.Expr)
            | pieces ->
                let regex = StringBuilder("^(?s:")
                for piece in pieces do
                    match piece with
                    | Choice1Of3 t -> regex.Append(Text.RegularExpressions.Regex.Escape t) |> ignore
                    | Choice2Of3() -> regex.Append(".*") |> ignore
                    | Choice3Of3() -> regex.Append('.') |> ignore
                ScalarExpr.Binary(BinaryOp.RegexMatch, subject.Expr, str (regex.Append(")$").ToString()))
        value (if negated then ScalarExpr.Unary(UnaryOp.Not, test) else test) LogicalTypes.Boolean

    // ----------------------------------------------------------------------------------------------------------
    // Function calls
    // ----------------------------------------------------------------------------------------------------------

    and private bindCall (binder: SqlBinder) (span: SqlSpan) (call: SqlFunctionCall) : SqlValue =
        let name =
            match functionName call with
            | Some n -> n
            | None -> fail binder span "Qualified function names are not supported" None
        if call.IgnoreNulls && not (navigationNames.Contains name) then
            fail binder span $"IGNORE NULLS is for lag(), lead(), first_value(), last_value() and nth_value(), not {name}()" None
        // FILTER (WHERE condition): the aggregate reads its argument on the rows the condition holds for and a null on
        // the others, which every aggregate skips; count(*) counts the rows it holds for.
        let call =
            match call.Filter with
            | None -> call
            // (A list is of the rows the condition holds for alone: a null in place of the others would be an item. Joined
            // texts are a list's.)
            // (The first or the last value is that of such a row, and may be a null of its own.)
            | Some _ when listNames.Contains name || name = "first" || name = "last" -> call
            | Some condition ->
                if not (aggregateNames.Contains name) then fail binder condition.Span $"FILTER is for aggregates, not {name}()" None
                let kept (x: SqlExpr) = { Kind = SqlExprKind.Case(None, [ condition, x ], None); Span = x.Span }
                match call.Arguments with
                | _ when call.Star && name = "count" ->
                    { call with Star = false; Filter = None; Arguments = [ kept { Kind = SqlExprKind.Literal(SqlLiteral.Integer "1"); Span = condition.Span } ] }
                // (Another aggregate of * is refused as it is without FILTER.)
                | _ when call.Star -> { call with Filter = None }
                | first :: rest ->
                    // (mode() is ordered by its value, which stays the one it reads.)
                    let orderBy = if name = "mode" then call.OrderBy |> List.map (fun o -> { o with Expr = kept o.Expr }) else call.OrderBy
                    { call with Filter = None; Arguments = kept first :: rest; OrderBy = orderBy }
                | [] -> call
        // ORDER BY inside the parentheses is the order an aggregate reads its rows in.
        match call.OrderBy with
        | first :: _ when not (aggregateNames.Contains name) -> fail binder first.Span $"ORDER BY inside the parentheses is for aggregates, not {name}()" None
        | _ -> ()
        match call.Over with
        | Some window ->
            match binder.WindowsRefused with
            | Some where -> fail binder span $"Window functions are not allowed {where}" None
            | None -> bindWindow binder span name call window
        | None when aggregateNames.Contains name ->
            match binder.Aggregates with
            | SqlAggregates.Refused where ->
                // SQL makes an aggregate of only the query around's columns that query's aggregate (`max(t.o)` in a
                // subquery of a query grouping t): not supported.
                let rec names (x: SqlExpr) =
                    match x.Kind with
                    | SqlExprKind.Column name -> [ name ]
                    | _ -> children x |> List.collect names
                match call.Arguments |> List.collect names with
                | _ :: _ as read when read |> List.forall (isOuter binder) ->
                    fail binder span $"{name}() over columns of the query around is that query's aggregate, which is not supported inside a subquery" (Some "Compute the aggregate in the query around and compare with it there.")
                | _ -> fail binder span $"Aggregate functions are not allowed {where}" None
            | SqlAggregates.Grouped grouping ->
                let inner = { binder with Aggregates = SqlAggregates.Refused "inside another aggregate"; WindowsRefused = Some "inside an aggregate" }
                if name = "single" then onlyValue binder inner grouping span call else
                let made = aggregate inner span name call
                if ScalarExprOps.readsElement made.Expr then fail binder span $"Aggregate functions are not allowed for each item of a list: {name}() reads the item" (Some "A list's own functions (list_sum, list_max, ...) read its items.")
                grouping.Aggregate made
        | None when rankNames.Contains name || navigationNames.Contains name || distributionNames.Contains name -> fail binder span $"{name}() needs OVER (...)" (Some $"Write {name}() OVER (ORDER BY ...).")
        | None when name = "if" || name = "iif" ->
            match call.Arguments with
            | [ condition; whenTrue; otherwise ] when not call.Distinct -> bindNode binder { Kind = SqlExprKind.Case(None, [ condition, whenTrue ], Some otherwise); Span = span }
            | args -> fail binder span $"{name}() takes a condition and two values, not {args.Length} argument(s)" (Some $"Write {name}(condition, value, other value).")
        | None -> scalarFunction binder span name call

    /// `single(x)`: the one value of the group that is not NULL, NULL where there is none. More than one fails the query, and says of which group. (No
    /// function of standard SQL's: Calcite has it as SINGLE_VALUE, .NET as Single().)
    and private onlyValue (binder: SqlBinder) (inner: SqlBinder) (grouping: SqlGrouping) (span: SqlSpan) (call: SqlFunctionCall) : SqlValue =
        let argument =
            match call.Arguments with
            | [ a ] when not call.Star -> a
            | args -> fail binder span $"single() takes one argument, not {args.Length}" None
        let held name = grouping.Aggregate(aggregate inner span name call)
        let taken, counted = held "any_value", held "count"
        let isMany = ScalarExpr.Binary(BinaryOp.Gt, counted.Expr, lit (LiteralValue.Int64 1L))
        // (Where a value shown is NULL there is nothing to tell: the group has one value, or none.)
        let tooMany = ScalarExpr.Conditional(isMany, counted.Expr, lit (LiteralValue.Null LogicalTypes.Int64))
        // The keys as texts, but for those that have none (lists, structs).
        let keys =
            grouping.Keys
            |> List.map (fun (_, key) ->
                match SqlTypes.classify key.Type with
                | SqlTypeClass.List _ | SqlTypeClass.Map _ | SqlTypeClass.Struct _ -> lit (LiteralValue.String "...")
                | SqlTypeClass.String -> ScalarExpr.Coalesce [ key.Expr; lit (LiteralValue.String "NULL") ]
                | _ -> ScalarExpr.Coalesce [ ScalarExpr.Cast(key.Expr, LogicalTypes.String, true); lit (LiteralValue.String "NULL") ])
        let written (e: SqlExpr) = binder.Text.Substring(e.Span.Start, e.Span.Length).Replace("{}", "{ }")
        // (A FILTER is written into the argument by now, which then stands where its value does.)
        let rows =
            match argument.Kind with
            | SqlExprKind.Case(None, [ condition, x ], None) when x.Span = argument.Span -> $" for {written condition}"
            | _ -> ""
        let group = if keys.IsEmpty then "" else " in the group (" + String.Join(", ", keys |> List.map (fun _ -> "{}")) + ")"
        let message = $"single({written argument}) finds {{}} values{rows}{group}, where there may be one: any_value() takes any of them"
        value (ScalarExpr.Function(ScalarFunction.RequirePresent message, [ ScalarExpr.Conditional(isMany, lit (LiteralValue.Null taken.Type), taken.Expr); tooMany ] @ keys @ [ ScalarExprOps.unguarded ], taken.Type)) taken.Type

    /// An aggregate over its (input) arguments: its IR expression and SQL type.
    and private aggregate (binder: SqlBinder) (span: SqlSpan) (name: string) (call: SqlFunctionCall) : SqlValue =
        let distinct = call.Distinct
        let single () =
            match call.Arguments with
            | [ a ] -> bind binder a
            | args -> fail binder span $"{name}() takes one argument, not {args.Length}" None
        let agg kind (arg: ScalarExpr) = ScalarExpr.Aggregation(kind, Some arg, distinct)
        let asBigint (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.Int64, false)
        // The order written inside the call: a list and joined texts are in it, a NULL key where the query's ORDER BY has it
        // (first upwards), rows equal in every key in the order of the rows; any_value() takes its value in it. What another
        // aggregate gives does not depend on it.
        let orders = call.OrderBy |> List.map (fun item -> orderOf binder item, item)
        /// The values of the group as a list that is never NULL: of the rows the condition holds for, each value once with
        /// DISTINCT (in the order of its first row, NULL one of them), in the order written (LINQ's shapes of
        /// g.Where(p).Select(v).Distinct().OrderBy(k): each step over the rows the steps before it left, a key written
        /// under the same steps as the value).
        let listOf (v: SqlValue) (kept: ScalarExpr option) : ScalarExpr =
            if kept.IsNone && not distinct && orders.IsEmpty then ScalarExpr.Aggregation(AggKind.List, Some v.Expr, false)
            else
                if distinct then
                    match orders |> List.tryFind (fun ((order, _), _) -> order.Expr <> v.Expr) with
                    | Some(_, item) ->
                        fail binder item.Span $"{name}(DISTINCT ...) is ordered by its argument alone" (Some "Order by the argument itself, or sort the list: list_sort(...).")
                    | None -> ()
                let filtered (x: ScalarExpr) (t: LogicalType) = match kept with Some condition -> ScalarExpr.Function(ScalarFunction.Filter, [ x; condition ], t) | None -> x
                let rows (x: ScalarExpr) (t: LogicalType) =
                    if distinct then
                        let first = ScalarExpr.Function(ScalarFunction.IsFirstDistinct, [ filtered v.Expr v.Type ], LogicalTypes.Boolean)
                        ScalarExpr.Function(ScalarFunction.Filter, [ filtered x t; first ], t)
                    else filtered x t
                let values = rows v.Expr v.Type
                let values = if orders.IsEmpty then values else ScalarExpr.SortBy(values, orders |> List.map (fun ((order, key), _) -> { order with Expr = rows order.Expr key.Type }))
                ScalarExpr.Function(ScalarFunction.Implode, [ values; lit (LiteralValue.Bool true) ], LogicalType.ListOf v.Type)
        let kept () = call.Filter |> Option.map (fun c -> (expectBoolean binder c.Span "A FILTER condition" (bind binder c)).Expr)
        /// Whether the group has no value that is not NULL among the rows a condition holds for.
        let noValues (v: SqlValue) (kept: ScalarExpr option) =
            let counted = match kept with Some condition -> ScalarExpr.Conditional(condition, v.Expr, lit (LiteralValue.Null v.Type)) | None -> v.Expr
            ScalarExpr.Binary(BinaryOp.Eq, asBigint (ScalarExpr.Aggregation(AggKind.Count, Some counted, false)), lit (LiteralValue.Int64 0L))
        match name with
        | "count" when call.Star -> value (asBigint (ScalarExpr.Aggregation(AggKind.Len, None, false))) LogicalTypes.Int64
        | "approx_count_distinct" when call.Star -> fail binder span "approx_count_distinct(*) is not an aggregate; only count(*) is" None
        | "count"
        | "approx_count_distinct" ->
            let v = single ()
            // (The distinct values are counted exactly, which an approximate count may be.)
            if distinct || name = "approx_count_distinct" then
                // The IR's distinct count counts null as a value; SQL's skips it.
                let distinctCount = asBigint (ScalarExpr.Aggregation(AggKind.Count, Some v.Expr, true))
                let anyNull =
                    ScalarExpr.Binary(BinaryOp.Lt, asBigint (ScalarExpr.Aggregation(AggKind.Count, Some v.Expr, false)), asBigint (ScalarExpr.Aggregation(AggKind.Len, None, false)))
                let nullCounted = ScalarExpr.Conditional(anyNull, lit (LiteralValue.Int64 1L), lit (LiteralValue.Int64 0L))
                value (ScalarExpr.Binary(BinaryOp.Subtract, distinctCount, nullCounted)) LogicalTypes.Int64
            else value (asBigint (ScalarExpr.Aggregation(AggKind.Count, Some v.Expr, false))) LogicalTypes.Int64
        | _ when call.Star -> fail binder span $"{name}(*) is not an aggregate; only count(*) is" None
        | "sum" ->
            let v = single ()
            match SqlTypes.classify v.Type with
            // (Their values alone pass a BIGINT.)
            | SqlTypeClass.Integer(64, false) ->
                let t = SqlTypes.decimal (30, 0)
                value (agg AggKind.SumOrNull (ScalarExpr.Cast(v.Expr, t, false))) t
            | SqlTypeClass.Integer _ -> value (agg AggKind.SumOrNull (ScalarExpr.Cast(v.Expr, LogicalTypes.Int64, false))) LogicalTypes.Int64
            | SqlTypeClass.Decimal(p, s) ->
                let t = SqlTypes.decimal (min SqlTypes.maxPrecision (p + 10), s)
                value (agg AggKind.SumOrNull (ScalarExpr.Cast(v.Expr, t, false))) t
            | SqlTypeClass.Floating _ -> value (agg AggKind.SumOrNull (ScalarExpr.Cast(v.Expr, LogicalTypes.Float64, false))) LogicalTypes.Float64
            | SqlTypeClass.Null -> nullOf LogicalTypes.Int64
            | _ -> fail binder span $"sum() needs numbers, not {SqlTypes.display v.Type}" None
        | "avg" ->
            let v = single ()
            match SqlTypes.classify v.Type with
            | SqlTypeClass.Decimal(p, s) ->
                decimalMean (p, s) (agg AggKind.SumOrNull (ScalarExpr.Cast(v.Expr, SqlTypes.decimal (min SqlTypes.maxPrecision (p + 10), s), false))) (ScalarExpr.Aggregation(AggKind.Count, Some v.Expr, distinct))
            | SqlTypeClass.Integer _
            | SqlTypeClass.Floating _ -> value (agg AggKind.Mean (ScalarExpr.Cast(v.Expr, LogicalTypes.Float64, false))) LogicalTypes.Float64
            | SqlTypeClass.Null -> nullOf LogicalTypes.Float64
            | _ -> fail binder span $"avg() needs numbers, not {SqlTypes.display v.Type}" None
        | "min"
        | "max" ->
            let v = single ()
            match SqlTypes.classify v.Type with
            | SqlTypeClass.Map _
            | SqlTypeClass.List _
            | SqlTypeClass.Struct _
            | SqlTypeClass.Other -> fail binder span $"{name}() cannot order values of type {SqlTypes.display v.Type}" None
            | _ -> value (agg (if name = "min" then AggKind.MinNanLargest else AggKind.MaxNanLargest) v.Expr) v.Type
        | "median" ->
            // The middle value, or the mean of the two in the middle: a DOUBLE.
            let v = single ()
            expectNumeric binder span "median()" v
            value (agg AggKind.Median (ScalarExpr.Cast(v.Expr, LogicalTypes.Float64, false))) LogicalTypes.Float64
        | "quantile_cont"
        | "quantile_disc" ->
            // The value at a fraction of the way through the ordered values: between two of them, a DOUBLE (cont), or
            // the first whose share of the values reaches the fraction, a value of the argument's type (disc).
            let v, fraction =
                match call.Arguments with
                | [ a; f ] ->
                    let fraction =
                        match (bind binder f).Expr with
                        | ScalarExpr.Literal(LiteralValue.Float64 x) -> x
                        | ScalarExpr.Literal(LiteralValue.Int32 n) -> float n
                        | ScalarExpr.Literal(LiteralValue.Decimal d)
                        | ScalarExpr.Cast(ScalarExpr.Literal(LiteralValue.Decimal d), _, _) -> float d
                        | _ -> fail binder f.Span $"The fraction of {name}() must be a number written as a literal" None
                    if not (fraction >= 0.0 && fraction <= 1.0) then fail binder f.Span $"The fraction of {name}() is between 0 and 1" None
                    bind binder a, fraction
                | args -> fail binder span $"{name}() takes a value and a fraction, not {args.Length} argument(s)" None
            expectNumeric binder span $"{name}()" v
            if name = "quantile_cont" then
                value (agg (AggKind.Quantile(fraction, QuantileMethod.Linear)) (ScalarExpr.Cast(v.Expr, LogicalTypes.Float64, false))) LogicalTypes.Float64
            else value (ScalarExpr.Cast(agg (AggKind.Quantile(fraction, QuantileMethod.Equiprobable)) v.Expr, v.Type, false)) v.Type
        | "bool_and"
        | "bool_or"
        | "every" ->
            // Whether every value is true (bool_and, ISO's every) or one is (bool_or): nulls are skipped, no value is null.
            let v = expectBoolean binder span $"The argument of {name}()" (single ())
            value (agg (if name = "bool_or" then AggKind.MaxNanLargest else AggKind.MinNanLargest) v.Expr) LogicalTypes.Boolean
        | "bit_and"
        | "bit_or"
        | "bit_xor" ->
            let v = single ()
            match SqlTypes.classify v.Type with
            | SqlTypeClass.Null -> nullOf LogicalTypes.Null
            // (A value that comes again changes no bit that all or any have.)
            | SqlTypeClass.Integer _ when name = "bit_xor" -> value (agg AggKind.BitXor v.Expr) v.Type
            | SqlTypeClass.Integer _ -> value (ScalarExpr.Aggregation((if name = "bit_and" then AggKind.BitAnd else AggKind.BitOr), Some v.Expr, false)) v.Type
            | _ -> notOfBits binder call.Arguments.Head.Span $"{name}()" v
        | "string_agg"
        | "listagg"
        | "group_concat" ->
            // The group's texts that are not NULL, in the order of the rows or in the one written, with the separator (a
            // comma when not given) between them; none: NULL. With DISTINCT each text once; with FILTER those of the rows
            // its condition holds for.
            let v, separator =
                match call.Arguments with
                | [ a ] -> bind binder a, ","
                | [ a; s ] ->
                    match (bind binder s).Expr with
                    | ScalarExpr.Literal(LiteralValue.String separator) -> bind binder a, separator
                    | _ -> fail binder s.Span $"The separator of {name}() must be text written as a literal" None
                | args -> fail binder span $"{name}() takes a text and a separator, not {args.Length} argument(s)" None
            match SqlTypes.classify v.Type with
            | SqlTypeClass.String ->
                let kept = kept ()
                let joined = ScalarExpr.Function(ScalarFunction.ListJoin true, [ listOf v kept; lit (LiteralValue.String separator) ], LogicalTypes.String)
                value (ScalarExpr.Conditional(noValues v kept, lit (LiteralValue.Null LogicalTypes.String), joined)) LogicalTypes.String
            | SqlTypeClass.Null -> nullOf LogicalTypes.String
            | _ -> fail binder call.Arguments.Head.Span $"{name}() joins texts, not values of type {SqlTypes.display v.Type}" (Some "Convert them with CAST(... AS VARCHAR).")
        | "array_agg"
        | "list" ->
            // The group's values as a list, nulls too, in the order of the rows or in the one written; over no rows NULL (the
            // IR's list has no item). With FILTER the rows its condition holds for are the group's; with DISTINCT each
            // value is there once, NULL too.
            let v = single ()
            let kept = kept ()
            match SqlTypes.classify v.Type with
            | SqlTypeClass.Null -> fail binder span $"{name}() of NULL has no item type" (Some "Give it one: CAST(NULL AS INTEGER).")
            | _ ->
                let t = LogicalType.ListOf v.Type
                let zero = lit (LiteralValue.Int64 0L)
                let noRows =
                    match kept with
                    | None -> ScalarExpr.Binary(BinaryOp.Eq, asBigint (ScalarExpr.Aggregation(AggKind.Len, None, false)), zero)
                    | Some condition ->
                        let counted = ScalarExpr.Conditional(condition, lit (LiteralValue.Int32 1), lit (LiteralValue.Null LogicalTypes.Int32))
                        ScalarExpr.Binary(BinaryOp.Eq, asBigint (ScalarExpr.Aggregation(AggKind.Count, Some counted, false)), zero)
                value (ScalarExpr.Conditional(noRows, lit (LiteralValue.Null t), listOf v kept)) t
        | "mode" ->
            // The value that comes most often, NULLs passed over: of several that come as often the least, or the first in the order of the values
            // where one is written (`ORDER BY x DESC`: the greatest).
            let v = single ()
            let greatest =
                match orders with
                | [] -> false
                | [ (order, _), _ ] when order.Expr = v.Expr -> order.Descending
                | (_, item) :: _ -> fail binder item.Span "mode() is ordered by its own values alone: of several that come as often it is the first in that order" (Some "Write mode(x), mode(x ORDER BY x DESC) or mode() WITHIN GROUP (ORDER BY x).")
            if SqlTypes.isNull v.Type then nullOf LogicalTypes.Null
            // (Each value once: the least or the greatest of them, of values of any type.)
            elif distinct then value (ScalarExpr.Function(ScalarFunction.ListMode greatest, [ agg AggKind.List v.Expr ], v.Type)) v.Type
            else value (agg (AggKind.Mode greatest) v.Expr) v.Type
        | "any_value" ->
            // A value of the group that is not null: its first, in the order written inside the call where there is one.
            let v = single ()
            if orders.IsEmpty then value (ScalarExpr.Aggregation(AggKind.FirstNonNull, Some v.Expr, false)) v.Type // (of the values each once the first is the same)
            else
                if distinct then fail binder span "any_value(DISTINCT ...) with ORDER BY is not supported" (Some "Leave DISTINCT out: one value is taken.")
                value (ScalarExpr.Aggregation(AggKind.FirstNonNull, Some(ScalarExpr.SortBy(v.Expr, orders |> List.map (fun ((order, _), _) -> order))), false)) v.Type
        | "first"
        | "last" ->
            // The value of the group's first or last row, NULL or not: in the order of the rows, or in the one written inside the call; with FILTER of
            // the rows its condition holds for.
            if distinct then fail binder span $"{name}(DISTINCT ...) is not supported" (Some "Leave DISTINCT out: one value is taken.")
            let v = single ()
            let kept = kept ()
            let ofRows (e: ScalarExpr) (t: LogicalType) = match kept with Some condition -> ScalarExpr.Function(ScalarFunction.Filter, [ e; condition ], t) | None -> e
            let values = ofRows v.Expr v.Type
            let values = if orders.IsEmpty then values else ScalarExpr.SortBy(values, orders |> List.map (fun ((order, key), _) -> { order with Expr = ofRows order.Expr key.Type }))
            value (ScalarExpr.Aggregation((if name = "first" then AggKind.First else AggKind.Last), Some values, false)) v.Type
        | "corr"
        | "covar_pop"
        | "covar_samp"
        | "regr_count"
        | "regr_slope"
        | "regr_intercept"
        | "regr_r2"
        | "regr_avgx"
        | "regr_avgy"
        | "regr_sxx"
        | "regr_syy"
        | "regr_sxy" ->
            // Of pairs of numbers, y first: a row without either is passed over.
            if distinct then fail binder span $"{name}(DISTINCT ...) is not supported" (Some "Take each pair once in a subquery: SELECT DISTINCT y, x FROM ...")
            match call.Arguments with
            | [ y; x ] ->
                let number (a: SqlExpr) =
                    let v = bind binder a
                    expectNumeric binder a.Span $"{name}()" v
                    v
                let y, x = number y, number x
                if name = "regr_count" then
                    let has (v: SqlValue) = ScalarExpr.Unary(UnaryOp.IsNotNull, v.Expr)
                    let counted = ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.And, has y, has x), lit (LiteralValue.Int32 1), lit (LiteralValue.Null LogicalTypes.Int32))
                    value (asBigint (ScalarExpr.Aggregation(AggKind.Count, Some counted, false))) LogicalTypes.Int64
                else
                    let measure =
                        match name with
                        | "corr" -> PairMeasure.Correlation
                        | "covar_pop" -> PairMeasure.Covariance
                        | "covar_samp" -> PairMeasure.SampleCovariance
                        | "regr_slope" -> PairMeasure.Slope
                        | "regr_intercept" -> PairMeasure.Intercept
                        | "regr_r2" -> PairMeasure.Determination
                        | "regr_avgx" -> PairMeasure.MeanX
                        | "regr_avgy" -> PairMeasure.MeanY
                        | "regr_sxx" -> PairMeasure.SquaresX
                        | "regr_syy" -> PairMeasure.SquaresY
                        | _ -> PairMeasure.Products
                    let part (field: string) (v: SqlValue) = ScalarExpr.Alias(ScalarExpr.Cast(v.Expr, LogicalTypes.Float64, false), field)
                    let pair = ScalarExpr.Function(ScalarFunction.AsStruct, [ part "y" y; part "x" x ], LogicalType.Unknown)
                    value (ScalarExpr.Aggregation(AggKind.Regression measure, Some pair, false)) LogicalTypes.Float64
            | args -> fail binder span $"{name}() takes two arguments (y and x), not {args.Length}" None
        | "arg_min"
        | "min_by"
        | "arg_max"
        | "max_by" ->
            // The value of the row whose key is the least (the greatest), of the first such row: rows without a key or
            // without a value are passed over (DuckDB's rule); none left: NULL. A NaN key is the greatest.
            if distinct then fail binder span $"{name}(DISTINCT ...) is not supported" None
            match call.Arguments with
            | [ x; k ] ->
                let v = bind binder x
                let key = bind binder k
                let has = ScalarExpr.Unary(UnaryOp.IsNotNull, key.Expr)
                let kept (e: ScalarExpr) (t: LogicalType) = ScalarExpr.Function(ScalarFunction.Filter, [ e; has ], t)
                let ordered = ScalarExpr.SortBy(kept v.Expr v.Type, [ { Expr = kept key.Expr key.Type; Descending = (name = "arg_max" || name = "max_by"); NullsLast = false } ])
                value (ScalarExpr.Aggregation(AggKind.FirstNonNull, Some ordered, false)) v.Type
            | args -> fail binder span $"{name}() takes two arguments (a value and the key to choose its row by), not {args.Length}" None
        | "count_if" ->
            if distinct then fail binder span "count_if(DISTINCT ...) is not supported" (Some "Write bool_or(...) to know whether a condition holds on some row.")
            let v = expectBoolean binder span "The argument of count_if()" (single ())
            let counted = ScalarExpr.Conditional(v.Expr, lit (LiteralValue.Int32 1), lit (LiteralValue.Null LogicalTypes.Int32))
            value (asBigint (ScalarExpr.Aggregation(AggKind.Count, Some counted, false))) LogicalTypes.Int64
        | _ ->
            // Standard deviation and variance, over the values as doubles.
            let v = single ()
            expectNumeric binder span $"{name}()" v
            let kind =
                match name with
                | "stddev"
                | "stddev_samp" -> AggKind.Std 1uy
                | "stddev_pop" -> AggKind.Std 0uy
                | "variance"
                | "var_samp" -> AggKind.Var 1uy
                | _ -> AggKind.Var 0uy
            value (agg kind (ScalarExpr.Cast(v.Expr, LogicalTypes.Float64, false))) LogicalTypes.Float64

    and private orderOf (binder: SqlBinder) (item: SqlOrderItem) : SortOrder * SqlValue =
        let v = bind binder item.Expr
        let descending = item.Direction = SqlSortDirection.Descending
        // NULL is the smallest value (Q3, as LINQ): first ascending, last descending, unless written.
        let nullsLast =
            match item.Nulls with
            | SqlNullOrder.First -> false
            | SqlNullOrder.Last -> true
            | SqlNullOrder.Default -> descending
        { Expr = v.Expr; Descending = descending; NullsLast = nullsLast }, v

    /// A window's frame, a RANGE offset in the units of its one order key. No frame: the whole partition without ORDER BY,
    /// else RANGE up to the current row.
    and private frameOf (binder: SqlBinder) (window: SqlWindow) (orders: (SortOrder * SqlValue) list) : WindowFrame =
        match window.Frame with
        | None -> if orders.IsEmpty then WindowFrame.Partition else WindowFrame.Between(FrameUnit.Range, None, Some 0L)
        | Some frame ->
            let offset (e: SqlExpr) : int64 =
                let whole (text: string) =
                    match Int64.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture) with
                    | true, n when n <= (1L <<< 40) -> n
                    | _ -> fail binder e.Span $"A frame offset must be a whole number up to {1L <<< 40}" None
                match frame.Unit, e.Kind with
                | (SqlFrameUnit.Rows | SqlFrameUnit.Groups), SqlExprKind.Literal(SqlLiteral.Integer text) -> whole text
                | SqlFrameUnit.Rows, _ -> fail binder e.Span "A ROWS offset must be a whole number written as a literal" None
                | SqlFrameUnit.Groups, _ -> fail binder e.Span "A GROUPS offset must be a whole number written as a literal" None
                | SqlFrameUnit.Range, _ ->
                    let key =
                        match orders with
                        | [ (_, key) ] -> key
                        | _ -> fail binder frame.Span "A RANGE frame with an offset needs exactly one ORDER BY key" None
                    match SqlTypes.classify key.Type, e.Kind with
                    | SqlTypeClass.Integer _, SqlExprKind.Literal(SqlLiteral.Integer text) -> whole text
                    | SqlTypeClass.Decimal(_, scale), SqlExprKind.Literal((SqlLiteral.Integer text | SqlLiteral.Decimal text)) ->
                        let units = Decimal.Parse(text, CultureInfo.InvariantCulture) * pown 10m scale
                        if units <> Decimal.Truncate units then fail binder e.Span $"The offset {text} has more decimals than the ORDER BY key's {scale}" None
                        whole (string (Decimal.Truncate units))
                    | (SqlTypeClass.Date | SqlTypeClass.Timestamp | SqlTypeClass.Instant) as kind, SqlExprKind.Literal(SqlLiteral.Interval(text, unit)) ->
                        // The interval in the units the key counts in: whole ones, and none below 0.
                        let shown = if unit = "" then text else $"{text} {unit.ToLowerInvariant()}"
                        let perUnit =
                            match kind, key.Type with
                            | SqlTypeClass.Date, t when t = LogicalTypes.Date -> TimeSpan.TicksPerDay
                            | _, LogicalType.Arrow(:? Apache.Arrow.Types.TimestampType as t) ->
                                match t.Unit with
                                | Apache.Arrow.Types.TimeUnit.Second -> TimeSpan.TicksPerSecond
                                | Apache.Arrow.Types.TimeUnit.Millisecond -> TimeSpan.TicksPerMillisecond
                                | Apache.Arrow.Types.TimeUnit.Microsecond -> TimeSpan.TicksPerMicrosecond
                                | _ -> 0L
                            // A date of milliseconds.
                            | _ -> TimeSpan.TicksPerMillisecond
                        match (intervalOf binder e.Span text unit).Expr with
                        | ScalarExpr.Literal(LiteralValue.TimeSpan by) when by < TimeSpan.Zero -> fail binder e.Span $"The offset of a frame cannot be negative: {shown}" None
                        | ScalarExpr.Literal(LiteralValue.TimeSpan by) when perUnit = 0L && by.Ticks <= Int64.MaxValue / 100L -> by.Ticks * 100L
                        | ScalarExpr.Literal(LiteralValue.TimeSpan by) when perUnit > 0L && by.Ticks % perUnit = 0L -> by.Ticks / perUnit
                        | _ -> fail binder e.Span $"A RANGE offset of {shown} over a {SqlTypes.display key.Type} is not supported" (Some "Days (and for timestamps hours, minutes, seconds) are.")
                    | (SqlTypeClass.Date | SqlTypeClass.Timestamp | SqlTypeClass.Instant), _ ->
                        fail binder e.Span "A RANGE offset over a date or a timestamp is an interval: INTERVAL '7' DAY" None
                    | (SqlTypeClass.Integer _ | SqlTypeClass.Decimal _), _ -> fail binder e.Span "A RANGE offset must be a number written as a literal" None
                    | _ -> fail binder frame.Span $"A RANGE frame with an offset needs a number, a date or a timestamp to order by, not {SqlTypes.display key.Type}" None
            let bound (b: SqlFrameBound) (isStart: bool) =
                match b with
                | SqlFrameBound.UnboundedPreceding when isStart -> None
                | SqlFrameBound.UnboundedFollowing when not isStart -> None
                | SqlFrameBound.UnboundedPreceding
                | SqlFrameBound.UnboundedFollowing -> fail binder frame.Span "A frame starts at UNBOUNDED PRECEDING and ends at UNBOUNDED FOLLOWING, not the other way" None
                | SqlFrameBound.CurrentRow -> Some 0L
                | SqlFrameBound.Preceding e -> Some(-(offset e))
                | SqlFrameBound.Following e -> Some(offset e)
            let start = bound frame.Start true
            let finish = frame.End |> Option.map (fun e -> bound e false) |> Option.defaultValue (Some 0L)
            match start, finish with
            | Some s, Some f when s > f -> fail binder frame.Span "This frame starts after it ends, so it never holds a row" None
            | _ -> ()
            if frame.Unit = SqlFrameUnit.Range && orders.IsEmpty && (start, finish) <> (None, None) then
                fail binder frame.Span "A RANGE frame needs ORDER BY in its window" None
            if frame.Unit = SqlFrameUnit.Rows && orders.IsEmpty && (start, finish) <> (None, None) then
                fail binder frame.Span "A ROWS frame needs ORDER BY in its window" None
            let whole =
                match start, finish with
                | None, None -> WindowFrame.Partition
                | _ ->
                    let unit =
                        match frame.Unit with
                        | SqlFrameUnit.Rows -> FrameUnit.Rows
                        | SqlFrameUnit.Groups -> FrameUnit.Groups
                        | SqlFrameUnit.Range -> FrameUnit.Range
                    WindowFrame.Between(unit, start, finish)
            match frame.Exclude with
            | Some excluded -> WindowFrame.Excluding(whole, excluded)
            | None -> whole

    and private bindWindow (binder: SqlBinder) (span: SqlSpan) (name: string) (call: SqlFunctionCall) (window: SqlWindow) : SqlValue =
        // (A query's WINDOW clause is written into the windows naming it before they are bound.)
        match window.Base with
        | Some named -> fail binder named.Span $"No window named {named.Text} in this query" (Some "Name it in the query's WINDOW clause: WINDOW w AS (...).")
        | None -> ()
        let inWindow = { binder with WindowsRefused = Some "inside a window function" }
        let partition = window.PartitionBy |> List.map (fun p -> (bind inWindow p).Expr)
        let orders = window.OrderBy |> List.map (orderOf inWindow)
        let sorts = orders |> List.map fst
        let windowed (order: SortOrder list) (frame: WindowFrame) (e: ScalarExpr) =
            let window = ScalarExpr.Window(e, partition, order, frame)
            match binder.WindowRefusal window with
            | Some(reason, suggestion) -> fail binder span (name + reason) suggestion
            | None -> window
        let scan = binder.Catalog.FindFunction name |> Option.filter _.Scans
        if scan.IsSome then
            if orders.IsEmpty then fail binder span $"{name}() needs ORDER BY in its window" None
            match window.Frame with
            | Some frame -> fail binder frame.Span $"{name}() goes through the whole partition, from its first row to its last: its window has no frame" None
            | None -> ()
            if call.IgnoreNulls then fail binder span $"{name}() is given nulls as its parameters have it" (Some "Leave out IGNORE NULLS.")
            let called = catalogFunction inWindow span name scan.Value call.Arguments
            let rec placed (e: ScalarExpr) =
                match e with
                | ScalarExpr.Udf(_, _, _, UdfInvoker.Scan _) -> windowed sorts WindowFrame.Partition e
                // (What is made of its value: a UUID, an enum's name.)
                | ScalarExpr.Function(fn, list :: bodies, t) when ScalarExprOps.hasElementLambda fn -> ScalarExpr.Function(fn, placed list :: bodies, t)
                | _ -> ScalarExprOps.mapChildren placed e
            value (placed called.Expr) called.Type
        elif rankNames.Contains name then
            if not call.Arguments.IsEmpty then fail binder span $"{name}() takes no arguments" None
            if orders.IsEmpty then fail binder span $"{name}() needs ORDER BY in its window" None
            let method =
                match name with
                | "rank" -> RankMethod.Min
                | "dense_rank" -> RankMethod.Dense
                | _ -> RankMethod.Ordinal
            let rank = ScalarExpr.Function(ScalarFunction.Rank(method, None), [], LogicalType.Unknown)
            value (ScalarExpr.Cast(windowed sorts WindowFrame.Partition rank, LogicalTypes.Int64, false)) LogicalTypes.Int64
        elif distributionNames.Contains name then
            if orders.IsEmpty then fail binder span $"{name}() needs ORDER BY in its window" None
            let i64 (n: int64) = lit (LiteralValue.Int64 n)
            let wide (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.Int64, false)
            let ranked (method: RankMethod) = wide (windowed sorts WindowFrame.Partition (ScalarExpr.Function(ScalarFunction.Rank(method, None), [], LogicalType.Unknown)))
            let rows = windowed [] WindowFrame.Partition (wide (ScalarExpr.Aggregation(AggKind.Len, None, false)))
            let bin (op: BinaryOp) (a: ScalarExpr) (b: ScalarExpr) = ScalarExpr.Binary(op, a, b)
            let asDouble (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.Float64, false)
            match name with
            | "ntile" ->
                // The partition's rows in n buckets as even as they go, the larger ones first: with r rows over, the
                // first r buckets hold one row more.
                let n =
                    match call.Arguments |> List.map (bind inWindow) with
                    | [ { Expr = ScalarExpr.Literal(LiteralValue.Int32 n) } ] when n > 0 -> i64 (int64 n)
                    | _ -> fail binder span "ntile() takes the number of buckets, a whole number above 0 written as a literal" None
                let position = bin BinaryOp.Subtract (ranked RankMethod.Ordinal) (i64 1L)
                let small = bin BinaryOp.TruncatedDivide rows n
                let larger = bin BinaryOp.Modulo rows n
                let inLarger = bin BinaryOp.Multiply larger (bin BinaryOp.Add small (i64 1L))
                // (More buckets than rows: every row is in a larger bucket, and the size divided by is not 0.)
                let divisor = ScalarExpr.Conditional(bin BinaryOp.Eq small (i64 0L), i64 1L, small)
                let bucket =
                    ScalarExpr.Conditional(bin BinaryOp.Lt position inLarger,
                        bin BinaryOp.TruncatedDivide position (bin BinaryOp.Add small (i64 1L)),
                        bin BinaryOp.Add larger (bin BinaryOp.TruncatedDivide (bin BinaryOp.Subtract position inLarger) divisor))
                value (bin BinaryOp.Add bucket (i64 1L)) LogicalTypes.Int64
            | _ ->
                if not call.Arguments.IsEmpty then fail binder span $"{name}() takes no arguments" None
                if name = "percent_rank" then
                    // The share of the partition's other rows before the row: (rank - 1) / (rows - 1), 0 in a partition of one.
                    let before = asDouble (bin BinaryOp.Subtract (ranked RankMethod.Min) (i64 1L))
                    let others = asDouble (bin BinaryOp.Subtract rows (i64 1L))
                    value (ScalarExpr.Conditional(bin BinaryOp.Eq rows (i64 1L), lit (LiteralValue.Float64 0.0), bin BinaryOp.Divide before others)) LogicalTypes.Float64
                else
                    // The share of the partition's rows up to the row and its peers.
                    value (bin BinaryOp.Divide (asDouble (ranked RankMethod.Max)) (asDouble rows)) LogicalTypes.Float64
        elif name = "lag" || name = "lead" then
            if orders.IsEmpty then fail binder span $"{name}() needs ORDER BY in its window" None
            let args = call.Arguments |> List.map (bind inWindow)
            if args.IsEmpty || args.Length > 3 then fail binder span $"{name}() takes 1 to 3 arguments, not {args.Length}" None
            let n =
                if args.Length < 2 then 1L
                else
                    match args.[1].Expr with
                    | ScalarExpr.Literal(LiteralValue.Int32 n) when n >= 0 -> int64 n
                    | _ -> fail binder call.Arguments.[1].Span $"The offset of {name}() must be a whole number (0 or more) written as a literal" None
            let x, fallback, t =
                if args.Length < 3 then args.[0], None, args.[0].Type
                else
                    let a, b, t = unify binder span "combine" args.[0] args.[2]
                    a, Some b, t
            let moved (shift: ScalarFunction) (e: ScalarExpr) =
                ScalarExpr.Function(shift, [ e; lit (LiteralValue.Int64(if name = "lag" then n else -n)) ], LogicalType.Unknown)
            let result =
                match fallback with
                | _ when n = 0L -> x.Expr
                // The n-th value before or after the row that is not null; null without one, where the default goes.
                | _ when call.IgnoreNulls ->
                    let found = windowed sorts WindowFrame.Partition (moved ScalarFunction.ShiftNonNull x.Expr)
                    match fallback with
                    | Some d -> ScalarExpr.Coalesce [ found; d.Expr ]
                    | None -> found
                | None -> windowed sorts WindowFrame.Partition (moved ScalarFunction.Shift x.Expr)
                // The default only where the row is outside the partition (not where its value is null): a test that is
                // never null, moved alike, is null there.
                | Some d ->
                    let outside = ScalarExpr.Unary(UnaryOp.IsNull, moved ScalarFunction.Shift (ScalarExpr.Unary(UnaryOp.IsNull, x.Expr)))
                    windowed sorts WindowFrame.Partition (ScalarExpr.Conditional(outside, d.Expr, moved ScalarFunction.Shift x.Expr))
            value result t
        elif name = "first_value" || name = "last_value" then
            let x =
                match call.Arguments with
                | [ a ] -> bind inWindow a
                | args -> fail binder span $"{name}() takes one argument, not {args.Length}" None
            let kind =
                match name, call.IgnoreNulls with
                | "first_value", false -> AggKind.First
                | "first_value", true -> AggKind.FirstNonNull
                | _, false -> AggKind.Last
                | _, true -> AggKind.LastNonNull
            value (windowed sorts (frameOf binder window orders) (ScalarExpr.Aggregation(kind, Some x.Expr, false))) x.Type
        elif name = "nth_value" then
            let x, n =
                match call.Arguments with
                | [ a; n ] ->
                    match (bind inWindow n).Expr with
                    | ScalarExpr.Literal(LiteralValue.Int32 count) when count > 0 -> bind inWindow a, int64 count
                    | _ -> fail binder n.Span "nth_value() takes the number of the row in its frame, a whole number above 0 written as a literal" None
                | args -> fail binder span $"nth_value() takes two arguments (a value and the number of the row), not {args.Length}" None
            let missing = lit (LiteralValue.Null x.Type)
            let frame = frameOf binder window orders
            if n > 1L && frame.IsExcluding then
                fail binder span "nth_value() over a frame with EXCLUDE is not supported" (Some "first_value() and last_value() are.")
            // The rows of a frame lie together: its n-th is the one n - 1 behind its first, if it has as many (with IGNORE NULLS, of the rows with a
            // value). The value behind each row is a window of its own, which the query works out beneath this one.
            let behind (shift: ScalarFunction) = windowed sorts WindowFrame.Partition (ScalarExpr.Function(shift, [ x.Expr; lit (LiteralValue.Int64(1L - n)) ], LogicalType.Unknown))
            let nth =
                match n, call.IgnoreNulls with
                | 1L, _ -> x.Expr
                | _, false -> behind ScalarFunction.Shift
                | _, true -> ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, x.Expr), missing, behind ScalarFunction.ShiftNonNull)
            let first = windowed sorts frame (ScalarExpr.Aggregation((if call.IgnoreNulls then AggKind.FirstNonNull else AggKind.First), Some nth, false))
            if n = 1L || frame = WindowFrame.Partition then value first x.Type
            else
                let rows = if call.IgnoreNulls then ScalarExpr.Aggregation(AggKind.Count, Some x.Expr, false) else ScalarExpr.Aggregation(AggKind.Len, None, false)
                let count = windowed sorts frame (ScalarExpr.Cast(rows, LogicalTypes.Int64, false))
                value (ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.GtEq, count, lit (LiteralValue.Int64 n)), first, missing)) x.Type
        elif name = "single" then fail binder span "single() over a window is not supported" (Some "Group the rows in a query of its own: SELECT k, single(x) AS x FROM t GROUP BY k, and join it.")
        elif aggregateNames.Contains name then
            // An aggregate with OVER computes over its window; its arguments bind where the window is, so over groups
            // in an aggregating query (`avg(sum(x)) OVER ()` averages the groups' sums).
            let frame = frameOf binder window orders
            let whole = (frame = WindowFrame.Partition)
            // A list, joined texts and the value of the row of a key are made of the partition's rows as of a group's.
            let ofRows = listNames.Contains name || name = "mode" || name = "arg_min" || name = "arg_max" || name = "min_by" || name = "max_by"
            let inside = Some $"Write the order inside the call, over the whole partition: {name}(... ORDER BY ...) OVER (PARTITION BY ...)."
            if ofRows && not whole then fail binder span $"{name}() over the rows up to each row, or over a frame, is not supported" (if listNames.Contains name then inside else Some "Leave ORDER BY out of OVER: the value is that of the whole partition.")
            match call.OrderBy with
            | first :: _ when not whole -> fail binder first.Span $"ORDER BY inside {name}() is not supported beside an order of its window" inside
            | _ -> ()
            let ofARow = (name = "first" || name = "last")
            match call.Filter with
            | Some condition when ofARow && not whole -> fail binder condition.Span $"FILTER of {name}() over the rows up to each row, or over a frame, is not supported" (Some $"Use {name}_value(...) IGNORE NULLS over CASE WHEN ... THEN ... END, which passes over the values that are NULL too.")
            | _ -> ()
            // Over the whole partition the window's order is that of the rows the call reads, behind its own.
            let call = if whole && (listNames.Contains name || ofARow) then { call with OrderBy = call.OrderBy @ window.OrderBy } else call
            let over = aggregate inWindow span name call
            // Over the whole partition an aggregate reads no order.
            value (windowed (if frame = WindowFrame.Partition then [] else sorts) frame over.Expr) over.Type
        else fail binder span $"{name}() is not a window function" None

    /// The value of a key in a map (null where the map lacks it): `m[k]`, `element_at(m, k)`.
    and private mapLookup (binder: SqlBinder) (span: SqlSpan) (m: SqlValue) (keySpan: SqlSpan) (key: SqlValue) : SqlValue =
        match SqlTypes.classify m.Type with
        | SqlTypeClass.Map(keyType, valueType) -> value (SqlMaps.get m.Expr (mapKey binder keySpan keyType key).Expr valueType) valueType
        // A list's item by its number, from 1: a number that names no item (0, one below it, one past the list) gives NULL.
        | SqlTypeClass.List itemType ->
            let place = whole binder keySpan "A list's subscript" key
            value (ScalarExpr.Function(ScalarFunction.ListGet, [ m.Expr; less place 1L ], itemType)) itemType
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

    and private noFieldInCommon (binder: SqlBinder) (span: SqlSpan) (from: string list) (target: string list) : unit =
        let shown (names: string list) = String.Join(", ", names)
        fail binder span $"A cast pairs the fields of two structs by name, and these have none in common: {shown from} and {shown target}" None

    /// `format('{:>8,.2f} ...', x, ...)`, `printf('%8.2f ...', x, ...)`: the format's own text and the values written as it asks for; NULL where one of them is.
    and private formatted (binder: SqlBinder) (span: SqlSpan) (name: string) (spans: SqlSpan list) (format: string) (args: SqlValue list) : SqlValue =
        let refuse (message: string) (hint: string option) = fail binder spans.Head $"The format of {name}(): {message}" hint
        let isPrintf = name = "printf"
        let pieces = try (if isPrintf then SqlTextFormats.printf else SqlTextFormats.format) format with SqlTextFormatError(message, hint) -> refuse message hint
        let used = pieces |> List.choose (function SqlTextPiece.Value(i, _, _, _) -> Some i | _ -> None) |> Set.ofList
        args |> List.iteri (fun i _ ->
            if not (used.Contains i) then
                let count = if used.IsEmpty then "no value" elif used.Count = 1 then "1 value" else $"{used.Count} values"
                fail binder spans.[i + 1] $"The format of {name}() asks for {count}, and this one is none of them" None)
        let written (index: int) (spec: SqlTextSpec) (written: string) (at: int) : ScalarExpr =
            if index >= args.Length then refuse $"'{written}' at character {at} is value {index + 1} behind the format, and there are {args.Length}" None
            let v = args.[index]
            let shown = SqlTypes.display v.Type
            let refused (why: string) (hint: string) = refuse $"'{written}' at character {at} {why}" (Some hint)
            let isInteger, isNumber = SqlTypes.isInteger v.Type, SqlTypes.isNumeric v.Type
            /// The value by a notation for numbers, or as a text (`None`).
            let by (notation: ValueNotation option) (e: ScalarExpr) =
                let isText = notation.IsNone
                if isText && (spec.Sign.IsSome || spec.Separator.IsSome || spec.Zeros || spec.Align = Some '=') then
                    refused $"asks for a sign, groups of digits or zeros, and writes a text (its value is of type {shown})" "Those are for numbers."
                let f =
                    { Notation = notation |> Option.defaultValue ValueNotation.Plain
                      Upper = Char.IsAsciiLetterUpper spec.Letter
                      Precision = (match notation with Some(ValueNotation.Fixed | ValueNotation.Scientific | ValueNotation.General) -> Some(spec.Precision |> Option.defaultValue 6) | _ -> spec.Precision)
                      Plus = (match spec.Sign with Some '+' -> "+" | Some ' ' -> " " | _ -> "")
                      Separator = (match spec.Separator with Some c -> string c | None -> "")
                      Width = spec.Width
                      Alignment =
                        (match spec.Align with
                         | _ when spec.Zeros -> ValueAlignment.Inside
                         | Some '<' -> ValueAlignment.Start
                         | Some '>' -> ValueAlignment.End
                         | Some '^' -> ValueAlignment.Center
                         | Some _ -> ValueAlignment.Inside
                         | None -> if isText then ValueAlignment.Start else ValueAlignment.End)
                      Fill = if spec.Zeros then "0" else spec.Fill }
                let isBare = f.Notation = ValueNotation.Plain && f.Width = 0 && f.Precision.IsNone && f.Plus = "" && f.Separator = ""
                if isBare then ScalarExpr.Cast(e, LogicalTypes.String, isText)
                else ScalarExpr.Function(ScalarFunction.FormattedText f, [ e ], LogicalTypes.String)
            let asText () =
                match SqlTypes.classify v.Type with
                | SqlTypeClass.String -> v.Expr
                | _ -> (castTo binder spans.[index + 1] spans.[index + 1] v LogicalTypes.String false).Expr
            /// (An integer has no more than 20 digits.)
            let whole = lazy (match SqlTypes.classify v.Type with SqlTypeClass.Integer(64, _) -> v.Expr | _ -> ScalarExpr.Cast(v.Expr, LogicalTypes.Int64, true))
            let exact = lazy (if isInteger then ScalarExpr.Cast(v.Expr, LogicalTypes.decimalOf 38 0, false) else v.Expr)
            match spec.Letter with
            | _ when SqlTypes.isNull v.Type -> lit (LiteralValue.Null LogicalTypes.String)
            | '\000' when isInteger ->
                if spec.Precision.IsSome then refused $"asks for places of an integer" "With f it has them: {:.2f}."
                by (Some ValueNotation.Plain) whole.Value
            | '\000' when isNumber -> by (Some(if spec.Precision.IsSome then ValueNotation.General else ValueNotation.Plain)) v.Expr
            | '\000'
            | 's' ->
                let text = asText ()
                if spec.Width = 0 && spec.Precision.IsNone && not spec.Zeros && spec.Sign.IsNone && spec.Separator.IsNone && spec.Align <> Some '=' then text else by None text
            | 'd'
            | 'x'
            | 'X' when not isInteger ->
                refused $"writes an integer, not a value of type {shown}" (if isNumber then "Without places: " + (if isPrintf then "%.0f" else "{:.0f}") + "; or convert it: x::BIGINT." elif isPrintf then "%s takes any value." else "{} takes any value.")
            | ('d' | 'x' | 'X') when spec.Precision.IsSome -> refused "asks for places of an integer" (if isPrintf then "Zeros before it: %05d; places behind it: %.2f." else "Zeros before it: {:05d}; places behind it: {:.2f}.")
            | 'd' -> by (Some ValueNotation.Plain) whole.Value
            | 'x'
            | 'X' when spec.Separator.IsSome -> refused "parts hexadecimal digits into groups" "Groups are for the other notations."
            | 'x'
            | 'X' when isPrintf ->
                // (As C has it: the bits of the number, one below 0 in 64 of them.)
                if spec.Sign.IsSome then refused "asks for a sign before hexadecimal digits" "They have none: a number below 0 is written by its 64 bits."
                let digits = ScalarExpr.Function(ScalarFunction.IntegerHex(spec.Letter = 'X'), [ whole.Value ], LogicalTypes.String)
                if spec.Width = 0 then digits
                else
                    let alignment = if spec.Align = Some '<' then ValueAlignment.Start else ValueAlignment.End
                    let f = { Notation = ValueNotation.Plain; Upper = false; Precision = None; Plus = ""; Separator = ""; Width = spec.Width; Alignment = alignment; Fill = (if spec.Zeros then "0" else spec.Fill) }
                    ScalarExpr.Function(ScalarFunction.FormattedText f, [ digits ], LogicalTypes.String)
            | 'x'
            | 'X' -> by (Some ValueNotation.Hexadecimal) whole.Value
            | _ when not isNumber -> refused $"writes a number, not a value of type {shown}" ((if isPrintf then "%s" else "{}") + " takes any value.")
            | 'f'
            | 'F' -> by (Some ValueNotation.Fixed) exact.Value
            | 'e'
            | 'E' -> by (Some ValueNotation.Scientific) exact.Value
            | _ -> by (Some ValueNotation.General) exact.Value
        match pieces |> List.map (function SqlTextPiece.Text s -> lit (LiteralValue.String s) | SqlTextPiece.Value(i, spec, text, at) -> written i spec text at) with
        | [] -> value (lit (LiteralValue.String "")) LogicalTypes.String
        | [ one ] -> value one LogicalTypes.String
        | texts -> joinedTexts texts

    /// `reading` of the value at `key` in a JSON text: a member's name, an item's number from 0 (below 0 from the end) or a path (`$.a[0]`), written as a literal; the whole
    /// text's where there is none.
    and private jsonRead (binder: SqlBinder) (name: string) (reading: JsonReading) (textSpan: SqlSpan) (text: SqlValue) (key: (SqlSpan * SqlValue) option) : SqlValue =
        let t = match reading with JsonReading.Length -> LogicalTypes.Int64 | JsonReading.Exists -> LogicalTypes.Boolean | JsonReading.Names -> LogicalType.ListOf LogicalTypes.String | _ -> LogicalTypes.String
        let json =
            match SqlTypes.classify text.Type with
            | SqlTypeClass.String -> text.Expr
            | SqlTypeClass.Null -> lit (LiteralValue.Null LogicalTypes.String)
            | other ->
                let hint =
                    match other with
                    | SqlTypeClass.Struct _ -> "A struct's field is read as s.a."
                    | SqlTypeClass.Map _ -> "A map's value is read as m['key']."
                    | SqlTypeClass.List _ -> "A list's item is read as l[1], from 1 on."
                    | _ -> "JSON is text: cast it to VARCHAR where it holds JSON."
                fail binder textSpan $"{name} reads JSON, which is a text, not a value of type {SqlTypes.display text.Type}" (Some hint)
        let path =
            match key with
            | None -> Some "$"
            | Some(span, key) ->
                match key.Expr with
                | _ when SqlTypes.isNull key.Type -> None
                | ScalarExpr.Literal(LiteralValue.String "") -> fail binder span "The key is empty" (Some "The whole text is '$', the member with an empty name '$.\"\"'.")
                | ScalarExpr.Literal(LiteralValue.String s) when s.[0] = '/' ->
                    fail binder span $"'{s}' is a JSON pointer, which is not supported" (Some $"Write a path: '$.a.b[0]'. A name that begins with a slash is '{Kaminari.Sazanami.Json.JsonPath.OfName s}'.")
                | ScalarExpr.Literal(LiteralValue.String s) when s.[0] = '$' ->
                    try Kaminari.Sazanami.Json.JsonPath.Parse s |> ignore
                    with :? FormatException as e -> fail binder span $"'{s}' is no path into JSON: {e.Message}" (Some $"A path is '$.name[0]', with names in double quotes where they hold a point: '$.\"a.b\"'. A name that begins with $ is '{Kaminari.Sazanami.Json.JsonPath.OfName s}'.")
                    Some s
                | ScalarExpr.Literal(LiteralValue.String s) -> Some(Kaminari.Sazanami.Json.JsonPath.OfName s)
                | ScalarExpr.Literal(LiteralValue.Int32 n) -> Some(Kaminari.Sazanami.Json.JsonPath.OfIndex n)
                | _ ->
                    fail binder span $"The key {name} reads a value by is written as a literal or given as a parameter: a name, a number from 0 on, or a path"
                        (Some "j -> 'name', j -> 0, j -> '$.a[0]'. A function of each item (x -> ...) stands in list_transform and list_filter alone.")
        match path with
        | None -> nullOf t
        | Some path ->
            // (Of the JSON a step before took: one path, and the text is read once.)
            let json, path =
                match json with
                | ScalarExpr.Function(ScalarFunction.JsonRead(JsonReading.Json, before), [ whole; _ ], _) -> whole, before + path.Substring 1
                | _ -> json, path
            let isMany = Kaminari.Sazanami.Json.JsonPath.Parse(path).IsMany
            match reading with
            | JsonReading.Json
            | JsonReading.Text when isMany ->
                let t = LogicalType.ListOf LogicalTypes.String
                value (ScalarExpr.Function(ScalarFunction.JsonReadAll(reading, path), [ json; ScalarExprOps.unguarded ], t)) t
            | JsonReading.Exists -> value (ScalarExpr.Function(ScalarFunction.JsonRead(reading, path), [ json; ScalarExprOps.unguarded ], t)) t
            | _ when isMany ->
                let span = match key with Some(span, _) -> span | None -> textSpan
                fail binder span $"{name} tells of one value, and a path with * leads to many" (Some $"Of each of them: list_transform(j -> '$.a[*]', x -> {name.TrimEnd('(', ')')}(x)). As a list of texts they are j ->> '$.a[*]'.")
            | _ -> value (ScalarExpr.Function(ScalarFunction.JsonRead(reading, path), [ json; ScalarExprOps.unguarded ], t)) t

    /// The type `from_json` reads values as: one of SQL's by its name, or as DuckDB writes it in JSON: `{"a": "INTEGER", "b": ["VARCHAR"]}`.
    and private jsonShape (binder: SqlBinder) (span: SqlSpan) (shape: string) : LogicalType =
        let example = Some "Write STRUCT(id INTEGER, tags VARCHAR[]), or {\"id\": \"INTEGER\", \"tags\": [\"VARCHAR\"]}."
        let named (name: string) =
            let read = try SqlParser.parseType name with :? SqlException as e -> fail binder span $"'{name}' is no type: {e.Reason}" example
            match SqlTypes.ofTypeName read with
            | Some t -> t
            | None when name.Trim().Equals("JSON", StringComparison.OrdinalIgnoreCase) -> LogicalTypes.String
            | None -> fail binder span $"'{name}' is no type" (Some $"Types: {SqlTypes.names}.")
        let rec ofElement (e: System.Text.Json.JsonElement) : LogicalType =
            Depth.check ()
            match e.ValueKind with
            | System.Text.Json.JsonValueKind.String -> named (e.GetString())
            | System.Text.Json.JsonValueKind.Array when e.GetArrayLength() = 1 -> LogicalType.ListOf(ofElement e.[0])
            | System.Text.Json.JsonValueKind.Object when e.EnumerateObject() |> Seq.isEmpty |> not ->
                let fields = e.EnumerateObject() |> Seq.map (fun p -> p.Name, ofElement p.Value) |> List.ofSeq
                match fields |> List.countBy (fun (name, _) -> name.ToUpperInvariant()) |> List.tryFind (fun (_, count) -> count > 1) with
                | Some(name, _) -> fail binder span $"The type has two fields named {name}, case aside" None
                | None -> SqlTypes.structOf fields
            | _ -> fail binder span $"{e.GetRawText()} says no type" example
        match shape.TrimStart() with
        | s when s.StartsWith '{' || s.StartsWith '[' || s.StartsWith '"' ->
            use document = try System.Text.Json.JsonDocument.Parse shape with :? System.Text.Json.JsonException as e -> fail binder span $"The type is no JSON: {e.Message}" example
            ofElement document.RootElement
        | _ -> named shape

    /// `from_json(j, type)`: the value of a JSON text as `t`: a struct of its members, a list of its items, anything else TRY_CAST of its text. What is not there, or is none of
    /// its type, is NULL.
    and private ofJson (binder: SqlBinder) (span: SqlSpan) (json: ScalarExpr) (path: string) (t: LogicalType) : SqlValue =
        Depth.check ()
        let read (reading: JsonReading) = ScalarExpr.Function(ScalarFunction.JsonRead(reading, path), [ json; ScalarExprOps.unguarded ], LogicalTypes.String)
        match SqlTypes.classify t with
        | SqlTypeClass.Struct fields ->
            let made = structValue (fields |> List.map (fun (name, t) -> name, ofJson binder span json (path + Kaminari.Sazanami.Json.JsonPath.OfName(name).Substring 1) t))
            value (ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, read JsonReading.Text), lit (LiteralValue.Null t), made.Expr)) t
        | SqlTypeClass.List item ->
            let isText = match SqlTypes.classify item with SqlTypeClass.String -> true | _ -> false
            let texts = LogicalType.ListOf LogicalTypes.String
            let items = ScalarExpr.Function(ScalarFunction.JsonReadAll((if isText then JsonReading.Text else JsonReading.Json), path + "[*]"), [ json; ScalarExprOps.unguarded ], texts)
            let converted = if isText then items else ScalarExpr.Function(ScalarFunction.ListEval, [ items; (ofJson binder span (ScalarExpr.Column "") "$" item).Expr ], t)
            let isArray = ScalarExpr.Binary(BinaryOp.Eq, read JsonReading.Type, lit (LiteralValue.String "ARRAY"))
            value (ScalarExpr.Conditional(isArray, converted, lit (LiteralValue.Null t))) t
        | SqlTypeClass.Map _ -> fail binder span "from_json() makes no maps" (Some "json_keys(j) are the names, j ->> '$.*' the values.")
        | SqlTypeClass.Blob
        | SqlTypeClass.Interval
        | SqlTypeClass.Null
        | SqlTypeClass.Other -> fail binder span $"from_json() reads no {SqlTypes.display t}" None
        | SqlTypeClass.String -> value (read JsonReading.Text) t
        | _ -> castTo binder span span (value (read JsonReading.Text) LogicalTypes.String) t true

    /// `CAST(v AS target)`, `TRY_CAST(v AS target)`.
    and private castTo (binder: SqlBinder) (span: SqlSpan) (operandSpan: SqlSpan) (v: SqlValue) (target: LogicalType) (isTry: bool) : SqlValue =
        // A conversion that cannot fail is a strict Cast; one that may is checked (CheckedNarrow, CheckedRescale,
        // CheckedCast: it fails only on rows the expression reaches), or null where TRY_CAST does not convert.
        let exact = value (ScalarExpr.Cast(v.Expr, target, true)) target
        let lenient (e: ScalarExpr) = value (ScalarExpr.Cast(e, target, false)) target
        let narrowed (whole: ScalarExpr) =
            if isTry then value (ScalarExpr.Function(ScalarFunction.NarrowOrNull, [ whole ], target)) target
            else value (ScalarExprOps.checkedNarrow target ScalarExprOps.unguarded whole) target
        let converted (e: ScalarExpr) = if isTry then lenient e else value (ScalarExprOps.checkedCast target ScalarExprOps.unguarded e) target
        match v.Expr, SqlTypes.classify v.Type, SqlTypes.classify target with
        | ScalarExpr.Literal(LiteralValue.String text), _, (SqlTypeClass.Date | SqlTypeClass.Time | SqlTypeClass.Timestamp | SqlTypeClass.Instant | SqlTypeClass.Uuid) when isTry ->
            value (lit (tryParseTemporal binder.Zone text target |> Option.defaultValue (LiteralValue.Null target))) target
        | ScalarExpr.Literal(LiteralValue.String text), _, (SqlTypeClass.Date | SqlTypeClass.Time | SqlTypeClass.Timestamp | SqlTypeClass.Instant | SqlTypeClass.Uuid) ->
            value (lit (parseTemporal binder operandSpan text target)) target
        | _ when v.Type.Display = target.Display || SqlTypes.sameNested v.Type target -> v
        | ScalarExpr.Literal _, SqlTypeClass.Null, SqlTypeClass.Struct _ -> nullOf target
        | _, SqlTypeClass.Null, _ -> exact
        // A map casts to a map (keys and values converted; TRY_CAST: null where a value does not convert).
        | _, SqlTypeClass.Map _, SqlTypeClass.Map _ -> if isTry then lenient v.Expr else exact
        | _, SqlTypeClass.Blob, SqlTypeClass.Blob -> v
        | _, SqlTypeClass.String, SqlTypeClass.Blob ->
            fail binder span "Cannot cast VARCHAR to BLOB: a text says bytes in more ways than one" (Some "encode(x) gives the bytes of the text itself, unhex(x) and from_base64(x) those it says.")
        | _, SqlTypeClass.Blob, SqlTypeClass.String ->
            fail binder span "Cannot cast BLOB to VARCHAR: there is more than one text of bytes" (Some "decode(x) gives the text they are in UTF-8, hex(x) and to_base64(x) one of any bytes.")
        | _, SqlTypeClass.Blob, _
        | _, _, SqlTypeClass.Blob -> fail binder span $"Cannot cast {SqlTypes.display v.Type} to {SqlTypes.display target}" None
        | _, SqlTypeClass.Map _, _
        | _, _, SqlTypeClass.Map _ ->
            fail binder span $"Cannot cast {SqlTypes.display v.Type} to {SqlTypes.display target}: a map casts only to a map" None
        // A list casts to a list, item by item; to one of a fixed size it fails where it has another number of items (TRY_CAST: NULL).
        | _, SqlTypeClass.List x, SqlTypeClass.List y ->
            let sized (lists: ScalarExpr) = if isTry then ScalarExpr.Cast(lists, target, false) else ScalarExprOps.checkedCast target ScalarExprOps.unguarded lists
            value (listsAs (fun item -> (castTo binder span operandSpan (value item x) y isTry).Expr) sized (v.Type, x) (target, y) v.Expr) target
        | _, SqlTypeClass.List _, _
        | _, _, SqlTypeClass.List _ ->
            fail binder span $"Cannot cast {SqlTypes.display v.Type} to {SqlTypes.display target}: a list casts only to a list" None
        // A struct casts to a struct, its fields paired by name (case aside): one it lacks is NULL, one the type lacks is dropped.
        | _, SqlTypeClass.Struct xs, SqlTypeClass.Struct ys ->
            let same (a: string) (b: string, _) = String.Equals(a, b, StringComparison.OrdinalIgnoreCase)
            if not (ys |> List.exists (fun (n, _) -> xs |> List.exists (same n))) then noFieldInCommon binder span (List.map fst xs) (List.map fst ys)
            let field (read: (string * SqlValue) list) (name: string, t: LogicalType) =
                match read |> List.filter (fun (n, _) -> n = name), read |> List.filter (same name) with
                | [ _, v ], _
                | [], [ _, v ] -> (castTo binder span operandSpan v t isTry).Expr
                | [], [] -> lit (LiteralValue.Null t)
                | _ -> fail binder span $"The struct has more than one field named {name}, case aside" (Some "Make the struct of the fields one by one: {'a': s.\"a\"}.")
            value (structsAs xs ys field v.Expr) target
        | _, SqlTypeClass.Struct _, _
        | _, _, SqlTypeClass.Struct _ ->
            fail binder span $"Cannot cast {SqlTypes.display v.Type} to {SqlTypes.display target}: a struct casts only to a struct" None
        // SQL rounds to the nearest integer, halves away from zero (the IR's cast truncates); beyond the type fails.
        | _, SqlTypeClass.Floating _, SqlTypeClass.Integer _ ->
            narrowed (ScalarExpr.Function(ScalarFunction.Round RoundMode.HalfAwayFromZero, [ v.Expr; lit (LiteralValue.Int32 0) ], v.Type))
        | _, SqlTypeClass.Decimal(p, s), SqlTypeClass.Integer _ ->
            // Rounded as a decimal one digit wider (the rounding may carry), then narrowed.
            let whole = if s = 0 then v.Expr else ScalarExprOps.checkedRescale (SqlTypes.decimal (min SqlTypes.maxPrecision (p - s + 1), 0)) ScalarExprOps.unguarded v.Expr
            narrowed whole
        | _, SqlTypeClass.Integer(fromBits, fromSigned), SqlTypeClass.Integer(bits, signed) ->
            if holds (bits, signed) (fromBits, fromSigned) then exact else narrowed v.Expr
        | _, (SqlTypeClass.Integer _ | SqlTypeClass.Decimal _), SqlTypeClass.Decimal(p, s) ->
            let p1, s1 = (SqlTypes.asDecimal v.Type).Value
            if p1 - s1 <= p - s && s1 <= s then exact
            elif isTry && s1 <= s then lenient v.Expr
            elif isTry then value (ScalarExpr.Function(ScalarFunction.RescaleOrNull, [ v.Expr ], target)) target
            else value (ScalarExprOps.checkedRescale target ScalarExprOps.unguarded (ScalarExpr.Cast(v.Expr, SqlTypes.decimal (p1, s1), true))) target
        | _, SqlTypeClass.Floating _, SqlTypeClass.Decimal _ when isTry -> value (ScalarExpr.Function(ScalarFunction.RescaleOrNull, [ v.Expr ], target)) target
        | _, SqlTypeClass.String, SqlTypeClass.Instant -> value (instantOfText binder (not isTry) v.Expr target) target
        | _, SqlTypeClass.String, _ -> converted (trimmed v.Expr)
        // Instants are shown, and read, by the query's clocks; as text with the offset they have there.
        | _, SqlTypeClass.Instant, SqlTypeClass.Instant -> exact
        | _, SqlTypeClass.Instant, SqlTypeClass.String ->
            let shown = LogicalType.Arrow(Apache.Arrow.Types.TimestampType(Apache.Arrow.Types.TimeUnit.Microsecond, binder.Zone))
            value (ScalarExpr.Cast((if shown = v.Type then v.Expr else ScalarExpr.Cast(v.Expr, shown, false)), target, true)) target
        | _, SqlTypeClass.Instant, (SqlTypeClass.Date | SqlTypeClass.Time | SqlTypeClass.Timestamp) -> castTo binder span operandSpan (local binder v) target isTry
        | _, (SqlTypeClass.Date | SqlTypeClass.Timestamp), SqlTypeClass.Instant -> value (castInZone binder.Zone v.Type target v.Expr) target
        | _, SqlTypeClass.Instant, _ ->
            fail binder span $"Cannot cast TIMESTAMPTZ to {SqlTypes.display target}" (Some "Its seconds since 1970 are EXTRACT(EPOCH FROM ts), its milliseconds epoch_ms(ts).")
        | _, _, SqlTypeClass.Instant -> fail binder span $"Cannot cast {SqlTypes.display v.Type} to TIMESTAMPTZ" (Some "Seconds since 1970 are made one by to_timestamp(s).")
        | _, SqlTypeClass.Timestamp, SqlTypeClass.Time -> value (ScalarExpr.Function(ScalarFunction.DtTime, [ v.Expr ], LogicalTypes.Time)) LogicalTypes.Time
        | _, SqlTypeClass.Time, SqlTypeClass.Time -> exact
        | _, SqlTypeClass.Time, _ when SqlTypes.classify target <> SqlTypeClass.String ->
            fail binder span $"Cannot cast TIME to {SqlTypes.display target}" (Some "Its seconds since midnight are EXTRACT(EPOCH FROM t); a date and a time of day are a timestamp: d + t.")
        | _, SqlTypeClass.Uuid, _ when SqlTypes.classify target <> SqlTypeClass.String -> fail binder span $"Cannot cast UUID to {SqlTypes.display target}" (Some "It is cast to VARCHAR.")
        | _, _, SqlTypeClass.Uuid -> fail binder span $"Cannot cast {SqlTypes.display v.Type} to UUID" (Some "Texts are cast to one; gen_random_uuid() makes one.")
        | _, _, SqlTypeClass.Time ->
            fail binder span $"Cannot cast {SqlTypes.display v.Type} to TIME" (Some "Texts ('10:30:00') and timestamps are cast to a time of day; make_time(h, m, s) makes one of numbers.")
        | _, (SqlTypeClass.Integer _ | SqlTypeClass.Decimal _ | SqlTypeClass.Floating _ | SqlTypeClass.Boolean), (SqlTypeClass.Date | SqlTypeClass.Timestamp) ->
            fail binder span $"Cannot cast {SqlTypes.display v.Type} to {SqlTypes.display target}" (Some "A date is a text, '2024-01-31', or so many days from another: DATE '1970-01-01' + n. Seconds since 1970 are made an instant by to_timestamp(s).")
        | _, (SqlTypeClass.Date | SqlTypeClass.Timestamp | SqlTypeClass.Interval), (SqlTypeClass.Integer _ | SqlTypeClass.Decimal _ | SqlTypeClass.Floating _ | SqlTypeClass.Boolean) ->
            fail binder span $"Cannot cast {SqlTypes.display v.Type} to {SqlTypes.display target}" (Some "Its seconds are EXTRACT(EPOCH FROM x), a part of a date EXTRACT(YEAR FROM x), and the days between two dates a - b.")
        | _, _, SqlTypeClass.String
        | _, (SqlTypeClass.Integer _ | SqlTypeClass.Decimal _ | SqlTypeClass.Floating _ | SqlTypeClass.Boolean), SqlTypeClass.Floating _
        | _, (SqlTypeClass.Integer _ | SqlTypeClass.Floating _), SqlTypeClass.Boolean
        | _, SqlTypeClass.Boolean, (SqlTypeClass.Integer _ | SqlTypeClass.Decimal _)
        | _, (SqlTypeClass.Date | SqlTypeClass.Timestamp), (SqlTypeClass.Date | SqlTypeClass.Timestamp) -> exact
        | _ -> converted v.Expr

    /// Whether an expression is a list written without a value of a type: `[]`, `[NULL]`.
    and private isUntyped (e: SqlExpr) : bool =
        match e.Kind with
        | SqlExprKind.ArrayLiteral items -> items |> List.forall (fun i -> (match i.Kind with SqlExprKind.Literal SqlLiteral.Null -> true | _ -> isUntyped i))
        | _ -> false

    /// Such a list as one of the type `t`; `refusal` where that is none of lists.
    and private typedAs (refusal: SqlSpan -> LogicalType -> SqlValue) (t: LogicalType) (e: SqlExpr) : SqlValue =
        match e.Kind, SqlTypes.classify t with
        | SqlExprKind.ArrayLiteral items, SqlTypeClass.List item -> listValue (items |> List.map (fun i -> (typedAs refusal item i).Expr)) item
        | SqlExprKind.ArrayLiteral _, _ -> refusal e.Span t
        | _ -> nullOf t

    /// Values that meet in one type: a list written without a value of a type (`[]`, `[NULL]`) is of the type the others say.
    and private bindTogether (binder: SqlBinder) (what: string) (values: SqlExpr list) : SqlValue list =
        let typedAs = typedAs (fun span t -> fail binder span $"Cannot {what} a list and {SqlTypes.display t}" None)
        // (Of no size: one without items is none of a fixed size.)
        let rec ofNoSize (t: LogicalType) =
            match SqlTypes.classify t with
            | SqlTypeClass.List item -> LogicalType.ListOf(ofNoSize item)
            | _ -> t
        let bound = values |> List.map (fun e -> if isUntyped e then None else Some(bind binder e))
        let said =
            bound
            |> List.choose id
            |> List.map (fun v -> v.Type)
            |> List.filter (SqlTypes.isNull >> not)
            |> function [] -> None | types -> types |> List.reduce (fun a b -> SqlTypes.common a b |> Option.defaultValue a) |> Some
        List.map2 (fun e v ->
            match v, said with
            | Some v, _ -> v
            | None, Some t -> typedAs (ofNoSize t) e
            | None, None -> bind binder e) values bound

    /// Lists of one type one behind another (`a || b`, list_concat): NULL when one of them is.
    and private listsConcatenated (binder: SqlBinder) (span: SqlSpan) (lists: (SqlSpan * SqlValue) list) : SqlValue =
        let values, t = unifyAll binder (lists |> List.map fst) "concatenate" (lists |> List.map (snd >> ofAnySize))
        match SqlTypes.classify t with
        | SqlTypeClass.List _ -> value (values |> List.map (fun v -> v.Expr) |> List.reduce (fun a b -> ScalarExpr.Function(ScalarFunction.ListConcat, [ a; b ], t))) t
        | SqlTypeClass.Null -> nullOf LogicalTypes.Null
        | _ -> fail binder span $"Lists are concatenated, not values of type {SqlTypes.display t}" None

    /// A whole number as a BIGINT, or a refusal.
    and private whole (binder: SqlBinder) (span: SqlSpan) (what: string) (v: SqlValue) : ScalarExpr =
        match v.Expr, SqlTypes.classify v.Type with
        | ScalarExpr.Literal(LiteralValue.Int32 n), _ -> lit (LiteralValue.Int64(int64 n))
        | _, SqlTypeClass.Integer(64, true) -> v.Expr
        | _, SqlTypeClass.Integer _ -> ScalarExpr.Cast(v.Expr, LogicalTypes.Int64, false)
        | _, SqlTypeClass.Null -> lit (LiteralValue.Null LogicalTypes.Int64)
        | _ -> fail binder span $"{what} is a whole number, not a value of type {SqlTypes.display v.Type}" None

    /// `e - n`, computed here for a literal.
    and private less (e: ScalarExpr) (n: int64) : ScalarExpr =
        match e with
        | ScalarExpr.Literal(LiteralValue.Int64 v) when v > Int64.MinValue + n -> lit (LiteralValue.Int64(v - n))
        | _ -> ScalarExpr.Binary(BinaryOp.Subtract, e, lit (LiteralValue.Int64 n))

    /// A list of the items (each already of the item type), in order; no item: the empty list of that type.
    and internal listValue (items: ScalarExpr list) (itemType: LogicalType) : SqlValue =
        let t = LogicalType.ListOf itemType
        match items, SqlTypes.classify itemType with
        | [], _ -> value (lit (LiteralValue.EmptyList itemType)) t
        | _, (SqlTypeClass.List _ | SqlTypeClass.Map _ | SqlTypeClass.Struct _ | SqlTypeClass.Blob | SqlTypeClass.Other) -> value (ScalarExpr.Function(ScalarFunction.ListOf, items, t)) t
        // (Each item as the item type: a literal's own type may not be settled in the engine.)
        | _ -> value (ScalarExpr.Function(ScalarFunction.ListOf, items |> List.map (fun e -> ScalarExpr.Cast(e, itemType, true)), t)) t

    /// The place of a text's character, numbered from 1, or below 0 from the last one, as a slice's offset: from 0, or below 0
    /// from the end. 0 is before the first.
    and private placeInText (number: ScalarExpr) : ScalarExpr =
        match number with
        | ScalarExpr.Literal(LiteralValue.Int64 n) -> lit (LiteralValue.Int64(if n > 0L then n - 1L else n))
        | _ -> ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Gt, number, lit (LiteralValue.Int64 0L)), less number 1L, number)

    /// `s[n]`: a text's character by its number, from 1, or below 0 from the last one, as DuckDB has it; the empty text where it has none there.
    and private character (binder: SqlBinder) (text: SqlValue) (span: SqlSpan) (number: SqlValue) : SqlValue =
        let long (v: int64) = lit (LiteralValue.Int64 v)
        match whole binder span "A text's subscript" number with
        | ScalarExpr.Literal(LiteralValue.Null _) -> nullOf LogicalTypes.String
        | n ->
            let count =
                match n with
                | ScalarExpr.Literal(LiteralValue.Int64 n) -> long (if n = 0L then 0L else 1L)
                | _ -> ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Eq, n, long 0L), long 0L, long 1L)
            value (ScalarExpr.Function(ScalarFunction.Slice, [ text.Expr; placeInText n; count ], LogicalTypes.String)) LogicalTypes.String

    /// `s[low:high]`: a text's characters numbered low to high, both in, as DuckDB has it: numbered from 1, or below 0 from the
    /// last one (`s[-3:]`: the last three); a bound left out is the text's end on its side, and what lies outside the text is cut off.
    and private textSlice (binder: SqlBinder) (text: SqlValue) (low: (SqlSpan * SqlValue) option) (high: (SqlSpan * SqlValue) option) : SqlValue =
        let long (v: int64) = lit (LiteralValue.Int64 v)
        let bound (span: SqlSpan, v: SqlValue) =
            match whole binder span "A slice's bound" v with
            // (No text is as long: what is worked out of a bound stays in its type.)
            | ScalarExpr.Literal(LiteralValue.Int64 n) -> long (Math.Clamp(n, -(1L <<< 40), 1L <<< 40))
            | e -> e
        let below (e: ScalarExpr) = ScalarExpr.Binary(BinaryOp.Lt, e, long 0L)
        let atLeast0 (e: ScalarExpr) =
            match e with
            | ScalarExpr.Literal(LiteralValue.Int64 n) -> long (max n 0L)
            | _ -> ScalarExpr.Conditional(below e, long 0L, e)
        let part (offset: ScalarExpr) (count: ScalarExpr) = value (ScalarExpr.Function(ScalarFunction.Slice, [ text.Expr; offset; count ], LogicalTypes.String)) LogicalTypes.String
        match low |> Option.map bound |> Option.defaultValue (long 1L), high |> Option.map bound with
        | ScalarExpr.Literal(LiteralValue.Null _), _
        | _, Some(ScalarExpr.Literal(LiteralValue.Null _)) -> nullOf LogicalTypes.String
        | low, None -> part (placeInText low) (lit (LiteralValue.Null LogicalTypes.Int64))
        // Both counted from the last character: the text's length is not asked for.
        | ScalarExpr.Literal(LiteralValue.Int64 first), Some(ScalarExpr.Literal(LiteralValue.Int64 last)) when first < 0L && last < 0L -> part (long first) (long (max 0L (last - first + 1L)))
        | low, Some high ->
            let characters = ScalarExpr.Cast(ScalarExpr.Function(ScalarFunction.LenChars, [ text.Expr ], LogicalTypes.UInt32), LogicalTypes.Int64, false)
            let fromEnd (e: ScalarExpr) = ScalarExpr.Binary(BinaryOp.Add, characters, e)
            // How many characters lie before the slice, and before its end.
            let start =
                match low with
                | ScalarExpr.Literal(LiteralValue.Int64 n) when n >= 0L -> long (max (n - 1L) 0L)
                | ScalarExpr.Literal _ -> atLeast0 (fromEnd low)
                | _ -> atLeast0 (ScalarExpr.Conditional(below low, fromEnd low, less low 1L))
            let stop =
                match high with
                | ScalarExpr.Literal(LiteralValue.Int64 n) when n >= 0L -> high
                | ScalarExpr.Literal(LiteralValue.Int64 n) -> fromEnd (long (n + 1L))
                | _ -> ScalarExpr.Conditional(below high, fromEnd (ScalarExpr.Binary(BinaryOp.Add, high, long 1L)), high)
            let count =
                match stop, start with
                | ScalarExpr.Literal(LiteralValue.Int64 stop), ScalarExpr.Literal(LiteralValue.Int64 start) -> long (stop - start)
                | _, ScalarExpr.Literal(LiteralValue.Int64 0L) -> stop
                | _ -> ScalarExpr.Binary(BinaryOp.Subtract, stop, start)
            part start (atLeast0 count)

    /// `x[low:high]`, `list_slice(x, low, high)`, of a list; of a text `textSlice`: the items numbered low to high, both in, numbered from 1. A bound left
    /// out is the list's end on its side; a low bound below 1 is 1 (numbers below 1 name no item), a high bound past
    /// the list is its last item; no item between them: the empty list. NULL for a NULL list or bound. A bound written
    /// as a number below 0 is refused: some engines count it from the list's end, and the items would silently be others.
    and private slice (binder: SqlBinder) (span: SqlSpan) (list: SqlValue) (low: (SqlSpan * SqlValue) option) (high: (SqlSpan * SqlValue) option) : SqlValue =
        match SqlTypes.classify list.Type with
        | SqlTypeClass.List _ ->
            let one = lit (LiteralValue.Int64 1L)
            let bound (boundSpan: SqlSpan, v: SqlValue) : ScalarExpr =
                match whole binder boundSpan "A slice's bound" v with
                | ScalarExpr.Literal(LiteralValue.Int64 n) when n < 0L ->
                    fail binder boundSpan $"A slice's bound counts the items from 1, and {n} names none: it does not count from the list's end" (Some "The last n items of a list a are a[len(a) - n + 1:].")
                | e -> e
            let start =
                match low |> Option.map bound with
                | None -> one
                | Some(ScalarExpr.Literal(LiteralValue.Int64 n)) -> lit (LiteralValue.Int64(max n 1L))
                | Some e -> ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Lt, e, one), one, e)
            let length =
                match high |> Option.map bound, start with
                | None, _ -> ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, start), lit (LiteralValue.Null LogicalTypes.Int64), lit (LiteralValue.Int64 Int64.MaxValue))
                | Some(ScalarExpr.Literal(LiteralValue.Int64 last)), ScalarExpr.Literal(LiteralValue.Int64 first) -> lit (LiteralValue.Int64(max 0L (last - first + 1L)))
                | Some last, _ -> ScalarExpr.Binary(BinaryOp.Add, ScalarExpr.Binary(BinaryOp.Subtract, last, start), one)
            value (ScalarExpr.Function(ScalarFunction.ListSlice, [ list.Expr; less start 1L; length ], list.Type)) list.Type
        | SqlTypeClass.String -> textSlice binder list low high
        | SqlTypeClass.Null -> nullOf LogicalTypes.Null
        | _ -> fail binder span $"A slice reads a list's items or a text's characters; {SqlTypes.display list.Type} is neither" None

    /// A key converted to a map's key type, or a refusal.
    and private mapKey (binder: SqlBinder) (span: SqlSpan) (keyType: LogicalType) (key: SqlValue) : SqlValue =
        match SqlTypes.common keyType key.Type with
        // An integer the key type does not hold is no key of the map: NULL, not another key.
        | Some t when t.Display <> keyType.Display && SqlTypes.isInteger keyType && SqlTypes.isInteger key.Type && (widenLiteral key.Expr keyType).IsNone ->
            value (ScalarExpr.Function(ScalarFunction.NarrowOrNull, [ key.Expr ], keyType)) keyType
        | Some _ -> convert binder span key keyType
        | None -> fail binder span $"The map's keys are {SqlTypes.display keyType}, not {SqlTypes.display key.Type}" None

    /// A map of the entries (`MAP {k: v}`, `map(k, v, ...)`): keys of one type and values of one type, no NULL key, no
    /// literal key twice.
    and private mapValue (binder: SqlBinder) (span: SqlSpan) (entries: ((SqlSpan * SqlValue) * (SqlSpan * SqlValue)) list) : SqlValue =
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

    /// The body of a function of a list's items, which reads what `named` names of the item: these first, then the columns of the row the list is of (one of such a name is reached by its table's
    /// name alone).
    and private boundOfItem (binder: SqlBinder) (named: SqlColumn list) (names: SqlIdentifier list) (item: SqlIdentifier) (body: SqlExpr) (bodySpan: SqlSpan) : SqlValue =
        let around (c: SqlColumn) =
            { c with
                Internal = (match c.Internal with ScalarExprOps.Element out -> ScalarExprOps.elementName (out + 1) | name -> name)
                Unqualified = c.Unqualified && not (names |> List.exists (fun name -> SqlNames.matches name c.Name)) }
        let scope =
            { binder.Scope with
                Relations =
                    { Name = None; Columns = named; IsItem = false }
                    :: (binder.Scope.Relations |> List.map (fun r -> { r with Columns = r.Columns |> List.map around })) }
        let inner =
            { binder with
                Scope = scope
                Aggregates = (match binder.Aggregates with SqlAggregates.Refused _ -> SqlAggregates.Refused "for each item of a list" | grouped -> grouped)
                WindowsRefused = Some "for each item of a list" }
        let made = bind inner body
        if LogicalPlanOps.subqueryReadsElement made.Expr then fail binder bodySpan $"A subquery that reads the item ({item.Text}) is not supported: it is another one for each item of a list" (Some "Unnest the list, and join.")
        made

    /// `list_reduce(list, (state, x) -> state, first)`: the state the items lead to, one after another, from `first` on; without it from the first item on, which is then the state the second one meets.
    /// The state is of the type that its first one and what is made of that meet in.
    and private reduced (binder: SqlBinder) (span: SqlSpan) (name: string) (call: SqlFunctionCall) : SqlValue =
        let written = $"{name}(list, (state, x) -> ...) or {name}(list, (state, x) -> ..., first)"
        let list, (state, item, number, body, bodySpan), first =
            let lambda (e: SqlExpr) =
                match e.Kind with
                | SqlExprKind.Lambda([ state; item ], body) -> state, item, None, body, e.Span
                | SqlExprKind.Lambda([ state; item; number ], body) -> state, item, Some number, body, e.Span
                | SqlExprKind.Lambda _ -> fail binder e.Span $"{name}() leads a state through the items of a list: its function names the state and the item, and may name the item's number" (Some "Write (state, x) -> ..., or (state, x, i) -> ...")
                | _ -> fail binder e.Span $"{name}() takes a list and what an item makes of the state before it" (Some $"Write {written}.")
            match call.Arguments with
            | [ list; next ] -> list, lambda next, None
            | [ list; next; first ] -> list, lambda next, Some first
            | arguments -> fail binder span $"{name}() takes 2 or 3 arguments, not {arguments.Length}" (Some $"Write {written}.")
        let l = ofAnySize (bind binder list)
        match SqlTypes.classify l.Type with
        | SqlTypeClass.Null -> nullOf LogicalTypes.Null
        | SqlTypeClass.List itemType ->
            let start = first |> Option.map (fun e -> e.Span, bind binder e)
            let column (name: SqlIdentifier) (field: string) (t: LogicalType) = { Name = name.Text; Internal = ""; Type = t; Field = Some field; Unqualified = true }
            let nextOf (stateType: LogicalType) =
                let named = [ column state ScalarExprOps.FoldState stateType; column item ScalarExprOps.FoldItem itemType ] @ [ for n in Option.toList number -> column n ScalarExprOps.FoldNumber LogicalTypes.Int64 ]
                boundOfItem binder named ([ state; item ] @ Option.toList number) item body bodySpan
            let begins = match start with Some(_, start) -> start.Type | None -> itemType
            let made = nextOf begins
            let stateType =
                match SqlTypes.common begins made.Type with
                | Some t -> t
                | None ->
                    fail binder body.Span $"The state of {name}() begins as {SqlTypes.display begins}, and what is made of it is {SqlTypes.display made.Type}"
                        (Some(if first.IsNone then "The first item is the first state: give another one as the third argument." else "The state has one type: convert one of them with CAST."))
            // (Once: what is made of the wider state may be wider still, as each product of decimals is, and is brought back to it.)
            let made = if stateType.Display = begins.Display then made else nextOf stateType
            let next = if SqlTypes.isNull made.Type then nullOf stateType elif (SqlTypes.common stateType made.Type).IsNone then made else castTo binder body.Span body.Span made stateType false
            let start, next =
                match start with
                | Some(at, start) -> Some(convert binder at start stateType), next.Expr
                | None when stateType.Display = itemType.Display -> None, next.Expr
                | None ->
                    // The first item is the first state, of a type its list has not: nothing is made of it.
                    let first = value (ScalarExpr.Function(ScalarFunction.ListGet, [ l.Expr; lit (LiteralValue.Int64 0L) ], itemType)) itemType
                    let isFirst = ScalarExpr.Binary(BinaryOp.Eq, ScalarExprOps.foldPart ScalarExprOps.FoldNumber LogicalTypes.Int64, lit (LiteralValue.Int64 1L))
                    Some(convert binder list.Span first stateType), ScalarExpr.Conditional(isFirst, ScalarExprOps.foldPart ScalarExprOps.FoldState stateType, next.Expr)
            // (Its type is the literal's own only once it is cast.)
            let typed (v: SqlValue) = match v.Expr with ScalarExpr.Literal _ -> ScalarExpr.Cast(v.Expr, v.Type, true) | e -> e
            let folded = ScalarExprOps.listFold l.Expr (start |> Option.map typed) stateType next
            match first with
            | Some _ -> value folded stateType
            | None ->
                let error = { Kind = QueryErrorKind.InvalidOperation; Message = $"{name}() of a list without items has no first state: give it one, {name}(list, (state, x) -> ..., first)" }
                let count = ScalarExpr.Coalesce [ ScalarExpr.Function(ScalarFunction.ListLen, [ l.Expr ], LogicalTypes.UInt32); lit (LiteralValue.UInt32 1u) ]
                value (ScalarExpr.Function(ScalarFunction.AssertCount { Min = 1L; Max = None; TooFew = error; TooMany = error }, [ count; folded; ScalarExprOps.unguarded ], stateType)) stateType
        | _ -> fail binder list.Span $"{name}() takes a list, not {SqlTypes.display l.Type}" None

    /// `list_transform(list, x -> value)`: the value of each item, in order; `list_filter(list, x -> condition)`: the items the
    /// condition is true for (not those it is false or NULL for). NULL for a NULL list. The body reads its item and the row's columns.
    and private ofItems (binder: SqlBinder) (span: SqlSpan) (name: string) (call: SqlFunctionCall) : SqlValue =
        let list, item, number, body, bodySpan =
            match call.Arguments with
            | [ list; { Kind = SqlExprKind.Lambda([ item ], body) } as lambda ] -> list, item, None, body, lambda.Span
            | [ list; { Kind = SqlExprKind.Lambda([ item; number ], body) } as lambda ] -> list, item, Some number, body, lambda.Span
            | [ _; { Kind = SqlExprKind.Lambda(_, _) } as lambda ] ->
                fail binder lambda.Span $"{name}() works out a value for each item, by its name and that of its number" (Some "Write x -> ..., or (x, i) -> ...")
            | [ _; other ] -> fail binder other.Span $"{name}() takes a list and what is worked out for each item of it" (Some $"Write {name}(list, x -> ...).")
            | arguments -> fail binder span $"{name}() takes 2 argument(s), not {arguments.Length}" (Some $"Write {name}(list, x -> ...).")
        let filters = name.EndsWith "filter"
        let l = ofAnySize (bind binder list)
        match SqlTypes.classify l.Type with
        | SqlTypeClass.Null -> nullOf LogicalTypes.Null
        | SqlTypeClass.List itemType ->
            // With a name for its number an item is the first field of a struct, the number the second.
            let named =
                match number with
                | None -> [ { Name = item.Text; Internal = ""; Type = itemType; Field = None; Unqualified = true } ]
                | Some number ->
                    [ { Name = item.Text; Internal = ""; Type = itemType; Field = Some ItemField; Unqualified = true }
                      { Name = number.Text; Internal = ""; Type = LogicalTypes.Int64; Field = Some NumberField; Unqualified = true } ]
            let items = if number.IsSome then (sideBySide [ ItemField, l.Expr, itemType ] (Some NumberField)).Expr else l.Expr
            let made = boundOfItem binder named (item :: Option.toList number) item body bodySpan
            if filters then
                match SqlTypes.classify made.Type with
                | SqlTypeClass.Boolean
                | SqlTypeClass.Null -> ()
                | _ -> fail binder body.Span $"{name}() takes a condition, not {SqlTypes.display made.Type}" None
                let kept = ScalarExpr.Function(ScalarFunction.ListFilter, [ items; ScalarExpr.Cast(made.Expr, LogicalTypes.Boolean, false) ], (if number.IsSome then LogicalType.Unknown else l.Type))
                value (if number.IsSome then ScalarExpr.Function(ScalarFunction.ListEval, [ kept; fieldOf (ScalarExpr.Column "") (ItemField, itemType) ], l.Type) else kept) l.Type
            elif SqlTypes.isNull made.Type then fail binder bodySpan "A list of NULLs has no item type" (Some $"Give the value one: CAST(NULL AS INTEGER).")
            else
                let t = LogicalType.ListOf made.Type
                value (ScalarExpr.Function(ScalarFunction.ListEval, [ items; made.Expr ], t)) t
        | _ -> fail binder list.Span $"{name}() takes a list, not {SqlTypes.display l.Type}" None

    /// What range or generate_series is given, as BIGINTs: refused where one is no whole number, or the step is 0 as it is written. Of dates, where one is a date
    /// or the step an interval. (`hold`: a value that is read more than once, by a name for it, as the column it is worked out in once.)
    and internal seriesNumbers (binder: SqlBinder) (series: SqlSeries) (hold: string -> ScalarExpr -> ScalarExpr) : SqlSeriesNumbers =
        let given = series.Arguments |> List.map (fun argument -> argument, bind binder argument)
        let isOfDates (v: SqlValue) = match SqlTypes.classify v.Type with SqlTypeClass.Date | SqlTypeClass.Timestamp | SqlTypeClass.Instant | SqlTypeClass.Interval -> true | _ -> false
        if given |> List.exists (snd >> isOfDates) then seriesDates binder series given hold
        else
            let numberType = seriesType binder series
            let number (argument: SqlExpr, v: SqlValue) =
                match v.Expr with
                | _ when SqlTypes.isNull v.Type -> lit (LiteralValue.Null LogicalTypes.Int64)
                | _ when not (SqlTypes.isInteger v.Type) ->
                    fail binder argument.Span $"{series.Name} takes whole numbers, or dates, not a value of type {SqlTypes.display v.Type}" (if SqlTypes.isNumeric v.Type then Some "Cast it: CAST(x AS BIGINT)." else None)
                | ScalarExpr.Literal(LiteralValue.Int32 n) -> lit (LiteralValue.Int64(int64 n))
                | _ -> (castTo binder argument.Span argument.Span v LogicalTypes.Int64 false).Expr
            let first, stop, step =
                match given |> List.map number with
                | [ stop ] -> lit (LiteralValue.Int64 0L), stop, lit (LiteralValue.Int64 1L)
                | [ first; stop ] -> first, stop, lit (LiteralValue.Int64 1L)
                | [ first; stop; step ] -> first, stop, step
                | _ -> failwith "[Samidare Bug] A series of no numbers."
            if step = lit (LiteralValue.Int64 0L) then
                fail binder (List.last series.Arguments).Span $"The step of {series.Name} is 0" (Some "Its numbers never come to the stop: a step is above 0, or below it to count down.")
            { IncludesStop = series.IncludesStop; First = first; Stop = stop; Step = step; Item = SqlSeriesItem.Number numberType }

    /// The dates of range(start, stop, INTERVAL ...) by their numbers: by days those from 1970-01-01, by months those from the start.
    and private seriesDates (binder: SqlBinder) (series: SqlSeries) (given: (SqlExpr * SqlValue) list) (hold: string -> ScalarExpr -> ScalarExpr) : SqlSeriesNumbers =
        let name = series.Name
        let written = $"{name}(DATE '2024-01-01', DATE '2024-12-31', INTERVAL 1 DAY)"
        match series.Type with
        | Some t -> fail binder t.Span $"The type := ... of {name} is that of whole numbers; of dates it gives dates" (Some "Leave it out, and cast the dates.")
        | None -> ()
        let first, stop, (stepExpr, step) =
            match given with
            | [ first; stop; step ] -> first, stop, step
            | _ -> fail binder (fst (List.last given)).Span $"{name} takes of dates a start, a stop and a step" (Some $"As in {written}.")
        let int64 (n: int64) = lit (LiteralValue.Int64 n)
        let noInt64 = lit (LiteralValue.Null LogicalTypes.Int64)
        // (A date that is known is a literal: the backend makes the rows of a series of those.)
        let date (what: string) (argument: SqlExpr, v: SqlValue) =
            match SqlTypes.classify v.Type with
            | SqlTypeClass.Null -> lit (LiteralValue.Null LogicalTypes.Date)
            | SqlTypeClass.Date -> (match constantDate v.Expr with Some known -> lit known | None -> hold what v.Expr)
            | SqlTypeClass.Instant
            | SqlTypeClass.Timestamp -> fail binder argument.Span $"{name} gives dates or whole numbers, no timestamps" (Some "Cast it: CAST(x AS DATE).")
            | _ -> fail binder argument.Span $"The {what} of {name} is a value of type {SqlTypes.display v.Type}, and beside it is a date or an interval" (Some $"As in {written}.")
        let first, stop = date "start" first, date "stop" stop
        let step, byMonths =
            match step.Expr with
            | _ when SqlTypes.isNull step.Type -> None, false
            | ScalarExpr.Literal(LiteralValue.TimeSpan by) when by.Ticks % TimeSpan.TicksPerDay = 0L -> Some(int64 (by.Ticks / TimeSpan.TicksPerDay)), false
            | ScalarExpr.Function(ScalarFunction.DtOffsetMonths, [ ScalarExpr.Literal(LiteralValue.Int32 n) ], _) -> Some(int64 (Operators.int64 n)), true
            | _ -> fail binder stepExpr.Span $"The step of {name} is an interval of days, months or years, written out" (Some "As in INTERVAL 1 MONTH, or INTERVAL '-7' DAY to count down.")
        if step = Some(int64 0L) then
            fail binder stepExpr.Span $"The step of {name} is 0" (Some "Its dates never come to the stop: a step is above 0, or below it to count down.")
        let wide (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.Int64, false)
        let numbers = { IncludesStop = series.IncludesStop; First = noInt64; Stop = noInt64; Step = defaultArg step (int64 1L); Item = SqlSeriesItem.Day }
        let isDown = match step with Some(ScalarExpr.Literal(LiteralValue.Int64 n)) -> n < 0L | _ -> false
        match first, stop with
        | ScalarExpr.Literal(LiteralValue.Null _), _
        | _, ScalarExpr.Literal(LiteralValue.Null _) -> numbers
        | _ when step.IsNone -> numbers
        | _ when not byMonths ->
            let days (d: ScalarExpr) = match d with ScalarExpr.Literal(LiteralValue.Date d) -> int64 (Operators.int64 (d.DayNumber - Kaminari.Sazanami.Text.IsoTemporal.UnixEpochDayNumber)) | _ -> wide (SqlFunctions.daysOf d)
            { numbers with First = days first; Stop = days stop }
        | _ ->
            // The last number is that of the months between the two months, or one before it where the date so many months from the start is past the stop.
            let last =
                match first, stop with
                | ScalarExpr.Literal(LiteralValue.Date a), ScalarExpr.Literal(LiteralValue.Date b) ->
                    let months = 12 * (b.Year - a.Year) + b.Month - a.Month
                    let reached = a.AddMonths months
                    let isPast = (if isDown then reached < b else reached > b) || (not series.IncludesStop && reached = b)
                    int64 (Operators.int64 (if not isPast then months elif isDown then months + 1 else months - 1))
                | _ ->
                    let monthsOf (d: ScalarExpr) =
                        let part (f: ScalarFunction) = wide (SqlFunctions.datePart f d)
                        ScalarExpr.Binary(BinaryOp.Add, ScalarExpr.Binary(BinaryOp.Multiply, part ScalarFunction.DtYear, int64 12L), part ScalarFunction.DtMonth)
                    let months = hold "months" (ScalarExpr.Binary(BinaryOp.Subtract, monthsOf stop, monthsOf first))
                    let reached = ScalarExpr.Function(ScalarFunction.DtOffsetMonths, [ first; ScalarExpr.Cast(months, LogicalTypes.Int32, false) ], LogicalTypes.Date)
                    let past = match isDown, series.IncludesStop with | false, true -> BinaryOp.Gt | false, false -> BinaryOp.GtEq | true, true -> BinaryOp.Lt | true, false -> BinaryOp.LtEq
                    ScalarExpr.Conditional(ScalarExpr.Binary(past, reached, stop), ScalarExpr.Binary((if isDown then BinaryOp.Add else BinaryOp.Subtract), months, int64 1L), months)
            { numbers with IncludesStop = true; First = int64 0L; Stop = last; Item = SqlSeriesItem.MonthsFrom first }

    /// The type of the numbers of range or generate_series: an integer type.
    and private seriesType (binder: SqlBinder) (series: SqlSeries) : LogicalType =
        match series.Type with
        | None -> LogicalTypes.Int64
        | Some written ->
            match SqlTypes.ofTypeName written with
            | Some known when (SeriesSource.Bounds known).IsSome -> known
            | _ -> fail binder written.Span $"The numbers of {series.Name} are of an integer type" (Some "type := INTEGER, or TINYINT, SMALLINT, BIGINT and those without a sign.")

    /// `list_zip(a, b, ...)`, which the parser gives as a struct of the lists by their names: structs of their first items, of their second ones, ..., as many as
    /// the longest list has, or with TRUE behind them as the shortest. Lists that are all NULL give a list without items.
    and private zip (binder: SqlBinder) (call: SqlFunctionCall) : SqlValue =
        let lists, shortest =
            match call.Arguments with
            | [ { Kind = SqlExprKind.StructLiteral lists } ] -> lists, false
            | [ { Kind = SqlExprKind.StructLiteral lists }; { Kind = SqlExprKind.Literal(SqlLiteral.Boolean shortest) } ] -> lists, shortest
            | _ -> failwith "[Samidare Bug] list_zip() without its lists."
        let fields =
            lists
            |> List.map (fun (name, e) ->
                let v = ofAnySize (bind binder e)
                match SqlTypes.classify v.Type with
                | SqlTypeClass.List item when not (SqlTypes.isNull item) -> name.Text, v.Expr, item
                | SqlTypeClass.List _
                | SqlTypeClass.Null -> fail binder e.Span "list_zip() needs to know the type of each list's items" (Some "Give it one: CAST(NULL AS INTEGER[]), CAST([] AS INTEGER[]).")
                | _ -> fail binder e.Span $"list_zip() takes lists, not {SqlTypes.display v.Type}" (Some "Behind the lists it takes TRUE or FALSE, written out: whether it ends with the shortest list."))
        let zipped = zipped shortest fields
        let item = match SqlTypes.classify zipped.Type with SqlTypeClass.List item -> item | t -> failwith $"[Samidare Bug] list_zip() gives {t}."
        value (ScalarExpr.Coalesce [ zipped.Expr; lit (LiteralValue.EmptyList item) ]) zipped.Type

    /// What a function says of two lists of numbers taken as vectors: of FLOAT items both a FLOAT, else a DOUBLE. NULL for a NULL list; two lists of
    /// different lengths and a NULL item fail the query. `shown` is what is written, `measure` the function's name without what it is a function of.
    and private ofVectors (binder: SqlBinder) (shown: string) (measure: string) (arguments: SqlExpr list) : SqlValue =
        let vectors = bindTogether binder "measure" arguments
        let itemOf (e: SqlExpr) (v: SqlValue) =
            match SqlTypes.classify v.Type with
            | SqlTypeClass.Null -> None
            | SqlTypeClass.List item when SqlTypes.isNumeric item || SqlTypes.isNull item -> Some item
            | _ -> fail binder e.Span $"{shown} takes two lists of numbers, not {SqlTypes.display v.Type}" (if shown.StartsWith '<' then None else Some "A vector is a list of FLOAT or DOUBLE items: FLOAT[3], DOUBLE[].")
        let items = List.map2 itemOf arguments vectors
        let isFloat (item: LogicalType option) = match item |> Option.map SqlTypes.classify with None | Some(SqlTypeClass.Floating 32) -> true | _ -> false
        let t = if items |> List.exists Option.isSome && items |> List.forall isFloat then LogicalTypes.Float32 else LogicalTypes.Float64
        match vectors |> List.map (fun v -> SqlTypes.fixedSize v.Type) with
        | [ Some x; Some y ] when x <> y ->
            fail binder arguments.[1].Span $"{shown} takes two vectors of one length, not of {x} items and of {y}" None
        | _ -> ()
        if items |> List.exists Option.isNone then nullOf t
        else
            let lists = List.map2 (fun (e: SqlExpr) v -> (convert binder e.Span v (LogicalType.ListOf t)).Expr) arguments vectors
            let measured metric = ScalarExprOps.vectorDistance metric t ScalarExprOps.unguarded lists.[0] lists.[1]
            let expr =
                match measure with
                | "distance" -> measured VectorMetric.Euclidean
                | "cosine_similarity" -> measured VectorMetric.CosineSimilarity
                | "cosine_distance" ->
                    let one = lit (if t = LogicalTypes.Float32 then LiteralValue.Float32 1.0f else LiteralValue.Float64 1.0)
                    ScalarExpr.Binary(BinaryOp.Subtract, one, measured VectorMetric.CosineSimilarity)
                | "inner_product" | "dot_product" -> measured VectorMetric.InnerProduct
                | _ -> ScalarExpr.Unary(UnaryOp.Negate, measured VectorMetric.InnerProduct)
            value expr t

    /// A call of a function of the catalog.
    and private catalogFunction (binder: SqlBinder) (span: SqlSpan) (name: string) (called: SqlFunction) (arguments: SqlExpr list) : SqlValue =
        if arguments.Length <> called.Parameters.Length then
            fail binder span $"{name}() takes {called.Parameters.Length} argument(s), not {arguments.Length}" None
        // A list of the group's rows, `list(s)`, or of objects made there, as one of just what the parameter's objects have, by their names: no more of a row is held.
        let trimmed (parameter: SqlFunctionParameter) (argument: SqlExpr) =
            match argument.Kind, parameter.Type |> Option.map SqlTypes.classify with
            | SqlExprKind.Function({ Arguments = [ item ]; Distinct = false } as call), Some(SqlTypeClass.List t) when (match functionName call with Some("list" | "array_agg") -> true | _ -> false) ->
                let isRow, fields =
                    match rowFields { binder with Aggregates = SqlAggregates.Refused "" } item, item.Kind with
                    | Some row, _ -> true, row
                    | None, SqlExprKind.StructLiteral fields -> false, fields
                    | _ -> false, []
                match fields, SqlTypes.classify t with
                | _ :: _, SqlTypeClass.Struct members when isRow || fields.Length = members.Length ->
                    let read =
                        members
                        |> List.choose (fun (name, _) ->
                            SqlNames.fieldFor name (fields |> List.map (fun (f, _) -> f.Text))
                            |> Option.map (fun found -> let f, e = fields |> List.find (fun (f, _) -> f.Text = found) in { f with Text = name; Quoted = true }, e))
                    // (One that lacks a member is told of as it is written.)
                    if read.Length < members.Length then argument
                    else { argument with Kind = SqlExprKind.Function { call with Arguments = [ { item with Kind = SqlExprKind.StructLiteral read } ] } }
                | _ -> argument
            | _ -> argument
        let given (i: int) (parameter: SqlFunctionParameter) (argument: SqlExpr) =
            let argument = trimmed parameter argument
            match parameter.Type with
            | None -> let v = bind binder argument in v.Expr, v.Type
            | Some t ->
                let v = if isUntyped argument && (SqlTypes.classify t).IsList then typedAs (fun _ _ -> bind binder argument) t argument else bind binder argument
                let expr = givenTo binder argument.Span $"argument {i + 1} of {name}()" parameter.Names t v
                // (What was taken as it is may be another decimal, or lists of those.)
                expr, (if expr = v.Expr then v.Type else t)
        match called.Call(List.mapi2 given called.Parameters arguments) with
        | Ok(expr, t) -> value expr t
        | Error(reason, hint) -> fail binder span $"{name}() {reason}" hint

    /// A value as a parameter of the catalog's functions takes it: of the type `t`, or of one whose values that holds as SQL has it (an INTEGER for a DOUBLE), and
    /// a literal read as one (`'2024-01-31'` for a DATE). The items of a list alike, and the fields of a struct, which are found by their names. Another is not
    /// converted unasked. `what`: what it is, for the messages.
    and private givenTo (binder: SqlBinder) (span: SqlSpan) (what: string) (names: EnumMapping option) (t: LogicalType) (v: SqlValue) : ScalarExpr =
        let isLiteral = match v.Expr with ScalarExpr.Literal _ -> true | _ -> false
        let converted (t: LogicalType) = (convert binder span v t).Expr
        let sentence = $"{Char.ToUpperInvariant what.[0]}{what.Substring 1}"
        match SqlTypes.classify v.Type, SqlTypes.classify t with
        | SqlTypeClass.Null, _ -> lit (LiteralValue.Null t)
        | SqlTypeClass.List _, SqlTypeClass.List item ->
            let list = ofAnySize v
            let own = match SqlTypes.classify list.Type with SqlTypeClass.List own -> own | _ -> item
            match list.Expr, givenTo binder span $"an item of {what}" names item (value (ScalarExpr.Column "") own) with
            | ScalarExpr.Literal(LiteralValue.EmptyList _), _ -> lit (LiteralValue.EmptyList item)
            | list, ScalarExpr.Column "" -> list
            | list, each -> ScalarExpr.Function(ScalarFunction.ListEval, [ list; each ], LogicalType.ListOf item)
        | SqlTypeClass.Struct own, SqlTypeClass.Struct fields ->
            let found =
                fields
                |> List.map (fun (name, _) ->
                    match SqlNames.fieldFor name (List.map fst own) with
                    | Some field -> field
                    | None ->
                        let written = fields |> List.map (fun (n, _) -> $"'{n}': ...") |> String.concat ", "
                        fail binder span $"{sentence} has no field {name}" (Some $"It is made of its members: {{{written}}}."))
            let fieldOf (name: string) (t: LogicalType) (field: SqlValue) = givenTo binder span $"field {name} of {what}" None t field
            // (As it is, where it has just those fields, each of the type.)
            let isSame = List.map fst own = List.map fst fields && List.forall2 (fun (n, x) (_, y) -> fieldOf n y (value (ScalarExpr.Column n) x) = ScalarExpr.Column n) own fields
            if isSame then v.Expr
            else
                let source = List.zip (List.map fst fields) found |> dict
                structsAs own fields (fun read (name, t) -> fieldOf name t (read |> List.find (fun (n, _) -> n = source.[name]) |> snd)) v.Expr
        | SqlTypeClass.String, _ when names.IsSome -> ScalarExpr.EnumConvert(EnumConversion.ToValue, v.Expr, names.Value)
        | given, taken when given = taken -> v.Expr
        | SqlTypeClass.Decimal _, SqlTypeClass.Decimal _ -> v.Expr
        | SqlTypeClass.Integer(bits, signed), SqlTypeClass.Decimal _ -> converted (SqlTypes.decimal (SqlTypes.integerDecimal bits signed))
        | (SqlTypeClass.Integer _ | SqlTypeClass.Decimal _), _ when (widenLiteral v.Expr t).IsSome -> converted t
        // (Which SQL has meet a REAL in a DOUBLE, for those it does not hold.)
        | SqlTypeClass.Integer(bits, _), SqlTypeClass.Floating 32 when bits <= 16 -> converted t
        | given, taken when (given <> SqlTypeClass.String || isLiteral) && (SqlTypes.common v.Type t |> Option.exists (fun t -> SqlTypes.classify t = taken)) -> converted t
        | given, taken ->
            let shown = if names.IsNone then SqlTypes.display t else $"{SqlTypes.display LogicalTypes.String} or {SqlTypes.display t}"
            let hint =
                match given, taken with
                | SqlTypeClass.List _, _ -> "It takes one value."
                | _, SqlTypeClass.List _ -> "The values of a group are list(...), in an order list(... ORDER BY ...)."
                | _, SqlTypeClass.Struct fields ->
                    let written = fields |> List.map (fun (n, _) -> $"'{n}': ...") |> String.concat ", "
                    $"An object is made of its members: {{{written}}}."
                | _ -> $"Convert it with CAST(... AS {SqlTypes.display (if names.IsSome then LogicalTypes.String else t)})."
            fail binder span $"{sentence} is of type {shown}, not {SqlTypes.display v.Type}" (Some hint)

    and private scalarFunction (binder: SqlBinder) (span: SqlSpan) (name: string) (call: SqlFunctionCall) : SqlValue =
        if call.Distinct then fail binder span $"DISTINCT is for aggregates, not {name}()" None
        if call.Star then fail binder span $"{name}(*) is not a function call; only count(*) is" None
        match binder.Catalog.FindFunction name with
        | Some called when called.Scans ->
            fail binder span $"{name}() goes from row to row, and needs a window to say which come after which" (Some $"Write {name}(...) OVER (PARTITION BY ... ORDER BY ...).")
        | Some called -> catalogFunction binder span name called call.Arguments
        | None ->
        if name.EndsWith "reduce" && itemNames.Contains name then reduced binder span name call
        elif itemNames.Contains name then ofItems binder span name call
        elif name = "list_zip" || name = "array_zip" then zip binder call
        elif name = "unnest" then
            let refuse (where: string) = fail binder span $"UNNEST is not allowed {where}" (Some "Unnest in FROM, or in the SELECT of a query in FROM, and read the column of the items.")
            match binder.WindowsRefused, binder.Unnests, call.Arguments with
            | Some where, _, _
            | None, SqlUnnests.Refused where, _ -> refuse where
            | None, SqlUnnests.Items itemOf, [ list ] ->
                let bound = ofAnySize (bind { binder with Unnests = SqlUnnests.Refused "inside another UNNEST" } list)
                unnestedItem binder list.Span bound |> ignore
                itemOf bound
            | _, _, second :: _ -> fail binder second.Span "UNNEST in SELECT takes one list" (Some "Lists unnested beside each other lie side by side: SELECT unnest(a), unnest(b).")
            | _ -> fail binder span "UNNEST takes a list" None
        elif vectorNames.Contains name then
            if call.Arguments.Length <> 2 then fail binder span $"{name}() takes 2 argument(s), not {call.Arguments.Length}" None
            ofVectors binder $"{name}()" (name.Substring(name.IndexOf '_' + 1)) call.Arguments
        else
        // (Values that only meet, or are asked for by a key or a number, keep their type; one without items takes the others'.)
        let args =
            match name with
            | "coalesce" | "ifnull" -> bindTogether binder $"combine {name}() arguments of" call.Arguments
            | "list_concat" | "array_concat" | "list_cat" | "array_cat" -> bindTogether binder "concatenate" call.Arguments
            | "list_intersect" | "array_intersect" | "list_has_any" | "array_has_any" | "list_has_all" | "array_has_all" -> bindTogether binder "compare the items of" call.Arguments
            | "nullif" | "map" | "typeof" -> call.Arguments |> List.map (bind binder)
            // (`x -> x + 1` where no function of an item is taken reads as JSON of a column x.)
            | "json_extract" when call.Name.Head.Span.Length = 2 && call.Arguments.Head.Kind.IsColumn ->
                try call.Arguments |> List.map (bind binder)
                with :? SqlException as e when e.Span = call.Arguments.Head.Span ->
                    raise (SqlException(e.Reason, binder.Text, e.Span, Some "-> takes a value out of a JSON text. A function of each item (x -> ...) stands as the second argument of list_transform and list_filter alone."))
            | _ -> call.Arguments |> List.map (bind binder >> ofAnySize)
        let arity (counts: int list) =
            if not (counts |> List.contains args.Length) then
                let expected = String.Join(" or ", counts)
                fail binder span $"{name}() takes {expected} argument(s), not {args.Length}" None
        let integerLiteral (i: int) =
            match args.[i].Expr with
            | ScalarExpr.Literal(LiteralValue.Int32 n) -> n
            | _ -> fail binder call.Arguments.[i].Span $"Argument {i + 1} of {name}() must be a whole number written as a literal" None
        let textArg (i: int) : ScalarExpr =
            match SqlTypes.classify args.[i].Type with
            | SqlTypeClass.String -> args.[i].Expr
            | SqlTypeClass.Null -> lit (LiteralValue.Null LogicalTypes.String)
            | _ -> fail binder call.Arguments.[i].Span $"Argument {i + 1} of {name}() is text, not a value of type {SqlTypes.display args.[i].Type}" (Some "Convert it with CAST(... AS VARCHAR).")
        let stringLiteral (i: int) : string =
            match args.[i].Expr with
            | ScalarExpr.Literal(LiteralValue.String s) -> s
            | _ -> fail binder call.Arguments.[i].Span $"Argument {i + 1} of {name}() must be text written as a literal" None
        /// A number as a DOUBLE.
        let doubleArg (i: int) : ScalarExpr =
            expectNumeric binder call.Arguments.[i].Span $"{name}()" args.[i]
            match SqlTypes.classify args.[i].Type with
            | SqlTypeClass.Floating 64 -> args.[i].Expr
            | _ -> ScalarExpr.Cast(args.[i].Expr, LogicalTypes.Float64, false)
        let fn (f: ScalarFunction) (arguments: ScalarExpr list) (t: LogicalType) = ScalarExpr.Function(f, arguments, t)
        /// The item type of an argument that is a list.
        let listArg (i: int) : LogicalType =
            match SqlTypes.classify args.[i].Type with
            | SqlTypeClass.List itemType -> itemType
            | _ -> fail binder call.Arguments.[i].Span $"Argument {i + 1} of {name}() is a list, not a value of type {SqlTypes.display args.[i].Type}" None
        /// The bytes of a BLOB, or of a text in UTF-8.
        let bytesArg (i: int) : ScalarExpr =
            match SqlTypes.classify args.[i].Type with
            | SqlTypeClass.Blob -> args.[i].Expr
            | SqlTypeClass.String
            | SqlTypeClass.Null -> ScalarExpr.Cast(textArg i, LogicalTypes.Binary, false)
            | _ -> fail binder call.Arguments.[i].Span $"Argument {i + 1} of {name}() is text or a BLOB, not a value of type {SqlTypes.display args.[i].Type}" (Some "Convert it with CAST(... AS VARCHAR).")
        let str (s: string) = lit (LiteralValue.String s)
        let text (e: ScalarExpr) = value e LogicalTypes.String
        let double (e: ScalarExpr) = value e LogicalTypes.Float64
        match name with
        | "trim"
        | "ltrim"
        | "rtrim" ->
            // Spaces are trimmed, or the characters of the second argument.
            arity [ 1; 2 ]
            let s = textArg 0
            let characters = if args.Length = 2 then stringLiteral 1 else " "
            let f =
                match name with
                | "trim" -> ScalarFunction.Strip
                | "ltrim" -> ScalarFunction.StripStart
                | _ -> ScalarFunction.StripEnd
            if characters = "" then text s else text (fn f [ s; str characters ] LogicalTypes.String)
        | "replace" ->
            arity [ 3 ]
            match args.[1].Expr with
            | ScalarExpr.Literal(LiteralValue.String "") -> text (textArg 0)
            | _ -> text (fn ScalarFunction.ReplaceAll [ textArg 0; textArg 1; textArg 2; lit (LiteralValue.Bool true) ] LogicalTypes.String)
        | "repeat" ->
            // So many times: the empty text for 0 and below.
            arity [ 2 ]
            text (fn ScalarFunction.StrRepeat [ textArg 0; whole binder call.Arguments.[1].Span "The count of repeat()" args.[1] ] LogicalTypes.String)
        | "chr" ->
            // The character with a number of Unicode's: one that has none fails the query.
            arity [ 1 ]
            let code = whole binder call.Arguments.[0].Span "The number of chr()" args.[0]
            let message = "chr() takes the number of a character of Unicode, not {}: 0 to 1114111 (0x10FFFF), without the surrogates (55296 to 57343)"
            text (fn (ScalarFunction.RequirePresent message) [ fn ScalarFunction.TextOfCodePoint [ code ] LogicalTypes.String; code; ScalarExprOps.unguarded ] LogicalTypes.String)
        | "ascii"
        | "unicode"
        | "ord" ->
            // The number of the first character, whatever it is: of the empty text 0 (ascii), or -1.
            arity [ 1 ]
            let s = textArg 0
            let none = lit (LiteralValue.Int32(if name = "ascii" then 0 else -1))
            value (ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Eq, s, str ""), none, fn ScalarFunction.CodePoint [ s ] LogicalTypes.Int32)) LogicalTypes.Int32
        | "normalize"
        | "is_normalized"
        | "nfc_normalize" ->
            // In a normalization form of Unicode's, NFC where none is named: NORMALIZE(x, NFKC), x IS NFKC NORMALIZED.
            arity (if name = "nfc_normalize" then [ 1 ] else [ 1; 2 ])
            let form =
                match (if args.Length = 2 then (stringLiteral 1).ToUpperInvariant() else "NFC") with
                | "NFC" -> System.Text.NormalizationForm.FormC
                | "NFD" -> System.Text.NormalizationForm.FormD
                | "NFKC" -> System.Text.NormalizationForm.FormKC
                | "NFKD" -> System.Text.NormalizationForm.FormKD
                | other -> fail binder call.Arguments.[1].Span $"'{other}' is no normalization form" (Some "The forms are NFC, NFD, NFKC and NFKD: NORMALIZE(x, NFKC).")
            if name = "is_normalized" then value (fn (ScalarFunction.IsNormalized form) [ textArg 0 ] LogicalTypes.Boolean) LogicalTypes.Boolean
            else text (fn (ScalarFunction.Normalize form) [ textArg 0 ] LogicalTypes.String)
        | "translate" ->
            arity [ 3 ]
            text (fn ScalarFunction.StrTranslate [ textArg 0; str (stringLiteral 1); str (stringLiteral 2) ] LogicalTypes.String)
        | "md5"
        | "sha1"
        | "sha256" ->
            // In hexadecimal digits, in lower case.
            arity [ 1 ]
            let algorithm = match name with "md5" -> DigestAlgorithm.Md5 | "sha1" -> DigestAlgorithm.Sha1 | _ -> DigestAlgorithm.Sha256
            text (fn ScalarFunction.HexEncode [ fn (ScalarFunction.Digest algorithm) [ bytesArg 0 ] LogicalTypes.Binary ] LogicalTypes.String)
        | "hex"
        | "to_hex" ->
            // Digits in upper case: of a text's or a BLOB's bytes two each, of a whole number without zeros before them (one below 0 in 64 bits).
            arity [ 1 ]
            match SqlTypes.classify args.[0].Type with
            | SqlTypeClass.Integer(64, false) -> text (fn (ScalarFunction.IntegerHex true) [ args.[0].Expr ] LogicalTypes.String)
            | SqlTypeClass.Integer _ -> text (fn (ScalarFunction.IntegerHex true) [ ScalarExpr.Cast(args.[0].Expr, LogicalTypes.Int64, true) ] LogicalTypes.String)
            | _ -> text (fn ScalarFunction.ToUpper [ fn ScalarFunction.HexEncode [ bytesArg 0 ] LogicalTypes.String ] LogicalTypes.String)
        | "unhex"
        | "from_hex"
        | "from_base64" ->
            arity [ 1 ]
            let s = textArg 0
            let read, what =
                if name = "from_base64" then fn ScalarFunction.Base64Decode [ s ] LogicalTypes.Binary, "no Base64 (four characters for three bytes, filled up with =)"
                else
                    // (With a digit too few the first byte has one alone.)
                    let isOdd = ScalarExpr.Binary(BinaryOp.Eq, ScalarExpr.Binary(BinaryOp.Modulo, ScalarExpr.Cast(fn ScalarFunction.LenBytes [ s ] LogicalTypes.UInt32, LogicalTypes.Int64, false), lit (LiteralValue.Int64 2L)), lit (LiteralValue.Int64 1L))
                    let digits = ScalarExpr.Conditional(isOdd, ScalarExpr.Binary(BinaryOp.StringConcat, str "0", s), s)
                    fn ScalarFunction.HexDecode [ digits ] LogicalTypes.Binary, "not made of hexadecimal digits alone"
            value (fn (ScalarFunction.RequirePresent $"{name}('{{}}'): the text is {what}") [ read; s; ScalarExprOps.unguarded ] LogicalTypes.Binary) LogicalTypes.Binary
        | "to_base64"
        | "base64" ->
            arity [ 1 ]
            text (fn ScalarFunction.Base64Encode [ bytesArg 0 ] LogicalTypes.String)
        | "encode" ->
            // The bytes of a text, in UTF-8, and back.
            arity [ 1 ]
            value (ScalarExpr.Cast(textArg 0, LogicalTypes.Binary, false)) LogicalTypes.Binary
        | "decode" ->
            arity [ 1 ]
            match SqlTypes.classify args.[0].Type with
            | SqlTypeClass.Blob ->
                let bytes = args.[0].Expr
                let shown = fn ScalarFunction.ToUpper [ fn ScalarFunction.HexEncode [ bytes ] LogicalTypes.String ] LogicalTypes.String
                text (fn (ScalarFunction.RequirePresent "decode(): the bytes {} are no text in UTF-8") [ ScalarExpr.Cast(bytes, LogicalTypes.String, false); shown; ScalarExprOps.unguarded ] LogicalTypes.String)
            | SqlTypeClass.Null -> nullOf LogicalTypes.String
            | _ -> fail binder call.Arguments.[0].Span $"decode() takes a BLOB, not a value of type {SqlTypes.display args.[0].Type}" (Some "encode(x) makes one of a text, unhex(x) of hexadecimal digits.")
        | "levenshtein"
        | "editdist3" ->
            // Counted in characters (DuckDB counts bytes: levenshtein('é', 'e') is 2 there).
            arity [ 2 ]
            value (fn ScalarFunction.EditDistance [ textArg 0; textArg 1 ] LogicalTypes.Int64) LogicalTypes.Int64
        | "hash" ->
            // A function of our own: other numbers than DuckDB's.
            if args.IsEmpty then fail binder span "hash() takes the values to hash, one or more" None
            let hashed =
                List.map2 (fun (e: SqlExpr) (v: SqlValue) ->
                    match SqlTypes.classify v.Type with
                    | SqlTypeClass.List _ | SqlTypeClass.Map _ | SqlTypeClass.Struct _ | SqlTypeClass.Other ->
                        fail binder e.Span $"hash() takes no value of type {SqlTypes.display v.Type}" (Some "Hash what it is made of: hash(s.a, s.b).")
                    | _ -> v.Expr) call.Arguments args
            value (fn ScalarFunction.HashValues hashed LogicalTypes.UInt64) LogicalTypes.UInt64
        | "typeof" ->
            arity [ 1 ]
            text (str (SqlTypes.nameOf args.[0].Type))
        | "strpos"
        | "instr" ->
            arity [ 2 ]
            positionOf (textArg 0) (textArg 1)
        | "lpad"
        | "rpad" ->
            arity [ 2; 3 ]
            let s = textArg 0
            let n = integerLiteral 1
            let pad = if args.Length = 3 then stringLiteral 2 else " "
            if pad.Length <> 1 then fail binder call.Arguments.[2].Span $"{name}() pads with one character, not with '{pad}'" None
            text (SqlFunctions.padded (name = "lpad") s (max 0 n) pad)
        | "reverse" ->
            arity [ 1 ]
            text (fn ScalarFunction.Reverse [ textArg 0 ] LogicalTypes.String)
        | "starts_with"
        | "ends_with"
        | "prefix"
        | "suffix" ->
            arity [ 2 ]
            value (fn (if name = "starts_with" || name = "prefix" then ScalarFunction.StartsWith else ScalarFunction.EndsWith) [ textArg 0; textArg 1 ] LogicalTypes.Boolean) LogicalTypes.Boolean
        | "contains" ->
            arity [ 2 ]
            value (fn ScalarFunction.StrContains [ textArg 0; textArg 1; lit (LiteralValue.Bool true) ] LogicalTypes.Boolean) LogicalTypes.Boolean
        | "concat_ws" ->
            if args.Length < 2 then fail binder span "concat_ws() takes a separator and at least one text" None
            let separator = stringLiteral 0
            text (SqlFunctions.joinedSkippingNulls separator (List.map2 (fun e v -> (asText binder e v).Expr) call.Arguments.Tail args.Tail))
        | "split_part" ->
            // The n-th part, below 0 from the last; one the text does not have is the empty text.
            arity [ 3 ]
            text (fn ScalarFunction.SplitPart [ textArg 0; textArg 1; whole binder call.Arguments.[2].Span "The part of split_part()" args.[2] ] LogicalTypes.String)
        | "substring_index" ->
            // MySQL's: the text before the n-th separator, or behind the n-th from the end.
            arity [ 3 ]
            text (fn ScalarFunction.SubstringIndex [ textArg 0; textArg 1; whole binder call.Arguments.[2].Span "The count of substring_index()" args.[2] ] LogicalTypes.String)
        | "string_split"
        | "str_split"
        | "split"
        | "string_to_array" ->
            // The parts between a separator (no pattern), or each character where it is the empty text.
            arity [ 2 ]
            let t = LogicalType.ListOf LogicalTypes.String
            value (fn ScalarFunction.StrSplit [ textArg 0; textArg 1; lit (LiteralValue.Bool true) ] t) t
        | "regexp_escape" ->
            arity [ 1 ]
            match args.[0].Expr with
            | ScalarExpr.Literal(LiteralValue.String s) -> text (str (Regex.Replace(s, @"[^\w\s]", @"\$0")))
            | _ -> fail binder call.Arguments.[0].Span "regexp_escape() takes a text written as a literal" None
        | _ when name.StartsWith("regexp_", StringComparison.Ordinal) || name.EndsWith("split_regex", StringComparison.Ordinal) -> byPattern binder span name call args (textArg 0)
        | "octet_length"
        | "strlen" ->
            arity [ 1 ]
            let of' = if name = "octet_length" && SqlTypes.classify args.[0].Type = SqlTypeClass.Blob then args.[0].Expr else textArg 0
            value (ScalarExpr.Cast(fn ScalarFunction.LenBytes [ of' ] LogicalTypes.UInt32, LogicalTypes.Int64, false)) LogicalTypes.Int64
        | "ifnull" ->
            arity [ 2 ]
            let values, t = unifyAll binder (call.Arguments |> List.map (fun a -> a.Span)) "combine ifnull() arguments of" args
            value (ScalarExpr.Coalesce(values |> List.map (fun v -> v.Expr))) t
        | "greatest"
        | "least" ->
            if args.IsEmpty then fail binder span $"{name}() needs arguments" None
            let values, t = unifyAll binder (call.Arguments |> List.map (fun a -> a.Span)) $"compare {name}() arguments of" args
            expectOrdered binder span $"{name}()" t
            value (SqlFunctions.extreme (name = "greatest") (values |> List.map (fun v -> v.Expr))) t
        | "floor"
        | "ceil"
        | "ceiling"
        | "trunc" ->
            // A whole number of the value's own kind: a DOUBLE stays one, a DECIMAL(p, s) is a DECIMAL(p - s + 1, 0).
            arity [ 1 ]
            let x = args.[0]
            expectNumeric binder span $"{name}()" x
            match SqlTypes.classify x.Type with
            | SqlTypeClass.Floating _ ->
                let f =
                    match name with
                    | "floor" -> ScalarFunction.Floor
                    | "trunc" -> ScalarFunction.Truncate
                    | _ -> ScalarFunction.Ceil
                value (fn f [ x.Expr ] x.Type) x.Type
            | SqlTypeClass.Decimal(p, s) ->
                let down, t = SqlFunctions.wholeDecimal true x.Expr p s
                let up, _ = SqlFunctions.wholeDecimal false x.Expr p s
                match name with
                | "floor" -> value down t
                | "trunc" ->
                    let negative = ScalarExpr.Binary(BinaryOp.Lt, x.Expr, ScalarExpr.Cast(lit (LiteralValue.Decimal 0m), x.Type, false))
                    value (ScalarExpr.Conditional(negative, up, down)) t
                | _ -> value up t
            | _ -> x
        | "sign" ->
            // -1, 0 or 1 (NaN is above every number: 1).
            arity [ 1 ]
            let x = args.[0]
            expectNumeric binder span "sign()" x
            match SqlTypes.classify x.Type with
            | SqlTypeClass.Null -> nullOf LogicalTypes.Int32
            | _ ->
                let zero = ScalarExpr.Cast(lit (LiteralValue.Int32 0), x.Type, false)
                let int32 (n: int) = lit (LiteralValue.Int32 n)
                let test (op: BinaryOp) = ScalarExpr.Binary(op, x.Expr, zero)
                value
                    (ScalarExpr.Conditional(test BinaryOp.Gt, int32 1,
                        ScalarExpr.Conditional(test BinaryOp.Lt, int32 -1, ScalarExpr.Conditional(test BinaryOp.Eq, int32 0, lit (LiteralValue.Null LogicalTypes.Int32)))))
                    LogicalTypes.Int32
        | "mod" ->
            arity [ 2 ]
            arithmetic binder span SqlBinaryOp.Modulo args.[0] args.[1] call.Arguments.[0].Span call.Arguments.[1].Span
        | "xor" ->
            arity [ 2 ]
            ofBits binder span "xor" BinaryOp.Xor args.[0] args.[1] call.Arguments.[0].Span call.Arguments.[1].Span
        | "bit_count" ->
            // How many bits are set, of a negative number in its own width.
            arity [ 1 ]
            match SqlTypes.classify args.[0].Type with
            | SqlTypeClass.Null -> nullOf LogicalTypes.Int32
            | SqlTypeClass.Integer _ -> value (ScalarExpr.Cast(fn ScalarFunction.BitwiseCountOnes [ args.[0].Expr ] LogicalTypes.UInt32, LogicalTypes.Int32, false)) LogicalTypes.Int32
            | _ -> notOfBits binder call.Arguments.[0].Span "bit_count()" args.[0]
        | "sqrt" | "cbrt" | "exp" | "ln" | "log10" | "log2" | "sin" | "cos" | "tan" | "asin" | "acos" | "atan" | "sinh" | "cosh" | "tanh" | "degrees" | "radians" ->
            // Over DOUBLE values, as IEEE 754 has them: the root of a negative number is NaN, the logarithm of 0 -infinity.
            arity [ 1 ]
            let x = doubleArg 0
            let one (f: ScalarFunction) = double (fn f [ x ] LogicalTypes.Float64)
            let logarithm (b: float) = double (fn ScalarFunction.Log [ x; lit (LiteralValue.Float64 b) ] LogicalTypes.Float64)
            match name with
            | "sqrt" -> one ScalarFunction.Sqrt
            | "cbrt" -> one ScalarFunction.Cbrt
            | "exp" -> one ScalarFunction.Exp
            | "ln" -> one ScalarFunction.Log
            | "log10" -> logarithm 10.0
            | "log2" -> logarithm 2.0
            | "sin" -> one ScalarFunction.Sin
            | "cos" -> one ScalarFunction.Cos
            | "tan" -> one ScalarFunction.Tan
            | "asin" -> one ScalarFunction.Asin
            | "acos" -> one ScalarFunction.Acos
            | "atan" -> one ScalarFunction.Atan
            | "sinh" -> one ScalarFunction.Sinh
            | "cosh" -> one ScalarFunction.Cosh
            | "tanh" -> one ScalarFunction.Tanh
            | "degrees" -> double (ScalarExpr.Binary(BinaryOp.Multiply, x, lit (LiteralValue.Float64(180.0 / Math.PI))))
            | _ -> double (ScalarExpr.Binary(BinaryOp.Multiply, x, lit (LiteralValue.Float64(Math.PI / 180.0))))
        | "log" ->
            // log(x) is the logarithm to base 10; log(b, x) the one to base b (ISO).
            arity [ 1; 2 ]
            if args.Length = 1 then double (fn ScalarFunction.Log [ doubleArg 0; lit (LiteralValue.Float64 10.0) ] LogicalTypes.Float64)
            else double (fn ScalarFunction.Log [ doubleArg 1; doubleArg 0 ] LogicalTypes.Float64)
        | "power"
        | "pow" ->
            arity [ 2 ]
            double (fn ScalarFunction.Pow [ doubleArg 0; doubleArg 1 ] LogicalTypes.Float64)
        | "atan2" ->
            arity [ 2 ]
            double (fn ScalarFunction.Atan2 [ doubleArg 0; doubleArg 1 ] LogicalTypes.Float64)
        | "pi" ->
            arity [ 0 ]
            double (lit (LiteralValue.Float64 Math.PI))
        | "date_trunc" ->
            arity [ 2 ]
            dateTrunc binder call.Arguments.[0].Span call.Arguments.[1].Span ((stringLiteral 0).ToUpperInvariant()) args.[1]
        | "time_bucket"
        // (PostgreSQL's name, whose arguments come in the same order.)
        | "date_bin" ->
            arity [ 2; 3 ]
            timeBucket binder name (call.Arguments |> List.map _.Span) args
        | "date_part"
        | "datepart" ->
            arity [ 2 ]
            datePartOf binder call.Arguments.[0].Span call.Arguments.[1].Span $"{name}()" ((stringLiteral 0).ToUpperInvariant()) args.[1]
        | "year" | "quarter" | "month" | "day" | "dayofmonth" | "dayofweek" | "dayofyear" | "hour" | "minute" | "second"
        | "isodow" | "week" | "weekofyear" | "isoyear" | "yearweek" | "decade" | "century" | "millennium" | "millisecond" | "microsecond" | "epoch" ->
            arity [ 1 ]
            let field = if name = "dayofmonth" then "DAY" else name.ToUpperInvariant()
            datePartOf binder span call.Arguments.[0].Span $"{name}()" field args.[0]
        | "epoch_ms" ->
            // The milliseconds since 1970-01-01 00:00:00, a BIGINT; those begun before it are counted down.
            arity [ 1 ]
            match SqlTypes.classify args.[0].Type with
            | SqlTypeClass.Date
            | SqlTypeClass.Instant
            | SqlTypeClass.Timestamp ->
                let micros = ScalarExpr.Cast(ScalarExpr.Cast((utcClock args.[0]).Expr, LogicalTypes.Datetime, false), LogicalTypes.Int64, false)
                value (ScalarExpr.Binary(BinaryOp.FloorDivide, micros, lit (LiteralValue.Int64 1_000L))) LogicalTypes.Int64
            | SqlTypeClass.Time -> value (ScalarExpr.Binary(BinaryOp.TruncatedDivide, microsOfDay args.[0].Expr, lit (LiteralValue.Int64 1_000L))) LogicalTypes.Int64
            | SqlTypeClass.Null -> nullOf LogicalTypes.Int64
            | _ -> fail binder call.Arguments.[0].Span $"epoch_ms() takes a date, a time or a timestamp, not {SqlTypes.display args.[0].Type}" None
        | "strftime" ->
            // The text of a date (its midnight) or a timestamp by a format; the two in either order.
            arity [ 2 ]
            let at, format = match SqlTypes.classify args.[0].Type with SqlTypeClass.String -> 1, stringLiteral 0 | _ -> 0, stringLiteral 1
            let time =
                match SqlTypes.classify args.[at].Type with
                | SqlTypeClass.Date
                | SqlTypeClass.Null -> ScalarExpr.Cast(args.[at].Expr, LogicalTypes.Datetime, false)
                | SqlTypeClass.Timestamp -> args.[at].Expr
                | SqlTypeClass.Instant -> (local binder args.[at]).Expr
                | _ -> fail binder call.Arguments.[at].Span $"strftime() takes a date or a timestamp, not {SqlTypes.display args.[at].Type}" None
            // (An instant's offset is one for all rows where the zone has but one.)
            let offset, zone =
                if SqlTypes.classify args.[at].Type <> SqlTypeClass.Instant then Some "+00", Some ""
                else
                    let shown = binder.Zone
                    (if shown = "UTC" then Some "+00" elif shown.[0] = '+' || shown.[0] = '-' then Some(shown.Replace(":00", "")) else None), Some shown
            match SqlFunctions.chronoFormat offset zone format with
            | Error "%z" when offset.IsNone ->
                fail binder call.Arguments.[1 - at].Span $"strftime() does not write the offset of {binder.Zone}, which changes" (Some "As text an instant has it: CAST(ts AS VARCHAR).")
            | _ when format = "" -> fail binder call.Arguments.[1 - at].Span "The format of strftime() is empty" None
            | Error specifier ->
                fail binder call.Arguments.[1 - at].Span $"strftime() has no specifier '{specifier}'" (Some "Those there are: %Y %y %m %b %B %d %a %A %j %H %I %p %M %S %g %f %n %u %w %U %W %V %G %c %x %X %T %z %Z %%, and %-d and the like without zeros.")
            | Ok chrono when not (chrono.Contains '%') -> text (ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, time), lit (LiteralValue.Null LogicalTypes.String), str chrono))
            | Ok chrono -> text (fn (ScalarFunction.StrFTime chrono) [ time ] LogicalTypes.String)
        | "strptime"
        | "try_strptime" ->
            // The timestamp a text says by a format, or by the first of several that reads it: none fails the query, or is NULL.
            arity [ 2 ]
            let s = textArg 0
            let formats =
                match call.Arguments.[1].Kind with
                | SqlExprKind.ArrayLiteral(_ :: _ as items) when items |> List.forall (fun i -> match i.Kind with SqlExprKind.Literal(SqlLiteral.String _) -> true | _ -> false) ->
                    items |> List.choose (fun i -> match i.Kind with SqlExprKind.Literal(SqlLiteral.String s) -> Some s | _ -> None)
                | _ -> [ stringLiteral 1 ]
            let read (format: string) =
                try Kaminari.Sazanami.Text.TimeReader.Compile format |> ignore
                with :? FormatException as e -> fail binder call.Arguments.[1].Span e.Message None
                fn (ScalarFunction.StrPTime format) [ s ] LogicalTypes.Datetime
            let time = match formats |> List.map read with [ one ] -> one | several -> ScalarExpr.Coalesce several
            if name = "try_strptime" then value time LogicalTypes.Datetime
            else
                let shown = String.Join("' or '", formats).Replace("{}", "{ }")
                value (fn (ScalarFunction.RequirePresent $"The text '{{}}' is no date or time of the format '{shown}' (try_strptime gives NULL instead)") [ time; s; ScalarExprOps.unguarded ] LogicalTypes.Datetime) LogicalTypes.Datetime
        | "make_date" ->
            // The date of a year, a month and a day: one there is not fails the query.
            arity [ 3 ]
            let parts = List.init 3 (fun i -> whole binder call.Arguments.[i].Span $"Argument {i + 1} of make_date()" args.[i])
            let date = fn ScalarFunction.DtFromParts (parts |> List.map (fun p -> fn ScalarFunction.NarrowOrNull [ p ] LogicalTypes.Int32)) LogicalTypes.Date
            value (fn (ScalarFunction.RequirePresent "make_date({}, {}, {}): there is no such date from year 1 to 9999") (date :: parts @ [ ScalarExprOps.unguarded ]) LogicalTypes.Date) LogicalTypes.Date
        | "timezone" ->
            // An instant as what the clocks of a zone show, a time without a zone as the instant they show it at: `ts AT TIME ZONE 'zone'`.
            arity [ 2 ]
            let zone = zoneNamed binder call.Arguments.[0].Span args.[0]
            match SqlTypes.classify args.[1].Type with
            | SqlTypeClass.Instant -> value (inZone zone args.[1].Expr) LogicalTypes.Datetime
            | SqlTypeClass.Date
            | SqlTypeClass.Timestamp -> value (fromZone zone args.[1].Type args.[1].Expr) LogicalTypes.DatetimeUtc
            | SqlTypeClass.Null -> nullOf LogicalTypes.DatetimeUtc
            | _ -> fail binder call.Arguments.[1].Span $"AT TIME ZONE takes a timestamp, not {SqlTypes.display args.[1].Type}" (Some "Cast it: x::TIMESTAMP, or x::TIMESTAMPTZ where it has an offset.")
        | "now"
        | "current_timestamp"
        | "transaction_timestamp"
        | "today"
        | "current_date"
        | "localtimestamp"
        | "localtime"
        | "current_time" ->
            arity [ 0 ]
            clock binder name
        | "to_timestamp" ->
            // The instant so many seconds after 1970-01-01 00:00 UTC, to the microsecond.
            arity [ 1 ]
            expectNumeric binder call.Arguments.[0].Span "to_timestamp()" args.[0]
            let million = lit (LiteralValue.Int64 1_000_000L)
            let micros =
                if SqlTypes.isInteger args.[0].Type then ScalarExpr.Binary(BinaryOp.Multiply, whole binder call.Arguments.[0].Span "The seconds" args.[0], million)
                else ScalarExpr.Cast(fn (ScalarFunction.Round RoundMode.HalfToEven) [ ScalarExpr.Binary(BinaryOp.Multiply, doubleArg 0, lit (LiteralValue.Float64 1_000_000.0)) ] LogicalTypes.Float64, LogicalTypes.Int64, false)
            value (ScalarExpr.Cast(micros, LogicalTypes.DatetimeUtc, false)) LogicalTypes.DatetimeUtc
        | "format"
        | "printf" ->
            if args.IsEmpty then fail binder span $"{name}() takes a format and the values it writes" (Some(if name = "format" then "format('{}: {:.2f}', name, price)" else "printf('%s: %.2f', name, price)"))
            formatted binder span name (call.Arguments |> List.map (fun a -> a.Span)) (stringLiteral 0) args.Tail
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
        | "random" ->
            // Another one for each row, and for each place it is written at.
            if not args.IsEmpty then fail binder span "random() takes no arguments" (Some "Numbers that come again are hash(id, 42) % 100: the same for a row each time.")
            value (fn (ScalarFunction.RandomNumber(Threading.Interlocked.Increment(&SqlRandom.places))) [] LogicalTypes.Float64) LogicalTypes.Float64
        | "gen_random_uuid"
        | "uuid" ->
            // Another one for each row, and for each place it is written at.
            arity [ 0 ]
            value (fn (ScalarFunction.RandomUuid(Threading.Interlocked.Increment(&SqlRandom.places))) [] LogicalTypes.Uuid) LogicalTypes.Uuid
        | "make_time"
        | "make_timestamp" ->
            // The time of an hour, a minute and the seconds, whole or not; the timestamp of a year, a month and a day before them.
            let isTime = name = "make_time"
            arity [ (if isTime then 3 else 6) ]
            let parts = List.init (if isTime then 2 else 5) (fun i -> whole binder call.Arguments.[i].Span $"Argument {i + 1} of {name}()" args.[i])
            let seconds = doubleArg parts.Length
            let hour, minute = parts.[parts.Length - 2], parts.[parts.Length - 1]
            let long (v: int64) = lit (LiteralValue.Int64 v)
            let bin (op: BinaryOp) (a: ScalarExpr) (b: ScalarExpr) = ScalarExpr.Binary(op, a, b)
            let within (e: ScalarExpr) (zero: ScalarExpr) (limit: ScalarExpr) = bin BinaryOp.And (bin BinaryOp.GtEq e zero) (bin BinaryOp.Lt e limit)
            let isClock =
                bin BinaryOp.And (within hour (long 0L) (long 24L))
                    (bin BinaryOp.And (within minute (long 0L) (long 60L)) (within seconds (lit (LiteralValue.Float64 0.0)) (lit (LiteralValue.Float64 60.0))))
            let micros = ScalarExpr.Cast(fn (ScalarFunction.Round RoundMode.HalfToEven) [ bin BinaryOp.Multiply seconds (lit (LiteralValue.Float64 1_000_000.0)) ] LogicalTypes.Float64, LogicalTypes.Int64, false)
            let ofDay = bin BinaryOp.Add (bin BinaryOp.Add (bin BinaryOp.Multiply hour (long 3_600_000_000L)) (bin BinaryOp.Multiply minute (long 60_000_000L))) micros
            if isTime then
                // (59.9999999 seconds are rounded to the next minute, and that of 23:59 is no time of the day.)
                let isInDay = bin BinaryOp.And isClock (bin BinaryOp.Lt ofDay (long (NanosPerDay / 1_000L)))
                let time = ScalarExpr.Conditional(isInDay, ScalarExpr.Cast(bin BinaryOp.Multiply ofDay (long 1_000L), LogicalTypes.Time, false), lit (LiteralValue.Null LogicalTypes.Time))
                value (fn (ScalarFunction.RequirePresent "make_time({}, {}, {}): there is no such time of day") (time :: parts @ [ seconds; ScalarExprOps.unguarded ]) LogicalTypes.Time) LogicalTypes.Time
            else
            let date = fn ScalarFunction.DtFromParts (parts |> List.take 3 |> List.map (fun p -> fn ScalarFunction.NarrowOrNull [ p ] LogicalTypes.Int32)) LogicalTypes.Date
            let midnight = ScalarExpr.Cast(ScalarExpr.Cast(date, LogicalTypes.Datetime, false), LogicalTypes.Int64, false)
            let time = ScalarExpr.Conditional(isClock, ScalarExpr.Cast(bin BinaryOp.Add midnight ofDay, LogicalTypes.Datetime, false), lit (LiteralValue.Null LogicalTypes.Datetime))
            value (fn (ScalarFunction.RequirePresent "make_timestamp({}, {}, {}, {}, {}, {}): there is no such time from year 1 to 9999") (time :: parts @ [ seconds; ScalarExprOps.unguarded ]) LogicalTypes.Datetime) LogicalTypes.Datetime
        | "dayname"
        | "monthname" ->
            // English names, whatever the machine's language.
            arity [ 1 ]
            let names, field =
                if name = "dayname" then [ "Monday"; "Tuesday"; "Wednesday"; "Thursday"; "Friday"; "Saturday"; "Sunday" ], "ISODOW"
                else [ "January"; "February"; "March"; "April"; "May"; "June"; "July"; "August"; "September"; "October"; "November"; "December" ], "MONTH"
            text (nameOf names (datePartOf binder span call.Arguments.[0].Span $"{name}()" field args.[0]).Expr)
        | "bit_length" ->
            arity [ 1 ]
            let bytes = ScalarExpr.Cast(fn ScalarFunction.LenBytes [ textArg 0 ] LogicalTypes.UInt32, LogicalTypes.Int64, false)
            value (ScalarExpr.Binary(BinaryOp.Multiply, bytes, lit (LiteralValue.Int64 8L))) LogicalTypes.Int64
        | "cot" ->
            arity [ 1 ]
            double (ScalarExpr.Binary(BinaryOp.Divide, lit (LiteralValue.Float64 1.0), fn ScalarFunction.Tan [ doubleArg 0 ] LogicalTypes.Float64))
        | "isinf"
        | "isfinite" ->
            // NaN is neither: it is above every number, infinity too, and equal to itself alone.
            arity [ 1 ]
            let size = ScalarExpr.Unary(UnaryOp.Abs, doubleArg 0)
            let infinity = lit (LiteralValue.Float64 Double.PositiveInfinity)
            value (ScalarExpr.Binary((if name = "isinf" then BinaryOp.Eq else BinaryOp.Lt), size, infinity)) LogicalTypes.Boolean
        | "date_diff"
        | "datediff" ->
            arity [ 3 ]
            dateDiff binder "date_diff" call.Arguments.[0].Span [ call.Arguments.[1].Span; call.Arguments.[2].Span ] ((stringLiteral 0).ToUpperInvariant()) args.[1] args.[2]
        | "date_sub"
        | "datesub" ->
            if args.Length <> 3 then
                fail binder span $"{name}() counts the whole units between two times: {name}('month', from, to)" (Some "A date some days before another is d - INTERVAL '3 days'.")
            dateDiff binder "date_sub" call.Arguments.[0].Span [ call.Arguments.[1].Span; call.Arguments.[2].Span ] ((stringLiteral 0).ToUpperInvariant()) args.[1] args.[2]
        | "last_day" ->
            // The last day of the date's month.
            arity [ 1 ]
            match SqlTypes.classify args.[0].Type with
            | SqlTypeClass.Date
            | SqlTypeClass.Timestamp
            | SqlTypeClass.Instant
            | SqlTypeClass.Null ->
                let monthStart = (SqlFunctions.truncateDate "MONTH" (dateOf (local binder args.[0]))).Value
                let next = fn ScalarFunction.DtOffsetMonths [ monthStart; lit (LiteralValue.Int32 1) ] LogicalTypes.Date
                value (fn ScalarFunction.DtOffsetBy [ next; lit (LiteralValue.TimeSpan(TimeSpan.FromDays -1.0)) ] LogicalTypes.Date) LogicalTypes.Date
            | _ -> fail binder call.Arguments.[0].Span $"last_day() takes a date or a timestamp, not {SqlTypes.display args.[0].Type}" None
        | "abs" ->
            arity [ 1 ]
            expectNumeric binder span "abs()" args.[0]
            value (ScalarExpr.Unary(UnaryOp.Abs, args.[0].Expr)) args.[0].Type
        | "round" ->
            arity [ 1; 2 ]
            expectNumeric binder span "round()" args.[0]
            let digits = if args.Length = 2 then integerLiteral 1 else 0
            if digits < 0 then roundedToTens binder call.Arguments.[0].Span args.[0] -digits
            else
            let rounded = SchemaInference.roundedType (int64 digits) args.[0].Type
            value (ScalarExpr.Function(ScalarFunction.Round RoundMode.HalfAwayFromZero, [ args.[0].Expr; lit (LiteralValue.Int32 digits) ], rounded)) rounded
        | "upper"
        | "lower"
        | "ucase"
        | "lcase" ->
            arity [ 1 ]
            let s = asText binder call.Arguments.[0] args.[0]
            value (ScalarExpr.Function((if name = "upper" || name = "ucase" then ScalarFunction.ToUpper else ScalarFunction.ToLower), [ s.Expr ], LogicalTypes.String)) LogicalTypes.String
        | "length"
        | "char_length"
        | "character_length" ->
            arity [ 1 ]
            let s = asText binder call.Arguments.[0] args.[0]
            value (ScalarExpr.Cast(ScalarExpr.Function(ScalarFunction.LenChars, [ s.Expr ], LogicalTypes.UInt32), LogicalTypes.Int64, false)) LogicalTypes.Int64
        | "substr"
        | "substring" ->
            arity [ 2; 3 ]
            // Characters from 1 on; a start below 0 counts from the end, and 0 is the place before the first, which holds none.
            let s = asText binder call.Arguments.[0] args.[0]
            let long (v: int64) = lit (LiteralValue.Int64 v)
            let start = whole binder call.Arguments.[1].Span $"The start of {name}()" args.[1]
            let length = if args.Length = 3 then Some(whole binder call.Arguments.[2].Span $"The length of {name}()" args.[2]) else None
            let negative = $"The length of {name}() cannot be negative"
            match length with
            | Some(ScalarExpr.Literal(LiteralValue.Int64 n)) when n < 0L -> fail binder call.Arguments.[2].Span negative None
            | _ -> ()
            let error = { Kind = QueryErrorKind.InvalidOperation; Message = negative }
            let is (op: BinaryOp) = ScalarExpr.Binary(op, start, long 0L)
            let offset, length =
                match start, length with
                | ScalarExpr.Literal(LiteralValue.Int64 0L), Some n -> long 0L, Some(less n 1L)
                | ScalarExpr.Literal(LiteralValue.Int64 n), length -> long (if n > 0L then n - 1L else n), length
                | _, length -> ScalarExpr.Conditional(is BinaryOp.Gt, less start 1L, start), length |> Option.map (fun n -> ScalarExpr.Conditional(is BinaryOp.Eq, less n 1L, n))
            let part = ScalarExpr.Function(ScalarFunction.Slice, [ s.Expr; offset; length |> Option.defaultValue (lit (LiteralValue.Null LogicalTypes.Int64)) ], LogicalTypes.String)
            match args with
            // (A slice without a length goes to the end; one of a NULL length is NULL.)
            | [ _; _; { Expr = ScalarExpr.Literal(LiteralValue.Null _) } ] -> nullOf LogicalTypes.String
            | [ _; _; { Expr = ScalarExpr.Literal _ } ]
            | [ _; _ ] -> value part LogicalTypes.String
            | _ ->
                let check = { Min = 0L; Max = None; TooFew = error; TooMany = error }
                value (fn (ScalarFunction.AssertCount check) [ whole binder call.Arguments.[2].Span "" args.[2]; part; ScalarExprOps.unguarded ] LogicalTypes.String) LogicalTypes.String
        | "left"
        | "right" ->
            arity [ 2 ]
            let s = asText binder call.Arguments.[0] args.[0]
            let long (v: int64) = lit (LiteralValue.Int64 v)
            let toEnd = lit (LiteralValue.Null LogicalTypes.Int64)
            let slice (offset: ScalarExpr) (length: ScalarExpr) = ScalarExpr.Function(ScalarFunction.Slice, [ s.Expr; offset; length ], LogicalTypes.String)
            // The first n characters, or the last n (a slice from the end, which a string shorter than n gives whole); n below 0: all but
            // the last -n, or all but the first -n.
            let n = whole binder call.Arguments.[1].Span $"The length of {name}()" args.[1]
            let characters = ScalarExpr.Cast(fn ScalarFunction.LenChars [ s.Expr ] LogicalTypes.UInt32, LogicalTypes.Int64, false)
            let is (op: BinaryOp) = ScalarExpr.Binary(op, n, long 0L)
            let part =
                match name, n with
                | "left", ScalarExpr.Literal(LiteralValue.Int64 k) when k >= 0L -> slice (long 0L) n
                | "left", _ -> slice (long 0L) (ScalarExpr.Conditional(is BinaryOp.Lt, ScalarExpr.Binary(BinaryOp.Add, characters, n), n))
                | _, ScalarExpr.Literal(LiteralValue.Int64 0L) -> slice (long 0L) n
                | _, ScalarExpr.Literal(LiteralValue.Int64 k) when k <> Int64.MinValue -> slice (long -k) toEnd
                | _ -> slice (ScalarExpr.Unary(UnaryOp.Negate, n)) (ScalarExpr.Conditional(is BinaryOp.Eq, n, long Int64.MaxValue))
            match n with
            | ScalarExpr.Literal(LiteralValue.Null _) -> nullOf LogicalTypes.String
            | _ -> value part LogicalTypes.String
        | "isnan" ->
            arity [ 1 ]
            let x = args.[0]
            match SqlTypes.classify x.Type with
            | SqlTypeClass.Floating _ -> value (ScalarExpr.Unary(UnaryOp.IsNan, x.Expr)) LogicalTypes.Boolean
            | SqlTypeClass.Null -> nullOf LogicalTypes.Boolean
            | _ when SqlTypes.isNumeric x.Type -> value (ScalarExpr.Unary(UnaryOp.IsNan, ScalarExpr.Cast(x.Expr, LogicalTypes.Float64, false))) LogicalTypes.Boolean
            | _ -> fail binder call.Arguments.[0].Span $"isnan() takes a number, not {SqlTypes.display x.Type}" None
        | "concat" ->
            if args.IsEmpty then fail binder span "concat() needs arguments" None
            // concat skips NULL arguments (DuckDB, PostgreSQL), as the IR's ConcatString does.
            let items = List.map2 (asText binder) call.Arguments args |> List.map (fun v -> v.Expr)
            value (ScalarExpr.Function(ScalarFunction.ConcatString, lit (LiteralValue.String "") :: items, LogicalTypes.String)) LogicalTypes.String
        | "coalesce" ->
            if args.IsEmpty then fail binder span "coalesce() needs arguments" None
            let values, t = unifyAll binder (call.Arguments |> List.map (fun a -> a.Span)) "combine coalesce() arguments of" args
            value (ScalarExpr.Coalesce(values |> List.map (fun v -> v.Expr))) t
        | "nullif" ->
            arity [ 2 ]
            let a, b, t = unify binder span "compare" args.[0] args.[1]
            value (ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Eq, a.Expr, b.Expr), lit (LiteralValue.Null t), a.Expr)) t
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
                    | Some mapType -> value (ScalarExpr.Function(ScalarFunction.MapOfEntries, [ args.[0].Expr; ScalarExprOps.unguarded ], mapType)) mapType
                    | None -> refuse ()
                | _ -> refuse ()
            | SqlTypeClass.Null -> nullOf LogicalTypes.Null
            | _ -> refuse ()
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
            arity [ 3 ]
            slice binder span args.[0] (Some(call.Arguments.[1].Span, args.[1])) (Some(call.Arguments.[2].Span, args.[2]))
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
            listsConcatenated binder span (List.zip (call.Arguments |> List.map (fun a -> a.Span)) args)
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
        | "grouping" ->
            match binder.Aggregates with
            | SqlAggregates.Grouped grouping ->
                arity [ 1 ]
                let ungrouped = { binder with Aggregates = SqlAggregates.Refused "" }
                let key = bindNode ungrouped call.Arguments.[0]
                match grouping.Keys |> List.tryFindIndex (fun (k, _) -> k = key.Expr) with
                | Some index ->
                    match grouping.GroupingOf index with
                    | Some v -> v
                    | None -> value (lit (LiteralValue.Int32 0)) LogicalTypes.Int32
                | None -> fail binder call.Arguments.[0].Span "The argument of grouping() must be a GROUP BY key" None
            | SqlAggregates.Refused where -> fail binder span $"grouping() is not allowed {where}" None
        | _ -> unknownFunction binder span name

    and private unknownFunction (binder: SqlBinder) (span: SqlSpan) (name: string) : SqlValue =
            let known = Set.toList ownNames @ binder.Catalog.FunctionNames
            let hint =
                match name with
                | "age" -> Some "date_sub('month', a, b) counts the whole months from a to b, date_sub('day', a, b) the days; b - a is the time between them."
                | "initcap" -> Some "Databases disagree on what a word is, and on one in capitals. The first letter alone: upper(left(x, 1)) || lower(substr(x, 2))."
                | _ -> SqlNames.suggest name known |> Option.map (fun n -> $"Did you mean {n}?")
            fail binder span $"Unknown function {name}()" hint

    /// A value as one of the type a function made in SQL says: what `givenTo` takes, a decimal rounded to the digits said.
    let internal typedValue (binder: SqlBinder) (span: SqlSpan) (what: string) (t: LogicalType) (v: SqlValue) : SqlValue =
        let expr = givenTo binder span what None t v
        castTo binder span span (value expr (if expr = v.Expr then v.Type else t)) t false

    /// Fails where the body of a function reads what no body may, whatever the arguments: a name that is none of its parameters, an unknown function, itself, groups,
    /// other rows, a query. `itself` is the function's name, `binder` has the parameters.
    let rec internal checkBody (itself: string) (binder: SqlBinder) (e: SqlExpr) : unit =
        let refuse (what: string) (hint: string) = fail binder e.Span $"{what} in the body of a function" (Some hint)
        let within (binder: SqlBinder) = children e |> List.iter (checkBody itself binder)
        match e.Kind with
        | SqlExprKind.Column name ->
            match SqlNames.reach binder.Scope name with
            | (SqlResolution.NotFound _ | SqlResolution.NoRelation _) when not (isClock name) ->
                let shown = name |> List.map _.Text |> String.concat "."
                let parameters = binder.Scope.Relations |> List.collect _.Columns |> List.map _.Name
                let hint = match SqlNames.suggest name.Head.Text parameters with Some near -> $"Did you mean {near}?" | None -> "The body reads the parameters alone: what else it needs is one more."
                fail binder e.Span $"{shown} is no parameter of {itself}()" (Some hint)
            | _ -> ()
        | SqlExprKind.Exists _
        | SqlExprKind.ScalarSubquery _
        | SqlExprKind.InSubquery _
        | SqlExprKind.Quantified _ -> refuse "Subqueries are not allowed" "Give the function what the query finds as an argument: f(x, (SELECT max(day) FROM sales))."
        | SqlExprKind.Function { Over = Some _ } -> refuse "Window functions are not allowed" "Give the function their value as an argument: f(sum(x) OVER (...))."
        | SqlExprKind.Function call when isAggregateCall call -> refuse "Aggregate functions are not allowed" "Give the function their value as an argument, f(sum(x)), or the group's values as a list: f(list(x))."
        | SqlExprKind.Lambda(items, _) ->
            let columns = items |> List.map (fun item -> { Name = item.Text; Internal = ""; Type = LogicalTypes.Null; Field = None; Unqualified = true })
            // (An item hides a parameter of its name.)
            let hidden (c: SqlColumn) = items |> List.exists (fun item -> SqlNames.matches item c.Name)
            let around = binder.Scope.Relations |> List.map (fun r -> { r with Columns = r.Columns |> List.filter (hidden >> not) })
            within { binder with Scope = { binder.Scope with Relations = { Name = None; Columns = columns; IsItem = false } :: around } }
        | SqlExprKind.Function call ->
            match functionName call with
            | Some name when String.Equals(name, itself, StringComparison.OrdinalIgnoreCase) -> fail binder e.Span $"{itself}() calls itself" (Some "What repeats is WITH RECURSIVE in a query, or a function of the program's: catalog.AddFunction(name, function).")
            | Some "unnest" -> refuse "UNNEST is not allowed" "Give a list: FROM f(x) reads its items as rows."
            | Some name when not (isOwnName name) && (binder.Catalog.FindFunction name).IsNone -> unknownFunction binder e.Span name |> ignore
            | _ -> within binder
        | _ -> within binder
