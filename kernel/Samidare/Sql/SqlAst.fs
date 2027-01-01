namespace Kaminari.Samidare.Sql

open System

/// The SQL a text is read as. `Standard` is ISO SQL with the documented extensions; `SparkExpression` reads the
/// scalar expressions Delta stores in its log (CHECK constraints, generated columns, defaults) as Spark writes them.
///
/// The extensions of `Standard`: LIMIT; derived tables without an alias; a date plus or minus a number of days; maps:
/// `m[k]` (null where the map lacks the key), `MAP {k: v, ...}` and `map(k, v, ...)` (a literal key once; computed
/// keys equal in a row keep the first position and the last value), `CAST(x AS MAP(K, V))` / `MAP<K, V>` (a map to a
/// map), `element_at(m, k)` (the value, as Spark and Trino give it; DuckDB gives a list of it), `map_contains_key`
/// (DuckDB's `map_contains`), `cardinality` (BIGINT), `map_keys` and `map_values` (lists, selected as they are); maps
/// compare, sort, group and join entry by entry, in entry order (as DuckDB); `x::type` for `CAST(x AS type)`; QUALIFY
/// (a condition over the rows the window functions have ranked, after HAVING and before DISTINCT); structs, as DuckDB
/// writes them: `s.a` (of `x.a`, x is a table before it is a column), `(expr).a`, `s['a']`, `s.*`, `{'a': 1}`,
/// `struct_pack(a := 1)`, `struct_insert(s, b := 2)`, `STRUCT(a INTEGER)` in a cast, which pairs fields by name; `s[1]`, a
/// field by its place; `list_zip(a, n := b, ...)`, whose structs' fields are named as the lists are (`:=`, else a column's name,
/// else `f1`, `f2`, ... by the place); `struct_update(s, a := 1)`; `UNNEST(a, b)` in FROM and `unnest(a), unnest(b)` in SELECT, lists side by side; `unnest(s)` in SELECT, a column for each field of a
/// struct, and `recursive := true` or `max_depth := n` for lists and structs within others; `repeat(v, n)`, `repeat_row(a, b, num_rows := n)` in FROM; `range(1, 9, 2)`
/// and `generate_series(1, 9, 2)` in FROM, BIGINTs or `type := INTEGER`, and of dates by days, months or years (`range(d, e, INTERVAL 1 MONTH)`), DATEs (DuckDB: timestamps), each month worked out from the start; the alias of a series or of UNNEST names its one column too (`SELECT g FROM range(3) g`, as PostgreSQL has it); `DISTINCT ON (a)`; `x = ANY (list)` and `x > ALL (list)`; `UNION BY NAME`;
/// `FROM t` without SELECT, or before it; `TABLE t`; `* RENAME (a AS b)`; `1_000`, `0xFF`, `0o17`, `0b101`; `FILTER (condition)`; of two
/// lists, `a && b` (list_has_any), `a @> b` and `b <@ a` (list_has_all).
[<RequireQualifiedAccess>]
type internal SqlDialect =
    | Standard
    | SparkExpression

    /// Spark's lexing and operators: names quoted with backticks, `"..."` a string, strings take backslash escapes
    /// and run together when adjacent, numbers take type suffixes (`1L`, `1.5D`, `2BD`), and `==`, `<=>`, `!`, `div`,
    /// RLIKE and ILIKE.
    member this.IsSpark =
        match this with
        | Standard -> false
        | SparkExpression -> true

/// A name as written: its text without quotes, and whether it was quoted (a quoted name matches exactly, an unquoted
/// one ignores case).
type SqlIdentifier = { Text: string; Quoted: bool; Span: SqlSpan }

/// A possibly qualified name (`t.a`, `s.t`), its parts in order.
type internal SqlName = SqlIdentifier list

module internal SqlNameText =
    /// A name as messages show it.
    let shown (name: SqlName) = name |> List.map _.Text |> String.concat "."

    /// From the first part to the last.
    let span (name: SqlName) : SqlSpan = SqlSpan.Cover(name.Head.Span, (List.last name).Span)

    /// A name as SQL: two are written alike where this is the same.
    let written (name: SqlName) =
        name |> List.map (fun part -> if part.Quoted then "\"" + part.Text.Replace("\"", "\"\"") + "\"" else part.Text) |> String.concat "."

/// A literal as written. Numbers keep their text: `1.000` is a decimal of scale 3, never a double.
[<RequireQualifiedAccess>]
type internal SqlLiteral =
    /// Digits only: `42`.
    | Integer of text: string
    /// Digits with a point and no exponent: `1.000`, `.5`.
    | Decimal of text: string
    /// A number with an exponent: `1e3`, `2.5E-2`.
    | Float of text: string
    /// A number with Spark's type suffix (SparkExpression only): its digits as written and the suffix upper case,
    /// one of Y (TINYINT), S (SMALLINT), L (BIGINT), BD (DECIMAL), D (DOUBLE), F (FLOAT): `10L`, `1.5D`, `2e3BD`.
    | Suffixed of number: string * suffix: string
    /// The string's value (its doubled quotes made single).
    | String of value: string
    | Boolean of bool
    | Null
    /// A typed literal: `DATE '2000-01-01'`, `TIMESTAMP '...'`, `TIME '...'` (the type's name upper case).
    | Typed of typeName: string * value: string
    /// `INTERVAL '5' DAY`: the quoted value and the unit (upper case).
    | Interval of value: string * unit: string
    /// `@name`: a value given beside the text, its name as written: `@day`, `{day}` (a text, a boolean or a null given so is the literal of it).
    | Parameter of name: string * value: Kaminari.Samidare.IR.LiteralValue
    /// The same of bytes, which SQL has no literal of.
    | Bytes of name: string * value: byte[]

/// A list given for a `@name`: its values (an array of their type, nulls among them), copied when the query was made.
[<Sealed>]
type internal SqlListParameter(name: string, values: Array, itemType: Kaminari.Samidare.IR.LogicalType, literal: obj -> SqlLiteral) =
    /// The name as written: `@ids`, `{ids}`.
    member _.Name = name
    member _.Values = values
    member _.ItemType = itemType
    member _.Literals : SqlLiteral list = [ for value in values -> literal value ]

/// A type as written in CAST: its words upper case (`DOUBLE PRECISION`), its parameters (`DECIMAL(7, 2)`) and its type
/// arguments (`MAP(VARCHAR, BIGINT)`, `MAP<STRING, BIGINT>`), named by `Fields` for a struct's (`STRUCT(a INTEGER, b VARCHAR)`).
type internal SqlTypeName = { Name: string; Parameters: int list; Arguments: SqlTypeName list; Fields: SqlIdentifier list; Span: SqlSpan }

[<RequireQualifiedAccess>]
type internal SqlUnaryOp =
    | Negate
    | Plus
    | Not
    /// `~x`: every bit of an integer the other way.
    | BitNot

[<RequireQualifiedAccess>]
type internal SqlBinaryOp =
    | Or
    | And
    | Eq
    | NotEq
    | Lt
    | LtEq
    | Gt
    | GtEq
    | Add
    | Subtract
    | Multiply
    | Divide
    | Modulo
    /// `//`, in Spark `div`: integral division, truncated toward zero.
    | IntegerDivide
    /// `x ** y`.
    | Power
    /// `&`, `|`, `<<` and `>>`: of the bits of integers.
    | BitAnd
    | BitOr
    | ShiftLeft
    | ShiftRight
    | Concat
    /// `<->`: the Euclidean distance of two lists of numbers.
    | Distance
    /// `<=>`: the cosine distance of two lists of numbers (Spark's `<=>` is a comparison: IsDistinctFrom).
    | CosineDistance

/// An ORDER BY direction: written or left to the default.
[<RequireQualifiedAccess>]
type internal SqlSortDirection =
    | Default
    | Ascending
    | Descending

/// A NULLS FIRST / LAST clause, or none (the default order).
[<RequireQualifiedAccess>]
type internal SqlNullOrder =
    | Default
    | First
    | Last

[<RequireQualifiedAccess>]
type internal SqlFrameUnit =
    | Rows
    | Range
    | Groups

/// What an option (of COPY, of a function that reads files) is given: a word, a quoted name, a text, a number or a parameter, as its text.
type internal SqlOptionValue =
    { Text: string
      IsQuotedName: bool
      Span: SqlSpan }

/// `name := value`, `name := [value, ...]` or `name := {'field': value, ...}`; in COPY `NAME`, `NAME value` or `NAME (value, ...)`.
type internal SqlOption =
    { Name: SqlIdentifier
      Values: SqlOptionValue list
      Fields: (SqlIdentifier * SqlOptionValue) list }

/// Files read as a table: `'path'` (no function), or `read_csv('path', header := false)`. Which files and what the options are is for whoever reads them.
type internal SqlFiles =
    { Function: SqlIdentifier option
      Paths: SqlOptionValue list
      Options: SqlOption list
      Span: SqlSpan }

/// Which version of a table in a lakehouse is meant: `VERSION AS OF 3`, `TIMESTAMP AS OF '2026-12-31 18:00:00+09:00'` (the last one committed by then).
[<RequireQualifiedAccess>]
type internal SqlTableVersion =
    | Number of int64
    | Time of System.DateTimeOffset

    /// The clause, alike for two that mean the same.
    member this.Written =
        match this with
        | Number n -> "VERSION AS OF " + string n
        | Time t -> "TIMESTAMP AS OF '" + t.UtcDateTime.ToString("yyyy-MM-dd HH:mm:ss.ffffff", System.Globalization.CultureInfo.InvariantCulture) + "+00:00'"

/// A table named in a FROM, by one of its versions where one is written: two versions of a table are two tables.
type internal SqlTableRead =
    { Name: SqlName
      Version: SqlTableVersion option }

    /// The same for what is the same table.
    member this.Written = SqlNameText.written this.Name + (match this.Version with Some version -> " " + version.Written | None -> "")

    /// As messages show it.
    member this.Shown = SqlNameText.shown this.Name + (match this.Version with Some version -> " " + version.Written | None -> "")

/// What a text reads: the files it names, and the tables, a common table expression's name perhaps among them.
type internal SqlReads = { Files: SqlFiles list; Tables: SqlTableRead list }

type internal SqlExpr =
    { Kind: SqlExprKind
      Span: SqlSpan }

and [<RequireQualifiedAccess>] internal SqlExprKind =
    | Literal of SqlLiteral
    | Column of SqlName
    | Unary of SqlUnaryOp * SqlExpr
    | Binary of SqlBinaryOp * SqlExpr * SqlExpr
    /// `x IS [NOT] NULL`.
    | IsNull of SqlExpr * negated: bool
    /// `x IS [NOT] DISTINCT FROM y`.
    | IsDistinctFrom of SqlExpr * SqlExpr * negated: bool
    | Between of SqlExpr * low: SqlExpr * high: SqlExpr * negated: bool
    /// `x IN (a, b)`: a list among the items stands for its values.
    | InList of SqlExpr * SqlExpr list * negated: bool
    | InSubquery of SqlExpr * SqlQuery * negated: bool
    /// `x op ANY (query)`, `x op SOME (query)` (`all` false) or `x op ALL (query)`, op a comparison.
    | Quantified of SqlExpr * SqlBinaryOp * all: bool * SqlQuery
    | Like of SqlExpr * pattern: SqlExpr * escape: SqlExpr option * negated: bool
    /// `x [NOT] ILIKE pattern`: LIKE ignoring case.
    | ILike of SqlExpr * pattern: SqlExpr * escape: SqlExpr option * negated: bool
    /// `x [NOT] RLIKE pattern` or `x [NOT] REGEXP pattern`: a regular expression found in x (SparkExpression only).
    | RLike of SqlExpr * pattern: SqlExpr * negated: bool
    /// `EXISTS (query)`; `NOT EXISTS` is `Unary Not` around it.
    | Exists of SqlQuery
    | ScalarSubquery of SqlQuery
    /// `CASE [operand] WHEN .. THEN .. [ELSE ..] END`.
    | Case of operand: SqlExpr option * whens: (SqlExpr * SqlExpr) list * otherwise: SqlExpr option
    /// `CAST(x AS t)`, or `TRY_CAST(x AS t)` (`isTry`: null where the value does not convert).
    | Cast of SqlExpr * SqlTypeName * isTry: bool
    /// What no text writes: a value given to a column of a table, cast to that one's type.
    | ToColumn of SqlExpr * Kaminari.Samidare.IR.LogicalType * column: string
    /// `EXTRACT(field FROM x)`, the field upper case.
    | Extract of field: string * SqlExpr
    | Function of SqlFunctionCall
    /// `(x).a`, `x[1].a`: a field of a struct. (`s.a` is a Column: what its names lead to is the binder's to say.)
    | Field of SqlExpr * SqlIdentifier
    /// `{'a': x, b: y}`, `struct_pack(a := x)`: a struct of the fields, in order (not in SparkExpression).
    | StructLiteral of fields: (SqlIdentifier * SqlExpr) list
    /// `struct_insert(s, a := x)`: a struct's fields and behind them these.
    | StructInsert of SqlExpr * fields: (SqlIdentifier * SqlExpr) list
    /// `x[key]`: a map's value of a key, a list's item, a struct's field.
    | Subscript of SqlExpr * key: SqlExpr
    /// `MAP {k: v, ...}`: a map of the entries, in order (DuckDB's literal; not in SparkExpression).
    | MapLiteral of entries: (SqlExpr * SqlExpr) list
    /// `ARRAY[a, b]` or `[a, b]`: a list of the items, in order (not in SparkExpression).
    | ArrayLiteral of items: SqlExpr list
    /// `@ids`, given a list: a list of its values, and in `x IN @ids`, `x IN (@ids, 5)` and the values of PIVOT each of them.
    | ListParameter of SqlListParameter
    /// `range(1, 9, 2)` and `generate_series(...)` as a value: the list of the numbers.
    | Series of SqlSeries
    /// `x[low:high]`: a list's items from the one numbered `low` (from 1; the first when left out) to the one numbered
    /// `high` (the last when left out), both of them in; of a text its characters, whose numbers below 0 count from the last one.
    /// With a step (`x[low:high:step]`) each step-th of them; below 0 from `low` down to `high`.
    | Slice of SqlExpr * low: SqlExpr option * high: SqlExpr option * step: SqlExpr option
    /// `x -> body`, `(x, i) -> body` or `lambda x: body`: what a function works out for each item of a list, named x in the
    /// body (an argument of list_transform and list_filter alone; not in SparkExpression).
    | Lambda of parameters: SqlIdentifier list * body: SqlExpr
    /// `(a, b)`: a row of values, compared item by item with another or looked up by IN (not in SparkExpression).
    | Row of SqlExpr list
    /// The ALL of `ORDER BY ALL`: every column of the result, in order.
    | AllColumns

/// A function call: `f(a, b)`, `count(DISTINCT x)`, `count(*)`, with OVER for a window function.
and internal SqlFunctionCall =
    { Name: SqlName
      Distinct: bool
      /// `f(*)`: no arguments, every row.
      Star: bool
      Arguments: SqlExpr list
      /// `ORDER BY` after the arguments, inside the parentheses (`array_agg(x ORDER BY y DESC)`): the order an aggregate
      /// reads its rows in.
      OrderBy: SqlOrderItem list
      /// `IGNORE NULLS`, written inside the parentheses (`lag(x IGNORE NULLS)`) or after them (`lag(x) IGNORE NULLS`);
      /// false for `RESPECT NULLS` and when not written.
      IgnoreNulls: bool
      /// `FILTER (WHERE condition)` after an aggregate: the rows it aggregates.
      Filter: SqlExpr option
      Over: SqlWindow option }

and internal SqlWindow =
    { /// The window of the query's WINDOW clause this one names (`OVER w`) or builds on (`OVER (w ORDER BY x)`).
      Base: SqlIdentifier option
      PartitionBy: SqlExpr list
      OrderBy: SqlOrderItem list
      Frame: SqlFrame option
      Span: SqlSpan }

and internal SqlFrame =
    { Unit: SqlFrameUnit
      Start: SqlFrameBound
      /// None for the one-bound form (`ROWS UNBOUNDED PRECEDING`).
      End: SqlFrameBound option
      /// `EXCLUDE CURRENT ROW`, `EXCLUDE GROUP`, `EXCLUDE TIES`; None for `EXCLUDE NO OTHERS` and when not written.
      Exclude: Kaminari.Samidare.IR.FrameExclusion option
      Span: SqlSpan }

and [<RequireQualifiedAccess>] internal SqlFrameBound =
    | UnboundedPreceding
    | Preceding of SqlExpr
    | CurrentRow
    | Following of SqlExpr
    | UnboundedFollowing

and internal SqlOrderItem =
    { Expr: SqlExpr
      Direction: SqlSortDirection
      Nulls: SqlNullOrder
      Span: SqlSpan }

/// A query: its common table expressions, body, ORDER BY and row limits.
and internal SqlQuery =
    { With: SqlCommonTable list
      Recursive: bool
      Body: SqlQueryBody
      OrderBy: SqlOrderItem list
      /// `LIMIT n` or `FETCH FIRST n ROWS ONLY`.
      Limit: SqlExpr option
      /// `FETCH FIRST n ROWS WITH TIES`: with the rows behind them that the ORDER BY does not tell from the last.
      Ties: bool
      Offset: SqlExpr option
      Span: SqlSpan }

and internal SqlCommonTable =
    { Name: SqlIdentifier
      Columns: SqlIdentifier list
      Query: SqlQuery
      Span: SqlSpan }

and [<RequireQualifiedAccess>] internal SqlSetOp =
    | Union
    /// `UNION [ALL] BY NAME`: the columns of one name are one, in whatever places; a side without it has NULLs there.
    | UnionByName
    | Intersect
    | Except

and [<RequireQualifiedAccess>] internal SqlQueryBody =
    | Select of SqlSelect
    /// `left op [ALL] right`: `all` keeps duplicates (UNION ALL), otherwise DISTINCT, written or not.
    | SetOperation of op: SqlSetOp * all: bool * left: SqlQueryBody * right: SqlQueryBody * span: SqlSpan
    /// A parenthesized query, with its own WITH, ORDER BY and limits.
    | Nested of SqlQuery
    /// `VALUES (a, b), (c, d)`: rows of expressions, as many in each.
    | Values of rows: SqlExpr list list * span: SqlSpan

and internal SqlSelect =
    { Distinct: bool
      /// `DISTINCT ON (a, b)`: of the rows alike in these one stays, the first in the order of ORDER BY.
      DistinctOn: SqlExpr list
      Items: SqlSelectItem list
      /// The FROM list: comma-separated items, each a table, a derived table or joins.
      From: SqlTableRef list
      Where: SqlExpr option
      GroupBy: SqlGroupingItem list
      Having: SqlExpr option
      /// `WINDOW w AS (...), ...`: the windows OVER names, each over those before it.
      Windows: (SqlIdentifier * SqlWindow) list
      /// `QUALIFY condition`: over the rows as selected, window functions included.
      Qualify: SqlExpr option
      Span: SqlSpan }

and [<RequireQualifiedAccess>] internal SqlSelectItem =
    | Expr of SqlExpr * alias: SqlIdentifier option
    /// `*` (no qualifier), `t.*`, or a struct's fields `s.*`.
    | Wildcard of qualifier: SqlName option * changes: SqlStarChanges * span: SqlSpan

/// What is written behind a star: `* EXCLUDE (a, b)` leaves columns out, `* REPLACE (a + 1 AS a)` gives others in their places,
/// `* RENAME (a AS b)` gives them other names.
and internal SqlStarChanges =
    { Exclude: SqlIdentifier list
      Replace: (SqlExpr * SqlIdentifier) list
      Rename: (SqlIdentifier * SqlIdentifier) list }

    static member None = { Exclude = []; Replace = []; Rename = [] }

/// A GROUP BY element.
and [<RequireQualifiedAccess>] internal SqlGroupingItem =
    | Expr of SqlExpr
    /// `GROUP BY ALL`: every SELECT item without an aggregate (alone in its GROUP BY).
    | All of span: SqlSpan
    /// A parenthesized list of expressions, possibly empty: `(a, b)`, `()`.
    | Set of SqlExpr list * span: SqlSpan
    | Rollup of SqlGroupingItem list * span: SqlSpan
    | Cube of SqlGroupingItem list * span: SqlSpan
    | GroupingSets of SqlGroupingItem list * span: SqlSpan

and internal SqlTableAlias =
    { Name: SqlIdentifier
      Columns: SqlIdentifier list }

and [<RequireQualifiedAccess>] internal SqlJoinKind =
    | Inner
    | Left
    | Right
    | Full
    | Cross
    /// `SEMI JOIN`: the left's rows that have a row on the right, each once, without the right's columns.
    | Semi
    /// `ANTI JOIN`: the left's rows that have none.
    | Anti
    /// `ASOF ... JOIN`: of the right's rows that meet a left one by the equalities of its condition the one nearest by its inequality, that one alone; of any kind above but Cross.
    | AsOf of SqlJoinKind

and [<RequireQualifiedAccess>] internal SqlJoinCondition =
    | On of SqlExpr
    | Using of SqlIdentifier list
    /// NATURAL JOIN: USING the columns both sides name.
    | Natural
    /// CROSS JOIN.
    | None

/// The numbers `range(stop)`, `range(start, stop)` and `range(start, stop, step)` name, without the stop, or with `includesStop`
/// (`generate_series`) up to it: BIGINTs, or of the type `type := INTEGER` names; or the dates `range(start, stop, INTERVAL 1 MONTH)` names. WITH ORDINALITY: beside each its number, from 1.
and internal SqlSeries =
    { IncludesStop: bool; Arguments: SqlExpr list; Type: SqlTypeName option; Ordinality: bool }

    member this.Name = if this.IncludesStop then "generate_series" else "range"

/// A column that UNPIVOT takes apart, with the name its values go by.
and [<RequireQualifiedAccess>] internal SqlUnpivotItem =
    /// `jan`, `jan AS 'January'`, `jan::DOUBLE`; without a label the column's name.
    | Expr of SqlExpr * label: string option
    /// `*`, `* EXCLUDE (id)`.
    | Star of SqlStarChanges * span: SqlSpan

/// `UNPIVOT (value FOR name IN (items))`: each row once for each of the items that is not NULL there (or for each, INCLUDE NULLS), with the
/// columns no item reads, the item's name and its value.
and internal SqlUnpivot =
    { Items: SqlUnpivotItem list
      Name: SqlIdentifier
      Value: SqlIdentifier
      IncludesNulls: bool }

/// `y IN (2000, 2010 AS 'last')`: a value whose rows PIVOT tells apart, and those that get columns, each with the name written for it.
and internal SqlPivotColumn =
    { Column: SqlExpr
      Values: (SqlExpr * string option) list }

/// `PIVOT (aggregates FOR on ... GROUP BY keys)`: a row for each group, with the aggregates of the group's rows of each value (of each
/// combination of values) in columns of their own.
and internal SqlPivot =
    { /// None: how many rows there are.
      Aggregates: (SqlExpr * SqlIdentifier option) list
      On: SqlPivotColumn list
      /// None: every column that neither `On` nor the aggregates read.
      GroupBy: SqlName list option }

and [<RequireQualifiedAccess>] internal SqlTableRef =
    /// `name [VERSION AS OF 3] [AS] alias`.
    | Table of name: SqlName * version: SqlTableVersion option * alias: SqlTableAlias option * span: SqlSpan
    /// `'sales/*.parquet' [AS] alias`, `read_csv(...) [AS] alias`.
    | Files of SqlFiles * alias: SqlTableAlias option * span: SqlSpan
    /// `(query) [AS] alias`; the alias may be left out (an extension).
    | Derived of SqlQuery * alias: SqlTableAlias option * span: SqlSpan
    /// `LATERAL (query) [AS] alias`: evaluated for each row of the FROM items to its left, whose columns it reads. CROSS
    /// APPLY and OUTER APPLY are a cross join and a left join ON TRUE with one.
    | Lateral of SqlQuery * alias: SqlTableAlias option * span: SqlSpan
    /// `UNNEST(list) [AS] alias(column)`: a row for each item of a list, which may be a value of the FROM items to its
    /// left (a row of theirs for each item of its list; none for an empty or a NULL list, unless it is the right side
    /// of a LEFT JOIN ... ON TRUE). Several lists lie side by side, a column for each, as long as the longest of them.
    /// WITH ORDINALITY: beside each item its number in the list, from 1.
    | Unnest of SqlExpr list * ordinality: bool * alias: SqlTableAlias option * span: SqlSpan
    /// `f(a, b) [WITH ORDINALITY]`: a function's items as rows, for each row of the items to its left.
    | Call of SqlFunctionCall * ordinality: bool * alias: SqlTableAlias option * span: SqlSpan
    /// `range(...)` and `generate_series(...) [AS] alias(column)`: the numbers as rows. They may be of the values of the FROM items to its left, as UNNEST's list.
    | Series of SqlSeries * alias: SqlTableAlias option * span: SqlSpan
    | Join of left: SqlTableRef * right: SqlTableRef * kind: SqlJoinKind * condition: SqlJoinCondition * span: SqlSpan
    /// `table UNPIVOT (...) [AS] alias`; the statement `UNPIVOT table ON items INTO NAME name VALUE value` is SELECT * FROM one.
    | Unpivot of source: SqlTableRef * unpivot: SqlUnpivot * alias: SqlTableAlias option * span: SqlSpan
    /// `table PIVOT (...) [AS] alias`; the statement `PIVOT table ON y IN (...) USING aggregates GROUP BY keys` is SELECT * FROM one.
    | Pivot of source: SqlTableRef * pivot: SqlPivot * alias: SqlTableAlias option * span: SqlSpan

    member this.Span =
        match this with
        | Table(_, _, _, span)
        | Files(_, _, span)
        | Derived(_, _, span)
        | Lateral(_, _, span)
        | Unnest(_, _, _, span)
        | Call(_, _, _, span)
        | Unpivot(_, _, _, span)
        | Pivot(_, _, _, span)
        | Series(_, _, span)
        | Join(_, _, _, _, span) -> span

/// `COPY table [(columns)] | (query) TO 'path' [[WITH] (options)]`: a query's rows written to files. What the options are is for whoever writes.
type internal SqlCopy =
    { Query: SqlQuery
      Path: string
      PathSpan: SqlSpan
      Options: SqlOption list }

/// `CREATE [OR REPLACE] FUNCTION name(x DOUBLE) RETURNS VARCHAR RETURN expression`, `CREATE FUNCTION | MACRO name(x) AS expression`: a function whose value is an
/// expression of its parameters.
type internal SqlFunctionDefinition =
    { Name: SqlIdentifier
      Replaces: bool
      /// Each with its type, where one is written.
      Parameters: (SqlIdentifier * SqlTypeName option) list
      Returns: SqlTypeName option
      Body: SqlExpr }

/// A column as CREATE TABLE and ALTER TABLE ... ADD write it: `name type [NOT NULL] [DEFAULT expression] [COMMENT 'text']`.
type internal SqlColumnDefinition =
    { Name: SqlIdentifier
      Type: SqlTypeName
      NotNull: bool
      Default: SqlExpr option
      Comment: string option }

/// Where a column goes: `FIRST`, `AFTER b`.
[<RequireQualifiedAccess>]
type internal SqlColumnPlace =
    | First
    | After of SqlIdentifier

/// What CREATE does where there is one of the name: it fails, puts the new one in its place (`OR REPLACE`), or leaves it (`IF NOT EXISTS`).
[<RequireQualifiedAccess>]
type internal SqlExisting =
    | Fails
    | Replaced
    | Kept

/// What CREATE TABLE says of a table in a lakehouse: `PARTITIONED BY (day) TBLPROPERTIES ('delta.appendOnly' = 'true')`, `CLUSTER BY (shop, customer.id)`.
type internal SqlTableOptions =
    { PartitionedBy: SqlIdentifier list
      ClusteredBy: SqlName list
      Properties: (SqlIdentifier * string) list }

    static member None = { PartitionedBy = []; ClusteredBy = []; Properties = [] }

/// A query whose rows or whose text CREATE TABLE and CREATE VIEW keep: `name [(columns)] AS query`.
type internal SqlNamedQuery =
    { Name: SqlIdentifier
      /// The parts before the name, of a table in an added catalog: `lake.gold`.
      Within: SqlIdentifier list
      Options: SqlTableOptions
      Existing: SqlExisting
      /// The columns' names, where they are written.
      Columns: SqlIdentifier list
      Query: SqlQuery }

/// The table a statement changes, by what name its expressions know it, and the common table expressions before the statement.
type internal SqlTarget =
    { Table: SqlIdentifier
      /// The parts before the name, of a table in an added catalog: `lake.gold`.
      Within: SqlIdentifier list
      Alias: SqlIdentifier option
      With: SqlCommonTable list
      Recursive: bool }

    /// The name its columns are read by: `t.a`.
    member this.Name = this.Alias |> Option.defaultValue this.Table

/// `SET a = expression, ...`.
type internal SqlAssignments = (SqlIdentifier * SqlExpr) list

[<RequireQualifiedAccess>]
type internal SqlInsertColumns =
    /// The table's, in their order.
    | All
    | Named of SqlIdentifier list
    /// `BY NAME`: those the query's columns are named as.
    | ByName

[<RequireQualifiedAccess>]
type internal SqlMergeMatch =
    | Matched
    /// Rows of the source that no row of the table meets.
    | NotMatched
    /// Rows of the table that no row of the source meets.
    | NotMatchedBySource

[<RequireQualifiedAccess>]
type internal SqlMergeAction =
    /// `UPDATE SET *`: each column by the source's of its name.
    | UpdateAll
    | Update of SqlAssignments
    | Delete
    | InsertAll
    | Insert of SqlInsertColumns * SqlExpr list
    | Nothing

/// `WHEN MATCHED [AND condition] THEN action`.
type internal SqlMergeClause =
    { Match: SqlMergeMatch
      Condition: SqlExpr option
      Action: SqlMergeAction
      Span: SqlSpan }

/// `MERGE INTO target USING source ON condition WHEN ...`.
type internal SqlMerge =
    { Target: SqlTarget
      Source: SqlTableRef
      SourceName: SqlIdentifier
      On: SqlExpr
      Clauses: SqlMergeClause list }

/// What ALTER TABLE changes.
[<RequireQualifiedAccess>]
type internal SqlAlteration =
    /// None: behind the others.
    | AddColumn of SqlColumnDefinition * ifNotExists: bool * SqlColumnPlace option
    | DropColumn of SqlIdentifier * ifExists: bool
    | RenameColumn of SqlIdentifier * SqlIdentifier
    | RenameTable of SqlIdentifier
    /// `ALTER COLUMN a TYPE t [USING expression]`.
    | ColumnType of SqlIdentifier * SqlTypeName * SqlExpr option
    | NotNull of SqlIdentifier * isSet: bool
    /// None: DROP DEFAULT.
    | Default of SqlIdentifier * SqlExpr option
    /// `ALTER COLUMN a COMMENT 'text'`.
    | Comment of SqlIdentifier * string
    /// `ALTER COLUMN a FIRST | AFTER b`.
    | Move of SqlIdentifier * SqlColumnPlace
    /// `ADD CONSTRAINT name CHECK (expression)`: the expression as Spark's SQL has it.
    | AddConstraint of SqlIdentifier * check: string * SqlSpan
    /// `DROP CONSTRAINT [IF EXISTS] name`.
    | DropConstraint of SqlIdentifier * ifExists: bool
    /// `CLUSTER BY (a, b.c)`; none: `CLUSTER BY NONE`.
    | ClusterBy of SqlName list * SqlSpan
    /// `SET TBLPROPERTIES ('key' = 'value', ...)`.
    | SetProperties of (SqlIdentifier * string) list
    /// `UNSET TBLPROPERTIES [IF EXISTS] ('key', ...)`.
    | UnsetProperties of SqlIdentifier list * ifExists: bool

/// What is told of the files and the log of a table in a lakehouse.
[<RequireQualifiedAccess>]
type internal SqlTold =
    /// `DESCRIBE HISTORY table [LIMIT n]`: its versions, the newest first.
    | History of limit: int option
    /// `VACUUM table [RETAIN n HOURS] DRY RUN`: the files that VACUUM would delete.
    | Unused of hours: float option

/// What is done for the upkeep of a table in a lakehouse: none of it changes a row, but that RESTORE brings back those of an earlier version.
[<RequireQualifiedAccess>]
type internal SqlUpkeep =
    /// `OPTIMIZE table [FULL] [WHERE condition] [ZORDER BY (column, ...)]`.
    | Optimize of where: SqlExpr option * zOrderBy: SqlIdentifier list * full: bool
    /// `VACUUM table [RETAIN n HOURS]`.
    | Vacuum of hours: float option
    /// `RESTORE [TABLE] table TO VERSION AS OF n`.
    | Restore of SqlTableVersion

/// What a text says: what gives rows (a query, and what tells of tables and plans), and what is run.
[<RequireQualifiedAccess>]
type internal SqlStatement =
    | Query of SqlQuery
    /// `SHOW TABLES [FROM catalog]`.
    | ShowTables of from: SqlName option
    /// `DESCRIBE table | query`: the columns of a query's rows; `table`: the name alone, where one is described.
    | Describe of table: SqlName option * SqlQuery
    /// `SHOW TBLPROPERTIES table [('key')]`; the query reads the table.
    | ShowProperties of table: SqlName * key: SqlIdentifier option * SqlQuery
    | Tell of table: SqlName * SqlTold
    /// `EXPLAIN statement`, which is not run.
    | Explain of SqlStatement * SqlSpan
    | Copy of SqlCopy
    | CreateFunction of SqlFunctionDefinition
    /// `DROP FUNCTION [IF EXISTS] name`.
    | DropFunction of name: SqlIdentifier * ifExists: bool
    | CreateTable of SqlName * SqlExisting * SqlColumnDefinition list * SqlTableOptions
    | CreateTableAs of SqlNamedQuery * withData: bool
    | CreateView of SqlNamedQuery
    | DropTable of name: SqlIdentifier * ifExists: bool
    | DropView of name: SqlIdentifier * ifExists: bool
    | Insert of SqlTarget * SqlInsertColumns * SqlQuery
    | Update of SqlTarget * SqlAssignments * where: SqlExpr option
    /// DELETE, and TRUNCATE, which has no condition.
    | Delete of SqlTarget * where: SqlExpr option
    | Merge of SqlMerge
    | Alter of table: SqlName * ifExists: bool * SqlAlteration
    | Upkeep of table: SqlName * SqlUpkeep

    /// The table it makes or changes, where that is in an added catalog.
    member this.Outside : SqlName option =
        match this with
        | CreateTable(_ :: _ :: _ as name, _, _, _) -> Some name
        | CreateTableAs({ Within = _ :: _ } as q, _) -> Some(q.Within @ [ q.Name ])
        | Insert({ Within = _ :: _ } as target, _, _) -> Some(target.Within @ [ target.Table ])
        | Update({ Within = _ :: _ } as target, _, _)
        | Delete({ Within = _ :: _ } as target, _) -> Some(target.Within @ [ target.Table ])
        | Merge { Target = { Within = _ :: _ } as target } -> Some(target.Within @ [ target.Table ])
        | Alter(_ :: _ :: _ as name, _, _)
        | Upkeep(name, _) -> Some name
        | Explain(explained, _) -> explained.Outside
        | _ -> None

    /// Whether it gives rows, and is not run.
    member this.GivesRows =
        match this with
        | Query _
        | ShowTables _
        | Describe _
        | ShowProperties _
        | Tell _
        | Explain _ -> true
        | _ -> false

/// A statement of a text, where it stands there, and what it reads.
type internal SqlStatementPart = { Statement: SqlStatement; Span: SqlSpan; Reads: SqlReads }
