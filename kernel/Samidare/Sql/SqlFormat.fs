namespace Kaminari.Samidare.Sql

open System
open System.Text

/// Writes a syntax tree back as SQL with every compound expression parenthesized, so that the text shows how the
/// parser grouped it. Literals and names are written as they were (numbers as written, quoted names quoted).
module internal SqlFormat =

    let private name (part: SqlIdentifier) =
        if part.Quoted then "\"" + part.Text.Replace("\"", "\"\"") + "\"" else part.Text

    let private qualified (parts: SqlName) = parts |> List.map name |> String.concat "."

    let private quote (value: string) = "'" + value.Replace("'", "''") + "'"

    let private literal (value: SqlLiteral) =
        match value with
        | SqlLiteral.Integer text
        | SqlLiteral.Decimal text
        | SqlLiteral.Float text -> text
        | SqlLiteral.Suffixed(number, suffix) -> number + suffix
        | SqlLiteral.String value -> quote value
        | SqlLiteral.Boolean true -> "TRUE"
        | SqlLiteral.Boolean false -> "FALSE"
        | SqlLiteral.Null -> "NULL"
        | SqlLiteral.Typed(typeName, value) -> typeName + " " + quote value
        | SqlLiteral.Parameter(name, _)
        | SqlLiteral.Bytes(name, _) -> name
        | SqlLiteral.Interval(value, "") -> "INTERVAL " + quote value
        | SqlLiteral.Interval(value, unit) -> "INTERVAL " + quote value + " " + unit

    let private binaryOp (op: SqlBinaryOp) =
        match op with
        | SqlBinaryOp.Or -> "OR"
        | SqlBinaryOp.And -> "AND"
        | SqlBinaryOp.Eq -> "="
        | SqlBinaryOp.NotEq -> "<>"
        | SqlBinaryOp.Lt -> "<"
        | SqlBinaryOp.LtEq -> "<="
        | SqlBinaryOp.Gt -> ">"
        | SqlBinaryOp.GtEq -> ">="
        | SqlBinaryOp.Add -> "+"
        | SqlBinaryOp.Subtract -> "-"
        | SqlBinaryOp.Multiply -> "*"
        | SqlBinaryOp.Divide -> "/"
        | SqlBinaryOp.Modulo -> "%"
        | SqlBinaryOp.IntegerDivide -> "DIV"
        | SqlBinaryOp.Concat -> "||"
        | SqlBinaryOp.Power -> "**"
        | SqlBinaryOp.BitAnd -> "&"
        | SqlBinaryOp.BitOr -> "|"
        | SqlBinaryOp.ShiftLeft -> "<<"
        | SqlBinaryOp.ShiftRight -> ">>"
        | SqlBinaryOp.Distance -> "<->"
        | SqlBinaryOp.CosineDistance -> "<=>"

    let setOperation (op: SqlSetOp) =
        match op with
        | SqlSetOp.Union
        | SqlSetOp.UnionByName -> "UNION"
        | SqlSetOp.Intersect -> "INTERSECT"
        | SqlSetOp.Except -> "EXCEPT"

    let private join (separator: string) (items: string list) = String.Join(separator, items)

    /// Files read as a table: the same text for the same files read alike.
    let files (read: SqlFiles) =
        let list (values: SqlOptionValue list) = "[" + (values |> List.map (fun v -> quote v.Text) |> join ", ") + "]"
        match read.Function, read.Paths with
        | None, path :: _ -> quote path.Text
        | _ ->
            let option (o: SqlOption) =
                let value = if o.Fields.IsEmpty then list o.Values else "{" + (o.Fields |> List.map (fun (n, v) -> quote n.Text + ": " + quote v.Text) |> join ", ") + "}"
                o.Name.Text.ToLowerInvariant() + " := " + value
            let name = match read.Function with Some name -> name.Text.ToLowerInvariant() | None -> ""
            name + "(" + (list read.Paths :: List.map option read.Options |> join ", ") + ")"

    let rec private typeName (t: SqlTypeName) =
        if t.Name = "ARRAY" && t.Arguments.Length = 1 then typeName t.Arguments.Head + "[" + (t.Parameters |> List.map string |> String.concat "") + "]"
        elif not t.Fields.IsEmpty then t.Name + "(" + (List.map2 (fun f part -> name f + " " + typeName part) t.Fields t.Arguments |> String.concat ", ") + ")"
        elif not t.Arguments.IsEmpty then t.Name + "(" + (t.Arguments |> List.map typeName |> String.concat ", ") + ")"
        elif t.Parameters.IsEmpty then t.Name
        else t.Name + "(" + (t.Parameters |> List.map string |> String.concat ", ") + ")"

    let private not' (negated: bool) = if negated then "NOT " else ""

    let rec expression (e: SqlExpr) : string =
        Kaminari.Samidare.IR.Depth.check ()
        match e.Kind with
        | SqlExprKind.Literal value -> literal value
        | SqlExprKind.Column parts -> qualified parts
        | SqlExprKind.Unary(SqlUnaryOp.Not, operand) -> $"(NOT {expression operand})"
        | SqlExprKind.Unary(SqlUnaryOp.Negate, operand) -> $"(-{expression operand})"
        | SqlExprKind.Unary(SqlUnaryOp.Plus, operand) -> $"(+{expression operand})"
        | SqlExprKind.Unary(SqlUnaryOp.BitNot, operand) -> $"(~{expression operand})"
        | SqlExprKind.Binary(op, left, right) -> $"({expression left} {binaryOp op} {expression right})"
        | SqlExprKind.IsNull(operand, negated) -> $"({expression operand} IS {not' negated}NULL)"
        | SqlExprKind.IsDistinctFrom(left, right, negated) -> $"({expression left} IS {not' negated}DISTINCT FROM {expression right})"
        | SqlExprKind.Between(operand, low, high, negated) ->
            $"({expression operand} {not' negated}BETWEEN {expression low} AND {expression high})"
        | SqlExprKind.InList(operand, items, negated) ->
            let list = items |> List.map expression |> join ", "
            $"({expression operand} {not' negated}IN ({list}))"
        | SqlExprKind.InSubquery(operand, q, negated) -> $"({expression operand} {not' negated}IN ({query q}))"
        | SqlExprKind.Quantified(operand, op, all, q) ->
            let quantifier = if all then "ALL" else "ANY"
            $"({expression operand} {binaryOp op} {quantifier} ({query q}))"
        | SqlExprKind.Like(operand, pattern, escape, negated) ->
            let escape = escape |> Option.map (fun e -> " ESCAPE " + expression e) |> Option.defaultValue ""
            $"({expression operand} {not' negated}LIKE {expression pattern}{escape})"
        | SqlExprKind.ILike(operand, pattern, escape, negated) ->
            let escape = escape |> Option.map (fun e -> " ESCAPE " + expression e) |> Option.defaultValue ""
            $"({expression operand} {not' negated}ILIKE {expression pattern}{escape})"
        | SqlExprKind.RLike(operand, pattern, negated) -> $"({expression operand} {not' negated}RLIKE {expression pattern})"
        | SqlExprKind.Row items -> "(" + (items |> List.map expression |> join ", ") + ")"
        | SqlExprKind.AllColumns -> "ALL"
        | SqlExprKind.Exists q -> $"(EXISTS ({query q}))"
        | SqlExprKind.ScalarSubquery q -> $"({query q})"
        | SqlExprKind.Case(operand, whens, otherwise) ->
            let builder = StringBuilder("(CASE")
            operand |> Option.iter (fun o -> builder.Append(' ').Append(expression o) |> ignore)
            for test, value in whens do
                builder.Append(" WHEN ").Append(expression test).Append(" THEN ").Append(expression value) |> ignore
            otherwise |> Option.iter (fun o -> builder.Append(" ELSE ").Append(expression o) |> ignore)
            builder.Append(" END)").ToString()
        | SqlExprKind.Series s -> series s
        | SqlExprKind.Cast(operand, t, isTry) -> $"""{(if isTry then "TRY_CAST" else "CAST")}({expression operand} AS {typeName t})"""
        | SqlExprKind.Extract(field, operand) -> $"EXTRACT({field} FROM {expression operand})"
        | SqlExprKind.Subscript(target, key) -> $"({expression target}[{expression key}])"
        | SqlExprKind.Field(target, field) -> $"({expression target}).{name field}"
        | SqlExprKind.StructLiteral fields -> "{" + (fields |> List.map (fun (f, v) -> $"{quote f.Text}: {expression v}") |> join ", ") + "}"
        | SqlExprKind.StructInsert(target, fields) ->
            let inserted = fields |> List.map (fun (f, v) -> $"{name f} := {expression v}") |> join ", "
            $"struct_insert({expression target}, {inserted})"
        | SqlExprKind.ToColumn(operand, t, _) -> $"CAST({expression operand} AS {t.Display})"
        | SqlExprKind.ListParameter list -> list.Name
        | SqlExprKind.ArrayLiteral items -> "[" + (items |> List.map expression |> join ", ") + "]"
        | SqlExprKind.Slice(target, low, high, step) ->
            let bound (e: SqlExpr option) = e |> Option.map expression |> Option.defaultValue ""
            match step with
            | None -> $"({expression target}[{bound low}:{bound high}])"
            | Some step ->
                let high = match high with Some high -> expression high | None -> "-"
                $"({expression target}[{bound low}:{high}:{expression step}])"
        | SqlExprKind.Lambda(parameters, body) ->
            match parameters with
            | [ item ] -> $"{name item} -> {expression body}"
            | _ -> "(" + (parameters |> List.map name |> join ", ") + $") -> {expression body}"
        | SqlExprKind.MapLiteral entries ->
            "MAP {" + (entries |> List.map (fun (k, v) -> $"{expression k}: {expression v}") |> join ", ") + "}"
        | SqlExprKind.Function({ Name = [ { Text = ("list_zip" | "array_zip") as zip } ]; Arguments = { Kind = SqlExprKind.StructLiteral lists } :: shortest }) ->
            let named = lists |> List.map (fun (list, v) -> $"{name list} := {expression v}")
            zip + "(" + (named @ (shortest |> List.map expression) |> join ", ") + ")"
        | SqlExprKind.Function({ Name = [ { Text = unnest } ]; Arguments = [ list; { Kind = SqlExprKind.Literal(SqlLiteral.Integer depth) } ] }) when unnest.Equals("unnest", StringComparison.OrdinalIgnoreCase) ->
            $"unnest({expression list}, max_depth := {depth})"
        | SqlExprKind.Function({ Name = [ { Text = update } ]; Arguments = [ target; { Kind = SqlExprKind.StructLiteral fields } ] }) when update.Equals("struct_update", StringComparison.OrdinalIgnoreCase) ->
            let changed = fields |> List.map (fun (f, v) -> $"{name f} := {expression v}") |> join ", "
            $"struct_update({expression target}, {changed})"
        | SqlExprKind.Function call ->
            let arguments =
                if call.Star then "*"
                else
                    (if call.Distinct then "DISTINCT " else "")
                    + (call.Arguments |> List.map expression |> join ", ")
                    + (if call.OrderBy.IsEmpty then "" else " ORDER BY " + (call.OrderBy |> List.map orderItem |> join ", "))
                    + (if call.IgnoreNulls then " IGNORE NULLS" else "")
            let filter = call.Filter |> Option.map (fun f -> " FILTER (WHERE " + expression f + ")") |> Option.defaultValue ""
            let over =
                match call.Over with
                | Some { Base = Some named; PartitionBy = []; OrderBy = []; Frame = None } -> " OVER " + name named
                | Some w -> " OVER (" + window w + ")"
                | None -> ""
            $"{qualified call.Name}({arguments}){filter}{over}"

    and private window (w: SqlWindow) =
        [ match w.Base with
          | Some named -> yield name named
          | None -> ()
          if not w.PartitionBy.IsEmpty then yield "PARTITION BY " + (w.PartitionBy |> List.map expression |> join ", ")
          if not w.OrderBy.IsEmpty then yield "ORDER BY " + (w.OrderBy |> List.map orderItem |> join ", ")
          match w.Frame with
          | Some frame -> yield frameText frame
          | None -> () ]
        |> join " "

    and private frameText (frame: SqlFrame) =
        let unit =
            match frame.Unit with
            | SqlFrameUnit.Rows -> "ROWS"
            | SqlFrameUnit.Range -> "RANGE"
            | SqlFrameUnit.Groups -> "GROUPS"
        let bound (b: SqlFrameBound) =
            match b with
            | SqlFrameBound.UnboundedPreceding -> "UNBOUNDED PRECEDING"
            | SqlFrameBound.Preceding e -> expression e + " PRECEDING"
            | SqlFrameBound.CurrentRow -> "CURRENT ROW"
            | SqlFrameBound.Following e -> expression e + " FOLLOWING"
            | SqlFrameBound.UnboundedFollowing -> "UNBOUNDED FOLLOWING"
        let excluded =
            match frame.Exclude with
            | None -> ""
            | Some Kaminari.Samidare.IR.FrameExclusion.CurrentRow -> " EXCLUDE CURRENT ROW"
            | Some Kaminari.Samidare.IR.FrameExclusion.Group -> " EXCLUDE GROUP"
            | Some Kaminari.Samidare.IR.FrameExclusion.Ties -> " EXCLUDE TIES"
        match frame.End with
        | Some last -> $"{unit} BETWEEN {bound frame.Start} AND {bound last}{excluded}"
        | None -> $"{unit} {bound frame.Start}{excluded}"

    and private orderItem (item: SqlOrderItem) =
        let direction =
            match item.Direction with
            | SqlSortDirection.Default -> ""
            | SqlSortDirection.Ascending -> " ASC"
            | SqlSortDirection.Descending -> " DESC"
        let nulls =
            match item.Nulls with
            | SqlNullOrder.Default -> ""
            | SqlNullOrder.First -> " NULLS FIRST"
            | SqlNullOrder.Last -> " NULLS LAST"
        expression item.Expr + direction + nulls

    and private series (s: SqlSeries) =
        let arguments = (s.Arguments |> List.map expression) @ (s.Type |> Option.toList |> List.map (fun t -> "type := " + typeName t))
        s.Name + "(" + join ", " arguments + ")"

    and private alias (a: SqlTableAlias option) =
        match a with
        | None -> ""
        | Some a when a.Columns.IsEmpty -> " AS " + name a.Name
        | Some a -> " AS " + name a.Name + "(" + (a.Columns |> List.map name |> join ", ") + ")"

    and private tableRef (t: SqlTableRef) =
        Kaminari.Samidare.IR.Depth.check ()
        match t with
        | SqlTableRef.Table(parts, version, a, _) -> qualified parts + (match version with Some version -> " " + version.Written | None -> "") + alias a
        | SqlTableRef.Files(read, a, _) -> files read + alias a
        | SqlTableRef.Derived(q, a, _) -> "(" + query q + ")" + alias a
        | SqlTableRef.Lateral(q, a, _) -> "LATERAL (" + query q + ")" + alias a
        | SqlTableRef.Unnest(e, ordinality, a, _) -> "UNNEST(" + (e |> List.map expression |> join ", ") + ")" + (if ordinality then " WITH ORDINALITY" else "") + alias a
        | SqlTableRef.Call(call, ordinality, a, span) -> expression { Kind = SqlExprKind.Function call; Span = span } + (if ordinality then " WITH ORDINALITY" else "") + alias a
        | SqlTableRef.Series(s, a, _) ->
            series s + (if s.Ordinality then " WITH ORDINALITY" else "") + alias a
        | SqlTableRef.Pivot(source, pivot, a, _) ->
            let aggregate (e, named: SqlIdentifier option) = expression e + (match named with Some n -> " AS " + name n | None -> "")
            let value (e, label: string option) = expression e + (match label with Some l -> " AS " + quote l | None -> "")
            let on (c: SqlPivotColumn) = expression c.Column + " IN (" + (c.Values |> List.map value |> join ", ") + ")"
            let keys = match pivot.GroupBy with Some keys -> " GROUP BY " + (keys |> List.map qualified |> join ", ") | None -> ""
            tableRef source + " PIVOT (" + (pivot.Aggregates |> List.map aggregate |> join ", ") + " FOR " + (pivot.On |> List.map on |> join " ") + keys + ")" + alias a
        | SqlTableRef.Unpivot(source, unpivot, a, _) ->
            let item =
                function
                | SqlUnpivotItem.Expr(e, None) -> expression e
                | SqlUnpivotItem.Expr(e, Some label) -> expression e + " AS " + quote label
                | SqlUnpivotItem.Star(changes, _) -> "*" + (if changes.Exclude.IsEmpty then "" else " EXCLUDE (" + (changes.Exclude |> List.map name |> join ", ") + ")")
            tableRef source + " UNPIVOT " + (if unpivot.IncludesNulls then "INCLUDE NULLS " else "") + "(" + name unpivot.Value + " FOR " + name unpivot.Name + " IN (" + (unpivot.Items |> List.map item |> join ", ") + "))" + alias a
        | SqlTableRef.Join(left, right, kind, condition, _) ->
            let rec textOf (kind: SqlJoinKind) =
                match kind with
                | SqlJoinKind.Inner -> "JOIN"
                | SqlJoinKind.Left -> "LEFT JOIN"
                | SqlJoinKind.Right -> "RIGHT JOIN"
                | SqlJoinKind.Full -> "FULL JOIN"
                | SqlJoinKind.Cross -> "CROSS JOIN"
                | SqlJoinKind.Semi -> "SEMI JOIN"
                | SqlJoinKind.Anti -> "ANTI JOIN"
                | SqlJoinKind.AsOf kind -> "ASOF " + textOf kind
            let kindText = if condition = SqlJoinCondition.Natural then "NATURAL " + textOf kind else textOf kind
            let conditionText =
                match condition with
                | SqlJoinCondition.Natural -> ""
                | SqlJoinCondition.On e -> " ON " + expression e
                | SqlJoinCondition.Using columns -> " USING (" + (columns |> List.map name |> join ", ") + ")"
                | SqlJoinCondition.None -> ""
            $"({tableRef left} {kindText} {tableRef right}{conditionText})"

    and private groupingItem (g: SqlGroupingItem) =
        let items (gs: SqlGroupingItem list) = gs |> List.map groupingItem |> join ", "
        match g with
        | SqlGroupingItem.Expr e -> expression e
        | SqlGroupingItem.All _ -> "ALL"
        | SqlGroupingItem.Set(exprs, _) -> "(" + (exprs |> List.map expression |> join ", ") + ")"
        | SqlGroupingItem.Rollup(gs, _) -> "ROLLUP (" + items gs + ")"
        | SqlGroupingItem.Cube(gs, _) -> "CUBE (" + items gs + ")"
        | SqlGroupingItem.GroupingSets(gs, _) -> "GROUPING SETS (" + items gs + ")"

    and private select (s: SqlSelect) =
        let item (i: SqlSelectItem) =
            match i with
            | SqlSelectItem.Wildcard(qualifier, changes, _) ->
                let star = match qualifier with Some q -> qualified q + ".*" | None -> "*"
                let excluded = if changes.Exclude.IsEmpty then "" else " EXCLUDE (" + (changes.Exclude |> List.map name |> join ", ") + ")"
                let replaced = if changes.Replace.IsEmpty then "" else " REPLACE (" + (changes.Replace |> List.map (fun (e, n) -> expression e + " AS " + name n) |> join ", ") + ")"
                let renamed = if changes.Rename.IsEmpty then "" else " RENAME (" + (changes.Rename |> List.map (fun (a, b) -> name a + " AS " + name b) |> join ", ") + ")"
                star + excluded + replaced + renamed
            | SqlSelectItem.Expr(e, None) -> expression e
            | SqlSelectItem.Expr(e, Some a) -> expression e + " AS " + name a
        [ yield "SELECT " + (if s.Distinct then "DISTINCT " else "") + (if s.DistinctOn.IsEmpty then "" else "ON (" + (s.DistinctOn |> List.map expression |> join ", ") + ") ") + (s.Items |> List.map item |> join ", ")
          if not s.From.IsEmpty then yield "FROM " + (s.From |> List.map tableRef |> join ", ")
          match s.Where with
          | Some w -> yield "WHERE " + expression w
          | None -> ()
          if not s.GroupBy.IsEmpty then yield "GROUP BY " + (s.GroupBy |> List.map groupingItem |> join ", ")
          match s.Having with
          | Some h -> yield "HAVING " + expression h
          | None -> ()
          if not s.Windows.IsEmpty then
              yield "WINDOW " + (s.Windows |> List.map (fun (n, w) -> name n + " AS (" + window w + ")") |> join ", ")
          match s.Qualify with
          | Some q -> yield "QUALIFY " + expression q
          | None -> () ]
        |> join " "

    and private body (b: SqlQueryBody) =
        Kaminari.Samidare.IR.Depth.check ()
        match b with
        | SqlQueryBody.Select s -> select s
        | SqlQueryBody.Nested q -> "(" + query q + ")"
        | SqlQueryBody.Values(rows, _) ->
            "VALUES " + (rows |> List.map (fun row -> "(" + (row |> List.map expression |> join ", ") + ")") |> join ", ")
        | SqlQueryBody.SetOperation(op, all, left, right, _) ->
            $"""({body left}) {setOperation op}{(if all then " ALL" else "")}{(if op = SqlSetOp.UnionByName then " BY NAME" else "")} ({body right})"""

    and query (q: SqlQuery) : string =
        [ if not q.With.IsEmpty then
              let cte (c: SqlCommonTable) =
                  let columns = if c.Columns.IsEmpty then "" else "(" + (c.Columns |> List.map name |> join ", ") + ")"
                  name c.Name + columns + " AS (" + query c.Query + ")"
              yield "WITH " + (if q.Recursive then "RECURSIVE " else "") + (q.With |> List.map cte |> join ", ")
          yield body q.Body
          if not q.OrderBy.IsEmpty then yield "ORDER BY " + (q.OrderBy |> List.map orderItem |> join ", ")
          match q.Limit with
          | Some l when not q.Ties -> yield "LIMIT " + expression l
          | _ -> ()
          match q.Offset with
          | Some o -> yield "OFFSET " + expression o
          | None -> ()
          match q.Limit with
          | Some l when q.Ties -> yield "FETCH FIRST " + expression l + " ROWS WITH TIES"
          | _ -> () ]
        |> join " "
