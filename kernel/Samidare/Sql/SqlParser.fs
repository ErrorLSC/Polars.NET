namespace Kaminari.Samidare.Sql

open System
open Kaminari.Samidare.IR

module internal SqlOptionValues =
    /// A value given beside the text, as the text an option takes.
    let textOf (value: LiteralValue) : string =
        let invariant = Globalization.CultureInfo.InvariantCulture
        match value with
        | LiteralValue.Date d -> d.ToString("yyyy-MM-dd", invariant)
        | LiteralValue.TimeOnly t -> t.ToString("HH:mm:ss.FFFFFFF", invariant)
        | LiteralValue.DateTime t -> t.ToString("yyyy-MM-dd HH:mm:ss.FFFFFFF", invariant)
        | LiteralValue.DateTimeOffset t -> t.ToString("yyyy-MM-dd HH:mm:ss.FFFFFFFzzz", invariant)
        | other -> Convert.ToString(other.BoxedValue, invariant)

/// Reads SQL text into the syntax tree (SqlAst.fs): recursive descent for queries, precedence climbing for
/// expressions. It checks the grammar only; names, types and meaning are the binder's.
///
/// Expression precedence, loosest first: OR; AND; NOT; comparisons, IS, [NOT] IN, BETWEEN, LIKE (which do not
/// chain); `||`; `+ -`; `* / %`; unary `- +`. Set operations: INTERSECT before UNION and EXCEPT, left to right; the
/// query's ORDER BY and limits apply to the whole set operation. In FROM, JOIN binds before the comma.
module internal SqlParser =

    /// Keywords a misspelt word may have meant.
    let private suggestable =
        [ "SELECT"; "FROM"; "WHERE"; "GROUP"; "BY"; "HAVING"; "ORDER"; "LIMIT"; "UNION"; "INTERSECT"; "EXCEPT"; "JOIN"
          "LEFT"; "RIGHT"; "INNER"; "OUTER"; "CROSS"; "ON"; "USING"; "AS"; "AND"; "OR"; "NOT"; "IN"; "BETWEEN"; "LIKE"
          "CASE"; "WHEN"; "THEN"; "ELSE"; "END"; "DISTINCT"; "WITH"; "OVER"; "PARTITION"; "ROLLUP"; "EXISTS"; "NULLS"
          "OFFSET"; "FETCH"; "CAST"; "DESC"; "ASC" ]

    /// The functions of FROM that read files.
    let fileFunctions =
        System.Collections.Frozen.FrozenSet.ToFrozenSet(
            [ "read_parquet"; "parquet_scan"; "read_csv"; "read_csv_auto"; "read_json"; "read_json_auto"; "read_ndjson"; "read_ndjson_auto"; "read_arrow"; "read_ipc"; "read_feather"; "read_avro"; "read_orc"; "read_xlsx"; "read_excel"; "delta_scan"
              "glob"; "read_text"; "read_blob"; "read_json_objects"; "read_json_objects_auto"; "read_ndjson_objects" ],
            StringComparer.OrdinalIgnoreCase)

    /// Words read with a parenthesis behind them as something else than a function's name, or as a function whose arguments have a grammar of their own, that are not reserved.
    let ownFunctions =
        System.Collections.Frozen.FrozenSet.ToFrozenSet(
            [ "any"; "some"; "columns"; "values"; "rollup"; "cube"; "array"; "interval"; "row"; "repeat_row"; "position"; "extract"; "range"; "generate_series"; "struct_pack"; "struct_insert"; "struct_update"; "percentile_cont"; "percentile_disc" ],
            StringComparer.OrdinalIgnoreCase)

    /// The edit distance of two words, ignoring case (insertions, deletions, substitutions, adjacent swaps).
    let private distance (a: string) (b: string) =
        let a, b = a.ToUpperInvariant(), b.ToUpperInvariant()
        let d = Array2D.zeroCreate (a.Length + 1) (b.Length + 1)
        for i in 0 .. a.Length do d.[i, 0] <- i
        for j in 0 .. b.Length do d.[0, j] <- j
        for i in 1 .. a.Length do
            for j in 1 .. b.Length do
                let cost = if a.[i - 1] = b.[j - 1] then 0 else 1
                d.[i, j] <- min (min (d.[i - 1, j] + 1) (d.[i, j - 1] + 1)) (d.[i - 1, j - 1] + cost)
                if i > 1 && j > 1 && a.[i - 1] = b.[j - 2] && a.[i - 2] = b.[j - 1] then
                    d.[i, j] <- min d.[i, j] (d.[i - 2, j - 2] + 1)
        d.[a.Length, b.Length]

    /// The words a statement begins with.
    let private statements = [ "COPY"; "CREATE"; "DROP"; "INSERT"; "UPDATE"; "DELETE"; "MERGE"; "TRUNCATE"; "ALTER"; "OPTIMIZE"; "VACUUM"; "RESTORE" ]

    /// The one of `words` a word is a likely misspelling of.
    let private near (words: string list) (word: string) =
        if word.Length < 2 then None
        else
            let limit = if word.Length <= 4 then 1 else 2
            words
            |> List.map (fun k -> k, distance word k)
            |> List.filter (fun (k, d) -> d > 0 && d <= limit && not (String.Equals(k, word, StringComparison.OrdinalIgnoreCase)))
            |> List.sortBy snd
            |> List.tryHead
            |> Option.map fst

    /// The keyword a word is a likely misspelling of.
    let private nearKeyword (word: string) = near suggestable word

    /// Deeper nesting than this is refused (a deeper text is not a query a person wrote).
    let private maxDepth = 200

    type private Parser(dialect: SqlDialect, text: string, tokens: SqlToken array, parameter: SqlToken -> SqlExprKind) =
        let mutable pos = 0
        let mutable lastEnd = 0
        let mutable depth = 0
        /// The token position of the last alias taken without AS, to explain a misspelt keyword read as one.
        let mutable lastImplicitAlias = -1
        /// Whether a query starts at a token position, once read (nested `((SELECT` would be read again per level).
        let startsQuery = System.Collections.Generic.Dictionary<int, bool>()
        /// The files read as tables, by where they stand (a text tried as a query may be read twice).
        let files = System.Collections.Generic.SortedDictionary<int, SqlFiles>()

        /// The tables named in a FROM: a table, a view or a common table expression.
        let tables = System.Collections.Generic.Dictionary<string, SqlTableRead>()

        /// The files the text reads as tables, in order, and the tables it names.
        member _.Reads : SqlReads = { Files = List.ofSeq files.Values; Tables = List.ofSeq tables.Values }

        /// The same of what is read from here on.
        member _.ReadsNothing() =
            files.Clear()
            tables.Clear()

        member _.ReadsTable(table: SqlTableRead) = tables.TryAdd(table.Written, table) |> ignore
        member this.ReadsTable(name: SqlName) = this.ReadsTable { Name = name; Version = None }

        member _.Peek = tokens.[pos]
        member _.PeekAt(k: int) = tokens.[min (pos + k) (tokens.Length - 1)]
        member _.TokenAt(at: int) = tokens.[at]
        member _.Position = pos
        member _.Rewind(p: int) =
            pos <- p
            lastEnd <- if p = 0 then 0 else tokens.[p - 1].Span.End

        member _.Advance() =
            let t = tokens.[pos]
            if pos < tokens.Length - 1 then pos <- pos + 1
            lastEnd <- t.Span.End
            t

        /// The span from `start` (a token's start offset) to the end of the last token taken.
        member _.SpanFrom(start: int) : SqlSpan = { Start = start; Length = max 0 (lastEnd - start) }

        member _.Fail<'T>(reason: string, span: SqlSpan, ?suggestion: string) : 'T =
            raise (SqlException(reason, text, span, suggestion))

        member this.Describe(t: SqlToken) =
            match t.Kind with
            | SqlTokenKind.End -> "the end of the text"
            | SqlTokenKind.String -> $"the string '{t.Text}'"
            | SqlTokenKind.QuotedIdentifier -> $"the name \"{t.Text}\""
            | SqlTokenKind.Parameter -> $"the value {this.Written t}"
            | _ -> $"'{t.Text}'"

        /// A token as it stands in the text: `@day`, `{day}`.
        member _.Written(t: SqlToken) = text.Substring(t.Span.Start, t.Span.Length)

        /// Refuses one value where IN stands before a list's name.
        member this.NotAList<'T>(value: SqlExpr) : 'T =
            let written = text.Substring(value.Span.Start, value.Span.Length)
            this.Fail($"IN needs a list, and {written} is one value", value.Span, $"Give it a list (an empty one for no values), or write IN ({written}).")

        /// Refuses an item of `clause` (read from the token at `from` on) that is a value given beside the text: the same for every row, it orders and groups nothing.
        member this.NotByValue(from: int, clause: string) =
            if tokens.[from].Kind = SqlTokenKind.Parameter && pos = from + 1 then
                this.Fail($"{clause} the value {this.Written tokens.[from]}, which is the same for every row", tokens.[from].Span, "A value is never a column's name: write the name in the text, for one of several by CASE.")

        /// Fails at the next token: expected `what` `where`, with a keyword the token may misspell.
        member this.Expected<'T>(what: string, where: string) : 'T =
            let t = this.Peek
            let where = if String.IsNullOrEmpty where then "" else " " + where
            let near = if t.Kind = SqlTokenKind.Word then nearKeyword t.Text else None
            let afterAlias =
                // `SELECT a FORM t`: FORM was taken as a's alias, and t is unexpected.
                if lastImplicitAlias >= 0 && lastImplicitAlias = pos - 1 then
                    let alias = tokens.[lastImplicitAlias]
                    nearKeyword alias.Text |> Option.map (fun k -> k, alias)
                else None
            if t.Kind = SqlTokenKind.Parameter && this.Written t = "?" then
                this.Fail($"Expected {what}{where}, found a ?", t.Span, "A ? is the place of a value given beside the text, and no operator: whether JSON has a key, PostgreSQL's j ? 'key', is json_exists(j, 'key').")
            if t.Kind = SqlTokenKind.Parameter then
                this.Fail($"Expected {what}{where}, found {this.Describe t}", t.Span, "What is given beside the text is a value, never a name or a part of SQL: write those in the text.")
            match afterAlias with
            | Some(keyword, alias) ->
                this.Fail(
                    $"Expected {what}{where}, found {this.Describe t}",
                    t.Span,
                    $"Did you mean {keyword}? '{alias.Text}' was read as an alias of what precedes it.")
            | None ->
                match near with
                | Some keyword -> this.Fail($"Expected {what}{where}, found {this.Describe t}", t.Span, $"Did you mean {keyword}?")
                | None -> this.Fail($"Expected {what}{where}, found {this.Describe t}", t.Span)

        member this.IsWord(keyword: string, ?ahead: int) =
            let t = this.PeekAt(defaultArg ahead 0)
            t.Kind = SqlTokenKind.Word && String.Equals(t.Text, keyword, StringComparison.OrdinalIgnoreCase)

        member this.IsSymbol(symbol: string, ?ahead: int) =
            let t = this.PeekAt(defaultArg ahead 0)
            t.Kind = SqlTokenKind.Symbol && t.Text = symbol

        member this.AcceptWord(keyword: string) =
            if this.IsWord keyword then this.Advance() |> ignore; true else false

        member this.AcceptSymbol(symbol: string) =
            if this.IsSymbol symbol then this.Advance() |> ignore; true else false

        member this.ExpectWord(keyword: string, where: string) =
            if not (this.AcceptWord keyword) then this.Expected(keyword, where)

        member this.ExpectSymbol(symbol: string, where: string) =
            if not (this.AcceptSymbol symbol) then this.Expected($"'{symbol}'", where)

        member this.Enter(span: SqlSpan) =
            Kaminari.Samidare.IR.Depth.check ()
            depth <- depth + 1
            if depth > maxDepth then this.Fail($"The text nests deeper than {maxDepth} levels", span)

        member _.Leave() = depth <- depth - 1

        // ------------------------------------------------------------------------------------------------------
        // Names
        // ------------------------------------------------------------------------------------------------------

        /// Whether the next token can start a name (a word that is not reserved, or a quoted name).
        member this.AtName(?ahead: int) =
            let t = this.PeekAt(defaultArg ahead 0)
            match t.Kind with
            | SqlTokenKind.QuotedIdentifier -> true
            | SqlTokenKind.Word -> not (SqlLexer.isReserved t.Text)
            | _ -> false

        member this.Identifier(where: string) : SqlIdentifier =
            let t = this.Peek
            match t.Kind with
            | SqlTokenKind.QuotedIdentifier ->
                this.Advance() |> ignore
                { Text = t.Text; Quoted = true; Span = t.Span }
            | SqlTokenKind.Word when not (SqlLexer.isReserved t.Text) ->
                this.Advance() |> ignore
                { Text = t.Text; Quoted = false; Span = t.Span }
            | SqlTokenKind.Word ->
                this.Fail($"Expected a name {where}, found the keyword {t.Text.ToUpperInvariant()}", t.Span,
                          $"Quote it to use it as a name: \"{t.Text}\".")
            | _ -> this.Expected("a name", where)

        /// `a`, `a.b`, `a.b.c`.
        member this.Name(where: string) : SqlName =
            let first = this.Identifier where
            let parts = ResizeArray [ first ]
            while this.IsSymbol "." && this.AtName 1 do
                this.Advance() |> ignore
                parts.Add(this.Identifier where)
            List.ofSeq parts

        /// Whether SEMI JOIN or ANTI JOIN comes next (the words alone are names).
        member this.AtSemiJoin() = (this.IsWord "SEMI" || this.IsWord "ANTI") && this.IsWord("JOIN", 1)

        /// Whether an ASOF JOIN of some kind comes next (the word alone is a name).
        member this.AtAsOfJoin() =
            this.IsWord "ASOF"
            && ([ "JOIN"; "INNER"; "LEFT"; "RIGHT"; "FULL"; "NATURAL"; "CROSS" ] |> List.exists (fun k -> this.IsWord(k, 1)) || (this.IsWord("SEMI", 1) || this.IsWord("ANTI", 1)) && this.IsWord("JOIN", 2))

        /// `[AS] alias [(columns)]`; without AS only a non-reserved word or a quoted name.
        member this.Alias(where: string) : SqlTableAlias option =
            let explicitAs = this.AcceptWord "AS"
            // (`DELETE FROM t RETURNING *` names no alias, and is told what it asks for.)
            if explicitAs || this.AtName() && not (this.IsWord "RETURNING" && not (this.IsSymbol("(", 1)) && (this.IsSymbol("*", 1) || this.AtName 1)) && not (this.AtSemiJoin()) && not (this.AtAsOfJoin()) && not (this.AtUnpivot()) && not (this.AtPivot()) then
                let aliasPosition = this.Position
                let name = this.Identifier where
                if not explicitAs && not name.Quoted then lastImplicitAlias <- aliasPosition
                let columns =
                    if this.IsSymbol "(" then this.Parenthesized(fun () -> this.CommaList(fun () -> this.Identifier "in the column list of an alias"))
                    else []
                Some { Name = name; Columns = columns }
            else None

        member this.Parenthesized<'T>(inner: unit -> 'T) : 'T =
            let opening = this.Peek.Span
            this.ExpectSymbol("(", "")
            let value = inner ()
            if not (this.AcceptSymbol ")") then
                this.Fail($"Expected ')' to close the '(' at line {fst (SqlException.Position(text, opening.Start))}, column {snd (SqlException.Position(text, opening.Start))}, found {this.Describe this.Peek}", this.Peek.Span)
            value

        member this.CommaList<'T>(item: unit -> 'T) : 'T list =
            let items = ResizeArray [ item () ]
            while this.AcceptSymbol "," do
                items.Add(item ())
            List.ofSeq items

        // ------------------------------------------------------------------------------------------------------
        // Queries
        // ------------------------------------------------------------------------------------------------------

        /// Whether the tokens from `ahead` start a query: SELECT or WITH, or opening parentheses around a query that
        /// a set operation, ORDER BY or a limit continues or the enclosing parenthesis closes (`((SELECT ..) + 1)` is
        /// an expression), decided by reading it.
        member this.StartsQuery(ahead: int) =
            // VALUES is a query only before its first row's parenthesis (otherwise a name).
            let opens (k: int) = this.IsWord("SELECT", k) || this.IsWord("WITH", k) || (this.IsWord("VALUES", k) && this.IsSymbol("(", k + 1)) || this.StartsUnpivot k || this.StartsPivot k
                                     || not dialect.IsSpark && (this.IsWord("FROM", k) || this.StartsTable k)
            if opens ahead then true
            elif this.IsSymbol("(", ahead) then
                let mutable k = ahead
                while this.IsSymbol("(", k) do
                    k <- k + 1
                if not (opens k) then false
                else
                    match startsQuery.TryGetValue(this.Position + ahead) with
                    | true, known -> known
                    | _ ->
                        let saved, savedDepth, savedAlias = this.Position, depth, lastImplicitAlias
                        this.Rewind(saved + ahead)
                        let isQuery =
                            try
                                this.Parenthesized(fun () -> this.Query()) |> ignore
                                this.IsSymbol ")" || this.IsWord "UNION" || this.IsWord "INTERSECT" || this.IsWord "EXCEPT"
                                || this.IsWord "ORDER" || this.IsWord "LIMIT" || this.IsWord "OFFSET" || this.IsWord "FETCH"
                            with :? SqlException -> false
                        this.Rewind saved
                        depth <- savedDepth
                        lastImplicitAlias <- savedAlias
                        startsQuery.[saved + ahead] <- isQuery
                        isQuery
            else false

        member this.Query() : SqlQuery =
            let start = this.Peek.Span.Start
            this.Enter this.Peek.Span
            let recursive, ctes = this.CommonTables()
            let body = this.SetExpression()
            let orderBy =
                if this.AcceptWord "ORDER" then
                    this.ExpectWord("BY", "after ORDER")
                    if this.IsWord "ALL" then
                        let all = this.Advance().Span.Start
                        [ this.OrderItemOf(this.Node(SqlExprKind.AllColumns, all), all) ]
                    else this.CommaList(fun () -> this.OrderItem())
                else []
            let mutable limit = None
            let mutable ties = false
            let mutable offset = None
            if this.AcceptWord "LIMIT" then
                limit <- Some(this.Expression())
                if this.AcceptWord "OFFSET" then offset <- Some(this.Expression())
            else
                if this.AcceptWord "OFFSET" then
                    offset <- Some(this.Expression())
                    (this.AcceptWord "ROWS" || this.AcceptWord "ROW") |> ignore
                if this.AcceptWord "FETCH" then
                    if not (this.AcceptWord "FIRST" || this.AcceptWord "NEXT") then this.Expected("FIRST or NEXT", "after FETCH")
                    limit <- Some(if this.IsWord "ROWS" || this.IsWord "ROW" then { Kind = SqlExprKind.Literal(SqlLiteral.Integer "1"); Span = this.Peek.Span } else this.Expression())
                    if not (this.AcceptWord "ROWS" || this.AcceptWord "ROW") then this.Expected("ROWS", "in FETCH FIRST n ROWS ONLY")
                    if this.IsWord "WITH" && this.IsWord("TIES", 1) then
                        let place = this.Advance().Span
                        this.Advance() |> ignore
                        if orderBy.IsEmpty then this.Fail("WITH TIES needs an ORDER BY, which says what rows are tied", place, "Write ORDER BY before FETCH, or ROWS ONLY.")
                        ties <- true
                    elif not (this.AcceptWord "ONLY") then this.Expected("ONLY or WITH TIES", "in FETCH FIRST n ROWS ONLY")
            this.Leave()
            { With = ctes; Recursive = recursive; Body = body; OrderBy = orderBy; Limit = limit; Ties = ties; Offset = offset; Span = this.SpanFrom start }

        /// `WITH [RECURSIVE] name AS (query), ...`, where it is written.
        member this.CommonTables() : bool * SqlCommonTable list =
            if this.AcceptWord "WITH" then
                let recursive = this.AcceptWord "RECURSIVE"
                recursive, this.CommaList(fun () -> this.CommonTable())
            else false, []

        member this.CommonTable() : SqlCommonTable =
            let start = this.Peek.Span.Start
            let name = this.Identifier "for a common table expression"
            let columns =
                if this.IsSymbol "(" then this.Parenthesized(fun () -> this.CommaList(fun () -> this.Identifier "in the column list of a common table expression"))
                else []
            this.ExpectWord("AS", $"after the name of the common table expression {name.Text}")
            // (How its rows are kept is up to the plan, whatever is written here: they are the same.)
            if this.IsWord "MATERIALIZED" then this.Advance() |> ignore
            elif this.IsWord "NOT" && this.IsWord("MATERIALIZED", 1) then
                this.Advance() |> ignore
                this.Advance() |> ignore
            let query = this.Parenthesized(fun () -> this.Query())
            { Name = name; Columns = columns; Query = query; Span = this.SpanFrom start }

        /// UNION and EXCEPT over INTERSECT terms, left to right.
        member this.SetExpression() : SqlQueryBody =
            let start = this.Peek.Span.Start
            let mutable left = this.IntersectTerm()
            let mutable go = true
            while go do
                let op =
                    if this.AcceptWord "UNION" then Some SqlSetOp.Union
                    elif this.AcceptWord "EXCEPT" then Some SqlSetOp.Except
                    else None
                match op with
                | Some op ->
                    let all = this.SetQuantifier()
                    let op =
                        if op = SqlSetOp.Union && this.IsWord "BY" && this.IsWord("NAME", 1) then
                            this.Advance() |> ignore
                            this.Advance() |> ignore
                            SqlSetOp.UnionByName
                        else op
                    let right = this.IntersectTerm()
                    left <- SqlQueryBody.SetOperation(op, all, left, right, this.SpanFrom start)
                | None -> go <- false
            left

        member this.IntersectTerm() : SqlQueryBody =
            let start = this.Peek.Span.Start
            let mutable left = this.QueryPrimary()
            while this.AcceptWord "INTERSECT" do
                let all = this.SetQuantifier()
                let right = this.QueryPrimary()
                left <- SqlQueryBody.SetOperation(SqlSetOp.Intersect, all, left, right, this.SpanFrom start)
            left

        member this.SetQuantifier() =
            if this.AcceptWord "ALL" then true
            else
                this.AcceptWord "DISTINCT" |> ignore
                false

        member this.QueryPrimary() : SqlQueryBody =
            if this.IsWord "SELECT" || (this.IsWord "FROM" && not dialect.IsSpark) then SqlQueryBody.Select(this.Select())
            elif this.IsWord "VALUES" && this.IsSymbol("(", 1) then
                let start = this.Advance().Span.Start
                let rows = this.CommaList(fun () -> this.Parenthesized(fun () -> this.CommaList(fun () -> this.Expression())))
                SqlQueryBody.Values(rows, this.SpanFrom start)
            elif this.IsSymbol "(" then SqlQueryBody.Nested(this.Parenthesized(fun () -> this.Query()))
            elif this.StartsUnpivot 0 then this.UnpivotStatement()
            elif this.StartsPivot 0 then this.PivotStatement()
            elif this.StartsTable 0 && not dialect.IsSpark then
                this.Advance() |> ignore
                let name = this.Name "of a table after TABLE"
                this.ReadsTable name
                this.EveryColumnOf(SqlTableRef.Table(name, None, None, { name.Head.Span with Length = (List.last name).Span.End - name.Head.Span.Start }))
            else this.Expected("SELECT", "to start a query")

        /// Whether `TABLE t` comes `ahead`: SELECT * FROM t (the word alone is a name).
        member this.StartsTable(ahead: int) = this.IsWord("TABLE", ahead) && this.AtName(ahead + 1)

        /// Whether UNPIVOT comes `ahead` as the first word of a statement: a table follows (the word alone is a name).
        member this.StartsUnpivot(ahead: int) = this.IsWord("UNPIVOT", ahead) && (this.AtName(ahead + 1) || this.PeekAt(ahead + 1).Kind = SqlTokenKind.String || this.IsSymbol("(", ahead + 1))

        /// Whether UNPIVOT comes next behind a table: what it takes apart follows, in parentheses.
        member this.AtUnpivot() =
            this.IsWord "UNPIVOT" && (this.IsSymbol("(", 1) || (this.IsWord("INCLUDE", 1) || this.IsWord("EXCLUDE", 1)) && this.IsWord("NULLS", 2))

        /// `UNPIVOT table ON items [INTO NAME name VALUE value]`: SELECT * FROM the table UNPIVOT (value FOR name IN (items)).
        member this.UnpivotStatement() : SqlQueryBody =
            let start = this.Advance().Span.Start
            if this.IsWord "INCLUDE" && this.IsWord("NULLS", 1) then
                this.Fail("INCLUDE NULLS is not written behind the statement's UNPIVOT", this.Peek.Span, "Write SELECT * FROM t UNPIVOT INCLUDE NULLS (value FOR name IN (a, b)).")
            let source = this.TablePrimary()
            this.ExpectWord("ON", "and the columns to take apart, after the table of UNPIVOT")
            let items = this.CommaList(fun () -> this.UnpivotItem())
            let name, value =
                let called (text: string) : SqlIdentifier = { Text = text; Quoted = false; Span = this.SpanFrom start }
                if this.AcceptWord "INTO" then
                    this.ExpectWord("NAME", "and the name of the column of names, after INTO")
                    let name = this.Identifier "of the column of names"
                    this.ExpectWord("VALUE", "and the name of the column of values")
                    let value = this.Identifier "of the column of values"
                    if this.IsSymbol "," then this.SeveralValues()
                    name, value
                else called "name", called "value"
            this.EveryColumnOf(SqlTableRef.Unpivot(source, { Items = items; Name = name; Value = value; IncludesNulls = false }, None, this.SpanFrom start))

        /// SELECT * FROM a table.
        member this.EveryColumnOf(table: SqlTableRef) : SqlQueryBody =
            SqlQueryBody.Select
                { Distinct = false; DistinctOn = []; Items = [ SqlSelectItem.Wildcard(None, SqlStarChanges.None, table.Span) ]; From = [ table ]; Where = None
                  GroupBy = []; Having = None; Windows = []; Qualify = None; Span = table.Span }

        /// Whether PIVOT comes `ahead` as the first word of a statement: a table follows (the word alone is a name).
        member this.StartsPivot(ahead: int) = this.IsWord("PIVOT", ahead) && (this.AtName(ahead + 1) || this.PeekAt(ahead + 1).Kind = SqlTokenKind.String || this.IsSymbol("(", ahead + 1))

        /// Whether PIVOT comes next behind a table: what it makes follows, in parentheses.
        member this.AtPivot() = this.IsWord "PIVOT" && this.IsSymbol("(", 1)

        /// `PIVOT table ON y IN (2000, 2010), q IN (1, 2) [USING sum(x) AS s, ...] [GROUP BY a, b]`: SELECT * FROM the table PIVOT (...).
        member this.PivotStatement() : SqlQueryBody =
            let start = this.Advance().Span.Start
            let source = this.TablePrimary()
            this.ExpectWord("ON", "and the column whose values get columns, after the table of PIVOT")
            let on = this.CommaList(fun () -> this.PivotColumn())
            let aggregates = if this.AcceptWord "USING" then this.CommaList(fun () -> this.PivotAggregate()) else []
            let keys = this.PivotKeys()
            this.EveryColumnOf(SqlTableRef.Pivot(source, { Aggregates = aggregates; On = on; GroupBy = keys }, None, this.SpanFrom start))

        member this.PivotAggregate() : SqlExpr * SqlIdentifier option =
            let e = this.Expression()
            e, (if this.AcceptWord "AS" then Some(this.Identifier "after AS") else None)

        member this.PivotKeys() : SqlName list option =
            if this.AcceptWord "GROUP" then
                this.ExpectWord("BY", "after GROUP")
                Some(this.CommaList(fun () -> this.Name "of a column in the GROUP BY of PIVOT"))
            else None

        /// `y IN (2000, 2010 AS 'last')`.
        member this.PivotColumn() : SqlPivotColumn =
            let column = this.Binary 5 // tighter than IN
            let unlisted (span: SqlSpan) =
                let written = text.Substring(column.Span.Start, column.Span.Length)
                this.Fail("PIVOT needs the values that get columns: which columns a query has is known before a row is read", span, $"List them: {written} IN (value, value AS name, ...). SELECT DISTINCT {written} FROM the table tells which there are.")
            if column.Kind.IsRow then this.Fail("PIVOT on several columns at once is not supported", column.Span, "Write each with values of its own (every combination gets a column), or put them together: a || '_' || b IN ('x_1', 'y_2').")
            if not (this.AcceptWord "IN") then unlisted column.Span
            let bare = this.Peek.Kind = SqlTokenKind.Parameter
            if not bare && not (this.IsSymbol "(") || this.StartsQuery 1 || (this.IsWord("ANY", 1) && (this.IsSymbol(")", 2) || this.IsWord("ORDER", 2))) then unlisted this.Peek.Span
            let value () =
                let value = this.Expression()
                if value.Kind.IsListParameter && this.IsWord "AS" then
                    this.Fail("A list makes a column of each of its values, and AS names one", this.Peek.Span, "Leave the name out: each column is named by its value.")
                let label =
                    if not (this.AcceptWord "AS") then None
                    elif this.Peek.Kind = SqlTokenKind.String then Some(this.Advance().Text)
                    else Some((this.Identifier "or a text after AS").Text)
                value, label
            // `y IN @years`
            if bare then
                let list = this.Primary()
                if not list.Kind.IsListParameter then this.NotAList list
                { Column = column; Values = [ list, None ] }
            else { Column = column; Values = this.Parenthesized(fun () -> this.CommaList value) }

        member this.SeveralValues() : unit =
            this.Fail("UNPIVOT into several columns of values is not supported", this.Peek.Span, "Take one set of columns apart, or write a SELECT for each row's part and UNION ALL between them.")

        member this.UnpivotItem() : SqlUnpivotItem =
            let start = this.Peek.Span.Start
            if this.IsWord "COLUMNS" && this.IsSymbol("(", 1) then
                this.Fail("COLUMNS(...) is not supported in UNPIVOT", this.Peek.Span, "Name the columns, or all but some: * EXCLUDE (id, region).")
            if this.IsSymbol "*" then
                this.Advance() |> ignore
                let changes = this.StarChanges()
                if not changes.Replace.IsEmpty then this.Fail("REPLACE is not supported in UNPIVOT", this.SpanFrom start, "Name the columns, and write the value in place of the column: jan * 2 AS 'jan'.")
                if not changes.Rename.IsEmpty then this.Fail("RENAME is not supported in UNPIVOT", this.SpanFrom start, "Name the columns, each with the name its values go by: jan AS 'January'.")
                SqlUnpivotItem.Star(changes, this.SpanFrom start)
            else
                // `(a, b)`: values of several columns.
                if this.IsSymbol "(" then
                    let mutable k, deep = 1, 1
                    while deep > 0 && this.PeekAt(k).Kind <> SqlTokenKind.End do
                        if this.IsSymbol("(", k) then deep <- deep + 1
                        elif this.IsSymbol(")", k) then deep <- deep - 1
                        elif deep = 1 && this.IsSymbol(",", k) then this.SeveralValues()
                        k <- k + 1
                let e = this.Expression()
                let label =
                    if not (this.AcceptWord "AS") then None
                    elif this.Peek.Kind = SqlTokenKind.String then Some(this.Advance().Text)
                    else Some((this.Identifier "or a text after AS").Text)
                SqlUnpivotItem.Expr(e, label)

        /// The tables made of one by the UNPIVOTs behind it: `[INCLUDE NULLS | EXCLUDE NULLS] (value FOR name IN (items)) [AS] alias`.
        /// And those made by PIVOT: `(aggregates FOR y IN (...) q IN (...) [GROUP BY keys]) [AS] alias`.
        member this.Turned(source: SqlTableRef, start: int) : SqlTableRef =
            if this.AtPivot() then
                this.Advance() |> ignore
                let pivot =
                    this.Parenthesized(fun () ->
                        let aggregates = this.CommaList(fun () -> this.PivotAggregate())
                        this.ExpectWord("FOR", "and the column whose values get columns, in PIVOT (aggregate FOR column IN (...))")
                        let on = ResizeArray [ this.PivotColumn() ]
                        while not (this.IsSymbol ")" || this.IsWord "GROUP") do
                            on.Add(this.PivotColumn())
                        let keys = this.PivotKeys()
                        { Aggregates = aggregates; On = List.ofSeq on; GroupBy = keys })
                let alias = this.Alias "for the rows of PIVOT"
                this.Turned(SqlTableRef.Pivot(source, pivot, alias, this.SpanFrom start), start)
            elif not (this.AtUnpivot()) then source
            else
                this.Advance() |> ignore
                let includes = this.IsWord "INCLUDE"
                if not (this.IsSymbol "(") then
                    this.Advance() |> ignore
                    this.Advance() |> ignore
                let unpivot =
                    this.Parenthesized(fun () ->
                        if this.IsSymbol "(" then this.SeveralValues()
                        let value = this.Identifier "of the column of values, in UNPIVOT (value FOR name IN (...))"
                        this.ExpectWord("FOR", "and the name of the column of names, in UNPIVOT (value FOR name IN (...))")
                        let name = this.Identifier "of the column of names, after FOR"
                        this.ExpectWord("IN", "and the columns to take apart, in UNPIVOT (value FOR name IN (...))")
                        let items = this.Parenthesized(fun () -> this.CommaList(fun () -> this.UnpivotItem()))
                        { Items = items; Name = name; Value = value; IncludesNulls = includes })
                let alias = this.Alias "for the rows of UNPIVOT"
                this.Turned(SqlTableRef.Unpivot(source, unpivot, alias, this.SpanFrom start), start)

        /// `SELECT ... FROM ...`, also `FROM ... SELECT ...`, and `FROM ...` alone, which is SELECT * of it.
        member this.Select() : SqlSelect =
            let start = this.Peek.Span.Start
            let leading = if this.AcceptWord "FROM" then this.CommaList(fun () -> this.TableReference()) else []
            let every = if not leading.IsEmpty && not (this.IsWord "SELECT") then Some(this.SpanFrom start) else None
            if every.IsNone then this.ExpectWord("SELECT", "")
            let distinct =
                if every.IsSome then false
                elif this.AcceptWord "DISTINCT" then true
                else
                    this.AcceptWord "ALL" |> ignore
                    false
            let distinctOn =
                if distinct && this.IsWord "ON" && this.IsSymbol("(", 1) then
                    this.Advance() |> ignore
                    this.Parenthesized(fun () -> this.CommaList(fun () -> this.Expression()))
                else []
            let items =
                match every with
                | Some span -> [ SqlSelectItem.Wildcard(None, SqlStarChanges.None, span) ]
                | None -> this.CommaList(fun () -> this.SelectItem())
            let from = if leading.IsEmpty && this.AcceptWord "FROM" then this.CommaList(fun () -> this.TableReference()) else leading
            let where = if this.AcceptWord "WHERE" then Some(this.Expression()) else None
            let groupBy =
                if this.AcceptWord "GROUP" then
                    this.ExpectWord("BY", "after GROUP")
                    if this.IsWord "ALL" then [ SqlGroupingItem.All(this.Advance().Span) ]
                    else this.CommaList(fun () -> this.GroupingItem())
                else []
            let having = if this.AcceptWord "HAVING" then Some(this.Expression()) else None
            let windows =
                if this.AcceptWord "WINDOW" then
                    this.CommaList(fun () ->
                        let name = this.Identifier "after WINDOW"
                        this.ExpectWord("AS", "after a window's name")
                        if not (this.IsSymbol "(") then this.Expected("'(' and the window", "after AS")
                        name, this.Window())
                else []
            let qualify = if this.AcceptWord "QUALIFY" then Some(this.Expression()) else None
            { Distinct = distinct; DistinctOn = distinctOn; Items = items; From = from; Where = where; GroupBy = groupBy; Having = having; Windows = windows; Qualify = qualify
              Span = this.SpanFrom start }

        member this.SelectItem() : SqlSelectItem =
            let start = this.Peek.Span.Start
            if this.IsSymbol "*" then
                this.Advance() |> ignore
                let changes = this.StarChanges()
                SqlSelectItem.Wildcard(None, changes, this.SpanFrom start)
            else
                // `t.*`, `s.t.*`: names, each followed by a dot, then a star.
                let mutable k = 0
                while this.AtName k && this.IsSymbol(".", k + 1) do
                    k <- k + 2
                if k > 0 && this.IsSymbol("*", k) then
                    let qualifier = this.Name "before .*"
                    this.ExpectSymbol(".", "")
                    this.ExpectSymbol("*", "")
                    let changes = this.StarChanges()
                    SqlSelectItem.Wildcard(Some qualifier, changes, this.SpanFrom start)
                else
                    let expr = this.Expression()
                    let alias =
                        if this.AcceptWord "AS" then Some(this.Identifier "after AS")
                        elif this.AtName() then
                            lastImplicitAlias <- this.Position
                            Some(this.Identifier "")
                        else None
                    SqlSelectItem.Expr(expr, alias)

        /// `EXCLUDE (a, b)`, `EXCLUDE a`, `REPLACE (e AS a)` and `RENAME (a AS b)` behind a star, any of them, in this order.
        member this.StarChanges() : SqlStarChanges =
            let excluded =
                if this.AcceptWord "EXCLUDE" then
                    let column () = this.Identifier "of a column after EXCLUDE"
                    if this.IsSymbol "(" then this.Parenthesized(fun () -> this.CommaList column) else [ column () ]
                else []
            let replaced =
                if this.AcceptWord "REPLACE" then
                    if not (this.IsSymbol "(") then this.Expected("'(' and the values with their columns' names", "after REPLACE")
                    this.Parenthesized(fun () ->
                        this.CommaList(fun () ->
                            let value = this.Expression()
                            this.ExpectWord("AS", "and the name of the column the value takes the place of")
                            value, this.Identifier "of a column in REPLACE"))
                else []
            let renamed =
                if not dialect.IsSpark && this.AcceptWord "RENAME" then
                    let column () =
                        let column = this.Identifier "of a column after RENAME"
                        this.ExpectWord("AS", "and the column's new name")
                        column, this.Identifier "of the column from here on"
                    if this.IsSymbol "(" then this.Parenthesized(fun () -> this.CommaList column) else [ column () ]
                else []
            let names = excluded @ List.map snd replaced @ List.map fst renamed
            names
            |> List.iteri (fun i name ->
                if names |> List.take i |> List.exists (fun before -> String.Equals(before.Text, name.Text, StringComparison.OrdinalIgnoreCase)) then
                    this.Fail($"The column {name.Text} is named twice behind the star", name.Span, "A column is left out by EXCLUDE or given another value by REPLACE or another name by RENAME, once. For both of these write the column out: * EXCLUDE (a), a + 1 AS b."))
            { Exclude = excluded; Replace = replaced; Rename = renamed }

        member this.GroupingItem() : SqlGroupingItem =
            let start = this.Peek.Span.Start
            let from = this.Position
            this.Enter this.Peek.Span
            let item = this.GroupingItemBody start
            this.NotByValue(from, "GROUP BY names")
            this.Leave()
            item

        member this.GroupingItemBody(start: int) : SqlGroupingItem =
            let groupList () =
                this.Parenthesized(fun () -> if this.IsSymbol ")" then [] else this.CommaList(fun () -> this.GroupingItem()))
            if this.IsWord "ROLLUP" && this.IsSymbol("(", 1) then
                this.Advance() |> ignore
                let items = groupList ()
                SqlGroupingItem.Rollup(items, this.SpanFrom start)
            elif this.IsWord "CUBE" && this.IsSymbol("(", 1) then
                this.Advance() |> ignore
                let items = groupList ()
                SqlGroupingItem.Cube(items, this.SpanFrom start)
            elif this.IsWord "GROUPING" && this.IsWord("SETS", 1) then
                this.Advance() |> ignore
                this.Advance() |> ignore
                let items = groupList ()
                SqlGroupingItem.GroupingSets(items, this.SpanFrom start)
            elif this.IsSymbol "(" && this.IsSymbol(")", 1) then
                this.Advance() |> ignore
                this.Advance() |> ignore
                SqlGroupingItem.Set([], this.SpanFrom start)
            elif this.IsSymbol "(" && not (this.StartsQuery 1) then
                // `(a, b)` is a set of columns; `(a)` and `(a + b) * 2` are expressions.
                let saved = this.Position
                let exprs = this.Parenthesized(fun () -> this.CommaList(fun () -> this.Expression()))
                if exprs.Length > 1 && (this.IsSymbol "," || this.IsSymbol ")" || this.AtGroupByEnd()) then
                    SqlGroupingItem.Set(exprs, this.SpanFrom start)
                else
                    this.Rewind saved
                    SqlGroupingItem.Expr(this.Expression())
            else SqlGroupingItem.Expr(this.Expression())

        /// Whether GROUP BY ends at the next token (a clause, a set operation, the end of a parenthesized query).
        member this.AtGroupByEnd() =
            this.Peek.Kind = SqlTokenKind.End || this.IsSymbol ";"
            || [ "HAVING"; "ORDER"; "LIMIT"; "OFFSET"; "FETCH"; "UNION"; "INTERSECT"; "EXCEPT"; "WINDOW"; "QUALIFY" ] |> List.exists (fun k -> this.IsWord k)

        // ------------------------------------------------------------------------------------------------------
        // FROM
        // ------------------------------------------------------------------------------------------------------

        member this.TableReference() : SqlTableRef =
            let start = this.Peek.Span.Start
            let mutable left = this.TablePrimary()
            let mutable go = true
            while go do
                let applied =
                    if this.IsWord("APPLY", 1) then
                        if this.IsWord "CROSS" then Some(SqlJoinKind.Cross, SqlJoinCondition.None)
                        elif this.IsWord "OUTER" then
                            let on = { Kind = SqlExprKind.Literal(SqlLiteral.Boolean true); Span = this.Peek.Span }
                            Some(SqlJoinKind.Left, SqlJoinCondition.On on)
                        else None
                    else None
                match applied with
                | Some(kind, condition) ->
                    this.Advance() |> ignore
                    this.Advance() |> ignore
                    left <- SqlTableRef.Join(left, this.LateralQuery(this.Peek.Span.Start, "after APPLY"), kind, condition, this.SpanFrom start)
                | None ->
                let mutable natural = false
                let isAsOf = this.AtAsOfJoin()
                if isAsOf then
                    this.Advance() |> ignore
                    if this.IsWord "CROSS" then this.Fail("An ASOF JOIN is not a CROSS JOIN", this.Peek.Span, "Write ASOF JOIN ... ON t.at >= q.at for the nearest of all rows.")
                let kind =
                    if this.AcceptWord "JOIN" then Some SqlJoinKind.Inner
                    elif this.IsWord "INNER" then
                        this.Advance() |> ignore
                        this.ExpectWord("JOIN", "after INNER")
                        Some SqlJoinKind.Inner
                    elif this.IsWord "CROSS" then
                        this.Advance() |> ignore
                        this.ExpectWord("JOIN", "after CROSS")
                        Some SqlJoinKind.Cross
                    elif this.IsWord "LEFT" || this.IsWord "RIGHT" || this.IsWord "FULL" then
                        let side = this.Advance().Text.ToUpperInvariant()
                        this.AcceptWord "OUTER" |> ignore
                        this.ExpectWord("JOIN", $"after {side}")
                        Some(match side with "LEFT" -> SqlJoinKind.Left | "RIGHT" -> SqlJoinKind.Right | _ -> SqlJoinKind.Full)
                    elif this.AtSemiJoin() then Some(this.SemiJoin())
                    elif this.IsWord "NATURAL" then
                        this.Advance() |> ignore
                        natural <- true
                        if isAsOf || this.AtAsOfJoin() then
                            this.Fail("An ASOF JOIN is not NATURAL", this.Peek.Span, "Name its columns, the one to come nearest by last: ASOF JOIN ... USING (symbol, at).")
                        if this.AcceptWord "JOIN" then Some SqlJoinKind.Inner
                        elif this.AtSemiJoin() then Some(this.SemiJoin())
                        elif this.AcceptWord "INNER" then
                            this.ExpectWord("JOIN", "after NATURAL INNER")
                            Some SqlJoinKind.Inner
                        elif this.IsWord "LEFT" || this.IsWord "RIGHT" || this.IsWord "FULL" then
                            let side = this.Advance().Text.ToUpperInvariant()
                            this.AcceptWord "OUTER" |> ignore
                            this.ExpectWord("JOIN", $"after NATURAL {side}")
                            Some(match side with "LEFT" -> SqlJoinKind.Left | "RIGHT" -> SqlJoinKind.Right | _ -> SqlJoinKind.Full)
                        else this.Expected("JOIN, or LEFT, RIGHT, FULL or INNER JOIN", "after NATURAL")
                    else None
                match kind |> Option.map (fun kind -> if isAsOf then SqlJoinKind.AsOf kind else kind) with
                | Some kind ->
                    let right = this.TablePrimary()
                    let condition =
                        if natural then SqlJoinCondition.Natural
                        elif kind = SqlJoinKind.Cross then SqlJoinCondition.None
                        elif this.AcceptWord "ON" then SqlJoinCondition.On(this.Expression())
                        elif this.AcceptWord "USING" then
                            if not (this.IsSymbol "(") then this.Expected("'(' and the joined columns", "after USING")
                            SqlJoinCondition.Using(this.Parenthesized(fun () -> this.CommaList(fun () -> this.Identifier "in USING")))
                        else this.Expected("ON or USING", "after the joined table")
                    left <- SqlTableRef.Join(left, right, kind, condition, this.SpanFrom start)
                | None -> go <- false
            left

        /// `(query) [AS] alias` after LATERAL or APPLY.
        member this.SemiJoin() : SqlJoinKind =
            let kind = if this.Advance().Text.Equals("SEMI", StringComparison.OrdinalIgnoreCase) then SqlJoinKind.Semi else SqlJoinKind.Anti
            this.Advance() |> ignore
            kind

        member this.LateralQuery(start: int, where: string) : SqlTableRef =
            if not (this.IsSymbol "(" && this.StartsQuery 1) then this.Expected("a query in parentheses", where)
            let query = this.Parenthesized(fun () -> this.Query())
            let alias = this.Alias "for a lateral query"
            SqlTableRef.Lateral(query, alias, this.SpanFrom start)

        member this.TablePrimary() : SqlTableRef =
            let start = this.Peek.Span.Start
            this.Turned(this.TableAlone(), start)

        member this.TableAlone() : SqlTableRef =
            let start = this.Peek.Span.Start
            if this.IsSymbol "(" then
                if this.StartsQuery 1 then
                    let query = this.Parenthesized(fun () -> this.Query())
                    let alias = this.Alias "for a derived table"
                    SqlTableRef.Derived(query, alias, this.SpanFrom start)
                else
                    this.Enter this.Peek.Span
                    let inner = this.Parenthesized(fun () -> this.TableReference())
                    this.Leave()
                    inner
            elif this.AcceptWord "LATERAL" then this.LateralQuery(start, "after LATERAL")
            elif not dialect.IsSpark && this.IsWord "UNNEST" && this.IsSymbol("(", 1) then
                this.Advance() |> ignore
                let lists = this.ListsToUnnest()
                let ordinality = this.WithOrdinality()
                let alias = this.Alias "for the rows of UNNEST"
                SqlTableRef.Unnest(lists, ordinality, alias, this.SpanFrom start)
            elif not dialect.IsSpark && (this.IsWord "REPEAT" || this.IsWord "REPEAT_ROW") && this.IsSymbol("(", 1) then this.RepeatedRow start
            elif this.AtSeries() then
                let series = this.Series()
                let ordinality = this.WithOrdinality()
                let alias = this.Alias "for a series"
                SqlTableRef.Series({ series with Ordinality = ordinality }, alias, this.SpanFrom start)
            elif not dialect.IsSpark && this.Peek.Kind = SqlTokenKind.String then
                let path = this.CopyValue "The path"
                this.FilesAs({ Function = None; Paths = [ path ]; Options = []; Span = path.Span }, start)
            elif not dialect.IsSpark && this.Peek.Kind = SqlTokenKind.Parameter then
                this.Fail($"Expected a name for a table, found {this.Describe this.Peek}", this.Peek.Span,
                    $"What is given beside the text is a value, never a name: write the table's in the text. The path of a file goes to a function: read_parquet({this.Written this.Peek}).")
            elif not dialect.IsSpark && this.Peek.Kind = SqlTokenKind.Word && this.IsSymbol("(", 1) && fileFunctions.Contains this.Peek.Text then
                let read = this.FileFunction()
                this.FilesAs(read, start)
            else
                let name = this.Name "for a table"
                if this.IsSymbol "(" then
                    if dialect.IsSpark then this.Fail("Table functions are not supported", this.Peek.Span)
                    let made = this.FunctionCall(name, start)
                    match made.Kind with
                    | SqlExprKind.Function { Name = [ split ]; Arguments = arguments } when split.Text.Equals("regexp_split_to_table", StringComparison.OrdinalIgnoreCase) ->
                        let parts = { made with Kind = SqlExprKind.Function { Name = [ { split with Text = "regexp_split_to_array" } ]; Distinct = false; Star = false; Arguments = arguments; OrderBy = []; IgnoreNulls = false; Filter = None; Over = None } }
                        let ordinality = this.WithOrdinality()
                        let alias = this.Alias "for the parts of a text" |> Option.defaultValue { Name = { split with Text = "regexp_split_to_table" }; Columns = [] }
                        let alias = if alias.Columns.IsEmpty then { alias with Columns = [ { alias.Name with Text = "regexp_split_to_table" } ] } else alias
                        SqlTableRef.Unnest([ parts ], ordinality, Some alias, this.SpanFrom start)
                    | SqlExprKind.Function call ->
                        let ordinality = this.WithOrdinality()
                        let alias = this.Alias "for the rows of a function"
                        SqlTableRef.Call(call, ordinality, alias, this.SpanFrom start)
                    | _ -> invalidOp "no call"
                else
                let version = this.VersionOf name
                let alias = this.Alias "for a table"
                this.ReadsTable { Name = name; Version = version }
                SqlTableRef.Table(name, version, alias, this.SpanFrom start)

        /// Whether `VERSION AS OF` or `TIMESTAMP AS OF` comes next (the words alone are names).
        member this.AtVersion() = (this.IsWord "VERSION" || this.IsWord "TIMESTAMP") && this.IsWord("AS", 1) && this.IsWord("OF", 2)

        /// `VERSION AS OF 3`, `TIMESTAMP AS OF '2026-12-31 18:00:00'`.
        member this.Version() : SqlTableVersion =
            let isNumber = this.IsWord "VERSION"
            for _ in 1 .. 3 do this.Advance() |> ignore
            if isNumber then
                let number = this.CopyValue "A version"
                match Int64.TryParse(number.Text, Globalization.NumberStyles.None, Globalization.CultureInfo.InvariantCulture) with
                | true, n -> SqlTableVersion.Number n
                | _ -> this.Fail($"A version is a number from 0, not {number.Text}", number.Span, "DESCRIBE HISTORY lake.t lists those there are.")
            else
                let time = this.CopyValue "A time"
                // (As delta_scan reads its as_of.)
                match Kaminari.Sazanami.Text.SparkDates.TryParseTimestamp(time.Text) with
                | true, micros -> SqlTableVersion.Time(DateTimeOffset.UnixEpoch.AddTicks(micros * TimeSpan.TicksPerMicrosecond))
                | _ -> this.Fail($"'{time.Text}' is no time", time.Span, "TIMESTAMP AS OF '2026-12-31 18:00:00+09:00'. Without an offset it is one in UTC.")

        /// The version of a table that is read, where one is written.
        member this.VersionOf(name: SqlName) : SqlTableVersion option =
            if not (this.AtVersion()) then None
            elif name.Tail.IsEmpty then this.Fail($"{name.Head.Text} has no earlier versions to read", this.Peek.Span, "They are kept of the tables of a lakehouse: FROM lake.sales VERSION AS OF 3.")
            else Some(this.Version())

        member this.FilesAs(read: SqlFiles, start: int) : SqlTableRef =
            files.[read.Span.Start] <- read
            let alias = this.Alias "for the rows of files"
            SqlTableRef.Files(read, alias, this.SpanFrom start)

        /// `read_csv('path', header := false, nullstr := ['', 'NA'], types := {'id': 'VARCHAR'})`: the path or a list of them, and options by name (`:=` or `=`).
        member this.FileFunction() : SqlFiles =
            let token = this.Advance()
            let name = { Text = token.Text; Quoted = false; Span = token.Span }
            let paths, options =
                this.Parenthesized(fun () ->
                    let paths = this.OptionValues "The path"
                    let options = ResizeArray<SqlOption>()
                    while this.AcceptSymbol "," do
                        let option = this.Peek
                        if option.Kind <> SqlTokenKind.Word || not (this.IsSymbol(":=", 1) || this.IsSymbol("=", 1)) then
                            this.Fail($"Expected an option of {name.Text}() as name := value, found {this.Describe option}", option.Span, $"Several paths are one list: {name.Text}(['a', 'b']).")
                        this.Advance() |> ignore
                        this.Advance() |> ignore
                        let named = { Text = option.Text; Quoted = false; Span = option.Span }
                        if this.AcceptSymbol "{" then
                            let field () =
                                let key = this.Peek
                                if key.Kind <> SqlTokenKind.String && key.Kind <> SqlTokenKind.Word && key.Kind <> SqlTokenKind.QuotedIdentifier then this.Expected("a column's name", $"in {option.Text}")
                                this.Advance() |> ignore
                                this.ExpectSymbol(":", "behind a column's name")
                                { Text = key.Text; Quoted = true; Span = key.Span }, this.CopyValue option.Text
                            let fields = this.CommaList field
                            this.ExpectSymbol("}", $"to close {option.Text}")
                            options.Add { Name = named; Values = []; Fields = fields }
                        else options.Add { Name = named; Values = this.OptionValues option.Text; Fields = [] }
                    paths, List.ofSeq options)
            { Function = Some name; Paths = paths; Options = options; Span = this.SpanFrom name.Span.Start }

        /// A value, or a list of them: `'a'`, `['a', 'b']`, `('a', 'b')`, `@paths`.
        member this.OptionValues(what: string) : SqlOptionValue list =
            if this.IsSymbol "[" then
                this.Advance() |> ignore
                let values = if this.IsSymbol "]" then [] else this.CommaList(fun () -> this.CopyValue what)
                this.ExpectSymbol("]", "to close the list")
                values
            elif this.IsSymbol "(" then this.Parenthesized(fun () -> this.CommaList(fun () -> this.CopyValue what))
            else
                match this.Peek.Kind with
                | SqlTokenKind.Parameter ->
                    match parameter this.Peek with
                    | SqlExprKind.ListParameter list ->
                        let span = this.Advance().Span
                        list.Literals
                        |> List.map (function
                            | SqlLiteral.String s -> { Text = s; IsQuotedName = false; Span = span }
                            | SqlLiteral.Parameter(_, value) -> { Text = SqlOptionValues.textOf value; IsQuotedName = false; Span = span }
                            | _ -> this.Fail($"{what} is a text, not a null", span))
                    | _ -> [ this.CopyValue what ]
                | _ -> [ this.CopyValue what ]

        // ------------------------------------------------------------------------------------------------------
        // Expressions
        // ------------------------------------------------------------------------------------------------------

        member this.Expression() : SqlExpr = this.Binary 0

        member this.Node(kind: SqlExprKind, start: int) : SqlExpr = { Kind = kind; Span = this.SpanFrom start }

        /// Whether the token `ahead` is a pattern-matching word: LIKE and ILIKE, and Spark's RLIKE and REGEXP.
        member this.AtPatternWord(ahead: int) =
            this.IsWord("LIKE", ahead)
            || this.IsWord("ILIKE", ahead)
            || (dialect.IsSpark && (this.IsWord("RLIKE", ahead) || this.IsWord("REGEXP", ahead)))

        /// Whether the next tokens are NOT followed by IN, BETWEEN or a pattern-matching word.
        member this.AtNegatedPredicate() =
            this.IsWord "NOT" && (this.IsWord("SIMILAR", 1) && this.IsWord("TO", 2) || this.IsWord("IN", 1) || this.IsWord("BETWEEN", 1) || this.AtPatternWord 1)

        /// Whether a test by a regular expression comes next: `~`, `!~`, `~*`, `!~*` or SIMILAR TO.
        member this.AtRegexTest() =
            not dialect.IsSpark
            && (this.IsSymbol "~" || this.IsSymbol "!~" || this.IsSymbol "~*" || this.IsSymbol "!~*" || (this.IsWord "SIMILAR" && this.IsWord("TO", 1)))

        /// Whether the next token is a comparison-level operator.
        member this.AtComparison() =
            let t = this.Peek
            (t.Kind = SqlTokenKind.Symbol
             && (t.Text = "=" || t.Text = "<>" || t.Text = "!=" || t.Text = "<" || t.Text = "<=" || t.Text = ">" || t.Text = ">="
                 || t.Text = "==" || (t.Text = "<=>" && dialect.IsSpark)))
            || this.IsWord "IS" || this.IsWord "IN" || this.IsWord "BETWEEN" || this.AtPatternWord 0 || this.AtNegatedPredicate() || this.AtRegexTest()

        member this.Binary(minPrecedence: int) : SqlExpr =
            let start = this.Peek.Span.Start
            this.Enter this.Peek.Span
            let mutable left = this.Prefix()
            let mutable go = true
            while go do
                if minPrecedence <= 1 && this.IsWord "OR" then
                    this.Advance() |> ignore
                    let right = this.Binary 2
                    left <- this.Node(SqlExprKind.Binary(SqlBinaryOp.Or, left, right), start)
                elif minPrecedence <= 2 && this.IsWord "AND" then
                    this.Advance() |> ignore
                    let right = this.Binary 3
                    left <- this.Node(SqlExprKind.Binary(SqlBinaryOp.And, left, right), start)
                elif minPrecedence <= 4 && this.AtComparison() then
                    left <- this.Comparison(left, start)
                    if this.AtComparison() then
                        this.Fail(
                            $"Comparisons do not chain: {this.Describe this.Peek} follows a comparison",
                            this.Peek.Span,
                            "Add parentheses to say which comparison comes first.")
                elif minPrecedence <= 5 && this.IsSymbol "||" then
                    this.Advance() |> ignore
                    let right = this.Binary 6
                    left <- this.Node(SqlExprKind.Binary(SqlBinaryOp.Concat, left, right), start)
                elif minPrecedence <= 5 && not dialect.IsSpark && (this.IsSymbol "<->" || this.IsSymbol "<=>") then
                    let op = if this.Advance().Text = "<->" then SqlBinaryOp.Distance else SqlBinaryOp.CosineDistance
                    let right = this.Binary 6
                    left <- this.Node(SqlExprKind.Binary(op, left, right), start)
                elif minPrecedence <= 5 && (this.IsSymbol "&" || this.IsSymbol "|" || this.IsSymbol "<<" || this.IsSymbol ">>") then
                    let op =
                        match this.Advance().Text with
                        | "&" -> SqlBinaryOp.BitAnd
                        | "|" -> SqlBinaryOp.BitOr
                        | "<<" -> SqlBinaryOp.ShiftLeft
                        | _ -> SqlBinaryOp.ShiftRight
                    let right = this.Binary 6
                    left <- this.Node(SqlExprKind.Binary(op, left, right), start)
                // Of two lists: a && b is list_has_any(a, b), a @> b and b <@ a are list_has_all(a, b).
                elif minPrecedence <= 5 && not dialect.IsSpark && (this.IsSymbol "&&" || this.IsSymbol "@>" || this.IsSymbol "<@") then
                    let op = this.Advance()
                    let right = this.Binary 6
                    let name = [ { Text = (if op.Text = "&&" then "list_has_any" else "list_has_all"); Quoted = false; Span = op.Span } ]
                    let arguments = if op.Text = "<@" then [ right; left ] else [ left; right ]
                    left <- this.Node(SqlExprKind.Function { Name = name; Distinct = false; Star = false; Arguments = arguments; OrderBy = []; IgnoreNulls = false; Filter = None; Over = None }, start)
                elif minPrecedence <= 6 && (this.IsSymbol "+" || this.IsSymbol "-") then
                    let op = if this.Advance().Text = "+" then SqlBinaryOp.Add else SqlBinaryOp.Subtract
                    let right = this.Binary 7
                    left <- this.Node(SqlExprKind.Binary(op, left, right), start)
                elif minPrecedence <= 7 && (this.IsSymbol "*" || this.IsSymbol "/" || this.IsSymbol "//" || this.IsSymbol "%" || (dialect.IsSpark && this.IsWord "DIV")) then
                    let op =
                        match this.Advance().Text with
                        | "*" -> SqlBinaryOp.Multiply
                        | "/" -> SqlBinaryOp.Divide
                        | "%" -> SqlBinaryOp.Modulo
                        | _ -> SqlBinaryOp.IntegerDivide
                    let right = this.Binary 8
                    left <- this.Node(SqlExprKind.Binary(op, left, right), start)
                // (From the left, and behind a sign: 2 ** 3 ** 2 is 64, -2 ** 2 is 4, as in PostgreSQL and DuckDB.)
                elif minPrecedence <= 8 && this.IsSymbol "**" then
                    this.Advance() |> ignore
                    let right = this.Binary 9
                    left <- this.Node(SqlExprKind.Binary(SqlBinaryOp.Power, left, right), start)
                else go <- false
            this.Leave()
            left

        /// Whether the next word names a normalization form of Unicode's.
        member this.AtNormalizationForm() = this.IsWord "NFC" || this.IsWord "NFD" || this.IsWord "NFKC" || this.IsWord "NFKD"

        /// The form's name as a text, as the functions take it.
        member this.NormalizationForm() : SqlExpr =
            let form = this.Advance()
            this.Node(SqlExprKind.Literal(SqlLiteral.String(form.Text.ToUpperInvariant())), form.Span.Start)

        /// A comparison-level operator after `left`; operands bind tighter than comparisons.
        member this.Comparison(left: SqlExpr, start: int) : SqlExpr =
            let operand () = this.Binary 5
            if this.IsWord "IS" then
                this.Advance() |> ignore
                let negated = this.AcceptWord "NOT"
                if this.AcceptWord "NULL" || this.AcceptWord "UNKNOWN" then this.Node(SqlExprKind.IsNull(left, negated), start)
                elif this.AcceptWord "DISTINCT" then
                    this.ExpectWord("FROM", "in IS DISTINCT FROM")
                    let right = operand ()
                    this.Node(SqlExprKind.IsDistinctFrom(left, right, negated), start)
                elif this.IsWord "TRUE" || this.IsWord "FALSE" then
                    // `x IS TRUE` is `x IS NOT DISTINCT FROM TRUE`: two-valued, false for null.
                    let truth = this.Peek
                    this.Advance() |> ignore
                    let value = this.Node(SqlExprKind.Literal(SqlLiteral.Boolean(truth.Text.Equals("TRUE", StringComparison.OrdinalIgnoreCase))), truth.Span.Start)
                    this.Node(SqlExprKind.IsDistinctFrom(left, value, not negated), start)
                elif not dialect.IsSpark && (this.IsWord "NORMALIZED" || this.AtNormalizationForm() && this.IsWord("NORMALIZED", 1)) then
                    // `x IS NFKC NORMALIZED` is is_normalized(x, 'NFKC').
                    let form = if this.IsWord "NORMALIZED" then [] else [ this.NormalizationForm() ]
                    let word = this.Advance()
                    let name = [ { Text = "is_normalized"; Quoted = false; Span = word.Span } ]
                    let test = this.Node(SqlExprKind.Function { Name = name; Distinct = false; Star = false; Arguments = left :: form; OrderBy = []; IgnoreNulls = false; Filter = None; Over = None }, start)
                    if negated then this.Node(SqlExprKind.Unary(SqlUnaryOp.Not, test), start) else test
                else
                    let choices = if dialect.IsSpark then "NULL, TRUE, FALSE, UNKNOWN or DISTINCT FROM" else "NULL, TRUE, FALSE, UNKNOWN, DISTINCT FROM or NORMALIZED"
                    this.Expected(choices, if negated then "after IS NOT" else "after IS")
            else
                let negated = this.AcceptWord "NOT"
                if this.AtRegexTest() then
                    // SIMILAR TO is of the whole text, the operators of any part of it, with a star whatever the case.
                    let op = this.Advance()
                    let name = if op.Kind = SqlTokenKind.Word then "regexp_full_match" else "regexp_matches"
                    if op.Kind = SqlTokenKind.Word then this.Advance() |> ignore
                    let pattern = operand ()
                    if this.IsWord "ESCAPE" then this.Fail("SIMILAR TO ... ESCAPE is not supported", this.Peek.Span, @"A backslash stands before a character that is meant as it is: '10\.5'.")
                    let options = if op.Text.EndsWith '*' then [ this.Node(SqlExprKind.Literal(SqlLiteral.String "i"), op.Span.Start) ] else []
                    let call =
                        { Name = [ { Text = name; Quoted = false; Span = op.Span } ]; Distinct = false; Star = false; Arguments = left :: pattern :: options; OrderBy = []; IgnoreNulls = false; Filter = None; Over = None }
                    let test = this.Node(SqlExprKind.Function call, start)
                    if negated || op.Text.StartsWith '!' then this.Node(SqlExprKind.Unary(SqlUnaryOp.Not, test), start) else test
                elif this.AcceptWord "IN" then
                    if this.IsSymbol "(" && this.StartsQuery 1 then
                        let query = this.Parenthesized(fun () -> this.Query())
                        this.Node(SqlExprKind.InSubquery(left, query, negated), start)
                    elif this.IsSymbol "(" then
                        let items = this.Parenthesized(fun () -> this.CommaList(fun () -> this.Expression()))
                        this.Node(SqlExprKind.InList(left, items, negated), start)
                    elif this.Peek.Kind = SqlTokenKind.Parameter then
                        let list = this.Primary()
                        match list.Kind with
                        | SqlExprKind.ListParameter _ -> this.Node(SqlExprKind.InList(left, [ list ], negated), start)
                        | _ -> this.NotAList list
                    else this.Expected("'(' with a list or a query", "after IN")
                elif this.AcceptWord "BETWEEN" then
                    let low = operand ()
                    this.ExpectWord("AND", "between the bounds of BETWEEN")
                    let high = operand ()
                    this.Node(SqlExprKind.Between(left, low, high, negated), start)
                elif this.IsWord "LIKE" || this.IsWord "ILIKE" then
                    let insensitive = this.Advance().Text.Length = 5
                    let pattern = operand ()
                    let escape = if this.AcceptWord "ESCAPE" then Some(operand ()) else None
                    if insensitive then this.Node(SqlExprKind.ILike(left, pattern, escape, negated), start)
                    else this.Node(SqlExprKind.Like(left, pattern, escape, negated), start)
                elif this.AcceptWord "RLIKE" || this.AcceptWord "REGEXP" then
                    let pattern = operand ()
                    this.Node(SqlExprKind.RLike(left, pattern, negated), start)
                elif this.AcceptSymbol "<=>" then
                    let right = operand ()
                    this.Node(SqlExprKind.IsDistinctFrom(left, right, true), start)
                else
                    let op =
                        match this.Advance().Text with
                        | "="
                        | "==" -> SqlBinaryOp.Eq
                        | "<>"
                        | "!=" -> SqlBinaryOp.NotEq
                        | "<" -> SqlBinaryOp.Lt
                        | "<=" -> SqlBinaryOp.LtEq
                        | ">" -> SqlBinaryOp.Gt
                        | _ -> SqlBinaryOp.GtEq
                    if (this.IsWord "ANY" || this.IsWord "SOME" || this.IsWord "ALL") && this.IsSymbol("(", 1) && this.StartsQuery 2 then
                        let all = this.Advance().Text.Equals("ALL", StringComparison.OrdinalIgnoreCase)
                        let query = this.Parenthesized(fun () -> this.Query())
                        this.Node(SqlExprKind.Quantified(left, op, all, query), start)
                    elif not dialect.IsSpark && (this.IsWord "ANY" || this.IsWord "SOME" || this.IsWord "ALL") && this.IsSymbol("(", 1) then
                        let quantifier = this.Advance().Text.ToUpperInvariant()
                        let list = this.Parenthesized(fun () -> this.Expression())
                        match list.Kind with
                        | SqlExprKind.Literal _ -> this.Fail($"{quantifier} needs a list or a query, and {text.Substring(list.Span.Start, list.Span.Length)} is one value", list.Span, "Give it a list: [1, 2].")
                        | _ -> this.OfItems(left, op, (quantifier = "ALL"), list, start)
                    else
                        let right = operand ()
                        this.Node(SqlExprKind.Binary(op, left, right), start)

        /// `x op ANY (list)` and `x op ALL (list)`, as the tests they stand for: IN and NOT IN; of a few items written out a comparison with each; else
        /// what the items decide that compare true (ANY), or false (ALL), and then those that compare to NULL. A NULL for a list gives NULL.
        member this.OfItems(x: SqlExpr, op: SqlBinaryOp, all: bool, list: SqlExpr, start: int) : SqlExpr =
            let node kind = this.Node(kind, start)
            let compare (item: SqlExpr) = node (SqlExprKind.Binary(op, x, item))
            let written =
                match list.Kind with
                | SqlExprKind.ArrayLiteral items when not items.IsEmpty && items |> List.forall (fun i -> not i.Kind.IsListParameter) -> Some items
                | _ -> None
            match op, all, written with
            | SqlBinaryOp.Eq, false, Some items -> node (SqlExprKind.InList(x, items, false))
            | SqlBinaryOp.NotEq, true, Some items -> node (SqlExprKind.InList(x, items, true))
            | SqlBinaryOp.Eq, false, None when list.Kind.IsListParameter -> node (SqlExprKind.InList(x, [ list ], false))
            | SqlBinaryOp.NotEq, true, None when list.Kind.IsListParameter -> node (SqlExprKind.InList(x, [ list ], true))
            | _, _, Some items when items.Length <= 16 ->
                items |> List.map compare |> List.reduce (fun a b -> node (SqlExprKind.Binary((if all then SqlBinaryOp.And else SqlBinaryOp.Or), a, b)))
            | _ ->
                let call (name: string) (arguments: SqlExpr list) =
                    node (SqlExprKind.Function { Name = [ { Text = name; Quoted = false; Span = list.Span } ]; Distinct = false; Star = false; Arguments = arguments; OrderBy = []; IgnoreNulls = false; Filter = None; Over = None })
                // (A name no text can write, which hides none of x's.)
                let item: SqlIdentifier = { Text = "\000item"; Quoted = true; Span = list.Span }
                let compared = compare (node (SqlExprKind.Column [ item ]))
                let some (test: SqlExpr) =
                    let found = call "len" [ call "list_filter" [ list; node (SqlExprKind.Lambda([ item ], test)) ] ]
                    node (SqlExprKind.Binary(SqlBinaryOp.Gt, found, node (SqlExprKind.Literal(SqlLiteral.Integer "0"))))
                let truth b = node (SqlExprKind.Literal(SqlLiteral.Boolean b))
                let unknown = node (SqlExprKind.Literal SqlLiteral.Null)
                let decides = if all then node (SqlExprKind.Unary(SqlUnaryOp.Not, compared)) else compared
                let whens =
                    [ node (SqlExprKind.IsNull(list, false)), unknown
                      some decides, truth (not all)
                      some (node (SqlExprKind.IsNull(compared, false))), unknown ]
                node (SqlExprKind.Case(None, whens, Some(truth all)))

        member this.Prefix() : SqlExpr =
            let start = this.Peek.Span.Start
            if this.IsWord "NOT" || this.IsSymbol "!" then
                this.Advance() |> ignore
                let operand = this.Binary 4
                this.Node(SqlExprKind.Unary(SqlUnaryOp.Not, operand), start)
            elif this.IsSymbol "-" || this.IsSymbol "+" then
                let op = if this.Advance().Text = "-" then SqlUnaryOp.Negate else SqlUnaryOp.Plus
                let operand = this.Binary 9
                this.Node(SqlExprKind.Unary(op, operand), start)
            // (Behind it a sum, before a & b: ~1 + 2 is ~(1 + 2).)
            elif this.IsSymbol "~" then
                this.Advance() |> ignore
                let operand = this.Binary 6
                this.Node(SqlExprKind.Unary(SqlUnaryOp.BitNot, operand), start)
            else this.Postfix()

        /// A primary expression with what stands behind it, and the zones it is read in: `ts AT TIME ZONE 'Asia/Tokyo'` is `timezone('Asia/Tokyo', ts)`; or the values taken of a
        /// JSON text, from the left: `j -> 'a' ->> 'b'` is json_extract_string(json_extract(j, 'a'), 'b'). They bind tighter than arithmetic, less tight than a cast.
        member this.Postfix() : SqlExpr =
            let start = this.Peek.Span.Start
            let mutable e = this.WithParts()
            let atZone () = this.IsWord "AT" && this.IsWord("TIME", 1) && this.IsWord("ZONE", 2)
            while not dialect.IsSpark && (this.IsSymbol "->" || this.IsSymbol "->>" || atZone ()) do
              if not (atZone ()) then
                let arrow = this.Advance()
                let keyStart = this.Peek.Span.Start
                let inParentheses = this.IsSymbol "("
                let key =
                    if this.AcceptSymbol "-" then this.Node(SqlExprKind.Unary(SqlUnaryOp.Negate, this.WithParts()), keyStart)
                    else this.WithParts()
                match key.Kind with
                | SqlExprKind.Cast({ Kind = SqlExprKind.Literal(SqlLiteral.String _) }, _, _)
                | SqlExprKind.Subscript({ Kind = SqlExprKind.Literal(SqlLiteral.String _) }, _) when not inParentheses ->
                    let whole = text.Substring(e.Span.Start, key.Span.Start - e.Span.Start)
                    let written = text.Substring(key.Span.Start, key.Span.Length)
                    let behind = written.LastIndexOf(if key.Kind.IsCast then "::" else "[")
                    this.Fail($"What stands behind the key {written.Substring(0, behind)} is of the key, not of the value", key.Span, $"Put the value in parentheses: ({whole}{written.Substring(0, behind)}){written.Substring behind}.")
                | _ -> ()
                let name: SqlName = [ { Text = (if arrow.Text = "->" then "json_extract" else "json_extract_string"); Quoted = false; Span = arrow.Span } ]
                e <- this.Node(SqlExprKind.Function { Name = name; Distinct = false; Star = false; Arguments = [ e; key ]; OrderBy = []; IgnoreNulls = false; Filter = None; Over = None }, start)
              else
                let name: SqlName = [ { Text = "timezone"; Quoted = false; Span = this.Peek.Span } ]
                for _ in 1..3 do this.Advance() |> ignore
                let zone = this.WithParts()
                e <- this.Node(SqlExprKind.Function { Name = name; Distinct = false; Star = false; Arguments = [ zone; e ]; OrderBy = []; IgnoreNulls = false; Filter = None; Over = None }, start)
            e

        /// A primary expression, its subscripts and its fields: `m['k']`, `m['k']['j']`, `(x).a`, `x[1].a`.
        member this.WithParts() : SqlExpr =
            let start = this.Peek.Span.Start
            let mutable e = this.Primary()
            while this.IsSymbol "[" || this.IsSymbol "::" || (not dialect.IsSpark && this.IsSymbol "." && this.AtName 1) do
                let opening = this.Advance().Text
                if opening = "." then
                    e <- this.Node(SqlExprKind.Field(e, this.Identifier "as a field"), start)
                elif opening = "[" then
                    // `x[key]`, or a slice: `x[low:high]`, `x[:high]`, `x[low:]`, and with a step `x[low:high:step]`, `x[:-:step]` (to the end).
                    let low = if this.IsSymbol ":" then None else Some(this.Expression())
                    if this.IsSymbol ":" && dialect.IsSpark then this.Fail("Slices are not supported", this.Peek.Span)
                    if this.AcceptSymbol ":" then
                        let isOpen = this.IsSymbol "-" && (this.IsSymbol(":", 1) || this.IsSymbol("]", 1))
                        if isOpen then this.Advance() |> ignore
                        let high = if isOpen || this.IsSymbol "]" then None else Some(this.Expression())
                        let step = if this.AcceptSymbol ":" then Some(this.Expression()) else None
                        if not (this.AcceptSymbol "]") then this.Expected("']'", "to close the slice")
                        e <- this.Node(SqlExprKind.Slice(e, low, high, step), start)
                    else
                        if not (this.AcceptSymbol "]") then this.Expected("']'", "to close the subscript")
                        e <- this.Node(SqlExprKind.Subscript(e, low.Value), start)
                else
                    // `x::type` is CAST(x AS type); it binds tighter than a sign (`-1::INTEGER` negates the cast).
                    e <- this.Node(SqlExprKind.Cast(e, this.TypeName(), false), start)
            e

        member this.Primary() : SqlExpr =
            let t = this.Peek
            let start = t.Span.Start
            let literal value =
                this.Advance() |> ignore
                this.Node(SqlExprKind.Literal value, start)
            match t.Kind with
            | SqlTokenKind.Integer -> literal (SqlLiteral.Integer t.Text)
            | SqlTokenKind.Decimal -> literal (SqlLiteral.Decimal t.Text)
            | SqlTokenKind.Float -> literal (SqlLiteral.Float t.Text)
            | SqlTokenKind.SuffixedNumber ->
                let text = t.Text
                let suffixLength = if text.EndsWith("BD", StringComparison.OrdinalIgnoreCase) then 2 else 1
                literal (SqlLiteral.Suffixed(text.Substring(0, text.Length - suffixLength), text.Substring(text.Length - suffixLength).ToUpperInvariant()))
            // Spark runs adjacent strings together: 'a' 'b' is 'ab'.
            | SqlTokenKind.String when dialect.IsSpark && this.PeekAt(1).Kind = SqlTokenKind.String ->
                let builder = Text.StringBuilder()
                while this.Peek.Kind = SqlTokenKind.String do
                    builder.Append(this.Advance().Text) |> ignore
                this.Node(SqlExprKind.Literal(SqlLiteral.String(builder.ToString())), start)
            | SqlTokenKind.String -> literal (SqlLiteral.String t.Text)
            | SqlTokenKind.Parameter ->
                this.Advance() |> ignore
                this.Node(parameter t, start)
            | SqlTokenKind.Symbol when t.Text = "(" ->
                if this.StartsQuery 1 then
                    let query = this.Parenthesized(fun () -> this.Query())
                    this.Node(SqlExprKind.ScalarSubquery query, start)
                else
                    let items =
                        this.Parenthesized(fun () ->
                            let first = this.Expression()
                            if this.IsSymbol "," && dialect.IsSpark then this.Fail("Row values are not supported", this.Peek.Span)
                            if this.AcceptSymbol "," then first :: this.CommaList(fun () -> this.Expression()) else [ first ])
                    match items with
                    // The parentheses are kept in the span only.
                    | [ inner ] -> { inner with Span = this.SpanFrom start }
                    | _ -> this.Node(SqlExprKind.Row items, start)
            | SqlTokenKind.Word when this.IsWord "NULL" -> literal SqlLiteral.Null
            | SqlTokenKind.Word when this.IsWord "TRUE" -> literal (SqlLiteral.Boolean true)
            | SqlTokenKind.Word when this.IsWord "FALSE" -> literal (SqlLiteral.Boolean false)
            | SqlTokenKind.Word when (this.IsWord "DATE" || this.IsWord "TIME" || this.IsWord "TIMESTAMP" || ((this.IsWord "UUID" || this.IsWord "TIMESTAMPTZ") && not dialect.IsSpark)
                                      || (dialect.IsSpark && (this.IsWord "TIMESTAMP_NTZ" || this.IsWord "TIMESTAMP_LTZ")))
                                     && this.PeekAt(1).Kind = SqlTokenKind.String ->
                let typeName = this.Advance().Text.ToUpperInvariant()
                let value = this.Advance().Text
                this.Node(SqlExprKind.Literal(SqlLiteral.Typed(typeName, value)), start)
            | SqlTokenKind.Word when not dialect.IsSpark && this.IsWord "TIMESTAMP" && (this.IsWord("WITH", 1) || this.IsWord("WITHOUT", 1)) && this.IsWord("TIME", 2) && this.IsWord("ZONE", 3)
                                     && this.PeekAt(4).Kind = SqlTokenKind.String ->
                let typeName = if this.IsWord("WITH", 1) then "TIMESTAMPTZ" else "TIMESTAMP"
                for _ in 1..4 do this.Advance() |> ignore
                this.Node(SqlExprKind.Literal(SqlLiteral.Typed(typeName, this.Advance().Text)), start)
            | SqlTokenKind.Word when this.IsWord "INTERVAL" && (this.PeekAt(1).Kind = SqlTokenKind.String || this.PeekAt(1).Kind = SqlTokenKind.Integer) ->
                // `INTERVAL '5' DAY`, or as DuckDB writes it, `INTERVAL 5 DAY`; or with the units in the text, `INTERVAL '1 day 2 hours'`.
                this.Advance() |> ignore
                let value = this.Advance().Text
                let unit =
                    if value |> Seq.exists Char.IsLetter then ""
                    else
                        if this.Peek.Kind <> SqlTokenKind.Word then this.Expected("a unit (DAY, MONTH, ...)", "after the INTERVAL value")
                        this.Advance().Text.ToUpperInvariant()
                this.Node(SqlExprKind.Literal(SqlLiteral.Interval(value, unit)), start)
            | SqlTokenKind.Word when this.IsWord "CASE" -> this.Case()
            // DuckDB's map literal: MAP {k: v, ...}.
            | SqlTokenKind.Word when not dialect.IsSpark && this.IsWord "MAP" && this.IsSymbol("{", 1) ->
                this.Advance() |> ignore
                this.Advance() |> ignore
                let entries =
                    if this.IsSymbol "}" then []
                    else
                        this.CommaList(fun () ->
                            let key = this.Expression()
                            if not (this.AcceptSymbol ":") then this.Expected("':'", "between a map key and its value")
                            key, this.Expression())
                if not (this.AcceptSymbol "}") then this.Expected("'}'", "to close the map")
                this.Node(SqlExprKind.MapLiteral entries, start)
            // DuckDB's struct literal: {'a': v, b: w}.
            | SqlTokenKind.Symbol when not dialect.IsSpark && t.Text = "{" ->
                this.Advance() |> ignore
                if this.IsSymbol "}" then this.Fail("A struct has one field or more", { t.Span with Length = 2 })
                let fields =
                    this.CommaList(fun () ->
                        let name =
                            match this.Peek with
                            | { Kind = SqlTokenKind.String } as text ->
                                this.Advance() |> ignore
                                { Text = text.Text; Quoted = true; Span = text.Span }
                            | _ -> this.Identifier "for a field of a struct"
                        if not (this.AcceptSymbol ":") then this.Expected("':'", "between a field's name and its value")
                        name, this.Expression())
                if not (this.AcceptSymbol "}") then this.Expected("'}'", "to close the struct")
                this.EachOnce(fields |> List.map fst)
                this.Node(SqlExprKind.StructLiteral fields, start)
            // struct_pack(a := v, ...) and struct_insert(s, a := v, ...).
            | SqlTokenKind.Word when not dialect.IsSpark && this.IsWord "STRUCT_PACK" && this.IsSymbol("(", 1) ->
                this.Advance() |> ignore
                let fields = this.Parenthesized(fun () -> this.CommaList(fun () -> this.NamedValue "struct_pack(name := value)"))
                this.EachOnce(fields |> List.map fst)
                this.Node(SqlExprKind.StructLiteral fields, start)
            | SqlTokenKind.Word when not dialect.IsSpark && this.IsWord "STRUCT_INSERT" && this.IsSymbol("(", 1) ->
                this.Advance() |> ignore
                let target, fields =
                    this.Parenthesized(fun () ->
                        let target = this.Expression()
                        if not (this.AcceptSymbol ",") then this.Expected("',' and the fields to add", "in struct_insert(struct, name := value)")
                        target, this.CommaList(fun () -> this.NamedValue "struct_insert(struct, name := value)"))
                this.EachOnce(fields |> List.map fst)
                this.Node(SqlExprKind.StructInsert(target, fields), start)
            // struct_update(s, a := v, ...): the struct, and one of the fields given.
            | SqlTokenKind.Word when not dialect.IsSpark && this.IsWord "STRUCT_UPDATE" && this.IsSymbol("(", 1) ->
                let word = this.Advance()
                let target, fields, place =
                    this.Parenthesized(fun () ->
                        let target = this.Expression()
                        if not (this.AcceptSymbol ",") then this.Expected("',' and the fields to change", "in struct_update(struct, name := value)")
                        let place = this.Peek.Span.Start
                        let fields = this.CommaList(fun () -> this.NamedValue "struct_update(struct, name := value)")
                        target, fields, place)
                this.EachOnce(fields |> List.map fst)
                let given = this.Node(SqlExprKind.StructLiteral fields, place)
                let name = [ { Text = word.Text; Quoted = false; Span = word.Span } ]
                this.Node(SqlExprKind.Function { Name = name; Distinct = false; Star = false; Arguments = [ target; given ]; OrderBy = []; IgnoreNulls = false; Filter = None; Over = None }, start)
            // list_zip(a, n := b, ...[, true]): the lists by the names their items go by, as a struct of them.
            | SqlTokenKind.Word when not dialect.IsSpark && (this.IsWord "LIST_ZIP" || this.IsWord "ARRAY_ZIP") && this.IsSymbol("(", 1) ->
                let word = this.Advance()
                let arguments =
                    this.Parenthesized(fun () ->
                        this.CommaList(fun () ->
                            if this.AtName() && this.IsSymbol(":=", 1) then
                                let name, list = this.NamedValue "list_zip(name := list)"
                                Some name, list
                            else None, this.Expression()))
                let lists, shortest =
                    match List.last arguments with
                    | None, ({ Kind = SqlExprKind.Literal(SqlLiteral.Boolean _) } as shortest) -> List.take (arguments.Length - 1) arguments, [ shortest ]
                    | _ -> arguments, []
                if lists.IsEmpty then this.Fail("list_zip() takes one list at least", word.Span)
                let named =
                    lists
                    |> List.mapi (fun i (name, list) ->
                        match name, list.Kind with
                        | Some name, _ -> name, list
                        | None, SqlExprKind.Column column -> List.last column, list
                        | None, _ -> { Text = $"f{i + 1}"; Quoted = false; Span = list.Span }, list)
                named
                |> List.iteri (fun i (name, _) ->
                    if named |> List.take i |> List.exists (fun (before, _) -> String.Equals(before.Text, name.Text, StringComparison.OrdinalIgnoreCase)) then
                        this.Fail($"Two lists of list_zip() are named {name.Text}", name.Span, "Name them: list_zip(x := ..., y := ...)."))
                let call = [ { Text = word.Text.ToLowerInvariant(); Quoted = false; Span = word.Span } ]
                let arguments = this.Node(SqlExprKind.StructLiteral named, start) :: shortest
                this.Node(SqlExprKind.Function { Name = call; Distinct = false; Star = false; Arguments = arguments; OrderBy = []; IgnoreNulls = false; Filter = None; Over = None }, start)
            | SqlTokenKind.Word when this.AtSeries() -> this.Node(SqlExprKind.Series(this.Series()), start)
            | SqlTokenKind.Word when not dialect.IsSpark && this.IsWord "UNNEST" && this.IsSymbol("(", 1) ->
                let word = this.Advance()
                let name = [ { Text = word.Text; Quoted = false; Span = word.Span } ]
                let list = this.ListToUnnest word.Span
                this.Node(SqlExprKind.Function { Name = name; Distinct = false; Star = false; Arguments = list; OrderBy = []; IgnoreNulls = false; Filter = None; Over = None }, start)
            // A list of items: ARRAY[a, b], or [a, b] as DuckDB writes it.
            | SqlTokenKind.Word when not dialect.IsSpark && this.IsWord "ARRAY" && this.IsSymbol("[", 1) ->
                this.Advance() |> ignore
                this.ArrayItems start
            | SqlTokenKind.Symbol when not dialect.IsSpark && t.Text = "[" -> this.ArrayItems start
            | SqlTokenKind.Word when (this.IsWord "CAST" || this.IsWord "TRY_CAST") && this.IsSymbol("(", 1) ->
                let isTry = this.Advance().Text.Length > 4
                let expr, typeName =
                    this.Parenthesized(fun () ->
                        let expr = this.Expression()
                        this.ExpectWord("AS", "in CAST(value AS type)")
                        expr, this.TypeName())
                this.Node(SqlExprKind.Cast(expr, typeName, isTry), start)
            | SqlTokenKind.Word when this.IsWord "EXISTS" ->
                this.Advance() |> ignore
                if not (this.IsSymbol "(" && this.StartsQuery 1) then this.Expected("'(' and a query", "after EXISTS")
                let query = this.Parenthesized(fun () -> this.Query())
                this.Node(SqlExprKind.Exists query, start)
            // LEFT and RIGHT are joins' words, and functions before a parenthesis.
            | SqlTokenKind.Word when (this.IsWord "LEFT" || this.IsWord "RIGHT") && this.IsSymbol("(", 1) ->
                let word = this.Advance()
                this.FunctionCall([ { Text = word.Text; Quoted = false; Span = word.Span } ], start)
            // SUBSTRING(x FROM start [FOR length]) as well as SUBSTRING(x, start[, length]).
            | SqlTokenKind.Word when this.IsWord "SUBSTRING" && this.IsSymbol("(", 1) ->
                let word = this.Advance()
                let arguments =
                    this.Parenthesized(fun () ->
                        let subject = this.Expression()
                        if this.AcceptWord "FROM" then
                            let from = this.Expression()
                            if this.AcceptWord "FOR" then [ subject; from; this.Expression() ] else [ subject; from ]
                        elif this.IsSymbol "," then
                            this.Advance() |> ignore
                            subject :: this.CommaList(fun () -> this.Expression())
                        else [ subject ])
                let name = [ { Text = word.Text; Quoted = false; Span = word.Span } ]
                this.Node(SqlExprKind.Function { Name = name; Distinct = false; Star = false; Arguments = arguments; OrderBy = []; IgnoreNulls = false; Filter = None; Over = None }, start)
            // OVERLAY(x PLACING new FROM start [FOR length]) as well as OVERLAY(x, new, start[, length]).
            | SqlTokenKind.Word when this.IsWord "OVERLAY" && this.IsSymbol("(", 1) ->
                let word = this.Advance()
                let arguments =
                    this.Parenthesized(fun () ->
                        let subject = this.Expression()
                        if this.AcceptWord "PLACING" then
                            let placed = this.Expression()
                            this.ExpectWord("FROM", "in OVERLAY(text PLACING new FROM start)")
                            let from = this.Expression()
                            if this.AcceptWord "FOR" then [ subject; placed; from; this.Expression() ] else [ subject; placed; from ]
                        elif this.AcceptSymbol "," then subject :: this.CommaList(fun () -> this.Expression())
                        else [ subject ])
                let name = [ { Text = word.Text; Quoted = false; Span = word.Span } ]
                this.Node(SqlExprKind.Function { Name = name; Distinct = false; Star = false; Arguments = arguments; OrderBy = []; IgnoreNulls = false; Filter = None; Over = None }, start)
            // TRIM([BOTH | LEADING | TRAILING] [characters] FROM x) as well as trim(x[, characters]).
            | SqlTokenKind.Word when not dialect.IsSpark && this.IsWord "TRIM" && this.IsSymbol("(", 1) ->
                let word = this.Advance()
                let functionName, arguments =
                    this.Parenthesized(fun () ->
                        let side =
                            if this.AcceptWord "LEADING" then Some "ltrim"
                            elif this.AcceptWord "TRAILING" then Some "rtrim"
                            elif this.AcceptWord "BOTH" then Some "trim"
                            else None
                        let functionName = defaultArg side "trim"
                        if this.AcceptWord "FROM" then functionName, [ this.Expression() ]
                        else
                            let first = this.Expression()
                            if this.AcceptWord "FROM" then functionName, [ this.Expression(); first ]
                            elif side.IsSome then this.Expected("FROM", "in TRIM(... FROM text)")
                            elif this.AcceptSymbol "," then functionName, first :: this.CommaList(fun () -> this.Expression())
                            else functionName, [ first ])
                let name = [ { Text = functionName; Quoted = false; Span = word.Span } ]
                this.Node(SqlExprKind.Function { Name = name; Distinct = false; Star = false; Arguments = arguments; OrderBy = []; IgnoreNulls = false; Filter = None; Over = None }, start)
            // NORMALIZE(x[, form]), the form a word: NORMALIZE(x, NFKC).
            | SqlTokenKind.Word when not dialect.IsSpark && this.IsWord "NORMALIZE" && this.IsSymbol("(", 1) ->
                let word = this.Advance()
                let arguments =
                    this.Parenthesized(fun () ->
                        this.CommaList(fun () -> if this.AtNormalizationForm() && this.IsSymbol(")", 1) then this.NormalizationForm() else this.Expression()))
                let name = [ { Text = "normalize"; Quoted = false; Span = word.Span } ]
                this.Node(SqlExprKind.Function { Name = name; Distinct = false; Star = false; Arguments = arguments; OrderBy = []; IgnoreNulls = false; Filter = None; Over = None }, start)
            // POSITION(text IN x): where the text starts in x, counted from 1.
            | SqlTokenKind.Word when not dialect.IsSpark && this.IsWord "POSITION" && this.IsSymbol("(", 1) ->
                let word = this.Advance()
                let arguments =
                    this.Parenthesized(fun () ->
                        let search = this.Binary 5
                        this.ExpectWord("IN", "in POSITION(text IN value)")
                        [ this.Expression(); search ])
                let name = [ { Text = "strpos"; Quoted = false; Span = word.Span } ]
                this.Node(SqlExprKind.Function { Name = name; Distinct = false; Star = false; Arguments = arguments; OrderBy = []; IgnoreNulls = false; Filter = None; Over = None }, start)
            // ROW(a, b): the values (a, b) are, and of one value too.
            | SqlTokenKind.Word when not dialect.IsSpark && this.IsWord "ROW" && this.IsSymbol("(", 1) ->
                this.Advance() |> ignore
                this.Node(SqlExprKind.Row(this.Parenthesized(fun () -> this.CommaList(fun () -> this.Expression()))), start)
            | SqlTokenKind.Word when this.IsWord "EXTRACT" && this.IsSymbol("(", 1) ->
                this.Advance() |> ignore
                let field, expr =
                    this.Parenthesized(fun () ->
                        if this.Peek.Kind <> SqlTokenKind.Word then this.Expected("a field (YEAR, MONTH, ...)", "in EXTRACT")
                        let field = this.Advance().Text.ToUpperInvariant()
                        this.ExpectWord("FROM", "in EXTRACT(field FROM value)")
                        field, this.Expression())
                this.Node(SqlExprKind.Extract(field, expr), start)
            | SqlTokenKind.Word
            | SqlTokenKind.QuotedIdentifier when this.AtName() ->
                let name = this.Name "in an expression"
                if this.IsSymbol "(" then this.FunctionCall(name, start)
                else this.Node(SqlExprKind.Column name, start)
            | _ -> this.Expected("an expression", "")

        member private this.WithOrdinality() : bool =
            let ordinality = this.IsWord "WITH" && this.IsWord("ORDINALITY", 1)
            if ordinality then
                this.Advance() |> ignore
                this.Advance() |> ignore
            ordinality

        member private this.AtSeries() = not dialect.IsSpark && (this.IsWord "RANGE" || this.IsWord "GENERATE_SERIES") && this.IsSymbol("(", 1)

        /// range(...) or generate_series(...): one to three numbers, and `type := INTEGER` behind them.
        member private this.Series() : SqlSeries =
            let includesStop = this.Advance().Text.Equals("GENERATE_SERIES", StringComparison.OrdinalIgnoreCase)
            let name = if includesStop then "generate_series" else "range"
            let opening = this.Peek.Span
            let arguments =
                this.Parenthesized(fun () ->
                    this.CommaList(fun () ->
                        if this.AtName() && this.IsSymbol(":=", 1) then
                            let option = this.Advance()
                            if not (option.Text.Equals("type", StringComparison.OrdinalIgnoreCase)) then
                                this.Fail($"{name} has no option {option.Text} := ...", option.Span, "It has one: the type of its numbers, type := INTEGER.")
                            this.Advance() |> ignore
                            Choice2Of2(this.TypeName())
                        else Choice1Of2(this.Expression())))
            let numbers = arguments |> List.choose (function Choice1Of2 e -> Some e | _ -> None)
            let types = arguments |> List.choose (function Choice2Of2 t -> Some t | _ -> None)
            if types.Length > 1 then this.Fail($"{name} is given its type twice", types.[1].Span)
            if numbers.IsEmpty || numbers.Length > 3 then
                this.Fail($"{name} takes one to three numbers, not {numbers.Length}", opening, $"{name}(stop), {name}(start, stop) or {name}(start, stop, step).")
            { IncludesStop = includesStop; Arguments = numbers; Type = List.tryHead types; Ordinality = false }

        /// The arguments of UNNEST in SELECT: a list or a struct, and behind it how many levels are taken apart where that is said, `recursive := true` or `max_depth := n`, as a number.
        member private this.ListToUnnest(span: SqlSpan) : SqlExpr list =
            let depths = ResizeArray<SqlExpr>()
            let lists =
                this.Parenthesized(fun () ->
                    this.CommaList(fun () ->
                        if this.AtName() && this.IsSymbol(":=", 1) then
                            let option = this.Advance()
                            this.Advance() |> ignore
                            let given = this.Expression()
                            let depth =
                                match option.Text.ToLowerInvariant(), given.Kind with
                                | "recursive", SqlExprKind.Literal(SqlLiteral.Boolean isRecursive) -> if isRecursive then Int32.MaxValue else 1
                                | "max_depth", SqlExprKind.Literal(SqlLiteral.Integer n) ->
                                    match Int32.TryParse(n: string) with
                                    | true, n when n > 0 -> n
                                    | _ -> this.Fail($"UNNEST takes apart one level at least: max_depth := {n}", given.Span)
                                | "recursive", _ -> this.Fail("recursive is true or false", given.Span)
                                | "max_depth", _ -> this.Fail("max_depth is a whole number written as a literal", given.Span)
                                | _ -> this.Fail($"UNNEST has no option {option.Text} := ...", option.Span, "It has two: recursive := true takes apart every level, max_depth := n so many.")
                            depths.Add { given with Kind = SqlExprKind.Literal(SqlLiteral.Integer(depth.ToString(Globalization.CultureInfo.InvariantCulture))) }
                            None
                        else Some(this.Expression())))
                |> List.choose id
            match lists with
            | [ list ] when depths.Count = 0 -> [ list ]
            // (Of two options the last.)
            | [ list ] -> [ list; depths.[depths.Count - 1] ]
            | _ :: second :: _ -> this.Fail("UNNEST in SELECT takes one list", second.Span, "Lists unnested beside each other lie side by side: SELECT unnest(a), unnest(b).")
            | [] -> this.Fail("UNNEST takes a list", span)

        /// `repeat(value, n)` and `repeat_row(a, b, num_rows := n)` in FROM: so many rows of the values, each worked out once, as `SELECT r.* FROM (SELECT value) r, range(n)`.
        member private this.RepeatedRow(start: int) : SqlTableRef =
            let word = this.Advance()
            let isRow = word.Text.Length > 6
            let name = { Text = word.Text.ToLowerInvariant(); Quoted = false; Span = word.Span }
            let mutable count = None
            let values =
                this.Parenthesized(fun () ->
                    this.CommaList(fun () ->
                        if isRow && this.IsWord "NUM_ROWS" && (this.IsSymbol(":=", 1) || this.IsSymbol("=", 1)) then
                            this.Advance() |> ignore
                            this.Advance() |> ignore
                            count <- Some(this.Expression())
                            None
                        else Some(this.Expression())))
                |> List.choose id
            let values, count =
                match isRow, values, count with
                | true, _ :: _, Some count -> values, count
                | false, [ value; count ], _ -> [ value ], count
                | true, _, _ -> this.Fail("repeat_row takes the values of a row, and how many rows there are", word.Span, "repeat_row(1, 'a', num_rows := 3)")
                | _ -> this.Fail("repeat takes a value and how many rows there are of it", word.Span, "repeat('a', 3)")
            let span = this.SpanFrom start
            let refused = $"The number of rows {name.Text} gives is 0 or more"
            let expr kind = { Kind = kind; Span = count.Span }
            let rows =
                match count.Kind with
                | SqlExprKind.Literal(SqlLiteral.Integer _) -> count
                | SqlExprKind.Literal SqlLiteral.Null
                | SqlExprKind.Unary(_, { Kind = SqlExprKind.Literal(SqlLiteral.Integer _) }) -> this.Fail(refused, count.Span)
                | _ ->
                    let isCount = expr (SqlExprKind.Binary(SqlBinaryOp.GtEq, count, expr (SqlExprKind.Literal(SqlLiteral.Integer "0"))))
                    let error = { Name = [ { Text = "error"; Quoted = false; Span = count.Span } ]; Distinct = false; Star = false; Arguments = [ expr (SqlExprKind.Literal(SqlLiteral.String refused)) ]; OrderBy = []; IgnoreNulls = false; Filter = None; Over = None }
                    expr (SqlExprKind.Case(None, [ isCount, count ], Some(expr (SqlExprKind.Function error))))
            let select items from : SqlQuery =
                let select = { Distinct = false; DistinctOn = []; Items = items; From = from; Where = None; GroupBy = []; Having = None; Windows = []; Qualify = None; Span = span }
                { With = []; Recursive = false; Body = SqlQueryBody.Select select; OrderBy = []; Limit = None; Ties = false; Offset = None; Span = span }
            let named i = { name with Text = (if isRow then $"column{i}" else name.Text); Quoted = true }
            let row = { name with Text = "row"; Quoted = true }
            let values = select (values |> List.mapi (fun i v -> SqlSelectItem.Expr(v, Some(named i)))) []
            let from =
                [ SqlTableRef.Derived(values, Some { Name = row; Columns = [] }, span)
                  SqlTableRef.Series({ IncludesStop = false; Arguments = [ rows ]; Type = None; Ordinality = false }, None, span) ]
            let query = select [ SqlSelectItem.Wildcard(Some [ row ], { Exclude = []; Replace = []; Rename = [] }, span) ] from
            let alias = this.Alias $"for the rows of {name.Text}" |> Option.defaultValue { Name = name; Columns = [] }
            SqlTableRef.Derived(query, Some alias, this.SpanFrom start)

        /// The arguments of UNNEST in FROM.
        member private this.ListsToUnnest() : SqlExpr list =
            this.Parenthesized(fun () ->
                this.CommaList(fun () ->
                    if this.AtName() && this.IsSymbol(":=", 1) then
                        this.Fail($"UNNEST takes lists, and no option {this.Peek.Text} := ...", this.Peek.Span, "In SELECT it has recursive := true and max_depth := n; here the lists that are its items are unnested by a second UNNEST behind it.")
                    this.Expression()))

        /// `name := value`, a field and what it holds.
        member this.NamedValue(where: string) : SqlIdentifier * SqlExpr =
            if not (this.AtName() && this.IsSymbol(":=", 1)) then this.Expected("a field's name and ':='", $"in {where}")
            let name = this.Identifier "for a field"
            this.Advance() |> ignore
            name, this.Expression()

        /// Refuses the fields of a struct where two have one name, case aside.
        member this.EachOnce(names: SqlIdentifier list) =
            names
            |> List.iteri (fun i name ->
                if names |> List.take i |> List.exists (fun before -> String.Equals(before.Text, name.Text, StringComparison.OrdinalIgnoreCase)) then
                    this.Fail($"The struct has two fields named {name.Text}", name.Span, "The names of a struct's fields differ by more than case."))

        /// `IGNORE NULLS` (Some true) or `RESPECT NULLS` (Some false) when it comes next.
        member this.NullTreatment() : bool option =
            if (this.IsWord "IGNORE" || this.IsWord "RESPECT") && this.IsWord("NULLS", 1) then
                let ignoreNulls = this.Advance().Text.Equals("IGNORE", StringComparison.OrdinalIgnoreCase)
                this.Advance() |> ignore
                Some ignoreNulls
            else None

        /// An argument of a function: an expression, or what is worked out for each item of a list (`x -> x + 1`, `(x, i) -> x`,
        /// `lambda x: x + 1`). The arrow is one of a function where one is asked for (`ofItems`), and JSON's everywhere else.
        member this.Argument(ofItems: bool) : SqlExpr =
            let start = this.Peek.Span.Start
            let isName ahead = match this.PeekAt(ahead).Kind with SqlTokenKind.Word | SqlTokenKind.QuotedIdentifier -> true | _ -> false
            // The names between parentheses up to an arrow: `(x)`, `(x, i)`.
            let rec named ahead = isName ahead && (if this.IsSymbol(",", ahead + 1) then named (ahead + 2) else this.IsSymbol(")", ahead + 1) && this.IsSymbol("->", ahead + 2))
            let names () = this.CommaList(fun () -> this.Identifier "as the name of an item")
            if dialect.IsSpark then this.Expression()
            elif ofItems && isName 0 && this.IsSymbol("->", 1) then
                let item = this.Identifier "as the name of an item"
                this.Advance() |> ignore
                this.Node(SqlExprKind.Lambda([ item ], this.Expression()), start)
            elif ofItems && this.IsSymbol "(" && named 1 then
                let items = this.Parenthesized names
                this.Advance() |> ignore
                this.Node(SqlExprKind.Lambda(items, this.Expression()), start)
            elif this.IsWord "LAMBDA" && isName 1 && (this.IsSymbol(":", 2) || this.IsSymbol(",", 2)) then
                this.Advance() |> ignore
                let items = names ()
                this.ExpectSymbol(":", "after the names of a lambda")
                this.Node(SqlExprKind.Lambda(items, this.Expression()), start)
            else this.Expression()

        member this.FunctionCall(name: SqlName, start: int) : SqlExpr =
            let distinct, star, arguments, orderBy, inside =
                this.Parenthesized(fun () ->
                    if this.IsSymbol "*" then
                        this.Advance() |> ignore
                        false, true, [], [], None
                    elif this.IsSymbol ")" then false, false, [], [], None
                    else
                        let distinct =
                            if this.AcceptWord "DISTINCT" then true
                            else
                                this.AcceptWord "ALL" |> ignore
                                false
                        let ofItems = name.Length = 1 && SqlLexer.itemFunctions.Contains(name.Head.Text.ToLowerInvariant())
                        let mutable place = -1
                        let arguments = this.CommaList(fun () ->
                            place <- place + 1
                            this.Argument(ofItems && place = 1))
                        // The order an aggregate reads its rows in: `array_agg(x ORDER BY y DESC, z)`.
                        let orderBy =
                            if this.IsWord "ORDER" && this.IsWord("BY", 1) then
                                if dialect.IsSpark then this.Fail("ORDER BY inside a function call is not supported", this.Peek.Span, "Sort the list it gives: sort_array(collect_list(...)).")
                                this.Advance() |> ignore
                                this.Advance() |> ignore
                                this.CommaList(fun () -> this.OrderItem())
                            else []
                        distinct, false, arguments, orderBy, this.NullTreatment())
            // Both spellings: inside the parentheses (DuckDB, BigQuery) and after them (ISO, Oracle, SQL Server, Spark).
            let treatmentStart = this.Peek.Span
            let ignoreNulls =
                match inside, this.NullTreatment() with
                | Some _, Some _ -> this.Fail("IGNORE NULLS or RESPECT NULLS is written once", treatmentStart, "Keep the one inside the parentheses or the one after them.")
                | Some i, None
                | None, Some i -> i
                | None, None -> false
            // percentile_cont(fraction) WITHIN GROUP (ORDER BY x) is quantile_cont(x, fraction), and percentile_disc alike;
            // mode() WITHIN GROUP (ORDER BY x) is mode(x ORDER BY x).
            let name, arguments, orderBy =
                if not dialect.IsSpark && this.IsWord "WITHIN" && this.IsWord("GROUP", 1) then
                    let within = this.Peek.Span
                    this.Advance() |> ignore
                    this.Advance() |> ignore
                    let quantile =
                        match name with
                        | [ n ] when n.Text.Equals("mode", StringComparison.OrdinalIgnoreCase) && arguments.IsEmpty && not star -> "mode"
                        | [ n ] when n.Text.Equals("percentile_cont", StringComparison.OrdinalIgnoreCase) -> "quantile_cont"
                        | [ n ] when n.Text.Equals("percentile_disc", StringComparison.OrdinalIgnoreCase) -> "quantile_disc"
                        | _ -> this.Fail("WITHIN GROUP is read after percentile_cont(), percentile_disc() and mode() only", within)
                    if not (this.IsSymbol "(") then this.Expected("'(' and ORDER BY", "after WITHIN GROUP")
                    let order =
                        this.Parenthesized(fun () ->
                            this.ExpectWord("ORDER", "in WITHIN GROUP (ORDER BY value)")
                            this.ExpectWord("BY", "after ORDER")
                            this.OrderItem())
                    if quantile <> "mode" && order.Direction = SqlSortDirection.Descending then
                        this.Fail("WITHIN GROUP orders ascending here", order.Span, "Order ascending, and count the fraction from the other end.")
                    [ { name.Head with Text = quantile } ], order.Expr :: arguments, (if quantile = "mode" then [ order ] else orderBy)
                else name, arguments, orderBy
            let filter =
                if this.IsWord "FILTER" && this.IsSymbol("(", 1) then
                    if dialect.IsSpark then this.Fail("FILTER clauses are not supported", this.Peek.Span, "Write the condition in a CASE inside the aggregate.")
                    this.Advance() |> ignore
                    Some(
                        this.Parenthesized(fun () ->
                            this.AcceptWord "WHERE" |> ignore
                            this.Expression()))
                else None
            let over =
                if this.AcceptWord "OVER" then
                    if this.IsSymbol "(" then Some(this.Window())
                    elif dialect.IsSpark then this.Fail("Named windows are not supported", this.Peek.Span, "Write the window in parentheses after OVER.")
                    else
                        // A window of the WINDOW clause, as it is.
                        let named = this.Identifier "after OVER"
                        Some { Base = Some named; PartitionBy = []; OrderBy = []; Frame = None; Span = named.Span }
                else None
            this.Node(SqlExprKind.Function { Name = name; Distinct = distinct; Star = star; Arguments = arguments; OrderBy = orderBy; IgnoreNulls = ignoreNulls; Filter = filter; Over = over }, start)

        member this.Window() : SqlWindow =
            let start = this.Peek.Span.Start
            let named, partitionBy, orderBy, frame =
                this.Parenthesized(fun () ->
                    // A window of the WINDOW clause this one builds on: a name before the window's own clauses.
                    let named =
                        if not dialect.IsSpark && this.AtName()
                           && not (this.IsWord "PARTITION" || this.IsWord "ORDER" || this.IsWord "ROWS" || this.IsWord "RANGE" || this.IsWord "GROUPS") then
                            Some(this.Identifier "in a window")
                        else None
                    let partitionBy =
                        if this.AcceptWord "PARTITION" then
                            this.ExpectWord("BY", "after PARTITION")
                            this.CommaList(fun () -> this.Expression())
                        else []
                    let orderBy =
                        if this.AcceptWord "ORDER" then
                            this.ExpectWord("BY", "after ORDER")
                            this.CommaList(fun () -> this.OrderItem())
                        else []
                    let frame =
                        if this.IsWord "ROWS" || this.IsWord "RANGE" || this.IsWord "GROUPS" then Some(this.Frame()) else None
                    named, partitionBy, orderBy, frame)
            { Base = named; PartitionBy = partitionBy; OrderBy = orderBy; Frame = frame; Span = this.SpanFrom start }

        member this.Frame() : SqlFrame =
            let start = this.Peek.Span.Start
            let unit =
                match this.Advance().Text.ToUpperInvariant() with
                | "ROWS" -> SqlFrameUnit.Rows
                | "RANGE" -> SqlFrameUnit.Range
                | _ -> SqlFrameUnit.Groups
            let bound () =
                if this.AcceptWord "UNBOUNDED" then
                    if this.AcceptWord "PRECEDING" then SqlFrameBound.UnboundedPreceding
                    elif this.AcceptWord "FOLLOWING" then SqlFrameBound.UnboundedFollowing
                    else this.Expected("PRECEDING or FOLLOWING", "after UNBOUNDED")
                elif this.AcceptWord "CURRENT" then
                    this.ExpectWord("ROW", "after CURRENT")
                    SqlFrameBound.CurrentRow
                else
                    let offset = this.Binary 5
                    if this.AcceptWord "PRECEDING" then SqlFrameBound.Preceding offset
                    elif this.AcceptWord "FOLLOWING" then SqlFrameBound.Following offset
                    else this.Expected("PRECEDING or FOLLOWING", "after a frame offset")
            let first, last =
                if this.AcceptWord "BETWEEN" then
                    let first = bound ()
                    this.ExpectWord("AND", "between the bounds of the frame")
                    first, Some(bound ())
                else bound (), None
            let exclude =
                if dialect.IsSpark || not (this.AcceptWord "EXCLUDE") then None
                elif this.AcceptWord "CURRENT" then
                    this.ExpectWord("ROW", "after CURRENT")
                    Some Kaminari.Samidare.IR.FrameExclusion.CurrentRow
                elif this.AcceptWord "GROUP" then Some Kaminari.Samidare.IR.FrameExclusion.Group
                elif this.AcceptWord "TIES" then Some Kaminari.Samidare.IR.FrameExclusion.Ties
                elif this.AcceptWord "NO" then
                    this.ExpectWord("OTHERS", "after NO")
                    None
                else this.Expected("CURRENT ROW, GROUP, TIES or NO OTHERS", "after EXCLUDE")
            { Unit = unit; Start = first; End = last; Exclude = exclude; Span = this.SpanFrom start }

        member this.OrderItem() : SqlOrderItem =
            let start = this.Peek.Span.Start
            let from = this.Position
            let expr = this.Expression()
            this.NotByValue(from, "ORDER BY names")
            this.OrderItemOf(expr, start)

        /// The direction and the place of nulls behind what is ordered by.
        member this.OrderItemOf(expr: SqlExpr, start: int) : SqlOrderItem =
            let direction =
                if this.AcceptWord "ASC" then SqlSortDirection.Ascending
                elif this.AcceptWord "DESC" then SqlSortDirection.Descending
                else SqlSortDirection.Default
            let nulls =
                if this.AcceptWord "NULLS" then
                    if this.AcceptWord "FIRST" then SqlNullOrder.First
                    elif this.AcceptWord "LAST" then SqlNullOrder.Last
                    else this.Expected("FIRST or LAST", "after NULLS")
                else SqlNullOrder.Default
            { Expr = expr; Direction = direction; Nulls = nulls; Span = this.SpanFrom start }

        member this.Case() : SqlExpr =
            let start = this.Peek.Span.Start
            this.ExpectWord("CASE", "")
            let operand = if this.IsWord "WHEN" then None else Some(this.Expression())
            let whens = ResizeArray()
            while this.AcceptWord "WHEN" do
                let test = this.Expression()
                this.ExpectWord("THEN", "after the condition of WHEN")
                whens.Add(test, this.Expression())
            if whens.Count = 0 then this.Expected("WHEN", "in CASE")
            let otherwise = if this.AcceptWord "ELSE" then Some(this.Expression()) else None
            this.ExpectWord("END", "to close CASE")
            this.Node(SqlExprKind.Case(operand, List.ofSeq whens, otherwise), start)

        /// The items of a list after `ARRAY`, from its `[` to its `]`.
        member this.ArrayItems(start: int) : SqlExpr =
            this.Advance() |> ignore
            let items = if this.IsSymbol "]" then [] else this.CommaList(fun () -> this.Expression())
            if not (this.AcceptSymbol "]") then this.Expected("']'", "to close the list")
            this.Node(SqlExprKind.ArrayLiteral items, start)

        /// A type in CAST, and the lists of it: `INTEGER[]`, `INTEGER[][]`, of a fixed size `FLOAT[3]` (`INTEGER[2][3]`: 3 lists of 2).
        member this.TypeName() : SqlTypeName =
            let start = this.Peek.Span.Start
            let mutable t = this.ItemTypeName()
            let sized () = this.PeekAt(1).Kind = SqlTokenKind.Integer && this.IsSymbol("]", 2)
            while not dialect.IsSpark && this.IsSymbol "[" && (this.IsSymbol("]", 1) || sized ()) do
                this.Advance() |> ignore
                let size =
                    if this.IsSymbol "]" then []
                    else
                        let written = this.Advance()
                        match Int32.TryParse written.Text with
                        | true, 0 -> this.Fail("Lists of a fixed size have 1 item or more", written.Span)
                        | true, n -> [ n ]
                        | _ -> this.Fail($"Lists of {written.Text} items are too large", written.Span)
                this.Advance() |> ignore
                t <- { Name = "ARRAY"; Parameters = size; Arguments = [ t ]; Fields = []; Span = this.SpanFrom start }
            t

        /// A type in CAST: words (`DOUBLE PRECISION`, `TIMESTAMP WITH TIME ZONE`) and integer parameters.
        member this.ItemTypeName() : SqlTypeName =
            let start = this.Peek.Span.Start
            if this.Peek.Kind <> SqlTokenKind.Word then this.Expected("a type", "after AS")
            let words = ResizeArray [ this.Advance().Text.ToUpperInvariant() ]
            let continuation = [ "PRECISION"; "VARYING"; "WITH"; "WITHOUT"; "TIME"; "ZONE" ]
            while continuation |> List.exists (fun w -> this.IsWord w) do
                words.Add(this.Advance().Text.ToUpperInvariant())
            // Type arguments: MAP(K, V) as DuckDB writes it, MAP<K, V> as Spark does; ARRAY<T> and ARRAY(T).
            if words.Count = 1 && (words.[0] = "MAP" || (words.[0] = "ARRAY" && not dialect.IsSpark)) && (this.IsSymbol "(" || this.IsSymbol "<") then
                let angled = this.Advance().Text = "<"
                let arguments = this.CommaList(fun () -> this.TypeName())
                let close = if angled then ">" else ")"
                if not (this.AcceptSymbol close) then this.Expected($"'{close}'", $"to close the {words.[0].ToLowerInvariant()} type")
                { Name = words.[0]; Parameters = []; Arguments = arguments; Fields = []; Span = this.SpanFrom start }
            else
            // STRUCT(a INTEGER, b VARCHAR).
            if words.Count = 1 && words.[0] = "STRUCT" && not dialect.IsSpark then
                if not (this.IsSymbol "(") then this.Expected("'(' and the fields", "after STRUCT")
                let fields = this.Parenthesized(fun () -> this.CommaList(fun () -> this.Identifier "for a field of a struct", this.TypeName()))
                this.EachOnce(fields |> List.map fst)
                { Name = "STRUCT"; Parameters = []; Arguments = fields |> List.map snd; Fields = fields |> List.map fst; Span = this.SpanFrom start }
            else
            let parameters =
                if this.IsSymbol "(" then
                    this.Parenthesized(fun () ->
                        this.CommaList(fun () ->
                            let t = this.Peek
                            if t.Kind <> SqlTokenKind.Integer then this.Expected("an integer", "as a type parameter")
                            this.Advance() |> ignore
                            match Int32.TryParse t.Text with
                            | true, v -> v
                            | _ -> this.Fail($"The type parameter {t.Text} is too large", t.Span)))
                else []
            { Name = String.Join(" ", words); Parameters = parameters; Arguments = []; Fields = []; Span = this.SpanFrom start }

        // ------------------------------------------------------------------------------------------------------
        // Statements
        // ------------------------------------------------------------------------------------------------------

        /// A text of COPY's own: written out, or a value given beside the statement.
        member this.CopyValue(what: string) : SqlOptionValue =
            let token = this.Peek
            let given (text: string) quoted = { Text = text; IsQuotedName = quoted; Span = this.SpanFrom token.Span.Start }
            match token.Kind with
            | SqlTokenKind.String | SqlTokenKind.Integer | SqlTokenKind.Decimal | SqlTokenKind.Float | SqlTokenKind.Word ->
                this.Advance() |> ignore
                given token.Text false
            | SqlTokenKind.QuotedIdentifier ->
                this.Advance() |> ignore
                given token.Text true
            | SqlTokenKind.Symbol when token.Text = "-" && (this.PeekAt 1).Kind = SqlTokenKind.Integer ->
                this.Advance() |> ignore
                given ("-" + this.Advance().Text) false
            | SqlTokenKind.Parameter ->
                this.Advance() |> ignore
                match parameter token with
                | SqlExprKind.Literal(SqlLiteral.String s) -> given s false
                | SqlExprKind.Literal(SqlLiteral.Boolean b) -> given (if b then "true" else "false") false
                | SqlExprKind.Literal(SqlLiteral.Parameter(_, value)) -> given (SqlOptionValues.textOf value) false
                | _ -> this.Fail($"{what} is one value, not a list or a null", token.Span)
            | _ -> this.Expected("a value", $"for {what}")

        /// `COPY table [(columns)] | (query) TO 'path' [[WITH] (options)]`.
        member this.Copy() : SqlCopy =
            this.ExpectWord("COPY", "")
            let refuseFrom () =
                if this.IsWord "FROM" then
                    this.Fail("COPY ... FROM is written as an INSERT here", this.Peek.Span, "INSERT INTO sales SELECT * FROM read_csv('sales.csv'), or to make the table of the file: CREATE TABLE sales AS SELECT * FROM 'sales.csv'.")
            let query =
                if this.IsSymbol "(" then this.Parenthesized(fun () -> this.Query())
                else
                    // A table's name is SELECT * FROM it, and its columns SELECT them: read as that, each name at its own place.
                    let start = this.Position
                    this.Name "of a table after COPY" |> this.ReadsTable
                    let name = tokens.[start .. this.Position - 1]
                    refuseFrom ()
                    let columnsFrom = this.Position + 1
                    let columns =
                        if this.IsSymbol "(" then
                            this.Parenthesized(fun () -> this.CommaList(fun () -> this.Identifier "of a column to copy")) |> ignore
                            tokens.[columnsFrom .. this.Position - 2]
                        else [||]
                    let place = { name.[0].Span with Length = 0 }
                    let word text = { Kind = SqlTokenKind.Word; Text = text; Span = place }
                    let written =
                        [| word "SELECT"
                           if columns.Length = 0 then { Kind = SqlTokenKind.Symbol; Text = "*"; Span = place } else yield! columns
                           word "FROM"
                           yield! name
                           { Kind = SqlTokenKind.End; Text = ""; Span = { Start = text.Length; Length = 0 } } |]
                    Parser(dialect, text, written, parameter).Query()
            refuseFrom ()
            this.ExpectWord("TO", "and the file's path, after what is copied")
            if this.Peek.Kind <> SqlTokenKind.String && this.Peek.Kind <> SqlTokenKind.Parameter then this.Expected("a path in single quotes", "after TO")
            let path = this.CopyValue "The path"
            let options =
                if this.AcceptWord "WITH" || this.IsSymbol "(" then
                    if not (this.IsSymbol "(") then this.Expected("'(' with the options", "after WITH")
                    this.Parenthesized(fun () ->
                        this.CommaList(fun () ->
                            // (Words that are keywords elsewhere name options too: NULL.)
                            let name = this.Peek
                            if name.Kind <> SqlTokenKind.Word then this.Expected("an option's name", "in the options of COPY")
                            this.Advance() |> ignore
                            let what = name.Text.ToUpperInvariant()
                            let values =
                                if this.IsSymbol "," || this.IsSymbol ")" then []
                                elif this.IsSymbol "(" then this.Parenthesized(fun () -> this.CommaList(fun () -> this.CopyValue what))
                                else [ this.CopyValue what ]
                            { Name = { Text = name.Text; Quoted = false; Span = name.Span }; Values = values; Fields = [] }))
                else []
            { Query = query; Path = path.Text; PathSpan = path.Span; Options = options }

        /// `name(x [type], ...) [RETURNS type] RETURN | AS expression`, behind CREATE FUNCTION or MACRO.
        member this.CreateFunction(replaces: bool) : SqlFunctionDefinition =
            if this.IsWord "IF" && this.IsWord("NOT", 1) then
                this.Fail("CREATE FUNCTION takes no IF NOT EXISTS", this.Peek.Span, "CREATE OR REPLACE FUNCTION puts the function in the place of one of its name.")
            let name = this.Identifier "of the function"
            let parameters =
                if not (this.IsSymbol "(") then this.Expected("'(' and the parameters", "after the function's name")
                if this.IsSymbol(")", 1) then
                    this.Advance() |> ignore
                    this.Advance() |> ignore
                    []
                else
                    this.Parenthesized(fun () ->
                        this.CommaList(fun () ->
                            let name = this.Identifier "of a parameter"
                            if this.IsSymbol ":=" || this.IsWord "DEFAULT" then this.Fail($"The parameter {name.Text} has a value of its own, and each is given in a call", this.Peek.Span, "Leave it out.")
                            name, (if this.Peek.Kind = SqlTokenKind.Word then Some(this.TypeName()) else None)))
            parameters
            |> List.iteri (fun i (name, _) ->
                if parameters |> List.take i |> List.exists (fun (before, _) -> String.Equals(before.Text, name.Text, StringComparison.OrdinalIgnoreCase)) then
                    this.Fail($"The function has two parameters named {name.Text}", name.Span))
            let refuseRows () =
                if this.IsWord "TABLE" || this.IsWord "SELECT" then
                    this.Fail("A function made in SQL gives one value, no rows of a query", this.Peek.Span, "A query with a name is a view: CREATE VIEW paid AS SELECT .... A list is one value: FROM f(x) reads its items as rows.")
            let returns =
                if this.AcceptWord "RETURNS" then
                    refuseRows ()
                    if this.Peek.Kind <> SqlTokenKind.Word then this.Expected("a type", "after RETURNS")
                    Some(this.TypeName())
                else None
            if not (this.AcceptWord "RETURN" || this.AcceptWord "AS") then this.Expected("RETURN and an expression", "after the function's parameters and type")
            refuseRows ()
            { Name = name; Replaces = replaces; Parameters = parameters; Returns = returns; Body = this.Expression() }

        member this.ColumnsOnce(names: SqlIdentifier list) =
            names
            |> List.iteri (fun i name ->
                if names |> List.take i |> List.exists (fun before -> String.Equals(before.Text, name.Text, StringComparison.OrdinalIgnoreCase)) then
                    this.Fail($"The column {name.Text} is named twice", name.Span, "Case does not tell names apart."))

        /// `IF EXISTS`, or with `negated` `IF NOT EXISTS`.
        member this.AcceptIfExists(negated: bool) : bool =
            let words = if negated then [ "IF"; "NOT"; "EXISTS" ] else [ "IF"; "EXISTS" ]
            let isThere = words |> List.indexed |> List.forall (fun (i, word) -> this.IsWord(word, i))
            if isThere then words |> List.iter (fun _ -> this.Advance() |> ignore)
            isThere

        /// The name of a table or a view that a statement makes, changes or takes away.
        member this.Owned(where: string) : SqlIdentifier =
            match this.Name where with
            | [ name ] -> name
            | parts ->
                let shown = parts |> List.map _.Text |> String.concat "."
                this.Fail($"The name {shown} has {parts.Length} parts, and a table of this catalog has one", { parts.Head.Span with Length = (List.last parts).Span.End - parts.Head.Span.Start }, $"Write {(List.last parts).Text}, or another name without a dot. Of a table in a lakehouse CREATE TABLE, ALTER TABLE, INSERT INTO, UPDATE, DELETE, MERGE INTO, TRUNCATE, OPTIMIZE, VACUUM, RESTORE and queries are understood.")

        /// A table's name that may be one in an added catalog.
        member this.OwnedOrOutside(where: string) : SqlName =
            let name = this.Name where
            if this.AtVersion() then
                this.Fail("An earlier version of a table is read, not changed", this.Peek.Span, $"RESTORE TABLE {SqlNameText.shown name} TO VERSION AS OF n brings one back.")
            name

        /// The name of a table in an added catalog, of which `what` is.
        member this.Outside(what: string) : SqlName =
            match this.OwnedOrOutside "of the table" with
            | [ name ] -> this.Fail($"{what} is of the tables of a lakehouse", name.Span, $"Their files are on disk, and {name.Text} has none: a table of a lakehouse that was added is named lake.{name.Text}.")
            | name -> name

        /// `'delta.appendOnly'`.
        member this.PropertyName() : SqlIdentifier =
            let key = this.CopyValue "A property's name"
            { Text = key.Text; Quoted = true; Span = key.Span }

        /// `('key' = 'value', ...)`, behind TBLPROPERTIES.
        member this.Properties() : (SqlIdentifier * string) list =
            this.Parenthesized(fun () ->
                this.CommaList(fun () ->
                    let key = this.PropertyName()
                    if not (this.AcceptSymbol "=") then this.Expected("'=' and a value", "after the property's name")
                    key, (this.CopyValue "A property").Text))

        /// `[USING DELTA] [PARTITIONED BY (a, b)] [CLUSTER BY (a, b.c)] [TBLPROPERTIES ('key' = 'value', ...)]`, behind the name and the columns of a table in an added catalog.
        member this.TableOptions(name: SqlName) : SqlTableOptions =
            let mutable partitions, clustered, properties = [], [], []
            let start = this.Peek.Span
            let mutable go = true
            while go do
                if this.IsWord "USING" then
                    this.Advance() |> ignore
                    if not (this.AcceptWord "DELTA") then this.Expected("DELTA", "after USING: the tables of a lakehouse are Delta tables")
                elif this.IsWord "PARTITIONED" && partitions.IsEmpty then
                    this.Advance() |> ignore
                    this.ExpectWord("BY", "after PARTITIONED")
                    partitions <- this.ColumnNames()
                    if partitions.IsEmpty then this.Expected("'(' and the columns", "after PARTITIONED BY")
                elif this.IsWord "CLUSTER" && clustered.IsEmpty then clustered <- this.ClusterColumns()
                elif this.IsWord "TBLPROPERTIES" && properties.IsEmpty then
                    this.Advance() |> ignore
                    properties <- this.Properties()
                else go <- false
            if name.Tail.IsEmpty && not (partitions.IsEmpty && clustered.IsEmpty && properties.IsEmpty) then
                this.Fail("PARTITIONED BY, CLUSTER BY and TBLPROPERTIES are of tables in a lakehouse", start, $"{name.Head.Text} is held in memory: leave them out, or name a table of a lakehouse that was added, lake.{name.Head.Text}.")
            { PartitionedBy = partitions; ClusteredBy = clustered; Properties = properties }

        /// `CLUSTER BY (a, b.c)`: fields of records too.
        member this.ClusterColumns() : SqlName list =
            this.ExpectWord("CLUSTER", "")
            this.ExpectWord("BY", "after CLUSTER")
            if not (this.IsSymbol "(") then this.Expected("'(' and the columns", "after CLUSTER BY")
            this.Parenthesized(fun () -> this.CommaList(fun () -> this.Name "of a column"))

        /// Column names in parentheses, where they are written.
        member this.ColumnNames() : SqlIdentifier list =
            if not (this.IsSymbol "(") then []
            else
                let names = this.Parenthesized(fun () -> this.CommaList(fun () -> this.Identifier "of a column"))
                this.ColumnsOnce names
                names

        /// Refuses what other databases say of a column or a table and no table here keeps.
        member this.RefuseConstraint() =
            let refuse what hint = this.Fail($"{what} are not kept", this.Peek.Span, hint)
            if this.IsWord "PRIMARY" || this.IsWord "UNIQUE" then refuse "Keys" "Leave it out. MERGE INTO updates the rows that are there and inserts the others, by any condition."
            elif this.IsWord "CHECK" || this.IsWord "CONSTRAINT" then refuse "Constraints other than NOT NULL" "Leave it out, or look for the rows that break it: SELECT count(*) FROM t WHERE NOT (condition). A table in a lakehouse keeps them: ALTER TABLE lake.t ADD CONSTRAINT small CHECK (n < 5)."
            elif this.IsWord "REFERENCES" || this.IsWord "FOREIGN" then refuse "Foreign keys" "Leave it out. SELECT * FROM t ANTI JOIN u USING (id) gives the rows that have none there."
            elif this.IsWord "GENERATED" then refuse "Generated columns" "A view works a column out each time it is read: CREATE VIEW v AS SELECT *, a + b AS c FROM t."

        /// `name type [NOT NULL] [DEFAULT expression] [COMMENT 'text']`.
        member this.ColumnDefinition() : SqlColumnDefinition =
            let name = this.Identifier "of a column"
            if this.Peek.Kind <> SqlTokenKind.Word then this.Expected("a type", $"after the column {name.Text}")
            let columnType = this.TypeName()
            let mutable notNull, value, comment = false, None, None
            let mutable go = true
            while go do
                this.RefuseConstraint()
                if this.AcceptWord "NOT" then
                    this.ExpectWord("NULL", "after NOT")
                    notNull <- true
                elif this.AcceptWord "NULL" then ()
                // (Tighter than NOT: the next word may be NOT NULL's.)
                elif this.AcceptWord "DEFAULT" then value <- Some(this.Binary 5)
                elif this.IsWord "COMMENT" then comment <- Some(this.Comment())
                else go <- false
            { Name = name; Type = columnType; NotNull = notNull; Default = value; Comment = comment }

        /// `COMMENT 'text'`.
        member this.Comment() : string =
            this.ExpectWord("COMMENT", "")
            if this.Peek.Kind <> SqlTokenKind.String then this.Expected("a text", "after COMMENT")
            this.Advance().Text

        /// `FIRST`, `AFTER column`, where it is written.
        member this.ColumnPlace() : SqlColumnPlace option =
            if this.AcceptWord "FIRST" then Some SqlColumnPlace.First
            elif this.AcceptWord "AFTER" then Some(SqlColumnPlace.After(this.Identifier "of a column"))
            else None

        /// An expression in parentheses that a table keeps for all engines: as Spark writes it, whose names stand in backticks and whose texts have escapes.
        member this.KeptExpression() : string * SqlSpan =
            let start = this.Position + 1
            let expression = this.Parenthesized(fun () -> this.Expression())
            let kept = Text.StringBuilder()
            for i in start .. this.Position - 2 do
                let token = this.TokenAt i
                if i > start && this.TokenAt(i - 1).Span.End < token.Span.Start then kept.Append ' ' |> ignore
                match token.Kind with
                | SqlTokenKind.QuotedIdentifier -> kept.Append('`').Append(token.Text.Replace("`", "``")).Append('`')
                | SqlTokenKind.String -> kept.Append('\'').Append(token.Text.Replace("\\", "\\\\").Replace("'", "\\'")).Append('\'')
                | SqlTokenKind.Parameter -> this.Fail("What a table keeps has no parameters", token.Span, "Write the value into the text.")
                | _ -> kept.Append(text, token.Span.Start, token.Span.Length)
                |> ignore
            kept.ToString(), expression.Span

        /// The query behind CREATE TABLE name AS and CREATE VIEW name AS.
        member this.NamedQuery(name: SqlName, existing: SqlExisting, columns: SqlIdentifier list, options: SqlTableOptions) : SqlNamedQuery =
            this.ExpectWord("AS", "and a query")
            { Name = List.last name; Within = List.take (name.Length - 1) name; Options = options; Existing = existing; Columns = columns; Query = this.Query() }

        /// `name (column type, ...)`, `name [(columns)] AS query [WITH [NO] DATA]`.
        member this.CreateTable(existing: SqlExisting) : SqlStatement =
            let name = this.OwnedOrOutside "of the table"
            if this.IsSymbol "(" && not (this.AtName 1 && (this.IsSymbol(",", 2) || this.IsSymbol(")", 2))) then
                let columns =
                    this.Parenthesized(fun () ->
                        this.CommaList(fun () ->
                            // (Of the table as a whole, behind the columns.)
                            if this.IsSymbol("(", 1) || this.IsWord("KEY", 1) || this.IsWord "CONSTRAINT" then this.RefuseConstraint()
                            this.ColumnDefinition()))
                this.ColumnsOnce(columns |> List.map _.Name)
                SqlStatement.CreateTable(name, existing, columns, this.TableOptions name)
            else
                let columns = this.ColumnNames()
                let options = this.TableOptions name
                let named = this.NamedQuery(name, existing, columns, options)
                let withData =
                    if this.AcceptWord "WITH" then
                        let none = this.AcceptWord "NO"
                        this.ExpectWord("DATA", "after WITH")
                        not none
                    else true
                SqlStatement.CreateTableAs(named, withData)

        member this.Create() : SqlStatement =
            this.ExpectWord("CREATE", "")
            let replaces = this.AcceptWord "OR"
            if replaces then this.ExpectWord("REPLACE", "after CREATE OR")
            // (Each lives as long as the catalog, which is what these say: none is kept anywhere.)
            if this.IsWord "GLOBAL" then this.Fail("GLOBAL tables are not supported", this.Peek.Span, "Leave the word out: a table is there for all who use this catalog.")
            this.AcceptWord "LOCAL" |> ignore
            if not (this.AcceptWord "TEMP") then this.AcceptWord "TEMPORARY" |> ignore
            let existing () =
                let word = this.Peek.Span
                match this.AcceptIfExists true with
                | true when replaces -> this.Fail("OR REPLACE and IF NOT EXISTS say two things of a name that is taken", word, "Keep one: OR REPLACE puts the new one in its place, IF NOT EXISTS leaves the old one.")
                | true -> SqlExisting.Kept
                | false -> if replaces then SqlExisting.Replaced else SqlExisting.Fails
            if this.AcceptWord "FUNCTION" || this.AcceptWord "MACRO" then SqlStatement.CreateFunction(this.CreateFunction replaces)
            elif this.AcceptWord "TABLE" then this.CreateTable(existing ())
            elif this.AcceptWord "VIEW" then
                let existing = existing ()
                let name = this.Owned "of the view"
                SqlStatement.CreateView(this.NamedQuery([ name ], existing, this.ColumnNames(), SqlTableOptions.None))
            elif this.IsWord "MATERIALIZED" then
                this.Fail("A view's rows are not kept", this.Peek.Span, "CREATE TABLE t AS SELECT ... keeps the rows there are now; CREATE VIEW v AS SELECT ... reads them anew each time.")
            else this.Expected("TABLE, VIEW or FUNCTION", "after CREATE")

        member this.Drop() : SqlStatement =
            this.ExpectWord("DROP", "")
            let made, what =
                if this.AcceptWord "FUNCTION" || this.AcceptWord "MACRO" then SqlStatement.DropFunction, "of the function"
                elif this.AcceptWord "TABLE" then SqlStatement.DropTable, "of the table"
                elif this.AcceptWord "VIEW" then SqlStatement.DropView, "of the view"
                else this.Expected("TABLE, VIEW or FUNCTION", "after DROP")
            let ifExists = this.AcceptIfExists false
            if what = "of the table" then
                let start = this.Position
                match this.Name what with
                | _ :: _ :: _ as name ->
                    let shown = SqlNameText.shown name
                    this.Fail($"DROP TABLE {shown} would delete the files of all who read it, for good", SqlNameText.span name, $"DELETE FROM {shown} takes its rows away, and its versions before stay readable. To be rid of the table delete its directory, in the program.")
                | _ -> this.Rewind start
            let name = this.Owned what
            // (Nothing hangs on a table that would go with it: a view that reads it says so when it is read.)
            if not (this.AcceptWord "CASCADE") then this.AcceptWord "RESTRICT" |> ignore
            if this.IsSymbol "," then this.Fail("DROP takes one name", this.Peek.Span, "Run one DROP for each.")
            made (name, ifExists)

        /// `table [[AS] alias]`.
        member this.Target(ctes: SqlCommonTable list, recursive: bool) : SqlTarget =
            let name = this.OwnedOrOutside "of the table"
            let alias = if this.AcceptWord "AS" || this.AtName() && not (this.IsWord "SET" || this.IsWord "RETURNING") then Some(this.Identifier "for the table") else None
            { Table = List.last name; Within = List.take (name.Length - 1) name; Alias = alias; With = ctes; Recursive = recursive }

        /// `a = expression, ...`, behind SET.
        member this.Assignments() : SqlAssignments =
            if this.IsSymbol "(" then this.Fail("SET takes one column at a time", this.Peek.Span, "Write SET a = x, b = y: each reads the row as it was, so that SET a = b, b = a swaps the two.")
            let assignments =
                this.CommaList(fun () ->
                    match this.Name "of a column after SET" with
                    | parts when this.IsSymbol "=" ->
                        this.Advance() |> ignore
                        parts, this.Expression()
                    | _ -> this.Expected("'=' and a value", "after the column"))
            let assignments =
                assignments
                |> List.map (fun (name, value) ->
                    match name with
                    | [ column ] -> column, value
                    | _ -> this.Fail($"SET names a column alone, without its table", { name.Head.Span with Length = (List.last name).Span.End - name.Head.Span.Start }, $"Write SET {(List.last name).Text} = ...; a field of a struct is changed with the whole struct: SET s = {{'a': 1, 'b': s.b}}."))
            this.ColumnsOnce(assignments |> List.map fst)
            assignments

        member this.WhereOf() : SqlExpr option = if this.AcceptWord "WHERE" then Some(this.Expression()) else None

        member this.Insert(ctes: SqlCommonTable list, recursive: bool) : SqlStatement =
            this.ExpectWord("INSERT", "")
            if this.IsWord "OR" then this.Fail("INSERT OR ... is not supported: no table here has a key", this.Peek.Span, "MERGE INTO t USING (SELECT ...) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *.")
            if this.IsWord "OVERWRITE" then this.Fail("INSERT OVERWRITE is not supported", this.Peek.Span, "CREATE OR REPLACE TABLE t AS SELECT ... puts other rows in the place of all there are.")
            this.ExpectWord("INTO", "after INSERT")
            let name = this.OwnedOrOutside "of the table"
            let target = { Table = List.last name; Within = List.take (name.Length - 1) name; Alias = None; With = ctes; Recursive = recursive }
            let columns =
                if this.IsSymbol "(" && not (this.StartsQuery 0) then SqlInsertColumns.Named(this.ColumnNames())
                elif this.IsWord "BY" && (this.IsWord("NAME", 1) || this.IsWord("POSITION", 1)) then
                    this.Advance() |> ignore
                    if this.Advance().Text.Equals("NAME", StringComparison.OrdinalIgnoreCase) then SqlInsertColumns.ByName else SqlInsertColumns.All
                else SqlInsertColumns.All
            let start = this.Peek.Span.Start
            let query =
                if this.IsWord "DEFAULT" && this.IsWord("VALUES", 1) then
                    this.Advance() |> ignore
                    this.Advance() |> ignore
                    let span = this.SpanFrom start
                    { With = []; Recursive = false; Body = SqlQueryBody.Values([ [] ], span); OrderBy = []; Limit = None; Ties = false; Offset = None; Span = span }
                elif this.StartsQuery 0 then this.Query()
                else this.Expected("VALUES or a query", "after INSERT INTO and the table")
            if this.IsWord "ON" then this.Fail("ON CONFLICT is not supported: no table here has a key", this.Peek.Span, "MERGE INTO t USING (SELECT ...) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *.")
            SqlStatement.Insert(target, columns, query)

        member this.Update(ctes: SqlCommonTable list, recursive: bool) : SqlStatement =
            this.ExpectWord("UPDATE", "")
            let target = this.Target(ctes, recursive)
            this.ExpectWord("SET", "after UPDATE and the table")
            let set = this.Assignments()
            if this.IsWord "FROM" then
                this.Fail("UPDATE ... FROM is not supported: a row that meets two others would get the values of either", this.Peek.Span, $"Write MERGE INTO {target.Table.Text} USING s ON condition WHEN MATCHED THEN UPDATE SET ..., or take one value: SET a = (SELECT s.a FROM s WHERE s.id = {target.Name.Text}.id).")
            SqlStatement.Update(target, set, this.WhereOf())

        member this.Delete(ctes: SqlCommonTable list, recursive: bool) : SqlStatement =
            this.ExpectWord("DELETE", "")
            this.ExpectWord("FROM", "after DELETE")
            let target = this.Target(ctes, recursive)
            if this.IsWord "USING" then this.Fail("DELETE ... USING is not supported", this.Peek.Span, $"Write DELETE FROM {target.Table.Text} WHERE EXISTS (SELECT 1 FROM s WHERE s.id = {target.Name.Text}.id).")
            SqlStatement.Delete(target, this.WhereOf())

        member this.MergeClause() : SqlMergeClause =
            let start = this.Peek.Span.Start
            this.ExpectWord("WHEN", "and what is done with a row, in MERGE INTO")
            let negated = this.AcceptWord "NOT"
            this.ExpectWord("MATCHED", (if negated then "after WHEN NOT" else "after WHEN"))
            let matches =
                if not negated then SqlMergeMatch.Matched
                elif not (this.AcceptWord "BY") then SqlMergeMatch.NotMatched
                elif this.AcceptWord "SOURCE" then SqlMergeMatch.NotMatchedBySource
                elif this.AcceptWord "TARGET" then SqlMergeMatch.NotMatched
                else this.Expected("SOURCE or TARGET", "after WHEN NOT MATCHED BY")
            let condition = if this.AcceptWord "AND" then Some(this.Expression()) else None
            this.ExpectWord("THEN", "in WHEN ... THEN")
            let at = this.Peek
            let action =
                if this.AcceptWord "UPDATE" then
                    this.ExpectWord("SET", "after UPDATE")
                    if this.AcceptSymbol "*" then SqlMergeAction.UpdateAll else SqlMergeAction.Update(this.Assignments())
                elif this.AcceptWord "DELETE" then SqlMergeAction.Delete
                elif this.AcceptWord "INSERT" then
                    if this.AcceptSymbol "*" then SqlMergeAction.InsertAll
                    else
                        let columns = match this.ColumnNames() with [] -> SqlInsertColumns.All | names -> SqlInsertColumns.Named names
                        this.ExpectWord("VALUES", "after INSERT, or '*'")
                        SqlMergeAction.Insert(columns, this.Parenthesized(fun () -> this.CommaList(fun () -> this.Expression())))
                elif this.IsWord "DO" && this.IsWord("NOTHING", 1) then
                    this.Advance() |> ignore
                    this.Advance() |> ignore
                    SqlMergeAction.Nothing
                else this.Expected("UPDATE, DELETE, INSERT or DO NOTHING", "after THEN")
            match matches, action with
            | SqlMergeMatch.NotMatched, (SqlMergeAction.Update _ | SqlMergeAction.UpdateAll | SqlMergeAction.Delete) ->
                this.Fail("WHEN NOT MATCHED is of rows the table does not have: they are inserted", at.Span, "Rows of the table that the source does not have are WHEN NOT MATCHED BY SOURCE.")
            | (SqlMergeMatch.Matched | SqlMergeMatch.NotMatchedBySource), (SqlMergeAction.Insert _ | SqlMergeAction.InsertAll) ->
                this.Fail("Rows the table has are updated or deleted, not inserted", at.Span, "Rows it does not have are WHEN NOT MATCHED.")
            | SqlMergeMatch.NotMatchedBySource, SqlMergeAction.UpdateAll ->
                this.Fail("UPDATE SET * takes the source's row, and WHEN NOT MATCHED BY SOURCE there is none", at.Span, "Name the columns: UPDATE SET active = false.")
            | _ -> ()
            { Match = matches; Condition = condition; Action = action; Span = this.SpanFrom start }

        member this.Merge(ctes: SqlCommonTable list, recursive: bool) : SqlStatement =
            this.ExpectWord("MERGE", "")
            this.ExpectWord("INTO", "after MERGE")
            let target = this.Target(ctes, recursive)
            this.ExpectWord("USING", "and the source, after MERGE INTO and the table")
            let source = this.TableAlone()
            let name =
                match source with
                | SqlTableRef.Table(_, _, Some alias, _)
                | SqlTableRef.Files(_, Some alias, _)
                | SqlTableRef.Derived(_, Some alias, _) -> alias.Name
                | SqlTableRef.Table(name, _, None, _) -> List.last name
                | _ -> this.Fail("The source of MERGE needs a name", source.Span, "Write USING (SELECT ...) AS s.")
            if String.Equals(name.Text, target.Name.Text, StringComparison.OrdinalIgnoreCase) then
                this.Fail($"The table and the source of MERGE are both named {name.Text}", name.Span, $"Name one otherwise: MERGE INTO {target.Table.Text} AS x USING ... AS s.")
            this.ExpectWord("ON", "and the condition by which rows meet")
            let on = this.Expression()
            let clauses = ResizeArray [ this.MergeClause() ]
            while this.IsWord "WHEN" do
                clauses.Add(this.MergeClause())
            for i in 1 .. clauses.Count - 1 do
                if clauses |> Seq.take i |> Seq.exists (fun before -> before.Match = clauses.[i].Match && before.Condition.IsNone) then
                    this.Fail("No row comes to this clause: one before it takes every row of its kind", clauses.[i].Span, "Write the one without AND last.")
            SqlStatement.Merge { Target = target; Source = source; SourceName = name; On = on; Clauses = List.ofSeq clauses }

        member this.Alter() : SqlStatement =
            this.ExpectWord("ALTER", "")
            if this.IsWord "VIEW" then this.Fail("A view is not altered", this.Peek.Span, "CREATE OR REPLACE VIEW v AS SELECT ... gives it another query.")
            this.ExpectWord("TABLE", "after ALTER")
            let ifExists = this.AcceptIfExists false
            let table = this.OwnedOrOutside "of the table"
            let column () =
                this.AcceptWord "COLUMN" |> ignore
                this.Identifier "of a column"
            let change =
                if table.Length > 1 && this.IsWord "ADD" && (this.IsWord("CONSTRAINT", 1) || this.IsWord("CHECK", 1)) then
                    this.Advance() |> ignore
                    if not (this.AcceptWord "CONSTRAINT") then this.Fail("A constraint of a table needs a name", this.Peek.Span, "By it a broken rule is told, and the constraint dropped: ADD CONSTRAINT small CHECK (n < 5).")
                    let name = this.Identifier "of the constraint"
                    this.ExpectWord("CHECK", "after ADD CONSTRAINT and the name")
                    let check, span = this.KeptExpression()
                    SqlAlteration.AddConstraint(name, check, span)
                elif table.Length > 1 && this.IsWord "DROP" && this.IsWord("CONSTRAINT", 1) then
                    this.Advance() |> ignore
                    this.Advance() |> ignore
                    let ifExists = this.AcceptIfExists false
                    SqlAlteration.DropConstraint(this.Identifier "of the constraint", ifExists)
                elif this.AcceptWord "ADD" then
                    this.RefuseConstraint()
                    this.AcceptWord "COLUMN" |> ignore
                    let ifNotExists = this.AcceptIfExists true
                    let column = this.ColumnDefinition()
                    SqlAlteration.AddColumn(column, ifNotExists, this.ColumnPlace())
                elif this.AcceptWord "DROP" then
                    this.AcceptWord "COLUMN" |> ignore
                    let ifExists = this.AcceptIfExists false
                    SqlAlteration.DropColumn(this.Identifier "of a column", ifExists)
                elif this.AcceptWord "RENAME" then
                    if this.AcceptWord "TO" then SqlAlteration.RenameTable(this.Owned "for the table")
                    else
                        let before = column ()
                        this.ExpectWord("TO", "and the new name")
                        SqlAlteration.RenameColumn(before, this.Identifier "for the column")
                elif this.AcceptWord "ALTER" then
                    let name = column ()
                    let setsType = this.IsWord "SET" && this.IsWord("DATA", 1)
                    if setsType then
                        this.Advance() |> ignore
                        this.Advance() |> ignore
                    if setsType || this.IsWord "TYPE" then
                        this.ExpectWord("TYPE", "after SET DATA")
                        let columnType = this.TypeName()
                        SqlAlteration.ColumnType(name, columnType, (if this.AcceptWord "USING" then Some(this.Expression()) else None))
                    elif this.IsWord "COMMENT" then SqlAlteration.Comment(name, this.Comment())
                    elif this.IsWord "FIRST" || this.IsWord "AFTER" then SqlAlteration.Move(name, this.ColumnPlace().Value)
                    else
                        let isSet = this.AcceptWord "SET"
                        if not isSet then this.ExpectWord("DROP", "or SET, TYPE, COMMENT, FIRST or AFTER, after the column")
                        if this.AcceptWord "NOT" then
                            this.ExpectWord("NULL", "after NOT")
                            SqlAlteration.NotNull(name, isSet)
                        elif this.AcceptWord "DEFAULT" then SqlAlteration.Default(name, (if isSet then Some(this.Expression()) else None))
                        else this.Expected("NOT NULL or DEFAULT", "after SET or DROP")
                elif this.IsWord "CLUSTER" then
                    let start = this.Peek.Span.Start
                    let by =
                        if this.IsWord("BY", 1) && this.IsWord("NONE", 2) then
                            for _ in 1 .. 3 do this.Advance() |> ignore
                            []
                        else this.ClusterColumns()
                    SqlAlteration.ClusterBy(by, this.SpanFrom start)
                elif this.AcceptWord "SET" then
                    this.ExpectWord("TBLPROPERTIES", "after ALTER TABLE, the table and SET")
                    SqlAlteration.SetProperties(this.Properties())
                elif this.AcceptWord "UNSET" then
                    this.ExpectWord("TBLPROPERTIES", "after UNSET")
                    let ifExists = this.AcceptIfExists false
                    SqlAlteration.UnsetProperties(this.Parenthesized(fun () -> this.CommaList this.PropertyName), ifExists)
                else this.Expected("ADD, DROP, RENAME, ALTER, CLUSTER BY, SET or UNSET", "after ALTER TABLE and the table")
            if this.IsSymbol "," then this.Fail("ALTER TABLE makes one change", this.Peek.Span, "Run one ALTER TABLE for each.")
            SqlStatement.Alter(table, ifExists, change)

        /// `OPTIMIZE table [FULL] [WHERE condition] [ZORDER BY (column, ...)]`.
        member this.Optimize() : SqlStatement =
            this.ExpectWord("OPTIMIZE", "")
            let name = this.Outside "OPTIMIZE"
            let full = this.AcceptWord "FULL"
            let where = this.WhereOf()
            let zOrderBy =
                if not (this.AcceptWord "ZORDER") then []
                else
                    this.ExpectWord("BY", "after ZORDER")
                    // (Spark takes the columns without parentheses too.)
                    let columns () = this.CommaList(fun () -> this.Identifier "of a column")
                    let named = if this.IsSymbol "(" then this.Parenthesized columns else columns ()
                    this.ColumnsOnce named
                    named
            SqlStatement.Upkeep(name, SqlUpkeep.Optimize(where, zOrderBy, full))

        /// `VACUUM table [RETAIN n HOURS] [DRY RUN]`.
        member this.Vacuum() : SqlStatement =
            this.ExpectWord("VACUUM", "")
            let name = this.Outside "VACUUM"
            let hours =
                if not (this.AcceptWord "RETAIN") then None
                else
                    let written = this.CopyValue "The time files are kept"
                    match Double.TryParse(written.Text, Globalization.NumberStyles.AllowDecimalPoint, Globalization.CultureInfo.InvariantCulture) with
                    // (No longer than a length of time holds.)
                    | true, hours when hours <= 1e8 ->
                        this.ExpectWord("HOURS", "after RETAIN and the number")
                        Some hours
                    | _ -> this.Fail($"RETAIN takes a number of hours, not {written.Text}", written.Span, "VACUUM lake.t RETAIN 168 HOURS")
            if this.AcceptWord "DRY" then
                this.ExpectWord("RUN", "after DRY")
                SqlStatement.Tell(name, SqlTold.Unused hours)
            else SqlStatement.Upkeep(name, SqlUpkeep.Vacuum hours)

        /// `RESTORE [TABLE] table TO VERSION AS OF n | TIMESTAMP AS OF 'time'`.
        member this.Restore() : SqlStatement =
            this.ExpectWord("RESTORE", "")
            this.AcceptWord "TABLE" |> ignore
            let name = this.Outside "RESTORE"
            this.ExpectWord("TO", "and the version, after the table")
            if not (this.AtVersion()) then this.Expected("VERSION AS OF or TIMESTAMP AS OF", "after TO")
            SqlStatement.Upkeep(name, SqlUpkeep.Restore(this.Version()))

        /// `others`: what else may stand here.
        member this.Statement(?others: string list) : SqlStatement =
            let recursive, ctes = this.CommonTables()
            let changing () =
                if this.IsWord "INSERT" then Some(this.Insert(ctes, recursive))
                elif this.IsWord "UPDATE" then Some(this.Update(ctes, recursive))
                elif this.IsWord "DELETE" then Some(this.Delete(ctes, recursive))
                elif this.IsWord "MERGE" then Some(this.Merge(ctes, recursive))
                else None
            match changing () with
            | Some statement ->
                if this.IsWord "RETURNING" then this.Fail("RETURNING is not supported", this.Peek.Span, "Execute gives how many rows were changed; SELECT the rows before or after it.")
                statement
            | None when not ctes.IsEmpty -> this.Expected("INSERT, UPDATE, DELETE or MERGE", "after WITH")
            | None ->
                if this.IsWord "COPY" then SqlStatement.Copy(this.Copy())
                elif this.IsWord "CREATE" then this.Create()
                elif this.IsWord "DROP" then this.Drop()
                elif this.IsWord "ALTER" then this.Alter()
                elif this.AcceptWord "TRUNCATE" then
                    this.AcceptWord "TABLE" |> ignore
                    let name = this.OwnedOrOutside "of the table"
                    SqlStatement.Delete({ Table = List.last name; Within = List.take (name.Length - 1) name; Alias = None; With = []; Recursive = false }, None)
                elif this.IsWord "OPTIMIZE" then this.Optimize()
                elif this.IsWord "VACUUM" then this.Vacuum()
                elif this.IsWord "RESTORE" then this.Restore()
                elif [ "BEGIN"; "START"; "COMMIT"; "ROLLBACK"; "END" ] |> List.exists (fun word -> this.IsWord word) then
                    this.Fail("There are no transactions of several statements", this.Peek.Span, "Each statement is done whole or not at all: leave it out.")
                else
                    let statements = defaultArg others [] @ statements
                    let hint =
                        match near statements this.Peek.Text with
                        | _ when this.GivesRows() -> "A query is read with Query(sql)."
                        | Some word when this.Peek.Kind = SqlTokenKind.Word -> $"Did you mean {word}?"
                        | _ when others.IsSome -> ""
                        | _ -> "A query is read with Query(sql)."
                    this.Fail($"Expected a statement, found {this.Describe this.Peek}", this.Peek.Span, $"""{hint} Statements begin with {String.Join(", ", statements)}.""".TrimStart())

        /// Whether what tells of tables or plans begins here. (Each word is a name elsewhere.)
        member this.Tells() = this.Peek.Kind = SqlTokenKind.Word && [ "SHOW"; "DESCRIBE"; "DESC"; "EXPLAIN" ] |> List.exists (fun word -> this.IsWord word)

        member this.GivesRows() = this.Tells() || this.StartsQuery 0

        /// `SELECT * FROM source`.
        member this.AllOf(source: SqlTableRef) : SqlQuery =
            let span = source.Span
            let all = { Distinct = false; DistinctOn = []; Items = [ SqlSelectItem.Wildcard(None, SqlStarChanges.None, span) ]; From = [ source ]; Where = None; GroupBy = []; Having = None; Windows = []; Qualify = None; Span = span }
            { With = []; Recursive = false; Body = SqlQueryBody.Select all; OrderBy = []; Limit = None; Ties = false; Offset = None; Span = span }

        member this.Show() : SqlStatement =
            this.ExpectWord("SHOW", "")
            if this.AcceptWord "TABLES" then SqlStatement.ShowTables(if this.AcceptWord "FROM" then Some(this.Name "of a catalog after FROM") else None)
            elif this.AcceptWord "TBLPROPERTIES" then
                let name = this.Name "of a table"
                this.ReadsTable name
                let key = if this.IsSymbol "(" then Some(this.Parenthesized this.PropertyName) else None
                SqlStatement.ShowProperties(name, key, this.AllOf(SqlTableRef.Table(name, None, None, SqlNameText.span name)))
            elif this.IsWord "CREATE" || this.AtName() && this.PeekAt(1).Kind <> SqlTokenKind.Word then
                this.Fail("SHOW lists the tables and views alone", this.Peek.Span, "SHOW TABLES names them, SHOW TABLES FROM c those of a catalog that was added, SHOW TBLPROPERTIES c.t has the properties of a table, DESCRIBE t gives the columns of one.")
            else this.Expected("TABLES or TBLPROPERTIES", "after SHOW")

        /// `table`, `'file'`, `read_csv(...)`, or a query.
        member this.DescribeColumns() : SqlStatement =
            this.Advance() |> ignore
            // (A table may be named so.)
            if this.IsWord "HISTORY" && this.AtName 1 then
                this.Advance() |> ignore
                let name = this.Outside "DESCRIBE HISTORY"
                let limit =
                    if not (this.AcceptWord "LIMIT") then None
                    else
                        let written = this.CopyValue "LIMIT"
                        match Int32.TryParse(written.Text, Globalization.NumberStyles.None, Globalization.CultureInfo.InvariantCulture) with
                        | true, n -> Some n
                        | _ -> this.Fail($"LIMIT takes a number of versions, not {written.Text}", written.Span, "DESCRIBE HISTORY lake.t LIMIT 10")
                SqlStatement.Tell(name, SqlTold.History limit)
            else
            this.AcceptWord "TABLE" |> ignore
            if this.Peek.Kind = SqlTokenKind.End || this.IsSymbol ";" then this.Fail("DESCRIBE needs a table or a query", this.Peek.Span, "DESCRIBE t gives its columns; SHOW TABLES names the tables there are.")
            elif this.StartsQuery 0 then SqlStatement.Describe(None, this.Query())
            else
                let source = this.TableAlone()
                let span = source.Span
                let table = match source with SqlTableRef.Table(name, None, None, _) -> Some name | _ -> None
                SqlStatement.Describe(table, this.AllOf source)

        member this.Explain() : SqlStatement =
            this.ExpectWord("EXPLAIN", "")
            if this.IsWord "ANALYZE" || this.IsWord "ANALYSE" then
                this.Fail("EXPLAIN ANALYZE is not supported: no times are taken of a plan's steps", this.Peek.Span, "EXPLAIN alone shows the plan, and runs nothing.")
            let start = this.Peek.Span.Start
            if this.Tells() then this.Fail($"{this.Peek.Text.ToUpperInvariant()} has no plan", this.Peek.Span, "EXPLAIN stands before a query or a statement that writes rows: EXPLAIN SELECT ..., EXPLAIN UPDATE ....")
            let statement = if this.StartsQuery 0 then this.QueryOrChange() else this.Statement()
            let span = this.SpanFrom start
            match statement with
            | SqlStatement.Query _
            | SqlStatement.Copy _
            | SqlStatement.CreateTableAs _
            | SqlStatement.Insert _
            | SqlStatement.Update _
            | SqlStatement.Delete _
            | SqlStatement.Merge _ -> ()
            | SqlStatement.CreateView _ -> this.Fail("A view has no plan of its own: it is planned with the query that reads it", span, "EXPLAIN SELECT * FROM the view shows one.")
            | _ -> this.Fail("This statement works out no rows, and has no plan", span, "EXPLAIN stands before a query, or INSERT, UPDATE, DELETE, MERGE, COPY and CREATE TABLE ... AS.")
            SqlStatement.Explain(statement, span)

        /// A query, or a statement that changes a table behind its WITH.
        member this.QueryOrChange() : SqlStatement =
            if not (this.IsWord "WITH") then SqlStatement.Query(this.Query())
            else
                let start = this.Position
                this.CommonTables() |> ignore
                let changes = [ "INSERT"; "UPDATE"; "DELETE"; "MERGE" ] |> List.exists (fun word -> this.IsWord word)
                this.Rewind start
                if changes then this.Statement() else SqlStatement.Query(this.Query())

        /// What gives rows.
        member this.Rows() : SqlStatement =
            if this.IsWord "SHOW" then this.Show()
            elif this.IsWord "DESCRIBE" || this.IsWord "DESC" then this.DescribeColumns()
            elif this.IsWord "EXPLAIN" then this.Explain()
            elif this.IsWord "VACUUM" then
                let word = this.Peek.Span
                match this.Vacuum() with
                | SqlStatement.Tell _ as told -> told
                | _ -> this.Fail("VACUUM deletes files, and only a query is read here", word, "It is run by a method of its own: catalog.Execute(sql). VACUUM ... DRY RUN gives the files as rows, and deletes none.")
            else SqlStatement.Query(this.Query())

        /// Fails where a query is read and the text is a statement.
        member this.RefuseStatement() =
            let refuse does = this.Fail($"{this.Peek.Text.ToUpperInvariant()} {does}, and only a query is read here", this.Peek.Span, "It is run by a method of its own: catalog.Execute(sql).")
            let is words = words |> List.exists (fun word -> this.IsWord word)
            if this.IsWord "COPY" then refuse "writes files"
            elif is [ "CREATE"; "DROP"; "ALTER" ] then refuse "changes the catalog"
            elif is [ "INSERT"; "UPDATE"; "DELETE"; "MERGE"; "TRUNCATE"; "OPTIMIZE"; "RESTORE" ] then refuse "changes a table"

        member this.Finish(what: string) =
            let ended = this.AcceptSymbol ";"
            if ended && this.Peek.Kind <> SqlTokenKind.End then this.Fail("A second statement begins here, and one is run at a time", this.Peek.Span, "catalog.Statements(sql) gives the statements of a text one after another, catalog.ExecuteAll(sql) runs them all.")
            if this.Peek.Kind <> SqlTokenKind.End then this.Expected("the end of the text", $"after the {what}")

    let private parserWith holes dialect (text: string) parameter =
        if isNull text then nullArg "text"
        Parser(dialect, text, SqlLexer.tokenizeWith holes dialect text, parameter)

    let private parser dialect (text: string) =
        parserWith [||] dialect text (fun t -> raise (SqlException($"No value is given for the parameter {text.Substring(t.Span.Start, t.Span.Length)}", text, t.Span, None)))

    /// Reads a query (one SELECT statement, possibly with WITH, set operations, ORDER BY and LIMIT). Fails with
    /// SqlException where the text is not one.
    let parseQuery (dialect: SqlDialect) (text: string) : SqlQuery =
        let p = parser dialect text
        let query = p.Query()
        p.Finish "query"
        query

    /// Reads a query, or what else gives rows, whose parameters and `holes` stand for the literals and the lists `parameter` gives for them, and what it reads.
    let parseRowsWith (holes: SqlSpan array) (parameter: SqlToken -> SqlExprKind) (text: string) : SqlStatement * SqlReads =
        let p = parserWith holes SqlDialect.Standard text parameter
        p.RefuseStatement()
        let rows = p.Rows()
        p.Finish "query"
        rows, p.Reads

    /// Reads the statements of a text, each ended by a `;` but the last, which may be; an empty one is none.
    let parseAllWith (holes: SqlSpan array) (parameter: SqlToken -> SqlExprKind) (text: string) : SqlStatementPart array =
        let p = parserWith holes SqlDialect.Standard text parameter
        let statements = ResizeArray<SqlStatementPart>()
        while p.AcceptSymbol ";" do ()
        while p.Peek.Kind <> SqlTokenKind.End do
            p.ReadsNothing()
            let start = p.Peek.Span.Start
            let statement = if p.Tells() then p.Rows() elif p.StartsQuery 0 then p.QueryOrChange() else p.Statement [ "SELECT"; "WITH"; "SHOW"; "DESCRIBE"; "EXPLAIN" ]
            statements.Add { Statement = statement; Span = p.SpanFrom start; Reads = p.Reads }
            if p.Peek.Kind <> SqlTokenKind.End && not (p.IsSymbol ";") then p.Expected("';' or the end of the text", "after the statement")
            while p.AcceptSymbol ";" do ()
        statements.ToArray()

    /// Reads a statement that is run, its parameters and holes as those of a query.
    let parseStatementWith (holes: SqlSpan array) (parameter: SqlToken -> SqlExprKind) (text: string) : SqlStatement * SqlReads =
        let p = parserWith holes SqlDialect.Standard text parameter
        let start = p.Peek.Span
        let statement = p.Statement()
        if statement.GivesRows then p.Fail("VACUUM ... DRY RUN gives the files as rows, which Execute reads none of", start, "Read it with Query(sql).")
        p.Finish "statement"
        statement, p.Reads

    /// Reads a type's name alone.
    let parseType (text: string) : SqlTypeName =
        let p = parser SqlDialect.Standard text
        let read = p.TypeName()
        p.Finish "type"
        read

    /// Reads the items of an ORDER BY alone.
    let parseOrder (text: string) : SqlOrderItem list =
        let p = parser SqlDialect.Standard text
        let items = p.CommaList(fun () -> p.OrderItem())
        p.Finish "order"
        items

    /// Reads one scalar expression (a Delta CHECK constraint, a generated column's expression).
    let parseExpression (dialect: SqlDialect) (text: string) : SqlExpr =
        let p = parser dialect text
        let expr = p.Expression()
        p.Finish "expression"
        expr
